from __future__ import annotations

import argparse
import json
import os
import stat
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import duckdb


DEFAULT_STAGING_DIR = Path.home() / ".local" / "share" / "cdebite" / "staged"
DEFAULT_OUTPUT_DIR = Path.home() / ".local" / "share" / "cdebite" / "marts" / "finance"
INPUT_TABLES = (
    "stg_orders",
    "stg_payments",
    "stg_support_refunds",
    "stg_courier_shifts",
    "stg_restaurant_contracts",
)
OUTPUT_TABLES = ("fct_order_contribution", "fct_payment_attempts")


FINANCE_QUERIES = {
    "fct_order_contribution": """
        WITH contract_matches AS (
            SELECT
                orders.order_id_normalized,
                count(contracts.contract_id) AS contract_match_count,
                max(contracts.contract_id) AS matched_contract_id,
                max(contracts.commission_pct) AS commission_pct
            FROM stg_orders AS orders
            LEFT JOIN stg_restaurant_contracts AS contracts
              ON orders.restaurant_id_normalized = contracts.restaurant_id_normalized
             AND timezone('Europe/Lisbon', orders.placed_at)::DATE
                    >= contracts.effective_from_date
             AND (
                    contracts.effective_to_date IS NULL
                    OR timezone('Europe/Lisbon', orders.placed_at)::DATE
                        <= contracts.effective_to_date
             )
            GROUP BY orders.order_id_normalized
        ),
        refunds_by_order AS (
            SELECT
                order_id_normalized,
                count(*) FILTER (WHERE status_normalized = 'approved')
                    AS approved_refund_count,
                coalesce(
                    sum(refund_amount_eur_assumed)
                        FILTER (WHERE status_normalized = 'approved'),
                    0
                ) AS approved_refund_amount_eur_assumed,
                count(*) FILTER (WHERE status_normalized = 'pending')
                    AS pending_refund_count,
                coalesce(
                    sum(refund_amount_eur_assumed)
                        FILTER (WHERE status_normalized = 'pending'),
                    0
                ) AS pending_refund_exposure_eur_assumed,
                count(*) FILTER (
                    WHERE status_normalized NOT IN ('approved', 'pending')
                       OR status_normalized IS NULL
                ) AS unclassified_refund_count
            FROM stg_support_refunds
            GROUP BY order_id_normalized
        ),
        shifts_by_order AS (
            SELECT
                orders.order_id_normalized,
                count(shifts.shift_id) AS matched_shift_count,
                max(shifts.shift_id) AS matched_shift_id,
                max(shifts.peak_bonus_per_order_eur_assumed)
                    AS per_order_bonus_eur_assumed
            FROM stg_orders AS orders
            LEFT JOIN stg_courier_shifts AS shifts
              ON orders.courier_id_normalized = shifts.courier_id_normalized
             AND orders.delivered_at >= shifts.shift_start_utc
             AND orders.delivered_at <= shifts.shift_end_utc
            WHERE orders.order_status_normalized = 'delivered'
            GROUP BY orders.order_id_normalized
        ),
        payments_by_order AS (
            SELECT
                order_id_normalized,
                count(*) AS payment_attempt_count,
                count(*) FILTER (WHERE payment_status_normalized = 'succeeded')
                    AS successful_payment_attempt_count,
                count(*) FILTER (WHERE payment_status_normalized = 'failed')
                    AS failed_payment_attempt_count,
                count(*) FILTER (
                    WHERE payment_status_normalized NOT IN ('succeeded', 'failed')
                       OR payment_status_normalized IS NULL
                ) AS unclassified_payment_attempt_count
            FROM stg_payments
            GROUP BY order_id_normalized
        ),
        order_components AS (
            SELECT
                orders.order_id,
                orders.order_id_normalized,
                orders.restaurant_id_normalized,
                orders.courier_id_normalized,
                orders.order_status_normalized,
                orders.placed_at,
                orders.delivered_at,
                orders.subtotal_amount,
                orders.total_amount,
                orders.delivery_fee,
                orders.discount_amount,
                contracts.contract_match_count,
                CASE
                    WHEN contracts.contract_match_count = 1
                    THEN contracts.matched_contract_id
                END AS matched_contract_id,
                CASE
                    WHEN contracts.contract_match_count = 1
                    THEN contracts.commission_pct
                END AS commission_pct_assumed,
                CASE
                    WHEN orders.order_status_normalized = 'delivered'
                     AND contracts.contract_match_count = 1
                     AND orders.subtotal_amount IS NOT NULL
                    THEN cast(
                        orders.subtotal_amount * contracts.commission_pct / 100.0
                        AS DECIMAL(18, 2)
                    )
                END AS commission_revenue_eur_assumed,
                coalesce(refunds.approved_refund_count, 0)
                    AS approved_refund_count,
                coalesce(refunds.approved_refund_amount_eur_assumed, 0)
                    AS approved_refund_amount_eur_assumed,
                coalesce(refunds.pending_refund_count, 0)
                    AS pending_refund_count,
                coalesce(refunds.pending_refund_exposure_eur_assumed, 0)
                    AS pending_refund_exposure_eur_assumed,
                coalesce(refunds.unclassified_refund_count, 0)
                    AS unclassified_refund_count,
                coalesce(shifts.matched_shift_count, 0) AS matched_shift_count,
                CASE
                    WHEN shifts.matched_shift_count = 1 THEN shifts.matched_shift_id
                END AS matched_shift_id,
                CASE
                    WHEN shifts.matched_shift_count = 1
                    THEN shifts.per_order_bonus_eur_assumed
                END AS matched_courier_bonus_eur_assumed,
                coalesce(payments.payment_attempt_count, 0) AS payment_attempt_count,
                coalesce(payments.successful_payment_attempt_count, 0)
                    AS successful_payment_attempt_count,
                coalesce(payments.failed_payment_attempt_count, 0)
                    AS failed_payment_attempt_count,
                coalesce(payments.unclassified_payment_attempt_count, 0)
                    AS unclassified_payment_attempt_count
            FROM stg_orders AS orders
            LEFT JOIN contract_matches AS contracts
              ON orders.order_id_normalized = contracts.order_id_normalized
            LEFT JOIN refunds_by_order AS refunds
              ON orders.order_id_normalized = refunds.order_id_normalized
            LEFT JOIN shifts_by_order AS shifts
              ON orders.order_id_normalized = shifts.order_id_normalized
            LEFT JOIN payments_by_order AS payments
              ON orders.order_id_normalized = payments.order_id_normalized
        )
        SELECT
            order_id,
            order_id_normalized,
            restaurant_id_normalized,
            courier_id_normalized,
            order_status_normalized,
            placed_at,
            delivered_at,
            subtotal_amount AS order_subtotal_source_amount,
            total_amount AS order_total_source_amount,
            delivery_fee AS delivery_fee_not_assumed_platform_revenue,
            discount_amount AS observed_discount_eur_assumed,
            contract_match_count,
            matched_contract_id,
            commission_pct_assumed,
            commission_revenue_eur_assumed,
            approved_refund_count,
            approved_refund_amount_eur_assumed,
            pending_refund_count,
            pending_refund_exposure_eur_assumed,
            unclassified_refund_count,
            matched_shift_count,
            matched_shift_id,
            matched_courier_bonus_eur_assumed,
            payment_attempt_count,
            successful_payment_attempt_count,
            failed_payment_attempt_count,
            unclassified_payment_attempt_count,
            CASE
                WHEN order_status_normalized = 'delivered'
                 AND contract_match_count = 1
                 AND commission_revenue_eur_assumed IS NOT NULL
                 AND discount_amount IS NOT NULL
                THEN cast(
                    commission_revenue_eur_assumed
                    - discount_amount
                    - approved_refund_amount_eur_assumed
                    AS DECIMAL(18, 2)
                )
            END AS contribution_before_courier_bonus_eur_assumed,
            CASE
                WHEN order_status_normalized = 'delivered'
                 AND contract_match_count = 1
                 AND matched_shift_count = 1
                 AND commission_revenue_eur_assumed IS NOT NULL
                 AND discount_amount IS NOT NULL
                 AND matched_courier_bonus_eur_assumed IS NOT NULL
                THEN cast(
                    commission_revenue_eur_assumed
                    - discount_amount
                    - approved_refund_amount_eur_assumed
                    - matched_courier_bonus_eur_assumed
                    AS DECIMAL(18, 2)
                )
            END AS contribution_after_matched_bonus_eur_assumed,
            'EUR (provisional)' AS currency_assumption,
            'Excludes allocated shift base pay and payment-processing fees'
                AS contribution_scope
        FROM order_components
    """,
    "fct_payment_attempts": """
        SELECT
            payment_id,
            payment_id_normalized,
            order_id,
            order_id_normalized,
            attempt_number,
            payment_method_normalized,
            payment_status_normalized,
            amount AS payment_amount_source_currency,
            currency_normalized AS payment_currency,
            created_at
        FROM stg_payments
    """,
}


def _ensure_private_directory(path: Path) -> None:
    path.mkdir(parents=True, exist_ok=True, mode=0o700)
    if path.is_symlink():
        raise PermissionError(f"Refusing to write finance output through symlink: {path}")
    mode = stat.S_IMODE(path.stat().st_mode)
    if mode & 0o077:
        raise PermissionError(
            f"Finance output directory must be private (mode 700): {path}; "
            f"current mode is {mode:o}"
        )


def _write_private_json(path: Path, document: dict[str, Any]) -> None:
    descriptor, temporary_name = tempfile.mkstemp(
        prefix=".manifest-",
        suffix=".tmp",
        dir=path.parent,
    )
    temporary_path = Path(temporary_name)
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8") as file:
            os.fchmod(file.fileno(), 0o600)
            json.dump(document, file, ensure_ascii=False, indent=2)
            file.write("\n")
            file.flush()
            os.fsync(file.fileno())
        os.replace(temporary_path, path)
    except Exception:
        temporary_path.unlink(missing_ok=True)
        raise


def _load_staging_tables(
    connection: Any,
    staging_dir: Path,
) -> dict[str, dict[str, Any]]:
    lineage: dict[str, dict[str, Any]] = {}
    for table in INPUT_TABLES:
        table_dir = staging_dir / table
        parquet_path = table_dir / "data.parquet"
        manifest_path = table_dir / "manifest.json"
        if not parquet_path.is_file() or not manifest_path.is_file():
            raise FileNotFoundError(f"Missing staged input or manifest for {table}")
        with manifest_path.open(encoding="utf-8") as file:
            manifest = json.load(file)
        if manifest.get("table") != table:
            raise ValueError(f"Staging manifest table does not match {table}")
        connection.execute(
            f"""
            CREATE TEMP TABLE {table} AS
            SELECT * FROM read_parquet(?, hive_partitioning = false)
            """,
            [str(parquet_path)],
        )
        actual_count = connection.execute(
            f"SELECT count(*) FROM {table}"
        ).fetchall()[0][0]
        if actual_count != manifest.get("row_count"):
            raise ValueError(f"Staged row count does not match manifest for {table}")
        lineage[table] = {
            "manifest_built_at_utc": manifest.get("built_at_utc"),
            "row_count": actual_count,
        }
    return lineage


def _count_failures(connection: Any, query: str) -> int:
    return connection.execute(query).fetchall()[0][0]


def _check(
    connection: Any,
    checks: list[dict[str, Any]],
    *,
    name: str,
    query: str,
    severity: str = "error",
) -> None:
    failures = _count_failures(connection, query)
    checks.append(
        {
            "name": name,
            "severity": severity,
            "failure_count": failures,
            "status": "pass" if failures == 0 else (
                "fail" if severity == "error" else "warning"
            ),
        }
    )


def _evaluate_quality(connection: Any) -> list[dict[str, Any]]:
    checks: list[dict[str, Any]] = []
    _check(
        connection,
        checks,
        name="fct_order_contribution.order_id_is_unique_and_non_null",
        query="""
            SELECT count(*) FROM (
                SELECT order_id_normalized
                FROM fct_order_contribution
                GROUP BY 1
                HAVING order_id_normalized IS NULL OR count(*) > 1
            )
        """,
    )
    _check(
        connection,
        checks,
        name="fct_order_contribution.row_count_matches_orders",
        query="""
            SELECT abs(
                (SELECT count(*) FROM fct_order_contribution)
                - (SELECT count(*) FROM stg_orders)
            )
        """,
    )
    _check(
        connection,
        checks,
        name="fct_order_contribution.each_order_has_one_effective_contract",
        query="""
            SELECT count(*) FROM fct_order_contribution
            WHERE contract_match_count != 1
        """,
    )
    _check(
        connection,
        checks,
        name="fct_order_contribution.non_delivered_orders_have_no_realized_contribution",
        query="""
            SELECT count(*) FROM fct_order_contribution
            WHERE order_status_normalized != 'delivered'
              AND (
                    contribution_before_courier_bonus_eur_assumed IS NOT NULL
                    OR contribution_after_matched_bonus_eur_assumed IS NOT NULL
              )
        """,
    )
    _check(
        connection,
        checks,
        name="fct_order_contribution.delivered_orders_have_no_multiple_shift_matches",
        query="""
            SELECT count(*) FROM fct_order_contribution
            WHERE order_status_normalized = 'delivered'
              AND matched_shift_count > 1
        """,
    )
    _check(
        connection,
        checks,
        name="fct_order_contribution.pending_refunds_are_not_included_in_cost",
        query="""
            SELECT count(*) FROM fct_order_contribution
            WHERE contribution_before_courier_bonus_eur_assumed
                != commission_revenue_eur_assumed
                   - observed_discount_eur_assumed
                   - approved_refund_amount_eur_assumed
        """,
    )
    _check(
        connection,
        checks,
        name="fct_order_contribution.orders_have_payment_attempts",
        query="""
            SELECT count(*) FROM fct_order_contribution
            WHERE payment_attempt_count = 0
        """,
    )
    _check(
        connection,
        checks,
        name="fct_order_contribution.payment_statuses_are_classified",
        query="""
            SELECT coalesce(sum(unclassified_payment_attempt_count), 0)
            FROM fct_order_contribution
        """,
    )
    _check(
        connection,
        checks,
        name="fct_order_contribution.refund_statuses_are_classified",
        query="""
            SELECT coalesce(sum(unclassified_refund_count), 0)
            FROM fct_order_contribution
        """,
        severity="warning",
    )
    _check(
        connection,
        checks,
        name="fct_order_contribution.delivered_orders_without_unique_shift_match",
        query="""
            SELECT count(*) FROM fct_order_contribution
            WHERE order_status_normalized = 'delivered'
              AND matched_shift_count != 1
        """,
        severity="warning",
    )
    _check(
        connection,
        checks,
        name="fct_payment_attempts.payment_id_is_unique_and_non_null",
        query="""
            SELECT count(*) FROM (
                SELECT payment_id_normalized
                FROM fct_payment_attempts
                GROUP BY 1
                HAVING payment_id_normalized IS NULL OR count(*) > 1
            )
        """,
    )
    _check(
        connection,
        checks,
        name="fct_payment_attempts.row_count_matches_source_attempts",
        query="""
            SELECT abs(
                (SELECT count(*) FROM fct_payment_attempts)
                - (SELECT count(*) FROM stg_payments)
            )
        """,
    )
    _check(
        connection,
        checks,
        name="fct_payment_attempts.order_and_attempt_number_are_unique",
        query="""
            SELECT count(*) FROM (
                SELECT order_id_normalized, attempt_number
                FROM fct_payment_attempts
                GROUP BY 1, 2
                HAVING order_id_normalized IS NULL
                    OR attempt_number IS NULL
                    OR count(*) > 1
            )
        """,
    )
    return checks


def _quality_summary(checks: list[dict[str, Any]]) -> dict[str, Any]:
    return {
        "check_count": len(checks),
        "error_count": sum(
            check["severity"] == "error" and check["failure_count"] > 0
            for check in checks
        ),
        "warning_count": sum(
            check["severity"] == "warning" and check["failure_count"] > 0
            for check in checks
        ),
        "checks": checks,
    }


def _coverage_summary(connection: Any) -> dict[str, int]:
    row = connection.execute(
        """
        SELECT
            count(*) AS order_count,
            count(*) FILTER (WHERE order_status_normalized = 'delivered')
                AS delivered_order_count,
            count(*) FILTER (
                WHERE order_status_normalized = 'delivered'
                  AND matched_shift_count = 1
            ) AS delivered_with_unique_shift_count,
            count(*) FILTER (
                WHERE order_status_normalized = 'delivered'
                  AND matched_shift_count = 0
            ) AS delivered_without_any_shift_count,
            count(*) FILTER (
                WHERE order_status_normalized = 'delivered'
                  AND matched_shift_count != 1
            ) AS delivered_without_unique_shift_count,
            count(*) FILTER (
                WHERE order_status_normalized = 'delivered'
                  AND contribution_after_matched_bonus_eur_assumed IS NOT NULL
            ) AS complete_contribution_count,
            (SELECT count(*) FROM fct_payment_attempts) AS payment_attempt_count
        FROM fct_order_contribution
        """
    ).fetchall()[0]
    names = (
        "order_count",
        "delivered_order_count",
        "delivered_with_unique_shift_count",
        "delivered_without_any_shift_count",
        "delivered_without_unique_shift_count",
        "complete_contribution_count",
        "payment_attempt_count",
    )
    return dict(zip(names, row, strict=True))


def _write_private_parquet(
    connection: Any,
    relation: Any,
    *,
    table_dir: Path,
    table_name: str,
    lineage: dict[str, dict[str, Any]],
    built_at: str,
) -> dict[str, Any]:
    _ensure_private_directory(table_dir)
    descriptor, temporary_name = tempfile.mkstemp(
        prefix=".data-",
        suffix=".parquet.tmp",
        dir=table_dir,
    )
    os.close(descriptor)
    temporary_path = Path(temporary_name)
    data_path = table_dir / "data.parquet"
    try:
        relation.write_parquet(temporary_path, compression="zstd")
        row_count = relation.aggregate("count(*) AS row_count").fetchall()[0][0]
        schema = connection.execute(f"DESCRIBE {table_name}").fetchall()
        os.chmod(temporary_path, 0o600)
        os.replace(temporary_path, data_path)
        manifest = {
            "table": table_name,
            "built_at_utc": built_at,
            "row_count": row_count,
            "column_count": len(schema),
            "columns": [{"name": row[0], "type": row[1]} for row in schema],
            "sources": lineage,
        }
        _write_private_json(table_dir / "manifest.json", manifest)
    except Exception:
        temporary_path.unlink(missing_ok=True)
        raise
    return {"table": table_name, "row_count": row_count, "column_count": len(schema)}


def run_local_finance(
    *,
    staging_dir: Path = DEFAULT_STAGING_DIR,
    output_dir: Path = DEFAULT_OUTPUT_DIR,
) -> dict[str, Any]:
    _ensure_private_directory(output_dir)
    connection = duckdb.connect(":memory:")
    connection.execute("SET TimeZone='UTC'")
    built_at = datetime.now(timezone.utc).isoformat(timespec="seconds")
    try:
        lineage = _load_staging_tables(connection, staging_dir)
        for table, query in FINANCE_QUERIES.items():
            connection.execute(f"CREATE TEMP VIEW {table} AS {query}")
        quality_checks = _evaluate_quality(connection)
        report: dict[str, Any] = {
            "built_at_utc": built_at,
            "output_dir": str(output_dir),
            "status": "failed",
            "currency_and_business_rules": "Provisional; see assumptions below.",
            "assumptions": {
                "currency": "EUR",
                "commission_basis": "order subtotal before discount",
                "commission_effective_date": "order placed date in Europe/Lisbon",
                "commission_effective_to": "inclusive; null end date is open-ended",
                "discount_funding": "CDEBite-funded in provisional contribution",
                "refunds": "approved amounts are modeled costs; pending is exposure only",
                "delivery_fee": "reported separately, not assumed to be platform revenue",
                "courier_bonus": "per-order bonus only when exactly one shift matches delivery time",
                "excluded_costs": "allocated shift base pay and payment-processing fees",
                "payments": "attempt-level records retained; no attempt amounts summed as revenue",
                "non_delivered_orders": "excluded from realized contribution",
            },
            "source_lineage": lineage,
            "quality": _quality_summary(quality_checks),
        }
        if report["quality"]["error_count"]:
            _write_private_json(output_dir / "quality_report.json", report)
            return report

        staged_tables = []
        for table_name in OUTPUT_TABLES:
            staged_tables.append(
                _write_private_parquet(
                    connection,
                    connection.sql(f"SELECT * FROM {table_name}"),
                    table_dir=output_dir / table_name,
                    table_name=table_name,
                    lineage=lineage,
                    built_at=built_at,
                )
            )
        report["coverage"] = _coverage_summary(connection)
        report["staged_tables"] = staged_tables
        report["status"] = "passed"
        _write_private_json(output_dir / "quality_report.json", report)
        return report
    finally:
        connection.close()


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Build private local finance marts from standardized Parquet."
    )
    parser.add_argument("--staging-dir", type=Path, default=DEFAULT_STAGING_DIR)
    parser.add_argument("--output-dir", type=Path, default=DEFAULT_OUTPUT_DIR)
    arguments = parser.parse_args()
    report = run_local_finance(
        staging_dir=arguments.staging_dir,
        output_dir=arguments.output_dir,
    )
    print(json.dumps(report, indent=2))
    if report["quality"]["error_count"]:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
