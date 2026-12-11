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
DEFAULT_OUTPUT_DIR = (
    Path.home() / ".local" / "share" / "cdebite" / "marts" / "marketing"
)
INPUT_TABLES = (
    "stg_app_events",
    "stg_orders",
    "stg_marketing_campaigns",
)
OUTPUT_TABLES = (
    "agg_marketing_session_stage_coverage_daily",
    "agg_marketing_promo_code_usage_daily",
)
FUNNEL_STAGES = (
    "app_opened",
    "restaurant_viewed",
    "item_added",
    "checkout_started",
    "order_placed",
)


MARKETING_QUERIES = {
    "agg_marketing_session_stage_coverage_daily": """
        WITH ordered_sessions AS (
            SELECT
                session_id_normalized,
                min(event_timestamp) AS first_order_placed_at,
                count(*) AS order_placed_event_count
            FROM stg_app_events
            WHERE event_name_normalized = 'order_placed'
            GROUP BY session_id_normalized
        ),
        session_stage_times AS (
            SELECT
                session_id_normalized,
                min(event_timestamp)
                    FILTER (WHERE event_name_normalized = 'app_opened')
                    AS app_opened_at,
                min(event_timestamp)
                    FILTER (WHERE event_name_normalized = 'restaurant_viewed')
                    AS restaurant_viewed_at,
                min(event_timestamp)
                    FILTER (WHERE event_name_normalized = 'item_added')
                    AS item_added_at,
                min(event_timestamp)
                    FILTER (WHERE event_name_normalized = 'checkout_started')
                    AS checkout_started_at,
                min(event_timestamp)
                    FILTER (WHERE event_name_normalized = 'order_placed')
                    AS order_placed_at
            FROM stg_app_events
            GROUP BY session_id_normalized
        ),
        session_progress AS (
            SELECT
                ordered_sessions.session_id_normalized,
                ordered_sessions.first_order_placed_at,
                ordered_sessions.order_placed_event_count,
                session_stage_times.app_opened_at,
                session_stage_times.restaurant_viewed_at,
                session_stage_times.item_added_at,
                session_stage_times.checkout_started_at,
                session_stage_times.order_placed_at,
                session_stage_times.app_opened_at IS NOT NULL
                    AND session_stage_times.restaurant_viewed_at IS NOT NULL
                    AND session_stage_times.item_added_at IS NOT NULL
                    AND session_stage_times.checkout_started_at IS NOT NULL
                    AND session_stage_times.order_placed_at IS NOT NULL
                    AS has_all_observed_stages
            FROM ordered_sessions
            JOIN session_stage_times USING (session_id_normalized)
        )
        SELECT
            timezone(
                'Europe/Lisbon',
                first_order_placed_at
            )::DATE AS order_placed_date_lisbon,
            count(*) AS ordered_session_count,
            sum(order_placed_event_count) AS order_placed_event_count,
            count(*) FILTER (WHERE app_opened_at IS NOT NULL)
                AS sessions_with_app_opened,
            count(*) FILTER (WHERE restaurant_viewed_at IS NOT NULL)
                AS sessions_with_restaurant_viewed,
            count(*) FILTER (WHERE item_added_at IS NOT NULL)
                AS sessions_with_item_added,
            count(*) FILTER (WHERE checkout_started_at IS NOT NULL)
                AS sessions_with_checkout_started,
            count(*) FILTER (WHERE order_placed_at IS NOT NULL)
                AS sessions_with_order_placed,
            count(*) FILTER (WHERE has_all_observed_stages)
                AS sessions_with_all_observed_stages,
            count(*) FILTER (
                WHERE has_all_observed_stages
                  AND app_opened_at <= restaurant_viewed_at
                  AND restaurant_viewed_at <= item_added_at
                  AND item_added_at <= checkout_started_at
                  AND checkout_started_at <= order_placed_at
            ) AS sessions_with_all_stages_in_order,
            count(*) FILTER (
                WHERE has_all_observed_stages
                  AND NOT (
                    app_opened_at <= restaurant_viewed_at
                    AND restaurant_viewed_at <= item_added_at
                    AND item_added_at <= checkout_started_at
                    AND checkout_started_at <= order_placed_at
                  )
            ) AS sessions_with_all_stages_out_of_order,
            count(*) FILTER (WHERE order_placed_event_count > 1)
                AS sessions_with_multiple_order_placed_events
        FROM session_progress
        GROUP BY 1
    """,
    "agg_marketing_promo_code_usage_daily": """
        WITH checkout_by_session AS (
            SELECT
                session_id_normalized,
                count(*) AS checkout_event_count,
                max(promo_code_normalized) AS checkout_promo_code_normalized
            FROM stg_app_events
            WHERE event_name_normalized = 'checkout_started'
            GROUP BY session_id_normalized
        ),
        order_placed AS (
            SELECT
                events.event_id_normalized,
                events.session_id_normalized,
                events.user_id_normalized,
                events.order_id_normalized,
                events.promo_code_normalized AS event_promo_code_normalized,
                events.event_timestamp,
                orders.promo_code_normalized AS order_promo_code_normalized,
                checkout.checkout_event_count,
                checkout.checkout_promo_code_normalized,
                campaigns.campaign_promo_id,
                campaigns.campaign_name
            FROM stg_app_events AS events
            LEFT JOIN stg_orders AS orders
              ON events.order_id_normalized = orders.order_id_normalized
            LEFT JOIN checkout_by_session AS checkout
              ON events.session_id_normalized = checkout.session_id_normalized
            LEFT JOIN stg_marketing_campaigns AS campaigns
              ON events.promo_code_normalized = campaigns.promo_code_normalized
            WHERE events.event_name_normalized = 'order_placed'
        )
        SELECT
            timezone('Europe/Lisbon', event_timestamp)::DATE
                AS order_placed_date_lisbon,
            event_promo_code_normalized AS promo_code_normalized,
            campaign_promo_id,
            campaign_name,
            count(*) AS order_placed_event_count,
            count(DISTINCT session_id_normalized) AS order_session_count,
            count(DISTINCT order_id_normalized) AS linked_order_count,
            count(DISTINCT user_id_normalized) AS distinct_user_count,
            count(*) FILTER (
                WHERE event_promo_code_normalized
                    IS NOT DISTINCT FROM order_promo_code_normalized
            ) AS event_code_matches_order_source_count,
            count(*) FILTER (WHERE checkout_event_count IS NOT NULL)
                AS sessions_with_checkout_event,
            count(*) FILTER (
                WHERE checkout_event_count IS NOT NULL
                  AND checkout_promo_code_normalized
                      IS NOT DISTINCT FROM order_promo_code_normalized
            ) AS checkout_code_matches_order_source_count,
            count(*) FILTER (
                WHERE event_promo_code_normalized IS NOT NULL
                  AND campaign_promo_id IS NOT NULL
            ) AS events_linked_to_campaign_code
        FROM order_placed
        GROUP BY
            order_placed_date_lisbon,
            promo_code_normalized,
            campaign_promo_id,
            campaign_name
    """,
}


def _ensure_private_directory(path: Path) -> None:
    path.mkdir(parents=True, exist_ok=True, mode=0o700)
    if path.is_symlink():
        raise PermissionError(f"Refusing to write marketing output through symlink: {path}")
    mode = stat.S_IMODE(path.stat().st_mode)
    if mode & 0o077:
        raise PermissionError(
            f"Marketing output directory must be private (mode 700): {path}; "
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
            "status": "pass"
            if failures == 0
            else ("fail" if severity == "error" else "warning"),
        }
    )


def _evaluate_quality(connection: Any) -> list[dict[str, Any]]:
    checks: list[dict[str, Any]] = []
    _check(
        connection,
        checks,
        name="app_events.use_observed_event_names",
        query="""
            SELECT count(*) FROM stg_app_events
            WHERE event_name_normalized NOT IN (
                'app_opened', 'restaurant_viewed', 'item_added',
                'checkout_started', 'order_placed'
            ) OR event_name_normalized IS NULL
        """,
        severity="warning",
    )
    _check(
        connection,
        checks,
        name="order_placed_events.have_session_and_order_ids",
        query="""
            SELECT count(*) FROM stg_app_events
            WHERE event_name_normalized = 'order_placed'
              AND (session_id_normalized IS NULL OR order_id_normalized IS NULL)
        """,
    )
    _check(
        connection,
        checks,
        name="order_placed_events.resolve_to_orders",
        query="""
            SELECT count(*)
            FROM stg_app_events AS events
            LEFT JOIN stg_orders AS orders
              ON events.order_id_normalized = orders.order_id_normalized
            WHERE events.event_name_normalized = 'order_placed'
              AND orders.order_id_normalized IS NULL
        """,
    )
    _check(
        connection,
        checks,
        name="order_placed_events.have_one_event_per_order",
        query="""
            SELECT count(*) FROM (
                SELECT order_id_normalized
                FROM stg_app_events
                WHERE event_name_normalized = 'order_placed'
                GROUP BY 1
                HAVING order_id_normalized IS NULL OR count(*) > 1
            )
        """,
    )
    _check(
        connection,
        checks,
        name="order_placed_events.user_and_restaurant_match_order",
        query="""
            SELECT count(*)
            FROM stg_app_events AS events
            JOIN stg_orders AS orders
              ON events.order_id_normalized = orders.order_id_normalized
            WHERE events.event_name_normalized = 'order_placed'
              AND (
                    events.user_id_normalized
                        IS DISTINCT FROM orders.user_id_normalized
                    OR events.restaurant_id_normalized
                        IS DISTINCT FROM orders.restaurant_id_normalized
              )
        """,
        severity="warning",
    )
    _check(
        connection,
        checks,
        name="checkout_events.promo_code_matches_order_source",
        query="""
            WITH checkout_by_session AS (
                SELECT
                    session_id_normalized,
                    max(promo_code_normalized) AS checkout_promo_code_normalized
                FROM stg_app_events
                WHERE event_name_normalized = 'checkout_started'
                GROUP BY session_id_normalized
            )
            SELECT count(*)
            FROM stg_app_events AS events
            JOIN stg_orders AS orders
              ON events.order_id_normalized = orders.order_id_normalized
            JOIN checkout_by_session AS checkout
              ON events.session_id_normalized = checkout.session_id_normalized
            WHERE events.event_name_normalized = 'order_placed'
              AND checkout.checkout_promo_code_normalized
                    IS DISTINCT FROM orders.promo_code_normalized
        """,
        severity="warning",
    )
    _check(
        connection,
        checks,
        name="order_placed_events.timestamp_matches_order_timestamp",
        query="""
            SELECT count(*)
            FROM stg_app_events AS events
            JOIN stg_orders AS orders
              ON events.order_id_normalized = orders.order_id_normalized
            WHERE events.event_name_normalized = 'order_placed'
              AND events.event_timestamp IS DISTINCT FROM orders.placed_at
        """,
        severity="warning",
    )
    _check(
        connection,
        checks,
        name="order_placed_events.promo_code_matches_order_source",
        query="""
            SELECT count(*)
            FROM stg_app_events AS events
            JOIN stg_orders AS orders
              ON events.order_id_normalized = orders.order_id_normalized
            WHERE events.event_name_normalized = 'order_placed'
              AND events.promo_code_normalized
                    IS DISTINCT FROM orders.promo_code_normalized
        """,
        severity="warning",
    )
    _check(
        connection,
        checks,
        name="campaign_promo_codes_are_unique_and_non_null",
        query="""
            SELECT count(*) FROM (
                SELECT promo_code_normalized
                FROM stg_marketing_campaigns
                GROUP BY 1
                HAVING promo_code_normalized IS NULL OR count(*) > 1
            )
        """,
    )
    _check(
        connection,
        checks,
        name="order_promo_codes_resolve_to_campaigns",
        query="""
            SELECT count(*)
            FROM stg_app_events AS events
            LEFT JOIN stg_marketing_campaigns AS campaigns
              ON events.promo_code_normalized = campaigns.promo_code_normalized
            WHERE events.event_name_normalized = 'order_placed'
              AND events.promo_code_normalized IS NOT NULL
              AND campaigns.campaign_promo_id IS NULL
        """,
        severity="warning",
    )
    _check(
        connection,
        checks,
        name="order_sessions.have_one_user",
        query="""
            SELECT count(*) FROM (
                SELECT session_id_normalized
                FROM stg_app_events
                GROUP BY 1
                HAVING session_id_normalized IS NOT NULL
                   AND count(DISTINCT user_id_normalized) > 1
            )
        """,
        severity="warning",
    )
    _check(
        connection,
        checks,
        name="ordered_sessions.have_complete_observed_sequence",
        query="""
            SELECT coalesce(sum(
                sessions_with_all_stages_out_of_order
                + ordered_session_count - sessions_with_all_observed_stages
            ), 0)
            FROM agg_marketing_session_stage_coverage_daily
        """,
        severity="warning",
    )
    _check(
        connection,
        checks,
        name="agg_marketing_session_stage_coverage_daily.grain_is_unique",
        query="""
            SELECT count(*) FROM (
                SELECT order_placed_date_lisbon
                FROM agg_marketing_session_stage_coverage_daily
                GROUP BY 1
                HAVING count(*) > 1
            )
        """,
    )
    _check(
        connection,
        checks,
        name="agg_marketing_session_stage_coverage_daily.event_counts_reconcile",
        query="""
            SELECT abs(
                (SELECT sum(order_placed_event_count)
                 FROM agg_marketing_session_stage_coverage_daily)
                - (SELECT count(*) FROM stg_app_events
                   WHERE event_name_normalized = 'order_placed')
            )
        """,
    )
    _check(
        connection,
        checks,
        name="agg_marketing_promo_code_usage_daily.grain_is_unique",
        query="""
            SELECT count(*) FROM (
                SELECT order_placed_date_lisbon, promo_code_normalized,
                       campaign_promo_id
                FROM agg_marketing_promo_code_usage_daily
                GROUP BY 1, 2, 3
                HAVING count(*) > 1
            )
        """,
    )
    _check(
        connection,
        checks,
        name="agg_marketing_promo_code_usage_daily.event_counts_reconcile",
        query="""
            SELECT abs(
                (SELECT sum(order_placed_event_count)
                 FROM agg_marketing_promo_code_usage_daily)
                - (SELECT count(*) FROM stg_app_events
                   WHERE event_name_normalized = 'order_placed')
            )
        """,
    )
    _check(
        connection,
        checks,
        name="agg_marketing_promo_code_usage_daily.orders_resolve",
        query="""
            SELECT count(*) FROM agg_marketing_promo_code_usage_daily
            WHERE linked_order_count != order_placed_event_count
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
        WITH source_sessions AS (
            SELECT count(DISTINCT session_id_normalized) AS source_session_count
            FROM stg_app_events
        ),
        ordered_sessions AS (
            SELECT count(DISTINCT session_id_normalized) AS ordered_session_count
            FROM stg_app_events
            WHERE event_name_normalized = 'order_placed'
        ),
        event_counts AS (
            SELECT
                count(*) AS event_row_count,
                count(*) FILTER (WHERE event_name_normalized = 'order_placed')
                    AS order_placed_event_count,
                count(*) FILTER (WHERE event_name_normalized = 'checkout_started')
                    AS checkout_event_count,
                count(*) FILTER (
                    WHERE event_name_normalized = 'order_placed'
                      AND promo_code_normalized IS NOT NULL
                ) AS promo_tagged_order_events,
                count(DISTINCT promo_code_normalized) FILTER (
                    WHERE event_name_normalized = 'order_placed'
                      AND promo_code_normalized IS NOT NULL
                ) AS distinct_order_promo_codes
            FROM stg_app_events
        ),
        stage_counts AS (
            SELECT
                sum(sessions_with_all_observed_stages)
                    AS sessions_with_all_observed_stages,
                sum(sessions_with_all_stages_in_order)
                    AS sessions_with_all_stages_in_order,
                sum(sessions_with_all_stages_out_of_order)
                    AS sessions_with_all_stages_out_of_order
            FROM agg_marketing_session_stage_coverage_daily
        )
        SELECT
            source_sessions.source_session_count,
            ordered_sessions.ordered_session_count,
            source_sessions.source_session_count
                - ordered_sessions.ordered_session_count
                AS source_sessions_without_order_placed,
            event_counts.event_row_count,
            event_counts.order_placed_event_count,
            event_counts.checkout_event_count,
            event_counts.promo_tagged_order_events,
            event_counts.distinct_order_promo_codes,
            stage_counts.sessions_with_all_observed_stages,
            stage_counts.sessions_with_all_stages_in_order,
            stage_counts.sessions_with_all_stages_out_of_order
        FROM source_sessions, ordered_sessions, event_counts, stage_counts
        """
    ).fetchall()[0]
    names = (
        "source_session_count",
        "ordered_session_count",
        "source_sessions_without_order_placed",
        "event_row_count",
        "order_placed_event_count",
        "checkout_event_count",
        "promo_tagged_order_events",
        "distinct_order_promo_codes",
        "sessions_with_all_observed_stages",
        "sessions_with_all_stages_in_order",
        "sessions_with_all_stages_out_of_order",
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
        _write_private_json(
            table_dir / "manifest.json",
            {
                "table": table_name,
                "built_at_utc": built_at,
                "row_count": row_count,
                "column_count": len(schema),
                "columns": [{"name": row[0], "type": row[1]} for row in schema],
                "sources": lineage,
            },
        )
    except Exception:
        temporary_path.unlink(missing_ok=True)
        raise
    return {"table": table_name, "row_count": row_count, "column_count": len(schema)}


def run_local_marketing(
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
        for table_name, query in MARKETING_QUERIES.items():
            connection.execute(f"CREATE TEMP VIEW {table_name} AS {query}")
        checks = _evaluate_quality(connection)
        report: dict[str, Any] = {
            "built_at_utc": built_at,
            "output_dir": str(output_dir),
            "status": "failed",
            "definitions": {
                "population": "Sessions containing at least one order_placed event.",
                "interpretation": "Descriptive event-stage completeness only; not app-to-order conversion or unbiased funnel drop-off.",
                "sessionization": "Source session_id; no time-window re-sessionization.",
                "stage_order": list(FUNNEL_STAGES),
                "promotion_scope": "Descriptive promo-code/order linkage only.",
                "campaign_eligibility": "Not tested; no city/date/subtotal eligibility claim.",
                "incrementality": "Not estimated; this extract has no non-converting session population or control group.",
            },
            "source_lineage": lineage,
            "quality": _quality_summary(checks),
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
        description="Build private local marketing aggregates from staged Parquet."
    )
    parser.add_argument("--staging-dir", type=Path, default=DEFAULT_STAGING_DIR)
    parser.add_argument("--output-dir", type=Path, default=DEFAULT_OUTPUT_DIR)
    arguments = parser.parse_args()
    report = run_local_marketing(
        staging_dir=arguments.staging_dir,
        output_dir=arguments.output_dir,
    )
    print(json.dumps(report, indent=2))
    if report["quality"]["error_count"]:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
