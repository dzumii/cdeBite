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
DEFAULT_OUTPUT_DIR = Path.home() / ".local" / "share" / "cdebite" / "marts" / "operations"
INPUT_TABLES = ("stg_orders", "stg_restaurants", "stg_driver_gps_pings")
OUTPUT_TABLES = ("fct_delivery_lifecycle", "agg_delivery_performance_daily")


OPERATIONS_QUERIES = {
    "fct_delivery_lifecycle": """
        WITH gps_by_order AS (
            SELECT
                orders.order_id_normalized,
                count(gps.ping_id_normalized) AS gps_ping_rows_same_order_courier,
                count(DISTINCT gps.ping_id_normalized)
                    AS gps_distinct_ping_ids_same_order_courier,
                count(gps.ping_id_normalized) FILTER (
                    WHERE orders.picked_up_at IS NOT NULL
                      AND orders.delivered_at IS NOT NULL
                      AND gps.ping_timestamp >= orders.picked_up_at
                      AND gps.ping_timestamp <= orders.delivered_at
                ) AS gps_ping_rows_during_pickup_to_delivery,
                count(DISTINCT gps.ping_id_normalized) FILTER (
                    WHERE orders.picked_up_at IS NOT NULL
                      AND orders.delivered_at IS NOT NULL
                      AND gps.ping_timestamp >= orders.picked_up_at
                      AND gps.ping_timestamp <= orders.delivered_at
                ) AS gps_distinct_ping_ids_during_pickup_to_delivery,
                min(abs(date_diff(
                    'second',
                    orders.delivered_at,
                    gps.ping_timestamp
                ))) FILTER (WHERE orders.delivered_at IS NOT NULL)
                    AS nearest_gps_ping_to_delivery_seconds
            FROM stg_orders AS orders
            LEFT JOIN stg_driver_gps_pings AS gps
              ON orders.order_id_normalized = gps.order_id_normalized
             AND orders.courier_id_normalized = gps.courier_id_normalized
            GROUP BY orders.order_id_normalized
        )
        SELECT
            orders.order_id,
            orders.order_id_normalized,
            orders.restaurant_id_normalized,
            restaurants.city AS restaurant_city,
            restaurants.cuisine_type AS restaurant_cuisine_type,
            orders.courier_id_normalized,
            orders.order_status_normalized,
            orders.placed_at,
            orders.preparing_at,
            orders.picked_up_at,
            orders.delivered_at,
            orders.cancelled_at,
            timezone('Europe/Lisbon', orders.placed_at)::DATE
                AS order_date_lisbon,
            CASE
                WHEN orders.placed_at IS NOT NULL
                 AND orders.preparing_at IS NOT NULL
                THEN round(
                    date_diff('microsecond', orders.placed_at, orders.preparing_at)
                    / 60000000.0,
                    2
                )
            END AS order_to_preparing_minutes,
            CASE
                WHEN orders.preparing_at IS NOT NULL
                 AND orders.picked_up_at IS NOT NULL
                THEN round(
                    date_diff('microsecond', orders.preparing_at, orders.picked_up_at)
                    / 60000000.0,
                    2
                )
            END AS preparing_to_pickup_minutes,
            CASE
                WHEN orders.picked_up_at IS NOT NULL
                 AND orders.delivered_at IS NOT NULL
                THEN round(
                    date_diff('microsecond', orders.picked_up_at, orders.delivered_at)
                    / 60000000.0,
                    2
                )
            END AS pickup_to_delivery_minutes,
            CASE
                WHEN orders.placed_at IS NOT NULL
                 AND orders.delivered_at IS NOT NULL
                THEN round(
                    date_diff('microsecond', orders.placed_at, orders.delivered_at)
                    / 60000000.0,
                    2
                )
            END AS order_to_delivery_minutes,
            CASE
                WHEN orders.placed_at IS NOT NULL
                 AND orders.cancelled_at IS NOT NULL
                THEN round(
                    date_diff('microsecond', orders.placed_at, orders.cancelled_at)
                    / 60000000.0,
                    2
                )
            END AS order_to_cancellation_minutes,
            coalesce(gps.gps_ping_rows_same_order_courier, 0)
                AS gps_ping_rows_same_order_courier,
            coalesce(gps.gps_distinct_ping_ids_same_order_courier, 0)
                AS gps_distinct_ping_ids_same_order_courier,
            coalesce(gps.gps_ping_rows_during_pickup_to_delivery, 0)
                AS gps_ping_rows_during_pickup_to_delivery,
            coalesce(gps.gps_distinct_ping_ids_during_pickup_to_delivery, 0)
                AS gps_distinct_ping_ids_during_pickup_to_delivery,
            gps.nearest_gps_ping_to_delivery_seconds
        FROM stg_orders AS orders
        LEFT JOIN stg_restaurants AS restaurants
          ON orders.restaurant_id_normalized = restaurants.restaurant_id_normalized
        LEFT JOIN gps_by_order AS gps
          ON orders.order_id_normalized = gps.order_id_normalized
    """,
    "agg_delivery_performance_daily": """
        SELECT
            order_date_lisbon,
            restaurant_city,
            restaurant_cuisine_type,
            count(*) AS order_count,
            count(*) FILTER (WHERE order_status_normalized = 'delivered')
                AS delivered_order_count,
            count(*) FILTER (WHERE order_status_normalized = 'cancelled')
                AS cancelled_order_count,
            count(*) FILTER (WHERE order_status_normalized = 'picked_up')
                AS picked_up_order_count,
            count(*) FILTER (WHERE order_status_normalized = 'preparing')
                AS preparing_order_count,
            count(*) FILTER (WHERE order_status_normalized = 'placed')
                AS placed_order_count,
            count(*) FILTER (
                WHERE order_status_normalized NOT IN (
                    'delivered', 'cancelled', 'picked_up', 'preparing', 'placed'
                ) OR order_status_normalized IS NULL
            ) AS other_status_order_count,
            median(order_to_preparing_minutes)
                FILTER (WHERE order_to_preparing_minutes IS NOT NULL)
                AS median_order_to_preparing_minutes,
            quantile_cont(order_to_preparing_minutes, 0.9)
                FILTER (WHERE order_to_preparing_minutes IS NOT NULL)
                AS p90_order_to_preparing_minutes,
            median(order_to_delivery_minutes)
                FILTER (WHERE order_status_normalized = 'delivered')
                AS median_order_to_delivery_minutes,
            quantile_cont(order_to_delivery_minutes, 0.9)
                FILTER (WHERE order_status_normalized = 'delivered')
                AS p90_order_to_delivery_minutes,
            median(order_to_cancellation_minutes)
                FILTER (WHERE order_status_normalized = 'cancelled')
                AS median_order_to_cancellation_minutes,
            quantile_cont(order_to_cancellation_minutes, 0.9)
                FILTER (WHERE order_status_normalized = 'cancelled')
                AS p90_order_to_cancellation_minutes,
            median(preparing_to_pickup_minutes)
                FILTER (WHERE preparing_to_pickup_minutes IS NOT NULL)
                AS median_preparing_to_pickup_minutes,
            quantile_cont(preparing_to_pickup_minutes, 0.9)
                FILTER (WHERE preparing_to_pickup_minutes IS NOT NULL)
                AS p90_preparing_to_pickup_minutes,
            median(pickup_to_delivery_minutes)
                FILTER (WHERE order_status_normalized = 'delivered')
                AS median_pickup_to_delivery_minutes,
            quantile_cont(pickup_to_delivery_minutes, 0.9)
                FILTER (WHERE order_status_normalized = 'delivered')
                AS p90_pickup_to_delivery_minutes,
            count(*) FILTER (
                WHERE order_status_normalized = 'delivered'
                  AND gps_ping_rows_same_order_courier > 0
            ) AS delivered_orders_with_same_order_courier_gps
        FROM fct_delivery_lifecycle
        GROUP BY order_date_lisbon, restaurant_city, restaurant_cuisine_type
    """,
}

def _ensure_private_directory(path: Path) -> None:
    path.mkdir(parents=True, exist_ok=True, mode=0o700)
    if path.is_symlink():
        raise PermissionError(f"Refusing to write operations output through symlink: {path}")
    mode = stat.S_IMODE(path.stat().st_mode)
    if mode & 0o077:
        raise PermissionError(
            f"Operations output directory must be private (mode 700): {path}; "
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
        name="fct_delivery_lifecycle.order_id_is_unique_and_non_null",
        query="""
            SELECT count(*) FROM (
                SELECT order_id_normalized
                FROM fct_delivery_lifecycle
                GROUP BY 1
                HAVING order_id_normalized IS NULL OR count(*) > 1
            )
        """,
    )
    _check(
        connection,
        checks,
        name="fct_delivery_lifecycle.row_count_matches_orders",
        query="""
            SELECT abs(
                (SELECT count(*) FROM fct_delivery_lifecycle)
                - (SELECT count(*) FROM stg_orders)
            )
        """,
    )
    _check(
        connection,
        checks,
        name="fct_delivery_lifecycle.restaurant_dimensions_are_unique",
        query="""
            SELECT count(*) FROM (
                SELECT restaurant_id_normalized
                FROM stg_restaurants
                GROUP BY 1
                HAVING restaurant_id_normalized IS NULL OR count(*) > 1
            )
        """,
    )
    _check(
        connection,
        checks,
        name="fct_delivery_lifecycle.orders_resolve_to_restaurants",
        query="""
            SELECT count(*)
            FROM stg_orders AS orders
            LEFT JOIN stg_restaurants AS restaurants
              ON orders.restaurant_id_normalized = restaurants.restaurant_id_normalized
            WHERE restaurants.restaurant_id_normalized IS NULL
        """,
    )
    _check(
        connection,
        checks,
        name="fct_delivery_lifecycle.order_status_is_classified",
        query="""
            SELECT count(*) FROM fct_delivery_lifecycle
            WHERE order_status_normalized NOT IN (
                'delivered', 'cancelled', 'picked_up', 'preparing', 'placed'
            ) OR order_status_normalized IS NULL
        """,
        severity="warning",
    )
    _check(
        connection,
        checks,
        name="fct_delivery_lifecycle.lifecycle_timestamps_are_ordered",
        query="""
            SELECT count(*)
            FROM fct_delivery_lifecycle
            WHERE (placed_at IS NOT NULL AND preparing_at IS NOT NULL
                   AND preparing_at < placed_at)
               OR (preparing_at IS NOT NULL AND picked_up_at IS NOT NULL
                   AND picked_up_at < preparing_at)
               OR (picked_up_at IS NOT NULL AND delivered_at IS NOT NULL
                   AND delivered_at < picked_up_at)
               OR (placed_at IS NOT NULL AND cancelled_at IS NOT NULL
                   AND cancelled_at < placed_at)
        """,
    )
    _check(
        connection,
        checks,
        name="fct_delivery_lifecycle.delivered_orders_have_required_timestamps",
        query="""
            SELECT count(*) FROM fct_delivery_lifecycle
            WHERE order_status_normalized = 'delivered'
              AND (placed_at IS NULL OR preparing_at IS NULL
                   OR picked_up_at IS NULL OR delivered_at IS NULL)
        """,
    )
    _check(
        connection,
        checks,
        name="fct_delivery_lifecycle.status_milestones_are_present",
        query="""
            SELECT count(*) FROM fct_delivery_lifecycle
            WHERE placed_at IS NULL
               OR (order_status_normalized IN ('preparing', 'picked_up', 'delivered')
                   AND preparing_at IS NULL)
               OR (order_status_normalized IN ('picked_up', 'delivered')
                   AND picked_up_at IS NULL)
        """,
    )
    _check(
        connection,
        checks,
        name="fct_delivery_lifecycle.cancelled_orders_have_cancellation_timestamp",
        query="""
            SELECT count(*) FROM fct_delivery_lifecycle
            WHERE order_status_normalized = 'cancelled'
              AND (placed_at IS NULL OR cancelled_at IS NULL)
        """,
    )
    _check(
        connection,
        checks,
        name="fct_delivery_lifecycle.cancelled_orders_have_no_delivery_timestamp",
        query="""
            SELECT count(*) FROM fct_delivery_lifecycle
            WHERE order_status_normalized = 'cancelled'
              AND delivered_at IS NOT NULL
        """,
    )
    _check(
        connection,
        checks,
        name="fct_delivery_lifecycle.delivered_orders_without_gps",
        query="""
            SELECT count(*) FROM fct_delivery_lifecycle
            WHERE order_status_normalized = 'delivered'
              AND gps_ping_rows_same_order_courier = 0
        """,
        severity="warning",
    )
    _check(
        connection,
        checks,
        name="agg_delivery_performance_daily.grain_is_unique",
        query="""
            SELECT count(*) FROM (
                SELECT order_date_lisbon, restaurant_city, restaurant_cuisine_type
                FROM agg_delivery_performance_daily
                GROUP BY 1, 2, 3
                HAVING count(*) > 1
            )
        """,
    )
    _check(
        connection,
        checks,
        name="agg_delivery_performance_daily.order_counts_reconcile",
        query="""
            SELECT abs(
                (SELECT sum(order_count) FROM agg_delivery_performance_daily)
                - (SELECT count(*) FROM fct_delivery_lifecycle)
            )
        """,
    )
    _check(
        connection,
        checks,
        name="agg_delivery_performance_daily.status_counts_reconcile",
        query="""
            SELECT count(*) FROM agg_delivery_performance_daily
            WHERE order_count != delivered_order_count + cancelled_order_count
                              + picked_up_order_count + preparing_order_count
                                            + placed_order_count + other_status_order_count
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


def _coverage_summary(connection: Any) -> dict[str, Any]:
    row = connection.execute(
        """
        SELECT
            count(*) AS order_count,
            count(*) FILTER (WHERE order_status_normalized = 'delivered')
                AS delivered_order_count,
            count(*) FILTER (WHERE order_status_normalized = 'cancelled')
                AS cancelled_order_count,
            count(*) FILTER (
                WHERE order_status_normalized = 'delivered'
                  AND gps_ping_rows_same_order_courier > 0
            ) AS delivered_orders_with_gps,
            count(*) FILTER (
                WHERE order_status_normalized = 'delivered'
                  AND gps_ping_rows_same_order_courier = 0
            ) AS delivered_orders_without_gps,
            sum(gps_ping_rows_same_order_courier)
                FILTER (WHERE order_status_normalized = 'delivered')
                AS raw_gps_ping_rows_for_deliveries,
            sum(gps_distinct_ping_ids_same_order_courier)
                FILTER (WHERE order_status_normalized = 'delivered')
                AS distinct_gps_ping_ids_for_deliveries,
            median(order_to_preparing_minutes)
                FILTER (WHERE order_to_preparing_minutes IS NOT NULL)
                AS median_order_to_preparing_minutes,
            quantile_cont(order_to_preparing_minutes, 0.9)
                FILTER (WHERE order_to_preparing_minutes IS NOT NULL)
                AS p90_order_to_preparing_minutes,
            median(preparing_to_pickup_minutes)
                FILTER (WHERE preparing_to_pickup_minutes IS NOT NULL)
                AS median_preparing_to_pickup_minutes,
            quantile_cont(preparing_to_pickup_minutes, 0.9)
                FILTER (WHERE preparing_to_pickup_minutes IS NOT NULL)
                AS p90_preparing_to_pickup_minutes,
            median(pickup_to_delivery_minutes)
                FILTER (WHERE order_status_normalized = 'delivered')
                AS median_pickup_to_delivery_minutes,
            quantile_cont(pickup_to_delivery_minutes, 0.9)
                FILTER (WHERE order_status_normalized = 'delivered')
                AS p90_pickup_to_delivery_minutes,
            median(order_to_delivery_minutes)
                FILTER (WHERE order_status_normalized = 'delivered')
                AS median_order_to_delivery_minutes,
            quantile_cont(order_to_delivery_minutes, 0.9)
                FILTER (WHERE order_status_normalized = 'delivered')
                AS p90_order_to_delivery_minutes,
            median(order_to_cancellation_minutes)
                FILTER (WHERE order_status_normalized = 'cancelled')
                AS median_order_to_cancellation_minutes,
            quantile_cont(order_to_cancellation_minutes, 0.9)
                FILTER (WHERE order_status_normalized = 'cancelled')
                AS p90_order_to_cancellation_minutes
        FROM fct_delivery_lifecycle
        """
    ).fetchall()[0]
    names = (
        "order_count",
        "delivered_order_count",
        "cancelled_order_count",
        "delivered_orders_with_gps",
        "delivered_orders_without_gps",
        "raw_gps_ping_rows_for_deliveries",
        "distinct_gps_ping_ids_for_deliveries",
        "median_order_to_preparing_minutes",
        "p90_order_to_preparing_minutes",
        "median_preparing_to_pickup_minutes",
        "p90_preparing_to_pickup_minutes",
        "median_pickup_to_delivery_minutes",
        "p90_pickup_to_delivery_minutes",
        "median_order_to_delivery_minutes",
        "p90_order_to_delivery_minutes",
        "median_order_to_cancellation_minutes",
        "p90_order_to_cancellation_minutes",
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


def run_local_operations(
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
        for table_name, query in OPERATIONS_QUERIES.items():
            connection.execute(f"CREATE TEMP VIEW {table_name} AS {query}")
        checks = _evaluate_quality(connection)
        report: dict[str, Any] = {
            "built_at_utc": built_at,
            "output_dir": str(output_dir),
            "status": "failed",
            "timezone_assumption": "Europe/Lisbon for order calendar date",
            "metric_definitions": {
                "order_to_preparing_minutes": "Placed to preparing timestamp; not kitchen preparation duration.",
                "preparing_to_pickup_minutes": "Preparing to pickup; can include courier waiting.",
                "pickup_to_delivery_minutes": "Pickup to delivered timestamp interval.",
                "order_to_delivery_minutes": "Placed to delivered timestamp interval.",
                "daily_grain": "Order placed date in Europe/Lisbon, restaurant city, and restaurant cuisine.",
                "sla": "No promised delivery timestamp is available; no on-time claim is made.",
                "gps": "Same-order and same-courier telemetry counts; raw duplicate pings remain preserved.",
                "restaurant_city": "Restaurant location, not customer delivery location.",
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
        description="Build private local operations marts from staged Parquet."
    )
    parser.add_argument("--staging-dir", type=Path, default=DEFAULT_STAGING_DIR)
    parser.add_argument("--output-dir", type=Path, default=DEFAULT_OUTPUT_DIR)
    arguments = parser.parse_args()
    report = run_local_operations(
        staging_dir=arguments.staging_dir,
        output_dir=arguments.output_dir,
    )
    print(json.dumps(report, indent=2))
    if report["quality"]["error_count"]:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
