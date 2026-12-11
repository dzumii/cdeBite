from __future__ import annotations

import argparse
import hashlib
import json
from datetime import date, datetime, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any

import duckdb


DEFAULT_S3_ROOT = Path.home() / ".local" / "share" / "cdebite" / "raw" / "s3"
DEFAULT_POSTGRES_ROOT = (
    Path.home() / ".local" / "share" / "cdebite" / "raw" / "postgres"
)

EXPECTED_COLUMNS = {
    "app_events": {
        "event_id",
        "session_id",
        "user_id",
        "order_id",
        "restaurant_id",
        "event_name",
        "event_timestamp",
        "ingested_at",
        "promo_code",
        "device_platform",
        "app_version",
        "city",
        "event_properties",
    },
    "driver_gps_pings": {
        "ping_id",
        "courier_id",
        "order_id",
        "ping_timestamp",
        "received_at",
        "latitude",
        "longitude",
        "speed_kmh",
        "heading_deg",
        "accuracy_m",
        "courier_status",
        "battery_pct",
    },
}


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as file:
        for chunk in iter(lambda: file.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _load_source_files(root: Path, dataset: str) -> tuple[dict[str, Any], list[Path]]:
    dataset_dir = root / dataset
    inventory_path = dataset_dir / "inventory.json"
    if not inventory_path.is_file():
        raise FileNotFoundError(f"Missing local S3 inventory for dataset {dataset}")
    with inventory_path.open(encoding="utf-8") as file:
        inventory = json.load(file)

    objects = inventory.get("objects")
    if not isinstance(objects, list) or not objects:
        raise ValueError(f"Local S3 inventory is empty or invalid for {dataset}")
    if inventory.get("parquet_object_count") != len(objects):
        raise ValueError(f"Local S3 inventory count is inconsistent for {dataset}")

    root_resolved = dataset_dir.resolve()
    files: list[Path] = []
    for item in objects:
        relative = Path(item["local_file"])
        if relative.is_absolute() or relative.suffix.lower() != ".parquet":
            raise ValueError(f"Unsafe local Parquet path in {dataset} inventory")
        path = (dataset_dir / relative).resolve()
        if not path.is_relative_to(root_resolved) or not path.is_file():
            raise FileNotFoundError(f"Local Parquet object is missing for {dataset}")
        if path.stat().st_size != item["source_size_bytes"]:
            raise IOError(f"Local Parquet object size mismatch for {dataset}")
        if _sha256_file(path) != item["local_sha256"]:
            raise IOError(f"Local Parquet object hash mismatch for {dataset}")

        object_manifest_path = path.with_name("manifest.json")
        with object_manifest_path.open(encoding="utf-8") as manifest_file:
            object_manifest = json.load(manifest_file)
        if (
            object_manifest.get("source_key") != item["source_key"]
            or object_manifest.get("local_sha256") != item["local_sha256"]
        ):
            raise ValueError(f"Local object manifest mismatch for {dataset}")
        files.append(path)
    return inventory, files


def _create_parquet_table(
    connection: Any,
    table_name: str,
    files: list[Path],
    *,
    include_filename: bool,
) -> None:
    connection.execute(
        f"""
        CREATE TEMP TABLE {table_name} AS
        SELECT *
        FROM read_parquet(
            ?,
            filename = {'true' if include_filename else 'false'},
            hive_partitioning = false,
            union_by_name = true
        )
        """,
        [[str(path) for path in files]],
    )


def _columns(connection: Any, table_name: str) -> set[str]:
    result = connection.execute(f"DESCRIBE {table_name}").fetchall()
    return {row[0] for row in result}


def _validate_schema(connection: Any, dataset: str) -> list[str]:
    actual = _columns(connection, dataset)
    actual_source_columns = actual - {"filename"}
    expected = EXPECTED_COLUMNS[dataset]
    missing = sorted(expected - actual_source_columns)
    unexpected = sorted(actual_source_columns - expected)
    if missing or unexpected or "filename" not in actual:
        raise ValueError(
            f"Parquet schema drift for {dataset}: "
            f"missing={missing}, unexpected={unexpected}"
        )
    return sorted(actual_source_columns)


def _null_counts(connection: Any, table_name: str, columns: list[str]) -> dict[str, int]:
    expressions = ", ".join(
        f'count(*) FILTER (WHERE "{column}" IS NULL) AS "{column}"'
        for column in columns
    )
    row = connection.execute(
        f"SELECT {expressions} FROM {table_name}"
    ).fetchone()
    return dict(zip(columns, row, strict=True))


def _file_summary(connection: Any, table_name: str) -> dict[str, Any]:
    row = connection.execute(
        f"""
        SELECT count(*), min(file_rows), max(file_rows)
        FROM (
            SELECT filename, count(*) AS file_rows
            FROM {table_name}
            GROUP BY filename
        )
        """
    ).fetchone()
    return {
        "file_count": row[0],
        "min_rows_per_file": row[1],
        "max_rows_per_file": row[2],
    }


def _partition_expression() -> str:
    return """try_cast(
        regexp_extract(filename, 'year=([0-9]{4})', 1) || '-' ||
        regexp_extract(filename, 'month=([0-9]{2})', 1) || '-' ||
        regexp_extract(filename, 'day=([0-9]{2})', 1)
        AS DATE
    )"""


def _partition_summary(
    connection: Any,
    table_name: str,
    timestamp_column: str,
) -> dict[str, Any]:
    expression = _partition_expression()
    row = connection.execute(
        f"""
        SELECT
            count(DISTINCT partition_date),
            min(partition_date),
            max(partition_date),
            count(*) FILTER (WHERE partition_date IS NULL),
            count(*) FILTER (
                WHERE partition_date IS NOT NULL
                  AND CAST("{timestamp_column}" AS DATE) != partition_date
            )
        FROM (
            SELECT *, {expression} AS partition_date
            FROM {table_name}
        )
        """
    ).fetchone()
    return {
        "partition_days": row[0],
        "first_partition_date": row[1],
        "last_partition_date": row[2],
        "rows_without_partition_date": row[3],
        "rows_not_matching_partition_date": row[4],
    }


def _profile_events(connection: Any) -> dict[str, Any]:
    columns = _validate_schema(connection, "app_events")
    row = connection.execute(
        """
        SELECT
            count(*) AS rows,
            count(event_id) - count(DISTINCT event_id) AS duplicate_event_id_extras,
            count(*) FILTER (WHERE event_id IS NULL) AS null_event_ids,
            count(*) FILTER (
                WHERE event_properties IS NOT NULL AND NOT json_valid(event_properties)
            ) AS invalid_event_properties_json,
            min(event_timestamp),
            max(event_timestamp),
            min(ingested_at),
            max(ingested_at),
            median(epoch(ingested_at - event_timestamp)),
            quantile_cont(epoch(ingested_at - event_timestamp), 0.95),
            count(*) FILTER (WHERE ingested_at < event_timestamp)
        FROM app_events
        """
    ).fetchone()
    event_counts = connection.execute(
        """
        SELECT event_name, count(*) AS rows
        FROM app_events
        GROUP BY event_name
        ORDER BY event_name
        """
    ).fetchall()
    result = {
        "rows": row[0],
        "duplicate_event_id_extras": row[1],
        "null_event_ids": row[2],
        "invalid_event_properties_json": row[3],
        "first_event_timestamp_utc": row[4],
        "last_event_timestamp_utc": row[5],
        "first_ingested_at_utc": row[6],
        "last_ingested_at_utc": row[7],
        "median_ingestion_lag_seconds": row[8],
        "p95_ingestion_lag_seconds": row[9],
        "negative_ingestion_lag_rows": row[10],
        "null_counts": _null_counts(connection, "app_events", columns),
        "event_name_counts": [
            {"event_name": event_name, "rows": count}
            for event_name, count in event_counts
        ],
        "file_summary": _file_summary(connection, "app_events"),
        "partition_summary": _partition_summary(
            connection,
            "app_events",
            "event_timestamp",
        ),
    }
    return result


def _profile_gps(connection: Any) -> dict[str, Any]:
    columns = _validate_schema(connection, "driver_gps_pings")
    row = connection.execute(
        """
        SELECT
            count(*) AS rows,
            count(ping_id) - count(DISTINCT ping_id) AS duplicate_ping_id_extras,
            count(*) FILTER (WHERE ping_id IS NULL) AS null_ping_ids,
            min(ping_timestamp),
            max(ping_timestamp),
            median(epoch(received_at - ping_timestamp)),
            quantile_cont(epoch(received_at - ping_timestamp), 0.95),
            count(*) FILTER (WHERE received_at < ping_timestamp),
            count(*) FILTER (
                WHERE latitude IS NOT NULL AND longitude IS NOT NULL
                  AND (latitude NOT BETWEEN -90 AND 90
                       OR longitude NOT BETWEEN -180 AND 180)
            ),
            count(*) FILTER (WHERE speed_kmh < 0),
            count(*) FILTER (WHERE heading_deg < 0 OR heading_deg > 360),
            count(*) FILTER (WHERE accuracy_m < 0),
            count(*) FILTER (WHERE battery_pct NOT BETWEEN 0 AND 100)
        FROM driver_gps_pings
        """
    ).fetchone()
    duplicate_summary = connection.execute(
        """
        SELECT
            count(*) FILTER (WHERE files > 1),
            count(*) FILTER (WHERE telemetry_versions > 1),
            count(*) FILTER (WHERE received_at_versions > 1)
        FROM (
            SELECT
                ping_id,
                count(DISTINCT filename) AS files,
                count(DISTINCT received_at) AS received_at_versions,
                count(DISTINCT to_json(struct_pack(
                    courier_id := courier_id,
                    order_id := order_id,
                    ping_timestamp := ping_timestamp,
                    latitude := latitude,
                    longitude := longitude,
                    speed_kmh := speed_kmh,
                    heading_deg := heading_deg,
                    accuracy_m := accuracy_m,
                    courier_status := courier_status,
                    battery_pct := battery_pct
                ))) AS telemetry_versions
            FROM driver_gps_pings
            WHERE ping_id IS NOT NULL
            GROUP BY ping_id
            HAVING count(*) > 1
        )
        """
    ).fetchone()
    result = {
        "rows": row[0],
        "duplicate_ping_id_extras": row[1],
        "null_ping_ids": row[2],
        "duplicate_ping_ids_across_files": duplicate_summary[0],
        "duplicate_ping_ids_with_telemetry_conflicts": duplicate_summary[1],
        "duplicate_ping_ids_with_multiple_received_at": duplicate_summary[2],
        "first_ping_timestamp_utc": row[3],
        "last_ping_timestamp_utc": row[4],
        "median_arrival_lag_seconds": row[5],
        "p95_arrival_lag_seconds": row[6],
        "negative_arrival_lag_rows": row[7],
        "invalid_coordinate_pairs": row[8],
        "negative_speed_rows": row[9],
        "out_of_range_heading_rows": row[10],
        "negative_accuracy_rows": row[11],
        "out_of_range_battery_rows": row[12],
        "null_counts": _null_counts(connection, "driver_gps_pings", columns),
        "file_summary": _file_summary(connection, "driver_gps_pings"),
        "partition_summary": _partition_summary(
            connection,
            "driver_gps_pings",
            "ping_timestamp",
        ),
    }
    return result


def _latest_postgres_snapshot(root: Path, table: str) -> Path:
    manifests = sorted((root / table).glob("snapshot=*/manifest.json"))
    if not manifests:
        raise FileNotFoundError(f"Missing local PostgreSQL snapshot for {table}")
    with manifests[-1].open(encoding="utf-8") as file:
        manifest = json.load(file)
    path = manifests[-1].parent / manifest["data_file"]
    if not path.is_file():
        raise FileNotFoundError(f"Local PostgreSQL Parquet file is missing for {table}")
    return path


def _profile_cross_source_keys(
    connection: Any,
    postgres_root: Path,
) -> list[dict[str, Any]]:
    postgres_tables = {
        "users": ("app_events", "user_id", "users", "user_id"),
        "orders": ("app_events", "order_id", "orders", "order_id"),
        "restaurants": ("app_events", "restaurant_id", "restaurants", "restaurant_id"),
        "couriers": ("driver_gps_pings", "courier_id", "couriers", "courier_id"),
        "orders_for_gps": (
            "driver_gps_pings",
            "order_id",
            "orders",
            "order_id",
        ),
    }
    loaded: set[str] = set()
    for _, _, postgres_table, _ in postgres_tables.values():
        if postgres_table not in loaded:
            path = _latest_postgres_snapshot(postgres_root, postgres_table)
            connection.execute(
                f"""
                CREATE TEMP TABLE postgres_{postgres_table} AS
                SELECT * FROM read_parquet(?, union_by_name = true)
                """,
                [[str(path)]],
            )
            loaded.add(postgres_table)

    results = []
    for label, (source_table, source_key, postgres_table, postgres_key) in (
        postgres_tables.items()
    ):
        row = connection.execute(
            f"""
            SELECT
                count(*) FILTER (WHERE source."{source_key}" IS NOT NULL),
                count(*) FILTER (
                    WHERE source."{source_key}" IS NOT NULL
                      AND target."{postgres_key}" IS NULL
                )
            FROM {source_table} AS source
            LEFT JOIN postgres_{postgres_table} AS target
              ON source."{source_key}" = target."{postgres_key}"
            """
        ).fetchone()
        results.append(
            {
                "relationship": (
                    f"{source_table}.{source_key} -> "
                    f"postgres.{postgres_table}.{postgres_key}"
                ),
                "non_null_source_rows": row[0],
                "unmatched_source_rows": row[1],
            }
        )
    return results


def _json_default(value: Any) -> Any:
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, Decimal):
        return str(value)
    raise TypeError(f"Cannot serialize profile value of type {type(value).__name__}")


def profile_local_sources(
    *,
    s3_root: Path = DEFAULT_S3_ROOT,
    postgres_root: Path = DEFAULT_POSTGRES_ROOT,
) -> dict[str, Any]:
    connection = duckdb.connect(":memory:")
    connection.execute("SET TimeZone='UTC'")
    try:
        inventories: dict[str, dict[str, Any]] = {}
        for dataset in EXPECTED_COLUMNS:
            inventory, files = _load_source_files(s3_root, dataset)
            inventories[dataset] = inventory
            _create_parquet_table(
                connection,
                dataset,
                files,
                include_filename=True,
            )

        profiles = {
            "app_events": _profile_events(connection),
            "driver_gps_pings": _profile_gps(connection),
        }
        for dataset, profile in profiles.items():
            inventory = inventories[dataset]
            profile["source_object_count"] = inventory["parquet_object_count"]
            profile["source_total_bytes"] = inventory["total_size_bytes"]
            modified = [
                item["source_last_modified_utc"]
                for item in inventory["objects"]
            ]
            profile["first_source_modified_utc"] = min(modified)
            profile["last_source_modified_utc"] = max(modified)

        cross_source_keys = _profile_cross_source_keys(connection, postgres_root)
        return {
            "profiled_at_utc": datetime.now(timezone.utc).isoformat(
                timespec="seconds"
            ),
            "tool": "duckdb",
            "duckdb_version": duckdb.__version__,
            "datasets": profiles,
            "cross_source_key_checks": cross_source_keys,
        }
    finally:
        connection.close()


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Profile local S3 Parquet and PostgreSQL snapshots using aggregate checks."
    )
    parser.add_argument("--s3-root", type=Path, default=DEFAULT_S3_ROOT)
    parser.add_argument("--postgres-root", type=Path, default=DEFAULT_POSTGRES_ROOT)
    arguments = parser.parse_args()
    report = profile_local_sources(
        s3_root=arguments.s3_root,
        postgres_root=arguments.postgres_root,
    )
    print(json.dumps(report, indent=2, default=_json_default))


if __name__ == "__main__":
    main()
