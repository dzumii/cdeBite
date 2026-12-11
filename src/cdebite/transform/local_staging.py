from __future__ import annotations

import argparse
import hashlib
import json
import os
import stat
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import duckdb


DEFAULT_RAW_ROOT = Path.home() / ".local" / "share" / "cdebite" / "raw"
DEFAULT_OUTPUT_DIR = Path.home() / ".local" / "share" / "cdebite" / "staged"
POSTGRES_TABLES = (
    "couriers",
    "order_items",
    "orders",
    "payments",
    "restaurants",
    "users",
)
SHEET_TABLES = (
    "courier_shifts",
    "marketing_campaigns",
    "restaurant_contracts",
    "support_refunds",
)
S3_TABLES = ("app_events", "driver_gps_pings")
ALL_STAGE_TABLES = (
    "stg_couriers",
    "stg_order_items",
    "stg_orders",
    "stg_payments",
    "stg_restaurants",
    "stg_users",
    "stg_app_events",
    "stg_driver_gps_pings",
    "stg_courier_shifts",
    "stg_marketing_campaigns",
    "stg_restaurant_contracts",
    "stg_support_refunds",
)


TRANSFORM_QUERIES = {
    "stg_couriers": """
        SELECT
            courier_id,
            lower(trim(courier_id)) AS courier_id_normalized,
            city,
            vehicle_type,
            created_at
        FROM raw_couriers
    """,
    "stg_order_items": """
        SELECT
            order_item_id,
            lower(trim(order_item_id)) AS order_item_id_normalized,
            order_id,
            lower(trim(order_id)) AS order_id_normalized,
            item_name,
            item_category,
            quantity,
            unit_price,
            line_total,
            created_at
        FROM raw_order_items
    """,
    "stg_orders": """
        SELECT
            order_id,
            lower(trim(order_id)) AS order_id_normalized,
            user_id,
            lower(trim(user_id)) AS user_id_normalized,
            restaurant_id,
            lower(trim(restaurant_id)) AS restaurant_id_normalized,
            courier_id,
            lower(trim(courier_id)) AS courier_id_normalized,
            promo_code,
            nullif(upper(trim(promo_code)), '') AS promo_code_normalized,
            order_status,
            lower(trim(order_status)) AS order_status_normalized,
            subtotal_amount,
            delivery_fee,
            discount_amount,
            total_amount,
            placed_at,
            preparing_at,
            picked_up_at,
            delivered_at,
            cancelled_at,
            updated_at,
            'EUR' AS amount_currency_assumption
        FROM raw_orders
    """,
    "stg_payments": """
        SELECT
            payment_id,
            lower(trim(payment_id)) AS payment_id_normalized,
            order_id,
            lower(trim(order_id)) AS order_id_normalized,
            payment_method,
            lower(trim(payment_method)) AS payment_method_normalized,
            payment_status,
            lower(trim(payment_status)) AS payment_status_normalized,
            amount,
            currency,
            upper(trim(currency)) AS currency_normalized,
            attempt_number,
            created_at,
            updated_at
        FROM raw_payments
    """,
    "stg_restaurants": """
        SELECT
            restaurant_id,
            lower(trim(restaurant_id)) AS restaurant_id_normalized,
            restaurant_name,
            cuisine_type,
            city,
            latitude,
            longitude,
            avg_prep_time_mins,
            is_active,
            created_at,
            updated_at
        FROM raw_restaurants
    """,
    "stg_users": """
        SELECT
            user_id,
            lower(trim(user_id)) AS user_id_normalized,
            city,
            signup_at,
            account_status,
            lower(trim(account_status)) AS account_status_normalized,
            updated_at
        FROM raw_users
    """,
    "stg_app_events": """
        SELECT
            event_id,
            lower(trim(event_id)) AS event_id_normalized,
            session_id,
            lower(trim(session_id)) AS session_id_normalized,
            user_id,
            lower(trim(user_id)) AS user_id_normalized,
            order_id,
            lower(trim(order_id)) AS order_id_normalized,
            restaurant_id,
            lower(trim(restaurant_id)) AS restaurant_id_normalized,
            event_name,
            lower(trim(event_name)) AS event_name_normalized,
            event_timestamp,
            ingested_at,
            promo_code,
            nullif(upper(trim(promo_code)), '') AS promo_code_normalized,
            device_platform,
            app_version,
            city,
            event_properties
        FROM raw_app_events
    """,
    "stg_driver_gps_pings": """
        SELECT
            ping_id,
            lower(trim(ping_id)) AS ping_id_normalized,
            courier_id,
            lower(trim(courier_id)) AS courier_id_normalized,
            order_id,
            lower(trim(order_id)) AS order_id_normalized,
            ping_timestamp,
            received_at,
            latitude,
            longitude,
            speed_kmh,
            heading_deg,
            accuracy_m,
            courier_status,
            lower(trim(courier_status)) AS courier_status_normalized,
            battery_pct
        FROM raw_driver_gps_pings
    """,
    "stg_courier_shifts": """
        WITH parsed AS (
            SELECT
                *,
                try_cast(shift_start_ts AS TIMESTAMP) AS shift_start_local_ts,
                try_cast(shift_end_ts AS TIMESTAMP) AS shift_end_local_ts
            FROM raw_courier_shifts
        ),
        localized AS (
            SELECT
                *,
                timezone('Europe/Lisbon', shift_start_local_ts) AS shift_start_candidate_utc,
                timezone('Europe/Lisbon', shift_end_local_ts) AS shift_end_candidate_utc
            FROM parsed
        ),
        flagged AS (
            SELECT
                *,
                shift_start_local_ts IS NOT NULL
                    AND timezone('Europe/Lisbon', shift_start_candidate_utc)
                        != shift_start_local_ts AS shift_start_nonexistent,
                shift_end_local_ts IS NOT NULL
                    AND timezone('Europe/Lisbon', shift_end_candidate_utc)
                        != shift_end_local_ts AS shift_end_nonexistent,
                shift_start_local_ts IS NOT NULL AND (
                    timezone('Europe/Lisbon', shift_start_candidate_utc + INTERVAL '1 hour')
                        = shift_start_local_ts
                    OR timezone('Europe/Lisbon', shift_start_candidate_utc - INTERVAL '1 hour')
                        = shift_start_local_ts
                ) AS shift_start_ambiguous,
                shift_end_local_ts IS NOT NULL AND (
                    timezone('Europe/Lisbon', shift_end_candidate_utc + INTERVAL '1 hour')
                        = shift_end_local_ts
                    OR timezone('Europe/Lisbon', shift_end_candidate_utc - INTERVAL '1 hour')
                        = shift_end_local_ts
                ) AS shift_end_ambiguous
            FROM localized
        )
        SELECT
            shift_id,
            courier_id,
            lower(trim(courier_id)) AS courier_id_normalized,
            city,
            vehicle_type,
            shift_start_ts,
            shift_end_ts,
            shift_start_local_ts,
            shift_end_local_ts,
            CASE
                WHEN shift_start_local_ts IS NULL
                  OR shift_start_nonexistent
                  OR shift_start_ambiguous
                THEN NULL
                ELSE shift_start_candidate_utc
            END AS shift_start_utc,
            CASE
                WHEN shift_end_local_ts IS NULL
                  OR shift_end_nonexistent
                  OR shift_end_ambiguous
                THEN NULL
                ELSE shift_end_candidate_utc
            END AS shift_end_utc,
            shift_start_local_ts IS NULL AS shift_start_parse_failed,
            shift_end_local_ts IS NULL AS shift_end_parse_failed,
            shift_start_nonexistent,
            shift_end_nonexistent,
            shift_start_ambiguous,
            shift_end_ambiguous,
            base_hourly_rate,
            cast(base_hourly_rate AS DECIMAL(18, 2)) AS base_hourly_rate_eur_assumed,
            peak_bonus_per_order,
            cast(peak_bonus_per_order AS DECIMAL(18, 2))
                AS peak_bonus_per_order_eur_assumed,
            'Europe/Lisbon' AS timezone_assumption,
            'EUR' AS compensation_currency_assumption
        FROM flagged
    """,
    "stg_marketing_campaigns": """
        SELECT
            campaign_promo_id,
            campaign_name,
            promo_code,
            nullif(upper(trim(promo_code)), '') AS promo_code_normalized,
            discount_type,
            lower(trim(discount_type)) AS discount_type_normalized,
            discount_value,
            CASE
                WHEN lower(trim(discount_type)) = 'fixed'
                THEN cast(discount_value AS DECIMAL(18, 2))
                ELSE NULL
            END AS fixed_discount_eur_assumed,
            min_order_subtotal,
            cast(min_order_subtotal AS DECIMAL(18, 2))
                AS min_order_subtotal_eur_assumed,
            start_date,
            try_cast(start_date AS DATE) AS campaign_start_date,
            end_date,
            try_cast(end_date AS DATE) AS campaign_end_date,
            target_city,
            upper(trim(target_city)) AS target_city_normalized,
            'EUR' AS monetary_currency_assumption,
            'percentage values are percentage points' AS discount_unit_assumption
        FROM raw_marketing_campaigns
    """,
    "stg_restaurant_contracts": """
        SELECT
            contract_id,
            lower(trim(contract_id)) AS contract_id_normalized,
            restaurant_id,
            lower(trim(restaurant_id)) AS restaurant_id_normalized,
            restaurant_name,
            commission_pct,
            onboarding_fee,
            cast(onboarding_fee AS DECIMAL(18, 2)) AS onboarding_fee_eur_assumed,
            effective_from,
            try_cast(effective_from AS DATE) AS effective_from_date,
            effective_to,
            try_cast(effective_to AS DATE) AS effective_to_date,
            'EUR' AS monetary_currency_assumption,
            'percentage points' AS commission_unit_assumption,
            true AS effective_to_inclusive_assumption
        FROM raw_restaurant_contracts
    """,
    "stg_support_refunds": """
        SELECT
            ticket_id,
            order_id,
            lower(
                regexp_replace(trim(order_id), '^#', '')
            ) AS order_id_normalized,
            reason,
            lower(trim(reason)) AS reason_normalized,
            refund_amount,
            cast(refund_amount AS DECIMAL(18, 2)) AS refund_amount_eur_assumed,
            status,
            lower(trim(status)) AS status_normalized,
            try_cast(created_at AS TIMESTAMPTZ) AS created_at_utc,
            created_at,
            'EUR' AS refund_currency_assumption
        FROM raw_support_refunds
    """,
}


SENSITIVE_EXCLUSIONS = {
    "stg_couriers": ["full_name", "phone_number"],
    "stg_users": ["full_name", "email", "phone_number"],
    "stg_restaurants": ["street_address"],
    "stg_orders": ["delivery_latitude", "delivery_longitude"],
    "stg_payments": ["provider_txn_ref"],
}

def _ensure_private_directory(path: Path) -> None:
    path.mkdir(parents=True, exist_ok=True, mode=0o700)
    if path.is_symlink():
        raise PermissionError(f"Refusing to write staging output through symlink: {path}")
    mode = stat.S_IMODE(path.stat().st_mode)
    if mode & 0o077:
        raise PermissionError(
            f"Staging directory must be private (mode 700): {path}; "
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


def _snapshot_manifest(root: Path, dataset: str) -> tuple[dict[str, Any], Path]:
    dataset_dir = root / dataset
    manifests = sorted(dataset_dir.glob("snapshot=*/manifest.json"))
    if not manifests:
        raise FileNotFoundError(f"Missing local snapshot manifest for {dataset}")
    manifest_path = manifests[-1]
    with manifest_path.open(encoding="utf-8") as file:
        manifest = json.load(file)
    data_path = manifest_path.parent / manifest["data_file"]
    if not data_path.is_file():
        raise FileNotFoundError(f"Missing local Parquet data for {dataset}")
    return manifest, data_path


def _s3_input_files(root: Path, dataset: str) -> tuple[dict[str, Any], list[Path]]:
    dataset_dir = root / "s3" / dataset
    with (dataset_dir / "inventory.json").open(encoding="utf-8") as file:
        inventory = json.load(file)
    objects = inventory["objects"]
    files = [dataset_dir / item["local_file"] for item in objects]
    for path, item in zip(files, objects, strict=True):
        if not path.is_file() or path.stat().st_size != item["source_size_bytes"]:
            raise IOError(f"Local raw S3 object failed validation for {dataset}")
    return inventory, files


def _register_parquet_table(
    connection: Any,
    *,
    table_name: str,
    paths: list[Path],
) -> None:
    if not paths:
        raise FileNotFoundError(f"No local raw files found for {table_name}")
    connection.execute(
        f"""
        CREATE TEMP TABLE {table_name} AS
        SELECT *
        FROM read_parquet(
            ?,
            filename = false,
            hive_partitioning = false,
            union_by_name = true
        )
        """,
        [[str(path) for path in paths]],
    )


def _load_raw_tables(
    connection: Any,
    raw_root: Path,
) -> dict[str, dict[str, Any]]:
    lineage: dict[str, dict[str, Any]] = {}
    for table in POSTGRES_TABLES:
        manifest, data_path = _snapshot_manifest(raw_root / "postgres", table)
        raw_table = f"raw_{table}"
        _register_parquet_table(connection, table_name=raw_table, paths=[data_path])
        lineage[raw_table] = {
            "snapshot_id": data_path.parent.name,
            "content_sha256": manifest["content_sha256"],
            "row_count": manifest["row_count"],
        }
    for table in SHEET_TABLES:
        manifest, data_path = _snapshot_manifest(raw_root / "sheets", table)
        raw_table = f"raw_{table}"
        _register_parquet_table(connection, table_name=raw_table, paths=[data_path])
        lineage[raw_table] = {
            "snapshot_id": data_path.parent.name,
            "content_sha256": manifest["content_sha256"],
            "row_count": manifest["row_count"],
        }
    for table in S3_TABLES:
        inventory, files = _s3_input_files(raw_root, table)
        raw_table = f"raw_{table}"
        _register_parquet_table(connection, table_name=raw_table, paths=files)
        digest = hashlib.sha256(
            "".join(sorted(item["local_sha256"] for item in inventory["objects"])).encode(
                "ascii"
            )
        ).hexdigest()
        lineage[raw_table] = {
            "object_count": inventory["parquet_object_count"],
            "content_sha256": digest,
            "row_count": connection.execute(f"SELECT count(*) FROM {raw_table}")
            .fetchall()[0][0],
        }
    return lineage


def _create_staging_views(connection: Any) -> None:
    for table, query in TRANSFORM_QUERIES.items():
        connection.execute(f"CREATE TEMP VIEW {table} AS {query}")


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
            "status": "pass" if failures == 0 else "fail",
        }
    )


def _key_checks(
    connection: Any,
    checks: list[dict[str, Any]],
    *,
    table: str,
    key: str,
    uuid_key: bool,
    require_unique: bool = True,
) -> None:
    if require_unique:
        _check(
            connection,
            checks,
            name=f"{table}.{key}_normalized_is_unique_and_non_null",
            query=f"""
                SELECT count(*) FROM (
                    SELECT "{key}_normalized"
                    FROM {table}
                    GROUP BY 1
                    HAVING "{key}_normalized" IS NULL OR count(*) > 1
                )
            """,
        )
    if uuid_key:
        _check(
            connection,
            checks,
            name=f"{table}.{key}_normalized_is_uuid",
            query=f"""
                SELECT count(*) FROM {table}
                WHERE "{key}_normalized" IS NOT NULL
                  AND try_cast("{key}_normalized" AS UUID) IS NULL
            """,
        )


def _foreign_key_check(
    connection: Any,
    checks: list[dict[str, Any]],
    *,
    name: str,
    source_table: str,
    source_key: str,
    target_table: str,
    target_key: str,
) -> None:
    _check(
        connection,
        checks,
        name=name,
        query=f"""
            SELECT count(*)
            FROM {source_table} AS source
            LEFT JOIN {target_table} AS target
              ON source."{source_key}_normalized"
                 = target."{target_key}_normalized"
            WHERE source."{source_key}_normalized" IS NOT NULL
              AND target."{target_key}_normalized" IS NULL
        """,
    )


def _evaluate_quality(connection: Any) -> list[dict[str, Any]]:
    checks: list[dict[str, Any]] = []
    primary_keys = (
        ("stg_couriers", "courier_id", True, True),
        ("stg_order_items", "order_item_id", True, True),
        ("stg_orders", "order_id", True, True),
        ("stg_payments", "payment_id", True, True),
        ("stg_restaurants", "restaurant_id", True, True),
        ("stg_users", "user_id", True, True),
        ("stg_app_events", "event_id", True, True),
        ("stg_driver_gps_pings", "ping_id", True, False),
        ("stg_restaurant_contracts", "contract_id", False, True),
    )
    for table, key, is_uuid, require_unique in primary_keys:
        _key_checks(
            connection,
            checks,
            table=table,
            key=key,
            uuid_key=is_uuid,
            require_unique=require_unique,
        )
    for table, key in (
        ("stg_courier_shifts", "shift_id"),
        ("stg_marketing_campaigns", "campaign_promo_id"),
        ("stg_support_refunds", "ticket_id"),
    ):
        _check(
            connection,
            checks,
            name=f"{table}.{key}_is_unique_and_non_null",
            query=f"""
                SELECT count(*) FROM (
                    SELECT "{key}" FROM {table}
                    GROUP BY 1
                    HAVING "{key}" IS NULL OR count(*) > 1
                )
            """,
        )

    relationships = (
        ("orders_user", "stg_orders", "user_id", "stg_users", "user_id"),
        ("orders_restaurant", "stg_orders", "restaurant_id", "stg_restaurants", "restaurant_id"),
        ("orders_courier", "stg_orders", "courier_id", "stg_couriers", "courier_id"),
        ("order_items_order", "stg_order_items", "order_id", "stg_orders", "order_id"),
        ("payments_order", "stg_payments", "order_id", "stg_orders", "order_id"),
        ("app_events_user", "stg_app_events", "user_id", "stg_users", "user_id"),
        ("app_events_order", "stg_app_events", "order_id", "stg_orders", "order_id"),
        ("app_events_restaurant", "stg_app_events", "restaurant_id", "stg_restaurants", "restaurant_id"),
        ("gps_courier", "stg_driver_gps_pings", "courier_id", "stg_couriers", "courier_id"),
        ("gps_order", "stg_driver_gps_pings", "order_id", "stg_orders", "order_id"),
        ("shift_courier", "stg_courier_shifts", "courier_id", "stg_couriers", "courier_id"),
        ("contract_restaurant", "stg_restaurant_contracts", "restaurant_id", "stg_restaurants", "restaurant_id"),
        ("support_refund_order", "stg_support_refunds", "order_id", "stg_orders", "order_id"),
    )
    for name, source, source_key, target, target_key in relationships:
        _foreign_key_check(
            connection,
            checks,
            name=f"{name}_resolves",
            source_table=source,
            source_key=source_key,
            target_table=target,
            target_key=target_key,
        )

    for table, raw_column, parsed_column in (
        ("stg_courier_shifts", "shift_start_ts", "shift_start_local_ts"),
        ("stg_courier_shifts", "shift_end_ts", "shift_end_local_ts"),
        ("stg_marketing_campaigns", "start_date", "campaign_start_date"),
        ("stg_marketing_campaigns", "end_date", "campaign_end_date"),
        ("stg_restaurant_contracts", "effective_from", "effective_from_date"),
        ("stg_restaurant_contracts", "effective_to", "effective_to_date"),
        ("stg_support_refunds", "created_at", "created_at_utc"),
    ):
        _check(
            connection,
            checks,
            name=f"{table}.{raw_column}_parses",
            query=f"""
                SELECT count(*) FROM {table}
                WHERE "{raw_column}" IS NOT NULL AND "{parsed_column}" IS NULL
            """,
        )

    for table, key in (
        ("stg_courier_shifts", "courier_id"),
        ("stg_restaurant_contracts", "restaurant_id"),
        ("stg_support_refunds", "order_id"),
    ):
        _check(
            connection,
            checks,
            name=f"{table}.{key}_normalized_is_uuid",
            query=f"""
                SELECT count(*) FROM {table}
                WHERE "{key}_normalized" IS NOT NULL
                  AND try_cast("{key}_normalized" AS UUID) IS NULL
            """,
        )

    _check(
        connection,
        checks,
        name="app_events.event_properties_is_valid_json",
        query="""
            SELECT count(*) FROM stg_app_events
            WHERE event_properties IS NOT NULL AND NOT json_valid(event_properties)
        """,
    )
    _check(
        connection,
        checks,
        name="driver_gps_pings.duplicate_ping_ids_are_preserved",
        query="SELECT 0",
        severity="info",
    )
    duplicate_ping_rows = _count_failures(
        connection,
        """
        SELECT count(ping_id_normalized) - count(DISTINCT ping_id_normalized)
        FROM stg_driver_gps_pings
        """,
    )
    checks[-1]["failure_count"] = duplicate_ping_rows
    checks[-1]["status"] = "observed" if duplicate_ping_rows else "pass"

    _check(
        connection,
        checks,
        name="courier_shifts.ambiguous_local_times_flagged",
        query="""
            SELECT count(*) FROM stg_courier_shifts
            WHERE (shift_start_ambiguous AND shift_start_utc IS NOT NULL)
               OR (shift_end_ambiguous AND shift_end_utc IS NOT NULL)
        """,
    )
    ambiguous_count = _count_failures(
        connection,
        """
        SELECT count(*) FROM stg_courier_shifts
        WHERE shift_start_ambiguous OR shift_end_ambiguous
        """,
    )
    checks.append(
        {
            "name": "courier_shifts.ambiguous_local_times_require_review",
            "severity": "warning",
            "failure_count": ambiguous_count,
            "status": "warning" if ambiguous_count else "pass",
        }
    )
    _check(
        connection,
        checks,
        name="courier_shifts.nonexistent_local_times_flagged",
        query="""
            SELECT count(*) FROM stg_courier_shifts
            WHERE (shift_start_nonexistent AND shift_start_utc IS NOT NULL)
               OR (shift_end_nonexistent AND shift_end_utc IS NOT NULL)
        """,
    )

    for table, column, valid_values in (
        ("stg_orders", "order_status_normalized", ["delivered", "cancelled", "picked_up", "preparing", "placed"]),
        ("stg_payments", "payment_status_normalized", ["succeeded", "failed"]),
        ("stg_support_refunds", "status_normalized", ["approved", "pending"]),
    ):
        quoted = ", ".join("'" + value.replace("'", "''") + "'" for value in valid_values)
        _check(
            connection,
            checks,
            name=f"{table}.{column}_matches_observed_values",
            query=f"""
                SELECT count(*) FROM {table}
                WHERE "{column}" IS NULL OR "{column}" NOT IN ({quoted})
            """,
            severity="warning",
        )

    for table in ALL_STAGE_TABLES:
        source = table.removeprefix("stg_")
        if source == "driver_gps_pings":
            raw_table = "raw_driver_gps_pings"
        elif source == "app_events":
            raw_table = "raw_app_events"
        elif source in SHEET_TABLES:
            raw_table = f"raw_{source}"
        else:
            raw_table = f"raw_{source}"
        _check(
            connection,
            checks,
            name=f"{table}.row_count_matches_raw",
            query=f"""
                SELECT abs(
                    (SELECT count(*) FROM {table})
                    - (SELECT count(*) FROM {raw_table})
                )
            """,
        )
    return checks


def _source_lineage_for_stage(
    raw_lineage: dict[str, dict[str, Any]],
    stage_table: str,
) -> dict[str, Any]:
    raw_name = "raw_" + stage_table.removeprefix("stg_")
    return raw_lineage[raw_name]


def _write_stage_table(
    connection: Any,
    *,
    stage_table: str,
    output_dir: Path,
    lineage: dict[str, Any],
    built_at: str,
) -> dict[str, Any]:
    table_dir = output_dir / stage_table
    _ensure_private_directory(table_dir)
    descriptor, temporary_name = tempfile.mkstemp(
        prefix=".data-",
        suffix=".parquet.tmp",
        dir=table_dir,
    )
    os.close(descriptor)
    temporary_path = Path(temporary_name)
    data_path = table_dir / "data.parquet"
    manifest_path = table_dir / "manifest.json"
    try:
        relation = connection.sql(f"SELECT * FROM {stage_table}")
        relation.write_parquet(temporary_path, compression="zstd")
        row_count = relation.aggregate("count(*) AS row_count").fetchall()[0][0]
        schema = connection.execute(f"DESCRIBE {stage_table}").fetchall()
        os.chmod(temporary_path, 0o600)
        os.replace(temporary_path, data_path)
        manifest = {
            "table": stage_table,
            "built_at_utc": built_at,
            "row_count": row_count,
            "column_count": len(schema),
            "columns": [{"name": row[0], "type": row[1]} for row in schema],
            "source": lineage,
            "excluded_source_columns": SENSITIVE_EXCLUSIONS.get(stage_table, []),
        }
        _write_private_json(manifest_path, manifest)
    except Exception:
        temporary_path.unlink(missing_ok=True)
        raise
    return {
        "table": stage_table,
        "row_count": row_count,
        "column_count": len(schema),
    }


def _quality_summary(checks: list[dict[str, Any]]) -> dict[str, Any]:
    errors = [
        check
        for check in checks
        if check["severity"] == "error" and check["failure_count"] > 0
    ]
    return {
        "check_count": len(checks),
        "error_count": len(errors),
        "warning_count": sum(
            check["severity"] == "warning" and check["failure_count"] > 0
            for check in checks
        ),
        "checks": checks,
    }


def run_local_staging(
    *,
    raw_root: Path = DEFAULT_RAW_ROOT,
    output_dir: Path = DEFAULT_OUTPUT_DIR,
) -> dict[str, Any]:
    _ensure_private_directory(output_dir)
    connection = duckdb.connect(":memory:")
    connection.execute("SET TimeZone='UTC'")
    built_at = datetime.now(timezone.utc).isoformat(timespec="seconds")
    try:
        lineage = _load_raw_tables(connection, raw_root)
        _create_staging_views(connection)
        checks = _evaluate_quality(connection)
        quality = _quality_summary(checks)
        report: dict[str, Any] = {
            "built_at_utc": built_at,
            "output_dir": str(output_dir),
            "raw_unchanged": True,
            "privacy": "Direct contact and address fields are excluded from staging projections.",
            "assumptions": {
                "monetary_currency": "EUR (provisional)",
                "commission_and_percentage_discount_units": "percentage points (provisional)",
                "shift_timezone": "Europe/Lisbon (provisional)",
                "campaign_and_contract_end_dates": "inclusive (provisional)",
                "support_refunds": "approved amount modeled separately from pending exposure (provisional)",
                "gps_duplicates": "preserved in staging; no deduplication applied",
            },
            "quality": quality,
        }
        _write_private_json(output_dir / "quality_report.json", report)
        if quality["error_count"]:
            return report

        staged_tables = []
        for stage_table in ALL_STAGE_TABLES:
            staged_tables.append(
                _write_stage_table(
                    connection,
                    stage_table=stage_table,
                    output_dir=output_dir,
                    lineage=_source_lineage_for_stage(lineage, stage_table),
                    built_at=built_at,
                )
            )
        report["staged_tables"] = staged_tables
        _write_private_json(output_dir / "quality_report.json", report)
        return report
    finally:
        connection.close()


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Build private local staging Parquet from immutable raw snapshots."
    )
    parser.add_argument("--raw-root", type=Path, default=DEFAULT_RAW_ROOT)
    parser.add_argument("--output-dir", type=Path, default=DEFAULT_OUTPUT_DIR)
    arguments = parser.parse_args()
    report = run_local_staging(
        raw_root=arguments.raw_root,
        output_dir=arguments.output_dir,
    )
    print(json.dumps(report, indent=2))
    if report["quality"]["error_count"]:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
