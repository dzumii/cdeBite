import hashlib
import json
from datetime import datetime
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from cdebite.ingestion.s3.profile import (
    _load_source_files,
    profile_local_sources,
)


SOURCE_LAST_MODIFIED = "2026-11-25T21:25:22+00:00"


def _write_source_dataset(root: Path, dataset: str, prefix: str, table: pa.Table):
    source_key = (
        f"{prefix}year=2026/month=10/day=01/"
        f"part-000.snappy.parquet"
    )
    relative_path = (
        "objects/year=2026/month=10/day=01/"
        "part-000.snappy.parquet/version=abc/data.parquet"
    )
    data_path = root / dataset / relative_path
    data_path.parent.mkdir(parents=True)
    pq.write_table(table, data_path)
    data_hash = hashlib.sha256(data_path.read_bytes()).hexdigest()
    object_manifest = {
        "source_key": source_key,
        "local_sha256": data_hash,
    }
    (data_path.parent / "manifest.json").write_text(json.dumps(object_manifest))
    inventory = {
        "parquet_object_count": 1,
        "total_size_bytes": data_path.stat().st_size,
        "objects": [
            {
                "source_key": source_key,
                "source_size_bytes": data_path.stat().st_size,
                "source_last_modified_utc": SOURCE_LAST_MODIFIED,
                "local_sha256": data_hash,
                "local_file": relative_path,
            }
        ],
    }
    (root / dataset / "inventory.json").write_text(json.dumps(inventory))


def _s3_fixtures(root: Path):
    events = pa.table(
        {
            "event_id": ["event-1", "event-2"],
            "session_id": ["session-1", "session-2"],
            "user_id": ["user-1", "user-missing"],
            "order_id": ["order-1", None],
            "restaurant_id": ["restaurant-1", None],
            "event_name": ["order_placed", "app_opened"],
            "event_timestamp": [
                datetime(2026, 10, 1, 10),
                datetime(2026, 10, 1, 11),
            ],
            "ingested_at": [
                datetime(2026, 10, 1, 10, 0, 4),
                datetime(2026, 10, 1, 11, 0, 5),
            ],
            "promo_code": [None, None],
            "device_platform": ["ios", "android"],
            "app_version": ["1.0", "1.0"],
            "city": ["Lisbon", "Porto"],
            "event_properties": ['{"valid":true}', "{bad json"],
        }
    )
    gps = pa.table(
        {
            "ping_id": ["ping-1", "ping-1"],
            "courier_id": ["courier-1", "courier-1"],
            "order_id": ["order-1", "order-1"],
            "ping_timestamp": [
                datetime(2026, 10, 1, 10),
                datetime(2026, 10, 1, 10),
            ],
            "received_at": [
                datetime(2026, 10, 1, 10, 0, 4),
                datetime(2026, 10, 1, 10, 0, 5),
            ],
            "latitude": [38.7, 38.7],
            "longitude": [-9.1, -9.1],
            "speed_kmh": [10.0, 10.0],
            "heading_deg": [90.0, 90.0],
            "accuracy_m": [5.0, 5.0],
            "courier_status": ["delivering", "delivering"],
            "battery_pct": [80, 80],
        }
    )
    _write_source_dataset(root, "app_events", "cdebite/app_events/", events)
    _write_source_dataset(
        root,
        "driver_gps_pings",
        "cdebite/driver_gps_pings/",
        gps,
    )


def _postgres_fixtures(root: Path):
    for table, key, value in (
        ("users", "user_id", "user-1"),
        ("orders", "order_id", "order-1"),
        ("restaurants", "restaurant_id", "restaurant-1"),
        ("couriers", "courier_id", "courier-1"),
    ):
        snapshot_dir = root / table / "snapshot=20261211T000000Z_test"
        snapshot_dir.mkdir(parents=True)
        data_file = "data.parquet"
        pq.write_table(pa.table({key: [value]}), snapshot_dir / data_file)
        (snapshot_dir / "manifest.json").write_text(
            json.dumps({"data_file": data_file})
        )


def test_profile_reports_aggregate_quality_and_cross_source_key_checks(tmp_path):
    s3_root = tmp_path / "s3"
    postgres_root = tmp_path / "postgres"
    _s3_fixtures(s3_root)
    _postgres_fixtures(postgres_root)

    report = profile_local_sources(
        s3_root=s3_root,
        postgres_root=postgres_root,
    )

    events = report["datasets"]["app_events"]
    gps = report["datasets"]["driver_gps_pings"]
    checks = {
        item["relationship"]: item
        for item in report["cross_source_key_checks"]
    }
    assert events["rows"] == 2
    assert events["duplicate_event_id_extras"] == 0
    assert events["invalid_event_properties_json"] == 1
    assert events["partition_summary"]["rows_not_matching_partition_date"] == 0
    assert gps["rows"] == 2
    assert gps["duplicate_ping_id_extras"] == 1
    assert gps["duplicate_ping_ids_across_files"] == 0
    assert gps["duplicate_ping_ids_with_telemetry_conflicts"] == 0
    assert gps["duplicate_ping_ids_with_multiple_received_at"] == 1
    assert gps["partition_summary"]["rows_without_partition_date"] == 0
    assert checks["app_events.user_id -> postgres.users.user_id"][
        "unmatched_source_rows"
    ] == 1
    assert checks[
        "driver_gps_pings.order_id -> postgres.orders.order_id"
    ]["unmatched_source_rows"] == 0


def test_load_source_files_detects_local_hash_mismatch(tmp_path):
    s3_root = tmp_path / "s3"
    _s3_fixtures(s3_root)
    dataset_dir = s3_root / "app_events"
    inventory = json.loads((dataset_dir / "inventory.json").read_text())
    data_path = dataset_dir / inventory["objects"][0]["local_file"]
    data_path.write_bytes(b"x" * data_path.stat().st_size)

    with pytest.raises(IOError, match="hash mismatch"):
        _load_source_files(s3_root, "app_events")


def test_profile_requires_expected_parquet_schema(tmp_path):
    s3_root = tmp_path / "s3"
    _s3_fixtures(s3_root)
    dataset_dir = s3_root / "app_events"
    inventory = json.loads((dataset_dir / "inventory.json").read_text())
    data_path = dataset_dir / inventory["objects"][0]["local_file"]
    pq.write_table(pa.table({"unexpected": [1]}), data_path)
    updated_hash = hashlib.sha256(data_path.read_bytes()).hexdigest()
    inventory["objects"][0]["local_sha256"] = updated_hash
    inventory["objects"][0]["source_size_bytes"] = data_path.stat().st_size
    manifest_path = data_path.with_name("manifest.json")
    manifest = json.loads(manifest_path.read_text())
    manifest["local_sha256"] = updated_hash
    manifest_path.write_text(json.dumps(manifest))
    (dataset_dir / "inventory.json").write_text(json.dumps(inventory))

    with pytest.raises(ValueError, match="Parquet schema drift"):
        profile_local_sources(
            s3_root=s3_root,
            postgres_root=tmp_path / "postgres",
        )
