import json
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from uuid import UUID

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from cdebite.ingestion.postgres.snapshot import (
    _parse_ssm_credentials,
    _fingerprint_value,
    extract_table,
    postgres_type_to_arrow,
)


def test_postgres_type_mapping_preserves_uuid_and_exact_numeric():
    assert postgres_type_to_arrow("uuid", "uuid") == pa.string()
    assert postgres_type_to_arrow("numeric", "numeric", 12, 2) == pa.decimal128(
        12, 2
    )
    assert postgres_type_to_arrow("numeric", "numeric") == pa.string()
    assert postgres_type_to_arrow(
        "timestamp with time zone", "timestamptz"
    ) == pa.timestamp("us", tz="UTC")


def test_fingerprint_encodes_uuid_decimal_and_utc_timestamp():
    value = [
        UUID("00000000-0000-0000-0000-000000000001"),
        Decimal("12.30"),
        datetime(2026, 12, 11, tzinfo=timezone.utc),
    ]

    assert _fingerprint_value(value) == [
        "00000000-0000-0000-0000-000000000001",
        "12.30",
        "2026-12-11T00:00:00+00:00",
    ]


def test_parse_ssm_credentials_uses_secure_postgres_defaults():
    config = _parse_ssm_credentials(
        json.dumps(
            {
                "host": "db.example",
                "database_name": "food",
                "username": "reader",
                "password": "do-not-print",
            }
        )
    )

    assert config["host"] == "db.example"
    assert config["port"] == 5432
    assert config["dbname"] == "food"
    assert config["sslmode"] == "require"
    assert config["password"] == "do-not-print"


@pytest.mark.parametrize(
    "secret",
    ["not-json", "[]", '{"host":"db.example"}'],
)
def test_parse_ssm_credentials_rejects_malformed_or_incomplete_secret(secret):
    with pytest.raises(ValueError):
        _parse_ssm_credentials(secret)


class FakeCursor:
    def __init__(self, *, named=False):
        self.named = named
        self.itersize = None
        self.closed = False
        self.description = []
        self._rows = []
        self._offset = 0

    def execute(self, query, parameters=None):
        if self.named:
            self.description = [("order_id",), ("total_amount",)]
            self._rows = [
                (
                    UUID("00000000-0000-0000-0000-000000000001"),
                    Decimal("12.50"),
                ),
                (
                    UUID("00000000-0000-0000-0000-000000000002"),
                    Decimal("22.00"),
                ),
            ]

    def fetchall(self):
        return [
            ("order_id", "uuid", "uuid", None, None, None, "NO"),
            ("total_amount", "numeric", "numeric", 12, 2, None, "NO"),
        ]

    def fetchmany(self, size):
        batch = self._rows[self._offset : self._offset + size]
        self._offset += len(batch)
        return batch

    def close(self):
        self.closed = True


class FakeConnection:
    def __init__(self):
        self.cursors = []

    def cursor(self, name=None):
        cursor = FakeCursor(named=name is not None)
        self.cursors.append(cursor)
        return cursor


def test_extract_table_streams_private_parquet_and_deduplicates(tmp_path):
    class TestConnection(FakeConnection):
        def cursor(self, name=None):
            cursor = super().cursor(name)
            if name is None:
                cursor.fetchall = lambda: [
                    ("order_id", "uuid", "uuid", None, None, None, "NO"),
                    ("total_amount", "numeric", "numeric", 12, 2, None, "NO"),
                ]
            return cursor

    first = extract_table(
        TestConnection(),
        table="orders",
        output_dir=tmp_path,
        batch_size=1,
    )
    second = extract_table(
        TestConnection(),
        table="orders",
        output_dir=tmp_path,
        batch_size=1,
    )
    snapshot_dir = Path(first["snapshot_dir"])
    manifest = json.loads((snapshot_dir / "manifest.json").read_text())
    table = pq.read_table(snapshot_dir / "data.parquet")

    assert first["changed"] is True
    assert second["changed"] is False
    assert manifest["row_count"] == 2
    assert table.column("order_id").to_pylist() == [
        "00000000-0000-0000-0000-000000000001",
        "00000000-0000-0000-0000-000000000002",
    ]
    assert table.column("total_amount").to_pylist() == [
        Decimal("12.50"),
        Decimal("22.00"),
    ]
    assert snapshot_dir.stat().st_mode & 0o777 == 0o700
    assert (snapshot_dir / "data.parquet").stat().st_mode & 0o777 == 0o600


def test_extract_table_rejects_tables_outside_allowlist(tmp_path):
    with pytest.raises(ValueError, match="approved extraction list"):
        extract_table(FakeConnection(), table="other_table", output_dir=tmp_path)
