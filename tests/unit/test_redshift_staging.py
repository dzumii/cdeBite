import io
import json

import pytest

from cdebite.transform.staging_contract import ALL_STAGE_TABLES
from cdebite.warehouse.redshift_staging import (
    copy_table_sql,
    parse_staged_table,
    redshift_type,
    load_staged_tables,
)


class MemoryS3:
    def __init__(self, manifests):
        self.manifests = manifests
        self.requested_keys = []

    def get_object(self, *, Bucket, Key):
        self.requested_keys.append(Key)
        table_name = Key.split("/")[-2]
        body = json.dumps(self.manifests[table_name]).encode()
        return {"Body": io.BytesIO(body)}

    def head_object(self, *, Bucket, Key):
        self.requested_keys.append(Key)
        return {"ContentLength": 1}


class FakeCursor:
    def __init__(self, connection):
        self.connection = connection
        self.rows = []

    def execute(self, sql, parameters=None):
        self.connection.statements.append((sql, parameters))
        if "information_schema.columns" in sql:
            id_type = "INTEGER" if self.connection.schema_mismatch else "BIGINT"
            self.rows = [
                ("id", id_type, 64, 0, None),
                ("created_at", "TIMESTAMP WITHOUT TIME ZONE", None, None, None),
            ]
        elif sql.startswith("SELECT COUNT(*)"):
            self.rows = [(self.connection.loaded_row_count,)]

    def fetchall(self):
        return self.rows

    def fetchone(self):
        return self.rows[0]

    def close(self):
        pass


class FakeConnection:
    def __init__(self, loaded_row_count=3, schema_mismatch=False):
        self.autocommit = True
        self.loaded_row_count = loaded_row_count
        self.schema_mismatch = schema_mismatch
        self.statements = []
        self.commits = 0
        self.rollbacks = 0

    def cursor(self):
        return FakeCursor(self)

    def commit(self):
        self.commits += 1

    def rollback(self):
        self.rollbacks += 1


def _manifests(row_count=3):
    return {
        table: {
            "table": table,
            "row_count": row_count,
            "columns": [
                {"name": "id", "type": "BIGINT"},
                {"name": "created_at", "type": "TIMESTAMP WITH TIME ZONE"},
            ],
        }
        for table in ALL_STAGE_TABLES
    }


def test_redshift_type_maps_timezone_and_decimal_types():
    assert redshift_type("TIMESTAMP WITH TIME ZONE") == "TIMESTAMP"
    assert redshift_type("DECIMAL(18, 2)") == "DECIMAL(18,2)"
    with pytest.raises(ValueError, match="Unsupported"):
        redshift_type("STRUCT")


def test_staged_manifest_and_copy_statement_are_validated():
    table_name = ALL_STAGE_TABLES[0]
    manifest = _manifests()[table_name]
    parsed = parse_staged_table(table_name, json.dumps(manifest).encode())
    sql = copy_table_sql(
        table=parsed,
        bucket="project-raw",
        prefix="warehouse/staging/current",
        copy_role_arn="arn:aws:iam::123456789012:role/redshift-copy",
    )

    assert parsed.row_count == 3
    assert parsed.columns == (
        ("id", "BIGINT"),
        ("created_at", "TIMESTAMP"),
    )
    assert (
        sql
        == 'COPY "raw_stage"."stg_couriers" FROM '
        "'s3://project-raw/warehouse/staging/current/stg_couriers/data.parquet' "
        "IAM_ROLE 'arn:aws:iam::123456789012:role/redshift-copy' "
        "FORMAT AS PARQUET"
    )

    manifest["row_count"] = True
    with pytest.raises(ValueError, match="Invalid row count"):
        parse_staged_table(table_name, json.dumps(manifest).encode())


def test_load_staged_tables_replaces_all_tables_in_one_transaction():
    s3 = MemoryS3(_manifests())
    connection = FakeConnection()

    result = load_staged_tables(
        s3,
        connection,
        bucket="project-raw",
        prefix="warehouse/staging/current",
        copy_role_arn="arn:aws:iam::123456789012:role/redshift-copy",
    )

    assert len(result) == len(ALL_STAGE_TABLES)
    assert all(table["row_count"] == 3 for table in result)
    assert connection.commits == 1
    assert connection.rollbacks == 0
    assert connection.autocommit is True
    assert sum(sql.startswith("COPY ") for sql, _ in connection.statements) == len(
        ALL_STAGE_TABLES
    )
    assert sum(sql.startswith("DELETE ") for sql, _ in connection.statements) == len(
        ALL_STAGE_TABLES
    )


def test_load_staged_tables_rolls_back_on_row_count_mismatch():
    s3 = MemoryS3(_manifests())
    connection = FakeConnection(loaded_row_count=2)

    with pytest.raises(RuntimeError, match="row count mismatch"):
        load_staged_tables(
            s3,
            connection,
            bucket="project-raw",
            prefix="warehouse/staging/current",
            copy_role_arn="arn:aws:iam::123456789012:role/redshift-copy",
        )

    assert connection.commits == 0
    assert connection.rollbacks == 1
    assert connection.autocommit is True


def test_load_staged_tables_rejects_existing_type_drift():
    s3 = MemoryS3(_manifests())
    connection = FakeConnection(schema_mismatch=True)

    with pytest.raises(ValueError, match="schema drift"):
        load_staged_tables(
            s3,
            connection,
            bucket="project-raw",
            prefix="warehouse/staging/current",
            copy_role_arn="arn:aws:iam::123456789012:role/redshift-copy",
        )

    assert connection.commits == 0
    assert connection.rollbacks == 0
    assert connection.autocommit is True
