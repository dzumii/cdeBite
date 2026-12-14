from __future__ import annotations

import json
import re
from dataclasses import dataclass
from typing import Any

from cdebite.transform.staging_contract import ALL_STAGE_TABLES


STAGING_SCHEMA = "raw_stage"
IDENTIFIER_PATTERN = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
DECIMAL_PATTERN = re.compile(r"^(?:DECIMAL|NUMERIC)\((\d+),\s*(\d+)\)$", re.IGNORECASE)
BUCKET_PATTERN = re.compile(r"^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$")
PREFIX_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_./=-]*$")
ROLE_ARN_PATTERN = re.compile(r"^arn:aws:iam::\d{12}:role/[A-Za-z0-9+=,.@_/-]+$")


@dataclass(frozen=True)
class StagedTable:
    name: str
    columns: tuple[tuple[str, str], ...]
    row_count: int


def redshift_type(duckdb_type: str) -> str:
    normalized_type = duckdb_type.strip().upper()
    if normalized_type == "VARCHAR":
        return "VARCHAR(65535)"
    if normalized_type == "TIMESTAMP WITH TIME ZONE":
        return "TIMESTAMP"

    decimal_match = DECIMAL_PATTERN.fullmatch(normalized_type)
    if decimal_match:
        precision, scale = (int(value) for value in decimal_match.groups())
        if not 1 <= precision <= 38 or not 0 <= scale <= precision:
            raise ValueError(f"Unsupported decimal type: {duckdb_type}")
        return f"DECIMAL({precision},{scale})"

    supported_types = {
        "BOOLEAN": "BOOLEAN",
        "DATE": "DATE",
        "DOUBLE": "DOUBLE PRECISION",
        "BIGINT": "BIGINT",
        "INTEGER": "INTEGER",
        "SMALLINT": "SMALLINT",
        "TIMESTAMP": "TIMESTAMP",
        "TIMESTAMP WITHOUT TIME ZONE": "TIMESTAMP",
    }
    try:
        return supported_types[normalized_type]
    except KeyError as error:
        raise ValueError(f"Unsupported staged column type: {duckdb_type}") from error


def parse_staged_table(table_name: str, manifest_bytes: bytes) -> StagedTable:
    if table_name not in ALL_STAGE_TABLES:
        raise ValueError(f"Unexpected staged table: {table_name}")
    try:
        manifest = json.loads(manifest_bytes)
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise ValueError(f"Invalid staging manifest for {table_name}") from error
    if not isinstance(manifest, dict) or manifest.get("table") != table_name:
        raise ValueError(f"Staging manifest does not match expected table {table_name}")

    row_count = manifest.get("row_count")
    if not isinstance(row_count, int) or isinstance(row_count, bool) or row_count < 0:
        raise ValueError(f"Invalid row count in staging manifest for {table_name}")

    raw_columns = manifest.get("columns")
    if not isinstance(raw_columns, list) or not raw_columns:
        raise ValueError(f"Invalid column list in staging manifest for {table_name}")

    columns: list[tuple[str, str]] = []
    seen_columns: set[str] = set()
    for column in raw_columns:
        if not isinstance(column, dict):
            raise ValueError(f"Invalid column entry in staging manifest for {table_name}")
        name = column.get("name")
        data_type = column.get("type")
        if (
            not isinstance(name, str)
            or not IDENTIFIER_PATTERN.fullmatch(name)
            or name in seen_columns
            or not isinstance(data_type, str)
        ):
            raise ValueError(f"Invalid column definition in staging manifest for {table_name}")
        seen_columns.add(name)
        columns.append((name, redshift_type(data_type)))

    return StagedTable(table_name, tuple(columns), row_count)


def create_table_sql(table: StagedTable) -> str:
    columns = ", ".join(
        f'"{name}" {data_type}' for name, data_type in table.columns
    )
    return f'CREATE TABLE IF NOT EXISTS "{STAGING_SCHEMA}"."{table.name}" ({columns})'


def copy_table_sql(
    *,
    table: StagedTable,
    bucket: str,
    prefix: str,
    copy_role_arn: str,
) -> str:
    if not BUCKET_PATTERN.fullmatch(bucket):
        raise ValueError("Invalid S3 bucket name for Redshift loading")
    if (
        not PREFIX_PATTERN.fullmatch(prefix)
        or any(part in {"", ".", ".."} for part in prefix.split("/"))
    ):
        raise ValueError("Invalid S3 prefix for Redshift loading")
    if not ROLE_ARN_PATTERN.fullmatch(copy_role_arn):
        raise ValueError("Invalid Redshift COPY IAM role ARN")

    source_uri = f"s3://{bucket}/{prefix}/{table.name}/data.parquet"
    return (
        f'COPY "{STAGING_SCHEMA}"."{table.name}" FROM \'{source_uri}\' '
        f"IAM_ROLE '{copy_role_arn}' FORMAT AS PARQUET"
    )


def _read_manifest(s3: Any, *, bucket: str, prefix: str, table_name: str) -> StagedTable:
    response = s3.get_object(
        Bucket=bucket,
        Key=f"{prefix}/{table_name}/manifest.json",
    )
    body = response["Body"]
    try:
        return parse_staged_table(table_name, body.read())
    finally:
        body.close()


def _assert_table_schema(cursor: Any, table: StagedTable) -> None:
    cursor.execute(
        """
        SELECT
            column_name,
            data_type,
            numeric_precision,
            numeric_scale,
            character_maximum_length
        FROM information_schema.columns
        WHERE table_schema = %s AND table_name = %s
        ORDER BY ordinal_position
        """,
        (STAGING_SCHEMA, table.name),
    )
    actual_columns = cursor.fetchall()
    schema_matches = len(actual_columns) == len(table.columns)
    if schema_matches:
        for actual, (expected_name, expected_type) in zip(
            actual_columns,
            table.columns,
            strict=True,
        ):
            actual_name, actual_type, precision, scale, character_length = actual
            normalized_actual_type = actual_type.upper()
            normalized_expected_type = expected_type.upper()
            if normalized_expected_type.startswith("VARCHAR("):
                type_matches = (
                    normalized_actual_type == "CHARACTER VARYING"
                    and character_length
                    == int(normalized_expected_type.removeprefix("VARCHAR(")[:-1])
                )
            elif normalized_expected_type.startswith("DECIMAL("):
                expected_precision, expected_scale = (
                    int(value)
                    for value in normalized_expected_type.removeprefix(
                        "DECIMAL("
                    )[:-1].split(",")
                )
                type_matches = (
                    normalized_actual_type == "NUMERIC"
                    and precision == expected_precision
                    and scale == expected_scale
                )
            else:
                expected_data_type = {
                    "TIMESTAMP": "TIMESTAMP WITHOUT TIME ZONE",
                }.get(normalized_expected_type, normalized_expected_type)
                type_matches = normalized_actual_type == expected_data_type
            if actual_name != expected_name or not type_matches:
                schema_matches = False
                break

    if not schema_matches:
        raise ValueError(
            f"Redshift schema drift for {STAGING_SCHEMA}.{table.name}: "
            f"expected columns {table.columns}, found {actual_columns}"
        )


def load_staged_tables(
    s3: Any,
    connection: Any,
    *,
    bucket: str,
    prefix: str,
    copy_role_arn: str,
) -> list[dict[str, int | str]]:
    if not BUCKET_PATTERN.fullmatch(bucket):
        raise ValueError("Invalid S3 bucket name for Redshift loading")
    if (
        not PREFIX_PATTERN.fullmatch(prefix)
        or any(part in {"", ".", ".."} for part in prefix.split("/"))
    ):
        raise ValueError("Invalid S3 prefix for Redshift loading")
    if not ROLE_ARN_PATTERN.fullmatch(copy_role_arn):
        raise ValueError("Invalid Redshift COPY IAM role ARN")

    tables = [
        _read_manifest(s3, bucket=bucket, prefix=prefix, table_name=table_name)
        for table_name in ALL_STAGE_TABLES
    ]
    for table in tables:
        s3.head_object(
            Bucket=bucket,
            Key=f"{prefix}/{table.name}/data.parquet",
        )

    original_autocommit = connection.autocommit
    cursor = connection.cursor()
    try:
        connection.autocommit = True
        cursor.execute(f'CREATE SCHEMA IF NOT EXISTS "{STAGING_SCHEMA}"')
        for table in tables:
            cursor.execute(create_table_sql(table))
            _assert_table_schema(cursor, table)

        connection.autocommit = False
        try:
            for table in tables:
                cursor.execute(f'DELETE FROM "{STAGING_SCHEMA}"."{table.name}"')
            for table in tables:
                cursor.execute(
                    copy_table_sql(
                        table=table,
                        bucket=bucket,
                        prefix=prefix,
                        copy_role_arn=copy_role_arn,
                    )
                )
                cursor.execute(
                    f'SELECT COUNT(*) FROM "{STAGING_SCHEMA}"."{table.name}"'
                )
                loaded_count = cursor.fetchone()[0]
                if loaded_count != table.row_count:
                    raise RuntimeError(
                        f"Loaded row count mismatch for {table.name}: "
                        f"expected {table.row_count}, found {loaded_count}"
                    )
            connection.commit()
        except Exception:
            connection.rollback()
            raise

        return [
            {"table": table.name, "row_count": table.row_count}
            for table in tables
        ]
    finally:
        cursor.close()
        connection.autocommit = original_autocommit
