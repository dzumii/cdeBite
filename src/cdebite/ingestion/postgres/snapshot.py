from __future__ import annotations

import argparse
import base64
import hashlib
import json
import math
import os
import shutil
import stat
import tempfile
import uuid
from dataclasses import dataclass
from datetime import date, datetime, time, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any

import boto3
import psycopg2
import pyarrow as pa
import pyarrow.parquet as pq
from psycopg2 import sql


DEFAULT_SCHEMA = "cde_capstone_project"
DEFAULT_SSM_PARAMETER = "/production/supabase/database/credentials"
DEFAULT_REGION = "eu-central-1"
DEFAULT_OUTPUT_DIR = Path.home() / ".local" / "share" / "cdebite" / "raw" / "postgres"
DEFAULT_BATCH_SIZE = 2_000

TABLE_PRIMARY_KEYS = {
    "couriers": "courier_id",
    "order_items": "order_item_id",
    "orders": "order_id",
    "payments": "payment_id",
    "restaurants": "restaurant_id",
    "users": "user_id",
}


@dataclass(frozen=True)
class Column:
    name: str
    data_type: str
    udt_name: str
    numeric_precision: int | None
    numeric_scale: int | None
    datetime_precision: int | None
    nullable: bool

    @property
    def arrow_type(self) -> pa.DataType:
        return postgres_type_to_arrow(
            self.data_type,
            self.udt_name,
            self.numeric_precision,
            self.numeric_scale,
        )


def postgres_type_to_arrow(
    data_type: str,
    udt_name: str,
    numeric_precision: int | None = None,
    numeric_scale: int | None = None,
) -> pa.DataType:
    if udt_name == "uuid":
        return pa.string()
    if data_type == "boolean":
        return pa.bool_()
    if data_type == "smallint":
        return pa.int16()
    if data_type == "integer":
        return pa.int32()
    if data_type == "bigint":
        return pa.int64()
    if data_type == "real":
        return pa.float32()
    if data_type == "double precision":
        return pa.float64()
    if data_type == "numeric":
        if numeric_precision is None or numeric_scale is None:
            return pa.string()
        if numeric_precision <= 38:
            return pa.decimal128(numeric_precision, numeric_scale)
        if numeric_precision <= 76:
            return pa.decimal256(numeric_precision, numeric_scale)
        return pa.string()
    if data_type == "date":
        return pa.date32()
    if data_type == "timestamp without time zone":
        return pa.timestamp("us")
    if data_type == "timestamp with time zone":
        return pa.timestamp("us", tz="UTC")
    if data_type == "bytea":
        return pa.binary()
    return pa.string()


def _fingerprint_value(value: Any) -> Any:
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, (datetime, date, time)):
        return value.isoformat()
    if isinstance(value, uuid.UUID):
        return str(value)
    if isinstance(value, bytes | bytearray | memoryview):
        return base64.b64encode(bytes(value)).decode("ascii")
    if isinstance(value, float) and not math.isfinite(value):
        return str(value)
    if isinstance(value, dict):
        return {str(key): _fingerprint_value(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_fingerprint_value(item) for item in value]
    return value


def _canonical_json(value: Any) -> str:
    return json.dumps(
        _fingerprint_value(value),
        ensure_ascii=False,
        allow_nan=False,
        separators=(",", ":"),
        sort_keys=True,
    )


def _ensure_private_directory(path: Path) -> None:
    path.mkdir(parents=True, exist_ok=True, mode=0o700)
    if path.is_symlink():
        raise PermissionError(f"Refusing to write snapshots through symlink: {path}")
    mode = stat.S_IMODE(path.stat().st_mode)
    if mode & 0o077:
        raise PermissionError(
            f"Snapshot directory must be private (mode 700): {path}; "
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


def _parse_ssm_credentials(secret_value: str) -> dict[str, Any]:
    try:
        secret = json.loads(secret_value)
    except json.JSONDecodeError as error:
        raise ValueError("The SSM database credential parameter must contain a JSON object") from error
    if not isinstance(secret, dict):
        raise ValueError("The SSM database credential parameter must contain a JSON object")

    required = ("host", "database_name", "username", "password")
    missing = [field for field in required if not secret.get(field)]
    if missing:
        raise ValueError(
            "The SSM database credential parameter is missing required fields: "
            + ", ".join(missing)
        )
    return {
        "host": secret["host"],
        "port": int(secret.get("port", 5432)),
        "dbname": secret["database_name"],
        "user": secret["username"],
        "password": secret["password"],
        "sslmode": "require",
        "connect_timeout": 15,
        "application_name": "cdebite-local-snapshot",
        "options": "-c timezone=UTC",
    }


def _connection_parameters(
    *,
    parameter_name: str = DEFAULT_SSM_PARAMETER,
    region: str = DEFAULT_REGION,
) -> dict[str, Any]:
    profile_name = os.environ.get("AWS_PROFILE")
    session = boto3.Session(
        profile_name=profile_name,
        region_name=os.environ.get("AWS_REGION")
        or os.environ.get("AWS_DEFAULT_REGION")
        or region,
    )
    response = session.client("ssm").get_parameter(
        Name=parameter_name,
        WithDecryption=True,
    )
    return _parse_ssm_credentials(response["Parameter"]["Value"])


def _get_columns(connection: Any, schema: str, table: str) -> list[Column]:
    cursor = connection.cursor()
    try:
        cursor.execute(
            """
            SELECT column_name, data_type, udt_name, numeric_precision,
                   numeric_scale, datetime_precision, is_nullable
            FROM information_schema.columns
            WHERE table_schema = %s AND table_name = %s
            ORDER BY ordinal_position
            """,
            (schema, table),
        )
        columns = [
            Column(
                name=row[0],
                data_type=row[1],
                udt_name=row[2],
                numeric_precision=row[3],
                numeric_scale=row[4],
                datetime_precision=row[5],
                nullable=row[6] == "YES",
            )
            for row in cursor.fetchall()
        ]
    finally:
        cursor.close()
    if not columns:
        raise ValueError(f"No columns found for {schema}.{table}")
    return columns


def _arrow_schema(
    columns: list[Column],
    *,
    schema: str,
    table: str,
    extracted_at: str,
) -> pa.Schema:
    fields = [
        pa.field(
            column.name,
            column.arrow_type,
            nullable=column.nullable,
            metadata={
                b"postgres.data_type": column.data_type.encode("utf-8"),
                b"postgres.udt_name": column.udt_name.encode("utf-8"),
            },
        )
        for column in columns
    ]
    return pa.schema(
        fields,
        metadata={
            b"cdebite.source_system": b"postgresql",
            b"cdebite.schema": schema.encode("utf-8"),
            b"cdebite.table": table.encode("utf-8"),
            b"cdebite.extracted_at_utc": extracted_at.encode("utf-8"),
        },
    )


def _arrow_value(value: Any, arrow_type: pa.DataType) -> Any:
    if value is None:
        return None
    if pa.types.is_string(arrow_type):
        if isinstance(value, (dict, list, tuple)):
            return _canonical_json(value)
        return str(value)
    if pa.types.is_binary(arrow_type):
        return bytes(value)
    return value


def _manifest_for_digest(dataset_dir: Path, digest: str) -> Path | None:
    for manifest_path in dataset_dir.glob("snapshot=*/manifest.json"):
        with manifest_path.open(encoding="utf-8") as file:
            previous = json.load(file)
        if previous.get("content_sha256") == digest:
            return manifest_path
    return None


def extract_table(
    connection: Any,
    *,
    table: str,
    schema: str = DEFAULT_SCHEMA,
    output_dir: Path = DEFAULT_OUTPUT_DIR,
    batch_size: int = DEFAULT_BATCH_SIZE,
) -> dict[str, Any]:
    if table not in TABLE_PRIMARY_KEYS:
        raise ValueError(f"Table is not in the approved extraction list: {table}")
    if batch_size < 1:
        raise ValueError("batch_size must be greater than zero")

    _ensure_private_directory(output_dir)
    dataset_dir = output_dir / table
    _ensure_private_directory(dataset_dir)

    columns = _get_columns(connection, schema, table)
    extracted_at = datetime.now(timezone.utc).isoformat(timespec="seconds")
    arrow_schema = _arrow_schema(
        columns,
        schema=schema,
        table=table,
        extracted_at=extracted_at,
    )
    primary_key = TABLE_PRIMARY_KEYS[table]
    query = sql.SQL("SELECT * FROM {}.{} ORDER BY {}").format(
        sql.Identifier(schema),
        sql.Identifier(table),
        sql.Identifier(primary_key),
    )

    temporary_dir = Path(tempfile.mkdtemp(prefix=".pending-", dir=dataset_dir))
    os.chmod(temporary_dir, 0o700)
    temporary_parquet = temporary_dir / "data.parquet"
    temporary_manifest = temporary_dir / "manifest.json"
    cursor = connection.cursor(name=f"cdebite_{table}_{uuid.uuid4().hex}")
    cursor.itersize = batch_size
    digest = hashlib.sha256()
    digest.update(_canonical_json([column.name for column in columns]).encode("utf-8"))
    row_count = 0
    writer: pq.ParquetWriter | None = None

    try:
        cursor.execute(query)
        rows = cursor.fetchmany(batch_size)
        result_columns = [description[0] for description in cursor.description]
        if result_columns != [column.name for column in columns]:
            raise RuntimeError(f"Source columns changed while extracting {schema}.{table}")

        writer = pq.ParquetWriter(
            temporary_parquet,
            arrow_schema,
            compression="zstd",
        )
        while rows:
            for row in rows:
                digest.update(b"\n")
                digest.update(_canonical_json(row).encode("utf-8"))
            arrays = [
                pa.array(
                    [_arrow_value(row[index], column.arrow_type) for row in rows],
                    type=column.arrow_type,
                )
                for index, column in enumerate(columns)
            ]
            writer.write_table(pa.Table.from_arrays(arrays, schema=arrow_schema))
            row_count += len(rows)
            rows = cursor.fetchmany(batch_size)
        writer.close()
        writer = None
        os.chmod(temporary_parquet, 0o600)

        content_sha256 = digest.hexdigest()
        previous_manifest = _manifest_for_digest(dataset_dir, content_sha256)
        if previous_manifest is not None:
            return {
                "table": table,
                "row_count": row_count,
                "column_count": len(columns),
                "changed": False,
                "snapshot_dir": str(previous_manifest.parent),
            }

        snapshot_id = (
            f"{datetime.now(timezone.utc):%Y%m%dT%H%M%SZ}_{content_sha256[:12]}"
        )
        snapshot_dir = dataset_dir / f"snapshot={snapshot_id}"
        manifest = {
            "source_system": "postgresql",
            "schema": schema,
            "table": table,
            "primary_key": primary_key,
            "extracted_at_utc": extracted_at,
            "row_count": row_count,
            "column_count": len(columns),
            "columns": [
                {
                    "name": column.name,
                    "postgres_type": column.data_type,
                    "nullable": column.nullable,
                }
                for column in columns
            ],
            "content_sha256": content_sha256,
            "data_file": temporary_parquet.name,
            "batch_size": batch_size,
        }
        _write_private_json(temporary_manifest, manifest)
        temporary_dir.rename(snapshot_dir)
        return {
            "table": table,
            "row_count": row_count,
            "column_count": len(columns),
            "changed": True,
            "snapshot_dir": str(snapshot_dir),
        }
    finally:
        cursor.close()
        if writer is not None:
            writer.close()
        if temporary_dir.exists():
            shutil.rmtree(temporary_dir)


def extract_all(
    *,
    schema: str = DEFAULT_SCHEMA,
    output_dir: Path = DEFAULT_OUTPUT_DIR,
    batch_size: int = DEFAULT_BATCH_SIZE,
    parameter_name: str = DEFAULT_SSM_PARAMETER,
    region: str = DEFAULT_REGION,
) -> list[dict[str, Any]]:
    connection_parameters = _connection_parameters(
        parameter_name=parameter_name,
        region=region,
    )
    connection = psycopg2.connect(**connection_parameters)
    try:
        connection.set_session(
            readonly=True,
            isolation_level="REPEATABLE READ",
        )
        with connection.cursor() as cursor:
            cursor.execute("SET TIME ZONE 'UTC'")
        results = [
            extract_table(
                connection,
                table=table,
                schema=schema,
                output_dir=output_dir,
                batch_size=batch_size,
            )
            for table in TABLE_PRIMARY_KEYS
        ]
        connection.commit()
        return results
    except Exception:
        connection.rollback()
        raise
    finally:
        connection.close()


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Create private, versioned local Parquet snapshots of PostgreSQL tables."
    )
    parser.add_argument("--schema", default=DEFAULT_SCHEMA)
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=DEFAULT_OUTPUT_DIR,
        help=f"Local snapshot directory (default: {DEFAULT_OUTPUT_DIR})",
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        default=DEFAULT_BATCH_SIZE,
        help="Rows fetched and written per batch",
    )
    parser.add_argument(
        "--ssm-parameter",
        default=os.environ.get("CDEBITE_PG_SSM_PARAMETER", DEFAULT_SSM_PARAMETER),
    )
    parser.add_argument(
        "--region",
        default=os.environ.get("AWS_REGION")
        or os.environ.get("AWS_DEFAULT_REGION")
        or DEFAULT_REGION,
    )
    arguments = parser.parse_args()

    results = extract_all(
        schema=arguments.schema,
        output_dir=arguments.output_dir,
        batch_size=arguments.batch_size,
        parameter_name=arguments.ssm_parameter,
        region=arguments.region,
    )
    for result in results:
        action = "saved" if result["changed"] else "unchanged"
        print(
            f"{action}: {result['table']} "
            f"rows={result['row_count']} columns={result['column_count']} "
            f"path={result['snapshot_dir']}"
        )


if __name__ == "__main__":
    main()
