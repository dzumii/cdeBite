from __future__ import annotations

import os
import re
import subprocess
from pathlib import Path
from typing import Any

import boto3
import redshift_connector

from cdebite.warehouse.redshift_staging import load_staged_tables


IDENTIFIER_PATTERN = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
ROLE_ARN_PATTERN = re.compile(r"^arn:aws:iam::\d{12}:role/[A-Za-z0-9+=,.@_/-]+$")
PROJECT_DIR = Path(__file__).resolve().parents[3]
DBT_PROJECT_DIR = PROJECT_DIR / "dbt"


def _required_environment(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        raise ValueError(f"{name} must be set for a Redshift job")
    return value


def _validate_environment() -> dict[str, str]:
    values = {
        "AWS_REGION": _required_environment("AWS_REGION"),
        "CDEBITE_RAW_S3_BUCKET": _required_environment("CDEBITE_RAW_S3_BUCKET"),
        "CDEBITE_STAGING_S3_PREFIX": _required_environment(
            "CDEBITE_STAGING_S3_PREFIX"
        ),
        "CDEBITE_REDSHIFT_HOST": _required_environment("CDEBITE_REDSHIFT_HOST"),
        "CDEBITE_REDSHIFT_WORKGROUP": _required_environment(
            "CDEBITE_REDSHIFT_WORKGROUP"
        ),
        "CDEBITE_REDSHIFT_DATABASE": _required_environment(
            "CDEBITE_REDSHIFT_DATABASE"
        ),
        "CDEBITE_REDSHIFT_COPY_ROLE_ARN": _required_environment(
            "CDEBITE_REDSHIFT_COPY_ROLE_ARN"
        ),
        "CDEBITE_REDSHIFT_DB_ROLE": _required_environment(
            "CDEBITE_REDSHIFT_DB_ROLE"
        ),
    }
    if not IDENTIFIER_PATTERN.fullmatch(values["CDEBITE_REDSHIFT_DB_ROLE"]):
        raise ValueError("CDEBITE_REDSHIFT_DB_ROLE is not a valid Redshift role name")
    if not IDENTIFIER_PATTERN.fullmatch(values["CDEBITE_REDSHIFT_DATABASE"]):
        raise ValueError("CDEBITE_REDSHIFT_DATABASE is not a valid database name")
    if not ROLE_ARN_PATTERN.fullmatch(values["CDEBITE_REDSHIFT_COPY_ROLE_ARN"]):
        raise ValueError("CDEBITE_REDSHIFT_COPY_ROLE_ARN is not a valid IAM role ARN")
    return values


def _activate_database_role(connection: Any, role_name: str) -> None:
    cursor = connection.cursor()
    try:
        cursor.execute(f'SET ROLE "{role_name}"')
    finally:
        cursor.close()


def run_redshift_job() -> list[dict[str, int | str]]:
    values = _validate_environment()
    staging_prefix = values["CDEBITE_STAGING_S3_PREFIX"].strip("/")
    if (
        not staging_prefix
        or "\\" in staging_prefix
        or any(part in {"", ".", ".."} for part in staging_prefix.split("/"))
    ):
        raise ValueError("CDEBITE_STAGING_S3_PREFIX must be a safe S3 prefix")

    session = boto3.Session(region_name=values["AWS_REGION"])
    connection = redshift_connector.connect(
        host=values["CDEBITE_REDSHIFT_HOST"],
        database=values["CDEBITE_REDSHIFT_DATABASE"],
        region=values["AWS_REGION"],
        is_serverless=True,
        serverless_work_group=values["CDEBITE_REDSHIFT_WORKGROUP"],
        iam=True,
        ssl=True,
        sslmode="verify-full",
    )
    try:
        _activate_database_role(connection, values["CDEBITE_REDSHIFT_DB_ROLE"])
        loaded_tables = load_staged_tables(
            session.client("s3"),
            connection,
            bucket=values["CDEBITE_RAW_S3_BUCKET"],
            prefix=staging_prefix,
            copy_role_arn=values["CDEBITE_REDSHIFT_COPY_ROLE_ARN"],
        )
    finally:
        connection.close()

    dbt_environment = os.environ.copy()
    dbt_environment["CDEBITE_DBT_TARGET"] = "redshift"
    subprocess.run(
        [
            "dbt",
            "build",
            "--project-dir",
            str(DBT_PROJECT_DIR),
            "--profiles-dir",
            str(DBT_PROJECT_DIR),
            "--target",
            "redshift",
        ],
        check=True,
        cwd=PROJECT_DIR,
        env=dbt_environment,
    )
    return loaded_tables


def main() -> None:
    loaded_tables = run_redshift_job()
    for table in loaded_tables:
        print(f"Loaded {table['table']}: rows={table['row_count']}")


if __name__ == "__main__":
    main()
