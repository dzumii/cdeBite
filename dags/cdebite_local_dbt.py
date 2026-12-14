from __future__ import annotations

import shlex
import os
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from airflow import DAG
from airflow.exceptions import AirflowException
from airflow.models.param import Param
from airflow.operators.empty import EmptyOperator
from airflow.operators.bash import BashOperator
from airflow.operators.python import BranchPythonOperator, PythonOperator
from airflow.utils.trigger_rule import TriggerRule


PROJECT_ROOT = Path(__file__).resolve().parents[1]
DBT_PROJECT_DIR = PROJECT_ROOT / "dbt"
DEFAULT_RAW_ROOT = Path.home() / ".local" / "share" / "cdebite" / "raw"
DEFAULT_STAGING_DIR = Path.home() / ".local" / "share" / "cdebite" / "staged"
RAW_ROOT = Path(os.environ.get("CDEBITE_RAW_ROOT") or DEFAULT_RAW_ROOT)
STAGING_DIR = Path(os.environ.get("CDEBITE_STAGING_DIR") or DEFAULT_STAGING_DIR)
DBT_EXECUTABLE = os.environ.get(
    "CDEBITE_DBT_EXECUTABLE",
    str(Path(sys.executable).with_name("dbt")),
)
AWS_REGION = (
    os.environ.get("AWS_REGION")
    or os.environ.get("AWS_DEFAULT_REGION")
    or "eu-central-1"
)


def choose_source_path(**context: Any) -> str | list[str]:
    params = context["params"]
    refresh_sources = params["refresh_sources"]
    if refresh_sources:
        return ["extract_postgres", "copy_s3", "extract_google_sheets"]
    return "reuse_existing_snapshots"


def choose_publish_path(**context: Any) -> str:
    if context["params"]["publish_raw_snapshots"]:
        return "publish_project_raw_snapshots"
    return "skip_project_raw_publish"


def extract_postgres_snapshots() -> None:
    source_dir = str(PROJECT_ROOT / "src")
    if source_dir not in sys.path:
        sys.path.insert(0, source_dir)

    from cdebite.ingestion.postgres.snapshot import (
        DEFAULT_SSM_PARAMETER,
        extract_all,
    )

    results = extract_all(
        output_dir=RAW_ROOT / "postgres",
        parameter_name=os.environ.get(
            "CDEBITE_PG_SSM_PARAMETER",
            DEFAULT_SSM_PARAMETER,
        ),
        region=AWS_REGION,
    )
    for result in results:
        print(
            f"PostgreSQL snapshot {result['table']}: "
            f"rows={result['row_count']} changed={result['changed']}"
        )


def copy_s3_snapshots() -> None:
    source_dir = str(PROJECT_ROOT / "src")
    if source_dir not in sys.path:
        sys.path.insert(0, source_dir)

    import boto3

    from cdebite.ingestion.s3.source_copy import (
        DATASET_PREFIXES,
        DEFAULT_BUCKET,
        copy_dataset,
    )

    session = boto3.Session(region_name=AWS_REGION)
    s3 = session.client("s3")
    bucket = os.environ.get("CDEBITE_S3_BUCKET", DEFAULT_BUCKET)
    for dataset in DATASET_PREFIXES:
        result = copy_dataset(
            s3,
            bucket=bucket,
            dataset=dataset,
            output_dir=RAW_ROOT / "s3",
        )
        print(
            f"S3 snapshot {dataset}: objects={result['parquet_object_count']} "
            f"downloaded={result['downloaded_count']} "
            f"unchanged={result['unchanged_count']}"
        )


def extract_google_sheet_snapshots() -> None:
    source_dir = str(PROJECT_ROOT / "src")
    if source_dir not in sys.path:
        sys.path.insert(0, source_dir)

    from cdebite.ingestion.google_sheets.snapshot import extract_all

    results = extract_all(output_dir=RAW_ROOT / "sheets")
    for result in results:
        print(
            f"Google Sheets snapshot {result['dataset']}: "
            f"rows={result['row_count']} changed={result['changed']}"
        )


def publish_project_raw_snapshots() -> None:
    source_dir = str(PROJECT_ROOT / "src")
    if source_dir not in sys.path:
        sys.path.insert(0, source_dir)

    import boto3

    from cdebite.ingestion.s3.publish_snapshots import publish_snapshots

    profile_name = os.environ.get("CDEBITE_RAW_AWS_PROFILE")
    if not profile_name:
        raise ValueError("CDEBITE_RAW_AWS_PROFILE must be set to publish snapshots")
    bucket = os.environ.get("CDEBITE_RAW_S3_BUCKET")
    if not bucket:
        raise ValueError("CDEBITE_RAW_S3_BUCKET must be set to publish snapshots")

    session = boto3.Session(
        profile_name=profile_name,
        region_name=AWS_REGION,
    )
    result = publish_snapshots(
        session.client("s3"),
        bucket=bucket,
        raw_root=RAW_ROOT,
    )
    print(
        f"Published raw snapshots to s3://{result['bucket']}/{result['prefix']}/: "
        f"files={result['file_count']} uploaded={result['uploaded_count']} "
        f"unchanged={result['unchanged_count']} "
        f"bytes={result['total_size_bytes']}"
    )


def build_local_staging() -> None:
    source_dir = str(PROJECT_ROOT / "src")
    if source_dir not in sys.path:
        sys.path.insert(0, source_dir)

    from cdebite.transform.local_staging import run_local_staging

    report = run_local_staging(raw_root=RAW_ROOT, output_dir=STAGING_DIR)
    if report["quality"]["error_count"]:
        raise AirflowException(
            "Local staging quality checks failed; dbt models were not started."
        )


dbt_build_command = "umask 077 && " + shlex.join(
    [
        DBT_EXECUTABLE,
        "build",
        "--project-dir",
        str(DBT_PROJECT_DIR),
        "--profiles-dir",
        str(DBT_PROJECT_DIR),
    ]
)

with DAG(
    dag_id="cdebite_local_dbt",
    description=(
        "Optionally refresh source snapshots, publish them to project S3, and build "
        "local dbt models."
    ),
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    params={
        "refresh_sources": Param(
            False,
            type="boolean",
            description=(
                "Read configured PostgreSQL, S3, and Google Sheets sources before "
                "staging. False reuses the existing local snapshots."
            ),
        ),
        "publish_raw_snapshots": Param(
            False,
            type="boolean",
            description=(
                "Upload completed local snapshots to the project raw S3 bucket. "
                "False keeps the pipeline local-only."
            ),
        ),
    },
    default_args={
        "retries": 2,
        "retry_delay": timedelta(minutes=1),
        "execution_timeout": timedelta(hours=1),
    },
    tags=["cdebite", "local", "dbt"],
) as dag:
    select_source_path = BranchPythonOperator(
        task_id="choose_source_path",
        python_callable=choose_source_path,
    )

    postgres_extract = PythonOperator(
        task_id="extract_postgres",
        python_callable=extract_postgres_snapshots,
        do_xcom_push=False,
    )

    s3_copy = PythonOperator(
        task_id="copy_s3",
        python_callable=copy_s3_snapshots,
        do_xcom_push=False,
    )

    sheets_extract = PythonOperator(
        task_id="extract_google_sheets",
        python_callable=extract_google_sheet_snapshots,
        do_xcom_push=False,
    )

    reuse_existing = EmptyOperator(task_id="reuse_existing_snapshots")
    sources_ready = EmptyOperator(
        task_id="source_snapshots_ready",
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    )

    select_publish_path = BranchPythonOperator(
        task_id="choose_project_raw_publish",
        python_callable=choose_publish_path,
    )

    publish_raw = PythonOperator(
        task_id="publish_project_raw_snapshots",
        python_callable=publish_project_raw_snapshots,
        do_xcom_push=False,
    )

    skip_publish = EmptyOperator(task_id="skip_project_raw_publish")
    publish_ready = EmptyOperator(
        task_id="project_raw_snapshots_ready",
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    )

    stage_snapshots = PythonOperator(
        task_id="build_local_staging",
        python_callable=build_local_staging,
    )

    dbt_build = BashOperator(
        task_id="dbt_build_and_test",
        bash_command=dbt_build_command,
        env={
            "PYTHONPATH": str(PROJECT_ROOT / "src"),
            "CDEBITE_STAGING_DIR": str(STAGING_DIR),
            "CDEBITE_DUCKDB_PATH": os.environ.get("CDEBITE_DUCKDB_PATH", ":memory:"),
        },
        append_env=True,
        do_xcom_push=False,
    )

    select_source_path >> [
        postgres_extract,
        s3_copy,
        sheets_extract,
        reuse_existing,
    ]
    [postgres_extract, s3_copy, sheets_extract, reuse_existing] >> sources_ready
    sources_ready >> select_publish_path >> [publish_raw, skip_publish]
    [publish_raw, skip_publish] >> publish_ready >> stage_snapshots >> dbt_build
