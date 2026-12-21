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


def choose_warehouse_path(**context: Any) -> str:
    if context["params"]["run_redshift"]:
        return "publish_warehouse_staging"
    return "skip_redshift_warehouse"


def _required_environment(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        raise ValueError(f"{name} must be set to run the Redshift path")
    return value


def publish_warehouse_staging() -> None:
    source_dir = str(PROJECT_ROOT / "src")
    if source_dir not in sys.path:
        sys.path.insert(0, source_dir)

    import boto3

    from cdebite.ingestion.s3.publish_snapshots import publish_staged_tables

    region = _required_environment("AWS_REGION")
    profile_name = _required_environment("CDEBITE_RAW_AWS_PROFILE")
    bucket = _required_environment("CDEBITE_RAW_S3_BUCKET")
    session = boto3.Session(profile_name=profile_name, region_name=region)
    result = publish_staged_tables(
        session.client("s3"),
        bucket=bucket,
        staging_root=STAGING_DIR,
    )
    print(
        f"Published staged Parquet to s3://{result['bucket']}/{result['prefix']}/: "
        f"files={result['file_count']} uploaded={result['uploaded_count']} "
        f"unchanged={result['unchanged_count']} "
        f"bytes={result['total_size_bytes']}"
    )


def bootstrap_redshift_access() -> None:
    source_dir = str(PROJECT_ROOT / "src")
    if source_dir not in sys.path:
        sys.path.insert(0, source_dir)

    import boto3

    from cdebite.warehouse.redshift_access import ensure_redshift_access

    region = _required_environment("AWS_REGION")
    profile_name = _required_environment("CDEBITE_WAREHOUSE_AWS_PROFILE")
    session = boto3.Session(profile_name=profile_name, region_name=region)
    ensure_redshift_access(
        session,
        region=region,
        namespace_name=_required_environment("CDEBITE_REDSHIFT_NAMESPACE"),
        workgroup_name=_required_environment("CDEBITE_REDSHIFT_WORKGROUP"),
        database=_required_environment("CDEBITE_REDSHIFT_DATABASE"),
        db_role=_required_environment("CDEBITE_REDSHIFT_DB_ROLE"),
        db_user=_required_environment("CDEBITE_REDSHIFT_DB_USER"),
        copy_role_arn=_required_environment("CDEBITE_REDSHIFT_COPY_ROLE_ARN"),
    )
    print("Redshift dbt role, staged schemas, and S3 COPY permission are ready.")


def run_redshift_fargate_task() -> None:
    import boto3

    region = _required_environment("AWS_REGION")
    profile_name = _required_environment("CDEBITE_WAREHOUSE_AWS_PROFILE")
    cluster = _required_environment("CDEBITE_ECS_CLUSTER")
    task_definition = _required_environment("CDEBITE_ECS_TASK_DEFINITION")
    subnets = [
        subnet.strip()
        for subnet in _required_environment("CDEBITE_ECS_SUBNET_IDS").split(",")
        if subnet.strip()
    ]
    security_group = _required_environment("CDEBITE_ECS_SECURITY_GROUP_ID")
    if not subnets:
        raise ValueError("CDEBITE_ECS_SUBNET_IDS must contain at least one subnet")

    session = boto3.Session(profile_name=profile_name, region_name=region)
    ecs = session.client("ecs")
    response = ecs.run_task(
        cluster=cluster,
        taskDefinition=task_definition,
        launchType="FARGATE",
        count=1,
        platformVersion="LATEST",
        networkConfiguration={
            "awsvpcConfiguration": {
                "subnets": subnets,
                "securityGroups": [security_group],
                "assignPublicIp": "ENABLED",
            }
        },
    )
    failures = response.get("failures", [])
    tasks = response.get("tasks", [])
    if failures or len(tasks) != 1:
        raise AirflowException(f"ECS could not start the Redshift runner: {failures}")

    task_arn = tasks[0]["taskArn"]
    waiter = ecs.get_waiter("tasks_stopped")
    waiter.wait(
        cluster=cluster,
        tasks=[task_arn],
        WaiterConfig={"Delay": 15, "MaxAttempts": 120},
    )
    task_response = ecs.describe_tasks(cluster=cluster, tasks=[task_arn])
    task_failures = task_response.get("failures", [])
    completed_tasks = task_response.get("tasks", [])
    if task_failures or len(completed_tasks) != 1:
        raise AirflowException(
            f"Could not inspect stopped Redshift runner task: {task_failures}"
        )

    task = completed_tasks[0]
    containers = task.get("containers", [])
    if not containers or containers[0].get("exitCode") != 0:
        raise AirflowException(
            "Redshift Fargate runner failed: "
            f"task_reason={task.get('stoppedReason')!r}, "
            f"container_reasons="
            f"{[container.get('reason') for container in containers]!r}"
        )
    print(f"Redshift Fargate task completed successfully: {task_arn}")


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
        "run_redshift": Param(
            False,
            type="boolean",
            description=(
                "Upload staged Parquet and run dbt against Redshift in Fargate. "
                "Requires the warehouse resources and runner image to be deployed."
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

    select_warehouse_path = BranchPythonOperator(
        task_id="choose_redshift_warehouse",
        python_callable=choose_warehouse_path,
    )

    publish_staging = PythonOperator(
        task_id="publish_warehouse_staging",
        python_callable=publish_warehouse_staging,
        do_xcom_push=False,
    )

    bootstrap_warehouse = PythonOperator(
        task_id="bootstrap_redshift_access",
        python_callable=bootstrap_redshift_access,
        retries=0,
        do_xcom_push=False,
    )

    run_fargate = PythonOperator(
        task_id="run_redshift_fargate_task",
        python_callable=run_redshift_fargate_task,
        execution_timeout=timedelta(minutes=45),
        retries=0,
        do_xcom_push=False,
    )

    skip_redshift = EmptyOperator(task_id="skip_redshift_warehouse")
    warehouse_complete = EmptyOperator(
        task_id="redshift_warehouse_complete",
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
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
    dbt_build >> select_warehouse_path >> [publish_staging, skip_redshift]
    publish_staging >> bootstrap_warehouse >> run_fargate >> warehouse_complete
    skip_redshift >> warehouse_complete
