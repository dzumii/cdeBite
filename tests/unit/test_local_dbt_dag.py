from dags.cdebite_local_dbt import (
    build_local_staging,
    choose_publish_path,
    choose_source_path,
    choose_warehouse_path,
    dag,
)


def test_local_dbt_dag_builds_staging_before_dbt_and_has_bounded_retries():
    assert dag.schedule_interval is None
    assert dag.max_active_runs == 1
    assert dag.task_ids == [
        "choose_source_path",
        "extract_postgres",
        "copy_s3",
        "extract_google_sheets",
        "reuse_existing_snapshots",
        "source_snapshots_ready",
        "choose_project_raw_publish",
        "publish_project_raw_snapshots",
        "skip_project_raw_publish",
        "project_raw_snapshots_ready",
        "build_local_staging",
        "dbt_build_and_test",
        "choose_redshift_warehouse",
        "publish_warehouse_staging",
        "bootstrap_redshift_access",
        "run_redshift_fargate_task",
        "skip_redshift_warehouse",
        "redshift_warehouse_complete",
    ]

    staging = dag.get_task("build_local_staging")
    dbt = dag.get_task("dbt_build_and_test")
    ready = dag.get_task("source_snapshots_ready")
    publish_ready = dag.get_task("project_raw_snapshots_ready")
    assert "choose_project_raw_publish" in ready.downstream_task_ids
    assert "publish_project_raw_snapshots" in publish_ready.upstream_task_ids
    assert "skip_project_raw_publish" in publish_ready.upstream_task_ids
    assert staging.task_id in publish_ready.downstream_task_ids
    assert dbt.task_id in staging.downstream_task_ids
    assert staging.retries == 2
    assert dbt.retries == 2
    assert dbt.do_xcom_push is False
    assert dag.get_task("run_redshift_fargate_task").retries == 0
    assert dag.get_task("bootstrap_redshift_access").retries == 0
    assert dag.get_task("publish_warehouse_staging").downstream_task_ids == {
        "bootstrap_redshift_access"
    }
    assert dag.get_task("run_redshift_fargate_task").execution_timeout.total_seconds() == (
        45 * 60
    )


def test_source_branch_defaults_to_existing_snapshots_and_can_refresh_all_sources():
    assert choose_source_path(params={"refresh_sources": False}) == (
        "reuse_existing_snapshots"
    )
    assert choose_source_path(params={"refresh_sources": True}) == [
        "extract_postgres",
        "copy_s3",
        "extract_google_sheets",
    ]
    assert choose_publish_path(params={"publish_raw_snapshots": False}) == (
        "skip_project_raw_publish"
    )
    assert choose_publish_path(params={"publish_raw_snapshots": True}) == (
        "publish_project_raw_snapshots"
    )
    assert choose_warehouse_path(params={"run_redshift": False}) == (
        "skip_redshift_warehouse"
    )
    assert choose_warehouse_path(params={"run_redshift": True}) == (
        "publish_warehouse_staging"
    )


def test_staging_quality_error_blocks_dbt_task(monkeypatch):
    from airflow.exceptions import AirflowException

    from cdebite.transform import local_staging

    monkeypatch.setattr(
        local_staging,
        "run_local_staging",
        lambda **kwargs: {"quality": {"error_count": 1}},
    )

    try:
        build_local_staging()
    except AirflowException as error:
        assert "dbt models were not started" in str(error)
    else:
        raise AssertionError("Expected failed staging quality to stop the task")
