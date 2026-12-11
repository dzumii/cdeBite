import json
import stat

from cdebite.transform import local_pipeline


def _report(output_dir, *, status="passed", error_count=0):
    return {
        "output_dir": str(output_dir),
        "status": status,
        "quality": {
            "check_count": 3,
            "error_count": error_count,
            "warning_count": 0,
        },
        "staged_tables": [{"table": "example", "row_count": 1}],
    }


def test_local_pipeline_runs_staging_then_all_marts_and_writes_private_report(
    tmp_path, monkeypatch
):
    calls = []

    def run_staging(**kwargs):
        calls.append("staging")
        return _report(kwargs["output_dir"])

    def run_mart(name):
        def run(**kwargs):
            calls.append(name)
            return _report(kwargs["output_dir"])

        return run

    monkeypatch.setattr(local_pipeline, "run_local_staging", run_staging)
    monkeypatch.setattr(local_pipeline, "run_local_finance", run_mart("finance"))
    monkeypatch.setattr(local_pipeline, "run_local_operations", run_mart("operations"))
    monkeypatch.setattr(local_pipeline, "run_local_marketing", run_mart("marketing"))

    result = local_pipeline.run_local_pipeline(
        raw_root=tmp_path / "raw",
        staging_dir=tmp_path / "staged",
        marts_dir=tmp_path / "marts",
    )

    assert calls == ["staging", "finance", "operations", "marketing"]
    assert result["status"] == "passed"
    report_path = (
        tmp_path
        / "marts"
        / local_pipeline.RUN_REPORT_DIRNAME
        / local_pipeline.RUN_REPORT_NAME
    )
    assert json.loads(report_path.read_text()) == result
    assert stat.S_IMODE(report_path.stat().st_mode) == 0o600


def test_local_pipeline_does_not_run_marts_when_staging_has_errors(
    tmp_path, monkeypatch
):
    calls = []

    def run_staging(**kwargs):
        return _report(kwargs["output_dir"], status="failed", error_count=1)

    monkeypatch.setattr(local_pipeline, "run_local_staging", run_staging)
    monkeypatch.setattr(
        local_pipeline,
        "run_local_finance",
        lambda **kwargs: calls.append("finance"),
    )

    result = local_pipeline.run_local_pipeline(
        raw_root=tmp_path / "raw",
        staging_dir=tmp_path / "staged",
        marts_dir=tmp_path / "marts",
    )

    assert result["status"] == "failed"
    assert result["steps"]["staging"]["status"] == "failed"
    assert calls == []
    assert (
        tmp_path
        / "marts"
        / local_pipeline.RUN_REPORT_DIRNAME
        / local_pipeline.RUN_REPORT_NAME
    ).exists()


def test_local_pipeline_runs_independent_marts_after_one_mart_fails(
    tmp_path, monkeypatch
):
    calls = []

    monkeypatch.setattr(
        local_pipeline,
        "run_local_staging",
        lambda **kwargs: _report(kwargs["output_dir"]),
    )

    def run_finance(**kwargs):
        calls.append("finance")
        return _report(kwargs["output_dir"], status="failed", error_count=1)

    def run_operations(**kwargs):
        calls.append("operations")
        return _report(kwargs["output_dir"])

    def run_marketing(**kwargs):
        calls.append("marketing")
        return _report(kwargs["output_dir"])

    monkeypatch.setattr(local_pipeline, "run_local_finance", run_finance)
    monkeypatch.setattr(local_pipeline, "run_local_operations", run_operations)
    monkeypatch.setattr(local_pipeline, "run_local_marketing", run_marketing)

    result = local_pipeline.run_local_pipeline(
        raw_root=tmp_path / "raw",
        staging_dir=tmp_path / "staged",
        marts_dir=tmp_path / "marts",
    )

    assert calls == ["finance", "operations", "marketing"]
    assert result["status"] == "failed"
    assert result["steps"]["finance"]["status"] == "failed"
    assert result["steps"]["operations"]["status"] == "passed"
    assert result["steps"]["marketing"]["status"] == "passed"
