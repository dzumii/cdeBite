from __future__ import annotations

import argparse
import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable

from cdebite.transform.local_finance import (
    DEFAULT_OUTPUT_DIR as DEFAULT_FINANCE_DIR,
    run_local_finance,
)
from cdebite.transform.local_marketing import (
    DEFAULT_OUTPUT_DIR as DEFAULT_MARKETING_DIR,
    run_local_marketing,
)
from cdebite.transform.local_operations import (
    DEFAULT_OUTPUT_DIR as DEFAULT_OPERATIONS_DIR,
    run_local_operations,
)
from cdebite.transform.local_staging import (
    DEFAULT_OUTPUT_DIR as DEFAULT_STAGING_DIR,
    DEFAULT_RAW_ROOT,
    _ensure_private_directory,
    _write_private_json,
    run_local_staging,
)


DEFAULT_MARTS_DIR = DEFAULT_FINANCE_DIR.parent
RUN_REPORT_DIRNAME = "pipeline"
RUN_REPORT_NAME = "local_pipeline_report.json"


def _step_summary(report: dict[str, Any]) -> dict[str, Any]:
    quality = report["quality"]
    status = report.get("status", "passed")
    if quality["error_count"]:
        status = "failed"
    outputs = report.get("staged_tables", [])
    return {
        "status": status,
        "output_dir": report["output_dir"],
        "quality": {
            "check_count": quality["check_count"],
            "error_count": quality["error_count"],
            "warning_count": quality["warning_count"],
        },
        "outputs": outputs,
    }


def run_local_pipeline(
    *,
    raw_root: Path = DEFAULT_RAW_ROOT,
    staging_dir: Path = DEFAULT_STAGING_DIR,
    marts_dir: Path = DEFAULT_MARTS_DIR,
) -> dict[str, Any]:
    report_dir = marts_dir / RUN_REPORT_DIRNAME
    _ensure_private_directory(report_dir)
    report: dict[str, Any] = {
        "built_at_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "status": "running",
        "raw_root": str(raw_root),
        "staging_dir": str(staging_dir),
        "marts_dir": str(marts_dir),
        "steps": {},
    }

    staging_report = run_local_staging(raw_root=raw_root, output_dir=staging_dir)
    report["steps"]["staging"] = _step_summary(staging_report)
    if report["steps"]["staging"]["status"] != "passed":
        report["status"] = "failed"
        _write_private_json(report_dir / RUN_REPORT_NAME, report)
        return report

    mart_runners: tuple[tuple[str, Callable[..., dict[str, Any]], Path], ...] = (
        ("finance", run_local_finance, DEFAULT_FINANCE_DIR),
        ("operations", run_local_operations, DEFAULT_OPERATIONS_DIR),
        ("marketing", run_local_marketing, DEFAULT_MARKETING_DIR),
    )
    for name, runner, default_output_dir in mart_runners:
        output_dir = marts_dir / default_output_dir.name
        mart_report = runner(staging_dir=staging_dir, output_dir=output_dir)
        report["steps"][name] = _step_summary(mart_report)

    report["status"] = (
        "passed"
        if all(step["status"] == "passed" for step in report["steps"].values())
        else "failed"
    )
    _write_private_json(report_dir / RUN_REPORT_NAME, report)
    return report


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Run local CDEBite staging and finance, operations, and marketing marts."
    )
    parser.add_argument("--raw-root", type=Path, default=DEFAULT_RAW_ROOT)
    parser.add_argument("--staging-dir", type=Path, default=DEFAULT_STAGING_DIR)
    parser.add_argument("--marts-dir", type=Path, default=DEFAULT_MARTS_DIR)
    arguments = parser.parse_args()
    report = run_local_pipeline(
        raw_root=arguments.raw_root,
        staging_dir=arguments.staging_dir,
        marts_dir=arguments.marts_dir,
    )
    print(json.dumps(report, indent=2))
    if report["status"] != "passed":
        raise SystemExit(1)


if __name__ == "__main__":
    main()
