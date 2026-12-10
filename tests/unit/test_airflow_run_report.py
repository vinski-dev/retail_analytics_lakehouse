from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path

import pytest

from scripts import airflow_run_report as report


def _write_summary(
    runs_dir: Path,
    run_id: str,
    payload: dict | str,
) -> Path:
    run_dir = runs_dir / run_id
    run_dir.mkdir(parents=True, exist_ok=True)
    summary_file = run_dir / "execution_summary.json"
    if isinstance(payload, str):
        summary_file.write_text(payload, encoding="utf-8")
    else:
        summary_file.write_text(json.dumps(payload, indent=2), encoding="utf-8")
    return summary_file


def _sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def test_empty_runs_directory(tmp_path: Path, capsys):
    runs = tmp_path / "runs"
    runs.mkdir()
    rc = report.main(["summary", "--runs-dir", str(runs)])
    out = capsys.readouterr().out
    assert rc == 0
    assert "Total runs found: 0" in out
    assert "Successful runs: 0" in out
    assert "Failed runs: 0" in out
    assert "Unknown/incomplete runs: 0" in out


def test_summary_list_sorting_filtering_limit_and_read_only(tmp_path: Path, capsys):
    runs = tmp_path / "runs"
    f1 = _write_summary(
        runs,
        "e2e-old-ok",
        {
            "pipeline_run_id": "e2e-old-ok",
            "dag_run_id": "manual__1",
            "status": "SUCCESS",
            "run_started_at_utc": "2026-12-08T10:00:00+00:00",
            "summary_emitted_at_utc": "2026-12-08T10:10:00+00:00",
            "total_duration_seconds": 600.0,
            "failed_tasks": [],
            "ingestion_datasets": 6,
        },
    )
    f2 = _write_summary(
        runs,
        "e2e-mid-fail",
        {
            "pipeline_run_id": "e2e-mid-fail",
            "dag_run_id": "manual__2",
            "status": "FAILED",
            "run_started_at_utc": "2026-12-09T10:00:00+00:00",
            "summary_emitted_at_utc": "2026-12-09T10:05:00+00:00",
            "total_duration_seconds": 300.0,
            "failed_tasks": ["run_metricflow_validation"],
            "ingestion_datasets": 6,
        },
    )
    f3 = _write_summary(
        runs,
        "e2e-new-ok",
        {
            "pipeline_run_id": "e2e-new-ok",
            "dag_run_id": "manual__3",
            "status": "SUCCESS",
            "run_started_at_utc": "2026-12-10T10:00:00+00:00",
            "summary_emitted_at_utc": "2026-12-10T10:11:00+00:00",
            "total_duration_seconds": 660.0,
            "failed_tasks": [],
            "ingestion_datasets": 6,
        },
    )
    before_hashes = {_sha256(f1), _sha256(f2), _sha256(f3)}

    assert report.main(["summary", "--runs-dir", str(runs)]) == 0
    out_sum = capsys.readouterr().out
    assert "Total runs found: 3" in out_sum
    assert "Successful runs: 2" in out_sum
    assert "Failed runs: 1" in out_sum
    assert "Most recent execution timestamp: 2026-12-10T10:11:00+00:00" in out_sum

    # List newest first with limit=2.
    assert report.main(["list", "--runs-dir", str(runs), "--limit", "2"]) == 0
    out_list = capsys.readouterr().out
    assert out_list.index("e2e-new-ok") < out_list.index("e2e-mid-fail")
    assert "e2e-old-ok" not in out_list

    # Status filter FAILED.
    assert report.main(["list", "--runs-dir", str(runs), "--status", "FAILED"]) == 0
    out_fail = capsys.readouterr().out
    assert "e2e-mid-fail" in out_fail
    assert "e2e-new-ok" not in out_fail

    # Source files must remain unmodified.
    after_hashes = {_sha256(f1), _sha256(f2), _sha256(f3)}
    assert before_hashes == after_hashes


def test_show_and_json_preserve_fields_telemetry_datasets_and_redact_secrets(
    tmp_path: Path, capsys
):
    runs = tmp_path / "runs"
    payload = {
        "dag_id": "retail_analytics_lakehouse",
        "dag_run_id": "manual__show",
        "pipeline_run_id": "e2e-show123",
        "logical_run_key": "airflow-dev-e2e-show123",
        "target": "dev",
        "status": "SUCCESS",
        "run_started_at_utc": "2026-12-10T01:00:00+00:00",
        "summary_emitted_at_utc": "2026-12-10T01:10:00+00:00",
        "total_duration_seconds": 600.0,
        "databricks_job_id": 878131971175656,
        "databricks_run_id": 992770395686932,
        "databricks_status": "SUCCESS",
        "databricks_run_page_url": "https://dbc.example.invalid/#run/992?tok=dapi_secret_tok_12345",
        "dbt_status": "SUCCESS",
        "dbt_target": "dev",
        "dbt_version": "1.11.8",
        "dbt_invocation_id": "inv-123",
        "dbt_duration_seconds": 66.3,
        "dbt_models_count": 21,
        "dbt_models_passed": 21,
        "dbt_tests_count": 30,
        "dbt_tests_passed": 30,
        "mf_status": "SUCCESS",
        "mf_target": "dev",
        "mf_returncode": 0,
        "mf_duration_seconds": 52.8,
        "task_statuses": {
            "run_dbt_build_and_test": {
                "state": "success",
                "duration_seconds": 66.3,
                "start_date": "2026-12-10T01:05:00+00:00",
                "end_date": "2026-12-10T01:06:06+00:00",
            }
        },
        "dataset_results": [
            {
                "dataset_name": "pos_sales",
                "extract_mode": "incremental",
                "row_count": 1442,
                "status": "UPLOADED",
            }
        ],
    }
    _write_summary(runs, "e2e-show123", payload)

    assert report.main(["show", "e2e-show123", "--runs-dir", str(runs)]) == 0
    out_show = capsys.readouterr().out
    assert "run_dbt_build_and_test: state=success duration_s=66.3" in out_show
    assert "pos_sales: mode=incremental rows=1442 status=UPLOADED" in out_show
    assert "models=21/21 tests=30/30" in out_show
    assert "dapi_secret_tok_12345" not in out_show
    assert "[REDACTED]" in out_show

    assert report.main(["json", "e2e-show123", "--runs-dir", str(runs)]) == 0
    out_json = capsys.readouterr().out
    parsed_out = json.loads(out_json)
    assert parsed_out["pipeline_run_id"] == "e2e-show123"
    assert parsed_out["dbt_invocation_id"] == "inv-123"
    assert "dapi_secret_tok_12345" not in out_json


def test_missing_status_optional_fields_malformed_and_unreadable_handled(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys
):
    runs = tmp_path / "runs"
    # Missing status + missing optional fields must classify UNKNOWN (never SUCCESS).
    _write_summary(runs, "e2e-missing-status", {"pipeline_run_id": "e2e-missing-status"})
    # Invalid status string -> UNKNOWN.
    _write_summary(runs, "e2e-bad-status", {"pipeline_run_id": "e2e-bad-status", "status": "WEIRD"})
    # Malformed JSON -> skipped with warning.
    _write_summary(runs, "e2e-malformed", "{not valid json")
    # Unrelated folder without execution_summary.json -> ignored cleanly.
    (runs / "e2e-no-summary").mkdir(parents=True)

    # Unreadable file simulation.
    _write_summary(runs, "e2e-unreadable", {"status": "SUCCESS"})
    orig_read_text = Path.read_text

    def _patched_read_text(self: Path, *args, **kwargs):
        if self.parent.name == "e2e-unreadable":
            raise PermissionError("Access denied")
        return orig_read_text(self, *args, **kwargs)

    monkeypatch.setattr(Path, "read_text", _patched_read_text)

    assert report.main(["summary", "--runs-dir", str(runs)]) == 0
    out = capsys.readouterr().out
    assert "Total runs found: 2" in out
    assert "Unknown/incomplete runs: 2" in out
    assert "Successful runs: 0" in out
    assert "Warnings (skipped/malformed): 2" in out


def test_symlink_skipping_and_path_traversal_rejection(tmp_path: Path, capsys):
    runs = tmp_path / "runs"
    runs.mkdir()
    outside = tmp_path / "outside"
    _write_summary(outside, "secret_run", {"status": "SUCCESS"})

    # Path traversal in show/json must fail with exit code 2.
    assert report.main(["show", "../outside", "--runs-dir", str(runs)]) == 2
    assert "Invalid pipeline_run_id" in capsys.readouterr().err
    assert report.main(["json", "..\\outside", "--runs-dir", str(runs)]) == 2
    assert "Invalid pipeline_run_id" in capsys.readouterr().err

    # Symlinked run directory must be skipped if OS permits creating symlinks.
    sym_dir = runs / "e2e-sym"
    try:
        sym_dir.symlink_to(outside / "secret_run", target_is_directory=True)
    except OSError:
        pass
    else:
        assert report.main(["summary", "--runs-dir", str(runs)]) == 0
        out = capsys.readouterr().out
        assert "Total runs found: 0" in out
        assert "Skipped symlinked run directory" in out
