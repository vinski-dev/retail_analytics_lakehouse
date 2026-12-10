from __future__ import annotations

import json
import os
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from scripts import cleanup_airflow_artifacts as cleanup


def _write_plan(run_dir: Path, *, dag_run_id: str, batch_id: str) -> None:
    run_dir.mkdir(parents=True, exist_ok=True)
    (run_dir / "dbt").mkdir(exist_ok=True)
    (run_dir / "metricflow").mkdir(exist_ok=True)
    (run_dir / "ingestion_plan.json").write_text(
        json.dumps(
            {
                "pipeline_run_id": run_dir.name,
                "dag_run_id": dag_run_id,
                "datasets": [{"dataset_name": "orders", "expected_extract_batch_id": batch_id}],
            }
        ),
        encoding="utf-8",
    )


def test_conflicting_and_unconfirmed_apply_flags_rejected(tmp_path: Path, capsys):
    staging = tmp_path / "staging"
    logs = tmp_path / "logs"
    staging.mkdir()
    logs.mkdir()
    sentinel = staging / "keep.txt"
    sentinel.write_text("keep", encoding="utf-8")

    # Conflicting --dry-run and --apply.
    rc1 = cleanup.main(
        ["--dry-run", "--apply", "--staging-dir", str(staging), "--logs-dir", str(logs)]
    )
    assert rc1 == 2
    assert "Conflicting flags" in capsys.readouterr().err

    # --yes without --apply.
    rc2 = cleanup.main(
        ["--yes", "--staging-dir", str(staging), "--logs-dir", str(logs)]
    )
    assert rc2 == 2
    assert "--yes can only be used with --apply" in capsys.readouterr().err
    assert sentinel.exists()


def test_metadata_failure_aborts_without_filesystem_fallback(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys
):
    staging = tmp_path / "staging"
    logs = tmp_path / "logs"
    _write_plan(staging / "runs" / "e2e-old", dag_run_id="manual__1", batch_id="b1")
    logs.mkdir()

    def _fail(*args, **kwargs):
        raise RuntimeError("docker unreachable")

    monkeypatch.setattr(cleanup, "fetch_airflow_dag_runs", _fail)
    rc = cleanup.main(["--staging-dir", str(staging), "--logs-dir", str(logs)])
    err = capsys.readouterr().err
    assert rc == 1
    assert "ABORTED" in err
    assert (staging / "runs" / "e2e-old").exists()


def test_run_classification_and_conservative_success_retention(tmp_path: Path):
    now = datetime.now(UTC)
    staging = tmp_path / "staging"
    logs = tmp_path / "logs"
    runs_dir = staging / "runs"

    _write_plan(runs_dir / "e2e-active", dag_run_id="manual__active", batch_id="b-active")
    _write_plan(runs_dir / "e2e-failed", dag_run_id="manual__failed", batch_id="b-failed")
    _write_plan(runs_dir / "e2e-orphan", dag_run_id="manual__orphan", batch_id="b-orphan")
    (runs_dir / "e2e-unknown").mkdir(parents=True)
    _write_plan(runs_dir / "e2e-succ-new", dag_run_id="manual__succ_new", batch_id="b-s1")
    _write_plan(runs_dir / "e2e-succ-old", dag_run_id="manual__succ_old", batch_id="b-s2")

    # Referenced and unreferenced dataset batches must both remain protected.
    (staging / "pos_sales" / "b-active").mkdir(parents=True)
    (staging / "pos_sales" / "b-unreferenced").mkdir(parents=True)

    meta_file = tmp_path / "dag_runs.json"
    meta_file.write_text(
        json.dumps(
            [
                {
                    "dag_id": "retail_analytics_lakehouse",
                    "run_id": "manual__active",
                    "state": "running",
                    "start_date": (now - timedelta(days=20)).isoformat(),
                    "end_date": None,
                },
                {
                    "dag_id": "retail_analytics_lakehouse",
                    "run_id": "manual__failed",
                    "state": "failed",
                    "start_date": (now - timedelta(days=45)).isoformat(),
                    "end_date": (now - timedelta(days=45)).isoformat(),
                },
                {
                    "dag_id": "retail_analytics_lakehouse",
                    "run_id": "manual__succ_new",
                    "state": "success",
                    "start_date": (now - timedelta(days=2)).isoformat(),
                    "end_date": (now - timedelta(days=2)).isoformat(),
                },
                {
                    "dag_id": "retail_analytics_lakehouse",
                    "run_id": "manual__succ_old",
                    "state": "success",
                    "start_date": (now - timedelta(days=25)).isoformat(),
                    "end_date": (now - timedelta(days=25)).isoformat(),
                },
            ]
        ),
        encoding="utf-8",
    )

    # Create logs including expired scheduler folder and old task log.
    old_task_log = logs / "dag_id=retail_analytics_lakehouse" / "run_id=manual__succ_old"
    old_task_log.mkdir(parents=True)
    old_ts = (now - timedelta(days=40)).timestamp()
    os.utime(old_task_log, (old_ts, old_ts))

    old_sched = logs / "scheduler" / (now - timedelta(days=20)).strftime("%Y-%m-%d")
    old_sched.mkdir(parents=True)

    decisions, ref_batches = cleanup.evaluate_staging_runs(
        staging_root=staging.resolve(),
        dag_runs=json.loads(meta_file.read_text(encoding="utf-8")),
        success_days=14,
        keep_success_count=1,
        failed_days=30,
        now_utc=now,
    )
    by_name = {Path(d.path).name: d for d in decisions}

    assert by_name["e2e-active"].classification == "ACTIVE"
    assert by_name["e2e-active"].eligible_for_deletion is False
    assert by_name["e2e-failed"].classification == "FAILED"
    assert by_name["e2e-failed"].eligible_for_deletion is False
    assert by_name["e2e-orphan"].classification == "ORPHANED"
    assert by_name["e2e-orphan"].eligible_for_deletion is False
    assert by_name["e2e-unknown"].classification == "UNKNOWN"
    assert by_name["e2e-unknown"].eligible_for_deletion is False
    assert by_name["e2e-succ-new"].eligible_for_deletion is False
    assert by_name["e2e-succ-old"].eligible_for_deletion is True
    assert by_name["e2e-succ-old"].children == ["dbt", "metricflow"]

    batch_decisions = cleanup.evaluate_dataset_batches(
        staging_root=staging.resolve(),
        referenced_batch_ids=ref_batches,
    )
    batch_by_name = {Path(d.path).name: d for d in batch_decisions}
    assert batch_by_name["b-active"].classification == "PROTECTED_REFERENCED"
    assert batch_by_name["b-active"].eligible_for_deletion is False
    assert batch_by_name["b-unreferenced"].classification == "UNSUPPORTED"
    assert batch_by_name["b-unreferenced"].eligible_for_deletion is False

    log_decisions = cleanup.evaluate_airflow_logs(
        logs_root=logs.resolve(),
        dag_runs=json.loads(meta_file.read_text(encoding="utf-8")),
        logs_days=30,
        scheduler_logs_days=14,
        now_utc=now,
    )
    log_by_name = {Path(d.path).name: d for d in log_decisions}
    assert log_by_name["run_id=manual__succ_old"].eligible_for_deletion is True
    assert log_by_name[old_sched.name].eligible_for_deletion is True

    # Dry-run CLI must leave every file intact.
    rc = cleanup.main(
        [
            "--dry-run",
            "--success-days",
            "14",
            "--keep-success-count",
            "1",
            "--staging-dir",
            str(staging),
            "--logs-dir",
            str(logs),
            "--metadata-json",
            str(meta_file),
        ]
    )
    assert rc == 0
    assert (runs_dir / "e2e-succ-old").exists()
    assert old_task_log.exists()
    assert old_sched.exists()


def test_queued_and_unrecognized_states_and_latest_n_retention(tmp_path: Path):
    now = datetime.now(UTC)
    staging = tmp_path / "staging"
    runs_dir = staging / "runs"

    _write_plan(runs_dir / "e2e-queued", dag_run_id="manual__queued", batch_id="b-q")
    _write_plan(runs_dir / "e2e-weird", dag_run_id="manual__weird", batch_id="b-w")
    _write_plan(runs_dir / "e2e-exp-kept", dag_run_id="manual__exp_kept", batch_id="b-k")
    _write_plan(runs_dir / "e2e-exp-drop", dag_run_id="manual__exp_drop", batch_id="b-d")

    dag_runs = [
        {
            "dag_id": "retail_analytics_lakehouse",
            "run_id": "manual__queued",
            "state": "queued",
            "start_date": (now - timedelta(days=30)).isoformat(),
            "end_date": None,
        },
        {
            "dag_id": "retail_analytics_lakehouse",
            "run_id": "manual__weird",
            "state": "custom_unknown_state",
            "start_date": (now - timedelta(days=30)).isoformat(),
            "end_date": (now - timedelta(days=30)).isoformat(),
        },
        {
            "dag_id": "retail_analytics_lakehouse",
            "run_id": "manual__exp_kept",
            "state": "success",
            "start_date": (now - timedelta(days=20)).isoformat(),
            "end_date": (now - timedelta(days=20)).isoformat(),
        },
        {
            "dag_id": "retail_analytics_lakehouse",
            "run_id": "manual__exp_drop",
            "state": "success",
            "start_date": (now - timedelta(days=30)).isoformat(),
            "end_date": (now - timedelta(days=30)).isoformat(),
        },
    ]

    decisions, _ = cleanup.evaluate_staging_runs(
        staging_root=staging.resolve(),
        dag_runs=dag_runs,
        success_days=14,
        keep_success_count=1,
        failed_days=30,
        now_utc=now,
    )
    by_name = {Path(d.path).name: d for d in decisions}

    assert by_name["e2e-queued"].classification == "ACTIVE"
    assert by_name["e2e-queued"].eligible_for_deletion is False
    assert by_name["e2e-weird"].classification == "UNKNOWN"
    assert by_name["e2e-weird"].eligible_for_deletion is False
    # Expired successful run retained solely by latest-N count (non-success runs excluded from count).
    assert by_name["e2e-exp-kept"].classification == "SUCCESS"
    assert by_name["e2e-exp-kept"].eligible_for_deletion is False
    assert by_name["e2e-exp-drop"].eligible_for_deletion is True


def test_strict_dag_id_filtering_no_pipeline_fallback_and_duplicate_protection(tmp_path: Path):
    now = datetime.now(UTC)
    staging = tmp_path / "staging"
    runs_dir = staging / "runs"

    # Directory name matches pipeline_run_id of a different success run, but dag_run_id is missing.
    other_run_id = "manual__other_success"
    p_mismatch = runs_dir / cleanup.build_pipeline_run_id(other_run_id)
    _write_plan(p_mismatch, dag_run_id="manual__nonexistent", batch_id="b-m")

    # Run belonging to a different DAG ID must be ignored -> ORPHANED.
    _write_plan(runs_dir / "e2e-other-dag", dag_run_id="manual__other_dag", batch_id="b-o")

    # Duplicate run_id in metadata for target DAG -> UNKNOWN.
    _write_plan(runs_dir / "e2e-dup", dag_run_id="manual__dup", batch_id="b-dup")

    dag_runs = [
        {
            "dag_id": "retail_analytics_lakehouse",
            "run_id": other_run_id,
            "state": "success",
            "start_date": (now - timedelta(days=30)).isoformat(),
            "end_date": (now - timedelta(days=30)).isoformat(),
        },
        {
            "dag_id": "unrelated_dag",
            "run_id": "manual__other_dag",
            "state": "success",
            "start_date": (now - timedelta(days=30)).isoformat(),
            "end_date": (now - timedelta(days=30)).isoformat(),
        },
        {
            "dag_id": "retail_analytics_lakehouse",
            "run_id": "manual__dup",
            "state": "success",
            "start_date": (now - timedelta(days=30)).isoformat(),
            "end_date": (now - timedelta(days=30)).isoformat(),
        },
        {
            "dag_id": "retail_analytics_lakehouse",
            "run_id": "manual__dup",
            "state": "failed",
            "start_date": (now - timedelta(days=30)).isoformat(),
            "end_date": (now - timedelta(days=30)).isoformat(),
        },
    ]

    decisions, _ = cleanup.evaluate_staging_runs(
        staging_root=staging.resolve(),
        dag_runs=dag_runs,
        success_days=14,
        keep_success_count=0,
        failed_days=30,
        now_utc=now,
    )
    by_name = {Path(d.path).name: d for d in decisions}

    assert by_name[p_mismatch.name].classification == "ORPHANED"
    assert by_name[p_mismatch.name].eligible_for_deletion is False
    assert by_name["e2e-other-dag"].classification == "ORPHANED"
    assert by_name["e2e-other-dag"].eligible_for_deletion is False
    assert by_name["e2e-dup"].classification == "UNKNOWN"
    assert by_name["e2e-dup"].eligible_for_deletion is False


def test_path_traversal_symlink_and_windows_oserror_safety(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    root = tmp_path / "staging"
    root.mkdir()
    outside = tmp_path / "outside"
    outside.mkdir()

    assert cleanup.is_safe_child(root / "runs" / "e2e-1", root) is True
    assert cleanup.is_safe_child(root, root) is False
    assert cleanup.is_safe_child(root / ".." / "outside", root) is False
    assert cleanup.is_safe_child(outside, root) is False

    # Symlink skipping (or skip test on Windows if symlink privilege unavailable).
    link_path = root / "sym_outside"
    try:
        link_path.symlink_to(outside, target_is_directory=True)
    except OSError:
        pass
    else:
        assert cleanup.is_safe_child(link_path, root) is False
        assert link_path not in cleanup._safe_scandir_dirs(root)

    # Windows WinError 1920 / OSError handling in _safe_scandir_dirs.
    class _BadEntry:
        name = "latest"
        path = str(root / "latest")

        def is_symlink(self):
            return False

        def is_dir(self, follow_symlinks=False):
            raise OSError(1920, "The file cannot be accessed by the system")

    class _Ctx:
        def __enter__(self):
            return [_BadEntry()]

        def __exit__(self, *args):
            return False

    monkeypatch.setattr(os, "scandir", lambda _: _Ctx())
    assert cleanup._safe_scandir_dirs(root) == []


def test_airflow_logs_protection_and_default_dry_run(tmp_path: Path, capsys):
    now = datetime.now(UTC)
    staging = tmp_path / "staging"
    staging.mkdir()
    logs = tmp_path / "logs"

    active_log = logs / "dag_id=retail_analytics_lakehouse" / "run_id=manual__active"
    active_log.mkdir(parents=True)
    # Windows NTFS colon-encoded run_id directory.
    win_log = logs / "dag_id=retail_analytics_lakehouse" / "run_id=manual__2026-12-09T17\uf03a03\uf03a07+00\uf03a00"
    win_log.mkdir(parents=True)

    today_sched = logs / "scheduler" / now.strftime("%Y-%m-%d")
    today_sched.mkdir(parents=True)

    meta_file = tmp_path / "dag_runs.json"
    meta_file.write_text(
        json.dumps(
            [
                {
                    "dag_id": "retail_analytics_lakehouse",
                    "run_id": "manual__active",
                    "state": "running",
                },
                {
                    "dag_id": "retail_analytics_lakehouse",
                    "run_id": "manual__2026-12-09T17:03:07+00:00",
                    "state": "success",
                },
            ]
        ),
        encoding="utf-8",
    )

    log_decisions = cleanup.evaluate_airflow_logs(
        logs_root=logs.resolve(),
        dag_runs=json.loads(meta_file.read_text(encoding="utf-8")),
        logs_days=30,
        scheduler_logs_days=14,
        now_utc=now,
    )
    by_name = {Path(d.path).name: d for d in log_decisions}
    assert by_name["run_id=manual__active"].classification == "ACTIVE"
    assert by_name["run_id=manual__active"].eligible_for_deletion is False
    assert by_name["run_id=manual__2026-12-09T17\uf03a03\uf03a07+00\uf03a00"].classification == "SUCCESS"
    assert by_name["run_id=manual__2026-12-09T17\uf03a03\uf03a07+00\uf03a00"].dag_run_id == "manual__2026-12-09T17:03:07+00:00"
    assert by_name["run_id=manual__2026-12-09T17\uf03a03\uf03a07+00\uf03a00"].eligible_for_deletion is False
    assert by_name[today_sched.name].classification == "RETAINED"
    assert by_name[today_sched.name].eligible_for_deletion is False

    # Omitting --dry-run must still run in DRY_RUN mode.
    rc = cleanup.main(
        [
            "--staging-dir",
            str(staging),
            "--logs-dir",
            str(logs),
            "--metadata-json",
            str(meta_file),
        ]
    )
    out = json.loads(capsys.readouterr().out)
    assert rc == 0
    assert out["mode"] == "DRY_RUN"
    assert out["eligible_count"] == 0


def test_apply_deletes_only_eligible_artifacts_and_revalidates(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys
):
    now = datetime.now(UTC)
    staging = tmp_path / "staging"
    logs = tmp_path / "logs"
    runs_dir = staging / "runs"

    _write_plan(runs_dir / "e2e-active", dag_run_id="manual__active", batch_id="b-act")
    _write_plan(runs_dir / "e2e-failed", dag_run_id="manual__failed", batch_id="b-fail")
    _write_plan(runs_dir / "e2e-succ-keep", dag_run_id="manual__succ_keep", batch_id="b-sk")
    _write_plan(runs_dir / "e2e-succ-old", dag_run_id="manual__succ_old", batch_id="b-so")

    batch_dir = staging / "pos_sales" / "b-so"
    batch_dir.mkdir(parents=True)

    old_task_log = logs / "dag_id=retail_analytics_lakehouse" / "run_id=manual__succ_old"
    old_task_log.mkdir(parents=True)
    old_ts = (now - timedelta(days=40)).timestamp()
    os.utime(old_task_log, (old_ts, old_ts))

    old_sched = logs / "scheduler" / (now - timedelta(days=20)).strftime("%Y-%m-%d")
    old_sched.mkdir(parents=True)
    today_sched = logs / "scheduler" / now.strftime("%Y-%m-%d")
    today_sched.mkdir(parents=True)

    meta_file = tmp_path / "dag_runs.json"
    meta_file.write_text(
        json.dumps(
            [
                {"dag_id": "retail_analytics_lakehouse", "run_id": "manual__active", "state": "running"},
                {
                    "dag_id": "retail_analytics_lakehouse",
                    "run_id": "manual__failed",
                    "state": "failed",
                    "end_date": (now - timedelta(days=45)).isoformat(),
                },
                {
                    "dag_id": "retail_analytics_lakehouse",
                    "run_id": "manual__succ_keep",
                    "state": "success",
                    "end_date": (now - timedelta(days=2)).isoformat(),
                },
                {
                    "dag_id": "retail_analytics_lakehouse",
                    "run_id": "manual__succ_old",
                    "state": "success",
                    "end_date": (now - timedelta(days=25)).isoformat(),
                },
            ]
        ),
        encoding="utf-8",
    )

    # Non-interactive --apply without --yes must abort without deleting.
    rc_no_yes = cleanup.main(
        [
            "--apply",
            "--staging-dir",
            str(staging),
            "--logs-dir",
            str(logs),
            "--metadata-json",
            str(meta_file),
        ]
    )
    assert rc_no_yes == 2
    assert (runs_dir / "e2e-succ-old").exists()

    # Pre-deletion revalidation failure must abort without deleting anything.
    call_count = 0
    orig_fetch = cleanup.fetch_airflow_dag_runs

    def _fail_second(path=None):
        nonlocal call_count
        call_count += 1
        if call_count >= 2:
            raise RuntimeError("metadata lost on revalidation")
        return orig_fetch(path)

    monkeypatch.setattr(cleanup, "fetch_airflow_dag_runs", _fail_second)
    rc_reval_fail = cleanup.main(
        [
            "--apply",
            "--yes",
            "--keep-success-count",
            "1",
            "--staging-dir",
            str(staging),
            "--logs-dir",
            str(logs),
            "--metadata-json",
            str(meta_file),
        ]
    )
    assert rc_reval_fail == 1
    assert (runs_dir / "e2e-succ-old").exists()

    # Valid --apply --yes deletes only eligible old SUCCESS run, expired task log, and expired scheduler log.
    monkeypatch.setattr(cleanup, "fetch_airflow_dag_runs", orig_fetch)
    capsys.readouterr()
    rc_apply = cleanup.main(
        [
            "--apply",
            "--yes",
            "--keep-success-count",
            "1",
            "--staging-dir",
            str(staging),
            "--logs-dir",
            str(logs),
            "--metadata-json",
            str(meta_file),
        ]
    )
    out = json.loads(capsys.readouterr().out)
    assert rc_apply == 0
    assert out["mode"] == "APPLY"
    assert out["deleted_count"] == 3
    assert not (runs_dir / "e2e-succ-old").exists()
    assert not old_task_log.exists()
    assert not old_sched.exists()
    # Protected artifacts remain intact.
    assert (runs_dir / "e2e-active").exists()
    assert (runs_dir / "e2e-failed").exists()
    assert (runs_dir / "e2e-succ-keep").exists()
    assert batch_dir.exists()
    assert today_sched.exists()

    # Second --apply --yes has 0 eligible candidates and exits 0 cleanly.
    rc_empty = cleanup.main(
        [
            "--apply",
            "--yes",
            "--keep-success-count",
            "1",
            "--staging-dir",
            str(staging),
            "--logs-dir",
            str(logs),
            "--metadata-json",
            str(meta_file),
        ]
    )
    out_empty = json.loads(capsys.readouterr().out)
    assert rc_empty == 0
    assert out_empty["deleted_count"] == 0
