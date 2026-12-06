from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import MagicMock

import pytest
from databricks.sdk.service.jobs import RunLifeCycleState, RunResultState
from databricks.sdk.service.sql import StatementState

from ingestion.config import DatabricksSettings, PostgresSettings
from ingestion.postgres_extractor import BatchConflictError, compute_extract_batch_id
from lakehouse.silver_processor import DATASET_ORDER
from scripts import run_e2e


def _setup_local_env(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> tuple[Path, Path]:
    staging_dir = tmp_path / "staging"
    profiles_dir = tmp_path / "profiles"
    profiles_dir.mkdir(parents=True, exist_ok=True)
    (profiles_dir / "profiles.yml").write_text("retail_analytics_lakehouse: {}\n", encoding="utf-8")

    monkeypatch.setattr(
        run_e2e,
        "PostgresSettings",
        lambda: PostgresSettings(
            pghost="localhost",
            pgport=5432,
            pgdatabase="retail_source",
            pguser="retail_reader",
            pgpassword="super-secret-pg-password",
        ),
    )
    monkeypatch.setattr(
        run_e2e,
        "DatabricksSettings",
        lambda: DatabricksSettings(
            databricks_host="https://example.cloud.databricks.com",
            databricks_token="dapi-super-secret-token-123456",
            databricks_catalog="retail_lakehouse",
        ),
    )
    monkeypatch.setattr(run_e2e, "resolve_venv_executable", lambda name: tmp_path / f"{name}.exe")
    return staging_dir, profiles_dir


def _make_manifest(
    batch_dir: Path,
    dataset_name: str,
    batch_id: str,
    row_count: int = 5,
    sha: str = "abc123",
) -> Path:
    batch_dir.mkdir(parents=True, exist_ok=True)
    (batch_dir / "_SUCCESS").write_text("", encoding="utf-8")
    manifest = {
        "extract_batch_id": batch_id,
        "dataset_name": dataset_name,
        "expected_row_count": row_count,
        "parquet_sha256": sha,
    }
    (batch_dir / "_MANIFEST.json").write_text(json.dumps(manifest), encoding="utf-8")
    return batch_dir


def _mock_ws(
    wm_rows: list[list[Any]] | None = None,
    job_id: int = 101,
    active_runs: list[Any] | None = None,
    run_result_state: RunResultState = RunResultState.SUCCESS,
) -> MagicMock:
    ws = MagicMock()
    ws.jobs.list.return_value = [SimpleNamespace(job_id=job_id)]
    ws.jobs.list_runs.return_value = active_runs or []

    stmt_resp = SimpleNamespace(
        status=SimpleNamespace(state=StatementState.SUCCEEDED, error=None),
        result=SimpleNamespace(data_array=wm_rows or []),
    )
    ws.statement_execution.execute_statement.return_value = stmt_resp

    run_obj = SimpleNamespace(
        run_id=999,
        run_page_url="https://example.cloud.databricks.com/#job/101/run/999",
        state=SimpleNamespace(
            life_cycle_state=RunLifeCycleState.TERMINATED,
            result_state=run_result_state,
            state_message="done",
        ),
        tasks=[
            SimpleNamespace(
                task_key="bronze_and_silver",
                run_id=1000,
                state=SimpleNamespace(
                    result_state=run_result_state,
                    state_message="task msg",
                ),
            )
        ],
    )
    wait_obj = MagicMock()
    wait_obj.run_id = 999
    wait_obj.result.return_value = run_obj
    ws.jobs.run_now.return_value = wait_obj
    return ws


def test_cli_validation_rejects_invalid_options(monkeypatch, tmp_path):
    _setup_local_env(monkeypatch, tmp_path)

    with pytest.raises(ValueError, match="Unknown dataset"):
        run_e2e.main(["--dataset", "not_a_dataset"])

    with pytest.raises(ValueError, match="greater than 0"):
        run_e2e.main(["--job-timeout-seconds", "0"])

    with pytest.raises(ValueError, match="All pipeline stages are skipped"):
        run_e2e.main(["--skip-extract-upload", "--skip-databricks", "--skip-dbt"])


def test_dry_run_has_zero_side_effects(monkeypatch, tmp_path, capsys):
    staging_dir, profiles_dir = _setup_local_env(monkeypatch, tmp_path)

    ws_mock = MagicMock()
    extract_mock = MagicMock()
    upload_mock = MagicMock()
    subproc_mock = MagicMock()

    monkeypatch.setattr(run_e2e, "build_workspace_client", ws_mock)
    monkeypatch.setattr(run_e2e, "extract_dataset_to_parquet", extract_mock)
    monkeypatch.setattr(run_e2e, "upload_batch_to_volume", upload_mock)
    monkeypatch.setattr(run_e2e.subprocess, "run", subproc_mock)

    rc = run_e2e.main([
        "--dry-run",
        "--staging-dir", str(staging_dir),
        "--profiles-dir", str(profiles_dir),
    ])
    assert rc == 0
    ws_mock.assert_not_called()
    extract_mock.assert_not_called()
    upload_mock.assert_not_called()
    subproc_mock.assert_not_called()
    assert not staging_dir.exists()

    out = capsys.readouterr().out
    assert "[DRY-RUN]" in out
    assert "[dev] Retail Lakehouse Bronze & Silver" in out
    for ds in DATASET_ORDER:
        assert ds in out


def test_end_to_end_initial_and_incremental_and_snapshot_flow(monkeypatch, tmp_path):
    staging_dir, profiles_dir = _setup_local_env(monkeypatch, tmp_path)
    ws = _mock_ws(
        wm_rows=[
            ["store_master", "2026-01-10T00:00:00"],
        ]
    )
    monkeypatch.setattr(run_e2e, "build_workspace_client", lambda s: ws)

    max_wm = datetime(2026, 1, 15, 12, 0, 0)
    monkeypatch.setattr(
        run_e2e,
        "query_source_max_watermark",
        lambda pg, cfg: max_wm if cfg.watermark_column else None,
    )

    extract_calls: list[tuple[str, datetime | None, datetime | None]] = []

    def fake_extract(
        dataset_name,
        cfg,
        pg_settings,
        staging_root,
        watermark_start,
        watermark_end,
        logical_run_key,
    ):
        extract_calls.append((dataset_name, watermark_start, watermark_end))
        assert logical_run_key == "e2e-dev"
        batch_id = f"batch-{dataset_name}"
        return _make_manifest(staging_root / dataset_name / batch_id, dataset_name, batch_id, 10)

    monkeypatch.setattr(run_e2e, "extract_dataset_to_parquet", fake_extract)
    monkeypatch.setattr(
        run_e2e,
        "upload_batch_to_volume",
        lambda batch_dir, settings, client=None: (
            f"/Volumes/retail_lakehouse/bronze/raw_extracts/"
            f"{batch_dir.parent.name}/{batch_dir.name}"
        ),
    )

    subproc_cmds: list[list[str]] = []

    def fake_subproc(cmd, cwd, env, capture_output, text, check, **kwargs):
        subproc_cmds.append(cmd)
        return SimpleNamespace(returncode=0, stdout="ok", stderr="")

    monkeypatch.setattr(run_e2e.subprocess, "run", fake_subproc)

    rc = run_e2e.main([
        "--staging-dir", str(staging_dir),
        "--profiles-dir", str(profiles_dir),
    ])
    assert rc == 0

    # Verify canonical DATASET_ORDER and watermark boundaries
    assert [c[0] for c in extract_calls] == list(DATASET_ORDER)
    call_map = {ds: (ws_start, ws_end) for ds, ws_start, ws_end in extract_calls}
    assert call_map["store_master"] == (datetime(2026, 1, 10, 0, 0, 0), max_wm)
    assert call_map["pos_sales"] == (None, max_wm)  # initial incremental
    assert call_map["inventory_opening_snapshot"] == (None, None)  # full snapshot

    # Verify Databricks job triggered with catalog & dataset
    ws.jobs.run_now.assert_called_once_with(
        job_id=101,
        python_params=["--catalog", "retail_lakehouse", "--dataset", "all"],
    )

    # Verify dbt build followed by mf validate-configs
    assert len(subproc_cmds) == 2
    assert "build" in subproc_cmds[0]
    assert "validate-configs" in subproc_cmds[1]
    assert "--dw-timeout" in subproc_cmds[1]

    # Verify lock cleaned up and JSON report written
    assert not (staging_dir / ".e2e_pipeline.lock").exists()
    reports = list((staging_dir / "runs").glob("e2e-*.json"))
    assert len(reports) == 1
    report_data = json.loads(reports[0].read_text(encoding="utf-8"))
    assert report_data["status"] == "SUCCESS"
    assert len(report_data["datasets"]) == 6


def test_no_change_incremental_batch_skips_upload(monkeypatch, tmp_path):
    staging_dir, profiles_dir = _setup_local_env(monkeypatch, tmp_path)
    ws = _mock_ws(wm_rows=[["store_master", "2026-01-10T00:00:00"]])
    monkeypatch.setattr(run_e2e, "build_workspace_client", lambda s: ws)
    monkeypatch.setattr(
        run_e2e,
        "query_source_max_watermark",
        lambda pg, cfg: datetime(2026, 1, 10, 0, 0, 0),
    )
    monkeypatch.setattr(
        run_e2e,
        "extract_dataset_to_parquet",
        lambda **kw: _make_manifest(
            kw["staging_root"] / "store_master" / "b0", "store_master", "b0", row_count=0
        ),
    )
    upload_mock = MagicMock()
    monkeypatch.setattr(run_e2e, "upload_batch_to_volume", upload_mock)
    monkeypatch.setattr(
        run_e2e.subprocess,
        "run",
        lambda *a, **kw: SimpleNamespace(returncode=0, stdout="ok", stderr=""),
    )

    rc = run_e2e.main([
        "--dataset", "store_master",
        "--staging-dir", str(staging_dir),
        "--profiles-dir", str(profiles_dir),
    ])
    assert rc == 0
    upload_mock.assert_not_called()

    report_path = next((staging_dir / "runs").glob("e2e-*.json"))
    report_data = json.loads(report_path.read_text(encoding="utf-8"))
    assert report_data["datasets"][0]["status"] == "NO_CHANGES"
    assert report_data["datasets"][0]["upload_status"] == "SKIPPED_NO_CHANGES"


def test_tz_aware_source_watermark_rejected(monkeypatch, tmp_path):
    staging_dir, profiles_dir = _setup_local_env(monkeypatch, tmp_path)
    ws = _mock_ws()
    monkeypatch.setattr(run_e2e, "build_workspace_client", lambda s: ws)

    fake_cur = MagicMock()
    fake_cur.fetchone.return_value = {"max_wm": datetime(2026, 1, 1, 0, 0, tzinfo=UTC)}
    fake_conn = MagicMock()
    fake_conn.__enter__.return_value = fake_conn
    fake_conn.cursor.return_value.__enter__.return_value = fake_cur
    monkeypatch.setattr(run_e2e.psycopg, "connect", lambda *a, **kw: fake_conn)

    rc = run_e2e.main([
        "--dataset", "store_master",
        "--staging-dir", str(staging_dir),
        "--profiles-dir", str(profiles_dir),
    ])
    assert rc == 1
    ws.jobs.run_now.assert_not_called()
    report_data = json.loads(next((staging_dir / "runs").glob("e2e-*.json")).read_text())
    assert report_data["failed_stage"] == "extract_parquet"
    assert "Timezone-aware" in report_data["error_summary"]


def test_upload_conflict_aborts_before_databricks_and_redacts_secrets(
    monkeypatch, tmp_path, capsys
):
    staging_dir, profiles_dir = _setup_local_env(monkeypatch, tmp_path)
    ws = _mock_ws()
    monkeypatch.setattr(run_e2e, "build_workspace_client", lambda s: ws)
    monkeypatch.setattr(
        run_e2e,
        "query_source_max_watermark",
        lambda pg, cfg: datetime(2026, 1, 10, 0, 0, 0),
    )
    monkeypatch.setattr(
        run_e2e,
        "extract_dataset_to_parquet",
        lambda **kw: _make_manifest(
            kw["staging_root"] / "store_master" / "b1", "store_master", "b1", row_count=3
        ),
    )

    def fail_upload(*a, **kw):
        raise BatchConflictError(
            "Checksum conflict using token dapi-super-secret-token-123456 and "
            "pw super-secret-pg-password"
        )

    monkeypatch.setattr(run_e2e, "upload_batch_to_volume", fail_upload)

    rc = run_e2e.main([
        "--dataset", "store_master",
        "--staging-dir", str(staging_dir),
        "--profiles-dir", str(profiles_dir),
    ])
    assert rc == 1
    ws.jobs.run_now.assert_not_called()

    out = capsys.readouterr().out
    assert "super-secret-pg-password" not in out
    assert "dapi-super-secret-token-123456" not in out

    report_text = next((staging_dir / "runs").glob("e2e-*.json")).read_text(encoding="utf-8")
    assert "super-secret-pg-password" not in report_text
    assert "dapi-super-secret-token-123456" not in report_text
    assert "[REDACTED]" in report_text


def test_databricks_job_failure_and_timeout_cancellation(monkeypatch, tmp_path):
    staging_dir, profiles_dir = _setup_local_env(monkeypatch, tmp_path)
    ws = _mock_ws(run_result_state=RunResultState.FAILED)
    ws.jobs.get_run_output.return_value = SimpleNamespace(error="Spark OOM")
    monkeypatch.setattr(run_e2e, "build_workspace_client", lambda s: ws)
    subproc_mock = MagicMock()
    monkeypatch.setattr(run_e2e.subprocess, "run", subproc_mock)

    rc = run_e2e.main([
        "--skip-extract-upload",
        "--staging-dir", str(staging_dir),
        "--profiles-dir", str(profiles_dir),
    ])
    assert rc == 1
    subproc_mock.assert_not_called()

    # Now test timeout -> cancel_run
    ws_timeout = _mock_ws()
    ws_timeout.jobs.run_now.return_value.result.side_effect = TimeoutError("timed out")
    monkeypatch.setattr(run_e2e, "build_workspace_client", lambda s: ws_timeout)

    rc2 = run_e2e.main([
        "--skip-extract-upload",
        "--staging-dir", str(staging_dir),
        "--profiles-dir", str(profiles_dir),
    ])
    assert rc2 == 1
    ws_timeout.jobs.cancel_run.assert_called_once_with(run_id=999)


def test_dbt_and_metricflow_failures_propagate(monkeypatch, tmp_path):
    staging_dir, profiles_dir = _setup_local_env(monkeypatch, tmp_path)
    ws = _mock_ws()
    monkeypatch.setattr(run_e2e, "build_workspace_client", lambda s: ws)

    # dbt fails -> mf not invoked
    calls: list[list[str]] = []

    def fail_dbt(cmd, **kw):
        calls.append(cmd)
        return SimpleNamespace(returncode=2, stdout="", stderr="dbt error")

    monkeypatch.setattr(run_e2e.subprocess, "run", fail_dbt)
    rc = run_e2e.main([
        "--skip-extract-upload",
        "--skip-databricks",
        "--staging-dir", str(staging_dir),
        "--profiles-dir", str(profiles_dir),
    ])
    assert rc == 1
    assert len(calls) == 1

    # dbt succeeds, mf fails -> exit 1
    calls.clear()

    def fail_mf(cmd, **kw):
        calls.append(cmd)
        if "validate-configs" in cmd:
            return SimpleNamespace(returncode=1, stdout="", stderr="mf error")
        return SimpleNamespace(returncode=0, stdout="ok", stderr="")

    monkeypatch.setattr(run_e2e.subprocess, "run", fail_mf)
    rc2 = run_e2e.main([
        "--skip-extract-upload",
        "--skip-databricks",
        "--staging-dir", str(staging_dir),
        "--profiles-dir", str(profiles_dir),
    ])
    assert rc2 == 1
    assert len(calls) == 2


def test_lock_prevents_concurrent_runs_and_cleans_up(monkeypatch, tmp_path):
    staging_dir, profiles_dir = _setup_local_env(monkeypatch, tmp_path)
    lock_file = staging_dir / ".e2e_pipeline.lock"
    lock_file.parent.mkdir(parents=True, exist_ok=True)
    lock_file.write_text("{}", encoding="utf-8")

    with pytest.raises(RuntimeError, match="Another local e2e pipeline run"):
        run_e2e.main([
            "--skip-extract-upload",
            "--skip-databricks",
            "--staging-dir", str(staging_dir),
            "--profiles-dir", str(profiles_dir),
        ])
    lock_file.unlink()

    # Active Databricks run also blocks before extraction
    ws = _mock_ws(active_runs=[SimpleNamespace(run_id=777)])
    monkeypatch.setattr(run_e2e, "build_workspace_client", lambda s: ws)
    extract_mock = MagicMock()
    monkeypatch.setattr(run_e2e, "extract_dataset_to_parquet", extract_mock)

    rc = run_e2e.main([
        "--staging-dir", str(staging_dir),
        "--profiles-dir", str(profiles_dir),
    ])
    assert rc == 1
    extract_mock.assert_not_called()
    assert not lock_file.exists()


def test_deterministic_batch_id_across_retries_and_distinct_windows():
    w1_start = datetime(2026, 1, 1, 0, 0, 0)
    w1_end = datetime(2026, 1, 10, 0, 0, 0)
    w2_end = datetime(2026, 1, 11, 0, 0, 0)

    b1 = compute_extract_batch_id("pos_sales", "incremental", w1_start, w1_end, "e2e-dev")
    b2 = compute_extract_batch_id("pos_sales", "incremental", w1_start, w1_end, "e2e-dev")
    b3 = compute_extract_batch_id("pos_sales", "incremental", w1_start, w2_end, "e2e-dev")

    assert b1 == b2
    assert b1 != b3


def test_overlap_when_wm_end_not_greater_than_wm_start_still_extracts(monkeypatch, tmp_path):
    staging_dir, profiles_dir = _setup_local_env(monkeypatch, tmp_path)
    same_ts = datetime(2026, 1, 10, 0, 0, 0)
    ws = _mock_ws(wm_rows=[["store_master", same_ts.isoformat()]])
    monkeypatch.setattr(run_e2e, "build_workspace_client", lambda s: ws)
    monkeypatch.setattr(run_e2e, "query_source_max_watermark", lambda pg, cfg: same_ts)

    # Non-empty overlap (e.g. late-arriving record inside 3-day overlap window)
    monkeypatch.setattr(
        run_e2e,
        "extract_dataset_to_parquet",
        lambda **kw: _make_manifest(
            kw["staging_root"] / "store_master" / "b-ov", "store_master", "b-ov", row_count=2
        ),
    )
    upload_mock = MagicMock(
        return_value="/Volumes/retail_lakehouse/bronze/raw_extracts/store_master/b-ov"
    )
    monkeypatch.setattr(run_e2e, "upload_batch_to_volume", upload_mock)
    monkeypatch.setattr(
        run_e2e.subprocess,
        "run",
        lambda *a, **kw: SimpleNamespace(returncode=0, stdout="ok", stderr=""),
    )

    rc = run_e2e.main([
        "--dataset", "store_master",
        "--staging-dir", str(staging_dir),
        "--profiles-dir", str(profiles_dir),
    ])
    assert rc == 0
    upload_mock.assert_called_once()


def test_keyboard_interrupt_records_canceled_status_and_cleans_lock(monkeypatch, tmp_path):
    staging_dir, profiles_dir = _setup_local_env(monkeypatch, tmp_path)
    ws = _mock_ws()
    monkeypatch.setattr(run_e2e, "build_workspace_client", lambda s: ws)

    def raise_interrupt(*a, **kw):
        raise KeyboardInterrupt()

    monkeypatch.setattr(run_e2e.subprocess, "run", raise_interrupt)

    rc = run_e2e.main([
        "--skip-extract-upload",
        "--skip-databricks",
        "--staging-dir", str(staging_dir),
        "--profiles-dir", str(profiles_dir),
    ])
    assert rc == 130
    assert not (staging_dir / ".e2e_pipeline.lock").exists()

    report_data = json.loads(next((staging_dir / "runs").glob("e2e-*.json")).read_text())
    assert report_data["status"] == "CANCELED"
    assert report_data["stages"][0]["status"] == "CANCELED"


def test_warehouse_id_validation_and_cancel_confirmation(monkeypatch, tmp_path):
    assert (
        run_e2e.resolve_warehouse_id(None, "/sql/1.0/warehouses/dcee0e7cdff37bc1")
        == "dcee0e7cdff37bc1"
    )
    with pytest.raises(ValueError, match="placeholder"):
        run_e2e.resolve_warehouse_id(None, "/sql/1.0/warehouses/your_warehouse_id")
    with pytest.raises(ValueError, match="Invalid DATABRICKS_HTTP_PATH"):
        run_e2e.resolve_warehouse_id(None, "/bad/path/abc")

    staging_dir, profiles_dir = _setup_local_env(monkeypatch, tmp_path)
    ws = _mock_ws()
    ws.jobs.run_now.return_value.result.side_effect = TimeoutError("timed out")
    cancel_wait = MagicMock()
    cancel_wait.result.return_value = SimpleNamespace(
        state=SimpleNamespace(life_cycle_state=RunLifeCycleState.TERMINATED)
    )
    ws.jobs.cancel_run.return_value = cancel_wait
    monkeypatch.setattr(run_e2e, "build_workspace_client", lambda s: ws)

    rc = run_e2e.main([
        "--skip-extract-upload",
        "--staging-dir", str(staging_dir),
        "--profiles-dir", str(profiles_dir),
    ])
    assert rc == 1
    report_data = json.loads(next((staging_dir / "runs").glob("e2e-*.json")).read_text())
    db_stage = next(s for s in report_data["stages"] if s["stage"] == "databricks_bronze_silver")
    assert db_stage["details"]["cancellation_requested"] is True
    assert db_stage["details"]["cancellation_confirmed"] is True


def test_resolve_dbt_profiles_dir_returns_absolute_and_matches_dbt_and_mf(
    monkeypatch, tmp_path
):
    profiles_dir = tmp_path / "dbt" / ".profiles"
    profiles_dir.mkdir(parents=True, exist_ok=True)
    (profiles_dir / "profiles.yml").write_text("retail_analytics_lakehouse: {}\n", encoding="utf-8")

    monkeypatch.chdir(tmp_path)
    rel_path = Path("dbt/.profiles")

    resolved_rel = run_e2e.resolve_dbt_profiles_dir(rel_path, tmp_path / "dbt", env={})
    resolved_abs = run_e2e.resolve_dbt_profiles_dir(
        profiles_dir.resolve(), tmp_path / "dbt", env={}
    )
    resolved_env = run_e2e.resolve_dbt_profiles_dir(
        None, tmp_path / "dbt", env={"DBT_PROFILES_DIR": "dbt/.profiles"}
    )

    expected = profiles_dir.resolve()
    assert resolved_rel == expected and resolved_rel.is_absolute()
    assert resolved_abs == expected and resolved_abs.is_absolute()
    assert resolved_env == expected and resolved_env.is_absolute()
    assert (resolved_rel / "profiles.yml").exists()

    # Verify both dbt build and mf validate-configs receive the exact same absolute profiles_dir
    staging_dir, _ = _setup_local_env(monkeypatch, tmp_path)
    ws = _mock_ws()
    monkeypatch.setattr(run_e2e, "build_workspace_client", lambda s: ws)

    captured_calls: list[tuple[list[str], dict[str, str]]] = []

    def fake_subproc(cmd, cwd, env, capture_output, text, check, **kwargs):
        captured_calls.append((cmd, env))
        return SimpleNamespace(returncode=0, stdout="ok", stderr="")

    monkeypatch.setattr(run_e2e.subprocess, "run", fake_subproc)

    rc = run_e2e.main([
        "--skip-extract-upload",
        "--skip-databricks",
        "--staging-dir", str(staging_dir),
        "--profiles-dir", "dbt/.profiles",
    ])
    assert rc == 0
    assert len(captured_calls) == 2

    dbt_cmd, _ = captured_calls[0]
    mf_cmd, mf_env = captured_calls[1]
    dbt_profiles_arg = dbt_cmd[dbt_cmd.index("--profiles-dir") + 1]
    assert Path(dbt_profiles_arg).is_absolute()
    assert dbt_profiles_arg == str(expected)
    assert "validate-configs" in mf_cmd
    assert mf_env["DBT_PROFILES_DIR"] == str(expected)
    assert mf_env["PYTHONIOENCODING"] == "utf-8"
    assert mf_env["PYTHONUTF8"] == "1"


def test_subprocess_utf8_env_and_decoding_and_redaction(monkeypatch, tmp_path):
    dotenv = tmp_path / ".env"
    dotenv.write_text("DATABRICKS_TOKEN=dapi-secret-xyz\n", encoding="utf-8")
    env = run_e2e.build_subprocess_env(dotenv_path=dotenv)
    assert env["PYTHONIOENCODING"] == "utf-8"
    assert env["PYTHONUTF8"] == "1"

    captured: dict[str, object] = {}

    def fake_run(cmd, cwd, env, capture_output, text, encoding, errors, check):
        captured["encoding"] = encoding
        captured["errors"] = errors
        captured["env"] = env
        return SimpleNamespace(
            returncode=1,
            stdout="ok 🎉",
            stderr="failed using dapi-secret-xyz",
        )

    monkeypatch.setattr(run_e2e.subprocess, "run", fake_run)
    with pytest.raises(RuntimeError, match="exit code 1") as exc_info:
        run_e2e.run_cli_subprocess(
            cmd=["mf", "validate-configs"],
            cwd=tmp_path,
            env=env,
            secrets=["dapi-secret-xyz"],
            label="mf validate-configs",
        )

    assert captured["encoding"] == "utf-8"
    assert captured["errors"] == "replace"
    assert "dapi-secret-xyz" not in str(exc_info.value)
    assert "[REDACTED]" in str(exc_info.value)
