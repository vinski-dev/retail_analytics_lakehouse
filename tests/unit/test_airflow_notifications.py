from __future__ import annotations

import ast
import json
import logging
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
import requests

from ingestion import airflow_notifications as notif
from ingestion.airflow_planner import build_pipeline_run_id, redact_secrets

DAG_FILE = Path(__file__).resolve().parents[2] / "dags" / "retail_analytics_lakehouse_dag.py"


def _load_dag_helpers():
    source = DAG_FILE.read_text(encoding="utf-8")
    tree = ast.parse(source)
    wanted = {
        "build_execution_summary",
        "persist_execution_summary",
        "finalize_execution_summary",
        "on_task_failure_callback",
    }
    nodes = [n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name in wanted]
    ns = {
        "json": json,
        "Path": Path,
        "Any": object,
        "LOGGER": logging.getLogger("test_notif_dag"),
        "PostgresSettings": lambda: None,
        "DatabricksSettings": lambda: None,
        "collect_secrets": lambda *_: [],
        "redact_secrets": redact_secrets,
        "build_pipeline_run_id": build_pipeline_run_id,
        "build_failure_notification_payload": notif.build_failure_notification_payload,
        "build_completion_notification_payload": notif.build_completion_notification_payload,
        "send_webhook_notification": notif.send_webhook_notification,
    }
    exec(compile(ast.Module(body=nodes, type_ignores=[]), str(DAG_FILE), "exec"), ns)
    return (
        ns["build_execution_summary"],
        ns["persist_execution_summary"],
        ns["finalize_execution_summary"],
        ns["on_task_failure_callback"],
    )


def test_missing_or_empty_webhook_returns_disabled(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.delenv(notif.WEBHOOK_ENV_VAR, raising=False)
    called = False

    def _no_post(*args, **kwargs):
        nonlocal called
        called = True
        raise AssertionError("Should not post when disabled")

    monkeypatch.setattr(requests, "post", _no_post)

    res_missing = notif.send_webhook_notification({"event_type": "pipeline_completion"})
    assert res_missing["status"] == "DISABLED"
    assert called is False

    monkeypatch.setenv(notif.WEBHOOK_ENV_VAR, "   ")
    res_empty = notif.send_webhook_notification({"event_type": "pipeline_failure"})
    assert res_empty["status"] == "DISABLED"
    assert called is False


def test_configured_webhook_sends_single_post_json_headers_and_timeout(
    monkeypatch: pytest.MonkeyPatch, caplog
):
    secret_url = "https://hooks.example.invalid/services/T000/B000/SECRET_HOOK_123"
    monkeypatch.setenv(notif.WEBHOOK_ENV_VAR, secret_url)

    mock_resp = MagicMock()
    mock_resp.status_code = 200
    mock_resp.raise_for_status.return_value = None
    post_mock = MagicMock(return_value=mock_resp)
    monkeypatch.setattr(requests, "post", post_mock)

    payload = {"event_type": "pipeline_completion", "status": "SUCCESS"}
    with caplog.at_level(logging.INFO, logger=notif.__name__):
        res = notif.send_webhook_notification(payload)

    assert res == {"status": "SENT", "event_type": "pipeline_completion", "status_code": 200}
    post_mock.assert_called_once()
    call_args = post_mock.call_args
    assert call_args.args[0] == secret_url
    assert call_args.kwargs["json"] == payload
    assert call_args.kwargs["headers"] == {"Content-Type": "application/json"}
    assert call_args.kwargs["timeout"] == 5
    assert secret_url not in caplog.text


def test_http_and_connection_errors_return_failed_without_exposing_url(
    monkeypatch: pytest.MonkeyPatch, caplog
):
    secret_url = "https://hooks.example.invalid/secret/WEBHOOK_TOKEN_ABC"

    # HTTP 500 error
    bad_resp = MagicMock()
    bad_resp.status_code = 500
    bad_resp.raise_for_status.side_effect = requests.HTTPError(
        f"500 Server Error for url: {secret_url}"
    )
    monkeypatch.setattr(requests, "post", MagicMock(return_value=bad_resp))

    with caplog.at_level(logging.WARNING, logger=notif.__name__):
        res_http = notif.send_webhook_notification(
            {"event_type": "pipeline_failure"}, webhook_url=secret_url
        )
    assert res_http["status"] == "FAILED"
    assert secret_url not in res_http["error"]
    assert "[REDACTED]" in res_http["error"]
    assert secret_url not in caplog.text

    # ConnectionError
    caplog.clear()
    monkeypatch.setattr(
        requests,
        "post",
        MagicMock(side_effect=requests.ConnectionError(f"Failed connecting to {secret_url}")),
    )
    with caplog.at_level(logging.WARNING, logger=notif.__name__):
        res_conn = notif.send_webhook_notification(
            {"event_type": "pipeline_completion"}, webhook_url=secret_url
        )
    assert res_conn["status"] == "FAILED"
    assert secret_url not in res_conn["error"]
    assert "[REDACTED]" in res_conn["error"]
    assert secret_url not in caplog.text


def test_failure_callback_sends_sanitized_context_without_exposing_secrets(
    monkeypatch: pytest.MonkeyPatch,
):
    _, _, _, on_task_failure_callback = _load_dag_helpers()
    secret_url = "https://hooks.example.invalid/services/FAIL_URL_SECRET"
    secret_tok = "dapi_token_secret_98765"
    monkeypatch.setenv(notif.WEBHOOK_ENV_VAR, secret_url)
    monkeypatch.setenv("AIRFLOW_WEBSERVER_PORT", "8082")

    on_task_failure_callback.__globals__["collect_secrets"] = lambda *_: [secret_tok]

    captured: dict = {}

    def fake_post(url, **kwargs):
        captured["url"] = url
        captured["json"] = kwargs["json"]
        resp = MagicMock()
        resp.status_code = 200
        resp.raise_for_status.return_value = None
        return resp

    monkeypatch.setattr(requests, "post", fake_post)

    ctx = {
        "dag": SimpleNamespace(dag_id="retail_analytics_lakehouse"),
        "dag_run": SimpleNamespace(
            run_id="manual__2026-12-10T02:00:00+00:00",
            logical_date="2026-12-10T02:00:00+00:00",
        ),
        "task_instance": SimpleNamespace(task_id="run_metricflow_validation"),
        "logical_date": "2026-12-10T02:00:00+00:00",
        "exception": RuntimeError(f"Auth failed with token={secret_tok}"),
    }
    on_task_failure_callback(ctx)

    payload = captured["json"]
    assert payload["event_type"] == "pipeline_failure"
    assert payload["dag_id"] == "retail_analytics_lakehouse"
    assert payload["dag_run_id"] == "manual__2026-12-10T02:00:00+00:00"
    assert payload["task_id"] == "run_metricflow_validation"
    assert payload["pipeline_run_id"] == build_pipeline_run_id("manual__2026-12-10T02:00:00+00:00")
    assert payload["airflow_ui_url"] == "http://localhost:8082"
    assert secret_tok not in payload["error_summary"]
    assert "[REDACTED]" in payload["error_summary"]
    assert len(payload["error_summary"]) <= 500


def test_completion_notification_success_failed_and_no_url_in_summary(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    build_execution_summary, persist_execution_summary, _, _ = _load_dag_helpers()
    secret_url = "https://hooks.example.invalid/services/COMPLETION_SECRET_URL"
    monkeypatch.setenv(notif.WEBHOOK_ENV_VAR, secret_url)

    # Simulate summary persistence followed by completion notification, even if webhook fails.
    monkeypatch.setattr(
        requests,
        "post",
        MagicMock(side_effect=requests.Timeout(f"Timed out posting to {secret_url}")),
    )

    summary_ok = build_execution_summary(
        {
            "pipeline_run_id": "e2e-ok123",
            "dag_run_id": "manual__ok",
            "logical_run_key": "airflow-dev-e2e-ok123",
            "target": "dev",
            "databricks_job_id": 878131971175656,
            "dbt_result": {"status": "SUCCESS"},
            "mf_result": {"status": "SUCCESS"},
        },
        db_run_id=12345,
        db_run_page_url="https://dbc.example.com/#run/12345",
        total_duration_seconds=42.5,
        failed_tasks=[],
    )
    summary_file = persist_execution_summary(
        summary_ok, staging_dir=tmp_path, pipeline_run_id="e2e-ok123"
    )
    payload_ok = notif.build_completion_notification_payload(
        summary_ok, summary_path=str(summary_file)
    )
    assert payload_ok["event_type"] == "pipeline_completion"
    assert payload_ok["status"] == "SUCCESS"
    assert payload_ok["failed_tasks"] == []
    assert payload_ok["summary_path"] == str(summary_file)

    res_ok = notif.send_webhook_notification(payload_ok)
    assert res_ok["status"] == "FAILED"
    assert secret_url not in summary_file.read_text(encoding="utf-8")
    assert secret_url not in json.dumps(summary_ok)

    # Failed upstream task must produce status FAILED in completion payload.
    summary_fail = build_execution_summary(
        {
            "pipeline_run_id": "e2e-fail123",
            "dag_run_id": "manual__fail",
            "logical_run_key": "airflow-dev-e2e-fail123",
            "target": "dev",
            "databricks_job_id": 878131971175656,
            "dbt_result": {"status": "SUCCESS"},
        },
        failed_tasks=["run_metricflow_validation"],
    )
    payload_fail = notif.build_completion_notification_payload(summary_fail)
    assert payload_fail["status"] == "FAILED"
    assert payload_fail["failed_tasks"] == ["run_metricflow_validation"]


def test_finalize_execution_summary_order_notification_failure_and_persistence_failure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    build_execution_summary, _, finalize_execution_summary, _ = _load_dag_helpers()
    secret_url = "https://hooks.example.invalid/services/FINALIZE_SECRET"
    monkeypatch.setenv(notif.WEBHOOK_ENV_VAR, secret_url)

    # Scenario A & C: Success with notification failure still persists and returns summary.
    monkeypatch.setattr(
        requests,
        "post",
        MagicMock(side_effect=requests.ConnectionError(f"Cannot reach {secret_url}")),
    )
    ok_summary = build_execution_summary(
        {
            "pipeline_run_id": "e2e-fin-ok",
            "dag_run_id": "manual__fin_ok",
            "target": "dev",
            "databricks_job_id": 878131971175656,
            "dbt_result": {"status": "SUCCESS"},
            "mf_result": {"status": "SUCCESS"},
        },
        failed_tasks=[],
    )
    res_ok = finalize_execution_summary(
        ok_summary, staging_dir=tmp_path, pipeline_run_id="e2e-fin-ok"
    )
    assert res_ok["status"] == "SUCCESS"
    assert (tmp_path / "runs" / "e2e-fin-ok" / "execution_summary.json").is_file()

    # Scenario B: Failed upstream task persists & attempts notification BEFORE raising.
    events: list[str] = []
    orig_persist = finalize_execution_summary.__globals__["persist_execution_summary"]

    def _spy_persist(*args, **kwargs):
        events.append("persist")
        return orig_persist(*args, **kwargs)

    def _spy_notify(*args, **kwargs):
        events.append("notify")
        return notif.send_webhook_notification(*args, **kwargs)

    finalize_execution_summary.__globals__["persist_execution_summary"] = _spy_persist
    finalize_execution_summary.__globals__["send_webhook_notification"] = _spy_notify

    fail_summary = build_execution_summary(
        {
            "pipeline_run_id": "e2e-fin-fail",
            "dag_run_id": "manual__fin_fail",
            "target": "dev",
            "databricks_job_id": 878131971175656,
        },
        failed_tasks=["deliberate_failure_probe"],
    )
    with pytest.raises(RuntimeError, match="deliberate_failure_probe") as exc_info:
        finalize_execution_summary(
            fail_summary, staging_dir=tmp_path, pipeline_run_id="e2e-fin-fail"
        )
    assert events == ["persist", "notify"]
    assert secret_url not in str(exc_info.value)
    persisted_fail = json.loads(
        (tmp_path / "runs" / "e2e-fin-fail" / "execution_summary.json").read_text(encoding="utf-8")
    )
    assert persisted_fail["status"] == "FAILED"

    # Skipped tasks + missing XComs without failed_tasks must NOT cause false failure.
    skipped_summary = build_execution_summary(
        {"pipeline_run_id": "e2e-skip", "dag_run_id": "manual__skip", "target": "dev"},
        task_statuses={"some_task": {"state": "skipped", "duration_seconds": 0.1}},
        failed_tasks=[],
    )
    assert skipped_summary["status"] == "SUCCESS"
    finalize_execution_summary(
        skipped_summary, staging_dir=tmp_path, pipeline_run_id="e2e-skip"
    )

    # Scenario D: Summary persistence failure fails safely without touching existing files.
    finalize_execution_summary.__globals__["persist_execution_summary"] = orig_persist

    def _boom_write(*args, **kwargs):
        raise OSError("disk full")

    monkeypatch.setattr(Path, "write_text", _boom_write)
    with pytest.raises(OSError, match="disk full"):
        finalize_execution_summary(
            ok_summary, staging_dir=tmp_path, pipeline_run_id="e2e-fin-diskfull"
        )
    assert (tmp_path / "runs" / "e2e-fin-ok" / "execution_summary.json").is_file()
