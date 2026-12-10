"""Opt-in, secret-safe HTTP webhook notifications for Airflow pipeline events.

Notifications are disabled unless `AIRFLOW_ALERT_WEBHOOK_URL` is non-empty at call time.
All failures are caught and logged cleanly without exposing the webhook URL, headers,
response bodies, or credentials, and never mask task errors or alter DAG status.
"""

from __future__ import annotations

import logging
import os
from typing import Any

import requests

from ingestion.airflow_planner import redact_secrets

LOGGER = logging.getLogger(__name__)

WEBHOOK_ENV_VAR = "AIRFLOW_ALERT_WEBHOOK_URL"
DEFAULT_WEBHOOK_TIMEOUT_SECONDS = 5


def resolve_airflow_ui_url() -> str | None:
    """Construct a safe Airflow UI base URL from non-secret environment configuration."""
    base_url = os.environ.get("AIRFLOW__WEBSERVER__BASE_URL", "").strip()
    if base_url and "@" not in base_url:
        return base_url.rstrip("/")
    port = os.environ.get("AIRFLOW_WEBSERVER_PORT", "").strip()
    if port.isdigit():
        return f"http://localhost:{port}"
    return None


def build_failure_notification_payload(
    *,
    dag_id: str,
    dag_run_id: str,
    task_id: str,
    logical_date: str | None,
    pipeline_run_id: str | None,
    error_summary: str,
    secrets: list[str] | None = None,
    airflow_ui_url: str | None = None,
) -> dict[str, Any]:
    """Build a compact, sanitized failure notification payload."""
    sanitized_error = redact_secrets(error_summary, secrets or [])[:500]
    payload: dict[str, Any] = {
        "event_type": "pipeline_failure",
        "dag_id": dag_id,
        "dag_run_id": dag_run_id,
        "task_id": task_id,
        "logical_date": logical_date,
        "pipeline_run_id": pipeline_run_id,
        "error_summary": sanitized_error,
    }
    ui_url = airflow_ui_url if airflow_ui_url is not None else resolve_airflow_ui_url()
    if ui_url:
        payload["airflow_ui_url"] = ui_url
    return payload


def build_completion_notification_payload(
    summary: dict[str, Any],
    *,
    summary_path: str | None = None,
) -> dict[str, Any]:
    """Build a compact completion notification payload from persisted summary metadata."""
    return {
        "event_type": "pipeline_completion",
        "dag_id": summary.get("dag_id"),
        "dag_run_id": summary.get("dag_run_id"),
        "pipeline_run_id": summary.get("pipeline_run_id"),
        "logical_run_key": summary.get("logical_run_key"),
        "status": summary.get("status"),
        "total_duration_seconds": summary.get("total_duration_seconds"),
        "failed_tasks": list(summary.get("failed_tasks") or []),
        "databricks_run_page_url": summary.get("databricks_run_page_url"),
        "summary_path": summary_path or summary.get("summary_path"),
    }


def send_webhook_notification(
    payload: dict[str, Any],
    webhook_url: str | None = None,
    timeout: int = DEFAULT_WEBHOOK_TIMEOUT_SECONDS,
    secrets: list[str] | None = None,
) -> dict[str, Any]:
    """POST a JSON notification payload if a webhook URL is configured; never raises."""
    raw_url = (
        webhook_url
        if webhook_url is not None
        else os.environ.get(WEBHOOK_ENV_VAR, "")
    )
    url = raw_url.strip() if isinstance(raw_url, str) else ""
    event_type = payload.get("event_type")

    if not url:
        return {
            "status": "DISABLED",
            "event_type": event_type,
            "reason": f"{WEBHOOK_ENV_VAR} is not set",
        }

    all_secrets = sorted({*(secrets or []), url}, key=len, reverse=True)
    try:
        response = requests.post(
            url,
            json=payload,
            headers={"Content-Type": "application/json"},
            timeout=timeout,
        )
        response.raise_for_status()
        LOGGER.info(
            "Webhook notification sent event_type=%s status_code=%s",
            event_type,
            response.status_code,
        )
        return {
            "status": "SENT",
            "event_type": event_type,
            "status_code": response.status_code,
        }
    except Exception as exc:
        safe_err = redact_secrets(f"{type(exc).__name__}: {exc}", all_secrets)[:500]
        LOGGER.warning(
            "Webhook notification failed event_type=%s error=%s",
            event_type,
            safe_err,
        )
        return {
            "status": "FAILED",
            "event_type": event_type,
            "error": safe_err,
        }
