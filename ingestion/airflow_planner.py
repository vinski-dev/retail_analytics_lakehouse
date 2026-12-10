from __future__ import annotations

import hashlib
import os
import re
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, Literal

import psycopg
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.sql import StatementState
from psycopg.rows import dict_row
from pydantic import BaseModel, Field

from ingestion.config import (
    DatabricksSettings,
    DatasetConfig,
    PostgresSettings,
    load_datasets_config,
)
from ingestion.postgres_extractor import (
    BatchConflictError,
    compute_extract_batch_id,
    extract_dataset_to_parquet,
)
from ingestion.volume_uploader import upload_batch_to_volume

DATASET_ORDER: tuple[str, ...] = (
    "store_master",
    "product_master",
    "product_pricing",
    "inventory_opening_snapshot",
    "inventory_movements",
    "pos_sales",
)

DEFAULT_WAREHOUSE_ID = "dcee0e7cdff37bc1"
_WAREHOUSE_PATH_RE = re.compile(r"^/sql/1\.0/warehouses/([A-Za-z0-9_-]+)$")
_PLACEHOLDER_WAREHOUSE_IDS = {"your_warehouse_id", "replace_with_warehouse_id"}


class DatasetPlanItem(BaseModel):
    """Persisted extraction boundaries and deterministic batch ID for a dataset."""

    dataset_name: str
    extract_mode: Literal["incremental", "full_snapshot"]
    watermark_column: str | None = None
    watermark_overlap_days: int = Field(ge=0)
    watermark_start: str | None = None
    watermark_end: str | None = None
    effective_watermark_start: str | None = None
    expected_extract_batch_id: str


class IngestionPlan(BaseModel):
    """Persisted, retry-stable ingestion plan for a single Airflow DAG run."""

    pipeline_run_id: str
    dag_run_id: str
    target: Literal["dev", "prod"]
    catalog: str
    dataset_scope: str
    logical_run_key: str
    created_at_utc: str
    datasets: list[DatasetPlanItem] = Field(min_length=1)


def build_pipeline_run_id(dag_run_id: str, override: str | None = None) -> str:
    """Return a deterministic, filesystem-safe `e2e-<12-hex>` run identifier."""

    if override:
        cleaned = override.strip()
        if cleaned and cleaned.lower() not in {"null", "none"}:
            return cleaned
    digest = hashlib.sha256(dag_run_id.encode("utf-8")).hexdigest()[:12]
    return f"e2e-{digest}"


def resolve_warehouse_id(
    http_path: str | None = None,
    explicit_warehouse_id: str | None = None,
) -> str:
    """Resolve and validate SQL Warehouse ID from explicit value, HTTP path, or default."""

    if explicit_warehouse_id is not None:
        cleaned = explicit_warehouse_id.strip()
        if not cleaned or cleaned in _PLACEHOLDER_WAREHOUSE_IDS:
            raise ValueError(f"Invalid warehouse_id value: '{explicit_warehouse_id}'.")
        return cleaned
    if http_path is not None and http_path.strip():
        match = _WAREHOUSE_PATH_RE.match(http_path.strip())
        if not match:
            raise ValueError(
                f"Invalid DATABRICKS_HTTP_PATH '{http_path}'. "
                "Expected '/sql/1.0/warehouses/<warehouse_id>'."
            )
        wh_id = match.group(1)
        if wh_id in _PLACEHOLDER_WAREHOUSE_IDS:
            raise ValueError(
                f"DATABRICKS_HTTP_PATH contains placeholder warehouse ID '{wh_id}'."
            )
        return wh_id
    return DEFAULT_WAREHOUSE_ID


def resolve_selected_datasets(
    dataset_param: str,
    datasets: dict[str, DatasetConfig],
) -> list[str]:
    """Return ordered dataset names matching the requested scope."""

    if dataset_param == "all":
        return [d for d in DATASET_ORDER if d in datasets]
    if dataset_param not in datasets:
        raise ValueError(
            f"Unknown dataset '{dataset_param}'. Available: {sorted(datasets.keys())}"
        )
    return [dataset_param]


def collect_secrets(
    pg_settings: PostgresSettings,
    db_settings: DatabricksSettings,
) -> list[str]:
    """Collect sensitive strings that must never appear in Airflow logs or XCom."""

    candidates: list[str] = []
    if pg_settings.pgpassword:
        candidates.append(pg_settings.pgpassword)
    if db_settings.databricks_token:
        candidates.append(db_settings.databricks_token)
    for k, v in os.environ.items():
        if v and any(suffix in k.upper() for suffix in ("PASSWORD", "TOKEN", "SECRET")):
            candidates.append(v)
    return sorted({c for c in candidates if len(c) >= 4}, key=len, reverse=True)


def redact_secrets(text: str, secrets: list[str]) -> str:
    """Replace any known secret values or Databricks PATs in text with [REDACTED]."""

    redacted = text
    for secret in secrets:
        redacted = redacted.replace(secret, "[REDACTED]")
    return re.sub(r"dapi[a-zA-Z0-9_-]{8,}", "[REDACTED]", redacted)


def _parse_naive_iso(raw: str | None) -> datetime | None:
    if raw is None:
        return None
    parsed = datetime.fromisoformat(raw)
    if parsed.tzinfo is not None:
        raise ValueError(f"Timezone-aware timestamp is not allowed: '{raw}'.")
    return parsed


def fetch_bronze_watermarks(
    ws: WorkspaceClient,
    catalog: str,
    warehouse_id: str,
) -> dict[str, datetime | None]:
    """Query {catalog}.control.bronze_watermarks via SQL Warehouse Statement Execution."""

    sql = f"SELECT dataset_name, last_watermark FROM {catalog}.control.bronze_watermarks"
    resp = ws.statement_execution.execute_statement(
        statement=sql,
        warehouse_id=warehouse_id,
        catalog=catalog,
        schema="control",
        wait_timeout="30s",
    )
    state = resp.status.state if resp.status else None
    if state != StatementState.SUCCEEDED:
        err_msg = (
            resp.status.error.message
            if resp.status and resp.status.error
            else f"Statement ended in state {state}"
        )
        raise RuntimeError(f"Failed to query {catalog}.control.bronze_watermarks: {err_msg}")

    watermarks: dict[str, datetime | None] = {}
    rows = resp.result.data_array if resp.result and resp.result.data_array else []
    for row in rows:
        ds_name = row[0]
        raw_wm = row[1]
        if raw_wm is None:
            watermarks[ds_name] = None
            continue
        parsed = datetime.fromisoformat(str(raw_wm))
        if parsed.tzinfo is not None:
            raise ValueError(
                f"Timezone-aware watermark '{raw_wm}' returned for dataset '{ds_name}'."
            )
        watermarks[ds_name] = parsed
    return watermarks


def query_source_max_watermark(
    pg_settings: PostgresSettings,
    cfg: DatasetConfig,
) -> datetime | None:
    """Query MAX(watermark_column) from PostgreSQL source table and validate TIMESTAMP_NTZ."""

    if not cfg.watermark_column:
        return None
    sql = (
        f"SELECT MAX({cfg.watermark_column}) AS max_wm "
        f"FROM {cfg.source_schema}.{cfg.source_table}"
    )
    with psycopg.connect(pg_settings.dsn(), row_factory=dict_row) as conn:
        with conn.cursor() as cur:
            cur.execute(sql)
            row = cur.fetchone()
    max_wm = row["max_wm"] if row else None
    if max_wm is None:
        return None
    if not isinstance(max_wm, datetime):
        raise TypeError(
            f"Expected datetime for MAX({cfg.watermark_column}) on "
            f"{cfg.source_schema}.{cfg.source_table}, got {type(max_wm).__name__}."
        )
    if max_wm.tzinfo is not None:
        raise ValueError(
            f"Timezone-aware timestamp '{max_wm.isoformat()}' returned by "
            f"{cfg.source_schema}.{cfg.source_table}.{cfg.watermark_column}."
        )
    return max_wm


def get_plan_path(staging_root: Path, pipeline_run_id: str) -> Path:
    """Return canonical path for a run's persisted ingestion plan."""

    return staging_root / "runs" / pipeline_run_id / "ingestion_plan.json"


def validate_persisted_plan(
    plan: IngestionPlan,
    *,
    pipeline_run_id: str,
    dag_run_id: str,
    target: str,
    catalog: str,
    dataset_scope: str,
    expected_datasets: list[str],
) -> None:
    """Verify an existing plan's identity, dataset order, and deterministic batch IDs."""

    if plan.pipeline_run_id != pipeline_run_id:
        raise ValueError(
            f"Plan pipeline_run_id mismatch: '{plan.pipeline_run_id}' != '{pipeline_run_id}'."
        )
    if plan.dag_run_id != dag_run_id:
        raise ValueError(f"Plan dag_run_id mismatch: '{plan.dag_run_id}' != '{dag_run_id}'.")
    if plan.target != target:
        raise ValueError(f"Plan target mismatch: '{plan.target}' != '{target}'.")
    if plan.catalog != catalog:
        raise ValueError(f"Plan catalog mismatch: '{plan.catalog}' != '{catalog}'.")
    if plan.dataset_scope != dataset_scope:
        raise ValueError(
            f"Plan dataset_scope mismatch: '{plan.dataset_scope}' != '{dataset_scope}'."
        )

    plan_names = [item.dataset_name for item in plan.datasets]
    if plan_names != expected_datasets:
        raise ValueError(
            f"Plan dataset order mismatch: {plan_names} != {expected_datasets}."
        )

    for item in plan.datasets:
        wm_start = _parse_naive_iso(item.watermark_start)
        wm_end = _parse_naive_iso(item.watermark_end)
        eff_start = _parse_naive_iso(item.effective_watermark_start)
        expected_eff = (
            wm_start - timedelta(days=item.watermark_overlap_days)
            if wm_start is not None and item.watermark_overlap_days > 0
            else wm_start
        )
        if eff_start != expected_eff:
            raise ValueError(
                f"Plan effective_watermark_start mismatch for '{item.dataset_name}': "
                f"{eff_start} != {expected_eff}."
            )
        recomputed_id = compute_extract_batch_id(
            dataset_name=item.dataset_name,
            extract_mode=item.extract_mode,
            watermark_start=eff_start,
            watermark_end=wm_end,
            logical_run_key=plan.logical_run_key,
        )
        if item.expected_extract_batch_id != recomputed_id:
            raise ValueError(
                f"Plan expected_extract_batch_id mismatch for '{item.dataset_name}': "
                f"{item.expected_extract_batch_id} != {recomputed_id}."
            )


def _write_plan_atomically(plan: IngestionPlan, plan_path: Path) -> None:
    plan_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = plan_path.with_name(f"{plan_path.name}.tmp")
    tmp_path.write_text(plan.model_dump_json(indent=2), encoding="utf-8")
    tmp_path.replace(plan_path)


def resolve_or_load_ingestion_plan(
    *,
    pipeline_run_id: str,
    dag_run_id: str,
    target: Literal["dev", "prod"],
    catalog: str,
    dataset_scope: str,
    warehouse_id: str,
    staging_root: Path,
    pg_settings: PostgresSettings | None = None,
    db_settings: DatabricksSettings | None = None,
    ws_client: WorkspaceClient | None = None,
    datasets: dict[str, DatasetConfig] | None = None,
) -> tuple[IngestionPlan, Path, bool]:
    """
    Load and validate an existing ingestion plan for this run, or resolve watermark
    boundaries from Databricks/PostgreSQL and persist a new plan atomically.
    """

    all_datasets = datasets if datasets is not None else load_datasets_config()
    selected = resolve_selected_datasets(dataset_scope, all_datasets)
    plan_path = get_plan_path(staging_root, pipeline_run_id)

    if plan_path.exists():
        existing = IngestionPlan.model_validate_json(plan_path.read_text(encoding="utf-8"))
        validate_persisted_plan(
            existing,
            pipeline_run_id=pipeline_run_id,
            dag_run_id=dag_run_id,
            target=target,
            catalog=catalog,
            dataset_scope=dataset_scope,
            expected_datasets=selected,
        )
        return existing, plan_path, True

    pg = pg_settings or PostgresSettings()
    db = db_settings or DatabricksSettings()
    ws = ws_client or WorkspaceClient(
        host=db.databricks_host or None,
        token=db.databricks_token or None,
    )

    logical_run_key = f"airflow-{target}-{pipeline_run_id}"
    watermarks: dict[str, datetime | None] = {}
    if any(all_datasets[d].extract_mode == "incremental" for d in selected):
        watermarks = fetch_bronze_watermarks(ws, catalog, warehouse_id)

    items: list[DatasetPlanItem] = []
    for ds_name in selected:
        cfg = all_datasets[ds_name]
        if cfg.extract_mode == "incremental":
            wm_start = watermarks.get(ds_name)
            wm_end = query_source_max_watermark(pg, cfg)
            eff_start = (
                wm_start - timedelta(days=cfg.watermark_overlap_days)
                if wm_start is not None and cfg.watermark_overlap_days > 0
                else wm_start
            )
        else:
            wm_start = None
            wm_end = None
            eff_start = None

        batch_id = compute_extract_batch_id(
            dataset_name=ds_name,
            extract_mode=cfg.extract_mode,
            watermark_start=eff_start,
            watermark_end=wm_end,
            logical_run_key=logical_run_key,
        )
        items.append(
            DatasetPlanItem(
                dataset_name=ds_name,
                extract_mode=cfg.extract_mode,
                watermark_column=cfg.watermark_column,
                watermark_overlap_days=cfg.watermark_overlap_days,
                watermark_start=wm_start.isoformat() if wm_start else None,
                watermark_end=wm_end.isoformat() if wm_end else None,
                effective_watermark_start=eff_start.isoformat() if eff_start else None,
                expected_extract_batch_id=batch_id,
            )
        )

    plan = IngestionPlan(
        pipeline_run_id=pipeline_run_id,
        dag_run_id=dag_run_id,
        target=target,
        catalog=catalog,
        dataset_scope=dataset_scope,
        logical_run_key=logical_run_key,
        created_at_utc=datetime.now(UTC).isoformat(),
        datasets=items,
    )
    validate_persisted_plan(
        plan,
        pipeline_run_id=pipeline_run_id,
        dag_run_id=dag_run_id,
        target=target,
        catalog=catalog,
        dataset_scope=dataset_scope,
        expected_datasets=selected,
    )
    _write_plan_atomically(plan, plan_path)
    return plan, plan_path, False


def execute_ingestion_plan(
    *,
    plan_path: Path,
    pipeline_run_id: str,
    dag_run_id: str,
    target: str,
    catalog: str,
    dataset_scope: str,
    staging_root: Path,
    pg_settings: PostgresSettings | None = None,
    db_settings: DatabricksSettings | None = None,
    ws_client: WorkspaceClient | None = None,
    datasets: dict[str, DatasetConfig] | None = None,
) -> list[dict[str, Any]]:
    """
    Execute sequential extraction and UC Volume upload from a persisted IngestionPlan.

    Stops immediately on the first dataset failure and never swallows BatchConflictError.
    """

    import json

    all_datasets = datasets if datasets is not None else load_datasets_config()
    selected = resolve_selected_datasets(dataset_scope, all_datasets)
    if not plan_path.exists():
        raise FileNotFoundError(f"Ingestion plan not found at '{plan_path}'.")

    plan = IngestionPlan.model_validate_json(plan_path.read_text(encoding="utf-8"))
    validate_persisted_plan(
        plan,
        pipeline_run_id=pipeline_run_id,
        dag_run_id=dag_run_id,
        target=target,
        catalog=catalog,
        dataset_scope=dataset_scope,
        expected_datasets=selected,
    )

    pg = pg_settings or PostgresSettings()
    db = db_settings or DatabricksSettings()
    ws = ws_client or WorkspaceClient(
        host=db.databricks_host or None,
        token=db.databricks_token or None,
    )
    secrets = collect_secrets(pg, db)

    results: list[dict[str, Any]] = []
    for item in plan.datasets:
        cfg = all_datasets[item.dataset_name]
        wm_start = _parse_naive_iso(item.watermark_start)
        wm_end = _parse_naive_iso(item.watermark_end)
        try:
            batch_dir = extract_dataset_to_parquet(
                dataset_name=item.dataset_name,
                cfg=cfg,
                pg_settings=pg,
                staging_root=staging_root,
                watermark_start=wm_start,
                watermark_end=wm_end,
                logical_run_key=plan.logical_run_key,
            )
            manifest = json.loads(
                (batch_dir / "_MANIFEST.json").read_text(encoding="utf-8")
            )
            actual_batch_id = manifest["extract_batch_id"]
            if actual_batch_id != item.expected_extract_batch_id:
                raise BatchConflictError(
                    f"Extracted batch ID '{actual_batch_id}' for '{item.dataset_name}' "
                    f"does not match planned '{item.expected_extract_batch_id}'."
                )

            row_count = int(manifest["expected_row_count"])
            if (
                item.extract_mode == "incremental"
                and wm_start is not None
                and row_count == 0
            ):
                results.append(
                    {
                        "dataset_name": item.dataset_name,
                        "extract_mode": item.extract_mode,
                        "extract_batch_id": actual_batch_id,
                        "row_count": 0,
                        "status": "NO_CHANGES",
                        "upload_status": "SKIPPED_NO_CHANGES",
                        "remote_dir": None,
                    }
                )
                continue

            remote_dir = upload_batch_to_volume(batch_dir, db, client=ws)
            results.append(
                {
                    "dataset_name": item.dataset_name,
                    "extract_mode": item.extract_mode,
                    "extract_batch_id": actual_batch_id,
                    "row_count": row_count,
                    "status": "UPLOADED",
                    "upload_status": "UPLOADED",
                    "remote_dir": remote_dir,
                }
            )
        except BatchConflictError:
            raise
        except Exception as exc:
            safe_msg = redact_secrets(str(exc), secrets)
            raise RuntimeError(
                f"Ingestion failed on dataset '{item.dataset_name}': {safe_msg}"
            ) from exc

    return results
