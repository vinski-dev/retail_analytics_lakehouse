from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
import uuid
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import psycopg
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.jobs import RunLifeCycleState, RunResultState
from databricks.sdk.service.sql import StatementState
from psycopg.rows import dict_row

from ingestion.config import (
    DatabricksSettings,
    DatasetConfig,
    PostgresSettings,
    load_datasets_config,
)
from ingestion.postgres_extractor import extract_dataset_to_parquet
from ingestion.volume_uploader import upload_batch_to_volume
from lakehouse.silver_processor import DATASET_ORDER

REPO_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_WAREHOUSE_ID = "dcee0e7cdff37bc1"
DEFAULT_MF_DW_TIMEOUT = 120
CANCEL_WAIT_SECONDS = 30
_WAREHOUSE_PATH_RE = re.compile(r"^/sql/1\.0/warehouses/([A-Za-z0-9_-]+)$")
_PLACEHOLDER_WAREHOUSE_IDS = {"your_warehouse_id", "replace_with_warehouse_id"}


class DatabricksTimeoutError(TimeoutError):
    """Timeout waiting for Databricks job, carrying cancellation outcome metadata."""

    def __init__(self, message: str, details: dict[str, Any]) -> None:
        super().__init__(message)
        self.details = details


class DatabricksCancelError(KeyboardInterrupt):
    """KeyboardInterrupt during Databricks job, carrying cancellation outcome metadata."""

    def __init__(self, message: str, details: dict[str, Any]) -> None:
        super().__init__(message)
        self.details = details


@dataclass
class DatasetExecutionRecord:
    dataset_name: str
    extract_mode: str
    status: str = "PENDING"
    watermark_start: str | None = None
    watermark_end: str | None = None
    extract_batch_id: str | None = None
    row_count: int | None = None
    parquet_sha256: str | None = None
    upload_status: str = "PENDING"
    remote_dir: str | None = None
    error: str | None = None


@dataclass
class StageExecutionRecord:
    stage: str
    status: str = "PENDING"
    started_at_utc: str | None = None
    ended_at_utc: str | None = None
    duration_seconds: float | None = None
    details: dict[str, Any] = field(default_factory=dict)
    error: str | None = None


@dataclass
class PipelineRunReport:
    pipeline_run_id: str
    target: str
    catalog: str
    dataset_scope: str
    status: str = "RUNNING"
    started_at_utc: str = ""
    ended_at_utc: str | None = None
    duration_seconds: float | None = None
    failed_stage: str | None = None
    error_summary: str | None = None
    stages: list[StageExecutionRecord] = field(default_factory=list)
    datasets: list[DatasetExecutionRecord] = field(default_factory=list)


def _utc_now() -> datetime:
    return datetime.now(UTC)


def _parse_dotenv_file(env_path: Path) -> dict[str, str]:
    """Parse simple KEY=VALUE pairs from a .env file without mutating os.environ."""

    if not env_path.exists():
        return {}
    values: dict[str, str] = {}
    for raw_line in env_path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, val = line.split("=", 1)
        key = key.strip()
        val = val.strip().strip('"').strip("'")
        if key:
            values[key] = val
    return values


def collect_secrets(
    pg_settings: PostgresSettings,
    db_settings: DatabricksSettings,
    extra_env: dict[str, str] | None = None,
) -> list[str]:
    """Collect sensitive strings that must never appear in logs or reports."""

    candidates: list[str] = []
    if pg_settings.pgpassword:
        candidates.append(pg_settings.pgpassword)
    if db_settings.databricks_token:
        candidates.append(db_settings.databricks_token)

    for source in (os.environ, extra_env or {}):
        for k, v in source.items():
            if v and any(suffix in k.upper() for suffix in ("PASSWORD", "TOKEN", "SECRET")):
                candidates.append(v)

    return sorted({c for c in candidates if len(c) >= 4}, key=len, reverse=True)


def redact_secrets(text: str, secrets: list[str]) -> str:
    """Replace any known secret values in text with [REDACTED]."""

    redacted = text
    for secret in secrets:
        redacted = redacted.replace(secret, "[REDACTED]")
    redacted = re.sub(r"dapi[a-zA-Z0-9_-]{8,}", "[REDACTED]", redacted)
    return redacted


def resolve_warehouse_id(
    explicit_warehouse_id: str | None,
    http_path: str | None,
) -> str:
    """Resolve and validate SQL Warehouse ID from CLI flag, DATABRICKS_HTTP_PATH, or default."""

    if explicit_warehouse_id is not None:
        cleaned = explicit_warehouse_id.strip()
        if not cleaned or cleaned in _PLACEHOLDER_WAREHOUSE_IDS:
            raise ValueError(f"Invalid --warehouse-id value: '{explicit_warehouse_id}'.")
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


def resolve_venv_executable(name: str) -> Path:
    """Locate a CLI executable inside the active Python virtual environment."""

    bin_dir = Path(sys.executable).resolve().parent
    candidates = [bin_dir / f"{name}.exe", bin_dir / name]
    for candidate in candidates:
        if candidate.exists():
            return candidate
    raise FileNotFoundError(
        f"Required executable '{name}' not found in '{bin_dir}'. "
        "Activate or install into the project .venv first."
    )


def resolve_dbt_profiles_dir(
    explicit_profiles_dir: Path | None,
    dbt_project_dir: Path,
    env: dict[str, str] | None = None,
) -> Path:
    """Resolve the active dbt profiles directory containing profiles.yml."""

    env_map = env if env is not None else os.environ
    candidates: list[Path] = []
    if explicit_profiles_dir is not None:
        candidates.append(explicit_profiles_dir)
    elif env_map.get("DBT_PROFILES_DIR"):
        candidates.append(Path(env_map["DBT_PROFILES_DIR"]))
    else:
        candidates.extend([dbt_project_dir, Path.home() / ".dbt"])

    for candidate in candidates:
        resolved = candidate.expanduser().resolve()
        if (resolved / "profiles.yml").exists():
            return resolved

    searched = ", ".join(str(c) for c in candidates)
    raise FileNotFoundError(
        f"Could not locate profiles.yml in [{searched}]. "
        "Pass --profiles-dir or set DBT_PROFILES_DIR."
    )


def expected_databricks_job_name(target: str) -> str:
    return f"[{target}] Retail Lakehouse Bronze & Silver"


def build_subprocess_env(dotenv_path: Path | None = None) -> dict[str, str]:
    """Build child process environment merging .env values without mutating os.environ."""

    env = os.environ.copy()
    dotenv_values = _parse_dotenv_file(dotenv_path or (REPO_ROOT / ".env"))
    for k, v in dotenv_values.items():
        env.setdefault(k, v)
    env["PYTHONIOENCODING"] = "utf-8"
    env["PYTHONUTF8"] = "1"
    return env


class PipelineLock:
    """Exclusive local file lock to prevent concurrent orchestrator executions."""

    def __init__(self, lock_path: Path, pipeline_run_id: str) -> None:
        self.lock_path = lock_path
        self.pipeline_run_id = pipeline_run_id
        self._acquired = False

    def acquire(self) -> None:
        self.lock_path.parent.mkdir(parents=True, exist_ok=True)
        flags = os.O_CREAT | os.O_EXCL | os.O_WRONLY
        try:
            fd = os.open(str(self.lock_path), flags)
        except FileExistsError as exc:
            raise RuntimeError(
                f"Another local e2e pipeline run appears active (lock exists: {self.lock_path})."
            ) from exc
        try:
            payload = json.dumps(
                {
                    "pipeline_run_id": self.pipeline_run_id,
                    "pid": os.getpid(),
                    "acquired_at_utc": _utc_now().isoformat(),
                }
            )
            os.write(fd, payload.encode("utf-8"))
        finally:
            os.close(fd)
        self._acquired = True

    def release(self) -> None:
        if self._acquired:
            self.lock_path.unlink(missing_ok=True)
            self._acquired = False


def build_workspace_client(settings: DatabricksSettings) -> WorkspaceClient:
    return WorkspaceClient(
        host=settings.databricks_host or None,
        token=settings.databricks_token or None,
    )


def resolve_databricks_job_id(
    ws: WorkspaceClient,
    target: str,
    explicit_job_id: int | None,
) -> tuple[int, str]:
    """Resolve the already-deployed Databricks job ID without deploying."""

    job_name = expected_databricks_job_name(target)
    if explicit_job_id is not None:
        return explicit_job_id, job_name

    matches = list(ws.jobs.list(name=job_name))
    if not matches:
        raise RuntimeError(
            f"Databricks job '{job_name}' not found. Deploy the bundle before running e2e."
        )
    if len(matches) > 1:
        raise RuntimeError(
            f"Multiple Databricks jobs found with name '{job_name}'; pass --job-id explicitly."
        )
    if matches[0].job_id is None:
        raise RuntimeError(f"Databricks job '{job_name}' returned no job_id.")
    return int(matches[0].job_id), job_name


def ensure_no_active_databricks_run(ws: WorkspaceClient, job_id: int, job_name: str) -> None:
    """Fail fast if the target Databricks job already has an active run."""

    active_runs = list(ws.jobs.list_runs(job_id=job_id, active_only=True))
    if active_runs:
        active_ids = [str(r.run_id) for r in active_runs]
        raise RuntimeError(
            f"Databricks job '{job_name}' (id={job_id}) already has active run(s): "
            f"{', '.join(active_ids)}."
        )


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


def _request_and_confirm_cancel(ws: WorkspaceClient, run_id: int) -> tuple[bool, bool]:
    """Request Databricks run cancellation and wait boundedly for terminal confirmation."""

    requested = False
    confirmed = False
    try:
        cancel_wait = ws.jobs.cancel_run(run_id=run_id)
        requested = True
        if cancel_wait is not None and hasattr(cancel_wait, "result"):
            terminated = cancel_wait.result(timeout=timedelta(seconds=CANCEL_WAIT_SECONDS))
            life_cycle = (
                terminated.state.life_cycle_state
                if terminated and terminated.state
                else None
            )
            if life_cycle in (RunLifeCycleState.TERMINATED, RunLifeCycleState.SKIPPED):
                confirmed = True
    except Exception:
        pass
    return requested, confirmed


def run_databricks_job(
    ws: WorkspaceClient,
    job_id: int,
    catalog: str,
    dataset: str,
    timeout_seconds: int,
) -> dict[str, Any]:
    """Trigger the deployed Databricks job, wait for completion, and inspect task results."""

    wait = ws.jobs.run_now(
        job_id=job_id,
        python_params=["--catalog", catalog, "--dataset", dataset],
    )
    run_id = wait.run_id
    try:
        run = wait.result(timeout=timedelta(seconds=timeout_seconds))
    except TimeoutError as exc:
        requested, confirmed = _request_and_confirm_cancel(ws, run_id)
        details = {
            "job_id": job_id,
            "run_id": run_id,
            "cancellation_requested": requested,
            "cancellation_confirmed": confirmed,
        }
        status_note = (
            "cancellation confirmed"
            if confirmed
            else "cancellation requested (not confirmed)"
            if requested
            else "cancellation request failed"
        )
        raise DatabricksTimeoutError(
            f"Databricks run_id={run_id} did not finish within {timeout_seconds}s ({status_note}).",
            details=details,
        ) from exc
    except KeyboardInterrupt as exc:
        requested, confirmed = _request_and_confirm_cancel(ws, run_id)
        details = {
            "job_id": job_id,
            "run_id": run_id,
            "cancellation_requested": requested,
            "cancellation_confirmed": confirmed,
        }
        status_note = (
            "cancellation confirmed"
            if confirmed
            else "cancellation requested (not confirmed)"
            if requested
            else "cancellation request failed"
        )
        raise DatabricksCancelError(
            f"Databricks run_id={run_id} interrupted by user ({status_note}).",
            details=details,
        ) from exc

    result_state = run.state.result_state if run.state else None
    life_cycle_state = run.state.life_cycle_state if run.state else None
    state_msg = run.state.state_message if run.state else ""

    if result_state != RunResultState.SUCCESS:
        task_errors: list[str] = []
        for task in run.tasks or []:
            t_state = task.state.result_state if task.state else None
            if t_state != RunResultState.SUCCESS:
                t_msg = task.state.state_message if task.state else ""
                extra = ""
                if task.run_id is not None:
                    try:
                        out = ws.jobs.get_run_output(run_id=task.run_id)
                        if out.error:
                            extra = f" | error={out.error}"
                    except Exception:
                        pass
                task_errors.append(
                    f"task={task.task_key} state={t_state} msg={t_msg}{extra}"
                )
        detail = "; ".join(task_errors) if task_errors else state_msg
        raise RuntimeError(
            f"Databricks job run_id={run_id} failed "
            f"(life_cycle={life_cycle_state}, result={result_state}): {detail}"
        )

    return {
        "job_id": job_id,
        "run_id": run_id,
        "result_state": str(result_state.value if result_state else "UNKNOWN"),
        "run_page_url": run.run_page_url,
    }


def run_cli_subprocess(
    cmd: list[str],
    cwd: Path,
    env: dict[str, str],
    secrets: list[str],
    label: str,
) -> dict[str, Any]:
    """Run a local CLI tool (dbt / mf) safely, capturing output and propagating failures."""

    proc = subprocess.run(
        cmd,
        cwd=str(cwd),
        env=env,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        check=False,
    )
    stdout_tail = redact_secrets(proc.stdout[-2000:] if proc.stdout else "", secrets)
    stderr_tail = redact_secrets(proc.stderr[-2000:] if proc.stderr else "", secrets)
    if proc.returncode != 0:
        raise RuntimeError(
            f"{label} failed with exit code {proc.returncode}.\n"
            f"STDOUT:\n{stdout_tail}\nSTDERR:\n{stderr_tail}"
        )
    return {
        "returncode": proc.returncode,
        "stdout_tail": stdout_tail,
    }


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Run end-to-end local retail lakehouse pipeline."
    )
    parser.add_argument("--dataset", default="all", help="Dataset name or 'all'.")
    parser.add_argument("--target", choices=["dev", "prod"], default="dev")
    parser.add_argument("--catalog", default=None, help="Target Unity Catalog catalog.")
    parser.add_argument("--staging-dir", type=Path, default=Path("staging"))
    parser.add_argument("--job-id", type=int, default=None)
    parser.add_argument("--job-timeout-seconds", type=int, default=1800)
    parser.add_argument("--warehouse-id", default=None)
    parser.add_argument("--profiles-dir", type=Path, default=None)
    parser.add_argument("--skip-extract-upload", action="store_true")
    parser.add_argument("--skip-databricks", action="store_true")
    parser.add_argument("--skip-dbt", action="store_true")
    parser.add_argument("--skip-mf", action="store_true")
    parser.add_argument("--dry-run", action="store_true")
    return parser.parse_args(argv)


def _validate_args_and_datasets(
    args: argparse.Namespace,
    datasets: dict[str, DatasetConfig],
) -> list[str]:
    if args.job_timeout_seconds <= 0:
        raise ValueError("--job-timeout-seconds must be greater than 0.")
    if args.job_id is not None and args.job_id <= 0:
        raise ValueError("--job-id must be a positive integer.")
    if args.skip_extract_upload and args.skip_databricks and args.skip_dbt:
        raise ValueError("All pipeline stages are skipped; nothing to execute.")

    if args.dataset == "all":
        return [d for d in DATASET_ORDER if d in datasets]
    if args.dataset not in datasets:
        raise ValueError(
            f"Unknown dataset '{args.dataset}'. Available: {sorted(datasets.keys())}"
        )
    return [args.dataset]


def _write_report(report: PipelineRunReport, staging_dir: Path) -> Path:
    runs_dir = staging_dir / "runs"
    runs_dir.mkdir(parents=True, exist_ok=True)
    report_path = runs_dir / f"{report.pipeline_run_id}.json"
    report_path.write_text(json.dumps(asdict(report), indent=2), encoding="utf-8")
    return report_path


def _print_summary(report: PipelineRunReport, report_path: Path | None) -> None:
    print(f"\n=== E2E Pipeline Summary ({report.pipeline_run_id}) ===")
    print(
        f"Status: {report.status} | Target: {report.target} | "
        f"Catalog: {report.catalog} | Scope: {report.dataset_scope}"
    )
    if report.duration_seconds is not None:
        print(f"Duration: {report.duration_seconds:.2f}s")
    for st in report.stages:
        dur = f"{st.duration_seconds:.2f}s" if st.duration_seconds is not None else "-"
        print(f"  [STAGE] {st.stage:<24} {st.status:<10} ({dur})")
    for ds in report.datasets:
        print(
            f"  [DATA ] {ds.dataset_name:<26} {ds.status:<12} "
            f"rows={ds.row_count} upload={ds.upload_status} batch={ds.extract_batch_id}"
        )
    if report.error_summary:
        print(f"Error ({report.failed_stage}): {report.error_summary}")
    if report_path is not None:
        print(f"Report: {report_path}")


def main(argv: list[str] | None = None) -> int:
    args = _parse_args(argv)
    datasets = load_datasets_config()
    selected = _validate_args_and_datasets(args, datasets)

    pg_settings = PostgresSettings()
    db_settings = DatabricksSettings()
    sub_env = build_subprocess_env()
    secrets = collect_secrets(pg_settings, db_settings, sub_env)

    catalog = args.catalog or db_settings.databricks_catalog
    warehouse_id = resolve_warehouse_id(args.warehouse_id, sub_env.get("DATABRICKS_HTTP_PATH"))
    dbt_project_dir = REPO_ROOT / "dbt"
    if not (dbt_project_dir / "dbt_project.yml").exists():
        raise FileNotFoundError(f"Missing dbt_project.yml at '{dbt_project_dir}'.")

    dbt_exe = resolve_venv_executable("dbt") if not args.skip_dbt else None
    mf_exe = resolve_venv_executable("mf") if (not args.skip_dbt and not args.skip_mf) else None
    profiles_dir = (
        resolve_dbt_profiles_dir(args.profiles_dir, dbt_project_dir, sub_env)
        if not args.skip_dbt
        else None
    )

    pipeline_run_id = f"e2e-{uuid.uuid4().hex[:12]}"
    lock_path = args.staging_dir / ".e2e_pipeline.lock"

    if args.dry_run:
        if lock_path.exists():
            raise RuntimeError(
                f"Local lock file already exists at '{lock_path}'; another run may be active."
            )
        job_name = expected_databricks_job_name(args.target)
        print(f"[DRY-RUN] pipeline_run_id={pipeline_run_id}")
        print(f"[DRY-RUN] target={args.target} catalog={catalog} warehouse_id={warehouse_id}")
        print(f"[DRY-RUN] databricks_job='{job_name}' (job_id={args.job_id or 'lookup'})")
        print("[DRY-RUN] datasets:")
        for ds in selected:
            cfg = datasets[ds]
            print(
                f"  - {ds}: mode={cfg.extract_mode} "
                f"watermark_col={cfg.watermark_column} overlap_days={cfg.watermark_overlap_days}"
            )
        print("[DRY-RUN] planned stages:")
        if not args.skip_extract_upload:
            print("  1. Watermark Lookup (control.bronze_watermarks)")
            print("  2. Local Extraction (PostgreSQL -> Parquet)")
            print("  3. UC Volume Upload")
        if not args.skip_databricks:
            print(
                f"  4. Databricks Job: '{job_name}' "
                f"(--catalog {catalog} --dataset {args.dataset})"
            )
        if not args.skip_dbt:
            print(
                f"  5. dbt build: {dbt_exe} build --project-dir {dbt_project_dir} "
                f"--profiles-dir {profiles_dir} --target {args.target}"
            )
            if not args.skip_mf:
                print(
                    f"  6. MetricFlow: {mf_exe} validate-configs "
                    f"--dw-timeout {DEFAULT_MF_DW_TIMEOUT} (cwd={dbt_project_dir})"
                )
        return 0

    if not args.skip_extract_upload:
        missing_pg = [
            name
            for name, val in (
                ("PGHOST", pg_settings.pghost),
                ("PGDATABASE", pg_settings.pgdatabase),
                ("PGUSER", pg_settings.pguser),
                ("PGPASSWORD", pg_settings.pgpassword),
            )
            if not val
        ]
        if missing_pg:
            raise ValueError(f"Missing required PostgreSQL settings: {', '.join(missing_pg)}")

    if not db_settings.databricks_host:
        raise ValueError("Missing required DATABRICKS_HOST setting.")

    lock = PipelineLock(lock_path, pipeline_run_id)
    lock.acquire()

    run_start = _utc_now()
    report = PipelineRunReport(
        pipeline_run_id=pipeline_run_id,
        target=args.target,
        catalog=catalog,
        dataset_scope=args.dataset,
        started_at_utc=run_start.isoformat(),
        datasets=[
            DatasetExecutionRecord(dataset_name=ds, extract_mode=datasets[ds].extract_mode)
            for ds in selected
        ],
    )
    ds_records = {r.dataset_name: r for r in report.datasets}
    report_path: Path | None = None

    def _run_stage(stage_name: str, fn: Any) -> Any:
        st = StageExecutionRecord(
            stage=stage_name,
            status="RUNNING",
            started_at_utc=_utc_now().isoformat(),
        )
        report.stages.append(st)
        t0 = _utc_now()
        try:
            result = fn()
            t1 = _utc_now()
            st.status = "SUCCESS"
            st.ended_at_utc = t1.isoformat()
            st.duration_seconds = (t1 - t0).total_seconds()
            if isinstance(result, dict):
                st.details = result
            return result
        except KeyboardInterrupt as exc:
            t1 = _utc_now()
            st.status = "CANCELED"
            st.ended_at_utc = t1.isoformat()
            st.duration_seconds = (t1 - t0).total_seconds()
            if hasattr(exc, "details") and isinstance(exc.details, dict):
                st.details = exc.details
            st.error = redact_secrets(
                str(exc) or "Interrupted by user (KeyboardInterrupt).", secrets
            )
            report.failed_stage = stage_name
            report.error_summary = st.error
            raise
        except Exception as exc:
            t1 = _utc_now()
            st.status = "TIMED_OUT" if isinstance(exc, TimeoutError) else "FAILED"
            st.ended_at_utc = t1.isoformat()
            st.duration_seconds = (t1 - t0).total_seconds()
            if hasattr(exc, "details") and isinstance(exc.details, dict):
                st.details = exc.details
            st.error = redact_secrets(str(exc), secrets)
            report.failed_stage = stage_name
            report.error_summary = st.error
            raise

    try:
        ws = build_workspace_client(db_settings)
        resolved_job_id: int | None = None

        if not args.skip_databricks or not args.skip_extract_upload:
            def _preflight_remote() -> dict[str, Any]:
                nonlocal resolved_job_id
                if not args.skip_databricks:
                    resolved_job_id, job_name = resolve_databricks_job_id(
                        ws, args.target, args.job_id
                    )
                    ensure_no_active_databricks_run(ws, resolved_job_id, job_name)
                    return {"job_id": resolved_job_id, "job_name": job_name}
                return {"skipped_job_check": True}

            _run_stage("preflight_databricks", _preflight_remote)

        if not args.skip_extract_upload:
            watermarks: dict[str, datetime | None] = {}

            def _stage_watermarks() -> dict[str, Any]:
                nonlocal watermarks
                if any(datasets[d].extract_mode == "incremental" for d in selected):
                    watermarks = fetch_bronze_watermarks(ws, catalog, warehouse_id)
                return {
                    d: (watermarks[d].isoformat() if watermarks.get(d) else None)
                    for d in selected
                    if datasets[d].extract_mode == "incremental"
                }

            _run_stage("watermark_lookup", _stage_watermarks)

            staged_batches: dict[str, tuple[Path, dict[str, Any], datetime | None]] = {}

            def _stage_extract() -> dict[str, Any]:
                for ds in selected:
                    cfg = datasets[ds]
                    rec = ds_records[ds]
                    try:
                        if cfg.extract_mode == "incremental":
                            wm_start = watermarks.get(ds)
                            wm_end = query_source_max_watermark(pg_settings, cfg)
                        else:
                            wm_start = None
                            wm_end = None

                        rec.watermark_start = wm_start.isoformat() if wm_start else None
                        rec.watermark_end = wm_end.isoformat() if wm_end else None

                        # Do not skip extraction when wm_end <= wm_start: the configured
                        # overlap window (e.g. 3 days) still scans [wm_start - overlap, wm_end]
                        # to capture late-arriving records.
                        batch_dir = extract_dataset_to_parquet(
                            dataset_name=ds,
                            cfg=cfg,
                            pg_settings=pg_settings,
                            staging_root=args.staging_dir,
                            watermark_start=wm_start,
                            watermark_end=wm_end,
                            logical_run_key=f"e2e-{args.target}",
                        )
                        manifest = json.loads(
                            (batch_dir / "_MANIFEST.json").read_text(encoding="utf-8")
                        )
                        rec.extract_batch_id = manifest["extract_batch_id"]
                        rec.row_count = int(manifest["expected_row_count"])
                        rec.parquet_sha256 = manifest["parquet_sha256"]

                        if (
                            cfg.extract_mode == "incremental"
                            and wm_start is not None
                            and rec.row_count == 0
                        ):
                            rec.status = "NO_CHANGES"
                            rec.upload_status = "SKIPPED_NO_CHANGES"
                        else:
                            rec.status = "EXTRACTED"
                            staged_batches[ds] = (batch_dir, manifest, wm_start)
                    except Exception as exc:
                        rec.status = "FAILED"
                        rec.error = redact_secrets(str(exc), secrets)
                        raise
                return {"extracted": len(staged_batches)}

            _run_stage("extract_parquet", _stage_extract)

            def _stage_upload() -> dict[str, Any]:
                uploaded = 0
                for ds, (batch_dir, _, _) in staged_batches.items():
                    rec = ds_records[ds]
                    try:
                        remote_dir = upload_batch_to_volume(batch_dir, db_settings, client=ws)
                        rec.remote_dir = remote_dir
                        rec.upload_status = "UPLOADED"
                        rec.status = "UPLOADED"
                        uploaded += 1
                    except Exception as exc:
                        rec.upload_status = "FAILED"
                        rec.status = "FAILED"
                        rec.error = redact_secrets(str(exc), secrets)
                        raise
                return {"uploaded": uploaded}

            _run_stage("upload_volume", _stage_upload)

        if not args.skip_databricks:
            assert resolved_job_id is not None
            _run_stage(
                "databricks_bronze_silver",
                lambda: run_databricks_job(
                    ws=ws,
                    job_id=resolved_job_id,
                    catalog=catalog,
                    dataset=args.dataset,
                    timeout_seconds=args.job_timeout_seconds,
                ),
            )

        if not args.skip_dbt:
            assert dbt_exe is not None and profiles_dir is not None
            _run_stage(
                "dbt_build",
                lambda: run_cli_subprocess(
                    cmd=[
                        str(dbt_exe),
                        "build",
                        "--project-dir",
                        str(dbt_project_dir),
                        "--profiles-dir",
                        str(profiles_dir),
                        "--target",
                        args.target,
                    ],
                    cwd=REPO_ROOT,
                    env=sub_env,
                    secrets=secrets,
                    label="dbt build",
                ),
            )
            if not args.skip_mf:
                assert mf_exe is not None
                mf_env = {
                    **sub_env,
                    "DBT_PROJECT_DIR": str(dbt_project_dir),
                    "DBT_PROFILES_DIR": str(profiles_dir),
                }
                _run_stage(
                    "metricflow_validate",
                    lambda: run_cli_subprocess(
                        cmd=[
                            str(mf_exe),
                            "validate-configs",
                            "--dw-timeout",
                            str(DEFAULT_MF_DW_TIMEOUT),
                        ],
                        cwd=dbt_project_dir,
                        env=mf_env,
                        secrets=secrets,
                        label="mf validate-configs",
                    ),
                )

        report.status = "SUCCESS"
        return 0
    except KeyboardInterrupt as exc:
        report.status = "CANCELED"
        if not report.error_summary:
            report.error_summary = redact_secrets(
                str(exc) or "Interrupted by user (KeyboardInterrupt).", secrets
            )
        return 130
    except Exception as exc:
        report.status = "TIMED_OUT" if isinstance(exc, TimeoutError) else "FAILED"
        if not report.error_summary:
            report.error_summary = redact_secrets(str(exc), secrets)
        return 1
    finally:
        run_end = _utc_now()
        report.ended_at_utc = run_end.isoformat()
        report.duration_seconds = (run_end - run_start).total_seconds()
        report_path = _write_report(report, args.staging_dir)
        lock.release()
        _print_summary(report, report_path)


if __name__ == "__main__":
    raise SystemExit(main())
