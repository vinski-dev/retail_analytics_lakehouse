"""Safe, dry-run-first retention inspection utility for Airflow and staging artifacts.

Milestone 5C.2 scope:
- Dry-run inspection only (`--apply` is rejected until a future approved milestone).
- Uses Airflow metadata (`DagRun`) as the authoritative source for run states.
- Protects active (`running`/`queued`), failed, orphaned, incomplete, and unknown-state runs.
- Treats `dbt/` and `metricflow/` strictly as children of their parent staging run.
- Leaves all dataset batch directories untouched (`UNSUPPORTED` for deletion).
- Never follows symlinks (e.g., `airflow/logs/scheduler/latest`) or paths outside configured roots.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import shutil
import subprocess
import sys
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

ACTIVE_STATES = frozenset({"running", "queued"})
FAILED_STATES = frozenset({"failed", "upstream_failed"})
TARGET_DAG_ID = "retail_analytics_lakehouse"

_METADATA_QUERY_SCRIPT = (
    "import json; "
    "from airflow.models import DagRun; "
    "runs = DagRun.find(); "
    "print(json.dumps(["
    "{'dag_id': r.dag_id, 'run_id': r.run_id, 'state': r.state, "
    "'start_date': r.start_date.isoformat() if r.start_date else None, "
    "'end_date': r.end_date.isoformat() if r.end_date else None, "
    "'logical_date': r.logical_date.isoformat() if r.logical_date else None} "
    "for r in runs]))"
)


@dataclass
class ArtifactDecision:
    category: str
    path: str
    classification: str
    eligible_for_deletion: bool
    reason: str
    size_bytes: int = 0
    age_days: float | None = None
    dag_run_id: str | None = None
    children: list[str] = field(default_factory=list)


def build_pipeline_run_id(dag_run_id: str) -> str:
    digest = hashlib.sha256(dag_run_id.encode("utf-8")).hexdigest()[:12]
    return f"e2e-{digest}"


def is_safe_child(path: Path, root: Path) -> bool:
    """Return True iff path is a non-symlink strictly inside canonical root."""
    try:
        if path.is_symlink():
            return False
        resolved_root = root.resolve(strict=False)
        resolved_path = path.resolve(strict=False)
    except OSError:
        return False
    return resolved_path != resolved_root and resolved_path.is_relative_to(resolved_root)


def _safe_scandir_dirs(parent: Path) -> list[Path]:
    """Return sorted non-symlink child directories, skipping unreadable Windows reparse points."""
    dirs: list[Path] = []
    try:
        with os.scandir(parent) as entries:
            for entry in entries:
                try:
                    if entry.is_symlink():
                        continue
                    if entry.is_dir(follow_symlinks=False):
                        dirs.append(Path(entry.path))
                except OSError:
                    continue
    except OSError:
        return []
    return sorted(dirs, key=lambda p: p.name)


def safe_dir_size_bytes(directory: Path, root: Path) -> int:
    """Compute directory byte size without following symlinks or escaping root."""
    if not is_safe_child(directory, root):
        return 0
    total = 0
    stack = [directory]
    while stack:
        current = stack.pop()
        try:
            with os.scandir(current) as entries:
                for entry in entries:
                    entry_path = Path(entry.path)
                    if entry.is_symlink():
                        continue
                    if not is_safe_child(entry_path, root):
                        continue
                    if entry.is_file(follow_symlinks=False):
                        total += entry.stat(follow_symlinks=False).st_size
                    elif entry.is_dir(follow_symlinks=False):
                        stack.append(entry_path)
        except OSError:
            continue
    return total


def parse_iso_utc(raw: str | None) -> datetime | None:
    if not raw:
        return None
    try:
        dt = datetime.fromisoformat(raw.replace("Z", "+00:00"))
    except ValueError:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC)


def fetch_airflow_dag_runs(metadata_json: Path | None = None) -> list[dict[str, Any]]:
    """Fetch Airflow DagRun metadata read-only via JSON file or docker compose exec."""
    if metadata_json is not None:
        data = json.loads(metadata_json.read_text(encoding="utf-8"))
        if not isinstance(data, list):
            raise ValueError("Metadata JSON must be a list of DagRun objects.")
        return data

    proc = subprocess.run(
        [
            "docker",
            "compose",
            "exec",
            "-T",
            "airflow-scheduler",
            "python",
            "-c",
            _METADATA_QUERY_SCRIPT,
        ],
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        timeout=30,
        shell=False,
        check=False,
    )
    if proc.returncode != 0:
        raise RuntimeError(
            f"Failed to query Airflow metadata DB (exit={proc.returncode}): "
            f"{proc.stderr.strip()[:500]}"
        )
    lines = [line.strip() for line in proc.stdout.splitlines() if line.strip()]
    for line in reversed(lines):
        if line.startswith("["):
            data = json.loads(line)
            if isinstance(data, list):
                return data
    raise RuntimeError("Airflow metadata query did not return valid DagRun JSON.")


def _index_dag_runs(
    dag_runs: list[dict[str, Any]],
    *,
    dag_id: str = TARGET_DAG_ID,
) -> tuple[dict[str, dict[str, Any]], set[str]]:
    """Index DagRuns scoped to dag_id, flagging duplicate/conflicting run_ids."""
    by_run_id: dict[str, dict[str, Any]] = {}
    duplicate_run_ids: set[str] = set()
    for row in dag_runs:
        if str(row.get("dag_id") or "") != dag_id:
            continue
        run_id = str(row.get("run_id") or "").strip()
        if not run_id:
            continue
        if run_id in duplicate_run_ids:
            continue
        if run_id in by_run_id:
            del by_run_id[run_id]
            duplicate_run_ids.add(run_id)
        else:
            by_run_id[run_id] = row
    return by_run_id, duplicate_run_ids


def evaluate_staging_runs(
    *,
    staging_root: Path,
    dag_runs: list[dict[str, Any]],
    success_days: int,
    keep_success_count: int,
    failed_days: int,
    now_utc: datetime,
    dag_id: str = TARGET_DAG_ID,
) -> tuple[list[ArtifactDecision], set[str]]:
    """Classify staging/runs/* directories using strict dag_id + dag_run_id matching."""
    decisions: list[ArtifactDecision] = []
    referenced_batch_ids: set[str] = set()
    runs_dir = staging_root / "runs"
    if not runs_dir.exists() or not is_safe_child(runs_dir, staging_root):
        return decisions, referenced_batch_ids

    by_run_id, duplicate_run_ids = _index_dag_runs(dag_runs, dag_id=dag_id)

    success_candidates: list[tuple[datetime, ArtifactDecision]] = []

    for run_dir in _safe_scandir_dirs(runs_dir):
        if not is_safe_child(run_dir, staging_root):
            continue

        size_bytes = safe_dir_size_bytes(run_dir, staging_root)
        children = [
            c.name
            for c in _safe_scandir_dirs(run_dir)
            if c.name in {"dbt", "metricflow"} and is_safe_child(c, staging_root)
        ]

        plan_file = run_dir / "ingestion_plan.json"
        plan_data: dict[str, Any] | None = None
        if not plan_file.is_symlink() and plan_file.is_file():
            try:
                plan_data = json.loads(plan_file.read_text(encoding="utf-8"))
            except (OSError, json.JSONDecodeError):
                plan_data = None

        if isinstance(plan_data, dict):
            for item in plan_data.get("datasets", []):
                if isinstance(item, dict) and item.get("expected_extract_batch_id"):
                    referenced_batch_ids.add(str(item["expected_extract_batch_id"]))

        raw_dag_run_id = plan_data.get("dag_run_id") if isinstance(plan_data, dict) else None
        if (
            not isinstance(plan_data, dict)
            or not isinstance(raw_dag_run_id, str)
            or not raw_dag_run_id.strip()
        ):
            decisions.append(
                ArtifactDecision(
                    category="staging_run",
                    path=str(run_dir),
                    classification="UNKNOWN",
                    eligible_for_deletion=False,
                    reason=(
                        "Missing, empty, or unreadable dag_run_id in "
                        "ingestion_plan.json; protected."
                    ),
                    size_bytes=size_bytes,
                    children=children,
                )
            )
            continue

        dag_run_id = raw_dag_run_id.strip()
        plan_pipeline_id = plan_data.get("pipeline_run_id")
        if isinstance(plan_pipeline_id, str) and plan_pipeline_id.strip() != run_dir.name:
            decisions.append(
                ArtifactDecision(
                    category="staging_run",
                    path=str(run_dir),
                    classification="UNKNOWN",
                    eligible_for_deletion=False,
                    reason="Ambiguous pipeline_run_id vs directory name mismatch; protected.",
                    size_bytes=size_bytes,
                    dag_run_id=dag_run_id,
                    children=children,
                )
            )
            continue

        if dag_run_id in duplicate_run_ids:
            decisions.append(
                ArtifactDecision(
                    category="staging_run",
                    path=str(run_dir),
                    classification="UNKNOWN",
                    eligible_for_deletion=False,
                    reason="Duplicate or conflicting DagRun mapping in metadata DB; protected.",
                    size_bytes=size_bytes,
                    dag_run_id=dag_run_id,
                    children=children,
                )
            )
            continue

        matched_run = by_run_id.get(dag_run_id)

        if matched_run is None:
            decisions.append(
                ArtifactDecision(
                    category="staging_run",
                    path=str(run_dir),
                    classification="ORPHANED",
                    eligible_for_deletion=False,
                    reason="No matching DagRun in Airflow metadata DB; protected.",
                    size_bytes=size_bytes,
                    dag_run_id=dag_run_id,
                    children=children,
                )
            )
            continue

        state = str(matched_run.get("state") or "").lower()
        ref_dt = (
            parse_iso_utc(matched_run.get("end_date"))
            or parse_iso_utc(matched_run.get("start_date"))
            or parse_iso_utc(plan_data.get("created_at_utc"))
            or datetime.fromtimestamp(run_dir.stat().st_mtime, tz=UTC)
        )
        age_days = round((now_utc - ref_dt).total_seconds() / 86400.0, 2)

        if state in ACTIVE_STATES:
            decisions.append(
                ArtifactDecision(
                    category="staging_run",
                    path=str(run_dir),
                    classification="ACTIVE",
                    eligible_for_deletion=False,
                    reason=f"Active DagRun (state={state}); protected.",
                    size_bytes=size_bytes,
                    age_days=age_days,
                    dag_run_id=dag_run_id,
                    children=children,
                )
            )
        elif state in FAILED_STATES:
            decisions.append(
                ArtifactDecision(
                    category="staging_run",
                    path=str(run_dir),
                    classification="FAILED",
                    eligible_for_deletion=False,
                    reason=(
                        f"Failed DagRun (state={state}, age={age_days}d, "
                        f"failed_days={failed_days}); failed runs are protected."
                    ),
                    size_bytes=size_bytes,
                    age_days=age_days,
                    dag_run_id=dag_run_id,
                    children=children,
                )
            )
        elif state == "success":
            decision = ArtifactDecision(
                category="staging_run",
                path=str(run_dir),
                classification="SUCCESS",
                eligible_for_deletion=False,
                reason="",
                size_bytes=size_bytes,
                age_days=age_days,
                dag_run_id=dag_run_id,
                children=children,
            )
            success_candidates.append((ref_dt, decision))
        else:
            decisions.append(
                ArtifactDecision(
                    category="staging_run",
                    path=str(run_dir),
                    classification="UNKNOWN",
                    eligible_for_deletion=False,
                    reason=f"Unrecognized DagRun state '{state}'; protected.",
                    size_bytes=size_bytes,
                    age_days=age_days,
                    dag_run_id=dag_run_id,
                    children=children,
                )
            )

    success_candidates.sort(key=lambda pair: pair[0], reverse=True)
    for idx, (_, decision) in enumerate(success_candidates):
        within_keep_count = idx < keep_success_count
        within_age = (decision.age_days or 0.0) <= float(success_days)
        if within_keep_count or within_age:
            reasons = []
            if within_keep_count:
                reasons.append(
                    f"within latest {keep_success_count} successful runs (rank #{idx + 1})"
                )
            if within_age:
                reasons.append(f"age {decision.age_days}d <= {success_days}d")
            decision.reason = "Retained (" + "; ".join(reasons) + ")."
            decision.eligible_for_deletion = False
        else:
            decision.reason = (
                f"Eligible in dry-run: successful run age {decision.age_days}d > {success_days}d "
                f"and outside latest {keep_success_count} runs "
                f"(includes children: {decision.children})."
            )
            decision.eligible_for_deletion = True
        decisions.append(decision)

    return decisions, referenced_batch_ids


def evaluate_dataset_batches(
    *,
    staging_root: Path,
    referenced_batch_ids: set[str],
) -> list[ArtifactDecision]:
    """Report dataset batch directories as protected/unsupported for deletion."""
    decisions: list[ArtifactDecision] = []
    if not staging_root.exists() or staging_root.is_symlink():
        return decisions

    for ds_dir in _safe_scandir_dirs(staging_root):
        if ds_dir.name == "runs" or not is_safe_child(ds_dir, staging_root):
            continue
        for batch_dir in _safe_scandir_dirs(ds_dir):
            if not is_safe_child(batch_dir, staging_root):
                continue
            is_ref = batch_dir.name in referenced_batch_ids
            decisions.append(
                ArtifactDecision(
                    category="dataset_batch",
                    path=str(batch_dir),
                    classification="PROTECTED_REFERENCED" if is_ref else "UNSUPPORTED",
                    eligible_for_deletion=False,
                    reason=(
                        "Referenced by retained ingestion plan; protected."
                        if is_ref
                        else (
                            "Dataset batch cleanup unsupported without authoritative "
                            "ownership proof; protected."
                        )
                    ),
                    size_bytes=safe_dir_size_bytes(batch_dir, staging_root),
                )
            )
    return decisions


def evaluate_airflow_logs(
    *,
    logs_root: Path,
    dag_runs: list[dict[str, Any]],
    logs_days: int,
    scheduler_logs_days: int,
    now_utc: datetime,
    dag_id: str = TARGET_DAG_ID,
) -> list[ArtifactDecision]:
    """Classify Airflow task and scheduler log directories safely without following symlinks."""
    decisions: list[ArtifactDecision] = []
    if not logs_root.exists() or logs_root.is_symlink():
        return decisions

    by_run_id, duplicate_run_ids = _index_dag_runs(dag_runs, dag_id=dag_id)

    for top in _safe_scandir_dirs(logs_root):
        if not is_safe_child(top, logs_root):
            continue

        if top.name == f"dag_id={dag_id}":
            for run_log_dir in _safe_scandir_dirs(top):
                if not is_safe_child(run_log_dir, logs_root):
                    continue
                raw_run_id = (
                    run_log_dir.name[len("run_id=") :]
                    if run_log_dir.name.startswith("run_id=")
                    else run_log_dir.name
                )
                run_id = raw_run_id.replace("\uf03a", ":")
                size_bytes = safe_dir_size_bytes(run_log_dir, logs_root)
                mtime = datetime.fromtimestamp(
                    run_log_dir.stat(follow_symlinks=False).st_mtime, tz=UTC
                )
                age_days = round((now_utc - mtime).total_seconds() / 86400.0, 2)

                if run_id in duplicate_run_ids:
                    decisions.append(
                        ArtifactDecision(
                            category="airflow_task_log",
                            path=str(run_log_dir),
                            classification="UNKNOWN",
                            eligible_for_deletion=False,
                            reason=(
                                "Duplicate or conflicting DagRun mapping in metadata DB; "
                                "protected."
                            ),
                            size_bytes=size_bytes,
                            age_days=age_days,
                            dag_run_id=run_id,
                        )
                    )
                    continue

                matched = by_run_id.get(run_id)

                if matched is None:
                    decisions.append(
                        ArtifactDecision(
                            category="airflow_task_log",
                            path=str(run_log_dir),
                            classification="ORPHANED",
                            eligible_for_deletion=False,
                            reason="No matching DagRun in metadata DB; protected.",
                            size_bytes=size_bytes,
                            age_days=age_days,
                            dag_run_id=run_id,
                        )
                    )
                    continue

                state = str(matched.get("state") or "").lower()
                if state in ACTIVE_STATES:
                    decisions.append(
                        ArtifactDecision(
                            category="airflow_task_log",
                            path=str(run_log_dir),
                            classification="ACTIVE",
                            eligible_for_deletion=False,
                            reason=f"Active DagRun (state={state}); protected.",
                            size_bytes=size_bytes,
                            age_days=age_days,
                            dag_run_id=run_id,
                        )
                    )
                elif state in FAILED_STATES:
                    decisions.append(
                        ArtifactDecision(
                            category="airflow_task_log",
                            path=str(run_log_dir),
                            classification="FAILED",
                            eligible_for_deletion=False,
                            reason=f"Failed DagRun (state={state}); protected.",
                            size_bytes=size_bytes,
                            age_days=age_days,
                            dag_run_id=run_id,
                        )
                    )
                elif state == "success" and age_days > float(logs_days):
                    decisions.append(
                        ArtifactDecision(
                            category="airflow_task_log",
                            path=str(run_log_dir),
                            classification="SUCCESS",
                            eligible_for_deletion=True,
                            reason=f"Eligible in dry-run: task log age {age_days}d > {logs_days}d.",
                            size_bytes=size_bytes,
                            age_days=age_days,
                            dag_run_id=run_id,
                        )
                    )
                else:
                    decisions.append(
                        ArtifactDecision(
                            category="airflow_task_log",
                            path=str(run_log_dir),
                            classification=state.upper() or "UNKNOWN",
                            eligible_for_deletion=False,
                            reason=f"Retained (state={state}, age={age_days}d <= {logs_days}d).",
                            size_bytes=size_bytes,
                            age_days=age_days,
                            dag_run_id=run_id,
                        )
                    )

        elif top.name == "scheduler":
            today_str = now_utc.strftime("%Y-%m-%d")
            cutoff_date = (now_utc - timedelta(days=scheduler_logs_days)).date()
            for child in _safe_scandir_dirs(top):
                if not is_safe_child(child, logs_root):
                    continue
                size_bytes = safe_dir_size_bytes(child, logs_root)
                try:
                    folder_date = datetime.strptime(child.name, "%Y-%m-%d").date()
                except ValueError:
                    decisions.append(
                        ArtifactDecision(
                            category="scheduler_log",
                            path=str(child),
                            classification="PROTECTED",
                            eligible_for_deletion=False,
                            reason="Non-date scheduler directory; protected.",
                            size_bytes=size_bytes,
                        )
                    )
                    continue

                age_days = float((now_utc.date() - folder_date).days)
                if child.name == today_str or folder_date >= cutoff_date:
                    decisions.append(
                        ArtifactDecision(
                            category="scheduler_log",
                            path=str(child),
                            classification="RETAINED",
                            eligible_for_deletion=False,
                            reason=f"Retained (age={int(age_days)}d <= {scheduler_logs_days}d).",
                            size_bytes=size_bytes,
                            age_days=age_days,
                        )
                    )
                else:
                    decisions.append(
                        ArtifactDecision(
                            category="scheduler_log",
                            path=str(child),
                            classification="EXPIRED",
                            eligible_for_deletion=True,
                            reason=(
                                f"Eligible in dry-run: scheduler log age "
                                f"{int(age_days)}d > {scheduler_logs_days}d."
                            ),
                            size_bytes=size_bytes,
                            age_days=age_days,
                        )
                    )

    return decisions


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            "Safe dry-run-first retention inspector and guarded cleaner "
            "for Airflow and staging artifacts."
        )
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        default=False,
        help=(
            "Default behavior when --apply is not set. "
            "List eligible candidates without deleting anything."
        ),
    )
    parser.add_argument(
        "--apply",
        action="store_true",
        default=False,
        help=(
            "Delete eligible candidates after mandatory pre-deletion "
            "revalidation and confirmation."
        ),
    )
    parser.add_argument(
        "--yes",
        action="store_true",
        default=False,
        help="Non-interactive confirmation for --apply (otherwise prompts for 'DELETE').",
    )
    parser.add_argument("--success-days", type=int, default=14, help="Default: 14")
    parser.add_argument("--keep-success-count", type=int, default=10, help="Default: 10")
    parser.add_argument("--failed-days", type=int, default=30, help="Default: 30 (protected)")
    parser.add_argument("--logs-days", type=int, default=30, help="Default: 30")
    parser.add_argument("--scheduler-logs-days", type=int, default=14, help="Default: 14")
    parser.add_argument("--staging-dir", type=Path, default=Path("staging"))
    parser.add_argument("--logs-dir", type=Path, default=Path("airflow/logs"))
    parser.add_argument(
        "--metadata-json",
        type=Path,
        default=None,
        help="Optional pre-exported DagRun JSON file (for offline testing).",
    )
    return parser


def _evaluate_all(
    *,
    staging_root: Path,
    logs_root: Path,
    dag_runs: list[dict[str, Any]],
    args: argparse.Namespace,
    now_utc: datetime,
) -> list[ArtifactDecision]:
    staging_decisions, referenced_batches = evaluate_staging_runs(
        staging_root=staging_root,
        dag_runs=dag_runs,
        success_days=args.success_days,
        keep_success_count=args.keep_success_count,
        failed_days=args.failed_days,
        now_utc=now_utc,
    )
    batch_decisions = evaluate_dataset_batches(
        staging_root=staging_root,
        referenced_batch_ids=referenced_batches,
    )
    log_decisions = evaluate_airflow_logs(
        logs_root=logs_root,
        dag_runs=dag_runs,
        logs_days=args.logs_days,
        scheduler_logs_days=args.scheduler_logs_days,
        now_utc=now_utc,
    )
    return staging_decisions + batch_decisions + log_decisions


def _approved_root_for_category(
    category: str, *, staging_root: Path, logs_root: Path
) -> Path | None:
    if category == "staging_run":
        return staging_root
    if category in {"airflow_task_log", "scheduler_log"}:
        return logs_root
    return None


def _revalidate_before_delete(
    *,
    args: argparse.Namespace,
    staging_root: Path,
    logs_root: Path,
) -> list[tuple[ArtifactDecision, Path, Path]]:
    """Re-query metadata, rebuild candidates, and verify every safety invariant before deletion."""
    now_utc = datetime.now(UTC)
    fresh_dag_runs = fetch_airflow_dag_runs(args.metadata_json)
    fresh_decisions = _evaluate_all(
        staging_root=staging_root,
        logs_root=logs_root,
        dag_runs=fresh_dag_runs,
        args=args,
        now_utc=now_utc,
    )
    eligible = [d for d in fresh_decisions if d.eligible_for_deletion]
    validated: list[tuple[ArtifactDecision, Path, Path]] = []

    for d in eligible:
        approved_root = _approved_root_for_category(
            d.category, staging_root=staging_root, logs_root=logs_root
        )
        if approved_root is None:
            raise RuntimeError(f"Refusing to delete unsupported category '{d.category}': {d.path}")
        if d.category == "staging_run" and d.classification != "SUCCESS":
            raise RuntimeError(
                f"Refusing to delete non-SUCCESS staging run '{d.classification}': {d.path}"
            )
        if d.category == "airflow_task_log" and d.classification != "SUCCESS":
            raise RuntimeError(
                f"Refusing to delete non-SUCCESS task log '{d.classification}': {d.path}"
            )
        if d.category == "scheduler_log" and d.classification != "EXPIRED":
            raise RuntimeError(
                f"Refusing to delete non-EXPIRED scheduler log '{d.classification}': {d.path}"
            )

        target = Path(d.path)
        if target.is_symlink() or not is_safe_child(target, approved_root):
            raise RuntimeError(f"Path failed root containment or symlink check: {d.path}")
        if not target.exists():
            raise RuntimeError(f"Candidate path disappeared before deletion: {d.path}")

        # Recalculate size on current filesystem state.
        d.size_bytes = safe_dir_size_bytes(target, approved_root)
        validated.append((d, target, approved_root))

    return validated


def main(argv: list[str] | None = None) -> int:
    args = build_arg_parser().parse_args(argv)
    if args.dry_run and args.apply:
        print(
            "ERROR: Conflicting flags: --dry-run and --apply cannot be used together.",
            file=sys.stderr,
        )
        return 2
    if args.yes and not args.apply:
        print(
            "ERROR: --yes can only be used with --apply.",
            file=sys.stderr,
        )
        return 2

    now_utc = datetime.now(UTC)
    staging_root = args.staging_dir.resolve()
    logs_root = args.logs_dir.resolve()

    try:
        dag_runs = fetch_airflow_dag_runs(args.metadata_json)
    except Exception as exc:
        print(
            f"ABORTED: Cannot query Airflow metadata DB; refusing to fall back to "
            f"filesystem-only classification. Detail: {exc}",
            file=sys.stderr,
        )
        return 1

    all_decisions = _evaluate_all(
        staging_root=staging_root,
        logs_root=logs_root,
        dag_runs=dag_runs,
        args=args,
        now_utc=now_utc,
    )
    eligible = [d for d in all_decisions if d.eligible_for_deletion]

    if not args.apply:
        report = {
            "mode": "DRY_RUN",
            "generated_at_utc": now_utc.isoformat(),
            "dag_runs_loaded": len(dag_runs),
            "dataset_batch_cleanup": "UNSUPPORTED_PROTECTED",
            "eligible_count": len(eligible),
            "eligible_bytes": sum(d.size_bytes for d in eligible),
            "total_inspected": len(all_decisions),
            "decisions": [
                {
                    "category": d.category,
                    "path": d.path,
                    "classification": d.classification,
                    "eligible_for_deletion": d.eligible_for_deletion,
                    "size_bytes": d.size_bytes,
                    "age_days": d.age_days,
                    "dag_run_id": d.dag_run_id,
                    "children": d.children,
                    "reason": d.reason,
                }
                for d in all_decisions
            ],
        }
        print(json.dumps(report, indent=2))
        return 0

    if not eligible:
        report = {
            "mode": "APPLY",
            "generated_at_utc": now_utc.isoformat(),
            "dag_runs_loaded": len(dag_runs),
            "dataset_batch_cleanup": "UNSUPPORTED_PROTECTED",
            "eligible_count": 0,
            "deleted_count": 0,
            "deleted_bytes": 0,
            "deleted_paths": [],
        }
        print(json.dumps(report, indent=2))
        return 0

    if not args.yes:
        if not sys.stdin.isatty():
            print(
                "ABORTED: --apply requires --yes in non-interactive mode (no files deleted).",
                file=sys.stderr,
            )
            return 2
        prompt_text = (
            f"About to delete {len(eligible)} artifact(s) totaling "
            f"{sum(d.size_bytes for d in eligible)} bytes. Type DELETE to confirm: "
        )
        if input(prompt_text).strip() != "DELETE":
            print("ABORTED: Confirmation not received; no files were deleted.", file=sys.stderr)
            return 2

    try:
        validated = _revalidate_before_delete(
            args=args, staging_root=staging_root, logs_root=logs_root
        )
    except Exception as exc:
        print(
            f"ABORTED: Pre-deletion revalidation failed; no files were deleted. Detail: {exc}",
            file=sys.stderr,
        )
        return 1

    deleted_records: list[dict[str, Any]] = []
    for d, target, approved_root in validated:
        if target.is_symlink() or not is_safe_child(target, approved_root):
            print(
                f"ABORTED: Final safety check failed for {target}; stopping.",
                file=sys.stderr,
            )
            return 1
        shutil.rmtree(target)
        deleted_records.append(
            {
                "category": d.category,
                "path": str(target),
                "classification": d.classification,
                "size_bytes": d.size_bytes,
                "age_days": d.age_days,
                "dag_run_id": d.dag_run_id,
            }
        )

    report = {
        "mode": "APPLY",
        "generated_at_utc": datetime.now(UTC).isoformat(),
        "dag_runs_loaded": len(dag_runs),
        "dataset_batch_cleanup": "UNSUPPORTED_PROTECTED",
        "eligible_count": len(validated),
        "deleted_count": len(deleted_records),
        "deleted_bytes": sum(r["size_bytes"] for r in deleted_records),
        "deleted_paths": deleted_records,
    }
    print(json.dumps(report, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
