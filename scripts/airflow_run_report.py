"""Read-only operational CLI for inspecting persisted Airflow execution summaries.

Reads `execution_summary.json` files under `staging/runs/<pipeline_run_id>/` using
only the Python standard library. Never modifies artifacts, never follows symlinks,
and never queries Airflow metadata or Databricks directly.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

VALID_STATUSES = frozenset({"SUCCESS", "FAILED"})


def _collect_runtime_secrets() -> list[str]:
    secrets: list[str] = []
    for k, v in os.environ.items():
        if v and any(tag in k.upper() for tag in ("PASSWORD", "TOKEN", "SECRET", "WEBHOOK_URL")):
            secrets.append(v)
    return sorted({s for s in secrets if len(s) >= 4}, key=len, reverse=True)


def _redact_text(text: str, secrets: list[str] | None = None) -> str:
    redacted = text
    for secret in secrets or ():
        redacted = redacted.replace(secret, "[REDACTED]")
    return re.sub(r"dapi[a-zA-Z0-9_-]{8,}", "[REDACTED]", redacted)


def _is_safe_child(path: Path, root: Path) -> bool:
    try:
        if path.is_symlink():
            return False
        resolved_root = root.resolve(strict=False)
        resolved_path = path.resolve(strict=False)
    except OSError:
        return False
    return resolved_path != resolved_root and resolved_path.is_relative_to(resolved_root)


def _validate_run_id(pipeline_run_id: str) -> str:
    cleaned = pipeline_run_id.strip()
    if (
        not cleaned
        or "/" in cleaned
        or "\\" in cleaned
        or ".." in cleaned
        or cleaned in {".", ".."}
    ):
        raise ValueError(f"Invalid pipeline_run_id: '{pipeline_run_id}'.")
    return cleaned


def _parse_iso_utc(raw: Any) -> datetime | None:
    if not isinstance(raw, str) or not raw.strip():
        return None
    try:
        dt = datetime.fromisoformat(raw.strip().replace("Z", "+00:00"))
    except ValueError:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC)


def _normalize_status(raw: Any) -> str:
    if isinstance(raw, str):
        upper = raw.strip().upper()
        if upper in VALID_STATUSES:
            return upper
    return "UNKNOWN"


@dataclass
class LoadedSummary:
    pipeline_run_id: str
    summary_path: Path
    data: dict[str, Any]
    status: str
    sort_dt: datetime


def discover_summaries(runs_root: Path) -> tuple[list[LoadedSummary], list[str]]:
    """Discover and safely parse execution_summary.json files under runs_root."""
    summaries: list[LoadedSummary] = []
    warnings: list[str] = []

    if not runs_root.exists():
        return summaries, warnings
    if runs_root.is_symlink() or not runs_root.is_dir():
        warnings.append(f"Skipped runs_dir '{runs_root}': not a regular directory.")
        return summaries, warnings

    try:
        with os.scandir(runs_root) as entries:
            run_entries = sorted(entries, key=lambda e: e.name)
    except OSError as exc:
        warnings.append(f"Cannot scan runs_dir '{runs_root}': {exc}")
        return summaries, warnings

    for entry in run_entries:
        entry_path = Path(entry.path)
        try:
            if entry.is_symlink() or not entry.is_dir(follow_symlinks=False):
                if entry.is_symlink():
                    warnings.append(f"Skipped symlinked run directory: {entry.name}")
                continue
        except OSError as exc:
            warnings.append(f"Skipped unreadable directory '{entry.name}': {exc}")
            continue

        if not _is_safe_child(entry_path, runs_root):
            warnings.append(f"Skipped unsafe path outside root: {entry.name}")
            continue

        summary_file = entry_path / "execution_summary.json"
        try:
            if summary_file.is_symlink():
                warnings.append(f"Skipped symlinked summary file in '{entry.name}'.")
                continue
            if not summary_file.is_file():
                continue
            if not _is_safe_child(summary_file, runs_root):
                warnings.append(f"Skipped unsafe summary path in '{entry.name}'.")
                continue
            raw_text = summary_file.read_text(encoding="utf-8")
            parsed = json.loads(raw_text)
        except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
            warnings.append(f"Skipped malformed or unreadable summary in '{entry.name}': {exc}")
            continue

        if not isinstance(parsed, dict):
            warnings.append(f"Skipped non-object summary JSON in '{entry.name}'.")
            continue

        status = _normalize_status(parsed.get("status"))
        sort_dt = (
            _parse_iso_utc(parsed.get("summary_emitted_at_utc"))
            or _parse_iso_utc(parsed.get("run_started_at_utc"))
            or datetime.fromtimestamp(summary_file.stat(follow_symlinks=False).st_mtime, tz=UTC)
        )
        run_id = str(parsed.get("pipeline_run_id") or entry.name)
        summaries.append(
            LoadedSummary(
                pipeline_run_id=run_id,
                summary_path=summary_file,
                data=parsed,
                status=status,
                sort_dt=sort_dt,
            )
        )

    summaries.sort(key=lambda s: s.sort_dt, reverse=True)
    return summaries, warnings


def _load_single_summary(runs_root: Path, pipeline_run_id: str) -> LoadedSummary:
    clean_id = _validate_run_id(pipeline_run_id)
    if runs_root.is_symlink() or not runs_root.is_dir():
        raise FileNotFoundError(f"Runs directory not found: '{runs_root}'.")

    run_dir = runs_root / clean_id
    if not _is_safe_child(run_dir, runs_root) or not run_dir.is_dir():
        raise FileNotFoundError(f"Run directory not found for '{clean_id}'.")

    summary_file = run_dir / "execution_summary.json"
    if summary_file.is_symlink():
        raise ValueError(f"Refusing to follow symlinked summary file for '{clean_id}'.")
    if not _is_safe_child(summary_file, runs_root) or not summary_file.is_file():
        raise FileNotFoundError(f"execution_summary.json not found for '{clean_id}'.")

    parsed = json.loads(summary_file.read_text(encoding="utf-8"))
    if not isinstance(parsed, dict):
        raise ValueError(f"execution_summary.json for '{clean_id}' is not a JSON object.")

    status = _normalize_status(parsed.get("status"))
    sort_dt = (
        _parse_iso_utc(parsed.get("summary_emitted_at_utc"))
        or _parse_iso_utc(parsed.get("run_started_at_utc"))
        or datetime.fromtimestamp(summary_file.stat(follow_symlinks=False).st_mtime, tz=UTC)
    )
    return LoadedSummary(
        pipeline_run_id=str(parsed.get("pipeline_run_id") or clean_id),
        summary_path=summary_file,
        data=parsed,
        status=status,
        sort_dt=sort_dt,
    )


def _cmd_summary(runs_root: Path, secrets: list[str]) -> int:
    summaries, warnings = discover_summaries(runs_root)
    total = len(summaries)
    succ = sum(1 for s in summaries if s.status == "SUCCESS")
    fail = sum(1 for s in summaries if s.status == "FAILED")
    unk = sum(1 for s in summaries if s.status == "UNKNOWN")
    most_recent = (
        summaries[0].data.get("summary_emitted_at_utc")
        or summaries[0].data.get("run_started_at_utc")
        or summaries[0].sort_dt.isoformat()
        if summaries
        else "N/A"
    )

    lines = [
        f"Runs root: {runs_root}",
        f"Total runs found: {total}",
        f"Successful runs: {succ}",
        f"Failed runs: {fail}",
        f"Unknown/incomplete runs: {unk}",
        f"Most recent execution timestamp: {most_recent}",
        f"Warnings (skipped/malformed): {len(warnings)}",
    ]
    for w in warnings:
        lines.append(f"  WARN: {_redact_text(w, secrets)}")
    print("\n".join(lines))
    return 0


def _cmd_list(
    runs_root: Path,
    *,
    limit: int | None,
    status_filter: str,
    secrets: list[str],
) -> int:
    summaries, warnings = discover_summaries(runs_root)
    if status_filter != "ALL":
        summaries = [s for s in summaries if s.status == status_filter]
    if limit is not None:
        if limit < 1:
            print("ERROR: --limit must be >= 1.", file=sys.stderr)
            return 2
        summaries = summaries[:limit]

    header = (
        f"{'PIPELINE_RUN_ID':<18} {'STATUS':<8} {'START_UTC':<26} "
        f"{'DURATION_S':<11} {'FAILED_TASKS':<13} {'DATASETS':<8} {'DAG_RUN_ID'}"
    )
    lines = [header, "-" * len(header)]
    for s in summaries:
        d = s.data
        start_ts = str(d.get("run_started_at_utc") or "N/A")
        dur_val = d.get("total_duration_seconds")
        dur = str(dur_val if dur_val is not None else "N/A")
        failed_list = d.get("failed_tasks")
        failed_cnt = len(failed_list or []) if isinstance(failed_list, list) else 0
        ds_cnt = d.get("ingestion_datasets")
        if ds_cnt is None and isinstance(d.get("dataset_results"), list):
            ds_cnt = len(d["dataset_results"])
        ds_str = str(ds_cnt if ds_cnt is not None else "N/A")
        dag_run_id = str(d.get("dag_run_id") or "N/A")
        lines.append(
            _redact_text(
                f"{s.pipeline_run_id:<18} {s.status:<8} {start_ts:<26} "
                f"{dur:<11} {failed_cnt:<13} {ds_str:<8} {dag_run_id}",
                secrets,
            )
        )
    lines.append(f"Warnings (skipped/malformed): {len(warnings)}")
    for w in warnings:
        lines.append(f"  WARN: {_redact_text(w, secrets)}")
    print("\n".join(lines))
    return 0


def _cmd_show(runs_root: Path, pipeline_run_id: str, secrets: list[str]) -> int:
    try:
        loaded = _load_single_summary(runs_root, pipeline_run_id)
    except ValueError as exc:
        print(f"ERROR: {_redact_text(str(exc), secrets)}", file=sys.stderr)
        return 2
    except (FileNotFoundError, OSError, json.JSONDecodeError) as exc:
        print(f"ERROR: {_redact_text(str(exc), secrets)}", file=sys.stderr)
        return 1

    d = loaded.data
    lines = [
        "=== Pipeline Identity ===",
        f"dag_id: {d.get('dag_id', 'N/A')}",
        f"dag_run_id: {d.get('dag_run_id', 'N/A')}",
        f"pipeline_run_id: {loaded.pipeline_run_id}",
        f"logical_run_key: {d.get('logical_run_key', 'N/A')}",
        f"target: {d.get('target', 'N/A')}",
        "",
        "=== Overall Execution ===",
        f"status: {loaded.status}",
        f"run_started_at_utc: {d.get('run_started_at_utc', 'N/A')}",
        f"summary_emitted_at_utc: {d.get('summary_emitted_at_utc', 'N/A')}",
        f"total_duration_seconds: {d.get('total_duration_seconds', 'N/A')}",
    ]
    failed_tasks = d.get("failed_tasks") or []
    if failed_tasks:
        lines.append(f"failed_tasks: {', '.join(str(t) for t in failed_tasks)}")

    lines.extend(["", "=== Task Telemetry ==="])
    task_statuses = d.get("task_statuses")
    if isinstance(task_statuses, dict) and task_statuses:
        for tid, info in task_statuses.items():
            if isinstance(info, dict):
                lines.append(
                    f"- {tid}: state={info.get('state', 'N/A')} "
                    f"duration_s={info.get('duration_seconds', 'N/A')} "
                    f"start={info.get('start_date', 'N/A')} end={info.get('end_date', 'N/A')}"
                )
    else:
        lines.append("(none recorded)")

    lines.extend(["", "=== Dataset Extraction Results ==="])
    ds_results = d.get("dataset_results")
    if isinstance(ds_results, list) and ds_results:
        for item in ds_results:
            if isinstance(item, dict):
                lines.append(
                    f"- {item.get('dataset_name', 'N/A')}: mode={item.get('extract_mode', 'N/A')} "
                    f"rows={item.get('row_count', 'N/A')} status={item.get('status', 'N/A')}"
                )
    else:
        lines.append(f"ingestion_datasets: {d.get('ingestion_datasets', 'N/A')}")

    lines.extend(
        [
            "",
            "=== Databricks / dbt / MetricFlow ===",
            f"databricks: job_id={d.get('databricks_job_id', 'N/A')} "
            f"run_id={d.get('databricks_run_id', 'N/A')} "
            f"status={d.get('databricks_status', 'N/A')} "
            f"url={d.get('databricks_run_page_url', 'N/A')}",
            f"dbt: status={d.get('dbt_status', 'N/A')} target={d.get('dbt_target', 'N/A')} "
            f"version={d.get('dbt_version', 'N/A')} "
            f"invocation_id={d.get('dbt_invocation_id', 'N/A')} "
            f"duration_s={d.get('dbt_duration_seconds', 'N/A')} "
            f"models={d.get('dbt_models_passed', 'N/A')}/{d.get('dbt_models_count', 'N/A')} "
            f"tests={d.get('dbt_tests_passed', 'N/A')}/{d.get('dbt_tests_count', 'N/A')}",
            f"metricflow: status={d.get('mf_status', 'N/A')} "
            f"target={d.get('mf_target', 'N/A')} "
            f"returncode={d.get('mf_returncode', 'N/A')} "
            f"duration_s={d.get('mf_duration_seconds', 'N/A')}",
        ]
    )
    print(_redact_text("\n".join(lines), secrets))
    return 0


def _cmd_json(runs_root: Path, pipeline_run_id: str, secrets: list[str]) -> int:
    try:
        loaded = _load_single_summary(runs_root, pipeline_run_id)
    except ValueError as exc:
        print(f"ERROR: {_redact_text(str(exc), secrets)}", file=sys.stderr)
        return 2
    except (FileNotFoundError, OSError, json.JSONDecodeError) as exc:
        print(f"ERROR: {_redact_text(str(exc), secrets)}", file=sys.stderr)
        return 1

    print(_redact_text(json.dumps(loaded.data, indent=2), secrets))
    return 0


def build_arg_parser() -> argparse.ArgumentParser:
    common = argparse.ArgumentParser(add_help=False)
    common.add_argument(
        "--runs-dir",
        type=Path,
        default=Path("staging/runs"),
        help="Root directory containing per-run subdirectories (default: staging/runs).",
    )

    parser = argparse.ArgumentParser(
        description="Read-only CLI to inspect persisted Airflow execution_summary.json artifacts.",
        parents=[common],
    )
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("summary", parents=[common], help="Display aggregate execution counts.")

    list_p = sub.add_parser("list", parents=[common], help="List executions newest first.")
    list_p.add_argument("--limit", type=int, default=None, help="Maximum rows to display.")
    list_p.add_argument(
        "--status",
        choices=["SUCCESS", "FAILED", "ALL"],
        default="ALL",
        help="Filter by execution status (default: ALL).",
    )

    show_p = sub.add_parser("show", parents=[common], help="Show detailed summary for one run.")
    show_p.add_argument("pipeline_run_id", help="Target pipeline_run_id (e.g., e2e-705c98de29b4).")

    json_p = sub.add_parser("json", parents=[common], help="Print formatted JSON for one run.")
    json_p.add_argument("pipeline_run_id", help="Target pipeline_run_id.")

    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_arg_parser().parse_args(argv)
    runs_root = args.runs_dir.resolve()
    secrets = _collect_runtime_secrets()

    if args.command == "summary":
        return _cmd_summary(runs_root, secrets)
    if args.command == "list":
        return _cmd_list(
            runs_root,
            limit=args.limit,
            status_filter=args.status,
            secrets=secrets,
        )
    if args.command == "show":
        return _cmd_show(runs_root, args.pipeline_run_id, secrets)
    if args.command == "json":
        return _cmd_json(runs_root, args.pipeline_run_id, secrets)
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
