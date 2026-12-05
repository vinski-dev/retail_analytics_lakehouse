from __future__ import annotations

import hashlib
import json
from pathlib import Path

import pyarrow.parquet as pq
from databricks.sdk import WorkspaceClient
from databricks.sdk.errors import NotFound

from ingestion.config import DatabricksSettings
from ingestion.postgres_extractor import BatchConflictError


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(65536), b""):
            digest.update(chunk)
    return digest.hexdigest()


def validate_local_batch(batch_dir: Path) -> dict:
    """
    Validate local staged batch completeness and integrity against _MANIFEST.json
    before uploading to Unity Catalog Volumes.
    """

    manifest_path = batch_dir / "_MANIFEST.json"
    success_path = batch_dir / "_SUCCESS"
    if not manifest_path.exists():
        raise FileNotFoundError(f"Missing _MANIFEST.json in {batch_dir}")
    if not success_path.exists():
        raise FileNotFoundError(f"Missing _SUCCESS marker in {batch_dir}; batch is incomplete.")

    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    if manifest.get("extract_batch_id") != batch_dir.name:
        raise ValueError(
            f"Manifest extract_batch_id '{manifest.get('extract_batch_id')}' "
            f"does not match directory '{batch_dir.name}'."
        )

    parquet_path = batch_dir / manifest["parquet_file"]
    if not parquet_path.exists():
        raise FileNotFoundError(f"Missing Parquet file '{parquet_path.name}' in {batch_dir}")

    actual_sha256 = _sha256_file(parquet_path)
    if actual_sha256 != manifest.get("parquet_sha256"):
        raise ValueError(
            f"Parquet checksum mismatch for '{parquet_path.name}': "
            f"expected {manifest.get('parquet_sha256')}, got {actual_sha256}."
        )

    actual_rows = pq.read_metadata(parquet_path).num_rows
    if actual_rows != manifest.get("expected_row_count"):
        raise ValueError(
            f"Parquet row count mismatch for '{parquet_path.name}': "
            f"expected {manifest.get('expected_row_count')}, got {actual_rows}."
        )

    return manifest


def _check_remote_committed_batch(
    ws: WorkspaceClient,
    remote_dir: str,
    local_manifest: dict,
) -> bool:
    """
    Return True if remote_dir already holds a committed batch (_SUCCESS + _MANIFEST.json)
    with an identical checksum. Raises BatchConflictError if checksum differs.
    """

    try:
        ws.files.get_metadata(f"{remote_dir}/_SUCCESS")
    except NotFound:
        return False

    try:
        resp = ws.files.download(f"{remote_dir}/_MANIFEST.json")
        remote_manifest = json.loads(resp.contents.read().decode("utf-8"))
    except NotFound:
        return False

    if remote_manifest.get("parquet_sha256") != local_manifest.get("parquet_sha256"):
        raise BatchConflictError(
            f"Remote batch at '{remote_dir}' is already committed with a different checksum "
            f"({remote_manifest.get('parquet_sha256')} != {local_manifest.get('parquet_sha256')})."
        )
    return True


def upload_batch_to_volume(
    batch_dir: Path,
    settings: DatabricksSettings,
    client: WorkspaceClient | None = None,
) -> str:
    """
    Upload a completed local batch directory to Unity Catalog Volumes.

    Upload order is strictly:
      1. Parquet data file(s)
      2. _MANIFEST.json
      3. _SUCCESS marker (always last)
    """

    manifest = validate_local_batch(batch_dir)
    dataset_name = manifest["dataset_name"]
    extract_batch_id = manifest["extract_batch_id"]

    ws = client or WorkspaceClient(
        host=settings.databricks_host or None,
        token=settings.databricks_token or None,
    )

    remote_dir = (
        f"/Volumes/{settings.databricks_catalog}/"
        f"{settings.databricks_volume_schema}/"
        f"{settings.databricks_volume_name}/"
        f"{dataset_name}/{extract_batch_id}"
    )

    if _check_remote_committed_batch(ws, remote_dir, manifest):
        return remote_dir

    ws.files.create_directory(remote_dir)

    parquet_files = sorted(batch_dir.glob("*.parquet"))
    ordered_files = [*parquet_files, batch_dir / "_MANIFEST.json", batch_dir / "_SUCCESS"]

    for local_file in ordered_files:
        remote_file = f"{remote_dir}/{local_file.name}"
        ws.files.upload_from(
            file_path=remote_file,
            source_path=str(local_file),
            overwrite=True,
        )

    return remote_dir
