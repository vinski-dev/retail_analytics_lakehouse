import io
import json
from datetime import date, datetime
from pathlib import Path
from unittest.mock import MagicMock

import pytest
from databricks.sdk.errors import NotFound

from ingestion.config import DatabricksSettings, load_datasets_config
from ingestion.postgres_extractor import (
    BatchConflictError,
    rows_to_arrow_table,
    write_parquet_batch,
)
from ingestion.volume_uploader import upload_batch_to_volume, validate_local_batch


def _create_valid_local_batch(tmp_path: Path, batch_id: str = "batch-123") -> tuple[Path, dict]:
    cfg = load_datasets_config()["store_master"]
    row = {
        "store_id": "STR001",
        "store_name": "Main Store",
        "region": "North",
        "city": "Metro",
        "province": None,
        "store_type": "MALL",
        "opening_date": date(2020, 1, 1),
        "store_status": "ACTIVE",
        "source_updated_at": datetime(2026, 1, 1, 12, 0, 0),
        "source_version": 1,
    }
    table = rows_to_arrow_table("store_master", cfg, [row], batch_id)
    batch_dir = write_parquet_batch(table, tmp_path, "store_master", cfg, batch_id, None, None)
    manifest = json.loads((batch_dir / "_MANIFEST.json").read_text(encoding="utf-8"))
    return batch_dir, manifest


def test_validate_local_batch_rejects_missing_success_marker(tmp_path: Path):
    batch_dir, _ = _create_valid_local_batch(tmp_path)
    (batch_dir / "_SUCCESS").unlink()

    with pytest.raises(FileNotFoundError, match="_SUCCESS"):
        validate_local_batch(batch_dir)


def test_validate_local_batch_rejects_checksum_mismatch(tmp_path: Path):
    batch_dir, _ = _create_valid_local_batch(tmp_path)
    (batch_dir / "part-00000.parquet").write_bytes(b"corrupted")

    with pytest.raises(ValueError, match="checksum mismatch"):
        validate_local_batch(batch_dir)


def test_upload_batch_to_volume_uses_bronze_schema_and_uploads_success_last(tmp_path: Path):
    batch_dir, _ = _create_valid_local_batch(tmp_path)

    mock_client = MagicMock()
    mock_client.files.get_metadata.side_effect = NotFound("not found")
    settings = DatabricksSettings()

    remote_dir = upload_batch_to_volume(batch_dir, settings, client=mock_client)

    assert remote_dir == "/Volumes/retail_lakehouse/bronze/raw_extracts/store_master/batch-123"
    mock_client.files.create_directory.assert_called_once_with(remote_dir)

    uploaded_paths = [
        call.kwargs["file_path"] for call in mock_client.files.upload_from.call_args_list
    ]
    assert uploaded_paths == [
        f"{remote_dir}/part-00000.parquet",
        f"{remote_dir}/_MANIFEST.json",
        f"{remote_dir}/_SUCCESS",
    ]


def test_upload_retry_skips_if_remote_committed_with_same_checksum(tmp_path: Path):
    batch_dir, manifest = _create_valid_local_batch(tmp_path)

    mock_client = MagicMock()
    mock_client.files.get_metadata.return_value = MagicMock()
    mock_client.files.download.return_value = MagicMock(
        contents=io.BytesIO(json.dumps(manifest).encode("utf-8"))
    )

    remote_dir = upload_batch_to_volume(batch_dir, DatabricksSettings(), client=mock_client)
    assert remote_dir == "/Volumes/retail_lakehouse/bronze/raw_extracts/store_master/batch-123"
    mock_client.files.upload_from.assert_not_called()


def test_upload_raises_conflict_if_remote_committed_with_different_checksum(tmp_path: Path):
    batch_dir, manifest = _create_valid_local_batch(tmp_path)

    mock_client = MagicMock()
    mock_client.files.get_metadata.return_value = MagicMock()
    conflicting = {**manifest, "parquet_sha256": "0" * 64}
    mock_client.files.download.return_value = MagicMock(
        contents=io.BytesIO(json.dumps(conflicting).encode("utf-8"))
    )

    with pytest.raises(BatchConflictError, match="different checksum"):
        upload_batch_to_volume(batch_dir, DatabricksSettings(), client=mock_client)
    mock_client.files.upload_from.assert_not_called()
