import io
import json
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path
from unittest.mock import MagicMock

import pytest

from ingestion.airflow_planner import (
    DATASET_ORDER,
    build_pipeline_run_id,
    execute_ingestion_plan,
    get_plan_path,
    resolve_or_load_ingestion_plan,
)
from ingestion.config import DatabricksSettings, PostgresSettings, load_datasets_config
from ingestion.postgres_extractor import (
    BatchConflictError,
    rows_to_arrow_table,
    write_parquet_batch,
)


def _sample_row(dataset_name: str) -> dict:
    ts = datetime(2026, 1, 10, 12, 0, 0)
    if dataset_name == "store_master":
        return {
            "store_id": "STR001",
            "store_name": "Main Store",
            "region": "North",
            "city": "Metro",
            "province": None,
            "store_type": "MALL",
            "opening_date": date(2020, 1, 1),
            "store_status": "ACTIVE",
            "source_updated_at": ts,
            "source_version": 1,
        }
    if dataset_name == "product_master":
        return {
            "product_id": "PRD00001",
            "product_name": "Coffee",
            "category_id": "CAT01",
            "category_name": "Beverages",
            "brand": "BrandA",
            "unit_of_measure": "EA",
            "product_status": "ACTIVE",
            "source_updated_at": ts,
            "source_version": 1,
        }
    if dataset_name == "product_pricing":
        return {
            "product_id": "PRD00001",
            "unit_price": Decimal("10.00"),
            "effective_from": datetime(2026, 1, 1, 0, 0, 0),
            "effective_to": None,
            "source_updated_at": ts,
            "source_version": 1,
        }
    if dataset_name == "inventory_opening_snapshot":
        return {
            "snapshot_id": "SNP-1",
            "snapshot_date": date(2026, 1, 1),
            "store_id": "STR001",
            "product_id": "PRD00001",
            "opening_quantity": Decimal("50.00"),
            "source_updated_at": ts,
        }
    if dataset_name == "inventory_movements":
        return {
            "movement_id": "MOV-1",
            "store_id": "STR001",
            "product_id": "PRD00001",
            "movement_type": "SALE",
            "quantity": Decimal("-1.00"),
            "movement_timestamp": ts,
            "reference_transaction_id": "TXN-1",
            "reason_code": None,
            "source_updated_at": ts,
            "source_version": 1,
            "source_event_id": "EVT-1",
        }
    if dataset_name == "pos_sales":
        return {
            "transaction_id": "TXN-1",
            "line_number": 1,
            "store_id": "STR001",
            "product_id": "PRD00001",
            "customer_id": "CUST-1",
            "quantity": Decimal("1.00"),
            "unit_price": Decimal("10.00"),
            "discount_amount": Decimal("0.00"),
            "status": "COMPLETED",
            "transaction_timestamp": ts,
            "source_updated_at": ts,
            "source_version": 1,
            "source_event_id": "EVT-1",
        }
    raise ValueError(dataset_name)


def _mock_watermarks(monkeypatch, bronze_wms: dict, source_max_wms: dict) -> dict[str, int]:
    calls = {"bronze": 0, "source": 0}

    def fake_fetch(ws, catalog, warehouse_id):
        calls["bronze"] += 1
        return dict(bronze_wms)

    def fake_source_max(pg_settings, cfg):
        calls["source"] += 1
        return source_max_wms.get(cfg.source_table)

    monkeypatch.setattr("ingestion.airflow_planner.fetch_bronze_watermarks", fake_fetch)
    monkeypatch.setattr("ingestion.airflow_planner.query_source_max_watermark", fake_source_max)
    return calls


def test_pipeline_run_id_is_deterministic_and_matches_e2e_format():
    id1 = build_pipeline_run_id("manual__2026-12-08T11:31:00+00:00")
    id2 = build_pipeline_run_id("manual__2026-12-08T11:31:00+00:00")
    id3 = build_pipeline_run_id("manual__2026-12-08T11:32:00+00:00")

    assert id1 == id2
    assert id1 != id3
    assert id1.startswith("e2e-")
    assert len(id1) == 16
    assert build_pipeline_run_id("manual__2026-12-08T11:31:00+00:00", "null") == id1
    assert build_pipeline_run_id("manual__2026-12-08T11:31:00+00:00", " None ") == id1
    assert (
        build_pipeline_run_id("manual__2026-12-08T11:31:00+00:00", "custom-run-1")
        == "custom-run-1"
    )


def test_resolve_ingestion_plan_six_datasets_overlap_and_full_snapshot(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    wm_start = datetime(2026, 1, 10, 0, 0, 0)
    wm_end = datetime(2026, 1, 12, 23, 59, 59)
    calls = _mock_watermarks(
        monkeypatch,
        bronze_wms={d: wm_start for d in DATASET_ORDER if d != "inventory_opening_snapshot"},
        source_max_wms={d: wm_end for d in DATASET_ORDER},
    )

    pipeline_run_id = build_pipeline_run_id("manual__2026-12-08T12:00:00+00:00")
    plan, plan_path, reused = resolve_or_load_ingestion_plan(
        pipeline_run_id=pipeline_run_id,
        dag_run_id="manual__2026-12-08T12:00:00+00:00",
        target="dev",
        catalog="retail_lakehouse",
        dataset_scope="all",
        warehouse_id="dcee0e7cdff37bc1",
        staging_root=tmp_path,
        pg_settings=PostgresSettings(),
        db_settings=DatabricksSettings(),
        ws_client=MagicMock(),
    )

    assert reused is False
    assert plan_path == get_plan_path(tmp_path, pipeline_run_id)
    assert plan_path.exists()
    assert not plan_path.with_name(f"{plan_path.name}.tmp").exists()
    assert [d.dataset_name for d in plan.datasets] == list(DATASET_ORDER)
    assert calls == {"bronze": 1, "source": 5}

    by_name = {d.dataset_name: d for d in plan.datasets}
    # Incremental datasets preserve 3-day overlap
    assert by_name["pos_sales"].watermark_start == wm_start.isoformat()
    assert (
        by_name["pos_sales"].effective_watermark_start
        == datetime(2026, 1, 7, 0, 0, 0).isoformat()
    )
    assert by_name["pos_sales"].watermark_end == wm_end.isoformat()

    # Full snapshot has no watermarks
    snap = by_name["inventory_opening_snapshot"]
    assert snap.extract_mode == "full_snapshot"
    assert snap.watermark_start is None
    assert snap.watermark_end is None
    assert snap.effective_watermark_start is None


def test_resolve_ingestion_plan_reuses_existing_valid_plan_without_requerying(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    wm_start = datetime(2026, 1, 10, 0, 0, 0)
    wm_end = datetime(2026, 1, 12, 0, 0, 0)
    calls = _mock_watermarks(
        monkeypatch,
        bronze_wms={d: wm_start for d in DATASET_ORDER if d != "inventory_opening_snapshot"},
        source_max_wms={d: wm_end for d in DATASET_ORDER},
    )

    pipeline_run_id = build_pipeline_run_id("manual__retry-test")
    plan1, path1, reused1 = resolve_or_load_ingestion_plan(
        pipeline_run_id=pipeline_run_id,
        dag_run_id="manual__retry-test",
        target="dev",
        catalog="retail_lakehouse",
        dataset_scope="all",
        warehouse_id="dcee0e7cdff37bc1",
        staging_root=tmp_path,
        pg_settings=PostgresSettings(),
        db_settings=DatabricksSettings(),
        ws_client=MagicMock(),
    )
    assert reused1 is False
    assert calls == {"bronze": 1, "source": 5}

    # Second call (retry) must reuse persisted plan and NOT call watermark queries again
    plan2, path2, reused2 = resolve_or_load_ingestion_plan(
        pipeline_run_id=pipeline_run_id,
        dag_run_id="manual__retry-test",
        target="dev",
        catalog="retail_lakehouse",
        dataset_scope="all",
        warehouse_id="dcee0e7cdff37bc1",
        staging_root=tmp_path,
        pg_settings=PostgresSettings(),
        db_settings=DatabricksSettings(),
        ws_client=MagicMock(),
    )
    assert reused2 is True
    assert path1 == path2
    assert plan1 == plan2
    assert calls == {"bronze": 1, "source": 5}


def test_resolve_ingestion_plan_rejects_corrupted_existing_plan(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    _mock_watermarks(monkeypatch, bronze_wms={}, source_max_wms={})
    pipeline_run_id = build_pipeline_run_id("manual__tamper-test")
    plan_path = get_plan_path(tmp_path, pipeline_run_id)
    plan_path.parent.mkdir(parents=True, exist_ok=True)
    plan_path.write_text('{"pipeline_run_id": "wrong"}', encoding="utf-8")

    with pytest.raises(ValueError):
        resolve_or_load_ingestion_plan(
            pipeline_run_id=pipeline_run_id,
            dag_run_id="manual__tamper-test",
            target="dev",
            catalog="retail_lakehouse",
            dataset_scope="all",
            warehouse_id="dcee0e7cdff37bc1",
            staging_root=tmp_path,
            pg_settings=PostgresSettings(),
            db_settings=DatabricksSettings(),
            ws_client=MagicMock(),
        )


def test_execute_ingestion_plan_sequential_no_changes_and_batch_id_stability(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    wm_start = datetime(2026, 1, 10, 0, 0, 0)
    wm_end = datetime(2026, 1, 12, 0, 0, 0)
    _mock_watermarks(
        monkeypatch,
        bronze_wms={d: wm_start for d in DATASET_ORDER if d != "inventory_opening_snapshot"},
        source_max_wms={d: wm_end for d in DATASET_ORDER},
    )

    pipeline_run_id = build_pipeline_run_id("manual__exec-test")
    plan, plan_path, _ = resolve_or_load_ingestion_plan(
        pipeline_run_id=pipeline_run_id,
        dag_run_id="manual__exec-test",
        target="dev",
        catalog="retail_lakehouse",
        dataset_scope="all",
        warehouse_id="dcee0e7cdff37bc1",
        staging_root=tmp_path,
        pg_settings=PostgresSettings(),
        db_settings=DatabricksSettings(),
        ws_client=MagicMock(),
    )

    datasets = load_datasets_config()
    call_order: list[str] = []

    def fake_extract(
        dataset_name,
        cfg,
        pg_settings,
        staging_root,
        watermark_start=None,
        watermark_end=None,
        logical_run_key="initial",
    ):
        call_order.append(dataset_name)
        item = next(i for i in plan.datasets if i.dataset_name == dataset_name)
        rows = [] if dataset_name == "product_master" else [_sample_row(dataset_name)]
        table = rows_to_arrow_table(
            dataset_name, cfg, rows, item.expected_extract_batch_id
        )
        return write_parquet_batch(
            table=table,
            output_dir=staging_root,
            dataset_name=dataset_name,
            cfg=cfg,
            extract_batch_id=item.expected_extract_batch_id,
            watermark_start=watermark_start,
            watermark_end=watermark_end,
        )

    uploaded_datasets: list[str] = []

    def fake_upload(batch_dir: Path, settings: DatabricksSettings, client=None) -> str:
        uploaded_datasets.append(batch_dir.parent.name)
        return (
            f"/Volumes/retail_lakehouse/bronze/raw_extracts/"
            f"{batch_dir.parent.name}/{batch_dir.name}"
        )

    monkeypatch.setattr("ingestion.airflow_planner.extract_dataset_to_parquet", fake_extract)
    monkeypatch.setattr("ingestion.airflow_planner.upload_batch_to_volume", fake_upload)

    results = execute_ingestion_plan(
        plan_path=plan_path,
        pipeline_run_id=pipeline_run_id,
        dag_run_id="manual__exec-test",
        target="dev",
        catalog="retail_lakehouse",
        dataset_scope="all",
        staging_root=tmp_path,
        pg_settings=PostgresSettings(),
        db_settings=DatabricksSettings(),
        ws_client=MagicMock(),
        datasets=datasets,
    )

    assert call_order == list(DATASET_ORDER)
    by_name = {r["dataset_name"]: r for r in results}
    assert by_name["product_master"]["status"] == "NO_CHANGES"
    assert by_name["product_master"]["upload_status"] == "SKIPPED_NO_CHANGES"
    assert "product_master" not in uploaded_datasets
    assert len(uploaded_datasets) == 5
    for item in plan.datasets:
        assert by_name[item.dataset_name]["extract_batch_id"] == item.expected_extract_batch_id


def test_execute_ingestion_plan_stops_at_dataset_3_failure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    _mock_watermarks(monkeypatch, bronze_wms={}, source_max_wms={})
    pipeline_run_id = build_pipeline_run_id("manual__fail-ds3")
    plan, plan_path, _ = resolve_or_load_ingestion_plan(
        pipeline_run_id=pipeline_run_id,
        dag_run_id="manual__fail-ds3",
        target="dev",
        catalog="retail_lakehouse",
        dataset_scope="all",
        warehouse_id="dcee0e7cdff37bc1",
        staging_root=tmp_path,
        pg_settings=PostgresSettings(),
        db_settings=DatabricksSettings(),
        ws_client=MagicMock(),
    )

    attempted: list[str] = []

    def fake_extract(
        dataset_name,
        cfg,
        pg_settings,
        staging_root,
        watermark_start=None,
        watermark_end=None,
        logical_run_key="initial",
    ):
        attempted.append(dataset_name)
        if dataset_name == "product_pricing":
            raise ConnectionError("simulated db drop")
        item = next(i for i in plan.datasets if i.dataset_name == dataset_name)
        table = rows_to_arrow_table(
            dataset_name, cfg, [_sample_row(dataset_name)], item.expected_extract_batch_id
        )
        return write_parquet_batch(
            table, staging_root, dataset_name, cfg, item.expected_extract_batch_id, None, None
        )

    monkeypatch.setattr("ingestion.airflow_planner.extract_dataset_to_parquet", fake_extract)
    monkeypatch.setattr(
        "ingestion.airflow_planner.upload_batch_to_volume",
        lambda batch_dir, settings, client=None: f"/Volumes/x/{batch_dir.name}",
    )

    with pytest.raises(RuntimeError, match="product_pricing"):
        execute_ingestion_plan(
            plan_path=plan_path,
            pipeline_run_id=pipeline_run_id,
            dag_run_id="manual__fail-ds3",
            target="dev",
            catalog="retail_lakehouse",
            dataset_scope="all",
            staging_root=tmp_path,
            pg_settings=PostgresSettings(),
            db_settings=DatabricksSettings(),
            ws_client=MagicMock(),
        )

    assert attempted == ["store_master", "product_master", "product_pricing"]


def test_execute_ingestion_plan_handles_matching_remote_and_propagates_batch_conflict(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    _mock_watermarks(monkeypatch, bronze_wms={}, source_max_wms={})
    pipeline_run_id = build_pipeline_run_id("manual__conflict-test")
    plan, plan_path, _ = resolve_or_load_ingestion_plan(
        pipeline_run_id=pipeline_run_id,
        dag_run_id="manual__conflict-test",
        target="dev",
        catalog="retail_lakehouse",
        dataset_scope="store_master",
        warehouse_id="dcee0e7cdff37bc1",
        staging_root=tmp_path,
        pg_settings=PostgresSettings(),
        db_settings=DatabricksSettings(),
        ws_client=MagicMock(),
    )

    item = plan.datasets[0]
    datasets = load_datasets_config()
    cfg = datasets["store_master"]
    table = rows_to_arrow_table(
        "store_master", cfg, [_sample_row("store_master")], item.expected_extract_batch_id
    )
    batch_dir = write_parquet_batch(
        table, tmp_path, "store_master", cfg, item.expected_extract_batch_id, None, None
    )
    manifest = json.loads((batch_dir / "_MANIFEST.json").read_text(encoding="utf-8"))

    monkeypatch.setattr(
        "ingestion.airflow_planner.extract_dataset_to_parquet",
        lambda **kwargs: batch_dir,
    )

    # Case 1: Matching remote committed batch -> treated as already uploaded without re-uploading
    ws_match = MagicMock()
    ws_match.files.get_metadata.return_value = MagicMock()
    ws_match.files.download.return_value = MagicMock(
        contents=io.BytesIO(json.dumps(manifest).encode("utf-8"))
    )
    res = execute_ingestion_plan(
        plan_path=plan_path,
        pipeline_run_id=pipeline_run_id,
        dag_run_id="manual__conflict-test",
        target="dev",
        catalog="retail_lakehouse",
        dataset_scope="store_master",
        staging_root=tmp_path,
        pg_settings=PostgresSettings(),
        db_settings=DatabricksSettings(),
        ws_client=ws_match,
        datasets=datasets,
    )
    assert res[0]["upload_status"] == "UPLOADED"
    ws_match.files.upload_from.assert_not_called()

    # Case 2: Mismatched remote committed batch -> BatchConflictError propagates without overwrite
    ws_conflict = MagicMock()
    ws_conflict.files.get_metadata.return_value = MagicMock()
    ws_conflict.files.download.return_value = MagicMock(
        contents=io.BytesIO(json.dumps({**manifest, "parquet_sha256": "0" * 64}).encode("utf-8"))
    )
    with pytest.raises(BatchConflictError, match="different checksum"):
        execute_ingestion_plan(
            plan_path=plan_path,
            pipeline_run_id=pipeline_run_id,
            dag_run_id="manual__conflict-test",
            target="dev",
            catalog="retail_lakehouse",
            dataset_scope="store_master",
            staging_root=tmp_path,
            pg_settings=PostgresSettings(),
            db_settings=DatabricksSettings(),
            ws_client=ws_conflict,
            datasets=datasets,
        )
    ws_conflict.files.upload_from.assert_not_called()
