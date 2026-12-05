-- Unity Catalog Bootstrap for Retail Analytics Lakehouse (Databricks Free Edition)
-- Run in Databricks SQL Editor after creating your workspace.

CREATE CATALOG IF NOT EXISTS retail_lakehouse;
USE CATALOG retail_lakehouse;

CREATE SCHEMA IF NOT EXISTS bronze;
CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS gold;
CREATE SCHEMA IF NOT EXISTS quarantine;
CREATE SCHEMA IF NOT EXISTS audit;
CREATE SCHEMA IF NOT EXISTS control;

CREATE VOLUME IF NOT EXISTS retail_lakehouse.bronze.raw_extracts;

CREATE TABLE IF NOT EXISTS retail_lakehouse.audit.ingestion_batch_log (
    extract_batch_id STRING NOT NULL,
    dataset_name STRING NOT NULL,
    extract_mode STRING NOT NULL,
    watermark_start TIMESTAMP_NTZ,
    watermark_end TIMESTAMP_NTZ,
    expected_row_count BIGINT NOT NULL,
    committed_row_count BIGINT,
    parquet_sha256 STRING NOT NULL,
    status STRING NOT NULL, -- STARTED, SUCCESS, FAILED
    error_message STRING,
    started_at_utc TIMESTAMP NOT NULL,
    completed_at_utc TIMESTAMP
) USING DELTA
TBLPROPERTIES ('delta.feature.timestampNtz' = 'supported');

CREATE TABLE IF NOT EXISTS retail_lakehouse.control.bronze_watermarks (
    dataset_name STRING NOT NULL,
    last_watermark TIMESTAMP_NTZ,
    last_extract_batch_id STRING,
    updated_at_utc TIMESTAMP NOT NULL
) USING DELTA
TBLPROPERTIES ('delta.feature.timestampNtz' = 'supported');

CREATE TABLE IF NOT EXISTS retail_lakehouse.control.silver_checkpoints (
    dataset_name STRING NOT NULL,
    last_ingested_at_utc TIMESTAMP,
    last_bronze_record_id STRING,
    rows_processed BIGINT NOT NULL,
    updated_at_utc TIMESTAMP NOT NULL
) USING DELTA;

CREATE TABLE IF NOT EXISTS retail_lakehouse.audit.silver_run_log (
    silver_run_id STRING NOT NULL,
    dataset_name STRING NOT NULL,
    status STRING NOT NULL, -- STARTED, SUCCESS, FAILED
    records_read BIGINT NOT NULL,
    records_loaded BIGINT NOT NULL,
    records_quarantined BIGINT NOT NULL,
    records_skipped BIGINT NOT NULL,
    error_message STRING,
    started_at_utc TIMESTAMP NOT NULL,
    completed_at_utc TIMESTAMP
) USING DELTA;

CREATE TABLE IF NOT EXISTS retail_lakehouse.quarantine.silver_rejected_records (
    quarantine_id STRING NOT NULL,
    silver_run_id STRING NOT NULL,
    bronze_record_id STRING NOT NULL,
    dataset_name STRING NOT NULL,
    source_system STRING NOT NULL,
    source_schema STRING NOT NULL,
    source_table STRING NOT NULL,
    source_record_key STRING NOT NULL,
    record_fingerprint STRING NOT NULL,
    rule_code STRING NOT NULL,
    error_reason STRING NOT NULL,
    record_payload STRING NOT NULL,
    quarantined_at_utc TIMESTAMP NOT NULL
) USING DELTA;
