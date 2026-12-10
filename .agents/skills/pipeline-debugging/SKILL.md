---
name: pipeline-debugging
description: Structured, evidence-first debugging skill for investigating data discrepancies, SQL/PLSQL bugs, dbt model failures, Python API ingestion defects, Dead Letter Queue (DLQ) anomalies, Apache Airflow DAG failures, and BI metric mismatches using the D.I.D.F.V.P. framework, with automatic HTML Incident Root Cause Analysis (RCA) report generation.
---

# Pipeline & Analytics Debugging Skill (D.I.D.F.V.P.)

Use this skill whenever investigating broken data pipelines, dbt compilation/test/incremental issues, SQL/PLSQL query defects, Python API/CSV ingestion errors, Dead Letter Queue (DLQ) spikes, Apache Airflow DAG/task failures, or reporting discrepancies between data models and authoritative business sources.

## Core Operating Principles
1. **Symptom != Root Cause:** Never modify SQL, dbt models, Python scripts, or Airflow DAGs before proving the root cause with record-level or log-level evidence.
2. **Debug the Flow, Not Just the Query:** Trace data across architectural layers (`API/Source -> Ingestion/DLQ -> Raw/Bronze -> Staging/Silver -> Intermediate -> Marts/Gold -> BI`), verify model grain, and confirm business definitions before editing transformations.
3. **Hypothesis Discipline:** Explicitly structure investigations as: `Observation -> Hypothesis -> Validation Query/Command -> Record-Level Evidence -> Root Cause -> Minimal Fix -> 4-Level Validation`. If evidence refutes a hypothesis, reject it immediately and test the next candidate.
4. **HTML RCA Deliverable:** Whenever concluding an investigation or generating a debugging report for a pipeline incident, automatically produce a clean, standalone HTML Root Cause Analysis (RCA) report (`reports/rca_<incident_slug>_<YYYYMMDD>.html`) so findings, SQL/log evidence, and reconciliation tables are human-readable in any browser.

---

## Step-by-Step Workflow (D.I.D.F.V.P.)

### 1. Detect (Define & Quantify)
- Specify the exact symptom, expected value/behavior, actual value/behavior, variance magnitude (absolute and %), start timestamp, and business impact.
- Confirm the authoritative business definition (inclusion/exclusion rules, timezone, currency, reporting window, idempotency key, and grain).

### 2. Isolate (Classify & Locate Failure Boundary)
- **Classify Failure Type:** Reconciliation | Transformation Logic | Data Quality | Incremental/CDC | API Ingestion & Schema Drift | DLQ Quarantine Spike | Orchestration/Airflow | Performance/Infrastructure.
- **Determine Blast Radius:** Single record -> Single task/model -> Single pipeline/DAG -> Multiple pipelines -> Platform-wide. (If platform-wide, check shared infra, worker health, credentials, and upstream API availability before touching code.)
- **Trace Medallion Layers:** Compare row counts, rejected DLQ counts, and metric totals sequentially across `Source/API -> Ingestion/DLQ -> Raw/Bronze -> Staging/Silver -> Intermediate -> Marts/Gold -> BI`. The **first layer** where actuals diverge from expected values is the primary investigation point.

### 3. Diagnose (Prove Root Cause with SQL, Logs & Payloads)
Run targeted diagnostics at the divergence boundary using the dedicated playbooks below:

#### Playbook A: SQL, dbt & Data Warehouse Reconciliation
- **Grain & Duplicate Check:** `SELECT pk, COUNT(*) FROM model GROUP BY pk HAVING COUNT(*) > 1;`
- **Join Cardinality & Orphans:** Check `1:N` fan-outs via `GROUP BY left_pk HAVING COUNT(*) > 1` and dropped rows via `LEFT JOIN ... WHERE right_pk IS NULL`.
- **Record-Level Reconciliation:** Execute a `FULL OUTER JOIN` comparing authoritative source vs. target model on business keys to isolate `MISSING_IN_MART`, `EXTRA_IN_MART`, and `AMOUNT_MISMATCH` rows, then inspect shared attributes of those outlier records.
- **dbt Inspection:** Run `dbt parse`, `dbt compile --select +model` for rendered Jinja logic, `dbt source freshness`, and compare incremental models against a dev `--full-refresh` baseline.

#### Playbook B: Python API Ingestion & Schema Drift
When ingestion jobs drop records, timeout, or land malformed payloads in Bronze/Raw:
1. **Pagination & Cursor Truncation Audit:**
   - Verify whether total fetched records match API response metadata (`total_count`, `has_more`, `next_cursor`, `Link` headers).
   - Check for off-by-one page boundaries (`page=0` vs. `page=1`), expired cursor tokens, or silent loop exits on empty intermediate pages.
2. **HTTP Status, Rate-Limit & Retry Inspection:**
   - Inspect status code distribution (`429 Too Many Requests`, `401/403` mid-run token expiry, `502/504` transient gateway timeouts).
   - Verify exponential backoff, `Retry-After` header handling, and whether partial pages were committed without updating the high-watermark checkpoint.
3. **Payload Flattening & Schema Drift Diagnostics:**
   - Compare incoming JSON keys and nested array structures against expected Pydantic/schema contracts.
   - Check if upstream renamed fields (schema alias drift), changed scalar types to nested objects/lists, or returned `null` for required business keys.
4. **Idempotency & Watermark Verification:**
   - Verify deterministic hashing/deduplication keys (`SHA-256` payload/natural key hash) and ensure overlapping lookback windows (`updated_at >= last_watermark - interval`) prevent boundary drops.

#### Playbook C: Dead Letter Queue (DLQ) Triage & Quarantine Analysis
When records are routed to a DLQ table, error bucket, or quarantine file instead of Bronze/Silver:
1. **Quantify & Group Rejections by Error Signature:**
   ```sql
   -- Group DLQ volume by failure reason, error code, and ingestion batch
   SELECT
       batch_id,
       error_code,
       error_stage,
       COUNT(*) AS rejected_records,
       MIN(failed_at) AS first_seen,
       MAX(failed_at) AS last_seen
   FROM ops.ingestion_dlq
   WHERE failed_at >= CURRENT_TIMESTAMP - INTERVAL '24 hours'
   GROUP BY batch_id, error_code, error_stage
   ORDER BY rejected_records DESC;
   ```
2. **Inspect Raw Quarantined Payloads:**
   - Pull 5–10 representative raw JSON/CSV payloads per `error_code` to distinguish **transient/systemic bugs** (e.g., parser bug, missing schema alias, currency precision overflow) from **true upstream bad data** (e.g., test records, corrupt UTF-8).
3. **Reconciliation Accounting (`Source = Bronze + DLQ`):**
   - Prove conservation of records: `Total API/File Records Fetched == Valid Bronze Rows Loaded + Quarantined DLQ Rows`. Any gap indicates silent exception swallowing in Python.
4. **Safe Replay Protocol:**
   - Never delete DLQ rows before replay succeeds. After fixing the parser/schema mapping, replay quarantined payloads using their original `ingestion_timestamp` / `batch_id` and mark DLQ records `replayed_at = CURRENT_TIMESTAMP` with `replay_status = 'RESOLVED'`.

#### Playbook D: Apache Airflow DAG & Task Failures
When DAGs fail, stall in `queued`/`up_for_retry`, miss SLAs, or skip downstream tasks:
1. **CLI Triage & State Inspection:**
   ```bash
   airflow dags list-import-errors                              # Check broken DAG syntax/imports first
   airflow dags state <dag_id> <execution_date>                 # Verify overall DAG run state
   airflow tasks states-for-dag-run <dag_id> <run_id>           # Pinpoint exact failed/upstream_failed task
   airflow tasks logs <dag_id> <task_id> <execution_date>       # Inspect full worker stdout/stderr trace
   ```
2. **Categorize Airflow Failure Pattern:**
   - **Scheduler / Parse Error:** Missing Python dependency in container, circular import, or top-level DB/API call executed during DAG parsing.
   - **Sensor / Upstream Dependency Timeout:** ExternalTaskSensor or file/API sensor hit `timeout` (`mode='poke'` blocking worker slots vs. `mode='reschedule'`).
   - **Execution Date / Logical Interval Misalignment:** Verify `data_interval_start` vs. `data_interval_end` (Airflow passes the *start* of the interval, not the run trigger timestamp) to ensure pipelines don't query the wrong day's partition.
   - **Container / Resource Exhaustion (SIGKILL / Exit Code 137):** Docker/Kubernetes worker OOM-killed due to loading large DataFrames into memory instead of streaming/chunking or pushing compute to SQL/dbt.
   - **Concurrency & Lock Contention:** `max_active_runs=1` backlog, pool exhaustion, or database table locks from overlapping backfills.
3. **Safe Recovery & Backfill Execution:**
   - Test isolated task logic first via `airflow tasks test <dag_id> <task_id> <execution_date>` (runs without recording state in metadata DB).
   - Clear only the failed task and downstream dependents (`airflow tasks clear <dag_id> -t <task_id> -s <start> -e <end> --downstream`) after confirming idempotency.

---

### 4. Fix (Minimal Safe Remediation)
- Apply the smallest, safest change directly addressing the proven root cause.
- Assess whether historical data requires a targeted backfill, DLQ replay, or dbt `--full-refresh`, and define a rollback step prior to deployment.

### 5. Validate (4-Level Verification Gate)
Before declaring an issue resolved, verify all four levels:
1. **Technical:** Python script, Airflow DAG, SQL, or dbt build executes cleanly with zero errors or import warnings.
2. **Data Quality:** Primary key uniqueness, `not_null`, referential integrity, schema contracts, and DLQ conservation (`Fetched == Loaded + Quarantined`) pass.
3. **Business Logic:** Metrics reconcile with the authoritative source under the agreed definition and reporting period.
4. **Regression:** Prior reporting periods, related metrics, and downstream dependent models/DAGs remain unaffected.

### 6. Prevent (Targeted Guardrails)
Add preventive controls matched strictly to the demonstrated failure mode (avoid noisy, redundant tests):
- Duplicate keys / fan-outs -> `unique` and `relationships` tests + explicit grain documentation.
- Excluded valid records -> Singular dbt reconciliation test or row-count threshold check.
- Late-arriving incremental records -> Lookback window adjustment + freshness/watermark check.
- API pagination / schema drift / silent drops -> Schema contract validation, `Fetched == Bronze + DLQ` assertion, and DLQ volume alerting.
- Airflow OOM / interval bugs -> Chunked streaming ingestion, `reschedule` sensor mode, and explicit `data_interval_start`/`end` templating.

---

## Mandatory HTML RCA Output Specification

When generating the incident debugging report, write a self-contained HTML file (`reports/rca_<incident_slug>_<YYYYMMDD>.html`) with inline CSS containing:
1. **Executive Incident Banner:** Incident title, severity badge, detection date, blast radius, variance summary (Expected vs. Actual), and overall status (`RESOLVED` / `INVESTIGATING`).
2. **Medallion Layer Trace Table:** Side-by-side row counts, DLQ counts, and metric totals from `Source/API -> Ingestion/DLQ -> Bronze -> Silver -> Gold -> BI` highlighting the exact divergence layer.
3. **Hypothesis & Evidence Log:** Structured breakdown of tested hypotheses, diagnostic SQL/Python/Airflow CLI commands executed, and sample outlier records or stack traces proving root cause.
4. **Remediation & Diff Summary:** Before/after code patch, DLQ replay or backfill scope, and rollback instructions.
5. **4-Level Validation & Prevention Sign-Off:** Checklist confirming Technical, Data Quality, Business Reconciliation, and Regression checks, plus newly added dbt tests, DLQ alerts, or DAG safeguards.
