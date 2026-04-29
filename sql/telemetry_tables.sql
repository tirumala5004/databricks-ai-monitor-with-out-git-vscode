-- ============================================
-- TELEMETRY TABLES (API-Based Collection)
-- ============================================

-- Create schemas (safe to run)
CREATE SCHEMA IF NOT EXISTS ops_bronze;
CREATE SCHEMA IF NOT EXISTS ops_silver;
CREATE SCHEMA IF NOT EXISTS ops_gold;

-- ============================================
-- Bronze: Raw API Payloads
-- ============================================

CREATE TABLE IF NOT EXISTS ops_bronze.jobs_api_raw (
    ingest_ts TIMESTAMP NOT NULL,
    ingest_date DATE,  -- ✅ added for partition
    workspace_name STRING NOT NULL,
    entity_type STRING NOT NULL,
    entity_id STRING,
    payload_json STRING NOT NULL,
    extraction_batch_id STRING
)
USING DELTA
PARTITIONED BY (ingest_date)
COMMENT 'Raw JSON payloads from Databricks Jobs API';


-- ============================================
-- Silver: Jobs Master
-- ============================================

CREATE TABLE IF NOT EXISTS ops_silver.jobs_master (
    job_id BIGINT NOT NULL,
    job_name STRING,
    creator STRING,
    max_concurrent_runs INT,
    schedule_json STRING,
    task_count INT,
    timeout_seconds INT,
    tags MAP<STRING, STRING>,
    format STRING,
    ingest_ts TIMESTAMP
)
USING DELTA
COMMENT 'Normalized job definitions from API';


-- ============================================
-- Silver: Job Runs
-- ============================================

CREATE TABLE IF NOT EXISTS ops_silver.job_runs (
    run_id BIGINT NOT NULL,
    job_id BIGINT NOT NULL,
    run_name STRING,
    trigger STRING,
    start_time BIGINT,
    end_time BIGINT,
    duration_seconds DOUBLE,
    life_cycle_state STRING,
    result_state STRING,
    state_message STRING,
    run_page_url STRING,
    start_ts TIMESTAMP,
    start_date DATE,  -- ✅ added for partition
    end_ts TIMESTAMP,
    runtime_min DOUBLE,
    queue_duration_min DOUBLE,
    num_tasks INT,
    attempt_number INT,
    ingest_ts TIMESTAMP
)
USING DELTA
PARTITIONED BY (start_date)
COMMENT 'Normalized job run history from API';


-- ============================================
-- Silver: Job Run Tasks
-- ============================================

CREATE TABLE IF NOT EXISTS ops_silver.job_run_tasks (
    run_id BIGINT NOT NULL,
    task_key STRING NOT NULL,
    task_run_id BIGINT,
    task_type STRING,
    is_notebook_task BOOLEAN,
    is_python_task BOOLEAN,
    life_cycle_state STRING,
    result_state STRING,
    state_message STRING,
    start_time BIGINT,
    end_time BIGINT,
    duration_seconds DOUBLE,
    attempt_number INT,
    cluster_instance STRING,
    ingest_ts TIMESTAMP
)
USING DELTA
COMMENT 'Task-level execution details from API';


-- ============================================
-- Gold: Daily Job Summary
-- ============================================

CREATE TABLE IF NOT EXISTS ops_gold.job_daily_summary (
    run_date DATE NOT NULL,
    job_id BIGINT NOT NULL,
    job_name STRING,
    total_runs INT,
    success_runs INT,
    failed_runs INT,
    avg_runtime_min DOUBLE,
    max_runtime_min DOUBLE,
    p95_runtime_min DOUBLE,
    total_duration_hours DOUBLE,
    avg_queue_duration_min DOUBLE,
    last_updated TIMESTAMP
)
USING DELTA
COMMENT 'Daily aggregated job performance metrics';