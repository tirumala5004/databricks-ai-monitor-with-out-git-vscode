-- Databricks workflow telemetry tables.
-- Designed for Hive metastore deployments without Unity Catalog.

CREATE DATABASE IF NOT EXISTS ops_bronze;
CREATE DATABASE IF NOT EXISTS ops_silver;
CREATE DATABASE IF NOT EXISTS ops_gold;

CREATE TABLE IF NOT EXISTS ops_bronze.jobs_api_raw (
    ingest_ts TIMESTAMP NOT NULL,
    ingest_date DATE NOT NULL,
    workspace_name STRING NOT NULL,
    entity_type STRING NOT NULL,
    entity_id STRING,
    payload_json STRING NOT NULL,
    extraction_batch_id STRING NOT NULL
)
USING DELTA
PARTITIONED BY (ingest_date)
COMMENT 'Raw JSON payloads from Databricks workspace APIs';

CREATE TABLE IF NOT EXISTS ops_silver.jobs_master (
    workspace_name STRING NOT NULL,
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
COMMENT 'Latest normalized job definitions';

CREATE TABLE IF NOT EXISTS ops_silver.job_runs (
    workspace_name STRING NOT NULL,
    run_id BIGINT NOT NULL,
    job_id BIGINT,
    run_name STRING,
    trigger STRING,
    start_time BIGINT,
    end_time BIGINT,
    duration_seconds DOUBLE,
    life_cycle_state STRING,
    result_state STRING,
    state_message STRING,
    run_page_url STRING,
    num_tasks INT,
    attempt_number INT,
    ingest_ts TIMESTAMP,
    start_ts TIMESTAMP,
    end_ts TIMESTAMP,
    start_date DATE,
    runtime_min DOUBLE,
    queue_duration_min DOUBLE
)
USING DELTA
PARTITIONED BY (start_date)
COMMENT 'Incremental normalized job run history';

CREATE TABLE IF NOT EXISTS ops_silver.job_run_tasks (
    workspace_name STRING NOT NULL,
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
    attempt_number INT,
    cluster_instance STRING,
    ingest_ts TIMESTAMP,
    duration_seconds DOUBLE
)
USING DELTA
COMMENT 'Task-level execution details from enriched runs';

CREATE TABLE IF NOT EXISTS ops_silver.clusters (
    workspace_name STRING NOT NULL,
    cluster_id STRING NOT NULL,
    cluster_name STRING,
    cluster_state STRING,
    spark_version STRING,
    node_type_id STRING,
    driver_node_type_id STRING,
    num_workers INT,
    cluster_json STRING,
    ingest_ts TIMESTAMP
)
USING DELTA
COMMENT 'Latest workspace cluster inventory';

CREATE TABLE IF NOT EXISTS ops_silver.job_permissions (
    workspace_name STRING NOT NULL,
    job_id BIGINT NOT NULL,
    principal STRING NOT NULL,
    permissions_json STRING,
    ingest_ts TIMESTAMP
)
USING DELTA
COMMENT 'Latest job access-control list snapshot';

CREATE TABLE IF NOT EXISTS ops_silver.run_outputs (
    workspace_name STRING NOT NULL,
    run_id BIGINT NOT NULL,
    job_id BIGINT,
    error STRING,
    error_trace STRING,
    notebook_result STRING,
    collection_error STRING,
    ingest_ts TIMESTAMP
)
USING DELTA
COMMENT 'Failed-run output and collection errors from Jobs API';

CREATE TABLE IF NOT EXISTS ops_gold.job_daily_summary (
    workspace_name STRING NOT NULL,
    run_date DATE NOT NULL,
    job_id BIGINT NOT NULL,
    job_name STRING,
    total_runs BIGINT,
    success_runs BIGINT,
    failed_runs BIGINT,
    avg_runtime_min DOUBLE,
    max_runtime_min DOUBLE,
    p95_runtime_min DOUBLE,
    total_duration_hours DOUBLE,
    last_updated TIMESTAMP
)
USING DELTA
COMMENT 'Daily job performance summary';
