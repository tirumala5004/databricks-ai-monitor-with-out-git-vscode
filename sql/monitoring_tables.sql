-- Monitoring and self-healing control tables.

CREATE DATABASE IF NOT EXISTS monitoring;

CREATE TABLE IF NOT EXISTS monitoring.job_sla (
    workspace_name STRING NOT NULL,
    job_id STRING NOT NULL,
    job_name STRING,
    expected_runtime_minutes INT,
    max_auto_repairs INT,
    is_idempotent BOOLEAN,
    owner STRING,
    business_criticality STRING,
    auto_heal_enabled BOOLEAN,
    created_at TIMESTAMP,
    updated_at TIMESTAMP
)
USING DELTA;

CREATE TABLE IF NOT EXISTS monitoring.run_actions (
    action_id STRING,
    workspace_name STRING,
    run_id STRING NOT NULL,
    job_id STRING NOT NULL,
    action STRING,
    action_time TIMESTAMP,
    reason STRING,
    status STRING,
    error_message STRING,
    execution_duration_seconds DOUBLE,
    executed_by STRING
)
USING DELTA;

CREATE TABLE IF NOT EXISTS monitoring.rca_findings (
    rca_id STRING,
    workspace_name STRING,
    run_id STRING NOT NULL,
    job_id STRING,
    failure_class STRING,
    confidence DOUBLE,
    summary STRING,
    recommended_action STRING,
    auto_heal_safe BOOLEAN,
    evidence_signals ARRAY<STRING>,
    next_checks ARRAY<STRING>,
    model_name STRING,
    inference_duration_ms INT,
    created_at TIMESTAMP
)
USING DELTA;

CREATE TABLE IF NOT EXISTS monitoring.circuit_breaker (
    workspace_name STRING,
    job_id STRING NOT NULL,
    consecutive_failures INT,
    last_failure_time TIMESTAMP,
    automation_disabled BOOLEAN,
    disabled_until TIMESTAMP,
    disabled_reason STRING,
    updated_at TIMESTAMP
)
USING DELTA;

CREATE TABLE IF NOT EXISTS monitoring.canary_output (
    canary_id STRING,
    workspace_name STRING,
    status STRING,
    test_name STRING,
    environment STRING,
    created_at TIMESTAMP,
    metadata MAP<STRING, STRING>
)
USING DELTA;

CREATE TABLE IF NOT EXISTS monitoring.cluster_cost_rates (
    node_type_id STRING NOT NULL,
    cloud STRING,
    dbu_per_hour DOUBLE,
    infrastructure_cost_per_hour DOUBLE,
    currency STRING,
    effective_from DATE,
    updated_at TIMESTAMP
)
USING DELTA;
