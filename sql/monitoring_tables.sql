-- ============================================
-- MONITORING SCHEMA
-- ============================================

CREATE SCHEMA IF NOT EXISTS monitoring;

-- ============================================
-- JOB SLA TABLE
-- ============================================

CREATE TABLE IF NOT EXISTS monitoring.job_sla (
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

-- ============================================
-- RUN ACTIONS AUDIT TABLE
-- ============================================

CREATE TABLE IF NOT EXISTS monitoring.run_actions (
    action_id BIGINT,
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

-- ============================================
-- AI RCA FINDINGS TABLE
-- ============================================

CREATE TABLE IF NOT EXISTS monitoring.rca_findings (
    rca_id BIGINT,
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

-- ============================================
-- CIRCUIT BREAKER TABLE
-- ============================================

CREATE TABLE IF NOT EXISTS monitoring.circuit_breaker (
    job_id STRING NOT NULL,
    consecutive_failures INT,
    last_failure_time TIMESTAMP,
    automation_disabled BOOLEAN,
    disabled_until TIMESTAMP,
    disabled_reason STRING,
    updated_at TIMESTAMP
)
USING DELTA;

-- ============================================
-- CANARY OUTPUT TABLE
-- ============================================

CREATE TABLE IF NOT EXISTS monitoring.canary_output (
    canary_id BIGINT,
    status STRING,
    test_name STRING,
    environment STRING,
    created_at TIMESTAMP,
    metadata MAP<STRING, STRING>
)
USING DELTA;