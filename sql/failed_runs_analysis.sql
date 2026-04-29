CREATE OR REPLACE VIEW monitoring.failed_runs_analysis AS

WITH recent_failures AS (
    SELECT
        r.run_id,
        r.job_id,
        j.job_name,
        r.result_state,
        r.state_message,
        r.start_ts,
        r.end_ts,
        r.runtime_min,
        r.attempt_number,
        s.is_idempotent,
        s.max_auto_repairs,

        -- Count previous auto-repairs
        (
            SELECT COUNT(*)
            FROM monitoring.run_actions ra
            WHERE CAST(ra.job_id AS BIGINT) = r.job_id
              AND ra.action IN ('REPAIR_RUN', 'RERUN')
              AND ra.action_time >= current_timestamp() - INTERVAL 24 HOURS
        ) AS repairs_last_24h,

        cb.automation_disabled,
        cb.consecutive_failures

    FROM ops_silver.job_runs r
    LEFT JOIN ops_silver.jobs_master j ON r.job_id = j.job_id
    LEFT JOIN monitoring.job_sla s ON CAST(r.job_id AS STRING) = s.job_id
    LEFT JOIN monitoring.circuit_breaker cb ON CAST(r.job_id AS STRING) = cb.job_id

    WHERE r.result_state = 'FAILED'
      AND r.end_ts >= current_timestamp() - INTERVAL 24 HOURS
)

SELECT
    run_id,
    job_id,
    job_name,
    state_message,
    start_ts,
    runtime_min,
    attempt_number,
    is_idempotent,
    repairs_last_24h,
    max_auto_repairs,
    consecutive_failures,
    automation_disabled,

    -- Failure classification
    CASE
        WHEN LOWER(state_message) LIKE '%cluster%startup%' THEN 'CLUSTER_STARTUP'
        WHEN LOWER(state_message) LIKE '%timeout%' THEN 'TRANSIENT_NETWORK'
        WHEN LOWER(state_message) LIKE '%executor%lost%' THEN 'EXECUTOR_LOST'
        WHEN LOWER(state_message) LIKE '%library%install%' THEN 'LIBRARY_INSTALL'
        WHEN LOWER(state_message) LIKE '%out%of%memory%' THEN 'SPARK_OOM'
        WHEN LOWER(state_message) LIKE '%permission%denied%' THEN 'PERMISSION'
        ELSE 'UNKNOWN'
    END AS failure_class,

    -- Self-healing eligibility
    CASE
        WHEN automation_disabled THEN 'CIRCUIT_BREAKER_OPEN'
        WHEN repairs_last_24h >= COALESCE(max_auto_repairs, 3) THEN 'MAX_REPAIRS_EXCEEDED'
        WHEN NOT COALESCE(is_idempotent, FALSE) THEN 'NOT_IDEMPOTENT'
        WHEN LOWER(state_message) LIKE '%cluster%startup%' THEN 'ELIGIBLE_REPAIR'
        WHEN LOWER(state_message) LIKE '%executor%lost%' THEN 'ELIGIBLE_REPAIR'
        WHEN LOWER(state_message) LIKE '%library%install%' THEN 'ELIGIBLE_RERUN'
        ELSE 'NEEDS_ESCALATION'
    END AS heal_eligibility,

    current_timestamp() AS analyzed_at

FROM recent_failures
ORDER BY start_ts DESC;