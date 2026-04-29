-- Dashboard starter queries.

-- 1. Daily reliability
SELECT
    workspace_name,
    run_date,
    SUM(total_runs) AS total_runs,
    SUM(success_runs) AS success_runs,
    SUM(failed_runs) AS failed_runs,
    ROUND(100 * SUM(success_runs) / NULLIF(SUM(total_runs), 0), 2) AS success_rate_pct,
    ROUND(AVG(avg_runtime_min), 2) AS avg_runtime_min
FROM ops_gold.job_daily_summary
GROUP BY workspace_name, run_date
ORDER BY run_date DESC;

-- 2. Failed runs requiring attention
SELECT *
FROM monitoring.failed_runs_analysis
WHERE heal_eligibility IN ('NEEDS_ESCALATION', 'MAX_REPAIRS_EXCEEDED', 'CIRCUIT_BREAKER_OPEN', 'RERUN_REQUIRES_IDEMPOTENT_FLAG')
ORDER BY start_ts DESC;

-- 3. Long-running active jobs
SELECT *
FROM monitoring.long_running_runs
WHERE status IN ('WARNING', 'LONG_RUNNING')
ORDER BY running_min DESC;

-- 4. Cost estimates with missing rate-card rows
SELECT *
FROM monitoring.job_cost_estimates
WHERE estimate_status = 'MISSING_RATE_CARD'
ORDER BY runtime_min DESC;
