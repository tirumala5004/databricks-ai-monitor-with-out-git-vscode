CREATE OR REPLACE VIEW monitoring.long_running_runs AS
WITH completed AS (
    SELECT workspace_name, job_id, run_id, start_ts, end_ts, runtime_min
    FROM ops_silver.job_runs
    WHERE result_state = 'SUCCESS'
      AND end_ts IS NOT NULL
      AND start_ts >= current_timestamp() - INTERVAL 30 DAYS
),
baseline AS (
    SELECT workspace_name, job_id, percentile_approx(runtime_min, 0.95) AS p95_runtime_min, COUNT(*) AS sample_size
    FROM completed
    GROUP BY workspace_name, job_id
    HAVING COUNT(*) >= 5
),
running AS (
    SELECT
        workspace_name,
        job_id,
        run_id,
        start_ts,
        life_cycle_state,
        CAST((unix_timestamp(current_timestamp()) - unix_timestamp(start_ts)) / 60 AS INT) AS running_min
    FROM ops_silver.job_runs
    WHERE life_cycle_state IN ('PENDING', 'RUNNING', 'TERMINATING')
      AND end_ts IS NULL
)
SELECT
    r.workspace_name,
    r.job_id,
    j.job_name,
    r.run_id,
    r.running_min,
    b.p95_runtime_min,
    s.expected_runtime_minutes AS sla_runtime_min,
    CASE
        WHEN r.running_min > COALESCE(s.expected_runtime_minutes, b.p95_runtime_min * 1.5, 60) THEN 'LONG_RUNNING'
        WHEN r.running_min > COALESCE(s.expected_runtime_minutes, b.p95_runtime_min * 1.2, 45) THEN 'WARNING'
        ELSE 'NORMAL'
    END AS status,
    r.running_min - COALESCE(s.expected_runtime_minutes, b.p95_runtime_min) AS minutes_over_baseline,
    r.life_cycle_state,
    r.start_ts,
    current_timestamp() AS evaluated_at
FROM running r
LEFT JOIN baseline b
  ON r.workspace_name = b.workspace_name AND r.job_id = b.job_id
LEFT JOIN monitoring.job_sla s
  ON r.workspace_name = s.workspace_name AND CAST(r.job_id AS STRING) = s.job_id
LEFT JOIN ops_silver.jobs_master j
  ON r.workspace_name = j.workspace_name AND r.job_id = j.job_id
WHERE r.running_min > 5
ORDER BY r.running_min DESC;
