CREATE OR REPLACE VIEW monitoring.cluster_optimization_recos AS
WITH task_counts AS (
    SELECT workspace_name, run_id, COUNT(*) AS task_count
    FROM ops_silver.job_run_tasks
    GROUP BY workspace_name, run_id
),
job_stats AS (
    SELECT
        r.workspace_name,
        r.job_id,
        j.job_name,
        COUNT(*) AS total_runs,
        AVG(r.runtime_min) AS avg_runtime_min,
        percentile_approx(r.runtime_min, 0.95) AS p95_runtime_min,
        MAX(r.runtime_min) AS max_runtime_min,
        SUM(CASE WHEN r.result_state = 'FAILED' THEN 1 ELSE 0 END) AS failed_runs,
        SUM(CASE WHEN r.result_state = 'SUCCESS' THEN 1 ELSE 0 END) AS success_runs,
        AVG(COALESCE(tc.task_count, 0)) AS avg_tasks_per_run
    FROM ops_silver.job_runs r
    LEFT JOIN ops_silver.jobs_master j
      ON r.workspace_name = j.workspace_name AND r.job_id = j.job_id
    LEFT JOIN task_counts tc
      ON r.workspace_name = tc.workspace_name AND r.run_id = tc.run_id
    WHERE r.start_ts >= current_timestamp() - INTERVAL 30 DAYS
    GROUP BY r.workspace_name, r.job_id, j.job_name
    HAVING COUNT(*) >= 5
)
SELECT
    workspace_name,
    job_id,
    job_name,
    total_runs,
    success_runs,
    failed_runs,
    ROUND(avg_runtime_min, 2) AS avg_runtime_min,
    ROUND(p95_runtime_min, 2) AS p95_runtime_min,
    ROUND(max_runtime_min, 2) AS max_runtime_min,
    ROUND(avg_tasks_per_run, 2) AS avg_tasks_per_run,
    CAST(100 * (CAST(success_runs AS DOUBLE) / total_runs) AS INT) AS reliability_score,
    CASE
        WHEN avg_runtime_min > 120 THEN 'LONG_RUNTIME: Check skew, shuffle, small files.'
        WHEN failed_runs > total_runs * 0.1 THEN 'HIGH_FAILURE_RATE: Check dependencies and stability.'
        WHEN p95_runtime_min > avg_runtime_min * 2 THEN 'VARIABLE_RUNTIME: Investigate data skew.'
        WHEN CAST(success_runs AS DOUBLE) / total_runs < 0.95 THEN 'RELIABILITY_CONCERN'
        ELSE 'PERFORMANCE_GOOD'
    END AS primary_recommendation,
    ARRAY(
        CASE WHEN avg_runtime_min > 60 THEN 'Enable AQE' END,
        CASE WHEN failed_runs > 3 THEN 'Enable or tune retries' END,
        CASE WHEN p95_runtime_min > 90 THEN 'Optimize Delta tables' END
    ) AS additional_suggestions,
    current_timestamp() AS analyzed_at
FROM job_stats
WHERE total_runs >= 10
ORDER BY
    CASE
        WHEN failed_runs > total_runs * 0.2 THEN 1
        WHEN avg_runtime_min > 180 THEN 2
        ELSE 3
    END,
    total_runs DESC;
