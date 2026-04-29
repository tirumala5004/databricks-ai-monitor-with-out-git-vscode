CREATE OR REPLACE VIEW monitoring.job_cost_estimates AS
WITH task_clusters AS (
    SELECT
        t.workspace_name,
        t.run_id,
        t.task_key,
        get_json_object(t.cluster_instance, '$.cluster_id') AS cluster_id,
        t.duration_seconds
    FROM ops_silver.job_run_tasks t
),
run_cluster_cost AS (
    SELECT
        r.workspace_name,
        r.job_id,
        r.run_id,
        c.node_type_id,
        c.num_workers,
        r.runtime_min,
        rates.dbu_per_hour,
        rates.infrastructure_cost_per_hour,
        ROUND((r.runtime_min / 60) * COALESCE(c.num_workers, 1) * rates.dbu_per_hour, 4) AS estimated_dbus,
        ROUND((r.runtime_min / 60) * COALESCE(c.num_workers, 1) * rates.infrastructure_cost_per_hour, 4) AS estimated_infra_cost
    FROM ops_silver.job_runs r
    LEFT JOIN task_clusters tc
      ON r.workspace_name = tc.workspace_name AND r.run_id = tc.run_id
    LEFT JOIN ops_silver.clusters c
      ON r.workspace_name = c.workspace_name AND tc.cluster_id = c.cluster_id
    LEFT JOIN monitoring.cluster_cost_rates rates
      ON c.node_type_id = rates.node_type_id
)
SELECT
    workspace_name,
    job_id,
    run_id,
    node_type_id,
    num_workers,
    runtime_min,
    dbu_per_hour,
    infrastructure_cost_per_hour,
    estimated_dbus,
    estimated_infra_cost,
    CASE
        WHEN dbu_per_hour IS NULL OR infrastructure_cost_per_hour IS NULL
        THEN 'MISSING_RATE_CARD'
        ELSE 'ESTIMATED'
    END AS estimate_status,
    current_timestamp() AS estimated_at
FROM run_cluster_cost;
