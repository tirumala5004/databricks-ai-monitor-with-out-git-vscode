# Databricks AI Workflow Monitor

Production-oriented Databricks workflow monitoring and conservative self-healing project.

## Scope

- Databricks workspace deployment using Hive metastore tables without Unity Catalog.
- Supports one or more monitored workspaces by passing a logical `workspace_name` and `workspace_url`.
- Uses Databricks secrets for workspace tokens.
- Collects 30 days of Jobs API telemetry by default.
- Captures jobs, runs, enriched task details, clusters, job permissions, and failed-run output.
- Keeps incremental silver history with `MERGE` instead of overwriting tables.
- Provides SQL views for failed runs, long-running runs, cluster optimization, and cost/DBU estimates.
- Uses Databricks Model Serving for AI RCA when `RCA_SERVING_MODEL` is configured, with a conservative rules fallback.
- Auto-healing is limited to safe transient classes and max two repair actions per job per 24 hours.

## Required Databricks Secret

Create a secret scope and token key:

```bash
databricks secrets create-scope databricks-monitor
databricks secrets put-secret databricks-monitor workspace-token
```

The token needs permissions to read jobs, runs, clusters, and job permissions in the monitored workspace.

## Initial Setup

Run these SQL files once in Databricks SQL or a notebook:

```sql
-- sql/telemetry_tables.sql
-- sql/monitoring_tables.sql
-- sql/failed_runs_analysis.sql
-- sql/long_running_runs.sql
-- sql/cluster_optimization_recos.sql
-- sql/cost_estimates.sql
```

For cost estimates, populate `monitoring.cluster_cost_rates` with your workspace/cloud rate card.

## Deploy

Update `databricks.yml`:

- `workspace.host`: the workspace where this bundle is deployed.
- `variables.monitored_workspace_url`: the Databricks workspace to monitor.
- `variables.workspace_name`: logical name, for example `primary`.
- `variables.secret_scope` and `variables.workspace_token_secret_key`.

Deploy with:

```bash
databricks bundle validate
databricks bundle deploy
```

## RCA Model

If you have a Databricks Model Serving endpoint, set these environment variables for the self-heal job/runtime:

```bash
DATABRICKS_HOST=https://dbc-f6c5df36-9d3f.cloud.databricks.com
DATABRICKS_TOKEN=<from Databricks secret>
RCA_SERVING_MODEL=<serving-endpoint-name>
```

If `RCA_SERVING_MODEL` is not set, the controller uses conservative rules and escalates unknown failures.

## Key SQL Views

- `monitoring.failed_runs_analysis`
- `monitoring.long_running_runs`
- `monitoring.cluster_optimization_recos`
- `monitoring.job_cost_estimates`

## Safety Defaults

- Auto-heal default: enabled.
- Max repairs/reruns per job per 24 hours: `2`.
- Auto-heal classes: `CLUSTER_STARTUP`, `TRANSIENT_NETWORK`, `EXECUTOR_LOST`, `LIBRARY_INSTALL`.
- `RERUN` requires `monitoring.job_sla.is_idempotent = true`.
- Unknown, permission, data-quality, OOM, and code failures escalate.
