# Databricks notebook source
"""Main telemetry collection job for Databricks workspaces."""

# COMMAND ----------
import os
import sys

from pyspark.sql import SparkSession

sys.path.append("../src")
sys.path.append("/Workspace/Shared/databricks-ai-monitor/src")

from api_collectors import BronzeWriter, DatabricksAPICollector, SilverNormalizer
from config import CollectorConfig

# COMMAND ----------
dbutils.widgets.text("workspace_name", "primary", "Workspace Name")
dbutils.widgets.text("workspace_url", "", "Workspace URL")
dbutils.widgets.text("secret_scope", "databricks-monitor", "Secret Scope")
dbutils.widgets.text("token_secret_key", "workspace-token", "Token Secret Key")
dbutils.widgets.text("lookback_days", "30", "Lookback Days")
dbutils.widgets.text("page_limit", "100", "Page Limit")
dbutils.widgets.text("include_run_output", "true", "Include Failed Run Output")

workspace_name = dbutils.widgets.get("workspace_name")
workspace_url = dbutils.widgets.get("workspace_url").rstrip("/")
secret_scope = dbutils.widgets.get("secret_scope")
token_secret_key = dbutils.widgets.get("token_secret_key")
lookback_days = int(dbutils.widgets.get("lookback_days"))
page_limit = int(dbutils.widgets.get("page_limit"))
include_run_output = dbutils.widgets.get("include_run_output").lower() == "true"

token = dbutils.secrets.get(scope=secret_scope, key=token_secret_key)

os.environ["DATABRICKS_HOST"] = workspace_url
os.environ["DATABRICKS_TOKEN"] = token
os.environ["WORKSPACE_NAME"] = workspace_name
os.environ["LOOKBACK_DAYS"] = str(lookback_days)
os.environ["PAGE_LIMIT"] = str(page_limit)
os.environ["INCLUDE_RUN_OUTPUT"] = str(include_run_output).lower()

spark = SparkSession.builder.getOrCreate()
config = CollectorConfig.from_env()

# COMMAND ----------
collector = DatabricksAPICollector(
    workspace_url=config.workspace_url,
    token=config.token,
    lookback_days=config.lookback_days,
    page_limit=config.page_limit,
)

jobs_payload = collector.list_jobs()
runs_payload = collector.list_runs(completed_only=False, expand_tasks=True)
enriched_runs = collector.enrich_runs(runs_payload, max_enrichment=config.max_enrichment_runs)
clusters_payload = collector.list_clusters() if config.include_clusters else []
permissions_payload = collector.collect_permissions(jobs_payload) if config.include_permissions else []
run_outputs = collector.collect_run_outputs(runs_payload, config.max_output_runs) if config.include_run_output else []

print(f"Collected jobs={len(jobs_payload)}, runs={len(runs_payload)}, enriched_runs={len(enriched_runs)}")
print(f"Collected clusters={len(clusters_payload)}, permissions={len(permissions_payload)}, run_outputs={len(run_outputs)}")

# COMMAND ----------
bronze_writer = BronzeWriter(spark, workspace_name=config.workspace_name, bronze_schema=config.bronze_schema)
bronze_writer.write_bronze({
    "job": jobs_payload,
    "run": runs_payload,
    "run_detail": enriched_runs,
    "cluster": clusters_payload,
    "job_permission": permissions_payload,
    "run_output": run_outputs,
})

# COMMAND ----------
normalizer = SilverNormalizer(spark, workspace_name=config.workspace_name, silver_schema=config.silver_schema)
normalizer.normalize_jobs(jobs_payload)
normalizer.normalize_runs(runs_payload)
normalizer.normalize_tasks(enriched_runs)
normalizer.normalize_clusters(clusters_payload)
normalizer.normalize_permissions(permissions_payload)
normalizer.normalize_run_outputs(run_outputs)

# COMMAND ----------
spark.sql("""
CREATE OR REPLACE TABLE ops_gold.job_daily_summary AS
SELECT
    r.workspace_name,
    CAST(r.start_ts AS DATE) AS run_date,
    r.job_id,
    MAX(j.job_name) AS job_name,
    COUNT(*) AS total_runs,
    SUM(CASE WHEN r.result_state = 'SUCCESS' THEN 1 ELSE 0 END) AS success_runs,
    SUM(CASE WHEN r.result_state = 'FAILED' THEN 1 ELSE 0 END) AS failed_runs,
    ROUND(AVG(r.runtime_min), 2) AS avg_runtime_min,
    ROUND(MAX(r.runtime_min), 2) AS max_runtime_min,
    percentile_approx(r.runtime_min, 0.95) AS p95_runtime_min,
    ROUND(SUM(r.runtime_min) / 60, 2) AS total_duration_hours,
    CURRENT_TIMESTAMP() AS last_updated
FROM ops_silver.job_runs r
LEFT JOIN ops_silver.jobs_master j
  ON r.workspace_name = j.workspace_name AND r.job_id = j.job_id
WHERE r.start_ts IS NOT NULL
GROUP BY r.workspace_name, CAST(r.start_ts AS DATE), r.job_id
""")

summary = spark.sql("""
SELECT 'jobs' AS entity, COUNT(*) AS row_count FROM ops_silver.jobs_master
UNION ALL SELECT 'runs', COUNT(*) FROM ops_silver.job_runs
UNION ALL SELECT 'tasks', COUNT(*) FROM ops_silver.job_run_tasks
UNION ALL SELECT 'clusters', COUNT(*) FROM ops_silver.clusters
UNION ALL SELECT 'job_permissions', COUNT(*) FROM ops_silver.job_permissions
UNION ALL SELECT 'run_outputs', COUNT(*) FROM ops_silver.run_outputs
""")
display(summary)

dbutils.notebook.exit("success")
