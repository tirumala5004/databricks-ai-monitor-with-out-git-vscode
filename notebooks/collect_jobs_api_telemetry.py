# Databricks notebook source
"""
Main telemetry collection job
Extracts job and run data from Databricks Jobs API and persists to Delta tables
"""

# COMMAND ----------
# MAGIC %pip install python-dotenv
# MAGIC dbutils.library.restartPython()

# COMMAND ----------
import sys
sys.path.append('/Workspace/Repos/your-repo/databricks-ai-monitor/src')

from api_collectors import DatabricksAPICollector, BronzeWriter, SilverNormalizer
from config import CollectorConfig
from pyspark.sql import SparkSession

# COMMAND ----------
# Get configuration from widgets or environment
dbutils.widgets.text("workspace_name", "production", "Workspace Name")
dbutils.widgets.text("lookback_days", "30", "Lookback Days")
dbutils.widgets.text("page_limit", "25", "Page Limit")

workspace_name = dbutils.widgets.get("workspace_name")
lookback_days = int(dbutils.widgets.get("lookback_days"))
page_limit = int(dbutils.widgets.get("page_limit"))

# COMMAND ----------
# Initialize configuration
config = CollectorConfig.from_env()
spark = SparkSession.builder.getOrCreate()

print("="*60)
print("DATABRICKS API TELEMETRY COLLECTOR")
print("="*60)
print(f"Workspace: {workspace_name}")
print(f"Lookback Days: {lookback_days}")
print(f"Page Limit: {page_limit}")
print("="*60)

# COMMAND ----------
# STEP 1: Collect API Data
collector = DatabricksAPICollector(
    workspace_url=config.workspace_url,
    token=config.token,
    lookback_days=lookback_days,
    page_limit=page_limit
)

print("\n[1/4] Collecting jobs inventory...")
jobs_payload = collector.list_jobs()

print("\n[2/4] Collecting run history...")
runs_payload = collector.list_runs(completed_only=False, expand_tasks=True)

print("\n[3/4] Enriching failed and slow runs...")
enriched_runs = collector.enrich_failed_and_slow_runs(runs_payload, max_enrichment=200)

# COMMAND ----------
# STEP 2: Write to Bronze
print("\n[4/4] Writing to bronze layer...")
bronze_writer = BronzeWriter(spark, workspace_name)
bronze_writer.write_bronze(jobs_payload, runs_payload, enriched_runs)

# COMMAND ----------
# STEP 3: Normalize to Silver
print("\n[5/7] Normalizing to silver layer...")
normalizer = SilverNormalizer(spark)

normalizer.normalize_jobs(jobs_payload)
normalizer.normalize_runs(runs_payload)
normalizer.normalize_tasks(enriched_runs)

# COMMAND ----------
# STEP 4: Build Gold Aggregations
print("\n[6/7] Building gold layer aggregations...")

spark.sql("""
CREATE OR REPLACE TABLE ops_gold.job_daily_summary AS
SELECT
    CAST(start_ts AS DATE) AS run_date,
    job_id,
    MAX(j.job_name) AS job_name,
    COUNT(*) AS total_runs,
    SUM(CASE WHEN result_state = 'SUCCESS' THEN 1 ELSE 0 END) AS success_runs,
    SUM(CASE WHEN result_state = 'FAILED' THEN 1 ELSE 0 END) AS failed_runs,
    ROUND(AVG(runtime_min), 2) AS avg_runtime_min,
    ROUND(MAX(runtime_min), 2) AS max_runtime_min,
    percentile_approx(runtime_min, 0.95) AS p95_runtime_min,
    ROUND(SUM(runtime_min) / 60, 2) AS total_duration_hours,
    ROUND(AVG(COALESCE(queue_duration_min, 0)), 2) AS avg_queue_duration_min,
    CURRENT_TIMESTAMP() AS last_updated
FROM ops_silver.job_runs r
LEFT JOIN ops_silver.jobs_master j ON r.job_id = j.job_id
WHERE start_ts IS NOT NULL
GROUP BY CAST(start_ts AS DATE), job_id
""")

print("✓ Gold aggregations complete")

# COMMAND ----------
# STEP 5: Validation and Summary
print("\n[7/7] Collection Summary:")
print("="*60)

summary = spark.sql("""
SELECT 
    'Jobs' AS entity,
    COUNT(*) AS count
FROM ops_silver.jobs_master
UNION ALL
SELECT 
    'Runs' AS entity,
    COUNT(*) AS count
FROM ops_silver.job_runs
UNION ALL
SELECT 
    'Tasks' AS entity,
    COUNT(*) AS count
FROM ops_silver.job_run_tasks
UNION ALL
SELECT
    'Failed Runs' AS entity,
    COUNT(*) AS count
FROM ops_silver.job_runs
WHERE result_state = 'FAILED'
ORDER BY entity
""")

display(summary)

print("="*60)
print("✓ TELEMETRY COLLECTION COMPLETE")
print("="*60)