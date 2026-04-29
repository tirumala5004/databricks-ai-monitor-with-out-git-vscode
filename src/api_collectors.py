"""
Databricks Jobs API telemetry collector
Extracts job definitions, run history, and task details without using system tables
"""
import requests
import time
import json
from datetime import datetime, timedelta, timezone
from typing import Dict, List, Optional, Any
from dataclasses import dataclass
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F, types as T

class DatabricksAPICollector:
    """Collects telemetry from Databricks Jobs API"""
    
    def __init__(self, workspace_url: str, token: str, lookback_days: int = 30, page_limit: int = 25):
        self.workspace_url = workspace_url.rstrip('/')
        self.token = token
        self.lookback_days = lookback_days
        self.page_limit = page_limit
        self.headers = {
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/json"
        }
        
    def _api_get(self, path: str, params: Optional[Dict] = None) -> Dict:
        """Execute GET request to Databricks API"""
        url = f"{self.workspace_url}{path}"
        max_retries = 3
        
        for attempt in range(max_retries):
            try:
                response = requests.get(
                    url, 
                    headers=self.headers, 
                    params=params, 
                    timeout=60
                )
                response.raise_for_status()
                return response.json()
            except requests.exceptions.RequestException as e:
                if attempt == max_retries - 1:
                    raise RuntimeError(f"API call failed after {max_retries} retries: {e}")
                time.sleep(2 ** attempt)  # Exponential backoff
                
    def _epoch_ms_days_ago(self, days: int) -> int:
        """Convert days ago to epoch milliseconds"""
        dt = datetime.now(timezone.utc) - timedelta(days=days)
        return int(dt.timestamp() * 1000)
    
    def list_jobs(self) -> List[Dict]:
        """Retrieve all job definitions with pagination"""
        jobs = []
        page_token = None
        
        print(f"Collecting jobs from workspace: {self.workspace_url}")
        
        while True:
            params = {"limit": self.page_limit}
            if page_token:
                params["page_token"] = page_token
                
            payload = self._api_get("/api/2.2/jobs/list", params=params)
            batch = payload.get("jobs", [])
            jobs.extend(batch)
            
            print(f"  Retrieved {len(batch)} jobs (total: {len(jobs)})")
            
            page_token = payload.get("next_page_token")
            if not page_token:
                break
                
        print(f"✓ Collected {len(jobs)} total jobs")
        return jobs
    
    def list_runs(self, completed_only: bool = False, expand_tasks: bool = True) -> List[Dict]:
        """Retrieve job run history with pagination"""
        runs = []
        page_token = None
        start_time_from = self._epoch_ms_days_ago(self.lookback_days)
        
        print(f"Collecting runs from last {self.lookback_days} days...")
        
        while True:
            params = {
                "limit": self.page_limit,
                "start_time_from": start_time_from,
                "expand_tasks": str(expand_tasks).lower(),
                "completed_only": str(completed_only).lower()
            }
            if page_token:
                params["page_token"] = page_token
                
            payload = self._api_get("/api/2.2/jobs/runs/list", params=params)
            batch = payload.get("runs", [])
            runs.extend(batch)
            
            print(f"  Retrieved {len(batch)} runs (total: {len(runs)})")
            
            page_token = payload.get("next_page_token")
            if not page_token:
                break
                
        print(f"✓ Collected {len(runs)} total runs")
        return runs
    
    def get_run(self, run_id: int) -> Dict:
        """Get detailed information for a specific run"""
        return self._api_get("/api/2.2/jobs/runs/get", params={"run_id": run_id})
    
    def get_run_output(self, run_id: int) -> Dict:
        """Get notebook output for a specific run (limited use)"""
        return self._api_get("/api/2.2/jobs/runs/get-output", params={"run_id": run_id})
    
    def enrich_failed_and_slow_runs(self, runs: List[Dict], max_enrichment: int = 200) -> List[Dict]:
        """Enrich failed or long-running runs with detailed information"""
        failed_or_slow = [
            r for r in runs
            if r.get("state", {}).get("result_state") == "FAILED"
            or ((r.get("run_duration") or 0) / 1000) > 3600  # > 1 hour
        ]
        
        to_enrich = failed_or_slow[:max_enrichment]
        print(f"Enriching {len(to_enrich)} failed/slow runs...")
        
        enriched = []
        for idx, run in enumerate(to_enrich, 1):
            try:
                detailed = self.get_run(run["run_id"])
                enriched.append(detailed)
                if idx % 10 == 0:
                    print(f"  Enriched {idx}/{len(to_enrich)} runs")
            except Exception as e:
                print(f"  Warning: Failed to enrich run {run['run_id']}: {e}")
                
        print(f"✓ Enriched {len(enriched)} runs")
        return enriched


class BronzeWriter:
    """Persists raw API payloads to bronze Delta tables"""
    
    def __init__(self, spark: SparkSession, workspace_name: str):
        self.spark = spark
        self.workspace_name = workspace_name
        
    def _to_bronze_rows(self, records: List[Dict], entity_type: str, id_key: str) -> List[tuple]:
        """Convert API records to bronze table rows"""
        now = datetime.now(timezone.utc)
        rows = []
        
        for record in records:
            entity_id = str(record.get(id_key)) if record.get(id_key) is not None else None
            rows.append((
                now,
                self.workspace_name,
                entity_type,
                entity_id,
                json.dumps(record)
            ))
            
        return rows
    
    def write_bronze(self, jobs: List[Dict], runs: List[Dict], enriched_runs: List[Dict]):
        """Write all collected data to bronze table"""
        bronze_schema = T.StructType([
            T.StructField("ingest_ts", T.TimestampType(), False),
            T.StructField("workspace_name", T.StringType(), False),
            T.StructField("entity_type", T.StringType(), False),
            T.StructField("entity_id", T.StringType(), True),
            T.StructField("payload_json", T.StringType(), False)
        ])
        
        bronze_rows = []
        bronze_rows += self._to_bronze_rows(jobs, "job", "job_id")
        bronze_rows += self._to_bronze_rows(runs, "run", "run_id")
        bronze_rows += self._to_bronze_rows(enriched_runs, "run_detail", "run_id")
        
        print(f"Writing {len(bronze_rows)} records to bronze...")
        
        bronze_df = self.spark.createDataFrame(bronze_rows, schema=bronze_schema)
        (bronze_df
         .write
         .format("delta")
         .mode("append")
         .saveAsTable("ops_bronze.jobs_api_raw"))
        
        print(f"✓ Bronze write complete: {len(bronze_rows)} records")


class SilverNormalizer:
    """Normalizes bronze JSON into silver Delta tables"""
    
    def __init__(self, spark: SparkSession):
        self.spark = spark
        
    def normalize_jobs(self, jobs: List[Dict]):
        """Create normalized jobs master table"""
        if not jobs:
            print("⚠ No jobs to normalize")
            return
            
        print(f"Normalizing {len(jobs)} jobs to silver.jobs_master...")
        
        jobs_df = self.spark.createDataFrame(jobs)
        jobs_silver = (
            jobs_df
            .select(
                F.col("job_id").cast("long"),
                F.col("settings.name").alias("job_name"),
                F.col("creator_user_name").alias("creator"),
                F.col("settings.max_concurrent_runs").cast("int").alias("max_concurrent_runs"),
                F.to_json(F.col("settings.schedule")).alias("schedule_json"),
                F.size(F.coalesce(F.col("settings.tasks"), F.array())).alias("task_count"),
                F.col("settings.timeout_seconds").cast("int").alias("timeout_seconds"),
                F.col("settings.tags").alias("tags"),
                F.col("settings.format").alias("format"),
                F.current_timestamp().alias("ingest_ts")
            )
        )
        
        (jobs_silver.write
         .format("delta")
         .mode("overwrite")
         .option("overwriteSchema", "true")
         .saveAsTable("ops_silver.jobs_master"))
        
        print(f"✓ Normalized {jobs_silver.count()} jobs")
        
    def normalize_runs(self, runs: List[Dict]):
        """Create normalized job runs table"""
        if not runs:
            print("⚠ No runs to normalize")
            return
            
        print(f"Normalizing {len(runs)} runs to silver.job_runs...")
        
        runs_df = self.spark.createDataFrame(runs)
        runs_silver = (
            runs_df
            .select(
                F.col("run_id").cast("long"),
                F.col("job_id").cast("long"),
                F.col("run_name"),
                F.col("trigger"),
                F.col("start_time").cast("long"),
                F.col("end_time").cast("long"),
                (F.col("run_duration") / 1000).cast("double").alias("duration_seconds"),
                F.col("state.life_cycle_state").alias("life_cycle_state"),
                F.col("state.result_state").alias("result_state"),
                F.col("state.state_message").alias("state_message"),
                F.col("run_page_url"),
                F.col("attempt_number").cast("int").alias("attempt_number"),
                F.current_timestamp().alias("ingest_ts")
            )
            .withColumn("start_ts", F.to_timestamp(F.col("start_time") / 1000))
            .withColumn("end_ts", F.to_timestamp(F.col("end_time") / 1000))
            .withColumn("runtime_min", F.col("duration_seconds") / 60)
            .withColumn("queue_duration_min", 
                       F.when(F.col("start_time").isNotNull() & F.col("end_time").isNotNull(),
                              (F.col("start_time") - F.col("end_time")) / 60000).otherwise(None))
        )
        
        (runs_silver.write
         .format("delta")
         .mode("overwrite")
         .option("overwriteSchema", "true")
         .saveAsTable("ops_silver.job_runs"))
        
        print(f"✓ Normalized {runs_silver.count()} runs")
        
    def normalize_tasks(self, enriched_runs: List[Dict]):
        """Create normalized job run tasks table"""
        if not enriched_runs:
            print("⚠ No enriched runs to normalize tasks")
            return
            
        print(f"Normalizing tasks from {len(enriched_runs)} enriched runs...")
        
        enriched_df = self.spark.createDataFrame(enriched_runs)
        tasks_silver = (
            enriched_df
            .select(
                F.col("run_id").cast("long"),
                F.explode_outer("tasks").alias("task")
            )
            .select(
                "run_id",
                F.col("task.task_key").alias("task_key"),
                F.col("task.run_id").cast("long").alias("task_run_id"),
                F.col("task.task_type").alias("task_type"),
                F.col("task.notebook_task").isNotNull().alias("is_notebook_task"),
                F.col("task.spark_python_task").isNotNull().alias("is_python_task"),
                F.col("task.state.life_cycle_state").alias("life_cycle_state"),
                F.col("task.state.result_state").alias("result_state"),
                F.col("task.state.state_message").alias("state_message"),
                F.col("task.start_time").cast("long").alias("start_time"),
                F.col("task.end_time").cast("long").alias("end_time"),
                F.col("task.attempt_number").cast("int").alias("attempt_number")
            )
            .withColumn("duration_seconds", 
                       (F.col("end_time") - F.col("start_time")) / 1000)
            .withColumn("ingest_ts", F.current_timestamp())
        )
        
        (tasks_silver.write
         .format("delta")
         .mode("overwrite")
         .option("overwriteSchema", "true")
         .saveAsTable("ops_silver.job_run_tasks"))
        
        print(f"✓ Normalized {tasks_silver.count()} tasks")