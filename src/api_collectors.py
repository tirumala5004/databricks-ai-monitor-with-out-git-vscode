"""Databricks workspace telemetry collectors and Delta writers."""
from __future__ import annotations

import json
import time
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, Iterable, List, Optional

import requests
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F, types as T


class DatabricksAPICollector:
    """Collects workflow, run, cluster, permission, and run-output telemetry."""

    def __init__(self, workspace_url: str, token: str, lookback_days: int = 30, page_limit: int = 100):
        if not workspace_url or not token:
            raise ValueError("workspace_url and token are required")
        self.workspace_url = workspace_url.rstrip("/")
        self.token = token
        self.lookback_days = lookback_days
        self.page_limit = page_limit
        self.headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}

    def _api_get(self, path: str, params: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        url = f"{self.workspace_url}{path}"
        for attempt in range(3):
            try:
                response = requests.get(url, headers=self.headers, params=params, timeout=60)
                if not response.ok:
                    raise requests.exceptions.HTTPError(
                        f"{response.status_code} {response.reason}: {response.text}",
                        response=response,
                    )
                return response.json()
            except requests.exceptions.RequestException as exc:
                if attempt == 2:
                    raise RuntimeError(f"GET {path} failed after 3 attempts: {exc}") from exc
                time.sleep(2**attempt)
        return {}

    def _epoch_ms_days_ago(self) -> int:
        dt = datetime.now(timezone.utc) - timedelta(days=self.lookback_days)
        return int(dt.timestamp() * 1000)

    def list_jobs(self) -> List[Dict[str, Any]]:
        jobs: List[Dict[str, Any]] = []
        page_token = None
        while True:
            params = {"limit": self.page_limit}
            if page_token:
                params["page_token"] = page_token
            payload = self._api_get("/api/2.2/jobs/list", params)
            jobs.extend(payload.get("jobs", []))
            page_token = payload.get("next_page_token")
            if not page_token:
                return jobs

    def list_runs(self, completed_only: bool = False, expand_tasks: bool = True) -> List[Dict[str, Any]]:
        runs: List[Dict[str, Any]] = []
        page_token = None
        while True:
            run_page_limit = min(self.page_limit, 25) if expand_tasks else self.page_limit
            params = {
                "limit": run_page_limit,
                "start_time_from": self._epoch_ms_days_ago(),
                "expand_tasks": str(expand_tasks).lower(),
                "completed_only": str(completed_only).lower(),
            }
            if page_token:
                params["page_token"] = page_token
            payload = self._api_get("/api/2.2/jobs/runs/list", params)
            runs.extend(payload.get("runs", []))
            page_token = payload.get("next_page_token")
            if not page_token:
                return runs

    def list_clusters(self) -> List[Dict[str, Any]]:
        return self._api_get("/api/2.0/clusters/list").get("clusters", [])

    def get_job_permissions(self, job_id: int) -> Dict[str, Any]:
        return self._api_get(f"/api/2.0/permissions/jobs/{job_id}")

    def get_run(self, run_id: int) -> Dict[str, Any]:
        return self._api_get("/api/2.2/jobs/runs/get", {"run_id": run_id})

    def get_run_output(self, run_id: int) -> Dict[str, Any]:
        return self._api_get("/api/2.2/jobs/runs/get-output", {"run_id": run_id})

    def enrich_runs(self, runs: List[Dict[str, Any]], max_enrichment: int) -> List[Dict[str, Any]]:
        candidates = [
            r for r in runs
            if r.get("state", {}).get("result_state") == "FAILED"
            or ((r.get("run_duration") or 0) / 1000) > 3600
            or r.get("tasks")
        ][:max_enrichment]
        enriched: List[Dict[str, Any]] = []
        for run in candidates:
            try:
                enriched.append(self.get_run(int(run["run_id"])))
            except Exception as exc:
                print(f"Warning: failed to enrich run {run.get('run_id')}: {exc}")
        return enriched

    def collect_permissions(self, jobs: Iterable[Dict[str, Any]]) -> List[Dict[str, Any]]:
        permissions: List[Dict[str, Any]] = []
        for job in jobs:
            job_id = job.get("job_id")
            if job_id is None:
                continue
            try:
                payload = self.get_job_permissions(int(job_id))
                payload["job_id"] = job_id
                permissions.append(payload)
            except Exception as exc:
                print(f"Warning: failed to collect permissions for job {job_id}: {exc}")
        return permissions

    def collect_run_outputs(self, runs: Iterable[Dict[str, Any]], max_outputs: int) -> List[Dict[str, Any]]:
        outputs: List[Dict[str, Any]] = []
        failed_runs = [r for r in runs if r.get("state", {}).get("result_state") == "FAILED"][:max_outputs]
        for run in failed_runs:
            run_id = run.get("run_id")
            try:
                payload = self.get_run_output(int(run_id))
                payload["run_id"] = run_id
                payload["job_id"] = run.get("job_id")
                outputs.append(payload)
            except Exception as exc:
                outputs.append({"run_id": run_id, "job_id": run.get("job_id"), "collection_error": str(exc)})
        return outputs


class BronzeWriter:
    """Persists raw API payloads to a bronze Delta table."""

    def __init__(self, spark: SparkSession, workspace_name: str, bronze_schema: str = "ops_bronze"):
        self.spark = spark
        self.workspace_name = workspace_name
        self.bronze_schema = bronze_schema
        self.batch_id = str(uuid.uuid4())

    def _to_rows(self, records: List[Dict[str, Any]], entity_type: str, id_key: str) -> List[tuple]:
        now = datetime.now(timezone.utc)
        ingest_date = now.date()
        return [
            (
                now,
                ingest_date,
                self.workspace_name,
                entity_type,
                str(record.get(id_key)) if record.get(id_key) is not None else None,
                json.dumps(record, default=str),
                self.batch_id,
            )
            for record in records
        ]

    def write_bronze(self, payloads: Dict[str, List[Dict[str, Any]]]) -> None:
        schema = T.StructType([
            T.StructField("ingest_ts", T.TimestampType(), False),
            T.StructField("ingest_date", T.DateType(), False),
            T.StructField("workspace_name", T.StringType(), False),
            T.StructField("entity_type", T.StringType(), False),
            T.StructField("entity_id", T.StringType(), True),
            T.StructField("payload_json", T.StringType(), False),
            T.StructField("extraction_batch_id", T.StringType(), False),
        ])
        rows: List[tuple] = []
        id_keys = {
            "job": "job_id",
            "run": "run_id",
            "run_detail": "run_id",
            "run_output": "run_id",
            "cluster": "cluster_id",
            "job_permission": "job_id",
        }
        for entity_type, records in payloads.items():
            rows.extend(self._to_rows(records, entity_type, id_keys[entity_type]))
        if not rows:
            print("No bronze rows to write")
            return
        self.spark.createDataFrame(rows, schema).write.format("delta").mode("append").saveAsTable(
            f"{self.bronze_schema}.jobs_api_raw"
        )


class SilverNormalizer:
    """Normalizes API payloads into durable silver tables."""

    def __init__(self, spark: SparkSession, workspace_name: str, silver_schema: str = "ops_silver"):
        self.spark = spark
        self.workspace_name = workspace_name
        self.silver_schema = silver_schema

    def _merge(self, df: DataFrame, table: str, condition: str) -> None:
        view_name = f"stg_{table.split('.')[-1]}_{uuid.uuid4().hex}"
        df.createOrReplaceTempView(view_name)
        self.spark.sql(f"""
            MERGE INTO {table} AS target
            USING {view_name} AS source
            ON {condition}
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
        """)
        self.spark.catalog.dropTempView(view_name)

    def normalize_jobs(self, jobs: List[Dict[str, Any]]) -> None:
        if not jobs:
            return
        rows = []
        for job in jobs:
            settings = job.get("settings") or {}
            rows.append((
                self.workspace_name,
                int(job["job_id"]) if job.get("job_id") is not None else None,
                settings.get("name"),
                job.get("creator_user_name"),
                settings.get("max_concurrent_runs"),
                json.dumps(settings.get("schedule"), default=str) if settings.get("schedule") is not None else None,
                len(settings.get("tasks") or []),
                settings.get("timeout_seconds"),
                settings.get("tags") or {},
                settings.get("format"),
                datetime.now(timezone.utc),
            ))
        schema = (
            "workspace_name string, job_id long, job_name string, creator string, "
            "max_concurrent_runs int, schedule_json string, task_count int, timeout_seconds int, "
            "tags map<string,string>, format string, ingest_ts timestamp"
        )
        out = self.spark.createDataFrame(rows, schema=schema)
        self._merge(out, f"{self.silver_schema}.jobs_master", "target.workspace_name = source.workspace_name AND target.job_id = source.job_id")

    def normalize_runs(self, runs: List[Dict[str, Any]]) -> None:
        if not runs:
            return
        rows = []
        for run in runs:
            state = run.get("state") or {}
            start_time = run.get("start_time")
            end_time = run.get("end_time")
            duration_seconds = (run.get("run_duration") or 0) / 1000 if run.get("run_duration") is not None else None
            start_ts = datetime.fromtimestamp(start_time / 1000, tz=timezone.utc) if start_time else None
            end_ts = datetime.fromtimestamp(end_time / 1000, tz=timezone.utc) if end_time else None
            rows.append((
                self.workspace_name,
                int(run["run_id"]) if run.get("run_id") is not None else None,
                int(run["job_id"]) if run.get("job_id") is not None else None,
                run.get("run_name"),
                run.get("trigger"),
                start_time,
                end_time,
                duration_seconds,
                state.get("life_cycle_state"),
                state.get("result_state"),
                state.get("state_message"),
                run.get("run_page_url"),
                len(run.get("tasks") or []),
                run.get("attempt_number"),
                datetime.now(timezone.utc),
                start_ts,
                end_ts,
                start_ts.date() if start_ts else None,
                duration_seconds / 60 if duration_seconds is not None else None,
                None,
            ))
        schema = (
            "workspace_name string, run_id long, job_id long, run_name string, trigger string, "
            "start_time long, end_time long, duration_seconds double, life_cycle_state string, "
            "result_state string, state_message string, run_page_url string, num_tasks int, "
            "attempt_number int, ingest_ts timestamp, start_ts timestamp, end_ts timestamp, "
            "start_date date, runtime_min double, queue_duration_min double"
        )
        out = self.spark.createDataFrame(rows, schema=schema)
        self._merge(out, f"{self.silver_schema}.job_runs", "target.workspace_name = source.workspace_name AND target.run_id = source.run_id")

    def normalize_tasks(self, enriched_runs: List[Dict[str, Any]]) -> None:
        if not enriched_runs:
            return
        rows = []
        for run in enriched_runs:
            run_id = int(run["run_id"]) if run.get("run_id") is not None else None
            for task in run.get("tasks") or []:
                state = task.get("state") or {}
                start_time = task.get("start_time")
                end_time = task.get("end_time")
                rows.append((
                    self.workspace_name,
                    run_id,
                    task.get("task_key"),
                    int(task["run_id"]) if task.get("run_id") is not None else None,
                    task.get("task_type"),
                    task.get("notebook_task") is not None,
                    task.get("spark_python_task") is not None,
                    state.get("life_cycle_state"),
                    state.get("result_state"),
                    state.get("state_message"),
                    start_time,
                    end_time,
                    task.get("attempt_number"),
                    json.dumps(task.get("cluster_instance"), default=str) if task.get("cluster_instance") is not None else None,
                    datetime.now(timezone.utc),
                    ((end_time - start_time) / 1000) if start_time and end_time else None,
                ))
        if not rows:
            return
        schema = (
            "workspace_name string, run_id long, task_key string, task_run_id long, task_type string, "
            "is_notebook_task boolean, is_python_task boolean, life_cycle_state string, result_state string, "
            "state_message string, start_time long, end_time long, attempt_number int, cluster_instance string, "
            "ingest_ts timestamp, duration_seconds double"
        )
        out = self.spark.createDataFrame(rows, schema=schema)
        self._merge(out, f"{self.silver_schema}.job_run_tasks", "target.workspace_name = source.workspace_name AND target.run_id = source.run_id AND target.task_key = source.task_key")

    def normalize_clusters(self, clusters: List[Dict[str, Any]]) -> None:
        if not clusters:
            return
        rows = [(
            self.workspace_name,
            c.get("cluster_id"),
            c.get("cluster_name"),
            c.get("state"),
            c.get("spark_version"),
            c.get("node_type_id"),
            c.get("driver_node_type_id"),
            c.get("num_workers"),
            json.dumps(c, default=str),
            datetime.now(timezone.utc),
        ) for c in clusters]
        schema = (
            "workspace_name string, cluster_id string, cluster_name string, cluster_state string, "
            "spark_version string, node_type_id string, driver_node_type_id string, num_workers int, "
            "cluster_json string, ingest_ts timestamp"
        )
        out = self.spark.createDataFrame(rows, schema=schema)
        self._merge(out, f"{self.silver_schema}.clusters", "target.workspace_name = source.workspace_name AND target.cluster_id = source.cluster_id")

    def normalize_permissions(self, permissions: List[Dict[str, Any]]) -> None:
        if not permissions:
            return
        rows = []
        for item in permissions:
            job_id = int(item["job_id"]) if item.get("job_id") is not None else None
            for acl in item.get("access_control_list") or []:
                principal = acl.get("user_name") or acl.get("group_name") or acl.get("service_principal_name")
                if principal:
                    rows.append((self.workspace_name, job_id, principal, json.dumps(acl.get("all_permissions"), default=str), datetime.now(timezone.utc)))
        if not rows:
            return
        schema = "workspace_name string, job_id long, principal string, permissions_json string, ingest_ts timestamp"
        out = self.spark.createDataFrame(rows, schema=schema)
        self._merge(out, f"{self.silver_schema}.job_permissions", "target.workspace_name = source.workspace_name AND target.job_id = source.job_id AND target.principal = source.principal")

    def normalize_run_outputs(self, outputs: List[Dict[str, Any]]) -> None:
        if not outputs:
            return
        rows = [
            (
                self.workspace_name,
                int(item["run_id"]) if item.get("run_id") is not None else None,
                int(item["job_id"]) if item.get("job_id") is not None else None,
                item.get("error"),
                item.get("error_trace"),
                item.get("notebook_output", {}).get("result"),
                item.get("collection_error"),
                datetime.now(timezone.utc),
            )
            for item in outputs
        ]
        schema = "workspace_name string, run_id long, job_id long, error string, error_trace string, notebook_result string, collection_error string, ingest_ts timestamp"
        out = self.spark.createDataFrame(rows, schema=schema)
        self._merge(out, f"{self.silver_schema}.run_outputs", "target.workspace_name = source.workspace_name AND target.run_id = source.run_id")
