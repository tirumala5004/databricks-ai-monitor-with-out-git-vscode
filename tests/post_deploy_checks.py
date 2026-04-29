"""Post-deployment validation for the Databricks workflow monitor."""
from __future__ import annotations

import argparse
import sys
from datetime import datetime, timezone

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.jobs import RunResultState
from pyspark.sql import SparkSession


def validate_job_run(run_id: int) -> bool:
    w = WorkspaceClient()
    run = w.jobs.get_run(run_id=run_id)
    result_state = run.state.result_state if run.state else None
    if result_state != RunResultState.SUCCESS and not str(result_state).endswith(".SUCCESS"):
        print(f"Run {run_id} did not succeed: {result_state}")
        return False
    print(f"Run {run_id} completed successfully")
    return True


def validate_canary_output(workspace_name: str) -> bool:
    spark = SparkSession.builder.getOrCreate()
    result = spark.sql(f"""
        SELECT COUNT(*) AS row_count, MAX(created_at) AS latest_ts
        FROM monitoring.canary_output
        WHERE workspace_name = '{workspace_name.replace("'", "''")}'
          AND created_at >= CURRENT_TIMESTAMP() - INTERVAL 1 HOUR
    """).collect()[0]
    if result["row_count"] < 1:
        print("No canary records found in the last hour")
        return False
    print(f"Canary validation passed: {result['row_count']} records, latest {result['latest_ts']}")
    return True


def validate_telemetry_freshness(workspace_name: str) -> bool:
    spark = SparkSession.builder.getOrCreate()
    checks = {
        "jobs_master": "ops_silver.jobs_master",
        "job_runs": "ops_silver.job_runs",
        "clusters": "ops_silver.clusters",
        "job_permissions": "ops_silver.job_permissions",
    }
    passed = True
    for name, table in checks.items():
        result = spark.sql(f"""
            SELECT COUNT(*) AS total_rows, MAX(ingest_ts) AS latest_ingest
            FROM {table}
            WHERE workspace_name = '{workspace_name.replace("'", "''")}'
        """).collect()[0]
        if result["total_rows"] == 0:
            print(f"{name}: no data found")
            passed = False
            continue
        latest = result["latest_ingest"]
        now = datetime.now(timezone.utc)
        if latest and latest.tzinfo is None:
            latest = latest.replace(tzinfo=timezone.utc)
        age_hours = (now - latest).total_seconds() / 3600 if latest else 999
        if age_hours > 2:
            print(f"{name}: data is {age_hours:.1f} hours old")
            passed = False
        else:
            print(f"{name}: {result['total_rows']} rows, latest {latest}")
    return passed


def validate_tables() -> bool:
    spark = SparkSession.builder.getOrCreate()
    required_tables = [
        "ops_bronze.jobs_api_raw",
        "ops_silver.jobs_master",
        "ops_silver.job_runs",
        "ops_silver.job_run_tasks",
        "ops_silver.clusters",
        "ops_silver.job_permissions",
        "ops_silver.run_outputs",
        "ops_gold.job_daily_summary",
        "monitoring.job_sla",
        "monitoring.run_actions",
        "monitoring.rca_findings",
        "monitoring.circuit_breaker",
        "monitoring.canary_output",
        "monitoring.cluster_cost_rates",
    ]
    all_exist = True
    for table in required_tables:
        try:
            spark.sql(f"SELECT 1 FROM {table} LIMIT 1").collect()
            print(f"{table} exists")
        except Exception as exc:
            print(f"{table} missing or inaccessible: {exc}")
            all_exist = False
    return all_exist


def main() -> None:
    parser = argparse.ArgumentParser(description="Post-deployment validation")
    parser.add_argument("--workspace-name", default="primary")
    parser.add_argument("--run-id", type=int)
    parser.add_argument("--skip-run-check", action="store_true")
    args = parser.parse_args()

    failed = []
    if not validate_tables():
        failed.append("tables")
    if not validate_telemetry_freshness(args.workspace_name):
        failed.append("telemetry_freshness")
    if not validate_canary_output(args.workspace_name):
        failed.append("canary_output")
    if args.run_id and not args.skip_run_check and not validate_job_run(args.run_id):
        failed.append("job_run")

    if failed:
        print(f"Failed checks: {', '.join(failed)}")
        sys.exit(1)
    print("All validation checks passed")


if __name__ == "__main__":
    main()
