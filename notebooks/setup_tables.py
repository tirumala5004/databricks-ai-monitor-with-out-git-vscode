# Databricks notebook source
"""Create required monitor tables and SQL views."""

from pathlib import Path

from pyspark.sql import SparkSession

spark = SparkSession.builder.getOrCreate()

SQL_FILES = [
    "sql/telemetry_tables.sql",
    "sql/monitoring_tables.sql",
    "sql/failed_runs_analysis.sql",
    "sql/long_running_runs.sql",
    "sql/cluster_optimization_recos.sql",
    "sql/cost_estimates.sql",
]

RESET_OBJECTS = [
    "monitoring.job_cost_estimates",
    "monitoring.cluster_optimization_recos",
    "monitoring.long_running_runs",
    "monitoring.failed_runs_analysis",
    "ops_gold.job_daily_summary",
    "ops_silver.run_outputs",
    "ops_silver.job_permissions",
    "ops_silver.clusters",
    "ops_silver.job_run_tasks",
    "ops_silver.job_runs",
    "ops_silver.jobs_master",
    "ops_bronze.jobs_api_raw",
    "monitoring.cluster_cost_rates",
    "monitoring.canary_output",
    "monitoring.circuit_breaker",
    "monitoring.rca_findings",
    "monitoring.run_actions",
    "monitoring.job_sla",
]


def split_sql(script: str) -> list[str]:
    statements: list[str] = []
    current: list[str] = []
    for line in script.splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("--"):
            continue
        current.append(line)
        if stripped.endswith(";"):
            statements.append("\n".join(current).rstrip(";"))
            current = []
    if current:
        statements.append("\n".join(current))
    return statements


def find_project_root() -> Path:
    candidates = [
        Path.cwd(),
        Path.cwd().parent,
        Path("/Workspace/Users/tirumalav43@gmail.com/.bundle/databricks-ai-workflow-monitor/default/files"),
    ]
    for candidate in candidates:
        if (candidate / "sql" / "telemetry_tables.sql").exists():
            return candidate
    raise FileNotFoundError("Could not locate project SQL files")


root = find_project_root()
for object_name in RESET_OBJECTS:
    try:
        spark.sql(f"DROP VIEW IF EXISTS {object_name}")
    except Exception as exc:
        if "DROP_COMMAND_TYPE_MISMATCH" not in str(exc):
            raise
    try:
        spark.sql(f"DROP TABLE IF EXISTS {object_name}")
    except Exception as exc:
        if "DROP_COMMAND_TYPE_MISMATCH" not in str(exc):
            raise

for sql_file in SQL_FILES:
    path = root / sql_file
    print(f"Executing {path}")
    for statement in split_sql(path.read_text(encoding="utf-8")):
        spark.sql(statement)

print("Monitor tables and views are ready")
