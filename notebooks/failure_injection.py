# Databricks notebook source
"""Failure injection job for validating repair/rerun automation."""

from datetime import datetime
import json
import os
import uuid

from pyspark.sql import SparkSession

# COMMAND ----------
spark = SparkSession.builder.getOrCreate()
dbutils.widgets.text("workspace_name", "primary", "Workspace Name")
workspace_name = dbutils.widgets.get("workspace_name")

# COMMAND ----------
flag_path = f"/dbfs/tmp/workflow_monitor_fail_once_{workspace_name}.flag"

if not os.path.exists(flag_path):
    print("Injecting controlled transient failure")
    os.makedirs(os.path.dirname(flag_path), exist_ok=True)
    with open(flag_path, "w", encoding="utf-8") as handle:
        handle.write(f"first-failure-{datetime.utcnow().isoformat()}")
    raise Exception("Simulated transient cluster startup failure for self-healing test")

print("Recovery run detected")
recovery_data = [{
    "canary_id": str(uuid.uuid4()),
    "workspace_name": workspace_name,
    "status": "recovered",
    "test_name": "failure_injection",
    "environment": workspace_name,
    "created_at": datetime.utcnow(),
    "metadata": {"test_type": "failure_injection"},
}]

spark.createDataFrame(recovery_data).write.mode("append").saveAsTable("monitoring.canary_output")
os.remove(flag_path)

dbutils.notebook.exit(json.dumps({
    "status": "recovered",
    "message": "Self-healing validation succeeded",
}))
