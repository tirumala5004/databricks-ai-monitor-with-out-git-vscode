# Databricks notebook source
"""Canary job that writes a health marker into monitoring.canary_output."""

from datetime import datetime
import json
import socket
import uuid

from pyspark.sql import SparkSession

# COMMAND ----------
spark = SparkSession.builder.getOrCreate()
dbutils.widgets.text("workspace_name", "primary", "Workspace Name")
workspace_name = dbutils.widgets.get("workspace_name")

# COMMAND ----------
canary_data = [{
    "canary_id": str(uuid.uuid4()),
    "workspace_name": workspace_name,
    "status": "ok",
    "test_name": "end_to_end_pipeline",
    "environment": workspace_name,
    "created_at": datetime.utcnow(),
    "metadata": {
        "hostname": socket.gethostname(),
        "spark_version": spark.version,
        "test_type": "canary",
    },
}]

df = spark.createDataFrame(canary_data)
df.write.mode("append").saveAsTable("monitoring.canary_output")

result = spark.sql(f"""
    SELECT COUNT(*) AS total_canaries, MAX(created_at) AS latest_canary
    FROM monitoring.canary_output
    WHERE workspace_name = '{workspace_name.replace("'", "''")}'
      AND created_at >= CURRENT_TIMESTAMP() - INTERVAL 1 DAY
""").collect()[0]

print("Canary test completed successfully")
print(f"Total canaries in last day: {result['total_canaries']}")
print(f"Latest canary: {result['latest_canary']}")

dbutils.notebook.exit(json.dumps({
    "status": "success",
    "canaries_last_day": int(result["total_canaries"]),
    "timestamp": str(result["latest_canary"]),
}))
