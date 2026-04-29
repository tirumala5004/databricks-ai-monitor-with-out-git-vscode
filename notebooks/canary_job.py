# Databricks notebook source
"""
Canary Job - Validates monitoring system health
Writes test record to verify end-to-end pipeline
"""

from pyspark.sql import SparkSession
from datetime import datetime
import socket

# COMMAND ----------
spark = SparkSession.builder.getOrCreate()

# COMMAND ----------
# Generate canary test data
canary_data = [{
    "status": "ok",
    "test_name": "end_to_end_pipeline",
    "environment": dbutils.widgets.get("environment") if dbutils.widgets.get("environment", None) else "unknown",
    "created_at": datetime.utcnow(),
    "metadata": {
        "hostname": socket.gethostname(),
        "spark_version": spark.version,
        "test_type": "canary"
    }
}]

# COMMAND ----------
# Write to monitoring table
df = spark.createDataFrame(canary_data)
df.write.mode("append").saveAsTable("monitoring.canary_output")

# COMMAND ----------
# Validate write
result = spark.sql("""
    SELECT COUNT(*) as total_canaries,
           MAX(created_at) as latest_canary
    FROM monitoring.canary_output
    WHERE DATE(created_at) = CURRENT_DATE()
""").collect()[0]

print(f"✓ Canary test completed successfully")
print(f"  Total canaries today: {result['total_canaries']}")
print(f"  Latest canary: {result['latest_canary']}")

# COMMAND ----------
# Return success signal
dbutils.notebook.exit(json.dumps({
    "status": "success",
    "canaries_today": int(result['total_canaries']),
    "timestamp": str(result['latest_canary'])
}))