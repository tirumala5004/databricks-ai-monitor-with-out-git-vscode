# Databricks notebook source
"""
Failure Injection - Simulates controlled failure for self-heal testing
First run fails intentionally, repair/rerun should succeed
"""

from pyspark.sql import SparkSession
import os

# COMMAND ----------
spark = SparkSession.builder.getOrCreate()

# COMMAND ----------
# Check for failure flag
flag_path = "/dbfs/tmp/workflow_monitor_fail_once.flag"

if not os.path.exists(flag_path):
    print("🎯 Injecting controlled failure...")
    
    # Create flag
    os.makedirs(os.path.dirname(flag_path), exist_ok=True)
    with open(flag_path, "w") as f:
        f.write(f"first-failure-{datetime.utcnow().isoformat()}")
    
    # Simulate transient cluster issue
    raise Exception("Simulated transient cluster startup failure for self-healing test")

# COMMAND ----------
# If we reach here, it's a recovery run
print("✓ Recovery run - failure flag exists")

# Write success marker
recovery_data = [{
    "status": "recovered",
    "test_name": "failure_injection",
    "created_at": datetime.utcnow()
}]

df = spark.createDataFrame(recovery_data)
df.write.mode("append").saveAsTable("monitoring.canary_output")

# COMMAND ----------
# Clean up flag for next test
os.remove(flag_path)
print("✓ Failure injection test completed - cleaned up flag")

# COMMAND ----------
dbutils.notebook.exit(json.dumps({
    "status": "recovered",
    "message": "Self-healing successful"
}))