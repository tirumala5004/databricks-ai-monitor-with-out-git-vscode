"""
Post-Deployment Validation
Verifies successful deployment and data freshness
"""
import argparse
import sys
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.jobs import RunResultState
from pyspark.sql import SparkSession
from datetime import datetime, timedelta


def validate_job_run(run_id: int) -> bool:
    """Verify job run completed successfully"""
    w = WorkspaceClient()
    run = w.jobs.get_run(run_id=run_id)
    
    if str(run.state.result_state) != "RunResultState.SUCCESS":
        print(f"✗ Run {run_id} did not succeed: {run.state.result_state}")
        return False
    
    print(f"✓ Run {run_id} completed successfully")
    return True


def validate_canary_output() -> bool:
    """Verify canary data was written"""
    spark = SparkSession.builder.getOrCreate()
    
    result = spark.sql("""
        SELECT 
            COUNT(*) AS row_count,
            MAX(created_at) AS latest_ts
        FROM monitoring.canary_output
        WHERE created_at >= CURRENT_TIMESTAMP() - INTERVAL 1 HOUR
    """).collect()[0]
    
    if result['row_count'] < 1:
        print(f"✗ No canary records found in last hour")
        return False
    
    if result['latest_ts'] is None:
        print(f"✗ Canary timestamp is NULL")
        return False
    
    print(f"✓ Canary validation passed:")
    print(f"    Records in last hour: {result['row_count']}")
    print(f"    Latest timestamp: {result['latest_ts']}")
    
    return True


def validate_telemetry_freshness() -> bool:
    """Verify telemetry tables have recent data"""
    spark = SparkSession.builder.getOrCreate()
    
    checks = {
        "jobs_master": "ops_silver.jobs_master",
        "job_runs": "ops_silver.job_runs",
        "job_run_tasks": "ops_silver.job_run_tasks"
    }
    
    all_passed = True
    
    for name, table in checks.items():
        result = spark.sql(f"""
            SELECT 
                COUNT(*) AS total_rows,
                MAX(ingest_ts) AS latest_ingest
            FROM {table}
        """).collect()[0]
        
        if result['total_rows'] == 0:
            print(f"✗ {name}: No data found")
            all_passed = False
            continue
        
        latest = result['latest_ingest']
        age_hours = (datetime.now() - latest).total_seconds() / 3600 if latest else 999
        
        if age_hours > 2:
            print(f"⚠ {name}: Data is {age_hours:.1f} hours old")
            all_passed = False
        else:
            print(f"✓ {name}: {result['total_rows']} rows, latest {latest}")
    
    return all_passed


def validate_monitoring_tables() -> bool:
    """Verify monitoring control tables exist"""
    spark = SparkSession.builder.getOrCreate()
    
    required_tables = [
        "monitoring.job_sla",
        "monitoring.run_actions",
        "monitoring.rca_findings",
        "monitoring.circuit_breaker",
        "monitoring.canary_output"
    ]
    
    all_exist = True
    
    for table in required_tables:
        try:
            spark.sql(f"SELECT 1 FROM {table} LIMIT 1")
            print(f"✓ {table} exists")
        except Exception as e:
            print(f"✗ {table} missing or inaccessible: {e}")
            all_exist = False
    
    return all_exist


def main():
    parser = argparse.ArgumentParser(description='Post-deployment validation')
    parser.add_argument('--run-id', type=int, help='Canary job run ID to validate')
    parser.add_argument('--skip-run-check', action='store_true', 
                       help='Skip run validation (for initial setup)')
    
    args = parser.parse_args()
    
    print("="*70)
    print("POST-DEPLOYMENT VALIDATION")
    print("="*70)
    
    passed = []
    failed = []
    
    # Check 1: Monitoring tables
    print("\n[1/4] Validating monitoring tables...")
    if validate_monitoring_tables():
        passed.append("monitoring_tables")
    else:
        failed.append("monitoring_tables")
    
    # Check 2: Telemetry freshness
    print("\n[2/4] Validating telemetry freshness...")
    if validate_telemetry_freshness():
        passed.append("telemetry_freshness")
    else:
        failed.append("telemetry_freshness")
    
    # Check 3: Canary output
    print("\n[3/4] Validating canary output...")
    if validate_canary_output():
        passed.append("canary_output")
    else:
        failed.append("canary_output")
    
    # Check 4: Run status (if provided)
    if args.run_id and not args.skip_run_check:
        print(f"\n[4/4] Validating run {args.run_id}...")
        if validate_job_run(args.run_id):
            passed.append("job_run")
        else:
            failed.append("job_run")
    else:
        print("\n[4/4] Skipping run validation")
    
    # Summary
    print("\n" + "="*70)
    print("VALIDATION SUMMARY")
    print("="*70)
    print(f"✓ Passed: {len(passed)}")
    print(f"✗ Failed: {len(failed)}")
    
    if failed:
        print(f"\nFailed checks: {', '.join(failed)}")
        sys.exit(1)
    else:
        print("\n✓ ALL VALIDATION CHECKS PASSED")
        sys.exit(0)


if __name__ == "__main__":
    main()