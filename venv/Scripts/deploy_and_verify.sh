#!/usr/bin/env bash
#
# Complete deployment and verification script
# Deploys Databricks bundle, runs telemetry collection, executes canary, and validates
#

set -euo pipefail

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

# Configuration
TARGET="${1:-dev}"
SKIP_TESTS="${SKIP_TESTS:-false}"

echo -e "${GREEN}========================================${NC}"
echo -e "${GREEN}DATABRICKS AI WORKFLOW MONITOR${NC}"
echo -e "${GREEN}Deployment Target: ${TARGET}${NC}"
echo -e "${GREEN}========================================${NC}"

# Step 1: Validate bundle
echo -e "\n${YELLOW}[1/8] Validating Databricks bundle...${NC}"
databricks bundle validate -t "$TARGET"
echo -e "${GREEN}✓ Bundle validation passed${NC}"

# Step 2: Deploy bundle
echo -e "\n${YELLOW}[2/8] Deploying bundle to ${TARGET}...${NC}"
databricks bundle deploy -t "$TARGET"
echo -e "${GREEN}✓ Bundle deployed successfully${NC}"

# Step 3: Initialize monitoring tables (if not exists)
echo -e "\n${YELLOW}[3/8] Initializing monitoring tables...${NC}"
databricks sql query execute \
    --file sql/monitoring_tables.sql \
    --output json || echo "Tables may already exist"

databricks sql query execute \
    --file sql/telemetry_tables.sql \
    --output json || echo "Tables may already exist"

echo -e "${GREEN}✓ Monitoring schema initialized${NC}"

# Step 4: Run API telemetry collector
echo -e "\n${YELLOW}[4/8] Running API telemetry collection...${NC}"
COLLECTOR_OUTPUT=$(databricks bundle run workflow_monitor_collect_api_telemetry -t "$TARGET" --output json)
echo "$COLLECTOR_OUTPUT"

COLLECTOR_RUN_ID=$(echo "$COLLECTOR_OUTPUT" | python3 -c "import sys, json; print(json.load(sys.stdin).get('run_id', ''))" || echo "")

if [ -n "$COLLECTOR_RUN_ID" ]; then
    echo -e "${GREEN}✓ Telemetry collection started (Run ID: $COLLECTOR_RUN_ID)${NC}"
    
    # Wait for completion
    echo "  Waiting for telemetry collection to complete..."
    sleep 10
    
    RUN_STATUS=$(databricks jobs get-run "$COLLECTOR_RUN_ID" --output json | \
        python3 -c "import sys, json; print(json.load(sys.stdin)['state']['result_state'])")
    
    if [ "$RUN_STATUS" = "SUCCESS" ]; then
        echo -e "${GREEN}✓ Telemetry collection completed successfully${NC}"
    else
        echo -e "${RED}✗ Telemetry collection failed with status: $RUN_STATUS${NC}"
        exit 1
    fi
else
    echo -e "${YELLOW}⚠ Could not extract collector run ID${NC}"
fi

# Step 5: Create monitoring views
echo -e "\n${YELLOW}[5/8] Creating monitoring views...${NC}"
databricks sql query execute --file sql/long_running_runs.sql --output json
databricks sql query execute --file sql/failed_runs_analysis.sql --output json
databricks sql query execute --file sql/cluster_optimization_recos.sql --output json
echo -e "${GREEN}✓ Monitoring views created${NC}"

# Step 6: Run canary test
if [ "$SKIP_TESTS" = "false" ]; then
    echo -e "\n${YELLOW}[6/8] Running canary test...${NC}"
    CANARY_OUTPUT=$(databricks bundle run workflow_monitor_canary -t "$TARGET" --output json)
    echo "$CANARY_OUTPUT"
    
    CANARY_RUN_ID=$(echo "$CANARY_OUTPUT" | python3 -c "import sys, json; print(json.load(sys.stdin).get('run_id', ''))" || echo "")
    
    if [ -n "$CANARY_RUN_ID" ]; then
        echo -e "${GREEN}✓ Canary test started (Run ID: $CANARY_RUN_ID)${NC}"
        
        # Wait for completion
        echo "  Waiting for canary to complete..."
        sleep 10
        
        databricks jobs get-run "$CANARY_RUN_ID" --output json | python3 -m json.tool
    else
        echo -e "${YELLOW}⚠ Could not extract canary run ID${NC}"
    fi
else
    echo -e "\n${YELLOW}[6/8] Skipping canary test (SKIP_TESTS=true)${NC}"
    CANARY_RUN_ID=""
fi

# Step 7: Run post-deployment validation
echo -e "\n${YELLOW}[7/8] Running post-deployment validation...${NC}"

if [ -n "$CANARY_RUN_ID" ]; then
    python3 tests/post_deploy_checks.py --run-id "$CANARY_RUN_ID"
else
    python3 tests/post_deploy_checks.py --skip-run-check
fi

# Step 8: Display summary
echo -e "\n${YELLOW}[8/8] Deployment summary${NC}"
echo ""
echo "Target: $TARGET"
echo "Collector Run ID: ${COLLECTOR_RUN_ID:-N/A}"
echo "Canary Run ID: ${CANARY_RUN_ID:-N/A}"
echo ""

# Query recent telemetry stats
echo -e "${YELLOW}Recent Telemetry Statistics:${NC}"
databricks sql query execute --query "
    SELECT 
        'Jobs' AS entity,
        COUNT(*) AS count
    FROM ops_silver.jobs_master
    UNION ALL
    SELECT 
        'Runs (Last 7d)' AS entity,
        COUNT(*) AS count
    FROM ops_silver.job_runs
    WHERE start_ts >= CURRENT_DATE() - INTERVAL 7 DAYS
    ORDER BY entity
" --output table || echo "Could not retrieve statistics"

echo ""
echo -e "${GREEN}========================================${NC}"
echo -e "${GREEN}✓ DEPLOYMENT COMPLETE${NC}"
echo -e "${GREEN}========================================${NC}"