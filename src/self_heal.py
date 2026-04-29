"""
Self-Healing Controller
Executes safe remediation actions based on failure classification
"""
import argparse
import json
from datetime import datetime, timezone
from typing import Optional, Dict, Any

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.jobs import RunResultState
from pyspark.sql import SparkSession

from ai_rca import analyze_failure, EvidenceBundle, AIRCAConfig, RCAResult, RecommendedAction
from config import SelfHealConfig


class CircuitBreakerTripped(Exception):
    """Raised when circuit breaker prevents auto-healing"""
    pass


class SelfHealController:
    """Orchestrates self-healing operations with safety controls"""
    
    def __init__(self, dry_run: bool = True):
        self.w = WorkspaceClient()
        self.spark = SparkSession.builder.getOrCreate()
        self.dry_run = dry_run
        self.config = SelfHealConfig(dry_run=dry_run)
        
    def check_circuit_breaker(self, job_id: str) -> None:
        """Verify circuit breaker allows automation for this job"""
        result = self.spark.sql(f"""
            SELECT 
                automation_disabled,
                consecutive_failures,
                disabled_reason
            FROM monitoring.circuit_breaker
            WHERE job_id = '{job_id}'
        """).collect()
        
        if result and result[0]['automation_disabled']:
            raise CircuitBreakerTripped(
                f"Circuit breaker open for job {job_id}: {result[0]['disabled_reason']}"
            )
    
    def check_repair_limit(self, job_id: str) -> int:
        """Count recent auto-repairs for this job"""
        result = self.spark.sql(f"""
            SELECT COUNT(*) as repair_count
            FROM monitoring.run_actions
            WHERE job_id = '{job_id}'
              AND action IN ('REPAIR_RUN', 'RERUN')
              AND action_time >= CURRENT_TIMESTAMP() - INTERVAL 24 HOURS
        """).collect()
        
        return result[0]['repair_count'] if result else 0
    
    def get_job_config(self, job_id: str) -> Dict[str, Any]:
        """Retrieve job configuration from monitoring.job_sla"""
        result = self.spark.sql(f"""
            SELECT 
                is_idempotent,
                auto_heal_enabled,
                max_auto_repairs,
                owner,
                business_criticality
            FROM monitoring.job_sla
            WHERE job_id = '{job_id}'
        """).collect()
        
        if not result:
            return {
                'is_idempotent': False,
                'auto_heal_enabled': False,
                'max_auto_repairs': 0,
                'owner': 'unknown',
                'business_criticality': 'UNKNOWN'
            }
        
        return result[0].asDict()
    
    def log_action(self, run_id: str, job_id: str, action: str, 
                   reason: str, status: str = 'PENDING', error: Optional[str] = None) -> None:
        """Persist action to audit table"""
        self.spark.sql(f"""
            INSERT INTO monitoring.run_actions 
            (run_id, job_id, action, action_time, reason, status, error_message)
            VALUES (
                '{run_id}',
                '{job_id}',
                '{action}',
                CURRENT_TIMESTAMP(),
                '{reason.replace("'", "''")}',
                '{status}',
                {f"'{error.replace("'", "''")}'" if error else 'NULL'}
            )
        """)
    
    def persist_rca(self, run_id: str, job_id: str, rca: RCAResult) -> None:
        """Save RCA findings to database"""
        evidence_json = json.dumps(rca.evidence_signals)
        checks_json = json.dumps(rca.next_checks)
        
        self.spark.sql(f"""
            INSERT INTO monitoring.rca_findings
            (run_id, job_id, failure_class, confidence, summary, 
             recommended_action, auto_heal_safe, evidence_signals, next_checks, created_at)
            VALUES (
                '{run_id}',
                '{job_id}',
                '{rca.failure_class}',
                {rca.confidence},
                '{rca.summary.replace("'", "''")}',
                '{rca.recommended_action}',
                {rca.auto_heal_safe},
                '{evidence_json}',
                '{checks_json}',
                CURRENT_TIMESTAMP()
            )
        """)
    
    def update_circuit_breaker(self, job_id: str, success: bool) -> None:
        """Update circuit breaker state after action"""
        if success:
            # Reset on success
            self.spark.sql(f"""
                MERGE INTO monitoring.circuit_breaker AS target
                USING (SELECT '{job_id}' AS job_id) AS source
                ON target.job_id = source.job_id
                WHEN MATCHED THEN UPDATE SET
                    consecutive_failures = 0,
                    automation_disabled = FALSE,
                    updated_at = CURRENT_TIMESTAMP()
                WHEN NOT MATCHED THEN INSERT
                    (job_id, consecutive_failures, automation_disabled, updated_at)
                    VALUES ('{job_id}', 0, FALSE, CURRENT_TIMESTAMP())
            """)
        else:
            # Increment failures and potentially trip breaker
            self.spark.sql(f"""
                MERGE INTO monitoring.circuit_breaker AS target
                USING (SELECT '{job_id}' AS job_id) AS source
                ON target.job_id = source.job_id
                WHEN MATCHED THEN UPDATE SET
                    consecutive_failures = consecutive_failures + 1,
                    last_failure_time = CURRENT_TIMESTAMP(),
                    automation_disabled = CASE 
                        WHEN consecutive_failures + 1 >= 5 THEN TRUE 
                        ELSE automation_disabled 
                    END,
                    disabled_reason = CASE
                        WHEN consecutive_failures + 1 >= 5 
                        THEN 'Auto-disabled after 5 consecutive failures'
                        ELSE disabled_reason
                    END,
                    updated_at = CURRENT_TIMESTAMP()
                WHEN NOT MATCHED THEN INSERT
                    (job_id, consecutive_failures, last_failure_time, 
                     automation_disabled, updated_at)
                    VALUES ('{job_id}', 1, CURRENT_TIMESTAMP(), 
                            FALSE, CURRENT_TIMESTAMP())
            """)
    
    def execute_action(self, run_id: int, job_id: int, action: RecommendedAction) -> bool:
        """Execute remediation action"""
        action_str = action.value
        
        if self.dry_run:
            print(f"  [DRY RUN] Would execute {action_str} for run {run_id}")
            return True
        
        try:
            if action == RecommendedAction.REPAIR_RUN:
                print(f"  ▶ Executing REPAIR_RUN for run {run_id}")
                self.w.jobs.repair_run(run_id=run_id, rerun_all_failed_tasks=True)
                return True
                
            elif action == RecommendedAction.RERUN:
                print(f"  ▶ Executing RERUN for job {job_id}")
                self.w.jobs.run_now(job_id=job_id)
                return True
                
            else:
                print(f"  ⚠ Action {action_str} not implemented for automation")
                return False
                
        except Exception as e:
            print(f"  ✗ Action execution failed: {e}")
            return False
    
    def handle_failed_run(self, run_id: int) -> Dict[str, Any]:
        """
        Main entry point for handling a failed run
        
        Returns:
            Dictionary with action taken and result
        """
        print(f"\n{'='*70}")
        print(f"SELF-HEALING CONTROLLER - Run {run_id}")
        print(f"{'='*70}")
        
        # Get run details
        run = self.w.jobs.get_run(run_id=run_id)
        job_id = str(run.job_id)
        state = run.state
        
        if str(state.result_state) != "RunResultState.FAILED":
            print(f"✓ Run {run_id} is not in FAILED state, skipping")
            return {'action': 'NONE', 'reason': 'Not failed'}
        
        error_message = getattr(state, 'state_message', '') or ''
        
        print(f"Job ID: {job_id}")
        print(f"Error: {error_message[:200]}")
        
        # Check configuration
        job_config = self.get_job_config(job_id)
        print(f"\nJob Configuration:")
        print(f"  Auto-heal enabled: {job_config['auto_heal_enabled']}")
        print(f"  Idempotent: {job_config['is_idempotent']}")
        print(f"  Max repairs: {job_config['max_auto_repairs']}")
        
        if not job_config['auto_heal_enabled']:
            print(f"⊘ Auto-healing disabled for this job")
            self.log_action(str(run_id), job_id, 'NONE', 
                          'Auto-healing disabled in job config', 'SKIPPED')
            return {'action': 'NONE', 'reason': 'Auto-healing disabled'}
        
        # Check circuit breaker
        try:
            self.check_circuit_breaker(job_id)
        except CircuitBreakerTripped as e:
            print(f"⊘ {e}")
            self.log_action(str(run_id), job_id, 'NONE', str(e), 'SKIPPED')
            return {'action': 'NONE', 'reason': 'Circuit breaker open'}
        
        # Check repair limit
        recent_repairs = self.check_repair_limit(job_id)
        max_repairs = job_config['max_auto_repairs']
        
        print(f"\nRepair Limit Check: {recent_repairs}/{max_repairs} in last 24h")
        
        if recent_repairs >= max_repairs:
            print(f"⊘ Max repairs exceeded for job {job_id}")
            self.log_action(str(run_id), job_id, 'ESCALATE', 
                          f'Max repairs ({max_repairs}) exceeded', 'SUCCESS')
            return {'action': 'ESCALATE', 'reason': 'Max repairs exceeded'}
        
        # Get AI RCA
        print(f"\n🤖 Requesting AI Root Cause Analysis...")
        ai_config = AIRCAConfig.from_env()
        evidence = EvidenceBundle(
            run_id=str(run_id),
            job_id=job_id,
            error_message=error_message,
            log_excerpt=error_message,  # In production, fetch actual logs
            attempt_number=getattr(run, 'attempt_number', None)
        )
        
        try:
            rca = analyze_failure(evidence, ai_config)
            self.persist_rca(str(run_id), job_id, rca)
            
            print(f"\nRCA Summary:")
            print(f"  {rca.summary}")
            print(f"  Confidence: {rca.confidence:.0%}")
            print(f"  Recommendation: {rca.recommended_action}")
            print(f"  Auto-heal safe: {rca.auto_heal_safe}")
            
        except Exception as e:
            print(f"⚠ AI RCA failed: {e}")
            self.log_action(str(run_id), job_id, 'ESCALATE', 
                          f'AI RCA failed: {e}', 'SUCCESS')
            return {'action': 'ESCALATE', 'reason': 'RCA failed'}
        
        # Decide and execute action
        action = rca.recommended_action
        
        if action == RecommendedAction.ESCALATE:
            print(f"\n→ Action: ESCALATE (human intervention required)")
            self.log_action(str(run_id), job_id, 'ESCALATE', rca.summary, 'SUCCESS')
            return {'action': 'ESCALATE', 'reason': rca.summary, 'rca': rca}
        
        # Log before execution
        self.log_action(str(run_id), job_id, action.value, rca.summary, 'PENDING')
        
        # Execute
        print(f"\n→ Executing Action: {action.value}")
        success = self.execute_action(run_id, run.job_id, action)
        
        # Update audit log
        status = 'SUCCESS' if success else 'FAILED'
        self.spark.sql(f"""
            UPDATE monitoring.run_actions
            SET status = '{status}',
                execution_duration_seconds = UNIX_TIMESTAMP(CURRENT_TIMESTAMP()) - UNIX_TIMESTAMP(action_time)
            WHERE run_id = '{run_id}' 
              AND action = '{action.value}'
              AND status = 'PENDING'
        """)
        
        # Update circuit breaker
        self.update_circuit_breaker(job_id, success)
        
        result = {
            'action': action.value,
            'success': success,
            'reason': rca.summary,
            'rca': rca
        }
        
        print(f"\n{'='*70}")
        print(f"Result: {'✓ SUCCESS' if success else '✗ FAILED'}")
        print(f"{'='*70}\n")
        
        return result


def main():
    """CLI entry point for self-healing controller"""
    parser = argparse.ArgumentParser(description='Databricks Self-Healing Controller')
    parser.add_argument('--run-id', type=int, required=True, help='Failed run ID to analyze')
    parser.add_argument('--dry-run', action='store_true', help='Simulate actions without executing')
    
    args = parser.parse_args()
    
    controller = SelfHealController(dry_run=args.dry_run)
    result = controller.handle_failed_run(args.run_id)
    
    print(f"\nFinal Result: {json.dumps(result, indent=2, default=str)}")


if __name__ == "__main__":
    main()