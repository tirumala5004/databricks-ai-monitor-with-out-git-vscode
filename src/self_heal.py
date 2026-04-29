"""Self-healing controller for Databricks workflow failures."""
from __future__ import annotations

import argparse
import json
import os
import uuid
from datetime import datetime, timezone
from typing import Any, Dict, Optional

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.jobs import RunResultState
from pyspark.sql import SparkSession

from ai_rca import AIRCAConfig, EvidenceBundle, RCAResult, RecommendedAction, analyze_failure
from config import SelfHealConfig


class CircuitBreakerTripped(Exception):
    """Raised when automation is disabled for a job."""


class SelfHealController:
    """Runs conservative repair/rerun automation with audit logging."""

    def __init__(self, workspace_name: str = "primary", dry_run: bool = True):
        self.workspace_name = workspace_name
        self.w = WorkspaceClient()
        self.spark = SparkSession.builder.getOrCreate()
        self.dry_run = dry_run
        self.config = SelfHealConfig(dry_run=dry_run)

    def _escape(self, value: Any) -> str:
        return str(value).replace("'", "''")

    def check_circuit_breaker(self, job_id: str) -> None:
        result = self.spark.sql(f"""
            SELECT automation_disabled, consecutive_failures, disabled_reason
            FROM monitoring.circuit_breaker
            WHERE workspace_name = '{self._escape(self.workspace_name)}'
              AND job_id = '{self._escape(job_id)}'
        """).collect()
        if result and result[0]["automation_disabled"]:
            raise CircuitBreakerTripped(
                f"Circuit breaker open for job {job_id}: {result[0]['disabled_reason']}"
            )

    def check_repair_limit(self, job_id: str) -> int:
        result = self.spark.sql(f"""
            SELECT COUNT(*) AS repair_count
            FROM monitoring.run_actions
            WHERE workspace_name = '{self._escape(self.workspace_name)}'
              AND job_id = '{self._escape(job_id)}'
              AND action IN ('REPAIR_RUN', 'RERUN')
              AND action_time >= CURRENT_TIMESTAMP() - INTERVAL 24 HOURS
              AND status IN ('PENDING', 'SUCCESS')
        """).collect()
        return int(result[0]["repair_count"]) if result else 0

    def get_job_config(self, job_id: str) -> Dict[str, Any]:
        result = self.spark.sql(f"""
            SELECT is_idempotent, auto_heal_enabled, max_auto_repairs, owner, business_criticality
            FROM monitoring.job_sla
            WHERE workspace_name = '{self._escape(self.workspace_name)}'
              AND job_id = '{self._escape(job_id)}'
        """).collect()
        if not result:
            return {
                "is_idempotent": False,
                "auto_heal_enabled": self.config.auto_heal_enabled_default,
                "max_auto_repairs": self.config.max_auto_repairs_default,
                "owner": "unknown",
                "business_criticality": "UNKNOWN",
            }
        row = result[0].asDict()
        row["auto_heal_enabled"] = bool(row.get("auto_heal_enabled", self.config.auto_heal_enabled_default))
        row["max_auto_repairs"] = int(row.get("max_auto_repairs") or self.config.max_auto_repairs_default)
        row["is_idempotent"] = bool(row.get("is_idempotent", False))
        return row

    def log_action(self, run_id: str, job_id: str, action: str, reason: str, status: str, error: Optional[str] = None) -> None:
        rows = [(
            str(uuid.uuid4()),
            self.workspace_name,
            run_id,
            job_id,
            action,
            datetime.now(timezone.utc),
            reason,
            status,
            error,
            None,
            "self-heal-controller",
        )]
        schema = (
            "action_id string, workspace_name string, run_id string, job_id string, action string, "
            "action_time timestamp, reason string, status string, error_message string, "
            "execution_duration_seconds double, executed_by string"
        )
        self.spark.createDataFrame(rows, schema=schema).write.mode("append").saveAsTable("monitoring.run_actions")

    def persist_rca(self, run_id: str, job_id: str, rca: RCAResult, model_name: str) -> None:
        rows = [(
            str(uuid.uuid4()),
            self.workspace_name,
            run_id,
            job_id,
            rca.failure_class.value,
            float(rca.confidence),
            rca.summary,
            rca.recommended_action.value,
            bool(rca.auto_heal_safe),
            rca.evidence_signals,
            rca.next_checks,
            model_name or "rules-fallback",
            None,
            datetime.now(timezone.utc),
        )]
        schema = (
            "rca_id string, workspace_name string, run_id string, job_id string, failure_class string, "
            "confidence double, summary string, recommended_action string, auto_heal_safe boolean, "
            "evidence_signals array<string>, next_checks array<string>, model_name string, "
            "inference_duration_ms int, created_at timestamp"
        )
        self.spark.createDataFrame(rows, schema=schema).write.mode("append").saveAsTable("monitoring.rca_findings")

    def update_circuit_breaker(self, job_id: str, success: bool) -> None:
        workspace = self._escape(self.workspace_name)
        job = self._escape(job_id)
        if success:
            self.spark.sql(f"""
                MERGE INTO monitoring.circuit_breaker AS target
                USING (SELECT '{workspace}' AS workspace_name, '{job}' AS job_id) AS source
                ON target.workspace_name = source.workspace_name AND target.job_id = source.job_id
                WHEN MATCHED THEN UPDATE SET consecutive_failures = 0, automation_disabled = FALSE, updated_at = CURRENT_TIMESTAMP()
                WHEN NOT MATCHED THEN INSERT (workspace_name, job_id, consecutive_failures, automation_disabled, updated_at)
                VALUES ('{workspace}', '{job}', 0, FALSE, CURRENT_TIMESTAMP())
            """)
        else:
            self.spark.sql(f"""
                MERGE INTO monitoring.circuit_breaker AS target
                USING (SELECT '{workspace}' AS workspace_name, '{job}' AS job_id) AS source
                ON target.workspace_name = source.workspace_name AND target.job_id = source.job_id
                WHEN MATCHED THEN UPDATE SET
                    consecutive_failures = consecutive_failures + 1,
                    last_failure_time = CURRENT_TIMESTAMP(),
                    automation_disabled = CASE WHEN consecutive_failures + 1 >= 5 THEN TRUE ELSE automation_disabled END,
                    disabled_reason = CASE WHEN consecutive_failures + 1 >= 5 THEN 'Auto-disabled after 5 consecutive failures' ELSE disabled_reason END,
                    updated_at = CURRENT_TIMESTAMP()
                WHEN NOT MATCHED THEN INSERT (workspace_name, job_id, consecutive_failures, last_failure_time, automation_disabled, updated_at)
                VALUES ('{workspace}', '{job}', 1, CURRENT_TIMESTAMP(), FALSE, CURRENT_TIMESTAMP())
            """)

    def execute_action(self, run_id: int, job_id: int, action: RecommendedAction) -> bool:
        if self.dry_run:
            print(f"[DRY RUN] Would execute {action.value} for run {run_id}")
            return True
        try:
            if action == RecommendedAction.REPAIR_RUN:
                self.w.jobs.repair_run(run_id=run_id, rerun_all_failed_tasks=True)
                return True
            if action == RecommendedAction.RERUN:
                self.w.jobs.run_now(job_id=job_id)
                return True
            return False
        except Exception as exc:
            print(f"Action execution failed: {exc}")
            return False

    def _is_failed(self, state: Any) -> bool:
        return state and (
            state.result_state == RunResultState.FAILED
            or str(state.result_state).endswith(".FAILED")
            or str(state.result_state) == "FAILED"
        )

    def _action_allowed(self, rca: RCAResult, job_config: Dict[str, Any]) -> tuple[bool, str]:
        if rca.failure_class.value not in self.config.safe_failure_classes:
            return False, "Failure class is not safe for automation"
        if rca.recommended_action.value not in self.config.allowed_actions:
            return False, "Recommended action is not automated"
        if not rca.auto_heal_safe:
            return False, "RCA did not mark the failure as safe to auto-heal"
        if rca.recommended_action == RecommendedAction.RERUN and self.config.require_idempotent_for_rerun:
            if not job_config.get("is_idempotent"):
                return False, "RERUN requires job_sla.is_idempotent = true"
        return True, "allowed"

    def handle_failed_run(self, run_id: int) -> Dict[str, Any]:
        run = self.w.jobs.get_run(run_id=run_id)
        job_id = str(run.job_id)
        state = run.state
        if not self._is_failed(state):
            return {"action": "NONE", "reason": "Run is not failed"}

        error_message = getattr(state, "state_message", "") or ""
        job_config = self.get_job_config(job_id)
        if not job_config["auto_heal_enabled"]:
            self.log_action(str(run_id), job_id, "NONE", "Auto-healing disabled", "SKIPPED")
            return {"action": "NONE", "reason": "Auto-healing disabled"}

        self.check_circuit_breaker(job_id)
        recent_repairs = self.check_repair_limit(job_id)
        if recent_repairs >= job_config["max_auto_repairs"]:
            self.log_action(str(run_id), job_id, "ESCALATE", "Max repairs exceeded", "SUCCESS")
            return {"action": "ESCALATE", "reason": "Max repairs exceeded"}

        ai_config = AIRCAConfig.from_env()
        evidence = EvidenceBundle(
            run_id=str(run_id),
            job_id=job_id,
            error_message=error_message,
            log_excerpt=error_message,
            attempt_number=getattr(run, "attempt_number", None),
        )
        rca = analyze_failure(evidence, ai_config)
        self.persist_rca(str(run_id), job_id, rca, ai_config.serving_model)

        allowed, reason = self._action_allowed(rca, job_config)
        if not allowed:
            self.log_action(str(run_id), job_id, "ESCALATE", reason, "SUCCESS")
            return {"action": "ESCALATE", "reason": reason, "rca": rca.model_dump()}

        self.log_action(str(run_id), job_id, rca.recommended_action.value, rca.summary, "PENDING")
        success = self.execute_action(run_id, int(run.job_id), rca.recommended_action)
        self.update_circuit_breaker(job_id, success)
        self.log_action(
            str(run_id),
            job_id,
            rca.recommended_action.value,
            rca.summary,
            "SUCCESS" if success else "FAILED",
            None if success else "Action failed",
        )
        return {"action": rca.recommended_action.value, "success": success, "reason": rca.summary, "rca": rca.model_dump()}


def main() -> None:
    parser = argparse.ArgumentParser(description="Databricks self-healing controller")
    parser.add_argument("--run-id", type=int, required=True)
    parser.add_argument("--workspace-name", default=os.getenv("WORKSPACE_NAME", "primary"))
    parser.add_argument("--dry-run", action="store_true", default=os.getenv("SELF_HEAL_DRY_RUN", "true").lower() == "true")
    args = parser.parse_args()

    controller = SelfHealController(workspace_name=args.workspace_name, dry_run=args.dry_run)
    result = controller.handle_failed_run(args.run_id)
    print(json.dumps(result, indent=2, default=str))


if __name__ == "__main__":
    main()
