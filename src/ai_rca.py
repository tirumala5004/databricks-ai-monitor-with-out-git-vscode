"""
AI-Assisted Root Cause Analysis Module
Provides structured failure analysis with confidence scoring and recommendations
"""
from __future__ import annotations
import json
import os
import re
import time
from dataclasses import dataclass
from enum import Enum
from typing import Any, Dict, List, Optional

from openai import OpenAI
from pydantic import BaseModel, Field


class FailureClass(str, Enum):
    """Categorized failure types"""
    TRANSIENT_NETWORK = "TRANSIENT_NETWORK"
    CLUSTER_STARTUP = "CLUSTER_STARTUP"
    EXECUTOR_LOST = "EXECUTOR_LOST"
    LIBRARY_INSTALL = "LIBRARY_INSTALL"
    SPARK_OOM = "SPARK_OOM"
    DATA_QUALITY = "DATA_QUALITY"
    PERMISSION = "PERMISSION"
    CODE_REGRESSION = "CODE_REGRESSION"
    CONFIGURATION = "CONFIGURATION"
    UNKNOWN = "UNKNOWN"


class RecommendedAction(str, Enum):
    """Allowed remediation actions"""
    REPAIR_RUN = "REPAIR_RUN"
    RERUN = "RERUN"
    SCALE_UP_CLUSTER = "SCALE_UP_CLUSTER"
    ESCALATE = "ESCALATE"
    OPEN_INCIDENT = "OPEN_INCIDENT"
    DISABLE_AUTOMATION = "DISABLE_AUTOMATION"


class EvidenceBundle(BaseModel):
    """Input evidence for RCA analysis"""
    run_id: str
    error_message: str
    log_excerpt: str
    job_id: Optional[str] = None
    task_key: Optional[str] = None
    cluster_name: Optional[str] = None
    attempt_number: Optional[int] = None
    extra_context: Dict[str, Any] = Field(default_factory=dict)


class RCAResult(BaseModel):
    """Structured RCA output from AI model"""
    failure_class: FailureClass
    confidence: float = Field(ge=0.0, le=1.0)
    summary: str = Field(min_length=10, max_length=2000)
    recommended_action: RecommendedAction
    auto_heal_safe: bool
    evidence_signals: List[str] = Field(default_factory=list)
    next_checks: List[str] = Field(default_factory=list)


@dataclass(frozen=True)
class AIRCAConfig:
    """Configuration for AI RCA service"""
    databricks_host: str
    databricks_token: str
    serving_model: str
    temperature: float = 0.0
    max_tokens: int = 450
    timeout_seconds: int = 30
    max_retries: int = 3
    min_confidence_for_autoheal: float = 0.80
    max_error_chars: int = 3000
    max_log_chars: int = 8000

    @classmethod
    def from_env(cls) -> "AIRCAConfig":
        """Load Databricks Model Serving configuration from environment."""
        return cls(
            databricks_host=os.getenv("DATABRICKS_HOST", "").rstrip("/"),
            databricks_token=os.getenv("DATABRICKS_TOKEN", ""),
            serving_model=os.getenv("RCA_SERVING_MODEL", ""),
            min_confidence_for_autoheal=float(os.getenv("RCA_MIN_CONFIDENCE", "0.80")),
        )


# Safe auto-heal classes
SAFE_AUTOHEAL_CLASSES = {
    FailureClass.TRANSIENT_NETWORK,
    FailureClass.CLUSTER_STARTUP,
    FailureClass.EXECUTOR_LOST,
    FailureClass.LIBRARY_INSTALL,
}

# Allowed auto-heal actions
ALLOWED_AUTOHEAL_ACTIONS = {
    RecommendedAction.REPAIR_RUN,
    RecommendedAction.RERUN,
}

# Sensitive data patterns to redact
SENSITIVE_PATTERNS = [
    r"(?i)authorization:\s*bearer\s+[a-z0-9\-\._~\+\/]+=*",
    r"(?i)token[=:]\s*\S+",
    r"(?i)password[=:]\s*\S+",
    r"(?i)secret[=:]\s*\S+",
    r"(?i)api[_-]?key[=:]\s*\S+",
]

# System prompt for AI model
RCA_SYSTEM_PROMPT = """
You are a production SRE assistant for Databricks workflows.

Your task: Analyze job failure evidence and return a structured JSON response.

CRITICAL RULES:
1. Return ONLY valid JSON matching the schema
2. Be conservative - if evidence is weak, choose UNKNOWN and ESCALATE
3. Never recommend auto-healing for data quality, permissions, or code issues
4. Confidence must reflect evidence strength (weak evidence = low confidence)

ALLOWED FAILURE CLASSES:
- TRANSIENT_NETWORK: Temporary network/storage timeouts
- CLUSTER_STARTUP: Driver/cluster initialization failures
- EXECUTOR_LOST: Executor crashes during execution
- LIBRARY_INSTALL: Dependency installation failures
- SPARK_OOM: Out of memory errors
- DATA_QUALITY: Schema mismatches, corrupt data
- PERMISSION: Access denied, unauthorized
- CODE_REGRESSION: Logic errors, exceptions in user code
- CONFIGURATION: Misconfigured settings
- UNKNOWN: Insufficient evidence to classify

ALLOWED ACTIONS:
- REPAIR_RUN: Retry failed tasks in same run (for transient issues)
- RERUN: Start completely new run (for library/startup issues)
- SCALE_UP_CLUSTER: Increase resources (for OOM)
- ESCALATE: Human intervention required
- OPEN_INCIDENT: Create ticket for investigation
- DISABLE_AUTOMATION: Stop auto-healing for this job

OUTPUT SCHEMA:
{
  "failure_class": "FAILURE_CLASS",
  "confidence": 0.0-1.0,
  "summary": "concise explanation",
  "recommended_action": "ACTION",
  "auto_heal_safe": true/false,
  "evidence_signals": ["signal1", "signal2"],
  "next_checks": ["check1", "check2"]
}

Be conservative. Production safety over automation speed.
""".strip()


def redact_sensitive(text: str) -> str:
    """Remove sensitive data from logs/errors"""
    result = text or ""
    for pattern in SENSITIVE_PATTERNS:
        result = re.sub(pattern, "[REDACTED]", result)
    return result


def truncate(text: str, limit: int) -> str:
    """Truncate long text to token limit"""
    if text is None:
        return ""
    if len(text) <= limit:
        return text
    return text[: limit - 32] + "\n...[TRUNCATED]..."


def build_user_prompt(evidence: EvidenceBundle, cfg: AIRCAConfig) -> str:
    """Construct user prompt from evidence bundle"""
    payload = {
        "run_id": evidence.run_id,
        "job_id": evidence.job_id,
        "task_key": evidence.task_key,
        "attempt_number": evidence.attempt_number,
        "cluster_name": evidence.cluster_name,
        "error_message": truncate(redact_sensitive(evidence.error_message), cfg.max_error_chars),
        "log_excerpt": truncate(redact_sensitive(evidence.log_excerpt), cfg.max_log_chars),
        "extra_context": evidence.extra_context,
    }
    return json.dumps(payload, ensure_ascii=False, indent=2)


def call_model(evidence: EvidenceBundle, cfg: AIRCAConfig) -> RCAResult:
    """Call AI serving endpoint with retry logic"""
    if not cfg.serving_model:
        return rule_based_rca(evidence)

    client = OpenAI(
        api_key=cfg.databricks_token,
        base_url=f"{cfg.databricks_host.rstrip('/')}/serving-endpoints",
        timeout=cfg.timeout_seconds,
    )
    
    user_prompt = build_user_prompt(evidence, cfg)
    last_error = None
    
    for attempt in range(1, cfg.max_retries + 1):
        try:
            response = client.chat.completions.create(
                model=cfg.serving_model,
                temperature=cfg.temperature,
                max_tokens=cfg.max_tokens,
                messages=[
                    {"role": "system", "content": RCA_SYSTEM_PROMPT},
                    {"role": "user", "content": user_prompt},
                ],
            )
            
            content = response.choices[0].message.content
            if not content:
                raise ValueError("Empty model response")
            
            # Parse and validate response
            return RCAResult.model_validate_json(content)
            
        except Exception as exc:
            last_error = exc
            if attempt < cfg.max_retries:
                wait_time = min(2 ** attempt, 8)
                print(f"⚠ AI RCA attempt {attempt} failed, retrying in {wait_time}s: {exc}")
                time.sleep(wait_time)
    
    raise RuntimeError(f"AI RCA inference failed after {cfg.max_retries} retries: {last_error}")


def rule_based_rca(evidence: EvidenceBundle) -> RCAResult:
    """Conservative fallback when a Databricks serving endpoint is not configured."""
    text = f"{evidence.error_message}\n{evidence.log_excerpt}".lower()
    checks = ["Configure RCA_SERVING_MODEL for Databricks Model Serving based RCA"]

    if "cluster" in text and ("startup" in text or "start" in text):
        return RCAResult(
            failure_class=FailureClass.CLUSTER_STARTUP,
            confidence=0.82,
            summary="The failure appears to be related to cluster startup or initialization.",
            recommended_action=RecommendedAction.REPAIR_RUN,
            auto_heal_safe=True,
            evidence_signals=["cluster startup signal in failure text"],
            next_checks=checks,
        )
    if "executor" in text and ("lost" in text or "failed" in text):
        return RCAResult(
            failure_class=FailureClass.EXECUTOR_LOST,
            confidence=0.82,
            summary="The failure appears to be caused by executor loss during execution.",
            recommended_action=RecommendedAction.REPAIR_RUN,
            auto_heal_safe=True,
            evidence_signals=["executor loss signal in failure text"],
            next_checks=checks,
        )
    if "timeout" in text or "temporar" in text or "network" in text:
        return RCAResult(
            failure_class=FailureClass.TRANSIENT_NETWORK,
            confidence=0.80,
            summary="The failure appears to be a transient network or timeout issue.",
            recommended_action=RecommendedAction.REPAIR_RUN,
            auto_heal_safe=True,
            evidence_signals=["network or timeout signal in failure text"],
            next_checks=checks,
        )
    if "library" in text and ("install" in text or "dependency" in text):
        return RCAResult(
            failure_class=FailureClass.LIBRARY_INSTALL,
            confidence=0.80,
            summary="The failure appears to be related to library or dependency installation.",
            recommended_action=RecommendedAction.RERUN,
            auto_heal_safe=True,
            evidence_signals=["library installation signal in failure text"],
            next_checks=checks,
        )
    return RCAResult(
        failure_class=FailureClass.UNKNOWN,
        confidence=0.30,
        summary="There is not enough evidence to safely classify this failure.",
        recommended_action=RecommendedAction.ESCALATE,
        auto_heal_safe=False,
        evidence_signals=[],
        next_checks=checks + ["Review run output and task logs manually"],
    )


def apply_guardrails(result: RCAResult, cfg: AIRCAConfig) -> RCAResult:
    """Apply safety guardrails to AI recommendation"""
    
    # Check if auto-healing is allowed
    auto_heal_allowed = (
        result.failure_class in SAFE_AUTOHEAL_CLASSES
        and result.recommended_action in ALLOWED_AUTOHEAL_ACTIONS
        and result.confidence >= cfg.min_confidence_for_autoheal
        and result.auto_heal_safe is True
    )
    
    if auto_heal_allowed:
        return result
    
    # Override to ESCALATE if guardrails not met
    return RCAResult(
        failure_class=result.failure_class,
        confidence=result.confidence,
        summary=result.summary,
        recommended_action=RecommendedAction.ESCALATE,
        auto_heal_safe=False,
        evidence_signals=result.evidence_signals,
        next_checks=result.next_checks + [
            "Auto-healing blocked by guardrails - manual review required"
        ],
    )


def analyze_failure(evidence: EvidenceBundle, config: AIRCAConfig) -> RCAResult:
    """
    Main entry point for AI-assisted RCA
    
    Args:
        evidence: Failure evidence bundle
        config: AI RCA configuration
        
    Returns:
        RCAResult with guardrails applied
    """
    print(f"🔍 Analyzing failure for run_id={evidence.run_id}")
    
    start_time = time.time()
    raw_result = call_model(evidence, config)
    duration_ms = int((time.time() - start_time) * 1000)
    
    print(f"  ✓ AI inference complete in {duration_ms}ms")
    print(f"    Failure Class: {raw_result.failure_class}")
    print(f"    Confidence: {raw_result.confidence:.2f}")
    print(f"    Recommended Action: {raw_result.recommended_action}")
    
    # Apply safety guardrails
    final_result = apply_guardrails(raw_result, config)
    
    if final_result.recommended_action != raw_result.recommended_action:
        print(f"  ⚠ Guardrails overrode action: {raw_result.recommended_action} → {final_result.recommended_action}")
    
    return final_result
