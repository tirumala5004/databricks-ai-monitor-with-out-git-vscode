"""Configuration management for the Databricks workflow monitor."""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Optional
import os
from dotenv import load_dotenv

load_dotenv()

@dataclass(frozen=True)
class CollectorConfig:
    """Configuration for API telemetry collection."""
    workspace_url: str
    token: str
    lookback_days: int = 30
    page_limit: int = 100
    include_run_output: bool = True
    include_permissions: bool = True
    include_clusters: bool = True
    max_output_runs: int = 250
    max_enrichment_runs: int = 500
    bronze_schema: str = "ops_bronze"
    silver_schema: str = "ops_silver"
    gold_schema: str = "ops_gold"
    monitoring_schema: str = "monitoring"
    workspace_name: str = "default"

    @classmethod
    def from_env(cls) -> "CollectorConfig":
        """Load configuration from environment variables or Databricks secrets-backed env."""
        return cls(
            workspace_url=os.getenv("DATABRICKS_HOST", "").rstrip("/"),
            token=os.getenv("DATABRICKS_TOKEN", ""),
            lookback_days=int(os.getenv("LOOKBACK_DAYS", "30")),
            page_limit=int(os.getenv("PAGE_LIMIT", "100")),
            include_run_output=os.getenv("INCLUDE_RUN_OUTPUT", "true").lower() == "true",
            include_permissions=os.getenv("INCLUDE_PERMISSIONS", "true").lower() == "true",
            include_clusters=os.getenv("INCLUDE_CLUSTERS", "true").lower() == "true",
            max_output_runs=int(os.getenv("MAX_OUTPUT_RUNS", "250")),
            max_enrichment_runs=int(os.getenv("MAX_ENRICHMENT_RUNS", "500")),
            workspace_name=os.getenv("WORKSPACE_NAME", "default"),
        )

@dataclass(frozen=True)
class AIRCAConfig:
    """Configuration for Databricks Model Serving RCA."""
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
        """Load AI RCA configuration from environment."""
        return cls(
            databricks_host=os.getenv("DATABRICKS_HOST", "").rstrip("/"),
            databricks_token=os.getenv("DATABRICKS_TOKEN", ""),
            serving_model=os.getenv("RCA_SERVING_MODEL", ""),
            min_confidence_for_autoheal=float(os.getenv("RCA_MIN_CONFIDENCE", "0.80")),
        )

@dataclass(frozen=True)
class SelfHealConfig:
    """Configuration for conservative self-healing operations."""
    max_auto_repairs_default: int = 2
    auto_heal_enabled_default: bool = True
    require_idempotent_for_rerun: bool = True
    safe_failure_classes: set[str] = field(default_factory=lambda: {
        "CLUSTER_STARTUP", "TRANSIENT_NETWORK", "EXECUTOR_LOST", "LIBRARY_INSTALL"
    })
    allowed_actions: set[str] = field(default_factory=lambda: {"REPAIR_RUN", "RERUN"})
    dry_run: bool = True
