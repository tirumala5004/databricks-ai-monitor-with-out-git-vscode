"""
Configuration management for Databricks AI Workflow Monitoring
"""
from dataclasses import dataclass
from typing import Optional
import os
from dotenv import load_dotenv

load_dotenv()

@dataclass(frozen=True)
class CollectorConfig:
    """Configuration for API telemetry collector"""
    workspace_url: str
    token: str
    lookback_days: int = 30
    page_limit: int = 25
    include_run_output: bool = False
    bronze_catalog: str = "ops_bronze"
    silver_catalog: str = "ops_silver"
    gold_catalog: str = "ops_gold"
    max_enrichment_runs: int = 200
    
    @classmethod
    def from_env(cls) -> 'CollectorConfig':
        """Load configuration from environment variables"""
        return cls(
            workspace_url=os.getenv('DATABRICKS_HOST', '').rstrip('/'),
            token=os.getenv('DATABRICKS_TOKEN', ''),
            lookback_days=int(os.getenv('LOOKBACK_DAYS', '30')),
            page_limit=int(os.getenv('PAGE_LIMIT', '25')),
            include_run_output=os.getenv('INCLUDE_RUN_OUTPUT', 'false').lower() == 'true'
        )

@dataclass(frozen=True)
class AIRCAConfig:
    """Configuration for AI Root Cause Analysis"""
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
    def from_env(cls) -> 'AIRCAConfig':
        """Load AI RCA configuration from environment"""
        return cls(
            databricks_host=os.getenv('DATABRICKS_HOST', '').rstrip('/'),
            databricks_token=os.getenv('DATABRICKS_TOKEN', ''),
            serving_model=os.getenv('RCA_SERVING_MODEL', ''),
            min_confidence_for_autoheal=float(os.getenv('RCA_MIN_CONFIDENCE', '0.80'))
        )

@dataclass(frozen=True)
class SelfHealConfig:
    """Configuration for self-healing operations"""
    max_auto_repairs_default: int = 3
    safe_failure_classes: set = None
    allowed_actions: set = None
    dry_run: bool = True
    
    def __post_init__(self):
        if self.safe_failure_classes is None:
            object.__setattr__(self, 'safe_failure_classes', {
                'CLUSTER_STARTUP', 'TRANSIENT_NETWORK', 'EXECUTOR_LOST', 'LIBRARY_INSTALL'
            })
        if self.allowed_actions is None:
            object.__setattr__(self, 'allowed_actions', {
                'REPAIR_RUN', 'RERUN'
            })