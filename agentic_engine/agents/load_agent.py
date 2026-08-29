import logging
from typing import Dict, Any
from agentic_engine.state import AgentState
from agentic_engine.tools.database_tools import DatabaseTools

logger = logging.getLogger(__name__)

class LoadAgent:
    """Specialized agent diagnosing database loading, lock timeouts, and constraint failures."""

    def diagnose(self, state: AgentState) -> Dict[str, Any]:
        error = state["error_message"]
        log = state.get("log_content", "")
        combined = f"{error} {log}".lower()

        # 1. PostgreSQL Connection Refused / Transient Crash
        if "psycopg2" in combined or "connection refused" in combined or "connection timeout" in combined:
            db_health = DatabaseTools.check_database_health()
            return {
                "stage": "load",
                "failure_type": "database_connection_failure",
                "root_cause": "Transient PostgreSQL connectivity failure",
                "confidence_score": 0.98,
                "proposed_action": "retry_airflow_task",
                "target_script_path": "etl_pipeline/loaders/postgres_loader.py",
                "risk_level": "LOW",
                "requires_human_approval": True,
                "proposed_patch": None,
                "remediation_details": {
                    "action": "retry_airflow_task",
                    "dag_id": state["dag_id"],
                    "task_id": state["task_id"],
                    "db_health": db_health
                }
            }

        # 2. Constraint Violation (Unique / Foreign Key)
        if "uniqueviolation" in combined or "duplicate key" in combined or "foreignkey" in combined:
            return {
                "stage": "load",
                "failure_type": "target_constraint_violation",
                "root_cause": "Primary Key collision or Foreign Key integrity conflict",
                "confidence_score": 0.92,
                "proposed_action": "apply_upsert_merge_strategy",
                "target_script_path": "etl_pipeline/loaders/postgres_loader.py",
                "risk_level": "MEDIUM",
                "requires_human_approval": True,
                "proposed_patch": {"action": "apply_upsert_merge_strategy"},
                "remediation_details": {"action": "apply_upsert_merge_strategy"}
            }

        # Default fallback
        return {
            "stage": "load",
            "failure_type": "database_loading_error",
            "root_cause": "Unhandled database loading failure",
            "confidence_score": 0.70,
            "proposed_action": "retry_airflow_task",
            "target_script_path": "etl_pipeline/loaders/postgres_loader.py",
            "risk_level": "LOW",
            "requires_human_approval": True,
            "proposed_patch": None,
            "remediation_details": {"action": "retry_airflow_task"}
        }
