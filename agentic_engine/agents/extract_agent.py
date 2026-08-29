import logging
from typing import Dict, Any
from agentic_engine.state import AgentState
from agentic_engine.tools.airflow_tools import AirflowTools
from agentic_engine.tools.patch_tools import PatchTools

logger = logging.getLogger(__name__)

class ExtractAgent:
    """Specialized agent diagnosing source extraction, API, auth, and network failures."""

    def __init__(self):
        self.airflow_tools = AirflowTools()

    def diagnose(self, state: AgentState) -> Dict[str, Any]:
        error = state["error_message"].lower()
        log = state.get("log_content", "").lower()
        combined = f"{error} {log}"

        # 1. Permission / Access Denied
        if "accessdenied" in combined or "403" in combined or "permission" in combined or "401" in combined:
            return {
                "stage": "extract",
                "failure_type": "permission_failure",
                "root_cause": "Object-store permission problem or revoked API token",
                "confidence_score": 0.95,
                "proposed_action": "escalate",
                "target_script_path": "etl_pipeline/extractors/order_extractor.py",
                "risk_level": "HIGH",
                "requires_human_approval": True,
                "proposed_patch": None,
                "remediation_details": PatchTools.escalate(state["incident_id"], "Access denied to source data lake / API endpoint")
            }

        # 2. Database Connection Refused / Timeout during extraction
        if "psycopg2" in combined or "connection refused" in combined or "connection timeout" in combined:
            return {
                "stage": "extract",
                "failure_type": "database_connection_failure",
                "root_cause": "Transient PostgreSQL connectivity failure",
                "confidence_score": 0.96,
                "proposed_action": "retry_airflow_task",
                "target_script_path": "etl_pipeline/extractors/order_extractor.py",
                "risk_level": "LOW",
                "requires_human_approval": True,
                "proposed_patch": None,
                "remediation_details": {
                    "action": "retry_airflow_task",
                    "dag_id": state["dag_id"],
                    "task_id": state["task_id"]
                }
            }

        # Default fallback extraction diagnosis
        return {
            "stage": "extract",
            "failure_type": "source_extraction_failure",
            "root_cause": "Unhandled extraction stage exception",
            "confidence_score": 0.70,
            "proposed_action": "retry_airflow_task",
            "target_script_path": "etl_pipeline/extractors/order_extractor.py",
            "risk_level": "LOW",
            "requires_human_approval": True,
            "proposed_patch": None,
            "remediation_details": {"action": "retry_airflow_task"}
        }
