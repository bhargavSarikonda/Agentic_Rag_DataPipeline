import logging
from typing import Dict, Any
from agentic_engine.state import AgentState
from agentic_engine.tools.patch_tools import PatchTools

logger = logging.getLogger(__name__)

class TransformAgent:
    """Specialized agent diagnosing transformation failures (schema drift, duplicates, typing)."""

    def diagnose(self, state: AgentState) -> Dict[str, Any]:
        error = state["error_message"]
        log = state.get("log_content", "")
        combined = f"{error} {log}".lower()

        # 1. Schema Drift / Column Renamed
        if "columnnotfoundexception" in combined or "column not found" in combined or "schema" in combined or "customer_id" in combined:
            patch = PatchTools.propose_schema_mapping(
                source_column="customer_identifier",
                target_column="customer_id",
                file_target="order_transformer.py"
            )
            return {
                "stage": "transform",
                "failure_type": "schema_mismatch",
                "root_cause": "Source schema drift or column rename",
                "confidence_score": 0.98,
                "proposed_action": "propose_schema_mapping",
                "target_script_path": "etl_pipeline/transformers/order_transformer.py",
                "risk_level": "MEDIUM",
                "requires_human_approval": True,
                "proposed_patch": patch,
                "remediation_details": patch
            }

        # 2. Duplicate Data Exception
        if "duplicateorderexception" in combined or "duplicate" in combined:
            patch = PatchTools.quarantine_duplicates(dataset_name="orders.csv", key_field="order_id")
            return {
                "stage": "transform",
                "failure_type": "duplicate_data",
                "root_cause": "Duplicate batch delivery",
                "confidence_score": 0.97,
                "proposed_action": "quarantine_duplicates",
                "target_script_path": "etl_pipeline/transformers/order_transformer.py",
                "risk_level": "LOW",
                "requires_human_approval": True,
                "proposed_patch": patch,
                "remediation_details": patch
            }

        # 3. Date Parsing Errors
        if "dateparsingerror" in combined or "date" in combined or "timestamp" in combined:
            return {
                "stage": "transform",
                "failure_type": "date_parsing_error",
                "root_cause": "Corrupted date formatting in source batch",
                "confidence_score": 0.93,
                "proposed_action": "propose_date_format_patch",
                "target_script_path": "etl_pipeline/transformers/order_transformer.py",
                "risk_level": "MEDIUM",
                "requires_human_approval": True,
                "proposed_patch": {"action": "propose_date_format_patch", "format": "ISO8601"},
                "remediation_details": {"action": "propose_date_format_patch"}
            }

        # Default fallback
        return {
            "stage": "transform",
            "failure_type": "transformation_error",
            "root_cause": "Unexpected transformation error",
            "confidence_score": 0.70,
            "proposed_action": "inspect_transformation_code",
            "target_script_path": "etl_pipeline/transformers/order_transformer.py",
            "risk_level": "MEDIUM",
            "requires_human_approval": True,
            "proposed_patch": None,
            "remediation_details": {"action": "inspect_code"}
        }
