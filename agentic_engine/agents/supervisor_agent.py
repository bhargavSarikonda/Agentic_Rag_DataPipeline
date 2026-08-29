import logging
from typing import Dict, Any, Literal
from agentic_engine.state import AgentState
from agentic_engine.rag.retriever import RAGRetriever
from agentic_engine.agents.extract_agent import ExtractAgent
from agentic_engine.agents.transform_agent import TransformAgent
from agentic_engine.agents.load_agent import LoadAgent
from agentic_engine.agents.quality_agent import QualityAgent

logger = logging.getLogger(__name__)

class SupervisorAgent:
    """Master Coordinator and Router in LangGraph routing failures to stage specialists."""

    def __init__(self):
        self.retriever = RAGRetriever()
        self.extract_agent = ExtractAgent()
        self.transform_agent = TransformAgent()
        self.load_agent = LoadAgent()
        self.quality_agent = QualityAgent()

    def classify_stage(self, task_id: str, error_msg: str) -> Literal["extract", "transform", "load", "quality", "unknown"]:
        t_id = task_id.lower()
        err = error_msg.lower()

        if "extract" in t_id or "source" in t_id or "fetch" in t_id:
            return "extract"
        elif "transform" in t_id or "clean" in t_id or "normalize" in t_id:
            return "transform"
        elif "load" in t_id or "target" in t_id or "sink" in t_id:
            return "load"
        elif "validate" in t_id or "quality" in t_id or "check" in t_id:
            return "quality"

        # Fallback to error signature
        if "columnnotfound" in err or "duplicateorder" in err or "dateparsing" in err:
            return "transform"
        elif "qualitythreshold" in err or "null" in err:
            return "quality"
        elif "psycopg2" in err or "connection refused" in err:
            return "load"
        elif "accessdenied" in err or "403" in err:
            return "extract"

        return "unknown"

    def process_incident(self, state: AgentState) -> AgentState:
        task_id = state.get("task_id", "")
        error_msg = state.get("error_message", "")
        log_content = state.get("log_content", "")
        query = f"{error_msg} {task_id} {log_content[:200]}"

        # 1. Classify Stage
        stage = self.classify_stage(task_id, error_msg)
        state["stage"] = stage
        logger.info(f"Supervisor routed incident {state.get('incident_id')} to stage specialist: '{stage}'")

        # 2. RAG Retrieval (Runbooks + Historical Incidents + Multi-Service Logs)
        rag_results = self.retriever.retrieve(query, top_runbooks=2, top_incidents=3, top_logs=3)
        state["retrieved_runbooks"] = rag_results["runbooks"]
        state["retrieved_incidents"] = rag_results["incidents"]
        state["correlated_logs"] = rag_results.get("correlated_logs", [])
        state["retrieval_sources"] = rag_results["sources"]

        # 3. Dispatch to Stage Agent
        if stage == "extract":
            diag = self.extract_agent.diagnose(state)
        elif stage == "transform":
            diag = self.transform_agent.diagnose(state)
        elif stage == "load":
            diag = self.load_agent.diagnose(state)
        elif stage == "quality":
            diag = self.quality_agent.diagnose(state)
        else:
            # Multi-heuristic fallback
            diag = self.transform_agent.diagnose(state) if "schema" in error_msg.lower() else self.load_agent.diagnose(state)

        # 4. Synthesize State
        state["failure_type"] = diag.get("failure_type", "unclassified_failure")
        state["root_cause"] = diag.get("root_cause", "Automatic diagnosis in progress")
        state["confidence_score"] = diag.get("confidence_score", 0.85)
        state["proposed_action"] = diag.get("proposed_action", "retry_airflow_task")
        state["target_script_path"] = diag.get("target_script_path", "etl_pipeline/pipeline_runner.py")
        state["proposed_patch"] = diag.get("proposed_patch")
        state["remediation_details"] = diag.get("remediation_details", {})
        state["risk_level"] = diag.get("risk_level", "MEDIUM")
        state["requires_human_approval"] = diag.get("requires_human_approval", True)
        if state.get("approval_status") not in ("APPROVED", "REJECTED"):
            state["approval_status"] = "PENDING"
            state["status_message"] = f"Diagnosed by {stage.capitalize()}Agent. Awaiting Human-in-the-Loop Approval."
        elif state.get("approval_status") == "APPROVED":
            state["status_message"] = "Approved by human reviewer. Dispatching self-healing remediation."

        return state
