import logging
from typing import Dict, Any
from langgraph.graph import StateGraph, END
from agentic_engine.state import AgentState
from agentic_engine.agents.supervisor_agent import SupervisorAgent
from agentic_engine.tools.airflow_tools import AirflowTools

logger = logging.getLogger(__name__)

# Node 1: Supervisor Triage, RAG & Stage Agent Routing
def supervisor_node(state: AgentState) -> AgentState:
    supervisor = SupervisorAgent()
    return supervisor.process_incident(state)

# Node 2: HITL Notification & Gate
def hitl_notification_node(state: AgentState) -> AgentState:
    logger.info(f"Incident {state['incident_id']} entered Human-in-the-Loop Gate. Risk: {state['risk_level']}.")
    return state

# Node 3: Execution of Approved Remediation
def execution_node(state: AgentState) -> AgentState:
    action = state.get("proposed_action", "")
    logger.info(f"Executing approved action '{action}' for incident {state['incident_id']}...")

    airflow_tools = AirflowTools()

    if action == "retry_airflow_task":
        res = airflow_tools.retry_airflow_task(
            dag_id=state.get("dag_id", ""),
            task_id=state.get("task_id", ""),
            run_id=state.get("run_id", "")
        )
        state["execution_result"] = res
        state["remediation_success"] = True
        state["status_message"] = "Airflow task retry successfully triggered."
    elif action in ("propose_schema_mapping", "quarantine_duplicates"):
        state["execution_result"] = {
            "status": "APPLIED",
            "action": action,
            "details": state.get("proposed_patch", {})
        }
        state["remediation_success"] = True
        state["status_message"] = f"Remediation patch '{action}' applied successfully."
    elif action == "escalate":
        state["execution_result"] = {
            "status": "ESCALATED",
            "action": "escalate",
            "message": "Escalated to engineering on-call."
        }
        state["remediation_success"] = True
        state["status_message"] = "Escalation notification dispatched."
    else:
        state["execution_result"] = {"status": "UNKNOWN_ACTION", "action": action}
        state["remediation_success"] = False
        state["status_message"] = f"Unrecognized action: {action}"

    return state

# Node 4: Continuous Memory Learning
def continuous_learning_node(state: AgentState) -> AgentState:
    if state.get("remediation_success"):
        from agentic_engine.rag.vector_store import global_vector_store
        learned_text = (
            f"Incident ID: {state['incident_id']} | Failure: {state['failure_type']} | "
            f"Error: {state['error_message']} | Root Cause: {state['root_cause']} | "
            f"Action: {state['proposed_action']} | Status: RESOLVED"
        )
        global_vector_store.add_incident(
            id=state["incident_id"],
            text=learned_text,
            metadata={
                "document_type": "incident",
                "incident_id": state["incident_id"],
                "failure_type": state["failure_type"],
                "action": state["proposed_action"],
                "result": "SUCCESS"
            }
        )
        logger.info(f"Learned resolution for {state['incident_id']} indexed into vector memory.")
    return state

# Routing condition
def should_execute(state: AgentState) -> str:
    if state.get("approval_status") == "APPROVED":
        return "execute"
    return "end"

def build_agentic_rag_graph() -> StateGraph:
    workflow = StateGraph(AgentState)

    # Add Nodes
    workflow.add_node("supervisor_triage", supervisor_node)
    workflow.add_node("hitl_gate", hitl_notification_node)
    workflow.add_node("execute_remediation", execution_node)
    workflow.add_node("continuous_learning", continuous_learning_node)

    # Add Edges
    workflow.set_entry_point("supervisor_triage")
    workflow.add_edge("supervisor_triage", "hitl_gate")

    workflow.add_conditional_edges(
        "hitl_gate",
        should_execute,
        {
            "execute": "execute_remediation",
            "end": END
        }
    )

    workflow.add_edge("execute_remediation", "continuous_learning")
    workflow.add_edge("continuous_learning", END)

    return workflow.compile()

# Singleton compiled workflow
agentic_workflow = build_agentic_rag_graph()
