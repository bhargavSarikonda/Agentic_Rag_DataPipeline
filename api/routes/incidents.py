import uuid
import logging
from datetime import datetime
from typing import Dict, List, Optional
from fastapi import APIRouter, HTTPException, BackgroundTasks

from api.schemas import AirflowFailurePayload, ApprovalRequest, RejectRequest
from agentic_engine.state import AgentState
from agentic_engine.graph import agentic_workflow
from agentic_engine.notifications.notifier import NotificationDispatcher

logger = logging.getLogger(__name__)
router = APIRouter()

# In-memory registry of incidents (persisted during process lifetime)
INCIDENTS_DB: Dict[str, AgentState] = {}
notifier = NotificationDispatcher()

@router.post("/airflow-failure", status_code=201)
def handle_airflow_failure(payload: AirflowFailurePayload, background_tasks: BackgroundTasks):
    """
    Webhook called by Airflow on_failure_callback.
    Initializes AgentState, runs LangGraph Multi-Agent RAG triage, and holds at HITL gate.
    """
    incident_id = f"INC-{uuid.uuid4().hex[:6].upper()}"
    timestamp = payload.timestamp or datetime.utcnow().isoformat()

    # Append to live airflow.log file
    try:
        from agentic_engine.config import settings
        log_path = settings.DATA_DIR / "logs" / "airflow.log"
        if log_path.parent.exists():
            with open(log_path, "a", encoding="utf-8") as f:
                f.write(f"[{datetime.utcnow().strftime('%Y-%m-%dT%H:%M:%S')}] [ERROR] dag={payload.dag_id} task={payload.task_id} run_id={payload.run_id} status=FAILED | {payload.error_message}\n")
    except Exception as e:
        logger.warning(f"Could not append to airflow.log: {e}")

    initial_state: AgentState = {
        "incident_id": incident_id,
        "dag_id": payload.dag_id,
        "task_id": payload.task_id,
        "run_id": payload.run_id,
        "timestamp": timestamp,
        "try_number": payload.try_number or 1,
        "error_message": payload.error_message,
        "log_content": payload.log_content or "",
        "stage": "unknown",
        "failure_type": "unclassified",
        "retrieved_runbooks": [],
        "retrieved_incidents": [],
        "retrieval_sources": [],
        "root_cause": "Triage pending",
        "confidence_score": 0.0,
        "proposed_action": "triage",
        "proposed_patch": None,
        "remediation_details": {},
        "risk_level": "MEDIUM",
        "requires_human_approval": True,
        "approval_status": "PENDING",
        "approved_by": None,
        "approval_notes": None,
        "execution_result": None,
        "remediation_success": False,
        "status_message": "Analyzing failure via LangGraph Multi-Agent RAG..."
    }

    # Run LangGraph workflow up to HITL gate
    diagnosed_state = agentic_workflow.invoke(initial_state)
    INCIDENTS_DB[incident_id] = diagnosed_state

    # Send multi-channel alerts in background
    background_tasks.add_task(notifier.notify_incident, diagnosed_state)

    logger.info(f"Incident {incident_id} processed by LangGraph. Status: {diagnosed_state['status_message']}")
    return diagnosed_state

@router.get("/incidents")
def list_incidents(status: Optional[str] = None):
    """Returns all tracked incidents, optionally filtered by approval status."""
    incidents = list(INCIDENTS_DB.values())
    if status:
        incidents = [i for i in incidents if i.get("approval_status") == status.upper()]
    return sorted(incidents, key=lambda x: x.get("timestamp", ""), reverse=True)

@router.get("/incidents/{incident_id}")
def get_incident(incident_id: str):
    """Fetches full diagnostic detail for a specific incident."""
    if incident_id not in INCIDENTS_DB:
        raise HTTPException(status_code=404, detail=f"Incident {incident_id} not found")
    return INCIDENTS_DB[incident_id]

@router.post("/incidents/{incident_id}/approve")
def approve_incident(incident_id: str, request: ApprovalRequest):
    """
    Approves the proposed remediation and triggers execution in LangGraph.
    """
    if incident_id not in INCIDENTS_DB:
        raise HTTPException(status_code=404, detail=f"Incident {incident_id} not found")

    state = INCIDENTS_DB[incident_id]
    state["approval_status"] = "APPROVED"
    state["approved_by"] = request.approved_by
    state["approval_notes"] = request.notes
    if request.custom_patch:
        state["proposed_patch"] = request.custom_patch

    # Execute LangGraph workflow with APPROVED status
    resolved_state = agentic_workflow.invoke(state)
    INCIDENTS_DB[incident_id] = resolved_state

    return resolved_state

@router.post("/incidents/{incident_id}/reject")
def reject_incident(incident_id: str, request: RejectRequest):
    """
    Rejects the proposed remediation and records the reviewer's reasoning.
    """
    if incident_id not in INCIDENTS_DB:
        raise HTTPException(status_code=404, detail=f"Incident {incident_id} not found")

    state = INCIDENTS_DB[incident_id]
    state["approval_status"] = "REJECTED"
    state["approved_by"] = request.rejected_by
    state["approval_notes"] = request.reason
    state["status_message"] = f"Remediation rejected by {request.rejected_by}: {request.reason}"

    INCIDENTS_DB[incident_id] = state
    return state
