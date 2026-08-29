from pydantic import BaseModel, Field
from typing import Optional, List, Dict, Any, Literal

class AirflowFailurePayload(BaseModel):
    dag_id: str
    task_id: str
    run_id: str
    execution_date: Optional[str] = None
    error_message: str
    log_content: Optional[str] = ""
    timestamp: Optional[str] = None
    try_number: Optional[int] = 1

class ApprovalRequest(BaseModel):
    approved_by: str = Field(default="oncall_engineer")
    notes: Optional[str] = Field(default="Approved via Human-in-the-Loop UI")
    custom_patch: Optional[Dict[str, Any]] = None

class RejectRequest(BaseModel):
    rejected_by: str = Field(default="oncall_engineer")
    reason: str = Field(default="Fix rejected by human reviewer")

class IncidentSummary(BaseModel):
    incident_id: str
    dag_id: str
    task_id: str
    stage: str
    failure_type: str
    root_cause: str
    proposed_action: str
    risk_level: str
    approval_status: str
    timestamp: str
    confidence_score: float
