from typing import TypedDict, List, Dict, Any, Optional, Literal

class AgentState(TypedDict):
    # Incident & Execution Metadata
    incident_id: str
    dag_id: str
    task_id: str
    run_id: str
    timestamp: str
    try_number: int
    error_message: str
    log_content: str

    # Classification & Routing
    stage: Literal["extract", "transform", "load", "quality", "unknown"]
    failure_type: str

    # RAG Retrieval Context
    retrieved_runbooks: List[Dict[str, Any]]
    retrieved_incidents: List[Dict[str, Any]]
    correlated_logs: List[Dict[str, Any]]
    retrieval_sources: List[str]

    # Diagnosis & Proposal
    root_cause: str
    confidence_score: float
    proposed_action: str
    target_script_path: Optional[str] # Specific Python file to modify
    proposed_patch: Optional[Dict[str, Any]]
    remediation_details: Dict[str, Any]
    risk_level: Literal["LOW", "MEDIUM", "HIGH"]
    requires_human_approval: bool

    # Human-in-the-Loop Gate
    approval_status: Literal["PENDING", "APPROVED", "REJECTED"]
    approved_by: Optional[str]
    approval_notes: Optional[str]

    # Execution & Verification
    execution_result: Optional[Dict[str, Any]]
    remediation_success: bool
    status_message: str
