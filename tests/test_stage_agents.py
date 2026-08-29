import pytest
from agentic_engine.state import AgentState
from agentic_engine.agents.extract_agent import ExtractAgent
from agentic_engine.agents.transform_agent import TransformAgent
from agentic_engine.agents.load_agent import LoadAgent
from agentic_engine.agents.quality_agent import QualityAgent

def make_dummy_state(error_msg: str, task_id: str = "task_dummy") -> AgentState:
    return {
        "incident_id": "TEST-DUMMY",
        "dag_id": "customer_orders",
        "task_id": task_id,
        "run_id": "run_dummy",
        "timestamp": "2026-08-24T12:00:00",
        "try_number": 1,
        "error_message": error_msg,
        "log_content": error_msg,
        "stage": "unknown",
        "failure_type": "unclassified",
        "retrieved_runbooks": [],
        "retrieved_incidents": [],
        "retrieval_sources": [],
        "root_cause": "",
        "confidence_score": 0.0,
        "proposed_action": "",
        "proposed_patch": None,
        "remediation_details": {},
        "risk_level": "MEDIUM",
        "requires_human_approval": True,
        "approval_status": "PENDING",
        "approved_by": None,
        "approval_notes": None,
        "execution_result": None,
        "remediation_success": False,
        "status_message": ""
    }

def test_extract_agent_permission_denied():
    agent = ExtractAgent()
    state = make_dummy_state("AccessDenied to S3 bucket customer-raw-data", task_id="extract_orders")
    diag = agent.diagnose(state)
    assert diag["stage"] == "extract"
    assert diag["failure_type"] == "permission_failure"
    assert diag["proposed_action"] == "escalate"
    assert diag["risk_level"] == "HIGH"

def test_transform_agent_schema_drift():
    agent = TransformAgent()
    state = make_dummy_state("ColumnNotFoundException: customer_id", task_id="transform_orders")
    diag = agent.diagnose(state)
    assert diag["stage"] == "transform"
    assert diag["failure_type"] == "schema_mismatch"
    assert diag["proposed_action"] == "propose_schema_mapping"
    assert diag["risk_level"] == "MEDIUM"

def test_transform_agent_duplicates():
    agent = TransformAgent()
    state = make_dummy_state("DuplicateOrderException: Found 12 duplicate order_ids", task_id="transform_orders")
    diag = agent.diagnose(state)
    assert diag["stage"] == "transform"
    assert diag["failure_type"] == "duplicate_data"
    assert diag["proposed_action"] == "quarantine_duplicates"
    assert diag["risk_level"] == "LOW"

def test_load_agent_db_refused():
    agent = LoadAgent()
    state = make_dummy_state("psycopg2.OperationalError: connection refused", task_id="load_orders")
    diag = agent.diagnose(state)
    assert diag["stage"] == "load"
    assert diag["failure_type"] == "database_connection_failure"
    assert diag["proposed_action"] == "retry_airflow_task"
    assert diag["risk_level"] == "LOW"

def test_quality_agent_null_spike():
    agent = QualityAgent()
    state = make_dummy_state("QualityThresholdBreachException: customer_id null rate is 15%", task_id="validate_data")
    diag = agent.diagnose(state)
    assert diag["stage"] == "quality"
    assert diag["failure_type"] == "data_quality_failure"
    assert diag["proposed_action"] == "quarantine_invalid_records"
