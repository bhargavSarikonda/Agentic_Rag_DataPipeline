import os
import json
import pytest
from pathlib import Path
from agentic_engine.state import AgentState
from agentic_engine.graph import agentic_workflow
from agentic_engine.rag.indexer import KnowledgeBaseIndexer

@pytest.fixture(scope="session", autouse=True)
def init_kb():
    """Ensure Knowledge Base is indexed for test execution."""
    indexer = KnowledgeBaseIndexer()
    indexer.index_all()

def load_ground_truth_cases():
    data_path = Path(__file__).resolve().parent.parent / "agentic-etl-data" / "agent_test_cases.json"
    with open(data_path, "r", encoding="utf-8") as f:
        return json.load(f)

@pytest.mark.parametrize("case", load_ground_truth_cases())
def test_ground_truth_case_eval(case):
    case_id = case["case_id"]
    failure_text = case["failure"]

    task_map = {
        "CASE001": "load_orders",
        "CASE002": "transform_orders",
        "CASE003": "transform_orders",
        "CASE004": "extract_orders"
    }
    task_id = task_map.get(case_id, "transform_orders")

    initial_state: AgentState = {
        "incident_id": f"TEST-{case_id}",
        "dag_id": "customer_orders",
        "task_id": task_id,
        "run_id": f"test_run_{case_id}",
        "timestamp": "2026-08-24T12:00:00",
        "try_number": 1,
        "error_message": failure_text,
        "log_content": f"Traceback for {case_id}: {failure_text}",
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

    # Run LangGraph workflow
    result = agentic_workflow.invoke(initial_state)

    # 1. Assert Risk Level
    assert result["risk_level"] == case["risk"], f"Risk mismatch on {case_id}"

    # 2. Assert Human Approval Requirement
    assert result["requires_human_approval"] == case["requires_human_approval"]

    # 3. Assert Proposed Action
    assert result["proposed_action"] == case["expected_action"], f"Action mismatch on {case_id}"

    # 4. Assert Expected Diagnosis keyword
    expected_diag_keywords = case["expected_diagnosis"].lower().split()
    actual_rca = result["root_cause"].lower()
    assert any(kw in actual_rca for kw in expected_diag_keywords), f"Diagnosis mismatch on {case_id}: '{result['root_cause']}' vs '{case['expected_diagnosis']}'"

    # 5. Assert RAG Retrieval contains key expected document or incident
    retrieved_sources = result["retrieval_sources"]
    expected_sources = case["expected_retrieval"]
    matched = any(src in retrieved_sources for src in expected_sources)
    assert matched, f"Retrieval mismatch on {case_id}: retrieved {retrieved_sources}, expected any of {expected_sources}"
