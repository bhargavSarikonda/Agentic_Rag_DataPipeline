import pytest
from fastapi.testclient import TestClient
from api.main import app

client = TestClient(app)

def test_airflow_failure_to_hitl_approval_lifecycle():
    # 1. Trigger Airflow failure webhook
    payload = {
        "dag_id": "customer_orders",
        "task_id": "transform_orders",
        "run_id": "manual__test_run_001",
        "error_message": "ColumnNotFoundException: customer_id missing",
        "log_content": "Traceback: ColumnNotFoundException: customer_id"
    }

    resp = client.post("/api/v1/airflow-failure", json=payload)
    assert resp.status_code == 201
    incident = resp.json()

    inc_id = incident["incident_id"]
    assert inc_id.startswith("INC-")
    assert incident["stage"] == "transform"
    assert incident["approval_status"] == "PENDING"
    assert incident["requires_human_approval"] is True
    assert incident["proposed_action"] == "propose_schema_mapping"

    # 2. Query Incident Queue
    list_resp = client.get("/api/v1/incidents?status=PENDING")
    assert list_resp.status_code == 200
    pending_ids = [i["incident_id"] for i in list_resp.json()]
    assert inc_id in pending_ids

    # 3. Approve Incident via HITL
    app_resp = client.post(
        f"/api/v1/incidents/{inc_id}/approve",
        json={"approved_by": "lead_data_engineer", "notes": "Approved mapping customer_identifier -> customer_id"}
    )
    assert app_resp.status_code == 200
    resolved = app_resp.json()
    assert resolved["approval_status"] == "APPROVED"
    assert resolved["approved_by"] == "lead_data_engineer"
    assert resolved["remediation_success"] is True

    # 4. Verify Telemetry & Health Endpoints
    health_resp = client.get("/health")
    assert health_resp.status_code == 200
    assert health_resp.json()["status"] == "HEALTHY"

    metrics_resp = client.get("/metrics")
    assert metrics_resp.status_code == 200
    assert "etl_incidents_total" in metrics_resp.text
