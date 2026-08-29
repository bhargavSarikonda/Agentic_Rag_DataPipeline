import time
from fastapi import APIRouter, Response
from prometheus_client import Counter, Histogram, generate_latest, CONTENT_TYPE_LATEST

router = APIRouter()

# Prometheus Metrics
INCIDENTS_TOTAL = Counter(
    "etl_incidents_total",
    "Total number of ETL incidents received",
    ["stage", "failure_type", "risk_level"]
)

APPROVALS_TOTAL = Counter(
    "hitl_approvals_total",
    "Total Human-in-the-Loop approval decisions",
    ["status"]
)

SELF_HEALING_SUCCESS = Counter(
    "self_healing_success_total",
    "Total successful autonomous self-healing actions",
    ["action"]
)

DIAGNOSIS_DURATION = Histogram(
    "agent_diagnosis_duration_seconds",
    "Time spent in LangGraph multi-agent diagnostic RAG triage"
)

@router.get("/metrics")
def get_metrics():
    """Prometheus metrics scrape endpoint."""
    return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)
