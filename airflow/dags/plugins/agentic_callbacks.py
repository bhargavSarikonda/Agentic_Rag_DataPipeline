import os
import json
import logging
import requests
from datetime import datetime
from typing import Dict, Any

logger = logging.getLogger("airflow.agentic_callback")

AGENT_API_URL = os.getenv("AGENT_API_URL", "http://agent-api:8000/api/v1/airflow-failure")

def extract_log_tail(context: Dict[str, Any], max_lines: int = 50) -> str:
    """Extract the tail of the log from the task instance context."""
    ti = context.get("task_instance")
    try:
        if ti and hasattr(ti, "log_filepath") and os.path.exists(ti.log_filepath):
            with open(ti.log_filepath, "r", encoding="utf-8", errors="ignore") as f:
                lines = f.readlines()
                return "".join(lines[-max_lines:])
    except Exception as e:
        logger.warning(f"Could not read log file from disk: {e}")

    # Fallback to exception message from context
    exception = context.get("exception")
    if exception:
        return str(exception)
    return "No explicit log trace found in task instance."

def agentic_failure_callback(context: Dict[str, Any]):
    """
    Airflow on_failure_callback hook that sends failed task details,
    DAG ID, task ID, execution date, and log traces to the Agentic RAG engine.
    """
    ti = context.get("task_instance")
    dag = context.get("dag")
    dag_id = dag.dag_id if dag else (ti.dag_id if ti else "unknown_dag")
    task_id = ti.task_id if ti else "unknown_task"
    execution_date = str(context.get("execution_date", datetime.utcnow().isoformat()))
    run_id = context.get("run_id", "unknown_run")
    exception = context.get("exception")
    error_message = str(exception) if exception else "Task failed with unhandled exception"
    log_tail = extract_log_tail(context)

    payload = {
        "dag_id": dag_id,
        "task_id": task_id,
        "run_id": run_id,
        "execution_date": execution_date,
        "error_message": error_message,
        "log_content": log_tail,
        "timestamp": datetime.utcnow().isoformat(),
        "try_number": ti.try_number if ti else 1
    }

    # Append live log to airflow.log for real-time tracking
    try:
        log_file_path = "/opt/airflow/agentic-etl-data/logs/airflow.log"
        if not os.path.exists(log_file_path):
            log_file_path = os.path.join(os.getcwd(), "agentic-etl-data", "logs", "airflow.log")
        if os.path.exists(os.path.dirname(log_file_path)):
            with open(log_file_path, "a", encoding="utf-8") as f:
                f.write(f"[{datetime.utcnow().strftime('%Y-%m-%dT%H:%M:%S')}] [ERROR] dag={dag_id} task={task_id} run_id={run_id} status=FAILED | {error_message}\n")
    except Exception as e:
        logger.warning(f"Could not append to airflow.log: {e}")

    logger.info(f"Triggering Agentic RAG failure diagnosis for {dag_id}.{task_id}...")

    try:
        response = requests.post(
            AGENT_API_URL,
            json=payload,
            timeout=10,
            headers={"Content-Type": "application/json"}
        )
        if response.status_code in (200, 201, 202):
            result = response.json()
            logger.info(f"Agentic RAG triggered successfully! Incident ID: {result.get('incident_id')}")
        else:
            logger.error(f"Agentic API returned error status {response.status_code}: {response.text}")
    except Exception as e:
        logger.error(f"Failed communicating with Agentic RAG API at {AGENT_API_URL}: {e}")
