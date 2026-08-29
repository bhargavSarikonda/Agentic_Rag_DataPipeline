"""
⚡ Master Runner for Multi-Agent RAG Self-Healing ETL Pipeline
-----------------------------------------------------------------
Orchestrates and launches all system components:
- FastAPI Agentic RAG Webhook & Incident API (Port 8000)
- Streamlit Human-in-the-Loop (HITL) Approval Dashboard (Port 8501)
- ETL Pipeline (Extract, Validate, Transform, Load)
- Automated Failure Simulation & Diagnostic Triage
- Knowledge Base Vector Indexing
- Pytest Automated Test Suite Execution
"""

import os
import sys
import time
import signal
import webbrowser
import subprocess
import argparse
import logging
from pathlib import Path

# Add project root to sys.path
BASE_DIR = Path(__file__).resolve().parent
sys.path.insert(0, str(BASE_DIR))

# Ensure UTF-8 output on Windows consoles
if sys.platform == "win32":
    try:
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
        sys.stderr.reconfigure(encoding="utf-8", errors="replace")
    except Exception:
        pass

# Configure root logger
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    datefmt="%H:%M:%S"
)
logger = logging.getLogger("AgenticETL.Master")

def print_banner():
    banner = """
 ==============================================================================
   ⚡ MULTI-AGENT RAG SELF-HEALING ETL PIPELINE ⚡
   Specialized Stage Agents • LangGraph • Airflow • Vector Memory • HITL UI
 ==============================================================================
    """
    print(banner)

def get_python_exec() -> str:
    """Returns the virtual environment Python interpreter if present, else sys.executable."""
    venv_py = BASE_DIR / ".venv" / "Scripts" / "python.exe"
    if venv_py.exists():
        return str(venv_py)
    return sys.executable

def get_streamlit_exec() -> str:
    """Returns the Streamlit executable path."""
    venv_streamlit = BASE_DIR / ".venv" / "Scripts" / "streamlit.exe"
    if venv_streamlit.exists():
        return str(venv_streamlit)
    return "streamlit"

def run_index():
    """Indexes all operational runbooks and historical incidents into Vector DB."""
    logger.info("📚 Indexing Knowledge Base (10 Runbooks + 392 Historical Incidents)...")
    from agentic_engine.rag.indexer import KnowledgeBaseIndexer
    indexer = KnowledgeBaseIndexer()
    indexer.index_all()
    logger.info("✅ Knowledge Base Vector Indexing complete!")

def run_etl(fixture: str = None, deduplicate: bool = False, quarantine_dlq: bool = False):
    """Executes the Python ETL pipeline (Extract -> Validate -> Transform -> Load)."""
    logger.info(f"🔄 Running Python ETL Pipeline (fixture={fixture})...")
    from etl_pipeline.pipeline_runner import run_full_pipeline
    run_full_pipeline(fixture=fixture, deduplicate=deduplicate, quarantine_dlq=quarantine_dlq)

def run_tests():
    """Executes the complete Pytest verification test suite."""
    logger.info("🧪 Running Pytest Verification Test Suite (11 Tests)...")
    py_exec = get_python_exec()
    cmd = [py_exec, "-m", "pytest", "tests/", "-v"]
    res = subprocess.run(cmd, cwd=str(BASE_DIR))
    if res.returncode == 0:
        logger.info("🎉 All 11 tests passed successfully!")
    else:
        logger.error(f"❌ Test suite finished with exit code {res.returncode}")

def run_simulation(case_id: str = "CASE002"):
    """Simulates an Airflow failure and passes it to the LangGraph AI Engine."""
    logger.info(f"⚡ Simulating Failure Test Case: {case_id}...")
    import json
    from agentic_engine.state import AgentState
    from agentic_engine.graph import agentic_workflow
    from agentic_engine.rag.indexer import KnowledgeBaseIndexer

    indexer = KnowledgeBaseIndexer()
    indexer.index_all()

    test_cases_file = BASE_DIR / "agentic-etl-data" / "agent_test_cases.json"
    with open(test_cases_file, "r", encoding="utf-8") as f:
        cases = {c["case_id"]: c for c in json.load(f)}

    case = cases.get(case_id.upper(), cases["CASE002"])
    current_time = time.strftime("%Y-%m-%dT%H:%M:%S")

    task_map = {
        "CASE001": "load_orders",
        "CASE002": "transform_orders",
        "CASE003": "transform_orders",
        "CASE004": "extract_orders"
    }

    # Append to live airflow.log
    log_file_path = BASE_DIR / "agentic-etl-data" / "logs" / "airflow.log"
    if log_file_path.exists():
        with open(log_file_path, "a", encoding="utf-8") as f:
            f.write(f"[{current_time}] [ERROR] dag=customer_orders task={task_map.get(case_id, 'transform_orders')} run_id=sim__{case_id}_{int(time.time())} status=FAILED | {case['failure']}\n")

    state: AgentState = {
        "incident_id": f"SIM-{case_id}",
        "dag_id": "customer_orders",
        "task_id": task_map.get(case_id, "transform_orders"),
        "run_id": f"manual_sim_{int(time.time())}",
        "timestamp": time.strftime("%Y-%m-%dT%H:%M:%S"),
        "try_number": 1,
        "error_message": case["failure"],
        "log_content": f"Simulated execution log: {case['failure']}",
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

    diagnosed = agentic_workflow.invoke(state)

    print("\n" + "="*70)
    print(f"🎯 SIMULATION DIAGNOSTIC REPORT: {case_id}")
    print("="*70)
    print(f"• Incident ID:       {diagnosed['incident_id']}")
    print(f"• Triaged Stage:     {diagnosed['stage'].upper()} (Handled by {diagnosed['stage'].capitalize()}Agent)")
    print(f"• Failure Type:      {diagnosed['failure_type']}")
    print(f"• Target Script:     {diagnosed.get('target_script_path', 'etl_pipeline/transformers/order_transformer.py')}")
    print(f"• Root Cause:        {diagnosed['root_cause']}")
    print(f"• Confidence Score:  {diagnosed['confidence_score']*100:.1f}%")
    print(f"• Proposed Action:   {diagnosed['proposed_action']}")
    print(f"• Risk Level:        {diagnosed['risk_level']}")
    print(f"• Retrieved Sources: {', '.join(diagnosed['retrieval_sources'])}")
    if diagnosed.get("proposed_patch") and "diff_preview" in diagnosed["proposed_patch"]:
        print(f"\n--- Proposed Code/Schema Patch on {diagnosed.get('target_script_path', 'target file')} ---")
        print(diagnosed["proposed_patch"]["diff_preview"])
    print("="*70 + "\n")

def start_full_stack():
    """Starts both FastAPI Agent Backend and Streamlit Dashboard concurrently."""
    py_exec = get_python_exec()
    st_exec = get_streamlit_exec()

    logger.info("🚀 Initializing Knowledge Base...")
    run_index()

    logger.info("🌐 Launching FastAPI Agent Backend on http://localhost:8000 ...")
    api_cmd = [py_exec, "-m", "uvicorn", "api.main:app", "--host", "0.0.0.0", "--port", "8000"]
    api_proc = subprocess.Popen(api_cmd, cwd=str(BASE_DIR))

    time.sleep(2)

    logger.info("🖥️ Launching Streamlit Human-in-the-Loop UI on http://localhost:8501 ...")
    st_cmd = [st_exec, "run", "streamlit_app/app.py", "--server.port=8501", "--server.headless=false"]
    st_proc = subprocess.Popen(st_cmd, cwd=str(BASE_DIR))

    logger.info("✨ Opening Web Browser...")
    time.sleep(2)
    webbrowser.open("http://localhost:8501")

    print("\n" + "="*70)
    print(" 🟢 SYSTEM RUNNING IN LIVE MODE")
    print(" • Streamlit HITL Dashboard:  http://localhost:8501")
    print(" • FastAPI Webhook & Docs:   http://localhost:8000/docs")
    print(" • Prometheus Metrics:        http://localhost:8000/metrics")
    print(" Press Ctrl+C to stop all services.")
    print("="*70 + "\n")

    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        logger.info("\n🛑 Shutting down services...")
        api_proc.terminate()
        st_proc.terminate()
        logger.info("👋 All processes terminated.")

def interactive_menu():
    """Displays an interactive terminal menu if no CLI flags were passed."""
    print_banner()
    print("Select an option to run:")
    print(" [1] 🚀 Start Full System (FastAPI Backend + Streamlit HITL UI)")
    print(" [2] 🖥️ Start Streamlit HITL Approval Dashboard Only (Port 8501)")
    print(" [3] 🌐 Start FastAPI Agent API Server Only (Port 8000)")
    print(" [4] 🔄 Run Python ETL Pipeline (Clean Source Ingestion)")
    print(" [5] ⚡ Simulate Failure & AI Self-Healing (CASE001 - CASE004)")
    print(" [6] 📚 Index RAG Knowledge Base & Incident Memory")
    print(" [7] 🧪 Run Automated Pytest Test Suite (11 Tests)")
    print(" [0] ❌ Exit")
    print("-" * 70)

    choice = input("Enter choice [1-7, 0]: ").strip()
    if choice == "1":
        start_full_stack()
    elif choice == "2":
        st_exec = get_streamlit_exec()
        subprocess.run([st_exec, "run", "streamlit_app/app.py", "--server.port=8501"], cwd=str(BASE_DIR))
    elif choice == "3":
        py_exec = get_python_exec()
        subprocess.run([py_exec, "-m", "uvicorn", "api.main:app", "--host", "0.0.0.0", "--port", "8000", "--reload"], cwd=str(BASE_DIR))
    elif choice == "4":
        run_etl()
    elif choice == "5":
        c_id = input("Enter Case ID [CASE001, CASE002, CASE003, CASE004] (default CASE002): ").strip() or "CASE002"
        run_simulation(c_id)
    elif choice == "6":
        run_index()
    elif choice == "7":
        run_tests()
    elif choice == "0":
        print("Goodbye!")
        sys.exit(0)
    else:
        print("Invalid selection. Exiting.")

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Master Runner for Multi-Agent RAG ETL Pipeline")
    parser.add_argument("--all", action="store_true", help="Start full stack (FastAPI + Streamlit UI)")
    parser.add_argument("--api", action="store_true", help="Start FastAPI Agent Server only")
    parser.add_argument("--ui", action="store_true", help="Start Streamlit HITL UI only")
    parser.add_argument("--etl", action="store_true", help="Run Python ETL Pipeline")
    parser.add_argument("--test", action="store_true", help="Run Pytest Test Suite")
    parser.add_argument("--index", action="store_true", help="Index Knowledge Base into Vector Store")
    parser.add_argument("--simulate", type=str, nargs="?", const="CASE002", help="Simulate a failure test case (e.g. CASE001, CASE002, CASE003, CASE004)")

    args = parser.parse_args()

    if args.all:
        print_banner()
        start_full_stack()
    elif args.api:
        py_exec = get_python_exec()
        subprocess.run([py_exec, "-m", "uvicorn", "api.main:app", "--host", "0.0.0.0", "--port", "8000", "--reload"], cwd=str(BASE_DIR))
    elif args.ui:
        st_exec = get_streamlit_exec()
        subprocess.run([st_exec, "run", "streamlit_app/app.py", "--server.port=8501"], cwd=str(BASE_DIR))
    elif args.etl:
        run_etl()
    elif args.test:
        run_tests()
    elif args.index:
        run_index()
    elif args.simulate:
        run_simulation(args.simulate)
    else:
        interactive_menu()
