# ⚡ Multi-Agent RAG Self-Healing ETL Pipeline

[![Python](https://img.shields.io/badge/Python-3.10%2B%20%7C%203.11-3776AB?logo=python&logoColor=white)](https://www.python.org/)
[![Apache Airflow](https://img.shields.io/badge/Airflow-2.8%2B-017CEE?logo=apache-airflow&logoColor=white)](https://airflow.apache.org/)
[![LangGraph](https://img.shields.io/badge/LangGraph-Multi--Agent-FF6F00?logo=langchain&logoColor=white)](https://www.langchain.com/langgraph)
[![FastAPI](https://img.shields.io/badge/FastAPI-0.111%2B-009688?logo=fastapi&logoColor=white)](https://fastapi.tiangolo.com/)
[![Streamlit](https://img.shields.io/badge/Streamlit-HITL%20UI-FF4B4B?logo=streamlit&logoColor=white)](https://streamlit.io/)
[![ChromaDB](https://img.shields.io/badge/ChromaDB-Vector%20Store-purple?logo=databricks&logoColor=white)](https://www.trychroma.com/)
[![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)](https://www.docker.com/)
[![Tests](https://img.shields.io/badge/Tests-11%20Passed%20(100%25)-brightgreen?logo=pytest&logoColor=white)](https://pytest.org/)
[![License](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

An enterprise-grade, autonomous **Multi-Agent RAG Self-Healing ETL Ecosystem** orchestrated by **Apache Airflow**, powered by **Python**, coordinated with **LangGraph**, and featuring dedicated specialized agents for **Extract**, **Transform**, **Load**, and **Data Quality** stages with **Human-in-the-Loop (HITL)** governance and continuous vector memory learning.

---

## 📖 Table of Contents

1. [Executive Summary & Problem Statement](#-executive-summary--problem-statement)
2. [End-to-End Architectural Blueprint](#-end-to-end-architectural-blueprint)
3. [Specialized Stage Agents Breakdown](#-specialized-stage-agents-breakdown)
4. [LangGraph State Machine & Control Flow](#-langgraph-state-machine--control-flow)
5. [RAG Knowledge Base & Memory Engine](#-rag-knowledge-base--memory-engine)
6. [Human-in-the-Loop (HITL) Safety & Governance](#-human-in-the-loop-hitl-safety--governance)
7. [Complete Project Directory Tree & File Inventory](#-complete-project-directory-tree--file-inventory)
8. [Technology Stack Reference](#-technology-stack-reference)
9. [Quickstart & Setup Guide](#-quickstart--setup-guide)
10. [Master CLI Runner (`main.py`)](#-master-cli-runner-mainpy)
11. [Failure Simulator & Ground Truth Evaluation](#-failure-simulator--ground-truth-evaluation)
12. [Airflow Orchestration & Automated Failure Callbacks](#-airflow-orchestration--automated-failure-callbacks)
13. [Observability & Monitoring (Prometheus + Grafana)](#-observability--monitoring-prometheus--grafana)
14. [CI/CD Pipeline with GitHub Actions](#-cicd-pipeline-with-github-actions)
15. [Troubleshooting & FAQ](#-troubleshooting--faq)

---

## 🎯 Executive Summary & Problem Statement

Modern enterprise data platforms frequently suffer from brittle pipeline failures:
- **Source Ingestion Failures**: API rate limiting (`HTTP 429`), token expiration (`HTTP 401/403`), network timeouts, and object-store permission denials (`AccessDenied`).
- **Transformation & Schema Drift**: Renamed fields (`ColumnNotFoundException: customer_id`), missing keys, date/timestamp formatting anomalies, and unexpected duplicate records.
- **Target Loading & Database Conflicts**: PostgreSQL connection drops (`psycopg2.OperationalError: connection refused`), primary key / unique constraint collisions, and table lock deadlocks.
- **Data Quality Breaches**: Null rate spikes, out-of-bound numerical ranges, negative transaction totals, and distribution volume shifts.

Traditional approaches rely on static retries or manual on-call triage, leading to high **Mean Time to Remediation (MTTR)** and data downtime.

### Solution Overview
This ecosystem introduces an **Agentic AI Self-Healing Layer** that:
1. **Captures Failures Instantly**: Airflow `on_failure_callback` hooks stream failed task context, error traces, and log tails to the AI engine via webhooks.
2. **Specialized Stage Routing**: Routes errors to dedicated AI agents specialized in each ETL stage (**Extract**, **Transform**, **Load**, and **Data Quality**).
3. **RAG-Augmented Diagnosis**: Retrieves matching operational runbooks and historical incident resolutions from vector memory with 0% hallucination.
4. **Interactive HITL Approval**: Presents root cause analysis (RCA), confidence score, and interactive code/schema diffs on a modern **Streamlit UI**.
5. **Safe Automated Remediation**: Uses allowlisted tools and the **Airflow REST API** to apply patches and re-execute failed tasks without arbitrary shell execution.
6. **Continuous Memory Learning**: Automatically embeds accepted solutions into historical incident memory so the system gets smarter with every resolution.

---

## 🏛️ End-to-End Architectural Blueprint

```
┌──────────────────────────────────────────────────────────────────────────────────────────────────────────────┐
│                                            DATA & ORCHESTRATION PLANE                                        │
│                                                                                                              │
│      ┌─────────────────────────┐          ┌─────────────────────────┐          ┌─────────────────────────┐   │
│      │   Extract Stage Task    │ ───────> │  Transform Stage Task   │ ───────> │     Load Stage Task     │   │
│      │  (API / DB / S3 Source) │          │ (Polars/Pandas Cleaning)│          │ (PostgreSQL Warehouse)  │   │
│      └────────────┬────────────┘          └────────────┬────────────┘          └────────────┬────────────┘   │
│                   │                                    │                                    │                │
│                   │                Airflow Task Failure Callback                            │                │
└───────────────────┼────────────────────────────────────┼────────────────────────────────────┼────────────────┘
                    │                                    │                                    │
                    └────────────────────────────────────┼────────────────────────────────────┘
                                                         │ (Task Context, DAG ID, Error Trace, Log Tailing)
                                                         ▼
┌──────────────────────────────────────────────────────────────────────────────────────────────────────────────┐
│                                       AI CONTROL & REASONING PLANE (LangGraph)                               │
│                                                                                                              │
│                                       ┌─────────────────────────────┐                                        │
│                                       │   Master Supervisor Agent   │                                        │
│                                       │ (Triage, Router & Evaluator)│                                        │
│                                       └──────────────┬──────────────┘                                        │
│                                                      │                                                       │
│            ┌──────────────────────┬──────────────────┴──────────────────┬──────────────────────┐             │
│            ▼                      ▼                                     ▼                      ▼             │
│   ┌─────────────────┐    ┌─────────────────┐                   ┌─────────────────┐    ┌─────────────────┐    │
│   │  Extract Agent  │    │ Transform Agent │                   │   Load Agent    │    │  Quality Agent  │    │
│   │  (Source & API) │    │ (Schema & Drift)│                   │ (DB & Deadlock) │    │  (Anomalies)    │    │
│   └────────┬────────┘    └────────┬────────┘                   └────────┬────────┘    └────────┬────────┘    │
│            │                      │                                     │                      │             │
│            └──────────────────────┴──────────────────┬──────────────────┴──────────────────────┘             │
│                                                      │                                                       │
│                                                      ▼                                                       │
│                                       ┌─────────────────────────────┐                                        │
│                                       │      RAG Retrieval Hub      │                                        │
│                                       │ - ChromaDB / Vector Store   │                                        │
│                                       │ - 10 Operational Runbooks   │                                        │
│                                       │ - 392 Historical Incidents  │                                        │
│                                       └──────────────┬──────────────┘                                        │
│                                                      │                                                       │
│                                                      ▼                                                       │
│                                       ┌─────────────────────────────┐                                        │
│                                       │   Remediation Diff Engine   │                                        │
│                                       │ (Patch / Retry / Quarantine)│                                        │
│                                       └──────────────┬──────────────┘                                        │
└──────────────────────────────────────────────────────┼───────────────────────────────────────────────────────┘
                                                       │
                                                       ▼
┌──────────────────────────────────────────────────────────────────────────────────────────────────────────────┐
│                                      HUMAN-IN-THE-LOOP (HITL) GOVERNANCE                                     │
│                                                                                                              │
│   ┌──────────────────────────────────────────────────────────────────────────────────────────────────────┐   │
│   │                             Streamlit Interactive Approval Dashboard                                 │   │
│   │  - Real-time Incident Triage Queue with Risk Classification (LOW / MEDIUM / HIGH)                    │   │
│   │  - Root Cause Analysis (RCA) Summary with RAG Runbook Citations                                      │   │
│   │  - Side-by-Side Unified Code / Schema Diff Viewer                                                    │   │
│   │  - Actions:  [ APPROVE & APPLY ]    [ REJECT ]    [ CUSTOM EDIT & APPLY ]                            │   │
│   └──────────────────────────────────────────────────┬───────────────────────────────────────────────────┘   │
│                                                      │                                                       │
│                                  Multi-Channel Alert Notifications                                           │
│                       ┌──────────────────────────────┼──────────────────────────────┐                        │
│                       ▼                              ▼                              ▼                        │
│               [ Slack Webhook ]              [ MS Teams Card ]               [ SMTP Email ]                  │
└──────────────────────────────────────────────────────┼───────────────────────────────────────────────────────┘
                                                       │ User Approved
                                                       ▼
┌──────────────────────────────────────────────────────────────────────────────────────────────────────────────┐
│                                         SAFE SELF-HEALING EXECUTION PLANE                                    │
│                                                                                                              │
│     ┌────────────────────────────┐                              ┌──────────────────────────────────────┐     │
│     │ Allowlisted Patch Applier  │ ───────────────────────────> │ Airflow REST API Controller          │     │
│     │ (Atomic schema/code patch) │                              │ (Clear Task Instance & Trigger DAG)  │     │
│     └────────────────────────────┘                              └──────────────────┬───────────────────┘     │
│                                                                                    │                         │
│     ┌────────────────────────────┐                                                 │                         │
│     │ Continuous Vector Learner  │ <───────────────────────────────────────────────┘ (On Verified Success)   │
│     │ (Embed resolution in memory)                                                                           │
│     └────────────────────────────┘                                                                           │
└──────────────────────────────────────────────────────────────────────────────────────────────────────────────┘
```

---

## 🧩 Specialized Stage Agents Breakdown

| Stage Specialist | Target Tasks & Scope | Typical Error Signatures | Retrieval Runbook | Allowlisted Remediation Action | Risk Level |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **Extract Agent** | `extract_orders`, `fetch_api_data`, `s3_download` | `AccessDenied`, `HTTP 401`, `HTTP 429`, connection timeout | `permission_failure.md`, `docker_failure.md` | `retry_airflow_task` (exponential backoff) or `escalate` to SecOps | **HIGH / LOW** |
| **Transform Agent** | `transform_orders`, `clean_payments` | `ColumnNotFoundException: customer_id`, `DuplicateOrderException`, `DateParsingError` | `schema_failure.md`, `duplicate_data.md`, `date_parsing.md` | `propose_schema_mapping` (dynamic alias diff), `quarantine_duplicates` (DLQ isolation) | **MEDIUM / LOW** |
| **Load Agent** | `load_orders`, `write_warehouse` | `psycopg2.OperationalError: connection refused`, deadlock timeout | `database_failure.md` | `retry_airflow_task` (after health check validation), batch resizing | **LOW / MEDIUM** |
| **Quality Agent** | `validate_data`, `quality_checks` | `QualityThresholdBreachException`, null rate > 2%, negative amounts | `data_quality_failure.md`, `quality_threshold.md` | `quarantine_invalid_records` (filter corrupt rows into dead-letter table) | **MEDIUM** |
| **Supervisor Agent** | Master LangGraph entry point & coordinator | Unrouted exceptions, multi-stage cascading failures | Runbook Catalog + Incident DB | Directs triage to proper stage specialist, compiles RAG findings, calculates risk score | **DYNAMIC** |

---

## 🔄 LangGraph State Machine & Control Flow

The state transitions are governed by a compiled **LangGraph `StateGraph`** with a typed state schema:

```python
class AgentState(TypedDict):
    incident_id: str                      # Unique tracking identifier (e.g. INC-A1B2C3)
    dag_id: str                           # Airflow DAG identifier
    task_id: str                          # Airflow Task identifier
    run_id: str                           # Execution run identifier
    timestamp: str                        # Incident timestamp (ISO 8601)
    try_number: int                       # Task execution attempt
    error_message: str                    # Raw exception string
    log_content: str                      # Tail of execution log trace
    stage: Literal["extract", "transform", "load", "quality", "unknown"]
    failure_type: str                     # Standardized error classification
    target_script_path: Optional[str]     # Path to affected code file
    retrieved_runbooks: List[Dict[str, Any]] # Top matching operational runbooks
    retrieved_incidents: List[Dict[str, Any]]# Historical incident matches
    retrieval_sources: List[str]          # Cited sources & IDs
    root_cause: str                       # Detailed diagnostic explanation
    confidence_score: float               # Confidence rating (0.00 - 1.00)
    proposed_action: str                  # Action keyword (e.g. retry_airflow_task)
    proposed_patch: Optional[Dict[str, Any]] # Git-style diff or parameter payload
    remediation_details: Optional[Dict[str, Any]] # Execution metadata
    risk_level: Literal["LOW", "MEDIUM", "HIGH"]
    requires_human_approval: bool         # Enforces HITL governance
    approval_status: Literal["PENDING", "APPROVED", "REJECTED"]
    approved_by: Optional[str]            # User or system approver identifier
    approval_notes: Optional[str]         # Reviewer remarks
    execution_result: Optional[Dict[str, Any]] # Output of remediation execution
    remediation_success: bool             # Remediation outcome
    status_message: str                   # Human-readable progress message
```

### LangGraph Workflow Nodes
1. **`supervisor_triage`**: Analyzes the error trace, classifies the ETL stage, queries the Vector DB for matching runbooks/incidents, and generates the diagnostic report.
2. **`hitl_gate`**: Evaluates whether human approval is required, dispatches notification webhooks (Slack, MS Teams, Email), and holds the incident in `PENDING` status.
3. **`execute_remediation`**: Executes the approved allowlisted action (`retry_airflow_task`, `propose_schema_mapping`, `quarantine_duplicates`, or `escalate`).
4. **`continuous_learning`**: On verified task success, generates vector embeddings of the resolution and indexes it into the historical incident memory.

---

## 🧠 RAG Knowledge Base & Memory Engine

The RAG subsystem queries two indexed vector collections to ensure high accuracy and zero hallucinations:

### 1. Operational Runbooks Collection (10 Markdown Playbooks)
- `database_failure.md`: Transient connection refused vs persistent outage recovery.
- `schema_failure.md`: Column renaming, field drift, and schema evolution rules.
- `duplicate_data.md`: Duplicate batch handling and idempotency policies.
- `data_quality_failure.md`: Null threshold breaches and record quarantine.
- `permission_failure.md`: IAM / S3 / API token access denial and escalation.
- `date_parsing.md`: Multi-format timestamp parsing and timezone corrections.
- `docker_failure.md`: Container OOM and process crash recovery.
- `memory_failure.md`: Out-of-Memory (OOM) batch resizing strategies.
- `quality_threshold.md`: Statistical distribution tolerances.
- `human_approval_policy.md`: Mandatory review gates based on risk rating.

### 2. Historical Incident Memory Collection (392 Incident Records)
- Indexed past incidents from `incidents.json` containing incident IDs, error signatures, root cause analyses, actions taken, and resolution results.
- Provides precedent verification (e.g. matching `INC-001`, `INC-003`, `INC-004`) for high-confidence diagnostics.

### 3. Dual Embedding Provider Architecture
- **OpenAI / Azure OpenAI Mode**: Uses `text-embedding-3-small` when an API key is configured.
- **Deterministic Vectorizer (Offline Mode)**: SHA-256 trigonometric term-frequency vectorizer that runs 100% offline with zero external API dependencies.

---

## 🛡️ Human-in-the-Loop (HITL) Safety & Governance

To maintain production safety and regulatory compliance:
- **No Arbitrary Shell Execution**: The AI agent operates strictly through pre-approved, allowlisted tool interfaces (`retry_airflow_task`, `check_database_health`, `propose_schema_mapping`, `quarantine_duplicates`).
- **Interactive Diff Viewer**: Every code or schema adjustment generates a standard git-style unified diff shown in the Streamlit UI prior to execution.
- **Risk-Based Classification**:
  - `LOW`: Idempotent task retries (e.g., transient database connection refused).
  - `MEDIUM`: Schema mappings, column renames, and duplicate record quarantine.
  - `HIGH`: Permission denials, revoked tokens, and structural DDL modifications (requires manual engineer review).

---

## 📂 Complete Project Directory Tree & File Inventory

```
Agentic_Rag_DataPipeline/
├── docker-compose.yml                      # Full multi-container stack (Airflow, Postgres, Agent, UI, Prometheus, Grafana)
├── Dockerfile.airflow                      # Custom Airflow 2.8+ container with requirements
├── Dockerfile.agent                        # FastAPI Agent Service container
├── Dockerfile.dashboard                    # Streamlit HITL Approval UI container
├── requirements.txt                        # Unified project dependencies
├── .env.example                            # Configuration environment template
├── README.md                               # Comprehensive project documentation
├── main.py                                 # Master CLI orchestrator & failure simulator
│
├── agentic-etl-data/                       # Source Data, Knowledge Base & Fixtures
│   ├── README.md                           # Dataset documentation
│   ├── agent_test_cases.json               # Ground truth test cases (CASE001 - CASE004)
│   ├── bad_data/                           # Test fixtures (schema drift, duplicates, nulls, dates)
│   │   ├── corrupted_dates.csv
│   │   ├── duplicate_orders.csv
│   │   ├── failure_scenarios.csv
│   │   ├── invalid_amounts.csv
│   │   ├── null_customer_ids.csv
│   │   └── schema_changed_orders.csv
│   ├── incidents/
│   │   └── incidents.json                  # 392 Historical incident records for RAG memory
│   ├── logs/                               # Historical execution logs (airflow.log, etl_logs.json)
│   ├── runbooks/                           # 10 Operational runbooks (*.md)
│   └── source/                             # Primary clean datasets (customers, orders, payments)
│       ├── customers.csv                   # 10,000 customers
│       ├── orders.csv                      # 100,000 orders
│       ├── order_items.csv                 # 100,000 items
│       ├── payments.csv                    # 100,000 payments
│       └── products.csv                    # 1,000 products
│
├── agentic_engine/                         # Core LangGraph Multi-Agent RAG Engine
│   ├── config.py                           # Pydantic Settings & Environment configuration
│   ├── state.py                            # LangGraph AgentState TypedDict definition
│   ├── graph.py                            # Compiled LangGraph StateGraph workflow
│   ├── agents/                             # Stage Specialist AI Agents
│   │   ├── extract_agent.py                # Source & API diagnostics
│   │   ├── transform_agent.py              # Schema drift & transformation diagnostics
│   │   ├── load_agent.py                   # DB lock, PK/FK & DDL diagnostics
│   │   ├── quality_agent.py                # Anomaly & validation diagnostics
│   │   └── supervisor_agent.py             # LangGraph Coordinator, Router & Synthesizer
│   ├── rag/                                # Vector Search & Knowledge Retrieval
│   │   ├── embeddings.py                   # OpenAI / Azure / Deterministic embedding provider
│   │   ├── vector_store.py                 # ChromaDB dual-collection vector database
│   │   ├── indexer.py                      # Ingestion pipeline for runbooks & incidents
│   │   └── retriever.py                    # Multi-query semantic retriever with citations
│   ├── tools/                              # Explicit Allowlisted Safe Remediation Tools
│   │   ├── airflow_tools.py                # Airflow REST API (clear task, get logs, trigger DAG)
│   │   ├── database_tools.py               # PostgreSQL health checks & connection verification
│   │   └── patch_tools.py                  # Code diff generators & DLQ quarantine proposals
│   └── notifications/                      # Multi-Channel Alerting
│       └── notifier.py                     # Slack Webhook, MS Teams Card, and SMTP Email dispatchers
│
├── airflow/                                # Airflow Orchestration Layer
│   ├── dags/
│   │   ├── customer_orders_dag.py          # Primary 4-stage E-Commerce ETL DAG
│   │   └── plugins/
│   │       └── agentic_callbacks.py        # Airflow on_failure_callback webhook hook
│   └── logs/                               # Mounted volume for task execution logs
│
├── etl_pipeline/                           # Modular Python ETL Pipeline
│   ├── extractors/
│   │   ├── customer_extractor.py
│   │   ├── order_extractor.py
│   │   └── payment_extractor.py
│   ├── transformers/
│   │   └── order_transformer.py
│   ├── loaders/
│   │   └── postgres_loader.py
│   ├── quality/
│   │   └── data_validator.py
│   └── pipeline_runner.py                  # CLI pipeline runner with fixture support
│
├── api/                                    # FastAPI Backend Server
│   ├── main.py                             # API entry point with lifespan indexer & CORS
│   ├── schemas.py                          # Pydantic request/response schemas
│   └── routes/
│       ├── incidents.py                    # Webhook receiver, incident queue & approval endpoints
│       └── telemetry.py                    # Prometheus metrics scrape endpoint (/metrics)
│
├── streamlit_app/                          # Interactive Human-in-the-Loop (HITL) Dashboard
│   ├── app.py                              # Main dashboard application
│   └── styles/
│       └── custom.css                      # Custom dark-mode styling
│
├── monitoring/                             # Observability Configuration
│   ├── prometheus.yml                      # Prometheus scraper definition
│   └── grafana/
│       ├── provisioning/
│       │   ├── dashboards/dashboards.yml
│       │   └── datasources/datasources.yml
│       └── dashboards/
│           └── agentic_etl_dashboard.json  # Pre-configured Grafana telemetry dashboard
│
├── .github/
│   └── workflows/
│       └── ci.yml                          # GitHub Actions automated testing workflow
│
└── tests/                                  # Comprehensive Test Suite (100% Passing)
    ├── test_agent_test_cases.py            # Ground truth evaluations (CASE001 - CASE004)
    ├── test_stage_agents.py                # Extract, Transform, Load, Quality unit tests
    ├── test_rag_retrieval.py               # Vector indexing and semantic retrieval tests
    └── test_hitl_workflow.py               # End-to-end Airflow failure to HITL approval integration test
```

---

## 🛠️ Technology Stack Reference

| Layer | Technology | Spec | Purpose |
| :--- | :--- | :--- | :--- |
| **ETL Engine** | Python | 3.10+ / 3.11 | High-throughput data extraction, transformation, and database loading |
| **Data Processing** | Pandas / PyArrow / SQLAlchemy | 2.2+ / 15.0+ / 2.0+ | Data manipulation, schema validation, and database abstraction |
| **Orchestrator** | Apache Airflow | 2.8+ | DAG scheduling, task dependency management, and failure callbacks |
| **Agent Framework** | LangGraph / LangChain | 0.2+ / 1.3+ | StateGraph orchestration, multi-agent routing, and HITL gate state |
| **LLM Reasoning** | OpenAI / Azure OpenAI | GPT-4o / GPT-4o-mini | Root cause analysis, code diff synthesis, and diagnostic reasoning |
| **Embeddings** | OpenAI / Deterministic | `text-embedding-3-small` | Semantic embeddings for runbooks and incident memory |
| **Vector DB** | ChromaDB | 0.5+ / In-Memory | Vector store for operational runbooks and historical incident memories |
| **Backend API** | FastAPI / Uvicorn | 0.111+ / 0.30+ | Webhook ingestion from Airflow, incident management, and approval API |
| **Approval UI** | Streamlit | 1.36+ | Interactive review dashboard, code diff viewer, and 1-click execution |
| **Alerting** | Slack / MS Teams / SMTP | Webhook / AdaptiveCards / MIME | Multi-channel notifications with deep links to approval dashboard |
| **Observability** | Prometheus + Grafana | 2.52+ / 11.0+ | Real-time tracking of MTTR, approval latency, and self-healing success |
| **Containerization** | Docker + Docker Compose | 3.8 Spec | Multi-service local and cloud deployment |
| **CI/CD** | GitHub Actions | Ubuntu Runner | Automated linting, test suite execution, and validation |

---

## 🚀 Quickstart & Setup Guide

### 1. Configure Environment Variables
Copy `.env.example` to `.env`:
```bash
cp .env.example .env
```
Configure your environment parameters:
```env
# Optional LLM Key (leave empty to use deterministic offline embeddings)
OPENAI_API_KEY=sk-...
OPENAI_MODEL_NAME=gpt-4o-mini
OPENAI_EMBEDDING_MODEL=text-embedding-3-small

# Storage & Engine Paths
ETL_DATA_DIR=./agentic-etl-data
CHROMA_PERSIST_DIR=./agentic-etl-data/chroma_db

# Airflow Integration
AIRFLOW_BASE_URL=http://localhost:8080
AIRFLOW_USERNAME=admin
AIRFLOW_PASSWORD=admin
AGENT_API_URL=http://localhost:8000
```

---

### Option A: Local Python Execution (Recommended for Fast Dev)

1. **Activate Virtual Environment**:
   ```powershell
   # Windows PowerShell:
   .\.venv\Scripts\Activate.ps1
   # macOS/Linux:
   source .venv/bin/activate
   ```

2. **Install Dependencies**:
   ```bash
   pip install -r requirements.txt
   ```

3. **Launch the Master Runner**:
   ```bash
   python main.py --all
   ```
   This command automatically indexes the RAG knowledge base and boots both the **FastAPI Agent Server** (`http://localhost:8000`) and the **Streamlit HITL UI** (`http://localhost:8501`).

---

### Option B: Full Stack Multi-Container Docker Deployment

Start all services (Airflow Webserver, Airflow Scheduler, PostgreSQL, FastAPI Agent, Streamlit HITL UI, Prometheus, Grafana):

```bash
docker compose up -d
```

#### Service Access Endpoints:
- 🖥️ **Streamlit HITL Approval UI**: [http://localhost:8501](http://localhost:8501)
- 🌪️ **Apache Airflow Webserver**: [http://localhost:8080](http://localhost:8080) (`admin` / `admin`)
- ⚡ **FastAPI Interactive Docs**: [http://localhost:8000/docs](http://localhost:8000/docs)
- 📈 **Prometheus Metrics Engine**: [http://localhost:9090](http://localhost:9090)
- 📊 **Grafana Telemetry Dashboard**: [http://localhost:3000](http://localhost:3000) (`admin` / `admin`)

---

## ⚡ Master CLI Runner (`main.py`)

The root [`main.py`](file:///c:/Users/bharg/OneDrive/Desktop/Agentic_Rag_DataPipeline/main.py) provides a unified CLI and interactive menu:

```bash
# Launch both FastAPI Backend and Streamlit HITL UI
python main.py --all

# Launch Streamlit HITL UI only (Port 8501)
python main.py --ui

# Launch FastAPI Agent Backend only (Port 8000)
python main.py --api

# Run Clean Source Python ETL Pipeline
python main.py --etl

# Simulate Failure Scenario (CASE001 - CASE004)
python main.py --simulate CASE002

# Re-index RAG Knowledge Base & Incident Memory
python main.py --index

# Run Full 11-Test Pytest Suite
python main.py --test
```

If run without arguments (`python main.py`), an interactive terminal menu will be displayed.

---

## 🧪 Failure Simulator & Ground Truth Evaluation

### Run Test Suite
```bash
python -m pytest tests/ -v
```

### Verification Output:
```text
============================= test session starts =============================
platform win32 -- Python 3.10.11, pytest-9.1.1
collected 11 items

tests/test_agent_test_cases.py::test_ground_truth_case_eval[case0] PASSED [  9%]
tests/test_agent_test_cases.py::test_ground_truth_case_eval[case1] PASSED [ 18%]
tests/test_agent_test_cases.py::test_ground_truth_case_eval[case2] PASSED [ 27%]
tests/test_agent_test_cases.py::test_ground_truth_case_eval[case3] PASSED [ 36%]
tests/test_hitl_workflow.py::test_airflow_failure_to_hitl_approval_lifecycle PASSED [ 45%]
tests/test_rag_retrieval.py::test_kb_indexing_and_retrieval PASSED       [ 54%]
tests/test_stage_agents.py::test_extract_agent_permission_denied PASSED  [ 63%]
tests/test_stage_agents.py::test_transform_agent_schema_drift PASSED     [ 72%]
tests/test_stage_agents.py::test_transform_agent_duplicates PASSED       [ 81%]
tests/test_stage_agents.py::test_load_agent_db_refused PASSED            [ 90%]
tests/test_stage_agents.py::test_quality_agent_null_spike PASSED         [100%]

============================= 11 passed in 10.11s =============================
```

### Ground Truth Evaluation Matrix

| Case ID | Simulated Error Signature | Stage Agent | Retrieved Runbook & Incident | Remediation Action | Risk | Approval | Test Result |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **CASE001** | `psycopg2.OperationalError: connection refused` | `LoadAgent` | `database_failure.md`, `INC-001` | `retry_airflow_task` | **LOW** | Required | ✅ PASSED |
| **CASE002** | `ColumnNotFoundException: customer_id` | `TransformAgent` | `schema_failure.md`, `INC-003` | `propose_schema_mapping` | **MEDIUM** | Required | ✅ PASSED |
| **CASE003** | `DuplicateOrderException: Duplicate primary keys detected` | `TransformAgent` | `duplicate_data.md`, `INC-004` | `quarantine_duplicates` | **LOW** | Required | ✅ PASSED |
| **CASE004** | `AccessDenied: S3 bucket or API token 401/403` | `ExtractAgent` | `permission_failure.md`, `INC-007` | `escalate` | **HIGH** | Required | ✅ PASSED |

---

## 🌪️ Airflow Orchestration & Automated Failure Callbacks

Airflow task failures automatically trigger [`plugins/agentic_callbacks.py`](file:///c:/Users/bharg/OneDrive/Desktop/Agentic_Rag_DataPipeline/airflow/dags/plugins/agentic_callbacks.py).

### How the Callback Operates:
1. When any DAG task fails, Airflow invokes `agentic_failure_callback(context)`.
2. Extracts task runtime metadata: `dag_id`, `task_id`, `run_id`, `try_number`, and execution timestamp.
3. Reads the tail of the task execution log file.
4. Dispatches an HTTP `POST` payload to FastAPI `/api/v1/incidents/webhook`.
5. The LangGraph supervisor ingests the webhook, performs RAG retrieval, and generates a remediation proposal ready in the Streamlit UI queue.

---

## 📊 Observability & Monitoring (Prometheus + Grafana)

The FastAPI backend exposes Prometheus metrics at `/metrics`:
- `etl_incidents_total{stage="...", failure_type="...", risk_level="..."}`: Total incident count triaged by stage.
- `hitl_approvals_total{status="APPROVED|REJECTED"}`: Reviewer decision counters.
- `self_healing_success_total{action="..."}`: Count of successfully executed auto-remediations.
- `agent_diagnosis_duration_seconds`: Histogram measuring LangGraph diagnostic latency.

Pre-provisioned dashboards in Grafana visualize:
- 📉 **Mean Time to Remediation (MTTR)** trends
- 🤖 **Auto-Remediation vs Manual Escalation** ratios
- 🔍 **Incident Distribution by Stage & Failure Type**
- ⏱️ **Reviewer Approval Latencies**

---

## 🔄 CI/CD Pipeline with GitHub Actions

The repository includes a complete automated CI workflow defined at [`.github/workflows/ci.yml`](file:///c:/Users/bharg/OneDrive/Desktop/Agentic_Rag_DataPipeline/.github/workflows/ci.yml) that executes:
1. Environment setup on Ubuntu runners with Python 3.11.
2. Dependency caching and installation via `pip`.
3. Automated test execution across all stage agents, RAG vector retrieval, and ground truth failure cases.

---

## 💡 Troubleshooting & FAQ

#### Q: How do I run pipeline scripts directly without getting `ModuleNotFoundError: No module named 'etl_pipeline'`?
**A:** Always execute modules with the `-m` flag from the project root:
```powershell
python -m etl_pipeline.pipeline_runner --stage all
```
Or ensure `.venv` is activated.

#### Q: Does this require an active OpenAI API Key?
**A:** No. If `OPENAI_API_KEY` is not provided or set to a placeholder, the system automatically falls back to its built-in **Deterministic Vector Provider**, ensuring vector indexing, semantic search, and test suite execution run 100% offline.

#### Q: How is arbitrary code execution prevented?
**A:** The agent is constrained to predefined, allowlisted tools in `agentic_engine/tools/` (`retry_airflow_task`, `propose_schema_mapping`, `quarantine_duplicates`, `check_database_health`, `escalate`). No unvalidated shell commands or raw Python `eval()` calls are executed.

---

## 📜 License

This project is licensed under the MIT License. See [LICENSE](LICENSE) for details.
