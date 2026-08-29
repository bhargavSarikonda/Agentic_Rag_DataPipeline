import os
import json
import logging
from pathlib import Path
from typing import Optional
from agentic_engine.rag.vector_store import VectorStore, global_vector_store
from agentic_engine.logs.log_collector import LogCollector, log_collector
from agentic_engine.config import settings

logger = logging.getLogger(__name__)

class KnowledgeBaseIndexer:
    """Indexes runbooks, historical incidents, and system execution logs into the vector store."""

    def __init__(self, vector_store: Optional[VectorStore] = None):
        self.vector_store = vector_store or global_vector_store
        self.collector = log_collector

    def index_all(self, runbooks_dir: Optional[Path] = None, incidents_file: Optional[Path] = None):
        r_dir = runbooks_dir or settings.RUNBOOKS_DIR
        i_file = incidents_file or settings.INCIDENTS_FILE

        self.index_runbooks(r_dir)
        self.index_incidents(i_file)
        self.index_system_logs()
        logger.info(
            f"Knowledge Base Indexing Complete: "
            f"{len(self.vector_store.runbooks)} runbooks, "
            f"{len(self.vector_store.incidents)} incidents, "
            f"{len(self.vector_store.logs)} log chunks."
        )

    def index_runbooks(self, runbooks_dir: Path):
        if not os.path.exists(runbooks_dir):
            logger.warning(f"Runbooks directory {runbooks_dir} not found.")
            return

        for fname in os.listdir(runbooks_dir):
            if fname.endswith(".md"):
                fpath = os.path.join(runbooks_dir, fname)
                with open(fpath, "r", encoding="utf-8", errors="ignore") as f:
                    content = f.read()

                metadata = {
                    "document_type": "runbook",
                    "source": fname,
                    "filename": fname,
                    "title": fname.replace(".md", "").replace("_", " ").title()
                }
                self.vector_store.add_runbook(id=fname, text=content, metadata=metadata)
        logger.info(f"Indexed {len(self.vector_store.runbooks)} operational runbooks.")

    def index_incidents(self, incidents_file: Path):
        if not os.path.exists(incidents_file):
            logger.warning(f"Incidents file {incidents_file} not found.")
            return

        with open(incidents_file, "r", encoding="utf-8", errors="ignore") as f:
            incidents_data = json.load(f)

        for inc in incidents_data:
            inc_id = inc.get("incident_id", "UNKNOWN")
            text_repr = (
                f"Incident ID: {inc_id} | Failure Type: {inc.get('failure_type')} | "
                f"DAG: {inc.get('dag_id')} | Task: {inc.get('task_id')} | "
                f"Error: {inc.get('error')} | Root Cause: {inc.get('root_cause')} | "
                f"Resolution: {inc.get('resolution')} | Action: {inc.get('action')} | "
                f"Risk: {inc.get('risk_level')}"
            )
            metadata = {
                "document_type": "incident",
                "incident_id": inc_id,
                "failure_type": inc.get("failure_type"),
                "dag_id": inc.get("dag_id"),
                "task_id": inc.get("task_id"),
                "error": inc.get("error"),
                "root_cause": inc.get("root_cause"),
                "action": inc.get("action"),
                "risk_level": inc.get("risk_level", "MEDIUM")
            }
            self.vector_store.add_incident(id=inc_id, text=text_repr, metadata=metadata)
        logger.info(f"Indexed {len(self.vector_store.incidents)} historical incident records.")

    def index_system_logs(self):
        """Collects and indexes system execution logs across Airflow, Docker, and ETL pipelines."""
        all_logs = self.collector.collect_all_logs()
        total_indexed = 0

        for service, log_entries in all_logs.items():
            for idx, entry in enumerate(log_entries):
                chunk_id = f"LOG-{service.upper()}-{idx:04d}"
                text_repr = f"Service: {service} | Source: {entry.get('source_file', 'unknown')} | Log: {entry.get('raw_text')}"
                metadata = {
                    "document_type": "system_log",
                    "service": service,
                    "source_file": entry.get("source_file"),
                    "is_error": entry.get("is_error", False),
                    "timestamp": entry.get("timestamp")
                }
                self.vector_store.add_log(id=chunk_id, text=text_repr, metadata=metadata)
                total_indexed += 1

        logger.info(f"Indexed {total_indexed} system execution log chunks across services.")
