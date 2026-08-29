import logging
from typing import Dict, Any, List
from agentic_engine.rag.vector_store import VectorStore, global_vector_store
from agentic_engine.rag.indexer import KnowledgeBaseIndexer

logger = logging.getLogger(__name__)

class RAGRetriever:
    """RAG retriever searching across operational runbooks, historical incidents, and system logs."""

    def __init__(self, vector_store: VectorStore = global_vector_store):
        self.vector_store = vector_store
        # Auto-index if not already populated
        if len(self.vector_store.runbooks) == 0:
            indexer = KnowledgeBaseIndexer(self.vector_store)
            indexer.index_all()

    def retrieve(self, query: str, top_runbooks: int = 2, top_incidents: int = 3, top_logs: int = 3) -> Dict[str, Any]:
        """Performs multi-collection retrieval for a diagnostic query."""
        runbook_matches = self.vector_store.search_runbooks(query, top_k=top_runbooks)
        incident_matches = self.vector_store.search_incidents(query, top_k=top_incidents)
        log_matches = self.vector_store.search_logs(query, top_k=top_logs)

        sources = []
        for r in runbook_matches:
            src = r["metadata"].get("source", r["id"])
            if src not in sources:
                sources.append(src)

        for inc in incident_matches:
            inc_id = inc["metadata"].get("incident_id", inc["id"])
            if inc_id not in sources:
                sources.append(inc_id)

        for lg in log_matches:
            svc = lg["metadata"].get("service", "log")
            src_f = lg["metadata"].get("source_file", lg["id"])
            sources.append(f"{svc}://{src_f}")

        return {
            "query": query,
            "runbooks": runbook_matches,
            "incidents": incident_matches,
            "correlated_logs": log_matches,
            "sources": sources
        }
