import pytest
from agentic_engine.rag.indexer import KnowledgeBaseIndexer
from agentic_engine.rag.retriever import RAGRetriever
from agentic_engine.rag.vector_store import VectorStore

def test_kb_indexing_and_retrieval():
    vs = VectorStore()
    indexer = KnowledgeBaseIndexer(vector_store=vs)
    indexer.index_all()

    assert len(vs.runbooks) >= 10, f"Expected at least 10 runbooks, found {len(vs.runbooks)}"
    assert len(vs.incidents) >= 30, f"Expected incidents indexed, found {len(vs.incidents)}"

    retriever = RAGRetriever(vector_store=vs)

    # Test Database Query
    res_db = retriever.retrieve("psycopg2.OperationalError: connection refused")
    sources_db = [r["id"] for r in res_db["runbooks"]]
    assert "database_failure.md" in sources_db

    # Test Schema Drift Query
    res_schema = retriever.retrieve("ColumnNotFoundException: customer_id")
    sources_schema = [r["id"] for r in res_schema["runbooks"]]
    assert "schema_failure.md" in sources_schema

    # Test Duplicate Query
    res_dup = retriever.retrieve("DuplicateOrderException")
    sources_dup = [r["id"] for r in res_dup["runbooks"]]
    assert "duplicate_data.md" in sources_dup
