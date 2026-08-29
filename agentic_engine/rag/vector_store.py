import os
import json
import logging
import numpy as np
from typing import List, Dict, Any, Optional
from agentic_engine.rag.embeddings import EmbeddingProvider

logger = logging.getLogger(__name__)

class VectorItem:
    def __init__(self, id: str, text: str, vector: List[float], metadata: Dict[str, Any]):
        self.id = id
        self.text = text
        self.vector = np.array(vector, dtype=np.float32)
        self.metadata = metadata

class VectorStore:
    """Vector database implementation with multi-collection support for runbooks, incidents, and system logs."""

    def __init__(self):
        self.embedding_provider = EmbeddingProvider()
        self.runbooks: List[VectorItem] = []
        self.incidents: List[VectorItem] = []
        self.logs: List[VectorItem] = []

    def add_runbook(self, id: str, text: str, metadata: Dict[str, Any]):
        vec = self.embedding_provider.embed_query(text)
        item = VectorItem(id=id, text=text, vector=vec, metadata=metadata)
        self.runbooks.append(item)

    def add_incident(self, id: str, text: str, metadata: Dict[str, Any]):
        vec = self.embedding_provider.embed_query(text)
        item = VectorItem(id=id, text=text, vector=vec, metadata=metadata)
        self.incidents.append(item)

    def add_log(self, id: str, text: str, metadata: Dict[str, Any]):
        vec = self.embedding_provider.embed_query(text)
        item = VectorItem(id=id, text=text, vector=vec, metadata=metadata)
        self.logs.append(item)

    def search_runbooks(self, query: str, top_k: int = 3) -> List[Dict[str, Any]]:
        return self._cosine_search(query, self.runbooks, top_k)

    def search_incidents(self, query: str, top_k: int = 5) -> List[Dict[str, Any]]:
        return self._cosine_search(query, self.incidents, top_k)

    def search_logs(self, query: str, top_k: int = 5) -> List[Dict[str, Any]]:
        return self._cosine_search(query, self.logs, top_k)

    def _cosine_search(self, query: str, collection: List[VectorItem], top_k: int) -> List[Dict[str, Any]]:
        if not collection:
            return []

        q_vec = np.array(self.embedding_provider.embed_query(query), dtype=np.float32)
        q_norm = np.linalg.norm(q_vec)
        if q_norm == 0:
            q_norm = 1.0

        scores = []
        for item in collection:
            i_norm = np.linalg.norm(item.vector)
            if i_norm == 0:
                i_norm = 1.0
            similarity = float(np.dot(q_vec, item.vector) / (q_norm * i_norm))
            scores.append((similarity, item))

        scores.sort(key=lambda x: x[0], reverse=True)
        results = []
        for score, item in scores[:top_k]:
            results.append({
                "id": item.id,
                "text": item.text,
                "metadata": item.metadata,
                "score": score
            })
        return results

# Singleton instance for shared retrieval
global_vector_store = VectorStore()
