import os
import hashlib
import numpy as np
from typing import List
import logging

logger = logging.getLogger(__name__)

class EmbeddingProvider:
    """Provides embedding vectors using OpenAI, Azure OpenAI, or a deterministic fallback."""

    def __init__(self):
        self.openai_key = os.getenv("OPENAI_API_KEY", "")
        self.azure_key = os.getenv("AZURE_OPENAI_API_KEY", "")
        self.client = None

        if self.openai_key and self.openai_key != "your_openai_api_key_here":
            try:
                from openai import OpenAI
                self.client = OpenAI(api_key=self.openai_key)
                self.model = os.getenv("OPENAI_EMBEDDING_MODEL", "text-embedding-3-small")
                logger.info("Using OpenAI Embeddings client.")
            except Exception as e:
                logger.warning(f"Failed to initialize OpenAI client: {e}. Using deterministic embeddings.")
        elif self.azure_key:
            try:
                from openai import AzureOpenAI
                self.client = AzureOpenAI(
                    api_key=self.azure_key,
                    azure_endpoint=os.getenv("AZURE_OPENAI_ENDPOINT", ""),
                    api_version=os.getenv("AZURE_OPENAI_API_VERSION", "2024-02-15-preview")
                )
                self.model = os.getenv("AZURE_OPENAI_DEPLOYMENT_NAME", "text-embedding-3-small")
                logger.info("Using Azure OpenAI Embeddings client.")
            except Exception as e:
                logger.warning(f"Failed to initialize Azure OpenAI client: {e}. Using deterministic embeddings.")

    def embed_documents(self, texts: List[str]) -> List[List[float]]:
        if self.client:
            try:
                response = self.client.embeddings.create(input=texts, model=self.model)
                return [item.embedding for item in response.data]
            except Exception as e:
                logger.warning(f"Remote embedding call failed: {e}. Falling back to deterministic embeddings.")

        return [self._deterministic_embed(t) for t in texts]

    def embed_query(self, text: str) -> List[float]:
        return self.embed_documents([text])[0]

    def _deterministic_embed(self, text: str, dim: int = 384) -> List[float]:
        """Deterministic hashing-based embedding vector for offline testing & resilience."""
        clean_text = text.lower().strip()
        words = clean_text.split()
        vec = np.zeros(dim, dtype=np.float32)

        # Keyword boosts for critical ETL terms to ensure semantic search accuracy
        keywords = {
            "psycopg2": 0, "operationalerror": 1, "connection refused": 2, "timeout": 3,
            "columnnotfoundexception": 4, "customer_id": 5, "schema": 6, "drift": 7,
            "duplicateorderexception": 8, "duplicate": 9, "quarantine": 10, "orders": 11,
            "accessdenied": 12, "permission": 13, "s3": 14, "iam": 15,
            "dateparsingerror": 16, "corrupted": 17, "datetime": 18, "timestamp": 19,
            "qualitythresholdbreachexception": 20, "null": 21, "negative": 22, "anomaly": 23,
            "docker": 24, "container": 25, "restart": 26, "oom": 27, "memory": 28
        }

        for kw, idx in keywords.items():
            if kw in clean_text:
                vec[idx % dim] += 5.0

        for word in words:
            h = int(hashlib.md5(word.encode("utf-8")).hexdigest(), 16)
            idx = h % dim
            vec[idx] += 1.0

        norm = np.linalg.norm(vec)
        if norm > 0:
            vec = vec / norm
        return vec.tolist()
