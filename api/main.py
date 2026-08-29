import logging
from contextlib import asynccontextmanager
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from api.routes import incidents, telemetry
from agentic_engine.rag.indexer import KnowledgeBaseIndexer

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s: %(message)s")
logger = logging.getLogger("AgenticETLServer")

@asynccontextmanager
async def lifespan(app: FastAPI):
    logger.info("Initializing Agentic RAG Vector Knowledge Base on server startup...")
    indexer = KnowledgeBaseIndexer()
    indexer.index_all()
    logger.info("Knowledge Base Indexing Complete. Server ready.")
    yield
    logger.info("Agentic ETL Server shutting down.")

app = FastAPI(
    title="Agentic RAG Self-Healing ETL API",
    description="Multi-Agent LangGraph Engine for Airflow ETL Failure Diagnosis and HITL Remediation",
    version="1.0.0",
    lifespan=lifespan
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

app.include_router(incidents.router, prefix="/api/v1", tags=["Incidents & HITL"])
app.include_router(telemetry.router, prefix="", tags=["Monitoring"])

@app.get("/health")
def health_check():
    return {"status": "HEALTHY", "service": "Agentic RAG ETL Engine", "version": "1.0.0"}

if __name__ == "__main__":
    import uvicorn
    uvicorn.run("api.main:app", host="0.0.0.0", port=8000, reload=True)
