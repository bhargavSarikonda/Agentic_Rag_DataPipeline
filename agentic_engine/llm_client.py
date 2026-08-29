import os
import logging
from typing import Optional, Dict, Any
from langchain_core.messages import SystemMessage, HumanMessage
from agentic_engine.config import settings

logger = logging.getLogger(__name__)

class LLMReasoningEngine:
    """Provides LLM-driven root cause analysis and patch reasoning via OpenAI / Azure OpenAI."""

    def __init__(self):
        self.llm = None
        openai_key = os.getenv("OPENAI_API_KEY", settings.OPENAI_API_KEY)

        if openai_key and openai_key not in ("your_openai_api_key_here", "mock_key_for_testing", ""):
            try:
                from langchain_openai import ChatOpenAI
                self.llm = ChatOpenAI(
                    model=settings.OPENAI_MODEL,
                    api_key=openai_key,
                    temperature=0.1
                )
                logger.info(f"Initialized OpenAI LLM reasoning with model: {settings.OPENAI_MODEL}")
            except Exception as e:
                logger.warning(f"Could not initialize OpenAI LLM: {e}")
        elif settings.AZURE_OPENAI_API_KEY:
            try:
                from langchain_openai import AzureChatOpenAI
                self.llm = AzureChatOpenAI(
                    azure_deployment=settings.AZURE_OPENAI_DEPLOYMENT_NAME,
                    openai_api_version=settings.AZURE_OPENAI_API_VERSION,
                    azure_endpoint=settings.AZURE_OPENAI_ENDPOINT,
                    api_key=settings.AZURE_OPENAI_API_KEY,
                    temperature=0.1
                )
                logger.info("Initialized Azure OpenAI LLM reasoning.")
            except Exception as e:
                logger.warning(f"Could not initialize Azure OpenAI LLM: {e}")

    def analyze_incident(self, task_id: str, error_message: str, log_trace: str, runbooks_context: str) -> Optional[str]:
        """Generates deep analytical Root Cause Analysis if LLM is connected."""
        if not self.llm:
            return None

        prompt = f"""
You are an expert Data Platform SRE and Airflow Diagnostic Agent.
Analyze the following ETL task failure using the provided operational runbooks.

### Failure Details:
- Task ID: {task_id}
- Error Message: {error_message}
- Execution Log Trace:
{log_trace[:1500]}

### Retrieved Runbooks & Incident Context:
{runbooks_context}

### Instructions:
Provide a concise, highly specific Root Cause Analysis (RCA) explaining why the failure happened and what operational or code remediation is required.
"""
        try:
            response = self.llm.invoke([
                SystemMessage(content="You are an autonomous ETL SRE AI Agent diagnosing Airflow failures."),
                HumanMessage(content=prompt)
            ])
            return response.content.strip()
        except Exception as e:
            logger.warning(f"LLM analysis failed: {e}")
            return None

llm_engine = LLMReasoningEngine()
