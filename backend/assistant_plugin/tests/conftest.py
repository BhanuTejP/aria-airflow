import json
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock

import pytest

from assistant_plugin.adapters.mock import MockAdapter
from assistant_plugin.config import AssistantSettings
from assistant_plugin.models.dag_models import DagInfo, DagRunInfo, TaskInstanceInfo, DagRunState, TaskInstanceState
from assistant_plugin.security.secrets_redactor import SecretsRedactor
from assistant_plugin.security.rbac import RBACService
from assistant_plugin.storage.session_store import InMemorySessionStore
from assistant_plugin.storage.prompt_cache import PromptCache

FIXTURES_DIR = Path(__file__).parent / "fixtures"


@pytest.fixture
def fixtures_dir() -> Path:
    return FIXTURES_DIR


@pytest.fixture
def dag_fixtures() -> dict:
    return json.loads((FIXTURES_DIR / "dag_responses.json").read_text())


@pytest.fixture
def run_fixtures() -> dict:
    return json.loads((FIXTURES_DIR / "run_responses.json").read_text())


@pytest.fixture
def log_samples() -> str:
    return (FIXTURES_DIR / "log_samples.txt").read_text()


@pytest.fixture
def settings() -> AssistantSettings:
    return AssistantSettings(
        _env_file=None,
        AIRFLOW_ADAPTER="mock",
        ASSISTANT_DEV_MODE=True,
        LLM_DEFAULT_MODEL="test-model",
    )


@pytest.fixture
def mock_adapter(dag_fixtures, run_fixtures) -> MockAdapter:
    return MockAdapter(
        dag_fixtures=dag_fixtures,
        run_fixtures=run_fixtures,
    )


@pytest.fixture
def secrets_redactor() -> SecretsRedactor:
    return SecretsRedactor()


@pytest.fixture
def rbac() -> RBACService:
    return RBACService()


@pytest.fixture
def session_store() -> InMemorySessionStore:
    return InMemorySessionStore(max_exchanges=20, ttl_seconds=7200)


@pytest.fixture
def prompt_cache() -> PromptCache:
    return PromptCache()


@pytest.fixture
def mock_llm_service():
    svc = MagicMock()
    svc.call_reasoning = AsyncMock(return_value={
        "summary": "The extract_sales_data task failed due to a database connection error.",
        "answer": "Task extract_sales_data (try 2) could not connect to db.internal:5432.",
        "confidence": "high",
        "likely_root_cause": "Database server db.internal was unreachable on port 5432.",
        "probable_failure_category": "connection_error",
        "resolution_steps": [
            "Check that the database server db.internal is running.",
            "Verify network connectivity from the Airflow worker to db.internal:5432.",
            "Retry the DAG run once connectivity is confirmed.",
        ],
        "evidence": [
            {"fact": "psycopg2.OperationalError: could not connect to server", "source": "log"},
        ],
        "follow_up_questions": ["Is the database server in maintenance?"],
        "recommendations": [
            {"text": "Retry after confirming DB is up", "priority": "high", "rationale": "Transient connection failure"}
        ],
    })
    svc.call_summary = AsyncMock(return_value={
        "summary": "Summary result",
        "answer": "The answer",
        "confidence": "medium",
    })
    svc.route_intent = AsyncMock(return_value="run_investigation")
    return svc
