import json
from pathlib import Path
from typing import Any

from pydantic import Field, SecretStr, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

# Search both the package dir and its parent so the .env can live in either location
_ENV_FILE = Path(__file__).parent / ".env"          # e.g. plugins/aria_plugin/.env
_ENV_FILE_PARENT = Path(__file__).parent.parent / ".env"  # e.g. plugins/.env or backend/.env


class AssistantSettings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=(str(_ENV_FILE), str(_ENV_FILE_PARENT)),
        extra="ignore",
        populate_by_name=True,
    )

    # LLM provider (OpenAI-compatible)
    llm_api_key: SecretStr = Field(default=SecretStr(""), validation_alias="LLM_API_KEY")
    llm_base_url: str = Field(default="https://openrouter.ai/api/v1", validation_alias="LLM_BASE_URL")
    llm_default_model: str = Field(default="meta-llama/llama-3.1-8b-instruct:free", validation_alias="LLM_DEFAULT_MODEL")
    llm_extra_headers: str = Field(default="{}", validation_alias="LLM_EXTRA_HEADERS")
    max_context_tokens: int = Field(default=80000, validation_alias="ASSISTANT_MAX_CONTEXT_TOKENS")

    @field_validator("llm_extra_headers", mode="before")
    @classmethod
    def _coerce_headers(cls, v: Any) -> str:
        if isinstance(v, dict):
            return json.dumps(v)
        return str(v)

    # Airflow adapter
    airflow_adapter: str = Field(default="mock", validation_alias="AIRFLOW_ADAPTER")
    airflow_base_url: str = Field(default="http://localhost:8080", validation_alias="AIRFLOW_BASE_URL")
    airflow_api_token: SecretStr = Field(default=SecretStr(""), validation_alias="AIRFLOW_API_TOKEN")

    # Storage
    session_store_backend: str = Field(default="memory", validation_alias="SESSION_STORE_BACKEND")
    audit_store_backend: str = Field(default="sqlite", validation_alias="AUDIT_STORE_BACKEND")
    audit_db_path: str = Field(default="./assistant_audit.db", validation_alias="AUDIT_DB_PATH")
    redis_url: str = Field(default="redis://localhost:6379/0", validation_alias="REDIS_URL")

    # Security
    enable_actions: bool = Field(default=True, validation_alias="ASSISTANT_ENABLE_ACTIONS")
    action_token_ttl_seconds: int = Field(default=300, validation_alias="ASSISTANT_ACTION_TOKEN_TTL_SECONDS")

    # Agentic actions (human-in-the-loop approval workflow). Off by default for safe rollout.
    # IMPORTANT — single-worker only: the ActionProgressHub is in-process (asyncio.Queue).
    # Under >1 uvicorn/gunicorn workers, SSE subscribe or the next turn can land on a
    # different worker, losing the channel. Run with a single worker (WEB_CONCURRENCY=1)
    # until this is backed by Redis pub/sub.
    agentic_actions_enabled: bool = Field(default=False, validation_alias="ASSISTANT_AGENTIC_ACTIONS_ENABLED")
    # Background poller (Phase 3): how often and how long to track an executed action's outcome.
    agentic_poll_interval_seconds: float = Field(default=5.0, validation_alias="ASSISTANT_AGENTIC_POLL_INTERVAL_SECONDS")
    agentic_poll_max_attempts: int = Field(default=12, validation_alias="ASSISTANT_AGENTIC_POLL_MAX_ATTEMPTS")
    # Agentic engine (Phase 5): "builtin" (hand-rolled state machine) or "langgraph"
    # (requires the [agentic] extra). Falls back to builtin if langgraph isn't installed.
    # IMPORTANT — single-worker only: the LangGraph MemorySaver is in-process. Under >1
    # workers, a resume turn can land on a different worker and lose the checkpoint, causing
    # a 404 or a silently voided proposal. Run with WEB_CONCURRENCY=1 until backed by a
    # shared checkpointer (e.g. Redis). Follow-up: Redis-backed checkpointer + pub/sub hub.
    agentic_engine: str = Field(default="builtin", validation_alias="ASSISTANT_AGENTIC_ENGINE")
    # LLM disambiguation fallback (Phase 3 / O1): when a pending proposal is parked and
    # classify_confirmation returns "unrelated" for a short, plausibly-ambiguous message,
    # fall back to a single cheap LLM call to classify approve/reject/unrelated.
    # Default off — keeps the common path deterministic and latency-free.
    agentic_llm_disambiguation_enabled: bool = Field(default=False, validation_alias="ASSISTANT_AGENTIC_LLM_DISAMBIGUATION_ENABLED")

    # Conversation
    session_max_exchanges: int = Field(default=20, validation_alias="ASSISTANT_SESSION_MAX_EXCHANGES")
    session_ttl_seconds: int = Field(default=7200, validation_alias="ASSISTANT_SESSION_TTL_SECONDS")

    # Ollama (local LLM server)
    ollama_enabled: bool = Field(default=False, validation_alias="OLLAMA_ENABLED")
    ollama_base_url: str = Field(default="http://localhost:11434", validation_alias="OLLAMA_BASE_URL")
    ollama_default_model: str = Field(default="", validation_alias="OLLAMA_DEFAULT_MODEL")
    ollama_max_tokens: int = Field(default=1024, validation_alias="OLLAMA_MAX_TOKENS")

    # Response content
    max_follow_up_questions: int = Field(default=3, validation_alias="ASSISTANT_MAX_FOLLOW_UP_QUESTIONS")
    evidence_max_detail_chars: int = Field(default=2000, validation_alias="ASSISTANT_EVIDENCE_MAX_DETAIL_CHARS")
    show_citations: bool = Field(default=True, validation_alias="ASSISTANT_SHOW_CITATIONS")
    confidence_scoring_enabled: bool = Field(default=True, validation_alias="ASSISTANT_CONFIDENCE_SCORING_ENABLED")

    # Dev
    dev_mode: bool = Field(default=False, validation_alias="ASSISTANT_DEV_MODE")
    log_level: str = Field(default="INFO", validation_alias="ASSISTANT_LOG_LEVEL")


_settings: AssistantSettings | None = None


def get_settings() -> AssistantSettings:
    global _settings
    if _settings is None:
        _settings = AssistantSettings()
    return _settings
