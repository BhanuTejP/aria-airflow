from __future__ import annotations

from datetime import UTC, datetime
from uuid import uuid4

from pydantic import BaseModel, Field


class AuditRecord(BaseModel):
    record_id: str = Field(default_factory=lambda: uuid4().hex)
    timestamp: datetime = Field(default_factory=lambda: datetime.now(UTC))
    session_id: str
    user_id: str = ""
    page_type: str = ""
    dag_id: str | None = None
    dag_run_id: str | None = None
    task_id: str | None = None
    intent: str = ""
    confidence: str = ""
    routing_source: str = ""
    routing_confidence: float | None = None
    services_called: list[str] = Field(default_factory=list)
    model_name: str = ""
    latency_ms: float = 0.0
    prompt_tokens: int = 0
    completion_tokens: int = 0
    action_recommended: bool = False
    action_executed: bool = False
    action_type: str | None = None
    action_outcome: str | None = None
    pending_action_id: str | None = None
    redactions_applied: int = 0
    error: str | None = None
