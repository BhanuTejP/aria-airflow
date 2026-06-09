from __future__ import annotations

from pydantic import BaseModel, Field


class PageContext(BaseModel):
    page_type: str = ""  # unused — ARIA runs standalone, not embedded in a page
    dag_id: str | None = None
    dag_run_id: str | None = None
    task_id: str | None = None
    try_number: int | None = None
    map_index: int | None = None


class ChatRequest(BaseModel):
    message: str = Field(..., min_length=1, max_length=4000)
    session_id: str = Field(..., min_length=1, max_length=128)
    stream: bool = False
    model: str | None = None


class ActionDryRunRequest(BaseModel):
    action_type: str  # retry_failed | clear_downstream | trigger_dag
    dag_id: str
    dag_run_id: str
    task_ids: list[str] = Field(default_factory=list)
    session_id: str


class ActionConfirmRequest(BaseModel):
    confirmation_token: str
    session_id: str


class AnalyticsRequest(BaseModel):
    window_days: int = Field(default=30, ge=1, le=365)
    dag_id: str | None = None
    limit: int = Field(default=20, ge=1, le=100)
