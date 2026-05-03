from __future__ import annotations

from fastapi import APIRouter
from pydantic import BaseModel

from assistant_plugin.api.dependencies import AppContextDep

router = APIRouter()


class HealthResponse(BaseModel):
    status: str
    adapter: str
    dev_mode: bool
    llm_configured: bool
    llm_base_url: str
    llm_default_model: str


@router.get("/health", response_model=HealthResponse)
async def health(ctx: AppContextDep) -> HealthResponse:
    return HealthResponse(
        status="ok",
        adapter=ctx.settings.airflow_adapter,
        dev_mode=ctx.settings.dev_mode,
        llm_configured=bool(ctx.settings.llm_api_key.get_secret_value()),
        llm_base_url=ctx.settings.llm_base_url,
        llm_default_model=ctx.settings.llm_default_model,
    )
