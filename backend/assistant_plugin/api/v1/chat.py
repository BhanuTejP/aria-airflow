from __future__ import annotations

import logging

from fastapi import APIRouter
from fastapi.responses import StreamingResponse

from assistant_plugin.api.dependencies import AppContextDep, UserIdDep, UserTokenDep
from assistant_plugin.models.requests import ChatRequest
from assistant_plugin.orchestration.workflow_dispatcher import WorkflowDispatcher

log = logging.getLogger("assistant.api")
router = APIRouter()


@router.post("")
async def chat(
    request: ChatRequest,
    ctx: AppContextDep,
    user_id: UserIdDep,
    user_token: UserTokenDep,
) -> dict:
    log.info("[chat] user=%s session=%s message=%r model=%s page=%s",
             user_id, request.session_id, request.message, request.model,
             request.page_context.page_type if request.page_context else "none")
    perms = await ctx.airflow_adapter.get_user_permissions(user_token)
    dispatcher = WorkflowDispatcher(ctx=ctx)
    response = await dispatcher.dispatch(request, user_id=user_id, user_permissions=perms)
    log.info("[chat] response_type=%s confidence=%s summary=%r",
             response.response_type, response.confidence, response.summary)
    return response.model_dump()


@router.get("/stream")
async def chat_stream(
    message: str,
    session_id: str,
    ctx: AppContextDep,
) -> StreamingResponse:
    async def event_generator():
        async for chunk in ctx.llm_service.stream_response(
            intent="fact_lookup",
            context={},
            user_message=message,
            model=ctx.settings.llm_default_model,
        ):
            yield f"data: {chunk}\n\n"
        yield "data: [DONE]\n\n"

    return StreamingResponse(event_generator(), media_type="text/event-stream")
