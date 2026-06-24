from __future__ import annotations

import asyncio
import json
import logging

from fastapi import APIRouter, HTTPException, Request
from fastapi.responses import StreamingResponse

from aria_plugin.api.dependencies import AppContextDep, UserIdDep
from aria_plugin.models.requests import ChatRequest
from aria_plugin.orchestration.workflow_dispatcher import WorkflowDispatcher
from aria_plugin.security.auth_middleware import _extract_token

log = logging.getLogger("assistant.api")
router = APIRouter()

# How long an idle progress stream waits for the next event before sending a
# keep-alive comment (prevents proxies from closing the connection).
_SSE_KEEPALIVE_SECONDS = 15.0


@router.post("")
async def chat(
    request: ChatRequest,
    http_request: Request,
    ctx: AppContextDep,
    user_id: UserIdDep,
) -> dict:
    is_new_session = not ctx.session_store.get_history(request.session_id)
    if is_new_session:
        log.info("[chat] ── NEW SESSION ── user=%s session=%s", user_id, request.session_id)
    log.info("[chat] user=%s session=%s message=%r model=%s",
             user_id, request.session_id, request.message, request.model)
    perms = await ctx.airflow_adapter.get_user_permissions(_extract_token(http_request))
    dispatcher = WorkflowDispatcher(ctx=ctx)
    response = await dispatcher.dispatch(request, user_id=user_id, user_permissions=perms)
    log.info("[chat] session=%s response_type=%s confidence=%s answer=%r",
             request.session_id, response.response_type, response.confidence,
             (response.answer or response.summary)[:100])
    return response.model_dump()


@router.get("/stream")
async def chat_stream(
    message: str,
    session_id: str,
    http_request: Request,
    ctx: AppContextDep,
    user_id: UserIdDep,
    model: str | None = None,
) -> StreamingResponse:
    """Stream a chat answer. Routes through the dispatcher (so redaction, RBAC and
    audit all apply — no raw-LLM bypass), then streams the final answer in chunks
    followed by the full structured response as a terminal SSE event."""
    log.info("[chat_stream] user=%s session=%s message=%r", user_id, session_id, message)
    perms = await ctx.airflow_adapter.get_user_permissions(_extract_token(http_request))
    dispatcher = WorkflowDispatcher(ctx=ctx)
    request = ChatRequest(message=message, session_id=session_id, model=model)
    response = await dispatcher.dispatch(request, user_id=user_id, user_permissions=perms, allow_actions=False)

    async def event_generator():
        answer = response.answer or response.summary or ""
        # Chunk on word boundaries for a streaming feel without splitting the answer.
        for token in answer.split(" "):
            yield f"data: {json.dumps({'type': 'token', 'text': token + ' '})}\n\n"
        yield f"data: {json.dumps({'type': 'response', 'response': response.model_dump()})}\n\n"
        yield "data: [DONE]\n\n"

    return StreamingResponse(event_generator(), media_type="text/event-stream")


@router.get("/actions/stream")
async def action_progress_stream(
    session_id: str,
    ctx: AppContextDep,
    user_id: UserIdDep,
) -> StreamingResponse:
    """Server-sent stream of background action progress for a session. Authenticated
    via the global middleware and owner-scoped: only the user who approved the action
    can subscribe to its channel."""
    hub = ctx.action_progress_hub
    queue = hub.subscribe(session_id, user_id)
    if queue is None:
        raise HTTPException(status_code=404, detail="No active action stream for this session.")

    async def event_generator():
        try:
            while True:
                try:
                    event = await asyncio.wait_for(queue.get(), timeout=_SSE_KEEPALIVE_SECONDS)
                except asyncio.TimeoutError:
                    yield ": keep-alive\n\n"
                    if hub.is_done(session_id):
                        break
                    continue
                yield f"data: {json.dumps(event)}\n\n"
                if event.get("done"):
                    break
            yield "data: [DONE]\n\n"
        finally:
            hub.unsubscribe(session_id, queue)

    return StreamingResponse(event_generator(), media_type="text/event-stream")
