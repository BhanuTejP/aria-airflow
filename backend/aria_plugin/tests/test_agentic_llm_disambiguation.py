"""LLM disambiguation fallback (Phase 3 / Task 3.3 / O1).

Tests the is_disambiguation_candidate helper, llm_disambiguate, and the
end-to-end integration with both engines (builtin + LangGraph) when the
ASSISTANT_AGENTIC_LLM_DISAMBIGUATION_ENABLED flag is on.

The feature is deliberately default-off; these tests force it on via settings.
"""
from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest

from aria_plugin.config import AssistantSettings
from aria_plugin.models.requests import ChatRequest
from aria_plugin.models.responses import FactAnswerResponse
from aria_plugin.orchestration.action_progress import ActionProgressHub
from aria_plugin.orchestration.agentic.builtin import BuiltinAgenticEngine
from aria_plugin.orchestration.agentic.ops import AgenticOps
from aria_plugin.orchestration.confirmation_detector import (
    is_disambiguation_candidate,
    llm_disambiguate,
)
from aria_plugin.security.rbac import RBACService
from aria_plugin.storage.session_store import InMemorySessionStore

try:
    from aria_plugin.orchestration.agentic.graph import LangGraphAgenticEngine
    _HAS_LANGGRAPH = True
except ImportError:
    _HAS_LANGGRAPH = False

EDIT_PERM = ["can_edit_dag_run"]


# ------------------------------------------------------------------ helpers --

def _ctx(disambiguation: bool = True):
    settings = AssistantSettings(
        _env_file=None,
        AIRFLOW_ADAPTER="mock",
        LLM_DEFAULT_MODEL="test-model",
        ASSISTANT_AGENTIC_ACTIONS_ENABLED=True,
        ASSISTANT_AGENTIC_POLL_INTERVAL_SECONDS=0.0,
        ASSISTANT_AGENTIC_POLL_MAX_ATTEMPTS=1,
        ASSISTANT_AGENTIC_LLM_DISAMBIGUATION_ENABLED=disambiguation,
    )
    action_service = MagicMock()
    action_service.execute_retry = AsyncMock(return_value=True)
    task_service = MagicMock()
    task_service.get_failed_tasks = AsyncMock(return_value=[])
    task_service.get_task_instances = AsyncMock(return_value=[])
    dag_run_service = MagicMock()
    dag_run_service.get_run = AsyncMock(return_value=SimpleNamespace(state="running"))
    llm = MagicMock()
    llm.call_raw = AsyncMock(return_value="approve")
    return SimpleNamespace(
        settings=settings,
        session_store=InMemorySessionStore(max_exchanges=20, ttl_seconds=600),
        rbac=RBACService(),
        action_service=action_service,
        task_service=task_service,
        dag_run_service=dag_run_service,
        audit_service=SimpleNamespace(log_request=AsyncMock()),
        llm_service=llm,
        action_progress_hub=ActionProgressHub(),
        background_tasks=set(),
    )


def _builtin(ctx) -> BuiltinAgenticEngine:
    return BuiltinAgenticEngine(AgenticOps(ctx))


def _park_pending(ctx, session_id: str = "s1") -> None:
    """Directly park a minimal pending action so intercept has something to act on."""
    from aria_plugin.models.actions import PendingAction
    pending = PendingAction(
        action_type="retry_failed",
        targets=[{"dag_id": "etl", "run_id": "r1", "task_ids": ["t1"]}],
        requires_permission="can_edit_dag_run",
    )
    ctx.session_store.set_pending_action(session_id, pending.model_dump(), ttl_seconds=300)


async def _drain(ctx):
    for task in list(ctx.background_tasks):
        await task


# ------------------------------------------------ is_disambiguation_candidate --

@pytest.mark.parametrize("message,expected", [
    # Empty / blank
    ("", False),
    ("   ", False),
    # Has a question mark → never a candidate
    ("should I do this?", False),
    ("alright?", False),
    # Too long (> 5 words)
    ("let me think about this more carefully", False),
    ("ok sure but tell me first", False),
    # Short messages without '?' → candidates
    ("alright", True),
    ("fine with me", True),
    ("sure thing", True),
    ("let's do it", True),       # 3 tokens
    ("sounds fair to me", True), # 4 tokens
    # Exactly at the boundary (5 words)
    ("ok let us go now", True),
    # One word over the boundary (6 words)
    ("ok let us go right now", False),
])
def test_is_disambiguation_candidate(message, expected):
    assert is_disambiguation_candidate(message) == expected


# --------------------------------------------------- llm_disambiguate unit ---

@pytest.mark.parametrize("llm_response,expected", [
    ("approve", "approve"),
    ("reject", "reject"),
    ("unrelated", "unrelated"),
    # Truncated / partial matches
    ("approved", "approve"),
    ("rejected", "reject"),
    # Trailing whitespace / newline
    ("approve\n", "approve"),
    ("  reject  ", "reject"),
    # Unknown word falls back to unrelated
    ("maybe", "unrelated"),
    ("yes_action", "unrelated"),
    # Empty string
    ("", "unrelated"),
])
async def test_llm_disambiguate_response_parsing(llm_response, expected):
    llm = MagicMock()
    llm.call_raw = AsyncMock(return_value=llm_response)
    result = await llm_disambiguate("alright", llm)
    assert result == expected


async def test_llm_disambiguate_exception_returns_unrelated():
    llm = MagicMock()
    llm.call_raw = AsyncMock(side_effect=RuntimeError("network error"))
    result = await llm_disambiguate("fine", llm)
    assert result == "unrelated"


# ------------------------------------------ builtin engine integration -------

async def test_builtin_llm_approve_executes_action():
    ctx = _ctx(disambiguation=True)
    ctx.llm_service.call_raw = AsyncMock(return_value="approve")
    engine = _builtin(ctx)
    _park_pending(ctx)

    # "alright" is not in any keyword list → classify_confirmation returns "unrelated"
    # LLM fallback resolves it to "approve" → action executes
    result = await engine.intercept(ChatRequest(message="alright", session_id="s1"), "u1", EDIT_PERM)

    assert result is not None
    resp, action_type = result
    assert action_type == "retry_failed"
    assert "✅" in resp.answer
    ctx.llm_service.call_raw.assert_awaited_once()
    await _drain(ctx)


async def test_builtin_llm_reject_cancels_action():
    ctx = _ctx(disambiguation=True)
    ctx.llm_service.call_raw = AsyncMock(return_value="reject")
    engine = _builtin(ctx)
    _park_pending(ctx)

    result = await engine.intercept(ChatRequest(message="nah forget it", session_id="s1"), "u1", EDIT_PERM)

    assert result is not None
    resp, action_type = result
    assert action_type is None
    assert "won't make" in resp.answer
    ctx.action_service.execute_retry.assert_not_awaited()


async def test_builtin_llm_unrelated_falls_through():
    ctx = _ctx(disambiguation=True)
    ctx.llm_service.call_raw = AsyncMock(return_value="unrelated")
    engine = _builtin(ctx)
    _park_pending(ctx)

    result = await engine.intercept(ChatRequest(message="alright", session_id="s1"), "u1", EDIT_PERM)

    assert result is None
    ctx.action_service.execute_retry.assert_not_awaited()
    # C3: proposal is preserved (not cleared) so a follow-up "yes" can still approve it
    assert ctx.session_store.get_pending_action("s1") is not None


async def test_builtin_llm_not_called_when_flag_off():
    ctx = _ctx(disambiguation=False)
    engine = _builtin(ctx)
    _park_pending(ctx)

    result = await engine.intercept(ChatRequest(message="alright", session_id="s1"), "u1", EDIT_PERM)

    # Without disambiguation, "alright" → unrelated → falls through
    assert result is None
    ctx.llm_service.call_raw.assert_not_awaited()


async def test_builtin_llm_not_called_for_long_message():
    ctx = _ctx(disambiguation=True)
    engine = _builtin(ctx)
    _park_pending(ctx)

    long_msg = "ok sure but tell me why this happened first"
    result = await engine.intercept(ChatRequest(message=long_msg, session_id="s1"), "u1", EDIT_PERM)

    assert result is None
    ctx.llm_service.call_raw.assert_not_awaited()


async def test_builtin_llm_not_called_for_question():
    ctx = _ctx(disambiguation=True)
    engine = _builtin(ctx)
    _park_pending(ctx)

    result = await engine.intercept(ChatRequest(message="should I?", session_id="s1"), "u1", EDIT_PERM)

    assert result is None
    ctx.llm_service.call_raw.assert_not_awaited()


async def test_builtin_deterministic_approve_unchanged():
    """Keyword-matched approvals must never invoke the LLM."""
    ctx = _ctx(disambiguation=True)
    engine = _builtin(ctx)
    _park_pending(ctx)

    result = await engine.intercept(ChatRequest(message="yes", session_id="s1"), "u1", EDIT_PERM)

    assert result is not None
    _, action_type = result
    assert action_type == "retry_failed"
    ctx.llm_service.call_raw.assert_not_awaited()
    await _drain(ctx)


async def test_builtin_deterministic_reject_unchanged():
    """Keyword-matched rejections must never invoke the LLM."""
    ctx = _ctx(disambiguation=True)
    engine = _builtin(ctx)
    _park_pending(ctx)

    result = await engine.intercept(ChatRequest(message="no", session_id="s1"), "u1", EDIT_PERM)

    assert result is not None
    _, action_type = result
    assert action_type is None
    ctx.llm_service.call_raw.assert_not_awaited()


# --------------------------------------- LangGraph engine integration --------

@pytest.mark.skipif(not _HAS_LANGGRAPH, reason="langgraph extra not installed")
async def test_langgraph_llm_approve_executes_action():
    ctx = _ctx(disambiguation=True)
    ctx.llm_service.call_raw = AsyncMock(return_value="approve")
    from aria_plugin.models.requests import PageContext
    engine = LangGraphAgenticEngine(AgenticOps(ctx))

    # Park a proposal via propose_safe_action (it _starts the graph)
    req = ChatRequest(message="retry", session_id="lg1")
    pc = PageContext(dag_id="etl", dag_run_id="r1")
    ctx.task_service.get_failed_tasks = AsyncMock(return_value=[SimpleNamespace(task_id="t1")])
    ctx.task_service.get_task_instances = AsyncMock(return_value=[])
    ctx.dag_run_service.get_run = AsyncMock(return_value=SimpleNamespace(state="failed"))
    await engine.propose_safe_action(req, pc, [], EDIT_PERM, "m")

    result = await engine.intercept(
        ChatRequest(message="alright", session_id="lg1"), "u1", EDIT_PERM
    )

    assert result is not None
    resp, action_type = result
    assert action_type is not None
    ctx.llm_service.call_raw.assert_awaited_once()
    await _drain(ctx)


@pytest.mark.skipif(not _HAS_LANGGRAPH, reason="langgraph extra not installed")
async def test_langgraph_llm_not_called_when_flag_off():
    ctx = _ctx(disambiguation=False)
    from aria_plugin.models.requests import PageContext
    engine = LangGraphAgenticEngine(AgenticOps(ctx))

    req = ChatRequest(message="retry", session_id="lg2")
    pc = PageContext(dag_id="etl", dag_run_id="r1")
    ctx.task_service.get_failed_tasks = AsyncMock(return_value=[SimpleNamespace(task_id="t1")])
    ctx.task_service.get_task_instances = AsyncMock(return_value=[])
    ctx.dag_run_service.get_run = AsyncMock(return_value=SimpleNamespace(state="failed"))
    await engine.propose_safe_action(req, pc, [], EDIT_PERM, "m")

    result = await engine.intercept(
        ChatRequest(message="alright", session_id="lg2"), "u1", EDIT_PERM
    )

    assert result is None
    ctx.llm_service.call_raw.assert_not_awaited()
    await _drain(ctx)
