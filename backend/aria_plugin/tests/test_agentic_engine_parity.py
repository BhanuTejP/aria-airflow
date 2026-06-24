"""Engine parity (Phase 5).

The agentic loop has two interchangeable implementations — the builtin state machine
and the LangGraph re-platform. Their *observable behaviour* is the contract, so every
scenario below runs against both engines and must produce the same outcome. The
LangGraph cases skip automatically if the optional ``[agentic]`` extra isn't installed.
"""
from __future__ import annotations

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest

from aria_plugin.config import AssistantSettings
from aria_plugin.models.actions import PendingAction
from aria_plugin.models.dag_models import TaskInstanceState
from aria_plugin.models.requests import ChatRequest, PageContext
from aria_plugin.models.responses import FactAnswerResponse, PermissionDeniedResponse
from aria_plugin.orchestration.action_progress import ActionProgressHub
from aria_plugin.orchestration.agentic.builtin import BuiltinAgenticEngine
from aria_plugin.orchestration.agentic.ops import AgenticOps
from aria_plugin.security.rbac import RBACService
from aria_plugin.storage.session_store import InMemorySessionStore

EDIT_PERM = ["can_edit_dag_run"]

try:
    from aria_plugin.orchestration.agentic.graph import LangGraphAgenticEngine
    _HAS_LANGGRAPH = True
except ImportError:  # pragma: no cover
    _HAS_LANGGRAPH = False

_ENGINES = ["builtin"] + (["langgraph"] if _HAS_LANGGRAPH else [])


def _ctx(ttl: int = 300):
    settings = AssistantSettings(
        _env_file=None, AIRFLOW_ADAPTER="mock", LLM_DEFAULT_MODEL="test-model",
        ASSISTANT_AGENTIC_ACTIONS_ENABLED=True,
        ASSISTANT_AGENTIC_POLL_INTERVAL_SECONDS=0.0,
        ASSISTANT_AGENTIC_POLL_MAX_ATTEMPTS=1,
        ASSISTANT_ACTION_TOKEN_TTL_SECONDS=ttl,
    )
    action_service = MagicMock()
    action_service.execute_retry = AsyncMock(return_value=True)
    action_service.execute_clear_downstream = AsyncMock(return_value=True)
    task_service = MagicMock()
    task_service.get_failed_tasks = AsyncMock(return_value=[
        SimpleNamespace(task_id="a"), SimpleNamespace(task_id="b"),
    ])
    task_service.get_task_instances = AsyncMock(return_value=[])
    dag_run_service = MagicMock()
    dag_run_service.get_run = AsyncMock(return_value=SimpleNamespace(state="running"))
    llm = MagicMock()
    return SimpleNamespace(
        settings=settings,
        session_store=InMemorySessionStore(max_exchanges=20, ttl_seconds=600),
        rbac=RBACService(),
        action_service=action_service,
        task_service=task_service,
        dag_run_service=dag_run_service,
        action_progress_hub=ActionProgressHub(),
        background_tasks=set(),
        llm_service=llm,
    )


def _engine(name: str, ctx):
    ops = AgenticOps(ctx)
    return LangGraphAgenticEngine(ops) if name == "langgraph" else BuiltinAgenticEngine(ops)


async def _drain(ctx):
    for task in list(ctx.background_tasks):
        await task


async def _propose_clear(engine, session_id="s1"):
    """Drive an explicit clear_downstream request to a parked proposal."""
    req = ChatRequest(message="clear the downstream tasks for that run", session_id=session_id)
    pc = PageContext(dag_id="etl", dag_run_id="r1")
    resp, proposed = await engine.propose_safe_action(req, pc, [], EDIT_PERM, "m")
    return resp, proposed


@pytest.mark.parametrize("engine_name", _ENGINES)
async def test_propose_then_approve_executes_exact_targets(engine_name):
    ctx = _ctx()
    engine = _engine(engine_name, ctx)

    resp, proposed = await _propose_clear(engine)
    assert proposed is True
    assert "yes / no" in resp.answer

    out = await engine.intercept(ChatRequest(message="yes", session_id="s1"), "u1", EDIT_PERM)
    assert out is not None
    final, executed_type = out
    assert executed_type == "clear_downstream"
    ctx.action_service.execute_clear_downstream.assert_awaited_once_with("etl", "r1", ["a", "b"])
    assert "✅" in final.answer
    await _drain(ctx)


@pytest.mark.parametrize("engine_name", _ENGINES)
async def test_propose_then_reject_does_not_execute(engine_name):
    ctx = _ctx()
    engine = _engine(engine_name, ctx)
    await _propose_clear(engine)

    out = await engine.intercept(ChatRequest(message="no", session_id="s1"), "u1", EDIT_PERM)
    assert out is not None
    final, executed_type = out
    assert executed_type is None
    assert "won't make any changes" in final.answer
    ctx.action_service.execute_clear_downstream.assert_not_awaited()


@pytest.mark.parametrize("engine_name", _ENGINES)
async def test_unrelated_message_falls_through(engine_name):
    ctx = _ctx()
    engine = _engine(engine_name, ctx)
    await _propose_clear(engine)

    out = await engine.intercept(ChatRequest(message="show me the logs", session_id="s1"), "u1", EDIT_PERM)
    assert out is None  # fall through to normal routing
    ctx.action_service.execute_clear_downstream.assert_not_awaited()
    # C3: proposal must be preserved after an unrelated turn
    reminder = await engine.get_pending_reminder("s1")
    assert reminder is not None
    assert "pending" in reminder


@pytest.mark.parametrize("engine_name", _ENGINES)
async def test_clarifying_turn_then_yes_executes(engine_name):
    """C3: a clarifying question must not void the pending proposal."""
    ctx = _ctx()
    engine = _engine(engine_name, ctx)
    await _propose_clear(engine)

    # unrelated clarifying turn
    out = await engine.intercept(ChatRequest(message="what does clear downstream do?", session_id="s1"), "u1", EDIT_PERM)
    assert out is None  # proposal preserved

    # approval — must still execute
    out2 = await engine.intercept(ChatRequest(message="yes", session_id="s1"), "u1", EDIT_PERM)
    assert out2 is not None
    _, executed_type = out2
    assert executed_type == "clear_downstream"
    ctx.action_service.execute_clear_downstream.assert_awaited_once()
    await _drain(ctx)


@pytest.mark.parametrize("engine_name", _ENGINES)
async def test_new_proposal_replaces_old(engine_name):
    """C3: an explicit new action request replaces the parked proposal, not stacks."""
    ctx = _ctx()
    engine = _engine(engine_name, ctx)
    # Park initial clear_downstream proposal
    await _propose_clear(engine)
    assert await engine.get_pending_reminder("s1") is not None

    # Park a second proposal (retry_failed via maybe_propose)
    response = FactAnswerResponse(
        summary="", answer="Two tasks failed.",
        query_rows=[{"dag_id": "etl", "run_id": "r1"}],
    )
    proposed = await engine.maybe_propose(
        ChatRequest(message="retry them", session_id="s1"), response, EDIT_PERM,
    )
    assert proposed is True

    # Approving should run the new (retry) action, not the old (clear_downstream)
    out = await engine.intercept(ChatRequest(message="yes", session_id="s1"), "u1", EDIT_PERM)
    assert out is not None
    _, executed_type = out
    assert executed_type == "retry_failed"
    ctx.action_service.execute_retry.assert_awaited_once()
    ctx.action_service.execute_clear_downstream.assert_not_awaited()
    await _drain(ctx)


@pytest.mark.parametrize("engine_name", _ENGINES)
async def test_ttl_expires_during_clarifying_detour(engine_name):
    """C3: a clarifying-turn detour must not extend the TTL; the proposal expires naturally."""
    ctx = _ctx(ttl=-1)  # already expired
    engine = _engine(engine_name, ctx)
    await _propose_clear(engine)

    # unrelated turn — proposal was already TTL-expired
    out = await engine.intercept(ChatRequest(message="show me the logs", session_id="s1"), "u1", EDIT_PERM)
    assert out is None

    # subsequent yes — no parked proposal (TTL lapsed), must not fire
    out2 = await engine.intercept(ChatRequest(message="yes", session_id="s1"), "u1", EDIT_PERM)
    assert out2 is None
    ctx.action_service.execute_clear_downstream.assert_not_awaited()


@pytest.mark.parametrize("engine_name", _ENGINES)
async def test_single_consume(engine_name):
    ctx = _ctx()
    engine = _engine(engine_name, ctx)
    await _propose_clear(engine)

    first = await engine.intercept(ChatRequest(message="yes", session_id="s1"), "u1", EDIT_PERM)
    assert first is not None
    # a second "yes" must not re-fire
    second = await engine.intercept(ChatRequest(message="yes", session_id="s1"), "u1", EDIT_PERM)
    assert second is None
    assert ctx.action_service.execute_clear_downstream.await_count == 1
    await _drain(ctx)


@pytest.mark.parametrize("engine_name", _ENGINES)
async def test_rbac_enforced_at_execution(engine_name):
    ctx = _ctx()
    engine = _engine(engine_name, ctx)
    await _propose_clear(engine)

    # approval turn carries no permission → denied at execution
    out = await engine.intercept(ChatRequest(message="yes", session_id="s1"), "u1", user_permissions=[])
    assert out is not None
    final, _ = out
    assert isinstance(final, PermissionDeniedResponse)
    ctx.action_service.execute_clear_downstream.assert_not_awaited()


@pytest.mark.parametrize("engine_name", _ENGINES)
async def test_expired_proposal_falls_through(engine_name):
    ctx = _ctx(ttl=-1)  # any parked proposal is already stale
    engine = _engine(engine_name, ctx)
    await _propose_clear(engine)

    out = await engine.intercept(ChatRequest(message="yes", session_id="s1"), "u1", EDIT_PERM)
    assert out is None
    ctx.action_service.execute_clear_downstream.assert_not_awaited()


@pytest.mark.parametrize("engine_name", _ENGINES)
async def test_no_pending_returns_none(engine_name):
    ctx = _ctx()
    engine = _engine(engine_name, ctx)
    out = await engine.intercept(ChatRequest(message="yes", session_id="fresh"), "u1", EDIT_PERM)
    assert out is None


@pytest.mark.parametrize("engine_name", _ENGINES)
async def test_auto_propose_then_approve(engine_name):
    ctx = _ctx()
    engine = _engine(engine_name, ctx)
    # an nl_query-style response; targets resolved from query_rows via task_service
    response = FactAnswerResponse(
        summary="", answer="Two tasks failed.",
        query_rows=[{"dag_id": "etl", "run_id": "r1"}],
    )

    proposed = await engine.maybe_propose(
        ChatRequest(message="why did it fail", session_id="s1"), response, EDIT_PERM,
    )
    assert proposed is True
    assert "proceed? (yes / no)" in response.answer

    out = await engine.intercept(ChatRequest(message="yes", session_id="s1"), "u1", EDIT_PERM)
    assert out is not None
    _, executed_type = out
    assert executed_type == "retry_failed"
    ctx.action_service.execute_retry.assert_awaited_once_with("etl", "r1", ["a", "b"])
    await _drain(ctx)


def test_langgraph_engine_available():
    """Surfaces, rather than silently skips, a missing optional extra in this env."""
    assert _HAS_LANGGRAPH, "langgraph extra not installed — parity not verified"


async def test_dispatcher_reuses_shared_engine_across_turns():
    """The dispatcher is rebuilt per request, but must reuse the engine on the ctx so
    the LangGraph checkpointer (cross-turn interrupt state) survives."""
    from aria_plugin.orchestration.agentic.graph import LangGraphAgenticEngine
    from aria_plugin.orchestration.workflow_dispatcher import WorkflowDispatcher

    ctx = _ctx()
    ctx.audit_service = SimpleNamespace(log_request=AsyncMock())
    ctx.dev_mode = False
    ctx.agentic_engine = LangGraphAgenticEngine(AgenticOps(ctx))

    d1 = WorkflowDispatcher(ctx=ctx)
    d2 = WorkflowDispatcher(ctx=ctx)
    assert d1._agentic is ctx.agentic_engine
    assert d2._agentic is ctx.agentic_engine  # same shared engine, not a fresh one

    # propose on "turn 1", approve on "turn 2" (different dispatcher, shared engine)
    await _propose_clear(d1._agentic)
    out = await d2._agentic.intercept(ChatRequest(message="yes", session_id="s1"), "u1", EDIT_PERM)
    assert out is not None
    ctx.action_service.execute_clear_downstream.assert_awaited_once()
    await _drain(ctx)


def test_build_engine_selects_by_setting():
    from aria_plugin.orchestration.agentic import build_engine

    ctx = _ctx()
    ctx.settings = AssistantSettings(_env_file=None, ASSISTANT_AGENTIC_ENGINE="builtin")
    assert isinstance(build_engine(ctx), BuiltinAgenticEngine)

    ctx.settings = AssistantSettings(_env_file=None, ASSISTANT_AGENTIC_ENGINE="langgraph")
    engine = build_engine(ctx)
    assert isinstance(engine, LangGraphAgenticEngine)


@pytest.mark.parametrize("engine_name", _ENGINES)
async def test_s1_all_resolved_returns_noop_both_engines(engine_name):
    """S1: All tasks succeed out-of-band before approval — executor not called on either engine."""
    ctx = _ctx()
    ctx.task_service.get_task_instances = AsyncMock(return_value=[
        SimpleNamespace(task_id="a", state=TaskInstanceState.SUCCESS),
        SimpleNamespace(task_id="b", state=TaskInstanceState.SUCCESS),
    ])
    engine = _engine(engine_name, ctx)
    await _propose_clear(engine)

    out = await engine.intercept(ChatRequest(message="yes", session_id="s1"), "u1", EDIT_PERM)
    assert out is not None
    final, executed_type = out
    assert executed_type == "clear_downstream"
    assert "already resolved" in final.answer.lower()
    ctx.action_service.execute_clear_downstream.assert_not_awaited()


@pytest.mark.parametrize("engine_name", _ENGINES)
async def test_s1_partial_resolution_retries_still_failed_subset_both_engines(engine_name):
    """S1: Task 'a' resolves out-of-band; 'b' is still failed — only 'b' is executed."""
    ctx = _ctx()
    ctx.task_service.get_task_instances = AsyncMock(return_value=[
        SimpleNamespace(task_id="a", state=TaskInstanceState.SUCCESS),
        SimpleNamespace(task_id="b", state=TaskInstanceState.FAILED),
    ])
    engine = _engine(engine_name, ctx)
    await _propose_clear(engine)

    out = await engine.intercept(ChatRequest(message="yes", session_id="s1"), "u1", EDIT_PERM)
    assert out is not None
    _, executed_type = out
    assert executed_type == "clear_downstream"
    ctx.action_service.execute_clear_downstream.assert_awaited_once_with("etl", "r1", ["b"])
    await _drain(ctx)


@pytest.mark.parametrize("engine_name", _ENGINES)
async def test_concurrent_approvals_execute_exactly_once(engine_name):
    """Two simultaneous 'yes' for the same session must fire the action exactly once.

    Builtin atomicity comes from the synchronous get+clear sequence (no await between
    them in the asyncio event loop). LangGraph atomicity is enforced by the per-session
    asyncio.Lock added in Task 2.2 (M2).
    """
    ctx = _ctx()
    engine = _engine(engine_name, ctx)
    await _propose_clear(engine)

    results = await asyncio.gather(
        engine.intercept(ChatRequest(message="yes", session_id="s1"), "u1", EDIT_PERM),
        engine.intercept(ChatRequest(message="yes", session_id="s1"), "u1", EDIT_PERM),
    )

    executed = [r for r in results if r is not None]
    nones = [r for r in results if r is None]
    assert len(executed) == 1, "exactly one concurrent approval must succeed"
    assert len(nones) == 1, "the second concurrent approval must return None"
    assert ctx.action_service.execute_clear_downstream.await_count == 1
    await _drain(ctx)
