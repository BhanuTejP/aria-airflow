"""LangGraph engine internals — Task 2.1 (M1) and Task 2.2 (M2).

M1: Verifies that resolved/expired proposals are removed from the checkpointer
and that the thread registry stays bounded across many sessions.
M2: Verifies that concurrent approvals for the same session execute the action
at most once (per-session asyncio.Lock).
Skips automatically when the langgraph extra is not installed.
"""
from __future__ import annotations

import asyncio
import time
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest

from aria_plugin.config import AssistantSettings
from aria_plugin.models.requests import ChatRequest, PageContext
from aria_plugin.orchestration.action_progress import ActionProgressHub
from aria_plugin.orchestration.agentic.ops import AgenticOps
from aria_plugin.security.rbac import RBACService
from aria_plugin.storage.session_store import InMemorySessionStore

try:
    from aria_plugin.orchestration.agentic.graph import LangGraphAgenticEngine
    _HAS_LANGGRAPH = True
except ImportError:
    _HAS_LANGGRAPH = False

pytestmark = pytest.mark.skipif(not _HAS_LANGGRAPH, reason="langgraph extra not installed")

EDIT_PERM = ["can_edit_dag_run"]


def _ctx(ttl: int = 300):
    settings = AssistantSettings(
        _env_file=None, AIRFLOW_ADAPTER="mock", LLM_DEFAULT_MODEL="test-model",
        ASSISTANT_AGENTIC_ACTIONS_ENABLED=True,
        ASSISTANT_AGENTIC_POLL_INTERVAL_SECONDS=0.0,
        ASSISTANT_AGENTIC_POLL_MAX_ATTEMPTS=1,
        ASSISTANT_ACTION_TOKEN_TTL_SECONDS=ttl,
    )
    action_service = MagicMock()
    action_service.execute_clear_downstream = AsyncMock(return_value=True)
    action_service.execute_retry = AsyncMock(return_value=True)
    task_service = MagicMock()
    task_service.get_failed_tasks = AsyncMock(return_value=[
        SimpleNamespace(task_id="a"),
    ])
    task_service.get_task_instances = AsyncMock(return_value=[])
    dag_run_service = MagicMock()
    dag_run_service.get_run = AsyncMock(return_value=SimpleNamespace(state="running"))
    return SimpleNamespace(
        settings=settings,
        session_store=InMemorySessionStore(max_exchanges=20, ttl_seconds=600),
        rbac=RBACService(),
        action_service=action_service,
        task_service=task_service,
        dag_run_service=dag_run_service,
        action_progress_hub=ActionProgressHub(),
        background_tasks=set(),
        llm_service=MagicMock(),
    )


def _engine(ctx) -> LangGraphAgenticEngine:
    return LangGraphAgenticEngine(AgenticOps(ctx))


async def _propose(engine: LangGraphAgenticEngine, session_id: str = "s1") -> None:
    req = ChatRequest(message="clear downstream", session_id=session_id)
    pc = PageContext(dag_id="etl", dag_run_id="r1")
    await engine.propose_safe_action(req, pc, [], EDIT_PERM, "m")


async def _has_pending(engine: LangGraphAgenticEngine, session_id: str) -> bool:
    """True when there is an active (non-expired) pending snapshot for this session."""
    return (await engine._pending_snapshot(session_id)) is not None


# ----------------------------- deletion after resolve ----------------------------- #

async def test_thread_deleted_after_approve():
    ctx = _ctx()
    engine = _engine(ctx)
    await _propose(engine, "s1")
    assert await _has_pending(engine, "s1"), "proposal should be pending after _start"

    await engine.intercept(ChatRequest(message="yes", session_id="s1"), "u1", EDIT_PERM)

    assert not await _has_pending(engine, "s1"), "no pending snapshot after approve"
    assert "s1" not in engine._threads, "thread registry must be cleared after approve"


async def test_thread_deleted_after_reject():
    ctx = _ctx()
    engine = _engine(ctx)
    await _propose(engine, "s1")
    assert await _has_pending(engine, "s1")

    await engine.intercept(ChatRequest(message="no", session_id="s1"), "u1", EDIT_PERM)

    assert not await _has_pending(engine, "s1"), "no pending snapshot after reject"
    assert "s1" not in engine._threads


async def test_thread_preserved_after_unrelated_turn():
    """C3: unrelated turn must NOT delete the thread — the proposal is kept for the next turn."""
    ctx = _ctx()
    engine = _engine(ctx)
    await _propose(engine, "s1")
    assert await _has_pending(engine, "s1")

    out = await engine.intercept(ChatRequest(message="show me the logs", session_id="s1"), "u1", EDIT_PERM)
    assert out is None  # fall through to normal routing

    assert await _has_pending(engine, "s1"), "pending snapshot must survive an unrelated turn (C3)"
    assert "s1" in engine._threads


async def test_thread_deleted_after_ttl_expiry():
    ctx = _ctx(ttl=-1)  # any proposal is already expired
    engine = _engine(ctx)
    await _propose(engine, "s1")
    # Backdate _threads so the TTL check fires (ttl=-1 means any age qualifies).
    engine._threads["s1"] = 0.0

    result = await engine.intercept(ChatRequest(message="yes", session_id="s1"), "u1", EDIT_PERM)
    assert result is None  # falls through on expiry

    assert not await _has_pending(engine, "s1"), "no pending snapshot after TTL expiry"
    assert "s1" not in engine._threads


# ----------------------------- opportunistic sweep ----------------------------- #

async def test_sweep_removes_expired_threads_on_start():
    ctx = _ctx(ttl=1)
    engine = _engine(ctx)

    # Park a proposal for session A and backdate its registry entry.
    await _propose(engine, "sA")
    engine._threads["sA"] = time.time() - 10  # make it look stale

    # Starting a new proposal for session B triggers _sweep.
    await _propose(engine, "sB")

    assert "sA" not in engine._threads, "stale thread must be swept from registry on _start"
    assert not await _has_pending(engine, "sA"), "stale thread must have no pending snapshot"
    assert "sB" in engine._threads


async def test_sweep_removes_expired_threads_on_intercept():
    ctx = _ctx(ttl=1)
    engine = _engine(ctx)

    await _propose(engine, "sA")
    engine._threads["sA"] = time.time() - 10  # backdate

    # Intercept on a different session triggers the sweep.
    await _propose(engine, "sB")
    await engine.intercept(ChatRequest(message="no", session_id="sB"), "u1", EDIT_PERM)

    assert "sA" not in engine._threads
    assert not await _has_pending(engine, "sA"), "stale thread swept during intercept"


# ----------------------------- bounded growth ----------------------------- #

async def test_thread_registry_empty_after_all_sessions_resolve():
    n = 20
    ctx = _ctx(ttl=300)
    engine = _engine(ctx)

    for i in range(n):
        sid = f"session-{i}"
        await _propose(engine, sid)
        await engine.intercept(ChatRequest(message="yes", session_id=sid), "u1", EDIT_PERM)

    assert len(engine._threads) == 0, "thread registry must be empty after all proposals resolve"


async def test_expired_sessions_swept_during_new_proposal():
    n = 10
    ctx = _ctx(ttl=1)
    engine = _engine(ctx)

    for i in range(n):
        await _propose(engine, f"old-{i}")
    # Backdate all so they look expired.
    for sid in list(engine._threads):
        engine._threads[sid] = time.time() - 10

    # A new proposal sweeps expired threads first.
    await _propose(engine, "new-session")

    assert len(engine._threads) == 1, "only the live session should remain in the registry"
    assert "new-session" in engine._threads
    for i in range(n):
        assert not await _has_pending(engine, f"old-{i}"), f"old-{i} must have no pending proposal"


# ----------------------------- concurrent approvals (M2) ----------------------------- #

async def test_concurrent_approvals_execute_exactly_once():
    """Two simultaneous 'yes' for the same session must fire the action exactly once."""
    ctx = _ctx()
    engine = _engine(ctx)
    await _propose(engine, "s1")

    results = await asyncio.gather(
        engine.intercept(ChatRequest(message="yes", session_id="s1"), "u1", EDIT_PERM),
        engine.intercept(ChatRequest(message="yes", session_id="s1"), "u1", EDIT_PERM),
    )

    executed = [r for r in results if r is not None]
    nones = [r for r in results if r is None]
    assert len(executed) == 1, "exactly one concurrent approval must succeed"
    assert len(nones) == 1, "the second concurrent approval must return None"
    assert ctx.action_service.execute_clear_downstream.await_count == 1


async def test_concurrent_approvals_leave_no_residual_state():
    """After two concurrent approvals, the thread registry and lock dict are clean."""
    ctx = _ctx()
    engine = _engine(ctx)
    await _propose(engine, "s1")

    await asyncio.gather(
        engine.intercept(ChatRequest(message="yes", session_id="s1"), "u1", EDIT_PERM),
        engine.intercept(ChatRequest(message="yes", session_id="s1"), "u1", EDIT_PERM),
    )

    assert "s1" not in engine._threads
    assert "s1" not in engine._locks
    assert not await _has_pending(engine, "s1")
