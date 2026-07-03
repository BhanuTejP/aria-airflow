"""Agentic approval workflow (Phase 1) — dispatcher interceptor + auto-proposal.

Covers the safety-critical state machine: propose → approve → execute with exact
targets, RBAC re-enforced at execution, single-consume, TTL expiry, and the
reject / unrelated branches. The feature is flag-gated; these tests force it on.
"""
from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest

from aria_plugin.config import AssistantSettings
from aria_plugin.models.actions import PendingAction
from aria_plugin.models.dag_models import DagRunState, TaskInstanceState
from aria_plugin.models.requests import ChatRequest
from aria_plugin.models.responses import (
    ConfidenceLevel, FactAnswerResponse, PermissionDeniedResponse,
    RunInvestigationResponse,
)
from aria_plugin.orchestration.action_progress import ActionProgressHub
from aria_plugin.security.rbac import RBACService
from aria_plugin.storage.session_store import InMemorySessionStore
from aria_plugin.orchestration.workflow_dispatcher import WorkflowDispatcher

EDIT_PERM = ["can_edit_dag_run"]


def _make_ctx(agentic: bool = True):
    settings = AssistantSettings(
        _env_file=None,
        AIRFLOW_ADAPTER="mock",
        LLM_DEFAULT_MODEL="test-model",
        ASSISTANT_AGENTIC_ACTIONS_ENABLED=agentic,
        ASSISTANT_AGENTIC_POLL_INTERVAL_SECONDS=0.0,
        ASSISTANT_AGENTIC_POLL_MAX_ATTEMPTS=1,
    )
    action_service = MagicMock()
    action_service.execute_retry = AsyncMock(return_value=True)
    task_service = MagicMock()
    task_service.get_failed_tasks = AsyncMock(return_value=[])
    task_service.get_task_instances = AsyncMock(return_value=[])
    dag_run_service = MagicMock()
    dag_run_service.get_run = AsyncMock(return_value=SimpleNamespace(state="running"))
    llm = MagicMock()
    llm._effective_default_model = MagicMock(return_value="test-model")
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


async def _drain(ctx):
    """Await any background pollers spawned during a test so they don't outlive it."""
    for task in list(ctx.background_tasks):
        await task


def _dispatcher(ctx):
    return WorkflowDispatcher(ctx=ctx)


def _investigation_response(targets):
    return RunInvestigationResponse(
        summary="2 failed runs",
        answer="Two DAGs failed.",
        confidence=ConfidenceLevel.HIGH,
        dag_id=targets[0]["dag_id"],
        dag_run_id=targets[0]["run_id"],
        action_targets=targets,
    )


# --------------------------- proposal injection --------------------------- #

async def test_proposes_from_investigation_targets():
    ctx = _make_ctx()
    disp = _dispatcher(ctx)
    req = ChatRequest(message="why did they fail", session_id="s1")
    targets = [
        {"dag_id": "etl", "run_id": "r1", "task_ids": ["a", "b"]},
        {"dag_id": "ml", "run_id": "r2", "task_ids": ["c"]},
    ]
    resp = _investigation_response(targets)

    proposed = await disp._maybe_propose_action(req, resp, EDIT_PERM)

    assert proposed is True
    assert "proceed? (yes / no)" in resp.answer
    pending = ctx.session_store.get_pending_action("s1")
    assert pending["action_type"] == "retry_failed"
    assert pending["targets"] == targets


async def test_no_proposal_without_permission():
    ctx = _make_ctx()
    disp = _dispatcher(ctx)
    req = ChatRequest(message="why did they fail", session_id="s1")
    resp = _investigation_response([{"dag_id": "etl", "run_id": "r1", "task_ids": ["a"]}])

    proposed = await disp._maybe_propose_action(req, resp, user_permissions=[])

    assert proposed is False
    assert ctx.session_store.get_pending_action("s1") is None
    assert "permission" in resp.answer.lower()


async def test_no_proposal_when_no_failed_tasks():
    ctx = _make_ctx()
    disp = _dispatcher(ctx)
    req = ChatRequest(message="all good", session_id="s1")
    resp = FactAnswerResponse(summary="", answer="No failures.", query_rows=[])

    proposed = await disp._maybe_propose_action(req, resp, EDIT_PERM)
    assert proposed is False
    assert ctx.session_store.get_pending_action("s1") is None


async def test_build_targets_from_query_rows_resolves_failed_tasks():
    ctx = _make_ctx()
    ctx.task_service.get_failed_tasks = AsyncMock(
        return_value=[SimpleNamespace(task_id="t1"), SimpleNamespace(task_id="t2")]
    )
    disp = _dispatcher(ctx)
    resp = FactAnswerResponse(
        summary="", answer="2 failed runs",
        query_rows=[
            {"dag_id": "etl", "run_id": "r1"},
            {"dag_id": "etl", "run_id": "r1"},  # duplicate collapsed
            {"dag_id": "ml", "run_id": "r2"},
        ],
    )

    targets, total = await disp._agentic.ops.build_retry_targets(resp)

    assert targets == [
        {"dag_id": "etl", "run_id": "r1", "task_ids": ["t1", "t2"]},
        {"dag_id": "ml", "run_id": "r2", "task_ids": ["t1", "t2"]},
    ]
    assert total == 2


# ----------------------------- execution path ----------------------------- #

async def test_execute_pending_calls_action_service_with_exact_targets():
    ctx = _make_ctx()
    disp = _dispatcher(ctx)
    pending = PendingAction(
        action_type="retry_failed",
        targets=[{"dag_id": "etl", "run_id": "r1", "task_ids": ["a", "b"]}],
        requires_permission="can_edit_dag_run",
    )

    resp = await disp._execute_pending(pending, "s1", "u1", EDIT_PERM)

    ctx.action_service.execute_retry.assert_awaited_once_with("etl", "r1", ["a", "b"])
    assert isinstance(resp, FactAnswerResponse)
    assert "✅" in resp.answer
    # executed action is remembered for a later "did it work?"
    stored = ctx.session_store.get("s1", "last_executed_action")
    assert stored["targets"] == [{"dag_id": "etl", "run_id": "r1", "task_ids": ["a", "b"]}]
    # a background poller is tracking the outcome → client gets a stream handle
    assert resp.action_stream_session == "s1"
    await _drain(ctx)


async def test_execute_pending_apply_fix_and_retry_passes_snippet_kwargs():
    """apply_fix_and_retry's extra target fields (original/replacement snippet) must reach
    the executor as kwargs, and the RBAC check must use its own can_edit_dag_code permission
    rather than can_edit_dag_run."""
    ctx = _make_ctx()
    ctx.action_service.execute_apply_fix_and_retry = AsyncMock(return_value=True)
    disp = _dispatcher(ctx)
    pending = PendingAction(
        action_type="apply_fix_and_retry",
        targets=[{
            "dag_id": "etl", "run_id": "r1", "task_ids": ["a"],
            "original_snippet": "raise RuntimeError('boom')",
            "replacement_snippet": "return 'ok'",
        }],
        requires_permission="can_edit_dag_code",
    )

    # can_edit_dag_run alone (retry/clear's permission) must NOT be enough.
    denied = await disp._execute_pending(pending, "s0", "u0", ["can_edit_dag_run"])
    assert isinstance(denied, PermissionDeniedResponse)
    ctx.action_service.execute_apply_fix_and_retry.assert_not_awaited()

    resp = await disp._execute_pending(pending, "s1", "u1", ["can_edit_dag_code"])

    ctx.action_service.execute_apply_fix_and_retry.assert_awaited_once_with(
        "etl", "r1", ["a"],
        original_snippet="raise RuntimeError('boom')",
        replacement_snippet="return 'ok'",
    )
    assert isinstance(resp, FactAnswerResponse)
    assert "✅" in resp.answer
    await _drain(ctx)


async def test_execute_pending_denied_without_permission():
    ctx = _make_ctx()
    disp = _dispatcher(ctx)
    pending = PendingAction(
        action_type="retry_failed",
        targets=[{"dag_id": "etl", "run_id": "r1", "task_ids": ["a"]}],
    )

    resp = await disp._execute_pending(pending, "s1", "u1", user_permissions=[])

    assert isinstance(resp, PermissionDeniedResponse)
    ctx.action_service.execute_retry.assert_not_awaited()


async def test_execute_pending_rejects_non_allowlisted_action():
    ctx = _make_ctx()
    disp = _dispatcher(ctx)
    # trigger_dag has an RBAC mapping (so it passes the permission check) but is not in
    # the agentic registry → refused by the allow-list guard at execution.
    pending = PendingAction(
        action_type="trigger_dag",
        targets=[{"dag_id": "etl", "run_id": "r1", "task_ids": ["a"]}],
    )
    resp = await disp._execute_pending(pending, "s1", "u1", ["can_create_dag_run"])

    assert isinstance(resp, FactAnswerResponse)
    assert "isn't supported" in resp.answer
    ctx.action_service.execute_retry.assert_not_awaited()


# --------------------------- interceptor branches ------------------------- #

async def test_intercept_approve_executes_and_single_consumes():
    ctx = _make_ctx()
    disp = _dispatcher(ctx)
    pending = PendingAction(
        action_type="retry_failed",
        targets=[{"dag_id": "etl", "run_id": "r1", "task_ids": ["a"]}],
    )
    ctx.session_store.set_pending_action("s1", pending.model_dump(), ttl_seconds=300)

    req = ChatRequest(message="yes", session_id="s1")
    result = await disp._intercept_pending_action(req, "u1", EDIT_PERM)

    assert result is not None
    resp, executed_type = result
    assert executed_type == "retry_failed"
    ctx.action_service.execute_retry.assert_awaited_once()
    # single-consume: pending cleared, a second "yes" no longer intercepts
    assert ctx.session_store.get_pending_action("s1") is None
    assert await disp._intercept_pending_action(req, "u1", EDIT_PERM) is None
    await _drain(ctx)


async def test_intercept_reject_clears_without_executing():
    ctx = _make_ctx()
    disp = _dispatcher(ctx)
    pending = PendingAction(action_type="retry_failed", targets=[{"dag_id": "etl", "run_id": "r1", "task_ids": ["a"]}])
    ctx.session_store.set_pending_action("s1", pending.model_dump(), ttl_seconds=300)

    req = ChatRequest(message="no", session_id="s1")
    result = await disp._intercept_pending_action(req, "u1", EDIT_PERM)

    assert result is not None
    resp, executed_type = result
    assert executed_type is None
    ctx.action_service.execute_retry.assert_not_awaited()
    assert ctx.session_store.get_pending_action("s1") is None


async def test_intercept_unrelated_preserves_proposal():
    ctx = _make_ctx()
    disp = _dispatcher(ctx)
    pending = PendingAction(action_type="retry_failed", targets=[{"dag_id": "etl", "run_id": "r1", "task_ids": ["a"]}])
    ctx.session_store.set_pending_action("s1", pending.model_dump(), ttl_seconds=300)

    req = ChatRequest(message="show me the logs", session_id="s1")
    result = await disp._intercept_pending_action(req, "u1", EDIT_PERM)

    assert result is None  # fall through to normal routing
    assert ctx.session_store.get_pending_action("s1") is not None  # proposal preserved (C3)


async def test_clarifying_turn_then_yes_executes():
    """C3: a clarifying question must not void the pending proposal."""
    ctx = _make_ctx()
    disp = _dispatcher(ctx)
    pending = PendingAction(action_type="retry_failed", targets=[{"dag_id": "etl", "run_id": "r1", "task_ids": ["a"]}])
    ctx.session_store.set_pending_action("s1", pending.model_dump(), ttl_seconds=300)

    # unrelated turn — proposal must survive
    clarify = ChatRequest(message="show me the logs", session_id="s1")
    assert await disp._intercept_pending_action(clarify, "u1", EDIT_PERM) is None
    assert ctx.session_store.get_pending_action("s1") is not None

    # approval turn — must execute
    approve = ChatRequest(message="yes", session_id="s1")
    result = await disp._intercept_pending_action(approve, "u1", EDIT_PERM)
    assert result is not None
    _, executed_type = result
    assert executed_type == "retry_failed"
    ctx.action_service.execute_retry.assert_awaited_once()
    await _drain(ctx)


async def test_pending_reminder_returned_when_proposal_live():
    """get_pending_reminder returns a non-empty string while a proposal is parked."""
    ctx = _make_ctx()
    disp = _dispatcher(ctx)
    pending = PendingAction(action_type="retry_failed", targets=[{"dag_id": "etl", "run_id": "r1", "task_ids": ["a"]}])
    ctx.session_store.set_pending_action("s1", pending.model_dump(), ttl_seconds=300)

    reminder = await disp._agentic.get_pending_reminder("s1")
    assert reminder is not None
    assert "retry" in reminder
    assert "pending" in reminder


async def test_pending_reminder_none_when_no_proposal():
    """get_pending_reminder returns None when no proposal is parked."""
    ctx = _make_ctx()
    disp = _dispatcher(ctx)
    assert await disp._agentic.get_pending_reminder("s1") is None


async def test_intercept_expired_falls_through():
    ctx = _make_ctx()
    disp = _dispatcher(ctx)
    pending = PendingAction(action_type="retry_failed", targets=[{"dag_id": "etl", "run_id": "r1", "task_ids": ["a"]}])
    ctx.session_store.set_pending_action("s1", pending.model_dump(), ttl_seconds=-1)

    req = ChatRequest(message="yes", session_id="s1")
    result = await disp._intercept_pending_action(req, "u1", EDIT_PERM)

    assert result is None
    ctx.action_service.execute_retry.assert_not_awaited()


async def test_no_pending_action_falls_through():
    ctx = _make_ctx()
    disp = _dispatcher(ctx)
    req = ChatRequest(message="yes", session_id="s1")
    assert await disp._intercept_pending_action(req, "u1", EDIT_PERM) is None


# ------------------------- end-to-end via dispatch ------------------------ #

async def test_dispatch_approve_end_to_end():
    ctx = _make_ctx()
    disp = _dispatcher(ctx)
    pending = PendingAction(
        action_type="retry_failed",
        targets=[{"dag_id": "etl", "run_id": "r1", "task_ids": ["a", "b"]}],
    )
    ctx.session_store.set_pending_action("s1", pending.model_dump(), ttl_seconds=300)

    # intent router / workflow must NOT run on the approval turn
    disp._intent_router.classify = AsyncMock(side_effect=AssertionError("should not route"))
    disp._run_workflow = AsyncMock(side_effect=AssertionError("should not run workflow"))

    req = ChatRequest(message="yes", session_id="s1")
    resp = await disp.dispatch(req, user_id="u1", user_permissions=EDIT_PERM)

    ctx.action_service.execute_retry.assert_awaited_once_with("etl", "r1", ["a", "b"])
    assert "✅" in resp.answer
    ctx.audit_service.log_request.assert_awaited_once()
    await _drain(ctx)


async def test_dispatch_routes_action_followup_when_flag_on():
    ctx = _make_ctx()
    disp = _dispatcher(ctx)
    ctx.session_store.set("s1", "last_executed_action", {
        "action_type": "retry_failed",
        "targets": [{"dag_id": "etl", "run_id": "r1", "task_ids": ["a"]}],
        "executed_at": 0.0,
    })
    routing = SimpleNamespace(intent="action_followup", routing_source="keyword_rule", confidence=1.0)
    disp._intent_router.classify = AsyncMock(return_value=routing)
    disp._run_workflow = AsyncMock(side_effect=AssertionError("followup must not hit a workflow"))

    req = ChatRequest(message="did it work?", session_id="s1")
    resp = await disp.dispatch(req, user_id="u1", user_permissions=EDIT_PERM)

    assert "Outcome" in resp.answer
    ctx.task_service.get_task_instances.assert_awaited()


async def test_dispatch_action_followup_remaps_to_nl_query_when_flag_off():
    ctx = _make_ctx(agentic=False)
    disp = _dispatcher(ctx)
    routing = SimpleNamespace(intent="action_followup", routing_source="keyword_rule", confidence=1.0)
    disp._intent_router.classify = AsyncMock(return_value=routing)
    captured = {}

    async def fake_run_workflow(intent, *a, **k):
        captured["intent"] = intent
        return FactAnswerResponse(summary="", answer="data")
    disp._run_workflow = fake_run_workflow

    req = ChatRequest(message="did it work?", session_id="s1")
    resp = await disp.dispatch(req, user_id="u1", user_permissions=EDIT_PERM)

    assert captured["intent"] == "nl_query"
    assert resp.answer == "data"


async def test_followup_without_prior_action_is_friendly():
    ctx = _make_ctx()
    disp = _dispatcher(ctx)
    req = ChatRequest(message="did it work?", session_id="s1")
    resp = await disp._handle_action_followup(req)
    assert "don't have a recent action" in resp.answer


async def test_followup_prefers_cached_resolved_outcome():
    from aria_plugin.orchestration import action_poller
    ctx = _make_ctx()
    disp = _dispatcher(ctx)
    ctx.session_store.set("s1", "last_executed_action", {
        "action_type": "retry_failed",
        "targets": [{"dag_id": "etl", "run_id": "r1", "task_ids": ["a"]}],
        "executed_at": 0.0,
    })
    ctx.session_store.set("s1", action_poller.OUTCOME_KEY, {
        "targets": [{"dag_id": "etl", "run_id": "r1", "task_ids": ["a"]}],
        "summary": "etl (run r1) — run is success: ✅ 1 succeeded (a)",
        "resolved": True,
        "updated_at": 0.0,
    })

    req = ChatRequest(message="did it work?", session_id="s1")
    resp = await disp._handle_action_followup(req)

    # cached resolved snapshot used → no fresh live re-query
    assert "✅ 1 succeeded (a)" in resp.answer
    ctx.task_service.get_task_instances.assert_not_awaited()


async def test_followup_reports_outcome_per_target():
    ctx = _make_ctx()
    ctx.task_service.get_task_instances = AsyncMock(return_value=[
        SimpleNamespace(task_id="a", state=TaskInstanceState.SUCCESS),
        SimpleNamespace(task_id="b", state=TaskInstanceState.FAILED),
    ])
    ctx.dag_run_service.get_run = AsyncMock(return_value=SimpleNamespace(state=DagRunState.RUNNING))
    disp = _dispatcher(ctx)
    ctx.session_store.set("s1", "last_executed_action", {
        "action_type": "retry_failed",
        "targets": [{"dag_id": "etl", "run_id": "r1", "task_ids": ["a", "b"]}],
        "executed_at": 0.0,
    })

    req = ChatRequest(message="did it work?", session_id="s1")
    resp = await disp._handle_action_followup(req)

    assert "✅ 1 succeeded (a)" in resp.answer
    assert "❌ 1 still failing (b)" in resp.answer
    assert "run is running" in resp.answer


# ----------------------- Phase 4: clear_downstream ------------------------ #

async def test_execute_pending_clear_downstream_calls_clear_executor():
    ctx = _make_ctx()
    ctx.action_service.execute_clear_downstream = AsyncMock(return_value=True)
    disp = _dispatcher(ctx)
    pending = PendingAction(
        action_type="clear_downstream",
        targets=[{"dag_id": "etl", "run_id": "r1", "task_ids": ["a", "b"]}],
        requires_permission="can_edit_dag_run",
    )

    resp = await disp._execute_pending(pending, "s1", "u1", EDIT_PERM)

    ctx.action_service.execute_clear_downstream.assert_awaited_once_with("etl", "r1", ["a", "b"])
    ctx.action_service.execute_retry.assert_not_awaited()
    assert "Clearing" in resp.answer and "clear & re-run downstream" in resp.answer
    await _drain(ctx)


async def test_propose_safe_action_clear_builds_proposal_with_caution():
    from aria_plugin.models.requests import PageContext
    ctx = _make_ctx()
    ctx.task_service.get_failed_tasks = AsyncMock(
        return_value=[SimpleNamespace(task_id="t1"), SimpleNamespace(task_id="t2")]
    )
    disp = _dispatcher(ctx)
    req = ChatRequest(message="clear the downstream tasks for that run", session_id="s1")
    pc = PageContext(dag_id="etl", dag_run_id="r1")

    resp, proposed = await disp._propose_safe_action(req, pc, [], EDIT_PERM, "m")

    assert proposed is True
    assert "downstream" in resp.answer.lower()
    assert "yes / no" in resp.answer
    pending = ctx.session_store.get_pending_action("s1")
    assert pending["action_type"] == "clear_downstream"
    assert pending["targets"] == [{"dag_id": "etl", "run_id": "r1", "task_ids": ["t1", "t2"]}]


async def test_propose_safe_action_denied_without_permission():
    from aria_plugin.models.requests import PageContext
    ctx = _make_ctx()
    disp = _dispatcher(ctx)
    req = ChatRequest(message="clear downstream tasks", session_id="s1")
    pc = PageContext(dag_id="etl", dag_run_id="r1")

    resp, proposed = await disp._propose_safe_action(req, pc, [], user_permissions=[], effective_model="m")

    assert proposed is False
    assert isinstance(resp, PermissionDeniedResponse)
    # never reaches the failed-task fetch when permission is missing
    ctx.task_service.get_failed_tasks.assert_not_awaited()
    assert ctx.session_store.get_pending_action("s1") is None


async def test_propose_safe_action_partial_when_no_context():
    from aria_plugin.models.requests import PageContext
    from aria_plugin.models.responses import PartialResponse
    ctx = _make_ctx()
    disp = _dispatcher(ctx)
    req = ChatRequest(message="retry the failed tasks", session_id="s1")
    pc = PageContext()  # no dag_id / run_id, no history

    resp, proposed = await disp._propose_safe_action(req, pc, [], EDIT_PERM, "m")

    assert proposed is False
    assert isinstance(resp, PartialResponse)


async def test_dispatch_safe_action_proposes_when_flag_on():
    ctx = _make_ctx()
    disp = _dispatcher(ctx)
    routing = SimpleNamespace(intent="safe_action", routing_source="keyword_rule", confidence=1.0)
    disp._intent_router.classify = AsyncMock(return_value=routing)
    disp._run_workflow = AsyncMock(side_effect=AssertionError("flag-on safe_action must not hit the legacy workflow"))
    disp._propose_safe_action = AsyncMock(
        return_value=(FactAnswerResponse(summary="", answer="I can clear… proceed? (yes / no)"), True)
    )

    req = ChatRequest(message="clear downstream tasks", session_id="s1")
    resp = await disp.dispatch(req, user_id="u1", user_permissions=EDIT_PERM)

    assert "yes / no" in resp.answer
    disp._propose_safe_action.assert_awaited_once()


async def test_dispatch_safe_action_uses_legacy_workflow_when_flag_off():
    ctx = _make_ctx(agentic=False)
    disp = _dispatcher(ctx)
    routing = SimpleNamespace(intent="safe_action", routing_source="keyword_rule", confidence=1.0)
    disp._intent_router.classify = AsyncMock(return_value=routing)
    sentinel = FactAnswerResponse(summary="", answer="legacy token path")
    disp._run_workflow = AsyncMock(return_value=sentinel)

    req = ChatRequest(message="retry the failed tasks", session_id="s1")
    resp = await disp.dispatch(req, user_id="u1", user_permissions=EDIT_PERM)

    assert resp.answer == "legacy token path"
    disp._run_workflow.assert_awaited_once()


async def test_dispatch_flag_off_ignores_pending_action():
    ctx = _make_ctx(agentic=False)
    disp = _dispatcher(ctx)
    pending = PendingAction(action_type="retry_failed", targets=[{"dag_id": "etl", "run_id": "r1", "task_ids": ["a"]}])
    ctx.session_store.set_pending_action("s1", pending.model_dump(), ttl_seconds=300)

    routing = SimpleNamespace(intent="general_chat", routing_source="keyword", confidence=0.9)
    disp._intent_router.classify = AsyncMock(return_value=routing)
    disp._run_workflow = AsyncMock(return_value=FactAnswerResponse(summary="", answer="hi"))

    req = ChatRequest(message="yes", session_id="s1")
    resp = await disp.dispatch(req, user_id="u1", user_permissions=EDIT_PERM)

    # flag off → "yes" routed normally, action never fires
    ctx.action_service.execute_retry.assert_not_awaited()
    assert resp.answer == "hi"


# ----------------------- C2: GET non-mutating (allow_actions=False) --------- #

async def test_allow_actions_false_does_not_execute_parked_action():
    """GET /chat/stream passes allow_actions=False — a 'yes' must not fire the executor."""
    ctx = _make_ctx()
    disp = _dispatcher(ctx)
    pending = PendingAction(
        action_type="retry_failed",
        targets=[{"dag_id": "etl", "run_id": "r1", "task_ids": ["a"]}],
        requires_permission="can_edit_dag_run",
    )
    ctx.session_store.set_pending_action("s1", pending.model_dump(), ttl_seconds=300)

    routing = SimpleNamespace(intent="general_chat", routing_source="keyword", confidence=0.9)
    disp._intent_router.classify = AsyncMock(return_value=routing)
    disp._run_workflow = AsyncMock(return_value=FactAnswerResponse(summary="", answer="normal answer"))

    req = ChatRequest(message="yes", session_id="s1")
    resp = await disp.dispatch(req, user_id="u1", user_permissions=EDIT_PERM, allow_actions=False)

    ctx.action_service.execute_retry.assert_not_awaited()
    assert resp.answer == "normal answer"


async def test_allow_actions_true_executes_parked_action():
    """POST /chat passes allow_actions=True (default) — a 'yes' must fire the executor."""
    ctx = _make_ctx()
    disp = _dispatcher(ctx)
    pending = PendingAction(
        action_type="retry_failed",
        targets=[{"dag_id": "etl", "run_id": "r1", "task_ids": ["a"]}],
        requires_permission="can_edit_dag_run",
    )
    ctx.session_store.set_pending_action("s1", pending.model_dump(), ttl_seconds=300)

    req = ChatRequest(message="yes", session_id="s1")
    resp = await disp.dispatch(req, user_id="u1", user_permissions=EDIT_PERM, allow_actions=True)

    ctx.action_service.execute_retry.assert_awaited_once()
    assert "Triggering" in resp.answer or "retry" in resp.answer.lower()
    await _drain(ctx)


# ----------------------- L1: audit outcome accuracy ----------------------- #

async def test_audit_approved_sets_executed_outcome():
    """Approve path: audit record has action_outcome='executed' and action_executed=True."""
    ctx = _make_ctx()
    disp = _dispatcher(ctx)
    pending = PendingAction(
        action_type="retry_failed",
        targets=[{"dag_id": "etl", "run_id": "r1", "task_ids": ["a"]}],
        requires_permission="can_edit_dag_run",
    )
    ctx.session_store.set_pending_action("s1", pending.model_dump(), ttl_seconds=300)

    req = ChatRequest(message="yes", session_id="s1")
    await disp.dispatch(req, user_id="u1", user_permissions=EDIT_PERM)

    record = ctx.audit_service.log_request.call_args[0][0]
    assert record.action_outcome == "executed"
    assert record.action_executed is True
    assert record.pending_action_id == pending.id
    await _drain(ctx)


async def test_audit_approved_without_permission_sets_denied():
    """RBAC denial at execution: action_outcome='denied', action_executed=False."""
    ctx = _make_ctx()
    disp = _dispatcher(ctx)
    pending = PendingAction(
        action_type="retry_failed",
        targets=[{"dag_id": "etl", "run_id": "r1", "task_ids": ["a"]}],
        requires_permission="can_edit_dag_run",
    )
    ctx.session_store.set_pending_action("s1", pending.model_dump(), ttl_seconds=300)

    req = ChatRequest(message="yes", session_id="s1")
    await disp.dispatch(req, user_id="u1", user_permissions=[])

    record = ctx.audit_service.log_request.call_args[0][0]
    assert record.action_outcome == "denied"
    assert record.action_executed is False
    ctx.action_service.execute_retry.assert_not_awaited()


async def test_audit_all_targets_fail_sets_failed():
    """All executors raise: action_outcome='failed', action_executed=False."""
    ctx = _make_ctx()
    ctx.action_service.execute_retry = AsyncMock(side_effect=Exception("network error"))
    disp = _dispatcher(ctx)
    pending = PendingAction(
        action_type="retry_failed",
        targets=[{"dag_id": "etl", "run_id": "r1", "task_ids": ["a"]}],
        requires_permission="can_edit_dag_run",
    )
    ctx.session_store.set_pending_action("s1", pending.model_dump(), ttl_seconds=300)

    req = ChatRequest(message="yes", session_id="s1")
    await disp.dispatch(req, user_id="u1", user_permissions=EDIT_PERM)

    record = ctx.audit_service.log_request.call_args[0][0]
    assert record.action_outcome == "failed"
    assert record.action_executed is False


async def test_allow_actions_false_does_not_park_safe_action_proposal():
    """GET does not park a PendingAction even when routing.intent == 'safe_action'."""
    ctx = _make_ctx()
    disp = _dispatcher(ctx)
    routing = SimpleNamespace(intent="safe_action", routing_source="keyword_rule", confidence=1.0)
    disp._intent_router.classify = AsyncMock(return_value=routing)
    sentinel = FactAnswerResponse(summary="", answer="legacy path")
    disp._run_workflow = AsyncMock(return_value=sentinel)

    req = ChatRequest(message="retry the failed tasks", session_id="s1")
    await disp.dispatch(req, user_id="u1", user_permissions=EDIT_PERM, allow_actions=False)

    # agentic proposal branch skipped → nothing parked
    assert ctx.session_store.get_pending_action("s1") is None
    disp._run_workflow.assert_awaited_once()


async def test_allow_actions_false_does_not_park_auto_proposal():
    """C4: GET auto-proposal path must not park a PendingAction even when the response
    has failed runs that would normally trigger an auto-proposal."""
    ctx = _make_ctx()
    disp = _dispatcher(ctx)
    targets = [{"dag_id": "etl", "run_id": "r1", "task_ids": ["a"]}]
    routing = SimpleNamespace(intent="run_investigation", routing_source="keyword", confidence=0.9)
    disp._intent_router.classify = AsyncMock(return_value=routing)
    disp._run_workflow = AsyncMock(return_value=_investigation_response(targets))

    req = ChatRequest(message="show me failed runs", session_id="s1")
    await disp.dispatch(req, user_id="u1", user_permissions=EDIT_PERM, allow_actions=False)

    assert ctx.session_store.get_pending_action("s1") is None


async def test_allow_actions_true_parks_auto_proposal():
    """C4 inverse: POST auto-proposal path does park a PendingAction when response has failed runs."""
    ctx = _make_ctx()
    disp = _dispatcher(ctx)
    targets = [{"dag_id": "etl", "run_id": "r1", "task_ids": ["a"]}]
    routing = SimpleNamespace(intent="run_investigation", routing_source="keyword", confidence=0.9)
    disp._intent_router.classify = AsyncMock(return_value=routing)
    disp._run_workflow = AsyncMock(return_value=_investigation_response(targets))

    req = ChatRequest(message="show me failed runs", session_id="s1")
    await disp.dispatch(req, user_id="u1", user_permissions=EDIT_PERM, allow_actions=True)

    pending = ctx.session_store.get_pending_action("s1")
    assert pending is not None
    assert pending["action_type"] == "retry_failed"


# ----------------------- L2: enable_actions=False messaging ---------------- #

def _make_ctx_actions_disabled(agentic: bool = True):
    settings = AssistantSettings(
        _env_file=None,
        AIRFLOW_ADAPTER="mock",
        LLM_DEFAULT_MODEL="test-model",
        ASSISTANT_AGENTIC_ACTIONS_ENABLED=agentic,
        ASSISTANT_ENABLE_ACTIONS=False,
        ASSISTANT_AGENTIC_POLL_INTERVAL_SECONDS=0.0,
        ASSISTANT_AGENTIC_POLL_MAX_ATTEMPTS=1,
    )
    action_service = MagicMock()
    action_service.execute_retry = AsyncMock(return_value=True)
    task_service = MagicMock()
    task_service.get_failed_tasks = AsyncMock(return_value=[])
    task_service.get_task_instances = AsyncMock(return_value=[])
    dag_run_service = MagicMock()
    dag_run_service.get_run = AsyncMock(return_value=SimpleNamespace(state="running"))
    llm = MagicMock()
    llm._effective_default_model = MagicMock(return_value="test-model")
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


async def test_no_proposal_when_actions_disabled():
    """maybe_propose with enable_actions=False: no proposal parked, disabled note in answer."""
    ctx = _make_ctx_actions_disabled()
    disp = _dispatcher(ctx)
    req = ChatRequest(message="why did they fail", session_id="s1")
    targets = [{"dag_id": "etl", "run_id": "r1", "task_ids": ["a", "b"]}]
    resp = _investigation_response(targets)

    proposed = await disp._maybe_propose_action(req, resp, EDIT_PERM)

    assert proposed is False
    assert ctx.session_store.get_pending_action("s1") is None
    assert "disabled" in resp.answer.lower()
    ctx.action_service.execute_retry.assert_not_awaited()


async def test_propose_safe_action_disabled_when_actions_disabled():
    """propose_safe_action with enable_actions=False: returns (fact, False), no proposal parked."""
    from aria_plugin.models.requests import PageContext
    ctx = _make_ctx_actions_disabled()
    disp = _dispatcher(ctx)
    req = ChatRequest(message="retry the failed tasks", session_id="s1")
    pc = PageContext(dag_id="etl", dag_run_id="r1")

    resp, proposed = await disp._propose_safe_action(req, pc, [], EDIT_PERM, "m")

    assert proposed is False
    assert ctx.session_store.get_pending_action("s1") is None
    assert "disabled" in resp.answer.lower()
    ctx.task_service.get_failed_tasks.assert_not_awaited()
    ctx.action_service.execute_retry.assert_not_awaited()


async def test_run_action_disabled_returns_single_clear_message():
    """run_action with enable_actions=False: one clear message, executor not called."""
    ctx = _make_ctx_actions_disabled()
    disp = _dispatcher(ctx)
    pending = PendingAction(
        action_type="retry_failed",
        targets=[
            {"dag_id": "etl", "run_id": "r1", "task_ids": ["a"]},
            {"dag_id": "ml", "run_id": "r2", "task_ids": ["b"]},
        ],
        requires_permission="can_edit_dag_run",
    )

    resp = await disp._execute_pending(pending, "s1", "u1", EDIT_PERM)

    assert isinstance(resp, FactAnswerResponse)
    assert "disabled" in resp.answer.lower()
    # single message — not one error per target
    assert resp.answer.count("etl") == 0
    assert resp.answer.count("ml") == 0
    ctx.action_service.execute_retry.assert_not_awaited()
    audit = ctx.session_store.get("s1", "last_action_audit")
    assert audit["outcome"] == "denied"
    assert audit["pending_action_id"] == pending.id


# ----------------------- L3: trigger-line cosmetics ----------------------- #

async def test_trigger_line_deduplicates_dag_ids():
    """Multiple runs of the same DAG appear once in the trigger line, not duplicated."""
    ctx = _make_ctx()
    disp = _dispatcher(ctx)
    pending = PendingAction(
        action_type="retry_failed",
        targets=[
            {"dag_id": "etl", "run_id": "r1", "task_ids": ["a"]},
            {"dag_id": "etl", "run_id": "r2", "task_ids": ["b"]},
            {"dag_id": "ml", "run_id": "r3", "task_ids": ["c"]},
        ],
        requires_permission="can_edit_dag_run",
    )

    resp = await disp._execute_pending(pending, "s1", "u1", EDIT_PERM)

    assert isinstance(resp, FactAnswerResponse)
    assert "✅" in resp.answer
    # "etl" appears exactly once despite two runs being triggered
    assert resp.answer.count("etl") == 1
    assert "ml" in resp.answer
    await _drain(ctx)


async def test_trigger_line_shows_cap_note_when_total_runs_exceeds_targets():
    """When total_runs > len(targets), the trigger line includes '(first N of M runs)'."""
    ctx = _make_ctx()
    disp = _dispatcher(ctx)
    pending = PendingAction(
        action_type="retry_failed",
        targets=[
            {"dag_id": "etl", "run_id": "r1", "task_ids": ["a"]},
            {"dag_id": "ml", "run_id": "r2", "task_ids": ["b"]},
        ],
        total_runs=8,
        requires_permission="can_edit_dag_run",
    )

    resp = await disp._execute_pending(pending, "s1", "u1", EDIT_PERM)

    assert isinstance(resp, FactAnswerResponse)
    assert "(first 2 of 8 runs)" in resp.answer
    await _drain(ctx)


async def test_proposal_shows_cap_note_when_total_runs_exceeds_targets():
    """Proposal copy includes '(first N of M)' when build_retry_targets was capped."""
    ctx = _make_ctx()
    ctx.task_service.get_failed_tasks = AsyncMock(
        return_value=[SimpleNamespace(task_id="t1")]
    )
    disp = _dispatcher(ctx)
    # 6 unique rows → 5 cap; all have failures → total_eligible == 6
    query_rows = [{"dag_id": f"dag{i}", "run_id": f"r{i}"} for i in range(6)]
    resp = FactAnswerResponse(summary="", answer="runs", query_rows=query_rows)
    req = ChatRequest(message="why did they fail", session_id="s1")

    proposed = await disp._maybe_propose_action(req, resp, EDIT_PERM)

    assert proposed is True
    assert "(first 5 of 6)" in resp.answer


# ----------------------- S1: target re-validation at execution ------------ #

async def test_execute_all_resolved_returns_noop():
    """All proposed tasks resolved out-of-band before approval: executor not called,
    response says 'already resolved', audit outcome is 'noop'."""
    ctx = _make_ctx()
    ctx.task_service.get_task_instances = AsyncMock(return_value=[
        SimpleNamespace(task_id="a", state=TaskInstanceState.SUCCESS),
        SimpleNamespace(task_id="b", state=TaskInstanceState.RUNNING),
    ])
    disp = _dispatcher(ctx)
    pending = PendingAction(
        action_type="retry_failed",
        targets=[{"dag_id": "etl", "run_id": "r1", "task_ids": ["a", "b"]}],
        requires_permission="can_edit_dag_run",
    )

    resp = await disp._execute_pending(pending, "s1", "u1", EDIT_PERM)

    ctx.action_service.execute_retry.assert_not_awaited()
    assert isinstance(resp, FactAnswerResponse)
    assert "already resolved" in resp.answer.lower()
    audit = ctx.session_store.get("s1", "last_action_audit")
    assert audit["outcome"] == "noop"
    assert audit["pending_action_id"] == pending.id


async def test_execute_partial_resolution_retries_still_failed_subset():
    """Task 'a' succeeds out-of-band; task 'b' still failed — only 'b' is retried."""
    ctx = _make_ctx()
    ctx.task_service.get_task_instances = AsyncMock(return_value=[
        SimpleNamespace(task_id="a", state=TaskInstanceState.SUCCESS),
        SimpleNamespace(task_id="b", state=TaskInstanceState.FAILED),
    ])
    disp = _dispatcher(ctx)
    pending = PendingAction(
        action_type="retry_failed",
        targets=[{"dag_id": "etl", "run_id": "r1", "task_ids": ["a", "b"]}],
        requires_permission="can_edit_dag_run",
    )

    resp = await disp._execute_pending(pending, "s1", "u1", EDIT_PERM)

    ctx.action_service.execute_retry.assert_awaited_once_with("etl", "r1", ["b"])
    assert "✅" in resp.answer
    await _drain(ctx)


async def test_execute_deleted_run_is_noop_not_failure():
    """When get_task_instances raises (run deleted), treat the target as noop — not a
    hard executor failure — and return 'already resolved'."""
    ctx = _make_ctx()
    ctx.task_service.get_task_instances = AsyncMock(side_effect=Exception("run not found"))
    disp = _dispatcher(ctx)
    pending = PendingAction(
        action_type="retry_failed",
        targets=[{"dag_id": "etl", "run_id": "r1", "task_ids": ["a"]}],
        requires_permission="can_edit_dag_run",
    )

    resp = await disp._execute_pending(pending, "s1", "u1", EDIT_PERM)

    ctx.action_service.execute_retry.assert_not_awaited()
    assert isinstance(resp, FactAnswerResponse)
    assert "already resolved" in resp.answer.lower()
    audit = ctx.session_store.get("s1", "last_action_audit")
    assert audit["outcome"] == "noop"


# ----------------------- L4: owner-scoped action follow-up ---------------- #

async def test_followup_different_user_cannot_read_outcome():
    """L4: User B on the same session cannot read user A's action outcome."""
    ctx = _make_ctx()
    disp = _dispatcher(ctx)
    ctx.session_store.set("s1", "last_executed_action", {
        "action_type": "retry_failed",
        "targets": [{"dag_id": "etl", "run_id": "r1", "task_ids": ["a"]}],
        "executed_at": 0.0,
        "user_id": "user-a",
    })

    req = ChatRequest(message="did it work?", session_id="s1")
    resp = await disp._handle_action_followup(req, user_id="user-b")

    assert "don't have a recent action" in resp.answer
    ctx.task_service.get_task_instances.assert_not_awaited()


async def test_followup_owner_can_read_own_outcome():
    """L4: The approving user can still read their own outcome."""
    ctx = _make_ctx()
    ctx.task_service.get_task_instances = AsyncMock(return_value=[
        SimpleNamespace(task_id="a", state=TaskInstanceState.SUCCESS),
    ])
    disp = _dispatcher(ctx)
    ctx.session_store.set("s1", "last_executed_action", {
        "action_type": "retry_failed",
        "targets": [{"dag_id": "etl", "run_id": "r1", "task_ids": ["a"]}],
        "executed_at": 0.0,
        "user_id": "user-a",
    })

    req = ChatRequest(message="did it work?", session_id="s1")
    resp = await disp._handle_action_followup(req, user_id="user-a")

    assert "Outcome" in resp.answer
    ctx.task_service.get_task_instances.assert_awaited()


async def test_execute_stamps_user_id_in_last_executed_action():
    """L4: run_action stores the approving user's id so followup can verify ownership."""
    ctx = _make_ctx()
    disp = _dispatcher(ctx)
    pending = PendingAction(
        action_type="retry_failed",
        targets=[{"dag_id": "etl", "run_id": "r1", "task_ids": ["a"]}],
        requires_permission="can_edit_dag_run",
    )

    await disp._execute_pending(pending, "s1", "approver-x", EDIT_PERM)

    stored = ctx.session_store.get("s1", "last_executed_action")
    assert stored["user_id"] == "approver-x"
    await _drain(ctx)


async def test_dispatch_followup_passes_user_id():
    """L4: dispatch threads user_id into _handle_action_followup so the owner check runs."""
    ctx = _make_ctx()
    disp = _dispatcher(ctx)
    # Action approved by user-a
    ctx.session_store.set("s1", "last_executed_action", {
        "action_type": "retry_failed",
        "targets": [{"dag_id": "etl", "run_id": "r1", "task_ids": ["a"]}],
        "executed_at": 0.0,
        "user_id": "user-a",
    })
    routing = SimpleNamespace(intent="action_followup", routing_source="keyword_rule", confidence=1.0)
    disp._intent_router.classify = AsyncMock(return_value=routing)
    disp._run_workflow = AsyncMock(side_effect=AssertionError("followup must not hit a workflow"))

    req = ChatRequest(message="did it work?", session_id="s1")
    resp = await disp.dispatch(req, user_id="user-b", user_permissions=EDIT_PERM)

    assert "don't have a recent action" in resp.answer


# ----------------------- L6: joinable propose→execute audit linkage --------- #

async def test_audit_propose_and_execute_share_pending_action_id():
    """L6: the proposing-turn and execution-turn audit records share the same
    pending_action_id so the full propose→approve→execute trail is joinable."""
    ctx = _make_ctx()
    disp = _dispatcher(ctx)
    targets = [{"dag_id": "etl", "run_id": "r1", "task_ids": ["a"]}]
    routing = SimpleNamespace(intent="run_investigation", routing_source="keyword", confidence=0.9)
    disp._intent_router.classify = AsyncMock(return_value=routing)
    disp._run_workflow = AsyncMock(return_value=_investigation_response(targets))

    # Proposing turn — triggers auto-proposal via maybe_propose
    req1 = ChatRequest(message="why did it fail", session_id="s1")
    await disp.dispatch(req1, user_id="u1", user_permissions=EDIT_PERM)
    propose_record = ctx.audit_service.log_request.call_args_list[-1][0][0]
    assert propose_record.action_recommended is True
    assert propose_record.pending_action_id is not None

    # Approval turn — executes the parked action
    req2 = ChatRequest(message="yes", session_id="s1")
    await disp.dispatch(req2, user_id="u1", user_permissions=EDIT_PERM)
    execute_record = ctx.audit_service.log_request.call_args_list[-1][0][0]
    assert execute_record.action_executed is True
    assert execute_record.pending_action_id is not None

    assert propose_record.pending_action_id == execute_record.pending_action_id
    await _drain(ctx)


async def test_audit_safe_action_propose_and_execute_share_pending_action_id():
    """L6: same linkage for the explicit safe_action (propose_safe_action) path."""
    from aria_plugin.models.requests import PageContext
    ctx = _make_ctx()
    ctx.task_service.get_failed_tasks = AsyncMock(
        return_value=[SimpleNamespace(task_id="t1")]
    )
    disp = _dispatcher(ctx)
    req = ChatRequest(message="clear the downstream tasks for that run", session_id="s2")
    pc = PageContext(dag_id="etl", dag_run_id="r1")

    # Proposing turn via propose_safe_action
    resp, proposed = await disp._propose_safe_action(req, pc, [], EDIT_PERM, "m")
    assert proposed is True
    proposed_id = ctx.session_store.get("s2", "last_proposed_action_id")
    assert proposed_id is not None

    # Approve the parked action
    pending_raw = ctx.session_store.get_pending_action("s2")
    assert pending_raw is not None
    assert pending_raw["id"] == proposed_id

    # Execute and confirm the id flows through to last_action_audit
    from aria_plugin.models.actions import PendingAction as PA
    pending = PA.model_validate(pending_raw)
    await disp._execute_pending(pending, "s2", "u1", EDIT_PERM)
    audit = ctx.session_store.get("s2", "last_action_audit")
    assert audit["pending_action_id"] == proposed_id
    await _drain(ctx)


# ----------------------- L5: no dangling channel on poller spawn failure --- #

async def test_spawn_poller_failure_leaves_no_channel():
    """L5: when create_task raises RuntimeError, no hub channel is left open."""
    import asyncio
    from unittest.mock import patch
    from aria_plugin.orchestration.agentic.ops import AgenticOps

    ctx = _make_ctx()
    ops = AgenticOps(ctx)
    targets = [{"dag_id": "etl", "run_id": "r1", "task_ids": ["a"]}]

    with patch.object(asyncio, "create_task", side_effect=RuntimeError("no running loop")):
        result = ops._spawn_poller("s99", "u1", targets)

    assert result is None
    assert ctx.action_progress_hub.subscribe("s99", "u1") is None


async def test_spawn_poller_success_opens_channel():
    """L5: when create_task succeeds, hub channel is open and subscribe returns a queue."""
    from aria_plugin.orchestration.agentic.ops import AgenticOps

    ctx = _make_ctx()
    ops = AgenticOps(ctx)
    targets = [{"dag_id": "etl", "run_id": "r1", "task_ids": ["a"]}]

    result = ops._spawn_poller("s100", "u1", targets)

    assert result == "s100"
    q = ctx.action_progress_hub.subscribe("s100", "u1")
    assert q is not None
    await _drain(ctx)
