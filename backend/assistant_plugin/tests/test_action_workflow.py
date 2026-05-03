from __future__ import annotations

from unittest.mock import AsyncMock, MagicMock

import pytest

from assistant_plugin.models.requests import PageContext
from assistant_plugin.models.responses import (
    ConfirmationRequiredResponse,
    PartialResponse,
    PermissionDeniedResponse,
)
from assistant_plugin.orchestration.confidence_scorer import ConfidenceScorer
from assistant_plugin.orchestration.output_validator import StructuredOutputValidator
from assistant_plugin.orchestration.workflows.safe_action import SafeActionWorkflow
from assistant_plugin.security.rbac import RBACService
from assistant_plugin.storage.session_store import InMemorySessionStore


def _make_workflow(action_svc, task_svc, session_store=None, token_ttl=300):
    rbac = RBACService()
    if session_store is None:
        session_store = InMemorySessionStore()
    return SafeActionWorkflow(
        action_service=action_svc,
        task_service=task_svc,
        rbac=rbac,
        session_store=session_store,
        token_ttl_seconds=token_ttl,
        llm_service=MagicMock(),
        prompt_assembler=MagicMock(),
        output_validator=StructuredOutputValidator(llm_service=None),
        confidence_scorer=ConfidenceScorer(),
    )


@pytest.mark.asyncio
async def test_safe_action_denied_without_permission():
    action_svc = MagicMock()
    task_svc = MagicMock()
    wf = _make_workflow(action_svc, task_svc)
    pc = PageContext(page_type="dag_run", dag_id="dag_etl", dag_run_id="run_1")

    # no permissions — should be denied
    result = await wf.execute("retry the failed tasks", pc, "sess-1", [], user_permissions=[])

    assert isinstance(result, PermissionDeniedResponse)
    assert result.required_permission != ""


@pytest.mark.asyncio
async def test_safe_action_returns_confirmation_required():
    from assistant_plugin.services.action_service import DryRunPlan

    dry_plan = DryRunPlan(
        affected_dag_id="dag_etl",
        affected_run_id="run_1",
        affected_task_ids=["task_a", "task_b"],
        action_description="Will retry 2 tasks.",
        estimated_impact="Low",
        is_reversible=True,
    )

    action_svc = MagicMock()
    action_svc.dry_run_retry = AsyncMock(return_value=dry_plan)

    task_svc = MagicMock()
    task_svc.get_failed_tasks = AsyncMock(return_value=[])

    wf = _make_workflow(action_svc, task_svc)
    pc = PageContext(page_type="dag_run", dag_id="dag_etl", dag_run_id="run_1")

    result = await wf.execute(
        "retry the failed tasks", pc, "sess-1", [], user_permissions=["can_edit_dag_run"]
    )

    assert isinstance(result, ConfirmationRequiredResponse)
    assert result.pending_action.confirmation_token != ""
    assert len(result.pending_action.impacted_entities) == 2


@pytest.mark.asyncio
async def test_safe_action_partial_on_missing_context():
    action_svc = MagicMock()
    task_svc = MagicMock()
    wf = _make_workflow(action_svc, task_svc)
    pc = PageContext(page_type="nav")  # no dag_id or run_id

    result = await wf.execute("retry failed tasks", pc, "sess-1", [], user_permissions=["can_edit"])

    assert isinstance(result, PartialResponse)
    assert "dag_id" in result.answer.lower() or "navigate" in result.answer.lower()
