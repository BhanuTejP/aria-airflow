"""ActionService.execute_apply_fix_and_retry sequencing.

Covers the ordering that matters: write the fix, then wait for Airflow to notice the
file changed, then retry — not fire-and-hope immediately after writing.
"""
from __future__ import annotations

from datetime import datetime, timezone
from unittest.mock import AsyncMock, MagicMock

import pytest

from aria_plugin.config import AssistantSettings
from aria_plugin.services.action_service import ActionService


def _settings(enable_actions: bool = True) -> AssistantSettings:
    return AssistantSettings(_env_file=None, ASSISTANT_ENABLE_ACTIONS=enable_actions)


async def test_execute_apply_fix_and_retry_waits_for_reparse_before_retrying():
    written_at = datetime(2026, 7, 3, 9, 49, 54, tzinfo=timezone.utc)
    adapter = MagicMock()
    adapter.apply_dag_fix = AsyncMock(return_value=written_at)
    adapter.wait_for_dag_reparse = AsyncMock(return_value=True)
    adapter.retry_task = AsyncMock(return_value=True)
    svc = ActionService(adapter=adapter, settings=_settings())

    result = await svc.execute_apply_fix_and_retry(
        "etl", "r1", ["fail_task"],
        original_snippet="raise RuntimeError('boom')",
        replacement_snippet="return 'ok'",
    )

    assert result is True
    adapter.apply_dag_fix.assert_awaited_once_with(
        "etl", "raise RuntimeError('boom')", "return 'ok'"
    )
    adapter.wait_for_dag_reparse.assert_awaited_once_with("etl", written_at)
    adapter.retry_task.assert_awaited_once_with("etl", "r1", "fail_task")

    # Order matters: the fix must be written and reparse waited on before any retry.
    call_order = [c[0] for c in adapter.method_calls]
    assert call_order == ["apply_dag_fix", "wait_for_dag_reparse", "retry_task"]


async def test_execute_apply_fix_and_retry_still_retries_when_reparse_times_out():
    """A bounded wait beats an indefinite one — proceed even if reparse wasn't confirmed."""
    adapter = MagicMock()
    adapter.apply_dag_fix = AsyncMock(return_value=datetime.now(timezone.utc))
    adapter.wait_for_dag_reparse = AsyncMock(return_value=False)
    adapter.retry_task = AsyncMock(return_value=True)
    svc = ActionService(adapter=adapter, settings=_settings())

    result = await svc.execute_apply_fix_and_retry(
        "etl", "r1", ["fail_task"],
        original_snippet="bad", replacement_snippet="good",
    )

    assert result is True
    adapter.retry_task.assert_awaited_once_with("etl", "r1", "fail_task")


async def test_execute_apply_fix_and_retry_requires_both_snippets():
    adapter = MagicMock()
    adapter.apply_dag_fix = AsyncMock()
    svc = ActionService(adapter=adapter, settings=_settings())

    with pytest.raises(ValueError):
        await svc.execute_apply_fix_and_retry("etl", "r1", ["t"], original_snippet="", replacement_snippet="")

    adapter.apply_dag_fix.assert_not_awaited()


async def test_execute_apply_fix_and_retry_denied_when_actions_disabled():
    adapter = MagicMock()
    adapter.apply_dag_fix = AsyncMock()
    svc = ActionService(adapter=adapter, settings=_settings(enable_actions=False))

    with pytest.raises(PermissionError):
        await svc.execute_apply_fix_and_retry(
            "etl", "r1", ["t"], original_snippet="a", replacement_snippet="b"
        )

    adapter.apply_dag_fix.assert_not_awaited()
