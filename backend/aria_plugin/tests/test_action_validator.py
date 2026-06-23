from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import AsyncMock

from aria_plugin.models.dag_models import DagRunState, TaskInstanceState
from aria_plugin.orchestration import action_validator as av


def _ti(task_id, state):
    return SimpleNamespace(task_id=task_id, state=state)


async def test_classifies_task_states():
    task_service = SimpleNamespace(get_task_instances=AsyncMock(return_value=[
        _ti("a", TaskInstanceState.SUCCESS),
        _ti("b", TaskInstanceState.RUNNING),
        _ti("c", TaskInstanceState.FAILED),
        _ti("d", TaskInstanceState.QUEUED),
    ]))
    targets = [{"dag_id": "etl", "run_id": "r1", "task_ids": ["a", "b", "c", "d", "missing"]}]

    result = await av.validate_retry_targets(task_service, targets)

    oc = result.outcomes[0]
    assert oc.succeeded == ["a"]
    assert sorted(oc.in_progress) == ["b", "d"]
    assert oc.still_failed == ["c"]
    assert oc.unknown == ["missing"]
    assert result.any_movement is True


async def test_trigger_note_is_positive_only():
    # Only failing tasks present → no positive movement → empty trigger note
    task_service = SimpleNamespace(get_task_instances=AsyncMock(return_value=[
        _ti("a", TaskInstanceState.FAILED),
    ]))
    result = await av.validate_retry_targets(task_service, [
        {"dag_id": "etl", "run_id": "r1", "task_ids": ["a"]},
    ])
    assert result.trigger_note() == ""
    assert result.any_movement is False


async def test_trigger_note_reports_movement():
    task_service = SimpleNamespace(get_task_instances=AsyncMock(return_value=[
        _ti("a", TaskInstanceState.SUCCESS),
        _ti("b", TaskInstanceState.QUEUED),
    ]))
    result = await av.validate_retry_targets(task_service, [
        {"dag_id": "etl", "run_id": "r1", "task_ids": ["a", "b"]},
    ])
    note = result.trigger_note()
    assert "etl" in note
    assert "1 already succeeded" in note
    assert "1 now queued/running" in note


async def test_query_failure_marks_unknown():
    task_service = SimpleNamespace(get_task_instances=AsyncMock(side_effect=RuntimeError("boom")))
    result = await av.validate_retry_targets(task_service, [
        {"dag_id": "etl", "run_id": "r1", "task_ids": ["a", "b"]},
    ])
    assert result.outcomes[0].unknown == ["a", "b"]
    assert result.trigger_note() == ""


async def test_summarize_followup_includes_run_state():
    task_service = SimpleNamespace(get_task_instances=AsyncMock(return_value=[
        _ti("a", TaskInstanceState.SUCCESS),
    ]))
    dag_run_service = SimpleNamespace(
        get_run=AsyncMock(return_value=SimpleNamespace(state=DagRunState.SUCCESS))
    )
    report = await av.summarize_followup(task_service, dag_run_service, [
        {"dag_id": "etl", "run_id": "r1", "task_ids": ["a"]},
    ])
    assert "run is success" in report
    assert "✅ 1 succeeded (a)" in report


async def test_skips_targets_without_task_ids():
    task_service = SimpleNamespace(get_task_instances=AsyncMock(return_value=[]))
    result = await av.validate_retry_targets(task_service, [
        {"dag_id": "etl", "run_id": "r1", "task_ids": []},
        {"dag_id": "ml"},
    ])
    assert result.outcomes == []
