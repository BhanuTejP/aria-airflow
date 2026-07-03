from unittest.mock import AsyncMock

import pytest
from aria_plugin.orchestration.workflows.run_investigation import RunInvestigationWorkflow
from aria_plugin.orchestration.output_validator import StructuredOutputValidator
from aria_plugin.orchestration.confidence_scorer import ConfidenceScorer
from aria_plugin.orchestration.prompt_assembler import PromptAssembler
from aria_plugin.models.requests import PageContext
from aria_plugin.models.responses import ResponseType, RunInvestigationResponse


async def test_run_investigation_returns_structured_response(
    mock_adapter, settings, mock_llm_service, secrets_redactor, session_store
):
    from aria_plugin.services.dag_run_service import DagRunService
    from aria_plugin.services.task_service import TaskService
    from aria_plugin.services.log_service import LogService

    dag_run_svc = DagRunService(adapter=mock_adapter)
    task_svc = TaskService(adapter=mock_adapter)
    log_svc = LogService(adapter=mock_adapter, secrets_redactor=secrets_redactor)

    workflow = RunInvestigationWorkflow(
        dag_run_service=dag_run_svc,
        task_service=task_svc,
        log_service=log_svc,
        airflow_adapter=mock_adapter,
        llm_service=mock_llm_service,
        prompt_assembler=PromptAssembler(settings=settings),
        output_validator=StructuredOutputValidator(llm_service=None),
        confidence_scorer=ConfidenceScorer(),
    )

    ctx = PageContext(
        page_type="dag_run",
        dag_id="etl_daily",
        dag_run_id="scheduled__2026-05-07T00:00:00+00:00",
    )
    result = await workflow.execute(
        message="Why did this dag fail?",
        page_context=ctx,
        session_id="test-session",
        history=[],
    )

    assert isinstance(result, RunInvestigationResponse)
    assert result.dag_id == "etl_daily"
    assert len(result.failed_tasks) >= 1
    assert result.likely_root_cause != ""


async def test_run_investigation_multi_dag_from_history(
    settings, mock_llm_service, secrets_redactor
):
    """When multiple DAG ids appear in history (no page context), all are investigated."""
    from unittest.mock import AsyncMock
    from aria_plugin.adapters.base import AirflowAdapter
    from aria_plugin.models.dag_models import DagRunInfo, DagRunState, TaskInstanceInfo, TaskInstanceState
    from aria_plugin.services.dag_run_service import DagRunService
    from aria_plugin.services.task_service import TaskService
    from aria_plugin.services.log_service import LogService
    from datetime import datetime, timezone

    _NOW = datetime(2026, 5, 26, tzinfo=timezone.utc)

    class MultiDagAdapter(AirflowAdapter):
        async def get_dag_runs(self, dag_id, limit=25, start_date=None):
            return [DagRunInfo(dag_id=dag_id, run_id=f"manual__{dag_id}", state=DagRunState.FAILED, start_date=_NOW)]
        async def get_dag_run(self, dag_id, run_id):
            return DagRunInfo(dag_id=dag_id, run_id=run_id, state=DagRunState.FAILED, start_date=_NOW)
        async def get_task_instances(self, dag_id, run_id):
            return [TaskInstanceInfo(dag_id=dag_id, run_id=run_id, task_id="fail_task", try_number=1, state=TaskInstanceState.FAILED)]
        async def get_task_log(self, dag_id, run_id, task_id, try_number):
            return ""
        async def get_dag(self, dag_id): ...
        async def list_dags(self, **kw): return []
        async def trigger_dag_run(self, dag_id, conf): ...
        async def retry_task(self, *a): return True
        async def clear_task_instances(self, *a): return True
        async def get_user_permissions(self, token): return []

    adapter = MultiDagAdapter()
    workflow = RunInvestigationWorkflow(
        dag_run_service=DagRunService(adapter=adapter),
        task_service=TaskService(adapter=adapter),
        log_service=LogService(adapter=adapter, secrets_redactor=secrets_redactor),
        airflow_adapter=adapter,
        llm_service=mock_llm_service,
        prompt_assembler=__import__("aria_plugin.orchestration.prompt_assembler", fromlist=["PromptAssembler"]).PromptAssembler(settings=settings),
        output_validator=__import__("aria_plugin.orchestration.output_validator", fromlist=["StructuredOutputValidator"]).StructuredOutputValidator(llm_service=None),
        confidence_scorer=__import__("aria_plugin.orchestration.confidence_scorer", fromlist=["ConfidenceScorer"]).ConfidenceScorer(),
    )

    history = [
        {"user": "overall failures", "assistant": "example_failed_dag had 2 failures. example_display_name had 1 failure."},
    ]
    ctx = PageContext(page_type="nav")
    result = await workflow.execute(
        message="why did they fail?",
        page_context=ctx,
        session_id="test-multi",
        history=history,
    )

    assert isinstance(result, RunInvestigationResponse)
    # Both DAGs should appear in evidence
    evidence_text = " ".join(e.fact for e in result.evidence)
    assert "example_failed_dag" in evidence_text
    assert "example_display_name" in evidence_text
    # Failed tasks from both DAGs collected
    assert len(result.failed_tasks) >= 2


async def test_run_investigation_partial_response_when_no_dag_id(
    mock_adapter, settings, mock_llm_service, secrets_redactor
):
    from aria_plugin.services.dag_run_service import DagRunService
    from aria_plugin.services.task_service import TaskService
    from aria_plugin.services.log_service import LogService
    from aria_plugin.models.responses import PartialResponse

    workflow = RunInvestigationWorkflow(
        dag_run_service=DagRunService(adapter=mock_adapter),
        task_service=TaskService(adapter=mock_adapter),
        log_service=LogService(adapter=mock_adapter, secrets_redactor=secrets_redactor),
        airflow_adapter=mock_adapter,
        llm_service=mock_llm_service,
        prompt_assembler=PromptAssembler(settings=settings),
        output_validator=StructuredOutputValidator(llm_service=None),
        confidence_scorer=ConfidenceScorer(),
    )
    ctx = PageContext(page_type="nav")
    result = await workflow.execute("why did the dag fail", ctx, "sess", [])
    assert isinstance(result, PartialResponse)
    assert "dag_id" in result.answer.lower() or "context" in result.answer.lower()


async def test_run_investigation_proposes_apply_fix_when_snippet_matches_uniquely(
    mock_adapter, settings, secrets_redactor
):
    """code_error + a verbatim, unique original/fix snippet pair → offer apply_fix_and_retry
    instead of the bare "go fix it yourself" note."""
    from aria_plugin.services.dag_run_service import DagRunService
    from aria_plugin.services.task_service import TaskService
    from aria_plugin.services.log_service import LogService

    mock_adapter.get_dag_source = AsyncMock(
        return_value="@task\ndef fail_task():\n    raise RuntimeError('boom')\n"
    )
    llm = AsyncMock()
    llm.call_reasoning = AsyncMock(return_value={
        "summary": "fail_task raised a RuntimeError.",
        "answer": "DAG failed because fail_task raised an error.",
        "confidence": "high",
        "likely_root_cause": "Hardcoded RuntimeError in fail_task.",
        "probable_failure_category": "code_error",
        "suggested_fix_code": "@task\ndef fail_task():\n    return 'ok'\n",
        "original_code_snippet": "@task\ndef fail_task():\n    raise RuntimeError('boom')\n",
        "resolution_steps": ["Remove the RuntimeError."],
        "evidence": [],
        "follow_up_questions": [],
        "recommendations": [],
    })

    workflow = RunInvestigationWorkflow(
        dag_run_service=DagRunService(adapter=mock_adapter),
        task_service=TaskService(adapter=mock_adapter),
        log_service=LogService(adapter=mock_adapter, secrets_redactor=secrets_redactor),
        airflow_adapter=mock_adapter,
        llm_service=llm,
        prompt_assembler=PromptAssembler(settings=settings),
        output_validator=StructuredOutputValidator(llm_service=None),
        confidence_scorer=ConfidenceScorer(),
    )
    ctx = PageContext(
        page_type="dag_run",
        dag_id="etl_daily",
        dag_run_id="scheduled__2026-05-07T00:00:00+00:00",
    )
    result = await workflow.execute("Why did this dag fail?", ctx, "test-session", [])

    assert isinstance(result, RunInvestigationResponse)
    assert len(result.safe_actions) == 1
    assert result.safe_actions[0].action_type == "apply_fix_and_retry"
    assert len(result.action_targets) == 1
    assert result.action_targets[0]["original_snippet"] == "@task\ndef fail_task():\n    raise RuntimeError('boom')\n"
    assert result.action_targets[0]["replacement_snippet"] == "@task\ndef fail_task():\n    return 'ok'\n"
    assert "```python" in result.answer
    assert "No automatic retry proposed" not in result.answer


async def test_run_investigation_falls_back_to_note_when_snippet_not_unique(
    mock_adapter, settings, secrets_redactor
):
    """If the LLM's snippet doesn't match the fetched source exactly once, don't offer a
    write action that's guaranteed to fail — fall back to the informational note instead."""
    from aria_plugin.services.dag_run_service import DagRunService
    from aria_plugin.services.task_service import TaskService
    from aria_plugin.services.log_service import LogService

    mock_adapter.get_dag_source = AsyncMock(return_value="@task\ndef fail_task():\n    pass\n")
    llm = AsyncMock()
    llm.call_reasoning = AsyncMock(return_value={
        "summary": "fail_task raised a RuntimeError.",
        "answer": "DAG failed because fail_task raised an error.",
        "confidence": "high",
        "likely_root_cause": "Hardcoded RuntimeError in fail_task.",
        "probable_failure_category": "code_error",
        "suggested_fix_code": "@task\ndef fail_task():\n    return 'ok'\n",
        # Doesn't appear in the fetched source at all — should not be offered.
        "original_code_snippet": "raise RuntimeError('this text is not in the source')",
        "resolution_steps": ["Remove the RuntimeError."],
        "evidence": [],
        "follow_up_questions": [],
        "recommendations": [],
    })

    workflow = RunInvestigationWorkflow(
        dag_run_service=DagRunService(adapter=mock_adapter),
        task_service=TaskService(adapter=mock_adapter),
        log_service=LogService(adapter=mock_adapter, secrets_redactor=secrets_redactor),
        airflow_adapter=mock_adapter,
        llm_service=llm,
        prompt_assembler=PromptAssembler(settings=settings),
        output_validator=StructuredOutputValidator(llm_service=None),
        confidence_scorer=ConfidenceScorer(),
    )
    ctx = PageContext(
        page_type="dag_run",
        dag_id="etl_daily",
        dag_run_id="scheduled__2026-05-07T00:00:00+00:00",
    )
    result = await workflow.execute("Why did this dag fail?", ctx, "test-session", [])

    assert isinstance(result, RunInvestigationResponse)
    assert result.safe_actions == []
    assert result.action_targets == []
    assert "No automatic retry proposed" in result.answer
