import pytest
from assistant_plugin.orchestration.workflows.run_investigation import RunInvestigationWorkflow
from assistant_plugin.orchestration.output_validator import StructuredOutputValidator
from assistant_plugin.orchestration.confidence_scorer import ConfidenceScorer
from assistant_plugin.orchestration.prompt_assembler import PromptAssembler
from assistant_plugin.models.requests import PageContext
from assistant_plugin.models.responses import ResponseType, RunInvestigationResponse


async def test_run_investigation_returns_structured_response(
    mock_adapter, settings, mock_llm_service, secrets_redactor, session_store
):
    from assistant_plugin.services.dag_run_service import DagRunService
    from assistant_plugin.services.task_service import TaskService
    from assistant_plugin.services.log_service import LogService

    dag_run_svc = DagRunService(adapter=mock_adapter)
    task_svc = TaskService(adapter=mock_adapter)
    log_svc = LogService(adapter=mock_adapter, secrets_redactor=secrets_redactor)

    workflow = RunInvestigationWorkflow(
        dag_run_service=dag_run_svc,
        task_service=task_svc,
        log_service=log_svc,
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


async def test_run_investigation_partial_response_when_no_dag_id(
    mock_adapter, settings, mock_llm_service, secrets_redactor
):
    from assistant_plugin.services.dag_run_service import DagRunService
    from assistant_plugin.services.task_service import TaskService
    from assistant_plugin.services.log_service import LogService
    from assistant_plugin.models.responses import PartialResponse

    workflow = RunInvestigationWorkflow(
        dag_run_service=DagRunService(adapter=mock_adapter),
        task_service=TaskService(adapter=mock_adapter),
        log_service=LogService(adapter=mock_adapter, secrets_redactor=secrets_redactor),
        llm_service=mock_llm_service,
        prompt_assembler=PromptAssembler(settings=settings),
        output_validator=StructuredOutputValidator(llm_service=None),
        confidence_scorer=ConfidenceScorer(),
    )
    ctx = PageContext(page_type="nav")
    result = await workflow.execute("why did the dag fail", ctx, "sess", [])
    assert isinstance(result, PartialResponse)
    assert "dag_id" in result.answer.lower() or "context" in result.answer.lower()
