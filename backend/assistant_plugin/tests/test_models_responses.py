import json
from assistant_plugin.models.responses import (
    ResponseType, ConfidenceLevel, RunInvestigationResponse,
    ActionPlanResponse, DryRunPlan, ErrorResponse, AssistantResponse,
    parse_assistant_response,
)
from assistant_plugin.models.requests import ChatRequest, PageContext


def test_chat_request_defaults():
    req = ChatRequest(message="Why did my DAG fail?", session_id="abc")
    assert req.page_context is None
    assert req.stream is False


def test_page_context_parsing():
    ctx = PageContext(page_type="dag_run", dag_id="etl_dag", dag_run_id="manual__2026")
    assert ctx.dag_id == "etl_dag"


def test_run_investigation_response_discriminator():
    r = RunInvestigationResponse(
        summary="ETL DAG failed",
        answer="Task extract_data failed due to connection error.",
        dag_id="etl_dag",
        dag_run_id="manual__2026",
        likely_root_cause="DB connection refused",
        probable_failure_category="connection_error",
    )
    assert r.response_type == "run_investigation"


def test_error_response_discriminator():
    r = ErrorResponse(
        summary="Error",
        answer="Internal error",
        error_code="LLM_TIMEOUT",
        detail="Claude API timed out after 30s",
    )
    assert r.response_type == "error"


def test_parse_assistant_response_dispatches_correctly():
    payload = {
        "response_type": "run_investigation",
        "summary": "s",
        "answer": "a",
        "dag_id": "d",
        "dag_run_id": "r",
    }
    result = parse_assistant_response(payload)
    assert isinstance(result, RunInvestigationResponse)


def test_action_plan_has_confirmation_token():
    plan = ActionPlanResponse(
        summary="Retry plan",
        answer="Will retry 2 tasks",
        action_type="retry_failed",
        dry_run_plan=DryRunPlan(
            affected_dag_id="etl_dag",
            affected_run_id="run1",
            affected_task_ids=["t1", "t2"],
            action_description="Retry t1, t2",
            estimated_impact="Tasks will re-run from scratch",
            is_reversible=False,
        ),
        confirmation_token="tok123",
    )
    assert plan.confirmation_token == "tok123"
