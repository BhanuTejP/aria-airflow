from __future__ import annotations

from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient

from aria_plugin.api.dependencies import get_app_context, get_user_id
from aria_plugin.config import AssistantSettings
from aria_plugin.models.dag_models import DagRunStats


@pytest.fixture
def settings():
    return AssistantSettings(airflow_adapter="mock")


@pytest.fixture
def fake_ctx(settings):
    ctx = MagicMock()
    ctx.settings = settings
    return ctx


def _make_app(fake_ctx):
    from aria_plugin.api.v1 import router as v1_router

    app = FastAPI()
    app.include_router(v1_router)
    app.dependency_overrides[get_app_context] = lambda: fake_ctx
    app.dependency_overrides[get_user_id] = lambda: "test-user"
    return app


@pytest.mark.asyncio
async def test_health_returns_ok(fake_ctx):
    app = _make_app(fake_ctx)
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        resp = await client.get("/health")
    assert resp.status_code == 200
    body = resp.json()
    assert body["status"] == "ok"
    assert body["adapter"] == "mock"
    assert "dev_mode" in body


@pytest.mark.asyncio
async def test_chat_dispatches_and_returns_response(fake_ctx):
    from aria_plugin.models.responses import FactAnswerResponse

    fake_response = FactAnswerResponse(
        summary="DAG is healthy", answer="All tasks succeeded."
    )
    fake_ctx.airflow_adapter.get_user_permissions = AsyncMock(return_value=["viewer"])

    with patch("aria_plugin.api.v1.chat.WorkflowDispatcher") as MockDispatcher:
        mock_dispatcher = MockDispatcher.return_value
        mock_dispatcher.dispatch = AsyncMock(return_value=fake_response)

        app = _make_app(fake_ctx)
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            resp = await client.post(
                "/chat",
                json={"message": "What is the status?", "session_id": "sess-1"},
            )

    assert resp.status_code == 200
    assert resp.json()["summary"] == "DAG is healthy"


@pytest.mark.asyncio
async def test_analytics_failure_rate_returns_results(fake_ctx):
    stat = DagRunStats(
        dag_id="dag_a",
        total_runs=10,
        success_count=7,
        failed_count=3,
        running_count=0,
        failure_rate=0.3,
        avg_duration_seconds=60.0,
    )
    fake_ctx.analytics_service.failure_rate_by_dag = AsyncMock(return_value=[stat])

    app = _make_app(fake_ctx)
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        resp = await client.get("/analytics/failure-rate")

    assert resp.status_code == 200
    body = resp.json()
    assert body["results"][0]["dag_id"] == "dag_a"
    assert "window_days" in body


@pytest.mark.asyncio
async def test_actions_dry_run_forbidden_when_disabled(fake_ctx):
    fake_ctx.settings = AssistantSettings(airflow_adapter="mock", enable_actions=False)

    app = _make_app(fake_ctx)
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        resp = await client.post(
            "/actions/dry-run",
            json={
                "action_type": "retry_failed",
                "dag_id": "dag_1",
                "dag_run_id": "run_1",
                "task_ids": [],
                "session_id": "sess-1",
            },
        )

    assert resp.status_code == 403


@pytest.mark.asyncio
async def test_actions_confirm_rejects_bad_token(fake_ctx):
    fake_ctx.settings = AssistantSettings(airflow_adapter="mock", enable_actions=True)
    fake_ctx.session_store.consume_confirmation_token = MagicMock(return_value=None)

    app = _make_app(fake_ctx)
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        resp = await client.post(
            "/actions/confirm",
            json={"confirmation_token": "bad-token", "session_id": "sess-1"},
        )

    assert resp.status_code == 400


@pytest.mark.asyncio
async def test_chat_propagates_model_to_dispatcher(fake_ctx):
    from aria_plugin.models.requests import ChatRequest
    from aria_plugin.models.responses import FactAnswerResponse

    fake_response = FactAnswerResponse(
        summary="ok", answer="ok"
    )
    fake_ctx.airflow_adapter.get_user_permissions = AsyncMock(return_value=["viewer"])

    with patch("aria_plugin.api.v1.chat.WorkflowDispatcher") as MockDispatcher:
        mock_dispatcher = MockDispatcher.return_value
        mock_dispatcher.dispatch = AsyncMock(return_value=fake_response)

        app = _make_app(fake_ctx)
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            resp = await client.post(
                "/chat",
                json={"message": "What is the status?", "session_id": "sess-2", "model": "custom-model"},
            )

    assert resp.status_code == 200
    dispatched_request: ChatRequest = mock_dispatcher.dispatch.call_args[0][0]
    assert dispatched_request.model == "custom-model"


@pytest.mark.asyncio
async def test_chat_stream_routes_through_dispatcher(fake_ctx):
    from aria_plugin.models.responses import FactAnswerResponse

    fake_response = FactAnswerResponse(summary="ok", answer="hello world")
    fake_ctx.airflow_adapter.get_user_permissions = AsyncMock(return_value=["viewer"])

    with patch("aria_plugin.api.v1.chat.WorkflowDispatcher") as MockDispatcher:
        mock_dispatcher = MockDispatcher.return_value
        mock_dispatcher.dispatch = AsyncMock(return_value=fake_response)

        app = _make_app(fake_ctx)
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            resp = await client.get("/chat/stream", params={"message": "hi", "session_id": "sess-1"})

    assert resp.status_code == 200
    body = resp.text
    # answer is streamed as tokens, then the full structured response, then [DONE]
    mock_dispatcher.dispatch.assert_awaited_once()
    assert "hello" in body and "world" in body
    assert '"type": "response"' in body
    assert "[DONE]" in body


@pytest.mark.asyncio
async def test_action_progress_stream_owner_can_subscribe(fake_ctx):
    from aria_plugin.orchestration.action_progress import ActionProgressHub

    hub = ActionProgressHub()
    hub.start("sess-1", "test-user")
    hub.publish("sess-1", {"attempt": 1, "done": True, "summary": "etl: ✅ 1 succeeded"})
    fake_ctx.action_progress_hub = hub

    app = _make_app(fake_ctx)
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        resp = await client.get("/chat/actions/stream", params={"session_id": "sess-1"})

    assert resp.status_code == 200
    assert "1 succeeded" in resp.text
    assert "[DONE]" in resp.text


@pytest.mark.asyncio
async def test_action_progress_stream_404_when_no_channel(fake_ctx):
    from aria_plugin.orchestration.action_progress import ActionProgressHub

    fake_ctx.action_progress_hub = ActionProgressHub()  # no channel started

    app = _make_app(fake_ctx)
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        resp = await client.get("/chat/actions/stream", params={"session_id": "unknown"})

    assert resp.status_code == 404


@pytest.mark.asyncio
async def test_action_progress_stream_denies_other_user(fake_ctx):
    from aria_plugin.orchestration.action_progress import ActionProgressHub

    hub = ActionProgressHub()
    hub.start("sess-1", "alice")  # owned by someone else; dependency override user is "test-user"
    fake_ctx.action_progress_hub = hub

    app = _make_app(fake_ctx)
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        resp = await client.get("/chat/actions/stream", params={"session_id": "sess-1"})

    assert resp.status_code == 404


@pytest.mark.asyncio
async def test_get_stream_passes_allow_actions_false(fake_ctx):
    """GET /chat/stream must pass allow_actions=False so the dispatcher never executes mutations."""
    from aria_plugin.models.responses import FactAnswerResponse

    fake_response = FactAnswerResponse(summary="ok", answer="hello")
    fake_ctx.airflow_adapter.get_user_permissions = AsyncMock(return_value=["viewer"])

    with patch("aria_plugin.api.v1.chat.WorkflowDispatcher") as MockDispatcher:
        mock_dispatcher = MockDispatcher.return_value
        mock_dispatcher.dispatch = AsyncMock(return_value=fake_response)

        app = _make_app(fake_ctx)
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            await client.get("/chat/stream", params={"message": "yes", "session_id": "sess-c2"})

    _, kwargs = mock_dispatcher.dispatch.call_args
    assert kwargs.get("allow_actions") is False


@pytest.mark.asyncio
async def test_post_chat_passes_allow_actions_true(fake_ctx):
    """POST /chat must leave allow_actions=True (default) so the dispatcher can execute mutations."""
    from aria_plugin.models.responses import FactAnswerResponse

    fake_response = FactAnswerResponse(summary="ok", answer="hello")
    fake_ctx.airflow_adapter.get_user_permissions = AsyncMock(return_value=["viewer"])

    with patch("aria_plugin.api.v1.chat.WorkflowDispatcher") as MockDispatcher:
        mock_dispatcher = MockDispatcher.return_value
        mock_dispatcher.dispatch = AsyncMock(return_value=fake_response)

        app = _make_app(fake_ctx)
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            await client.post("/chat", json={"message": "yes", "session_id": "sess-c2"})

    _, kwargs = mock_dispatcher.dispatch.call_args
    # allow_actions should be True (explicit or default — either way, not False)
    assert kwargs.get("allow_actions", True) is True


@pytest.mark.asyncio
async def test_models_endpoint_returns_list(fake_ctx):
    fake_ctx.settings.llm_default_model = "meta-llama/llama-3.1-8b-instruct:free"

    app = _make_app(fake_ctx)
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        resp = await client.get("/models")

    assert resp.status_code == 200
    body = resp.json()
    assert "models" in body
    assert "default" in body
    assert isinstance(body["models"], list)
    assert len(body["models"]) > 0
    assert "id" in body["models"][0]
    assert "label" in body["models"][0]
    assert body["default"] == "meta-llama/llama-3.1-8b-instruct:free"
