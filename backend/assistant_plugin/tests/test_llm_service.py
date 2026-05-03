from unittest.mock import AsyncMock, MagicMock
import pytest
from assistant_plugin.services.llm.prompt_service import PromptService
from assistant_plugin.services.llm.llm_service import LLMService
from assistant_plugin.config import AssistantSettings


def test_prompt_service_loads_system_prompt():
    svc = PromptService()
    prompt = svc.get_template("system")
    assert len(prompt) > 100
    assert "Airflow" in prompt


def test_prompt_service_loads_intent_prompt():
    svc = PromptService()
    prompt = svc.get_template("intent_run_investigation")
    assert "dag_id" in prompt.lower() or "run" in prompt.lower()


def test_prompt_service_build_prompt():
    svc = PromptService()
    payload = svc.build_prompt(
        intent="run_investigation",
        context={"dag_id": "etl_dag", "failed_tasks": []},
        user_message="Why did it fail?",
    )
    assert len(payload.messages) >= 1
    assert "Why did it fail?" in payload.messages[-1]["content"]
    assert payload.system is not None


async def test_llm_service_route_intent_uses_keyword_fallback(settings, monkeypatch):
    svc = LLMService(settings=settings)
    intent = await svc.route_intent(
        message="why did this dag fail",
        page_context={"page_type": "dag_run", "dag_id": "etl_dag"},
    )
    assert intent == "run_investigation"


def test_llm_service_builds_no_adapter_without_key():
    settings = AssistantSettings(
        _env_file=None,
        AIRFLOW_ADAPTER="mock",
    )
    svc = LLMService(settings=settings)
    assert svc._adapter is None


async def test_llm_service_default_model_used_when_none_passed():
    settings_with_key = AssistantSettings(
        _env_file=None,
        AIRFLOW_ADAPTER="mock",
        LLM_DEFAULT_MODEL="my-default-model",
    )
    mock_adapter = MagicMock()
    mock_adapter.complete = AsyncMock(return_value=MagicMock(content='{"summary":"ok","answer":"ok","confidence":"high"}'))
    svc = LLMService(settings=settings_with_key, adapter=mock_adapter)

    await svc.call_summary("fact_lookup", {}, "hello", model="")
    call_kwargs = mock_adapter.complete.call_args
    assert call_kwargs[1]["model"] == "my-default-model"
