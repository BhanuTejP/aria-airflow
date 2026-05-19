from __future__ import annotations

import pytest
from aria_plugin.orchestration.intent_router import IntentRouter

_DAG_CTX = {"dag_id": "test_dag"}


@pytest.fixture
def router(settings):
    return IntentRouter(settings=settings, llm_service=None)


# --- greeting / general_chat ---

async def test_routes_hi_to_general_chat(router):
    result = await router.classify("hi", {})
    assert result.intent == "general_chat"
    assert result.routing_source == "greeting_rule"


async def test_routes_hello_to_general_chat(router):
    result = await router.classify("hello there", {})
    assert result.intent == "general_chat"
    assert result.routing_source == "greeting_rule"


async def test_routes_thanks_to_general_chat(router):
    result = await router.classify("thanks!", {})
    assert result.intent == "general_chat"
    assert result.routing_source == "greeting_rule"


async def test_greeting_with_airflow_term_does_not_short_circuit(router):
    # "dag" is an Airflow term — should not be caught by the greeting rule
    result = await router.classify("hi, why did my dag fail?", {})
    assert result.intent != "general_chat"


# --- keyword rules (dag-requiring intents need dag_id in context) ---

async def test_routes_log_analysis(router):
    assert (await router.classify("summarize the logs for this task", _DAG_CTX)).intent == "log_analysis"
    assert (await router.classify("what error is in the log?", _DAG_CTX)).intent == "log_analysis"


async def test_routes_clear_downstream(router):
    assert (await router.classify("clear downstream tasks", _DAG_CTX)).intent == "safe_action"


async def test_routes_recommendation(router):
    assert (await router.classify("what should I do next?", {})).intent == "recommendation"
    assert (await router.classify("what is the safest recovery path?", {})).intent == "recommendation"


async def test_routes_knowledge_qa(router):
    # Use messages that do NOT contain "retry" (which is a safe_action keyword)
    assert (await router.classify("what is our retry policy?", {})).intent == "knowledge_qa"
    assert (await router.classify("what runbook exists for this error?", {})).intent == "knowledge_qa"


async def test_safe_action_matches_before_run_investigation(router):
    # "retry the" (not bare "retry") is the safe_action keyword to avoid "retry policy" false positives
    result = await router.classify("retry the failed tasks", _DAG_CTX)
    assert result.intent == "safe_action"


# --- routing_source field ---

async def test_keyword_routing_source(router):
    result = await router.classify("summarize log for this task", _DAG_CTX)
    assert result.intent == "log_analysis"
    assert result.routing_source == "keyword_rule"
    assert result.confidence == 1.0


async def test_default_routing_source(router):
    result = await router.classify("list active dags", {})
    assert result.routing_source == "default"
    assert result.intent == "nl_query"


# --- dag_id guard ---

async def test_dag_requiring_intent_without_dag_id_falls_back(router):
    result = await router.classify("summarize log for this task", {})
    # log_analysis requires dag_id — falls back to nl_query without it
    assert result.intent == "nl_query"


async def test_dag_requiring_intent_with_dag_id_routes_correctly(router):
    result = await router.classify("summarize log for this task", _DAG_CTX)
    assert result.intent == "log_analysis"
