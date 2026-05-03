from __future__ import annotations

import pytest
from assistant_plugin.orchestration.intent_router import IntentRouter


@pytest.fixture
def router(settings):
    return IntentRouter(settings=settings, llm_service=None)


async def test_routes_log_analysis(router):
    assert await router.classify("summarize the logs for this task", {}) == "log_analysis"
    assert await router.classify("what error is in the log?", {}) == "log_analysis"


async def test_routes_clear_downstream(router):
    assert await router.classify("clear downstream tasks", {}) == "safe_action"


async def test_routes_recommendation(router):
    assert await router.classify("what should I do next?", {}) == "recommendation"
    assert await router.classify("what is the safest recovery path?", {}) == "recommendation"


async def test_routes_knowledge_qa(router):
    assert await router.classify("what is our retry policy?", {}) == "knowledge_qa"
    assert await router.classify("what runbook exists for this error?", {}) == "knowledge_qa"


async def test_defaults_to_fact_lookup(router):
    assert await router.classify("list active dags", {}) == "fact_lookup"
    assert await router.classify("what is the schedule for dag_etl?", {}) == "fact_lookup"


async def test_safe_action_matches_before_run_investigation(router):
    # "retry the failed tasks" contains "failed" which could hit run_investigation
    # safe_action must take priority
    intent = await router.classify("retry the failed tasks", {})
    assert intent == "safe_action"
