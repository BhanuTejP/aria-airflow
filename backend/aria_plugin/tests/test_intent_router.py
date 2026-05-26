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
    assert (await router.classify("what is our retry policy?", {})).intent == "knowledge_qa"
    assert (await router.classify("what runbook exists for this error?", {})).intent == "knowledge_qa"


async def test_safe_action_matches_before_run_investigation(router):
    result = await router.classify("retry the failed tasks", _DAG_CTX)
    assert result.intent == "safe_action"


# --- heuristic layer ---

async def test_heuristic_routes_failing_dag_to_run_investigation(router):
    # "why is" now hits keyword_rule; result is still run_investigation
    result = await router.classify("why is customer_sync failing?", {"dag_id": "customer_sync"})
    assert result.intent == "run_investigation"
    assert result.routing_source in ("keyword_rule", "heuristic")


async def test_heuristic_routes_count_query_to_nl_query(router):
    result = await router.classify("how many dags failed today?", {})
    assert result.intent == "nl_query"
    assert result.routing_source == "heuristic"


async def test_heuristic_routes_trend_to_analytics(router):
    result = await router.classify("which dags keep failing over time?", {})
    assert result.intent == "cross_run_analytics"
    assert result.routing_source == "heuristic"


async def test_heuristic_routes_list_dags_to_nl_query(router):
    result = await router.classify("list active dags", {})
    assert result.intent == "nl_query"
    assert result.routing_source == "heuristic"


async def test_heuristic_dag_guard_falls_back_when_no_dag_id(router):
    # run_investigation keyword matched but no dag_id → falls back to nl_query
    result = await router.classify("why is customer_sync failing?", {})
    assert result.intent == "nl_query"
    assert result.routing_source in ("keyword_rule", "heuristic")


# --- routing_source field ---

async def test_keyword_routing_source(router):
    result = await router.classify("summarize log for this task", _DAG_CTX)
    assert result.intent == "log_analysis"
    assert result.routing_source == "keyword_rule"
    assert result.confidence == 1.0


async def test_default_routing_source(router):
    # No keyword, heuristic, or LLM signal → falls to default
    result = await router.classify("what about the recent changes?", {})
    assert result.routing_source == "default"
    assert result.intent == "nl_query"


async def test_followup_referential_routes_to_nl_query(router):
    # Short messages with referential pronouns are follow-ups to prior data queries
    for msg in ("what are those", "show them", "list the rest", "what about the remaining ones"):
        result = await router.classify(msg, {})
        assert result.intent == "nl_query", f"Expected nl_query for {msg!r}, got {result.intent}"
        assert result.routing_source == "followup_rule"


# --- dag_id guard ---

async def test_dag_requiring_intent_without_dag_id_falls_back(router):
    result = await router.classify("summarize log for this task", {})
    # log_analysis requires dag_id — falls back to nl_query without it
    assert result.intent == "nl_query"


async def test_dag_requiring_intent_with_dag_id_routes_correctly(router):
    result = await router.classify("summarize log for this task", _DAG_CTX)
    assert result.intent == "log_analysis"


# --- keyword rule additions ---

async def test_keyword_why_is_routes_to_run_investigation(router):
    result = await router.classify("why is my dag not running?", _DAG_CTX)
    assert result.intent == "run_investigation"
    assert result.routing_source == "keyword_rule"


async def test_keyword_what_went_wrong_routes_to_run_investigation(router):
    result = await router.classify("what went wrong with this run?", _DAG_CTX)
    assert result.intent == "run_investigation"
    assert result.routing_source == "keyword_rule"


async def test_keyword_retry_failed_routes_to_safe_action(router):
    result = await router.classify("retry failed tasks now", _DAG_CTX)
    assert result.intent == "safe_action"
    assert result.routing_source == "keyword_rule"


async def test_keyword_mark_success_routes_to_safe_action(router):
    result = await router.classify("mark as success for this task", _DAG_CTX)
    assert result.intent == "safe_action"
    assert result.routing_source == "keyword_rule"


async def test_keyword_how_to_fix_routes_to_recommendation(router):
    result = await router.classify("how to fix the failing pipeline?", {})
    assert result.intent == "recommendation"
    assert result.routing_source == "keyword_rule"


async def test_trigger_the_routes_to_safe_action_not_run_investigation(router):
    # "trigger the" should be safe_action; "what triggered" should NOT fire safe_action
    result = await router.classify("trigger the etl_dag manually", _DAG_CTX)
    assert result.intent == "safe_action"


# --- heuristic additions ---

async def test_heuristic_show_failed_dags_is_nl_query_not_run_investigation(router):
    # "fail" removed from run_investigation heuristic — listing queries stay nl_query
    result = await router.classify("show failed dags from today", {})
    assert result.intent == "nl_query"


async def test_heuristic_why_is_without_dag_id_falls_back(router):
    # why_is → run_investigation, but no dag_id → nl_query
    result = await router.classify("why is the dag failing?", {})
    assert result.intent == "nl_query"


async def test_heuristic_what_is_a_dag_is_knowledge_qa(router):
    result = await router.classify("what is a dag exactly?", {})
    assert result.intent == "knowledge_qa"


async def test_heuristic_what_does_xcoms_is_knowledge_qa(router):
    result = await router.classify("what does xcoms do in airflow?", {})
    assert result.intent == "knowledge_qa"


async def test_heuristic_success_rate_is_cross_run_analytics(router):
    result = await router.classify("what is the success rate for dags this month?", {})
    assert result.intent == "cross_run_analytics"


async def test_heuristic_last_week_failures_is_cross_run_analytics(router):
    # "frequently" + "last week" give cross_run_analytics a clear margin over nl_query
    result = await router.classify("which dags fail most frequently last week?", {})
    assert result.intent == "cross_run_analytics"


async def test_heuristic_who_owns_is_nl_query(router):
    result = await router.classify("who owns the etl_daily dag?", {})
    assert result.intent == "nl_query"


async def test_heuristic_next_run_is_nl_query(router):
    result = await router.classify("when is the next run scheduled?", {})
    assert result.intent == "nl_query"


async def test_heuristic_retry_failed_is_safe_action(router):
    result = await router.classify("retry all failed tasks", _DAG_CTX)
    assert result.intent == "safe_action"


async def test_heuristic_stuck_dag_is_run_investigation(router):
    result = await router.classify("why is the pipeline stuck?", _DAG_CTX)
    assert result.intent == "run_investigation"


# --- referential bypass requires history ---

async def test_referential_word_in_new_session_falls_back_to_nl_query(router):
    # "they" is referential but empty history means nothing to refer to —
    # the dag_id guard must fire and fall back to nl_query.
    result = await router.classify(
        "show me all the failures and provide the reason why they got failed", {}, history=[]
    )
    assert result.intent == "nl_query"


async def test_referential_word_with_history_bypasses_guard(router):
    # Same message but with prior history that contains a dag_id should allow
    # the referential bypass — the workflow can extract the dag from history.
    history = [{"user": "overall failures", "assistant": "example_failed_dag had 2 failures."}]
    result = await router.classify(
        "why they got failed", {}, history=history
    )
    # Should route to run_investigation (keyword "they" + referential bypass applies)
    assert result.intent == "run_investigation"
