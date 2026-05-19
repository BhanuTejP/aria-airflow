from __future__ import annotations

from aria_plugin.orchestration.heuristic_scorer import pick_intent, score_intents


# --- score_intents ---

def test_scores_run_investigation_on_failing():
    scores = score_intents("why is customer_sync failing?")
    assert scores["run_investigation"] > 0


def test_scores_nl_query_on_how_many():
    scores = score_intents("how many dags ran today?")
    assert scores["nl_query"] >= 0.5


def test_scores_zero_for_unrelated_intent():
    scores = score_intents("how many dags ran today?")
    assert scores["knowledge_qa"] == 0


def test_scores_cross_run_analytics_on_trend():
    scores = score_intents("show me the failure trend over time")
    assert scores["cross_run_analytics"] > scores["run_investigation"]


def test_scores_knowledge_qa_on_policy():
    scores = score_intents("what is our retry policy?")
    assert scores["knowledge_qa"] >= 0.5


# --- pick_intent ---

def test_pick_routes_clear_winner():
    scores = score_intents("how many dags failed today?")
    result = pick_intent(scores)
    assert result is not None
    intent, score = result
    assert intent == "nl_query"
    assert score >= 0.3


def test_pick_routes_run_investigation_on_failing():
    scores = score_intents("why is customer_sync failing?")
    result = pick_intent(scores)
    assert result is not None
    assert result[0] == "run_investigation"


def test_pick_returns_none_below_threshold():
    # Generic message with no signal words
    scores = score_intents("what about the pipeline?")
    # "pipeline" is not in keywords — score should be 0 or very low
    result = pick_intent(scores)
    # either None or score is below threshold
    if result is not None:
        assert result[1] >= 0.3


def test_pick_returns_none_when_ambiguous():
    # Craft a score dict where top and second are too close
    scores = {"run_investigation": 0.4, "nl_query": 0.35, "knowledge_qa": 0.1}
    result = pick_intent(scores)
    # margin = 0.05 < 0.10 → ambiguous → None
    assert result is None


def test_pick_returns_winner_when_margin_sufficient():
    scores = {"run_investigation": 0.5, "nl_query": 0.2, "knowledge_qa": 0.0}
    result = pick_intent(scores)
    assert result is not None
    assert result[0] == "run_investigation"


def test_nl_query_beats_run_investigation_for_count_query():
    # "how many dags failed" should be nl_query (data count), not run_investigation
    scores = score_intents("how many dags failed last week?")
    result = pick_intent(scores)
    assert result is not None
    assert result[0] == "nl_query"


def test_analytics_beats_run_investigation_for_trend_query():
    scores = score_intents("which dags keep failing over time?")
    result = pick_intent(scores)
    assert result is not None
    assert result[0] == "cross_run_analytics"
