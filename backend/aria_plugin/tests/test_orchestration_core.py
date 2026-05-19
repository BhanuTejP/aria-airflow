import json
import pytest
from unittest.mock import AsyncMock
from aria_plugin.orchestration.intent_router import IntentRouter
from aria_plugin.orchestration.output_validator import StructuredOutputValidator
from aria_plugin.orchestration.confidence_scorer import ConfidenceScorer
from aria_plugin.orchestration.context_resolver import ContextResolver
from aria_plugin.models.requests import PageContext
from aria_plugin.models.responses import EvidenceItem


async def test_intent_router_keyword_run_investigation(settings):
    router = IntentRouter(settings=settings, llm_service=None)
    # run_investigation requires dag_id context
    result = await router.classify("why did this dag fail yesterday?", {"dag_id": "etl_dag"})
    assert result.intent == "run_investigation"
    assert result.routing_source == "keyword_rule"


async def test_intent_router_keyword_analytics(settings):
    router = IntentRouter(settings=settings, llm_service=None)
    result = await router.classify("which dags fail most frequently?", {})
    assert result.intent == "cross_run_analytics"
    assert result.routing_source == "keyword_rule"


async def test_intent_router_keyword_safe_action(settings):
    router = IntentRouter(settings=settings, llm_service=None)
    # safe_action requires dag_id context
    result = await router.classify("retry the failed tasks", {"dag_id": "etl_dag"})
    assert result.intent == "safe_action"
    assert result.routing_source == "keyword_rule"


def test_output_validator_valid_json():
    validator = StructuredOutputValidator(llm_service=None)
    data = {"summary": "s", "answer": "a", "confidence": "high"}
    result = validator.parse_or_repair(json.dumps(data), intent="fact_lookup")
    assert result["summary"] == "s"


def test_output_validator_strips_markdown_fences():
    validator = StructuredOutputValidator(llm_service=None)
    raw = '```json\n{"summary": "s", "answer": "a"}\n```'
    result = validator.parse_or_repair(raw, intent="fact_lookup")
    assert result["summary"] == "s"


def test_confidence_scorer_high_with_strong_evidence():
    scorer = ConfidenceScorer()
    evidence = [
        EvidenceItem(fact="Task failed", source="task_instance"),
        EvidenceItem(fact="Log shows OperationalError", source="log"),
        EvidenceItem(fact="Database unreachable", source="log"),
    ]
    level = scorer.score({"confidence": "high"}, evidence)
    assert level == "high"


def test_confidence_scorer_low_with_no_evidence():
    scorer = ConfidenceScorer()
    level = scorer.score({"confidence": "high"}, [])
    assert level == "low"


def test_context_resolver_extracts_from_page_context():
    resolver = ContextResolver()
    ctx = PageContext(page_type="dag_run", dag_id="etl_dag", dag_run_id="run1")
    resolved = resolver.resolve(ctx, "why did it fail?")
    assert resolved.dag_id == "etl_dag"
    assert resolved.dag_run_id == "run1"
