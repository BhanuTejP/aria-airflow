import json
import pytest
from unittest.mock import AsyncMock
from assistant_plugin.orchestration.intent_router import IntentRouter
from assistant_plugin.orchestration.output_validator import StructuredOutputValidator
from assistant_plugin.orchestration.confidence_scorer import ConfidenceScorer
from assistant_plugin.orchestration.context_resolver import ContextResolver
from assistant_plugin.models.requests import PageContext
from assistant_plugin.models.responses import EvidenceItem


async def test_intent_router_keyword_run_investigation(settings):
    router = IntentRouter(settings=settings, llm_service=None)
    intent = await router.classify("why did this dag fail yesterday?", {})
    assert intent == "run_investigation"


async def test_intent_router_keyword_analytics(settings):
    router = IntentRouter(settings=settings, llm_service=None)
    intent = await router.classify("which dags fail most frequently?", {})
    assert intent == "cross_run_analytics"


async def test_intent_router_keyword_safe_action(settings):
    router = IntentRouter(settings=settings, llm_service=None)
    intent = await router.classify("retry the failed tasks", {})
    assert intent == "safe_action"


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
