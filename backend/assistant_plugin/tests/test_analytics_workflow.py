from __future__ import annotations

from unittest.mock import AsyncMock, MagicMock

import pytest

from assistant_plugin.models.dag_models import DagRunStats
from assistant_plugin.models.requests import PageContext
from assistant_plugin.models.responses import AnalyticsSummaryResponse, PartialResponse
from assistant_plugin.orchestration.confidence_scorer import ConfidenceScorer
from assistant_plugin.orchestration.output_validator import StructuredOutputValidator
from assistant_plugin.orchestration.workflows.analytics import AnalyticsWorkflow


def _make_workflow(analytics_svc, llm_response: dict | None = None):
    llm = MagicMock()
    if llm_response is None:
        llm_response = {
            "summary": "3 unstable DAGs found",
            "answer": "dag_etl is the most unstable.",
            "trend_direction": "degrading",
            "dominant_failure_patterns": ["OOM"],
            "follow_up_questions": [],
        }
    llm.call_summary = AsyncMock(return_value=llm_response)
    assembler = MagicMock()
    validator = StructuredOutputValidator(llm_service=None)
    scorer = ConfidenceScorer()
    return AnalyticsWorkflow(
        analytics_service=analytics_svc,
        llm_service=llm,
        prompt_assembler=assembler,
        output_validator=validator,
        confidence_scorer=scorer,
    )


@pytest.mark.asyncio
async def test_analytics_workflow_returns_summary():
    svc = MagicMock()
    svc.rank_by_instability = AsyncMock(
        return_value=[
            DagRunStats(
                dag_id="dag_etl",
                total_runs=10,
                success_count=5,
                failed_count=5,
                running_count=0,
                failure_rate=0.5,
            )
        ]
    )
    wf = _make_workflow(svc)
    pc = PageContext(page_type="nav")
    result = await wf.execute("which dags are unstable?", pc, "sess-1", [])

    assert isinstance(result, AnalyticsSummaryResponse)
    assert result.summary == "3 unstable DAGs found"
    assert result.ranked_entities[0].entity_id == "dag_etl"
    assert result.trend_direction == "degrading"


@pytest.mark.asyncio
async def test_analytics_workflow_partial_on_service_error():
    svc = MagicMock()
    svc.rank_by_instability = AsyncMock(side_effect=RuntimeError("DB unreachable"))
    wf = _make_workflow(svc)
    pc = PageContext(page_type="nav")
    result = await wf.execute("show me instability", pc, "sess-1", [])

    assert isinstance(result, PartialResponse)
    assert "DB unreachable" in result.answer
