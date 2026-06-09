from __future__ import annotations

import re

from aria_plugin.models.requests import PageContext


def _parse_window_days(message: str) -> int:
    msg = message.lower()
    # "last N days/weeks/months/years"
    m = re.search(r'last\s+(\d+)\s+(day|week|month|year)s?', msg)
    if m:
        n, unit = int(m.group(1)), m.group(2)
        return n * {"day": 1, "week": 7, "month": 30, "year": 365}[unit]
    if any(p in msg for p in ("last week", "past week", "this week")):
        return 7
    if any(p in msg for p in ("last month", "past month", "this month")):
        return 30
    if "last quarter" in msg:
        return 90
    if any(p in msg for p in ("last year", "past year", "this year")):
        return 365
    return 7  # default to one week
from aria_plugin.models.responses import (
    AnalyticsSummaryResponse, EvidenceItem, PartialResponse, RankedEntity,
)
from aria_plugin.orchestration.confidence_scorer import ConfidenceScorer
from aria_plugin.orchestration.output_validator import StructuredOutputValidator
from aria_plugin.orchestration.prompt_assembler import PromptAssembler
from aria_plugin.orchestration.workflows.base import BaseWorkflow
from aria_plugin.services.analytics_service import AnalyticsService


class AnalyticsWorkflow(BaseWorkflow):
    def __init__(
        self,
        analytics_service: AnalyticsService,
        llm_service,
        prompt_assembler: PromptAssembler,
        output_validator: StructuredOutputValidator,
        confidence_scorer: ConfidenceScorer,
        model: str = "",
    ) -> None:
        super().__init__(llm_service, prompt_assembler, output_validator, confidence_scorer, model=model)
        self._analytics = analytics_service

    async def execute(
        self, message: str, page_context: PageContext, session_id: str, history: list[dict],
        window_days: int = 0,
    ) -> AnalyticsSummaryResponse | PartialResponse:
        window_days = window_days or _parse_window_days(message)
        completed: list[str] = []
        try:
            ranked = await self._analytics.rank_by_instability(window_days=window_days, limit=20)
            completed.append("compute_analytics")

            evidence = [
                EvidenceItem(
                    fact=f"Computed failure rates for {len(ranked)} DAGs over {window_days} days",
                    source="analytics_service",
                )
            ]

            context_data = {
                "window_days": window_days,
                "ranked_dags": [
                    {"dag_id": s.dag_id, "failure_rate": s.failure_rate, "total_runs": s.total_runs,
                     "failed_count": s.failed_count}
                    for s in ranked[:10]
                ],
            }

            raw = await self._llm.call_summary(intent="analytics", context=context_data, user_message=message, history=history, model=self._model)
            completed.append("llm_call")
            parsed = raw if isinstance(raw, dict) else self._validator.parse_or_repair(str(raw), "analytics")
            confidence = self._scorer.score(parsed, evidence)

            # If the LLM named 2+ DAGs in prose without bullet points, append a bullet list.
            answer = parsed.get("answer", "")
            if len(ranked) >= 1 and not any(m in answer for m in ("- **", "\n- ", "• ")):
                bullets = "\n".join(
                    f"- [{s.dag_id}](/dags/{s.dag_id}) — {s.failed_count}/{s.total_runs} runs failed ({s.failure_rate:.0%})"
                    for s in ranked[:10]
                )
                parsed["answer"] = answer.rstrip() + "\n\n" + bullets

            ranked_entities = [
                RankedEntity(
                    entity_id=s.dag_id, entity_type="dag", rank=i + 1,
                    score=s.failure_rate,
                    label=s.dag_id,
                    detail=f"{s.failed_count}/{s.total_runs} runs failed ({s.failure_rate:.0%})",
                )
                for i, s in enumerate(ranked[:10])
            ]

            return AnalyticsSummaryResponse(
                summary=parsed.get("summary", f"Analytics over {window_days} days"),
                answer=parsed.get("answer", ""),
                confidence=confidence,
                evidence=evidence,
                time_window_days=window_days,
                ranked_entities=ranked_entities,
                trend_direction=parsed.get("trend_direction", "stable"),
                dominant_failure_patterns=parsed.get("dominant_failure_patterns", []),
                follow_up_questions=parsed.get("follow_up_questions", []),
            )
        except Exception as exc:
            return self._error_partial(exc, completed)
