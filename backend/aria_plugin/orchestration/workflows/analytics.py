from __future__ import annotations

import re

from aria_plugin.models.requests import PageContext
from aria_plugin.models.responses import (
    AnalyticsSummaryResponse, EvidenceItem, PartialResponse, RankedEntity, Recommendation,
)
from aria_plugin.orchestration.confidence_scorer import ConfidenceScorer
from aria_plugin.orchestration.output_validator import StructuredOutputValidator
from aria_plugin.orchestration.prompt_assembler import PromptAssembler
from aria_plugin.orchestration.workflows.base import BaseWorkflow
from aria_plugin.services.analytics_service import AnalyticsService


_WORD_TO_NUM = {
    "one": 1, "two": 2, "three": 3, "four": 4, "five": 5,
    "six": 6, "seven": 7, "eight": 8, "nine": 9, "ten": 10,
    "eleven": 11, "twelve": 12, "fifteen": 15, "twenty": 20,
    "thirty": 30, "sixty": 60, "ninety": 90,
    "couple": 2, "few": 3, "several": 4,
}

_MONTH_NAMES = {
    "jan": 1, "feb": 2, "mar": 3, "apr": 4, "may": 5, "jun": 6,
    "jul": 7, "aug": 8, "sep": 9, "oct": 10, "nov": 11, "dec": 12,
    "january": 1, "february": 2, "march": 3, "april": 4, "june": 6,
    "july": 7, "august": 8, "september": 9, "october": 10, "november": 11, "december": 12,
}

_UNIT_DAYS = {"hour": 1 / 24, "day": 1, "week": 7, "month": 30, "quarter": 90, "year": 365}


def _parse_window_days(message: str, history: list[dict] | None = None) -> int:
    import datetime
    import math
    msg = message.lower()
    today = datetime.date.today()

    # "from/since month-name year" — "from January 2026", "since Mar 2025"
    m = re.search(r'\b(?:from|since)\s+(' + '|'.join(_MONTH_NAMES) + r')\w*\s+(\d{4})\b', msg)
    if m:
        month, year = _MONTH_NAMES[m.group(1)], int(m.group(2))
        start = datetime.date(year, month, 1)
        return max(1, (today - start).days)

    # "from/since YYYY" / "YYYY onwards" / "YYYY onward" / "YYYY till date"
    m = re.search(r'\b(?:from|since)\s+(\d{4})\b|(\d{4})\s+(?:onwards?|till date|to date|to now)', msg)
    if m:
        year = int(m.group(1) or m.group(2))
        start = datetime.date(year, 1, 1)
        return max(1, (today - start).days)

    # "in YYYY" — treat as Jan 1 of that year to today (or end of year if past)
    m = re.search(r'\bin\s+(\d{4})\b', msg)
    if m:
        year = int(m.group(1))
        start = datetime.date(year, 1, 1)
        end = min(today, datetime.date(year, 12, 31))
        return max(1, (end - start).days)

    # "year to date" / "ytd" / "this year so far"
    if re.search(r'\bytd\b|year.to.date|this year so far', msg):
        return max(1, (today - datetime.date(today.year, 1, 1)).days)

    # "last/past/previous [N] days/weeks/months/years/hours" — digit or written
    # number. The count is optional: a bare "last hour" / "past week" means n=1.
    num_pat = r'(\d+(?:\.\d+)?|' + '|'.join(_WORD_TO_NUM) + r')'
    m = re.search(
        rf'\b(?:last|past|previous|over the last|over the past)\s+(?:{num_pat}\s+)?(hour|day|week|month|quarter|year)s?',
        msg,
    )
    if m:
        raw, unit = m.group(1), m.group(2)
        if not raw:
            n = 1.0
        elif raw.replace('.', '', 1).isdigit():
            n = float(raw)
        else:
            n = _WORD_TO_NUM[raw]
        days = n * _UNIT_DAYS[unit]
        return max(1, math.ceil(days))

    # "this/last/past week/month/quarter/year" — bare unit phrases
    for phrase, days in [
        ("this week", 7), ("last week", 7), ("past week", 7), ("previous week", 7),
        ("this month", 30), ("last month", 30), ("past month", 30), ("previous month", 30),
        ("this quarter", 90), ("last quarter", 90), ("past quarter", 90),
        ("this year", 365), ("last year", 365), ("past year", 365),
        ("today", 1), ("yesterday", 1),
    ]:
        if phrase in msg:
            return days

    # "since last week/month/year"
    m = re.search(r'\bsince last\s+(week|month|quarter|year)\b', msg)
    if m:
        return _UNIT_DAYS[m.group(1)]

    # No time window in current message — check history for the most recent one.
    if history:
        for exchange in reversed(history):
            prior = exchange.get("user", "")
            if prior and prior.lower() != message.lower():
                candidate = _parse_window_days(prior)
                if candidate != 7:  # 7 is the default; only use if it was explicitly set
                    return candidate

    return 7  # default to one week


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
        window_days = window_days or _parse_window_days(message, history=history)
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

            recs = [
                Recommendation(text=r.get("text", ""), priority=r.get("priority", "medium"), rationale=r.get("rationale", ""))
                for r in parsed.get("recommendations", [])
                if isinstance(r, dict)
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
                recommendations=recs,
                follow_up_questions=parsed.get("follow_up_questions", []),
            )
        except Exception as exc:
            return self._error_partial(exc, completed)
