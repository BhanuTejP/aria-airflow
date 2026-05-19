from __future__ import annotations

import asyncio
import logging
from functools import partial

from aria_plugin.models.requests import PageContext

log = logging.getLogger("assistant.nl_query")
from aria_plugin.models.responses import (
    ConfidenceLevel, EvidenceItem, FactAnswerResponse, PartialResponse,
)
from aria_plugin.orchestration.confidence_scorer import ConfidenceScorer
from aria_plugin.orchestration.output_validator import StructuredOutputValidator
from aria_plugin.orchestration.prompt_assembler import PromptAssembler
from aria_plugin.orchestration.workflows.base import BaseWorkflow
from aria_plugin.services import query_engine as qe
from aria_plugin.services.llm.llm_service import LLMService


class NLQueryWorkflow(BaseWorkflow):
    """Natural language → LLM-generated SQL → execute → LLM-formatted answer."""

    def __init__(
        self,
        airflow_adapter,
        llm_service: LLMService,
        prompt_assembler: PromptAssembler,
        output_validator: StructuredOutputValidator,
        confidence_scorer: ConfidenceScorer,
        model: str = "",
    ) -> None:
        super().__init__(llm_service, prompt_assembler, output_validator, confidence_scorer, model=model)
        self._adapter = airflow_adapter

    async def execute(
        self,
        message: str,
        page_context: PageContext,
        session_id: str,
        history: list[dict],
    ) -> FactAnswerResponse | PartialResponse:
        completed: list[str] = []
        sql = ""
        try:
            # Step 1: LLM decides whether this needs a DB query
            cls_system, cls_user = qe.build_needs_sql_prompt(message, history)
            needs_sql_raw = await self._llm.call_raw(
                system=cls_system,
                user_message=cls_user,
                model=self._model,
                max_tokens=5,
            )
            needs_sql = needs_sql_raw.strip().upper().startswith("YES")
            log.info("[nl_query] needs_sql=%s for message=%r", needs_sql, message)
            completed.append("sql_classification")

            if not needs_sql:
                # Conversational question — explain concepts or ask for clarification.
                log.info("[nl_query] no SQL needed, answering conversationally")
                raw_answer = await self._llm.call_raw(
                    system=(
                        "You are Aria, an Apache Airflow assistant. Answer the user's question clearly "
                        "and concisely.\n"
                        "If the question is vague or could mean multiple things, ask one focused "
                        "clarifying question rather than guessing.\n"
                        "For example, 'dags count' could mean all DAGs, active only, failed, paused, "
                        "etc. — ask which they want.\n"
                        "If they ask for a link to a specific DAG, respond with: "
                        "http://localhost:8080/dags/<dag_id>/grid"
                    ),
                    user_message=message,
                    model=self._model,
                    max_tokens=512,
                )
                return FactAnswerResponse(
                    summary="",
                    answer=raw_answer,
                    confidence=ConfidenceLevel.MEDIUM,
                    evidence=[],
                    entities=[],
                    follow_up_questions=[],
                )

            # Step 2: LLM generates SQL
            system, user_msg = qe.build_sql_prompt(message, history)
            raw_sql = await self._llm.call_raw(
                system=system,
                user_message=user_msg,
                model=self._model,
                max_tokens=512,
            )
            completed.append("sql_generation")
            sql = qe.extract_sql(raw_sql)

            if sql is None:
                log.warning("[nl_query] SQL extraction failed for needs_sql=True, raw=%r", raw_sql[:200])
                return FactAnswerResponse(
                    summary="",
                    answer=(
                        "I understood this as a data question but couldn't generate a valid query. "
                        "Could you rephrase it more specifically? For example:\n"
                        "- 'How many active DAGs are there?'\n"
                        "- 'Show DAGs that failed today'\n"
                        "- 'Count of running task instances right now'"
                    ),
                    confidence=ConfidenceLevel.LOW,
                    evidence=[],
                    entities=[],
                    follow_up_questions=["How many active DAGs are there?", "Which DAGs failed today?"],
                )

            log.info("[nl_query] generated SQL: %s", sql)

            # Step 2: Execute SQL directly against Airflow DB (sync → async)
            loop = asyncio.get_event_loop()
            rows = await loop.run_in_executor(None, partial(qe.execute_sql, sql))
            completed.append("db_query")
            log.info("[nl_query] db returned %d rows: %s", len(rows), rows[:5])

            evidence = [
                EvidenceItem(
                    fact=f"SQL returned {len(rows)} row(s)",
                    source="airflow_sqlite",
                )
            ]

            # Step 3: LLM formats results into human-readable answer
            fmt_system, fmt_user = qe.build_format_prompt(message, sql, rows)
            raw_answer = await self._llm.call_raw(
                system=fmt_system,
                user_message=fmt_user,
                model=self._model,
                max_tokens=512,
            )
            completed.append("formatting")
            log.info("[nl_query] llm answer: %s", raw_answer[:500])

            parsed = self._llm._parse_json_response(raw_answer)
            confidence = ConfidenceLevel.HIGH if rows else ConfidenceLevel.MEDIUM

            return FactAnswerResponse(
                summary=parsed.get("summary", "Query executed"),
                answer=parsed.get("answer", raw_answer),
                confidence=confidence,
                evidence=evidence,
                entities=[],
                follow_up_questions=parsed.get("follow_up_questions", []),
            )

        except ValueError as exc:
            log.error("[nl_query] SQL safety check failed: %s", exc)
            return PartialResponse(
                summary="Could not generate a safe query",
                answer=str(exc),
                confidence=ConfidenceLevel.LOW,
                completed_steps=completed,
                failed_step="sql_generation",
            )
        except Exception as exc:
            log.error("[nl_query] failed at step=%s sql=%r error=%s", completed[-1] if completed else "sql_generation", sql, exc, exc_info=True)
            return PartialResponse(
                summary="Query failed",
                answer=f"SQL: {sql}\n\nError: {exc}",
                confidence=ConfidenceLevel.LOW,
                completed_steps=completed,
                failed_step=completed[-1] if completed else "sql_generation",
            )
