from __future__ import annotations

import asyncio
import logging
from functools import partial

from assistant_plugin.models.requests import PageContext

log = logging.getLogger("assistant.nl_query")
from assistant_plugin.models.responses import (
    ConfidenceLevel, EvidenceItem, FactAnswerResponse, PartialResponse,
)
from assistant_plugin.orchestration.confidence_scorer import ConfidenceScorer
from assistant_plugin.orchestration.output_validator import StructuredOutputValidator
from assistant_plugin.orchestration.prompt_assembler import PromptAssembler
from assistant_plugin.orchestration.workflows.base import BaseWorkflow
from assistant_plugin.services import query_engine as qe
from assistant_plugin.services.llm.llm_service import LLMService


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

            if needs_sql:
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
            else:
                sql = None

            if sql is None:
                log.info("[nl_query] non-data question detected, answering from context")
                history_context = "\n".join(
                    f"User: {h.get('user','')}\nAssistant: {h.get('assistant','')}"
                    for h in (history or [])[-4:]
                )
                raw_answer = await self._llm.call_raw(
                    system=(
                        "You are an Airflow assistant. Answer the user's question using the conversation history.\n"
                        "If the user asks for a URL or link to a DAG, construct it as: http://localhost:8080/dags/<dag_id>/grid\n"
                        "If you cannot determine the dag_id from history, say so clearly. Be concise."
                    ),
                    user_message=f"Conversation history:\n{history_context}\n\nUser question: {message}",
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
