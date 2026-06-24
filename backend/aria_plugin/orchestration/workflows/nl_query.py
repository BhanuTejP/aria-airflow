from __future__ import annotations

import asyncio
import logging
from functools import partial

from aria_plugin.models.requests import PageContext
from aria_plugin.models.responses import (
    ConfidenceLevel, EvidenceItem, FactAnswerResponse, PartialResponse,
)
from aria_plugin.orchestration.confidence_scorer import ConfidenceScorer
from aria_plugin.orchestration.output_validator import StructuredOutputValidator
from aria_plugin.orchestration.prompt_assembler import PromptAssembler
from aria_plugin.orchestration.workflows.base import BaseWorkflow
from aria_plugin.services import query_engine as qe
from aria_plugin.services.llm.llm_service import LLMService

log = logging.getLogger("assistant.nl_query")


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
            # Always try to generate SQL — nl_query is a data intent by definition.
            # Concept questions ("what is a dag") naturally fail SQL extraction
            # and fall through to the conversational path below.
            system, user_msg = qe.build_sql_prompt(message, history)
            raw_sql = await self._llm.call_raw(
                system=system,
                user_message=user_msg,
                model=self._model,
                max_tokens=2048,
            )
            completed.append("sql_generation")

            # Empty raw_sql means the model was truncated or errored — not a concept question.
            if not raw_sql.strip():
                log.warning("[nl_query] SQL generation returned empty response (likely truncation)")
                return FactAnswerResponse(
                    summary="",
                    answer="I wasn't able to generate a database query for that. Please try rephrasing your question.",
                    confidence=ConfidenceLevel.LOW,
                    evidence=[],
                    entities=[],
                    follow_up_questions=[],
                )

            sql = qe.extract_sql(raw_sql)
            log.info("[nl_query] sql_extraction=%s raw=%r", "ok" if sql else "failed", raw_sql[:120])

            if sql is None:
                # Model responded but no SELECT found — genuine concept question or vague follow-up.
                # History goes in the system prompt (not user message) to avoid small LLMs
                # echoing the last "User:" line when it appears in the human turn.
                log.info("[nl_query] no valid SQL, answering conversationally")
                history_section = ""
                if history:
                    lines = "\n".join(
                        f"User: {h.get('user', '')}\nAria: {h.get('assistant', '')}"
                        for h in history[-4:]
                    )
                    history_section = f"\n\nConversation so far:\n{lines}"
                raw_answer = await self._llm.call_raw(
                    system=(
                        "You are Aria, an Apache Airflow assistant. Answer the user's question "
                        "clearly and concisely."
                        "\n- If the user references something from earlier in the conversation "
                        "(e.g. 'what about the remaining 39?', 'why?', 'provide all'), use the "
                        "conversation history to understand the context and answer directly."
                        "\n- For concept questions ('what is a dag', 'what does paused mean'), "
                        "explain directly without querying the database."
                        "\n- Only ask a clarifying question if the intent is truly ambiguous "
                        "even after reading the conversation history."
                        "\n- IMPORTANT: Do NOT invent, guess, or fabricate any DAG names, run IDs, "
                        "task names, failure reasons, or any database values. If the answer requires "
                        "live data that is not in the conversation history, say clearly: "
                        "\"I couldn't retrieve the data for that — please try rephrasing your question.\""
                        + history_section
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

            log.info("[nl_query] generated SQL: %s", sql)

            # Execute SQL directly against Airflow DB (sync → async)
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

            # LLM formats results into human-readable answer
            fmt_system, fmt_user = qe.build_format_prompt(message, sql, rows, history=history)
            raw_answer = await self._llm.call_raw(
                system=fmt_system,
                user_message=fmt_user,
                model=self._model,
                max_tokens=1024,
            )
            completed.append("formatting")
            log.info("[nl_query] llm answer: %s", raw_answer[:500])

            parsed = self._llm._parse_json_response(raw_answer)
            answer = parsed.get("answer", raw_answer)

            # Guarantee row data is visible: small models often return only an intro sentence.
            # If any rows were returned and the answer contains no bullet markers, append
            # the Python-formatted list so the data is never silently dropped.
            if rows and not any(m in answer for m in ("- [", "- `", "\n- ", "• ")):
                bullet_list = qe.format_rows_as_bullets(rows)
                if bullet_list:
                    answer = answer.rstrip(":").rstrip() + "\n\n" + bullet_list

            confidence = ConfidenceLevel.HIGH if rows else ConfidenceLevel.MEDIUM

            return FactAnswerResponse(
                summary=parsed.get("summary", "Query executed"),
                answer=answer,
                confidence=confidence,
                evidence=evidence,
                entities=[],
                follow_up_questions=parsed.get("follow_up_questions", []),
                query_rows=rows,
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
            log.error(
                "[nl_query] failed at step=%s sql=%r error=%s",
                completed[-1] if completed else "sql_generation", sql, exc, exc_info=True,
            )
            return PartialResponse(
                summary="Query failed",
                answer=f"SQL: {sql}\n\nError: {exc}",
                confidence=ConfidenceLevel.LOW,
                completed_steps=completed,
                failed_step=completed[-1] if completed else "sql_generation",
            )
