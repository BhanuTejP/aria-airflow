from __future__ import annotations

import logging

from aria_plugin.models.requests import PageContext
from aria_plugin.models.responses import ConfidenceLevel, FactAnswerResponse
from aria_plugin.orchestration.confidence_scorer import ConfidenceScorer
from aria_plugin.orchestration.output_validator import StructuredOutputValidator
from aria_plugin.orchestration.prompt_assembler import PromptAssembler
from aria_plugin.orchestration.workflows.base import BaseWorkflow
from aria_plugin.services.llm.llm_service import LLMService

log = logging.getLogger("assistant.general_chat")

_SYSTEM = (
    "You are Aria, a helpful assistant embedded in Apache Airflow. "
    "Respond naturally and concisely to the user's message. "
    "If they ask what you can do, explain you can answer questions about DAGs, task runs, "
    "logs, schedules, and pipeline health. Keep responses short and friendly."
)


class GeneralChatWorkflow(BaseWorkflow):
    def __init__(
        self,
        llm_service: LLMService,
        prompt_assembler: PromptAssembler,
        output_validator: StructuredOutputValidator,
        confidence_scorer: ConfidenceScorer,
        model: str = "",
    ) -> None:
        super().__init__(llm_service, prompt_assembler, output_validator, confidence_scorer, model=model)

    async def execute(
        self,
        message: str,
        page_context: PageContext,
        session_id: str,
        history: list[dict],
    ) -> FactAnswerResponse:
        history_context = "\n".join(
            f"User: {h.get('user', '')}\nAssistant: {h.get('assistant', '')}"
            for h in (history or [])[-4:]
        )
        user_msg = f"{history_context}\n\nUser: {message}".strip() if history_context else message

        answer = await self._llm.call_raw(
            system=_SYSTEM,
            user_message=user_msg,
            model=self._model,
            max_tokens=256,
        )
        log.info("[general_chat] message=%r answer=%r", message[:60], answer[:120])
        return FactAnswerResponse(
            summary="",
            answer=answer,
            confidence=ConfidenceLevel.NOT_APPLICABLE,
            evidence=[],
            entities=[],
            follow_up_questions=[],
        )
