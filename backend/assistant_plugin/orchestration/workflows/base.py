from __future__ import annotations

from assistant_plugin.models.responses import (
    ConfidenceLevel, PartialResponse,
)
from assistant_plugin.orchestration.confidence_scorer import ConfidenceScorer
from assistant_plugin.orchestration.output_validator import StructuredOutputValidator
from assistant_plugin.orchestration.prompt_assembler import PromptAssembler
from assistant_plugin.services.llm.llm_service import LLMService


class BaseWorkflow:
    def __init__(
        self,
        llm_service,
        prompt_assembler: PromptAssembler,
        output_validator: StructuredOutputValidator,
        confidence_scorer: ConfidenceScorer,
        model: str = "",
    ) -> None:
        self._llm = llm_service
        self._assembler = prompt_assembler
        self._validator = output_validator
        self._scorer = confidence_scorer
        self._model = model

    def _partial(self, reason: str, completed: list[str] | None = None) -> PartialResponse:
        return PartialResponse(
            summary="Partial result — context required",
            answer=reason,
            confidence=ConfidenceLevel.LOW,
            completed_steps=completed or [],
            failed_step="context_missing",
        )

    def _error_partial(self, error: Exception, completed: list[str]) -> PartialResponse:
        return PartialResponse(
            summary="Partial result due to error",
            answer=f"Investigation partially completed. Error: {type(error).__name__}: {error}",
            confidence=ConfidenceLevel.LOW,
            completed_steps=completed,
            failed_step="llm_call",
        )
