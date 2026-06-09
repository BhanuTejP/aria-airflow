from __future__ import annotations

import re

from aria_plugin.models.responses import (
    ConfidenceLevel, PartialResponse,
)
from aria_plugin.orchestration.confidence_scorer import ConfidenceScorer
from aria_plugin.orchestration.output_validator import StructuredOutputValidator
from aria_plugin.orchestration.prompt_assembler import PromptAssembler
from aria_plugin.services.llm.llm_service import LLMService

_HISTORY_SNAKE_CASE = re.compile(r'\b([a-z][a-z0-9]*(?:_[a-z0-9]+)+)\b')
_HISTORY_FIELD_NAMES = frozenset({
    "dag_id", "run_id", "task_id", "dag_run_id", "task_instance", "dag_run",
    "dag_runs", "task_runs", "page_type", "try_number", "map_index",
    "start_date", "end_date", "run_state", "dag_state",
})
# Airflow run_id prefixes
_HISTORY_RUN_ID = re.compile(
    r'\b((?:manual|scheduled|backfill|asset_triggered|dataset_triggered)__[^\s,\'"]+)'
)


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

    def _dag_id_from_history(self, history: list[dict]) -> str | None:
        """Scan the last 5 conversation turns for the most recently mentioned snake_case DAG id."""
        for entry in reversed(history[-5:]):
            for key in ("assistant", "user"):
                text = entry.get(key, "")
                for m in _HISTORY_SNAKE_CASE.finditer(text.lower()):
                    candidate = m.group(1)
                    if candidate not in _HISTORY_FIELD_NAMES:
                        return candidate
        return None

    def _dag_ids_from_history(self, history: list[dict]) -> list[str]:
        """Return all unique snake_case DAG ids found in the last 5 turns, most-recent first."""
        seen: list[str] = []
        for entry in reversed(history[-5:]):
            for key in ("assistant", "user"):
                text = entry.get(key, "")
                for m in _HISTORY_SNAKE_CASE.finditer(text.lower()):
                    candidate = m.group(1)
                    if candidate not in _HISTORY_FIELD_NAMES and candidate not in seen:
                        seen.append(candidate)
        return seen

    def _run_id_from_history(self, history: list[dict]) -> str | None:
        """Scan the last 5 conversation turns for the most recently mentioned Airflow run_id."""
        for entry in reversed(history[-5:]):
            for key in ("assistant", "user"):
                text = entry.get(key, "")
                m = _HISTORY_RUN_ID.search(text)
                if m:
                    return m.group(1)
        return None

    def _partial(self, reason: str, completed: list[str] | None = None) -> PartialResponse:
        return PartialResponse(
            summary="Partial result — context required",
            answer=reason,
            confidence=ConfidenceLevel.LOW,
            completed_steps=completed or [],
            failed_step="context_missing",
        )

    def _error_partial(self, error: Exception, completed: list[str], failed_step: str = "") -> PartialResponse:
        from aria_plugin.adapters.base import AirflowAuthError
        step = failed_step or (f"after_{completed[-1]}" if completed else "initialization")
        if isinstance(error, AirflowAuthError):
            return PartialResponse(
                summary="Authentication error — Airflow API token issue",
                answer=(
                    f"**Authentication failed:** {error}\n\n"
                    "To fix this, update `AIRFLOW_API_TOKEN` in your `.env` file with a valid token, "
                    "then restart Airflow."
                ),
                confidence=ConfidenceLevel.LOW,
                completed_steps=completed,
                failed_step=step,
            )
        return PartialResponse(
            summary="Partial result due to error",
            answer=f"Investigation partially completed. Error: {type(error).__name__}: {error}",
            confidence=ConfidenceLevel.LOW,
            completed_steps=completed,
            failed_step=step,
        )
