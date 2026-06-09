from __future__ import annotations

from aria_plugin.models.requests import PageContext
from aria_plugin.models.responses import (
    EvidenceItem, LogAnalysisResponse, PartialResponse, Recommendation,
)
from aria_plugin.orchestration.confidence_scorer import ConfidenceScorer
from aria_plugin.orchestration.output_validator import StructuredOutputValidator
from aria_plugin.orchestration.prompt_assembler import PromptAssembler
from aria_plugin.orchestration.workflows.base import BaseWorkflow
from aria_plugin.services.log_service import LogService
from aria_plugin.utils.log_parser import parse_log


class LogAnalysisWorkflow(BaseWorkflow):
    def __init__(
        self,
        log_service: LogService,
        llm_service,
        prompt_assembler: PromptAssembler,
        output_validator: StructuredOutputValidator,
        confidence_scorer: ConfidenceScorer,
        model: str = "",
    ) -> None:
        super().__init__(llm_service, prompt_assembler, output_validator, confidence_scorer, model=model)
        self._log_svc = log_service

    async def execute(
        self, message: str, page_context: PageContext, session_id: str, history: list[dict]
    ) -> LogAnalysisResponse | PartialResponse:
        dag_id = page_context.dag_id
        run_id = page_context.dag_run_id
        task_id = page_context.task_id
        try_number = page_context.try_number or 1

        if not (dag_id and run_id and task_id):
            return self._partial(
                "I need dag_id, dag_run_id, and task_id to analyze logs. Navigate to a task instance page."
            )

        completed: list[str] = []
        try:
            log = await self._log_svc.get_task_log(dag_id, run_id, task_id, try_number)
            completed.append("fetch_log")
            parsed_log = parse_log(log)
            snippet = self._log_svc.extract_snippets(log, max_chars=3000)
            completed.append("parse_log")

            evidence = [
                EvidenceItem(fact=f"Log has traceback: {parsed_log.has_traceback}", source="log"),
                EvidenceItem(fact=f"Exception types found: {parsed_log.exception_types}", source="log"),
            ]

            context_data = {
                "dag_id": dag_id, "run_id": run_id, "task_id": task_id, "try_number": try_number,
                "log_snippet": snippet,
                "parsed": {
                    "has_traceback": parsed_log.has_traceback,
                    "exception_types": parsed_log.exception_types,
                    "is_timeout": parsed_log.is_timeout,
                    "is_connection_error": parsed_log.is_connection_error,
                },
            }

            raw = await self._llm.call_summary(intent="log_analysis", context=context_data, user_message=message, history=history, model=self._model)
            completed.append("llm_call")
            parsed = raw if isinstance(raw, dict) else self._validator.parse_or_repair(str(raw), "log_analysis")
            confidence = self._scorer.score(parsed, evidence)

            recs = [
                Recommendation(text=r.get("text", ""), priority=r.get("priority", "medium"), rationale=r.get("rationale", ""))
                for r in parsed.get("recommendations", [])
                if isinstance(r, dict)
            ]
            return LogAnalysisResponse(
                summary=parsed.get("summary", ""),
                answer=parsed.get("answer", ""),
                confidence=confidence,
                evidence=evidence,
                detected_patterns=parsed.get("detected_patterns", []),
                error_classification=parsed.get("error_classification", "unknown"),
                stack_trace_summary=parsed.get("stack_trace_summary", ""),
                recommendations=recs,
                follow_up_questions=parsed.get("follow_up_questions", []),
            )
        except Exception as exc:
            return self._error_partial(exc, completed)
