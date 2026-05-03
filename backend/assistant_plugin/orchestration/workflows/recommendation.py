from __future__ import annotations

from assistant_plugin.models.requests import PageContext
from assistant_plugin.models.responses import (
    EvidenceItem, PartialResponse, Recommendation, RecommendationResponse,
)
from assistant_plugin.orchestration.confidence_scorer import ConfidenceScorer
from assistant_plugin.orchestration.output_validator import StructuredOutputValidator
from assistant_plugin.orchestration.prompt_assembler import PromptAssembler
from assistant_plugin.orchestration.workflows.base import BaseWorkflow
from assistant_plugin.services.dag_run_service import DagRunService
from assistant_plugin.services.task_service import TaskService


class RecommendationWorkflow(BaseWorkflow):
    def __init__(
        self,
        dag_run_service: DagRunService,
        task_service: TaskService,
        llm_service,
        prompt_assembler: PromptAssembler,
        output_validator: StructuredOutputValidator,
        confidence_scorer: ConfidenceScorer,
        model: str = "",
    ) -> None:
        super().__init__(llm_service, prompt_assembler, output_validator, confidence_scorer, model=model)
        self._dag_run_svc = dag_run_service
        self._task_svc = task_service

    async def execute(
        self, message: str, page_context: PageContext, session_id: str, history: list[dict]
    ) -> RecommendationResponse | PartialResponse:
        dag_id = page_context.dag_id
        run_id = page_context.dag_run_id
        completed: list[str] = []
        context_data: dict = {}
        evidence: list[EvidenceItem] = []

        try:
            if dag_id and run_id:
                failed = await self._task_svc.get_failed_tasks(dag_id, run_id)
                completed.append("fetch_failed_tasks")
                context_data["failed_tasks"] = [
                    {"task_id": t.task_id, "state": str(t.state), "try_number": t.try_number}
                    for t in failed
                ]
                evidence.append(EvidenceItem(
                    fact=f"{len(failed)} failed task(s) in current run", source="task_instances"
                ))

            raw = await self._llm.call_summary(intent="recommendation", context=context_data, user_message=message, history=history, model=self._model)
            completed.append("llm_call")
            parsed = raw if isinstance(raw, dict) else self._validator.parse_or_repair(str(raw), "recommendation")
            confidence = self._scorer.score(parsed, evidence)

            recs = [
                Recommendation(text=r.get("text", ""), priority=r.get("priority", "medium"), rationale=r.get("rationale", ""))
                for r in parsed.get("recommendations", [])
            ]

            return RecommendationResponse(
                summary=parsed.get("summary", ""),
                answer=parsed.get("answer", ""),
                confidence=confidence,
                evidence=evidence,
                recommendations=recs,
                decision_rationale=parsed.get("decision_rationale", ""),
                alternatives_considered=parsed.get("alternatives_considered", []),
                follow_up_questions=parsed.get("follow_up_questions", []),
            )
        except Exception as exc:
            return self._error_partial(exc, completed)
