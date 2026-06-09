from __future__ import annotations

from aria_plugin.adapters.base import AirflowAdapter
from aria_plugin.models.requests import PageContext
from aria_plugin.models.responses import (
    AlternativeConsidered, EvidenceItem, PartialResponse, Recommendation, RecommendationResponse,
)
from aria_plugin.orchestration.confidence_scorer import ConfidenceScorer
from aria_plugin.orchestration.output_validator import StructuredOutputValidator
from aria_plugin.orchestration.prompt_assembler import PromptAssembler
from aria_plugin.orchestration.workflows.base import BaseWorkflow
from aria_plugin.services.dag_run_service import DagRunService
from aria_plugin.services.task_service import TaskService


class RecommendationWorkflow(BaseWorkflow):
    def __init__(
        self,
        dag_run_service: DagRunService,
        task_service: TaskService,
        airflow_adapter: AirflowAdapter,
        llm_service,
        prompt_assembler: PromptAssembler,
        output_validator: StructuredOutputValidator,
        confidence_scorer: ConfidenceScorer,
        model: str = "",
    ) -> None:
        super().__init__(llm_service, prompt_assembler, output_validator, confidence_scorer, model=model)
        self._dag_run_svc = dag_run_service
        self._task_svc = task_service
        self._adapter = airflow_adapter

    async def execute(
        self, message: str, page_context: PageContext, session_id: str, history: list[dict]
    ) -> RecommendationResponse | PartialResponse:
        dag_id = page_context.dag_id or self._dag_id_from_history(history)
        run_id = page_context.dag_run_id or self._run_id_from_history(history)
        completed: list[str] = []
        context_data: dict = {}
        evidence: list[EvidenceItem] = []

        try:
            if dag_id:
                context_data["dag_id"] = dag_id
                # Resolve run_id: use provided value or fall back to most recent run
                effective_run_id = run_id
                if not effective_run_id:
                    try:
                        runs = await self._dag_run_svc.get_last_n_runs(dag_id, n=1)
                        if runs:
                            effective_run_id = runs[0].run_id
                    except Exception:
                        pass
                if effective_run_id:
                    context_data["run_id"] = effective_run_id
                    try:
                        failed = await self._task_svc.get_failed_tasks(dag_id, effective_run_id)
                        completed.append("fetch_failed_tasks")
                        context_data["failed_tasks"] = [
                            {"task_id": t.task_id, "state": str(t.state), "try_number": t.try_number}
                            for t in failed
                        ]
                        evidence.append(EvidenceItem(
                            fact=f"{len(failed)} failed task(s) in {dag_id}/{effective_run_id}",
                            source="task_instances",
                        ))
                    except Exception:
                        pass

                try:
                    source = await self._adapter.get_dag_source(dag_id)
                    if source:
                        context_data["dag_source_code"] = source[:8_000]
                        completed.append("fetch_dag_source")
                        evidence.append(EvidenceItem(fact=f"DAG source loaded ({len(source)} chars)", source="dag_source"))
                except Exception:
                    pass

            raw = await self._llm.call_summary(intent="recommendation", context=context_data, user_message=message, history=history, model=self._model)
            completed.append("llm_call")
            parsed = raw if isinstance(raw, dict) else self._validator.parse_or_repair(str(raw), "recommendation")
            confidence = self._scorer.score(parsed, evidence)

            recs = [
                Recommendation(text=r.get("text", ""), priority=r.get("priority", "medium"), rationale=r.get("rationale", ""))
                for r in parsed.get("recommendations", [])
            ]
            raw_alts = parsed.get("alternatives_considered", [])
            alts = [
                AlternativeConsidered(
                    action=a.get("action", str(a)) if isinstance(a, dict) else str(a),
                    reason_not_chosen=a.get("reason_not_chosen", "") if isinstance(a, dict) else "",
                )
                for a in raw_alts
            ]

            return RecommendationResponse(
                summary=parsed.get("summary", ""),
                answer=parsed.get("answer", ""),
                confidence=confidence,
                evidence=evidence,
                recommendations=recs,
                decision_rationale=parsed.get("decision_rationale", ""),
                alternatives_considered=alts,
                follow_up_questions=parsed.get("follow_up_questions", []),
            )
        except Exception as exc:
            return self._error_partial(exc, completed)
