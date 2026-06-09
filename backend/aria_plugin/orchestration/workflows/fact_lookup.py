from __future__ import annotations

from aria_plugin.models.requests import PageContext
from aria_plugin.models.responses import (
    EntityRef, EvidenceItem, FactAnswerResponse, PartialResponse,
)
from aria_plugin.orchestration.confidence_scorer import ConfidenceScorer
from aria_plugin.orchestration.output_validator import StructuredOutputValidator
from aria_plugin.orchestration.prompt_assembler import PromptAssembler
from aria_plugin.orchestration.workflows.base import BaseWorkflow
from aria_plugin.services.dag_service import DagService
from aria_plugin.services.dag_run_service import DagRunService


class FactLookupWorkflow(BaseWorkflow):
    def __init__(
        self,
        dag_service: DagService,
        dag_run_service: DagRunService,
        llm_service,
        prompt_assembler: PromptAssembler,
        output_validator: StructuredOutputValidator,
        confidence_scorer: ConfidenceScorer,
        model: str = "",
    ) -> None:
        super().__init__(llm_service, prompt_assembler, output_validator, confidence_scorer, model=model)
        self._dag_svc = dag_service
        self._dag_run_svc = dag_run_service

    async def execute(
        self,
        message: str,
        page_context: PageContext,
        session_id: str,
        history: list[dict],
    ) -> FactAnswerResponse | PartialResponse:
        dag_id = page_context.dag_id
        completed: list[str] = []
        context_data: dict = {}

        try:
            if dag_id:
                dag = await self._dag_svc.get_dag(dag_id)
                completed.append("fetch_dag")
                context_data["dag"] = {
                    "dag_id": dag.dag_id,
                    "description": dag.description,
                    "owners": dag.owners,
                    "tags": dag.tags,
                    "schedule": dag.schedule,
                    "is_paused": dag.is_paused,
                }
                runs = await self._dag_run_svc.get_last_n_runs(dag_id, n=3)
                completed.append("fetch_recent_runs")
                context_data["recent_runs"] = [
                    {"run_id": r.run_id, "state": str(r.state), "start_date": str(r.start_date)}
                    for r in runs
                ]
                evidence = [
                    EvidenceItem(fact=f"DAG '{dag_id}' metadata retrieved", source="airflow_rest_api")
                ]
            else:
                dags = await self._dag_svc.list_dags(limit=200)
                completed.append("fetch_dag_list")
                context_data["dag_list"] = {
                    "total_count": len(dags),
                    "dags": [
                        {
                            "dag_id": d.dag_id,
                            "is_paused": d.is_paused,
                            "owners": d.owners,
                            "tags": d.tags,
                            "schedule": d.schedule,
                        }
                        for d in dags
                    ],
                }
                evidence = [
                    EvidenceItem(fact=f"Retrieved {len(dags)} DAGs from Airflow", source="airflow_rest_api")
                ]

            raw = await self._llm.call_summary(
                intent="fact_lookup",
                context=context_data,
                user_message=message,
                history=history,
                model=self._model,
            )
            completed.append("llm_call")

            parsed = raw if isinstance(raw, dict) else self._validator.parse_or_repair(str(raw), "fact_lookup")
            confidence = self._scorer.score(parsed, evidence)

            entities = [
                EntityRef(type=e.get("type", "dag"), id=e.get("id", ""), display_name=e.get("display_name", ""))
                for e in parsed.get("entities", [])
                if isinstance(e, dict)
            ]
            return FactAnswerResponse(
                summary=parsed.get("summary", ""),
                answer=parsed.get("answer", ""),
                confidence=confidence,
                evidence=evidence,
                entities=entities,
                follow_up_questions=parsed.get("follow_up_questions", []),
            )
        except Exception as exc:
            return self._error_partial(exc, completed)
