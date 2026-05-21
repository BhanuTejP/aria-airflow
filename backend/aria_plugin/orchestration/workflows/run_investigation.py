from __future__ import annotations

from aria_plugin.models.requests import PageContext
from aria_plugin.models.responses import (
    ConfidenceLevel, EvidenceItem, FailedTaskSummary, LogSnippet,
    PartialResponse, Recommendation, RunInvestigationResponse, SafeActionSpec,
)
from aria_plugin.orchestration.confidence_scorer import ConfidenceScorer
from aria_plugin.orchestration.output_validator import StructuredOutputValidator
from aria_plugin.orchestration.prompt_assembler import PromptAssembler
from aria_plugin.orchestration.workflows.base import BaseWorkflow
from aria_plugin.services.dag_run_service import DagRunService
from aria_plugin.services.log_service import LogService
from aria_plugin.services.task_service import TaskService


class RunInvestigationWorkflow(BaseWorkflow):
    def __init__(
        self,
        dag_run_service: DagRunService,
        task_service: TaskService,
        log_service: LogService,
        llm_service,
        prompt_assembler: PromptAssembler,
        output_validator: StructuredOutputValidator,
        confidence_scorer: ConfidenceScorer,
        model: str = "",
    ) -> None:
        super().__init__(llm_service, prompt_assembler, output_validator, confidence_scorer, model=model)
        self._dag_run_svc = dag_run_service
        self._task_svc = task_service
        self._log_svc = log_service

    async def execute(
        self,
        message: str,
        page_context: PageContext,
        session_id: str,
        history: list[dict],
    ) -> RunInvestigationResponse | PartialResponse:
        dag_id = page_context.dag_id or self._dag_id_from_history(history)
        run_id = page_context.dag_run_id

        if not dag_id:
            return self._partial(
                "I need a dag_id to investigate a run. Please navigate to a DAG or DAG run page, "
                "or include the dag_id in your question."
            )

        completed: list[str] = []
        try:
            if run_id:
                dag_run = await self._dag_run_svc.get_run(dag_id, run_id)
            else:
                runs = await self._dag_run_svc.get_last_n_runs(dag_id, n=1)
                if not runs:
                    return self._partial(f"No runs found for DAG '{dag_id}'.")
                dag_run = runs[0]
                run_id = dag_run.run_id
            completed.append("fetch_run")

            failed_tasks = await self._task_svc.get_failed_tasks(dag_id, run_id)
            completed.append("fetch_failed_tasks")

            log_snippets: list[LogSnippet] = []
            for task in failed_tasks[:3]:
                try:
                    raw_log = await self._log_svc.get_task_log(dag_id, run_id, task.task_id, task.try_number)
                    if raw_log:
                        snippet = self._log_svc.extract_snippets(raw_log, max_chars=2000)
                        log_snippets.append(LogSnippet(
                            task_id=task.task_id,
                            try_number=task.try_number,
                            content=snippet,
                            extracted_at="auto-extracted high-signal lines",
                        ))
                except Exception:
                    pass  # log unavailable in this environment; proceed with task instance data
            completed.append("fetch_logs")

            evidence = [
                EvidenceItem(
                    fact=f"DAG run '{run_id}' is in state '{dag_run.state}'",
                    source="dag_run",
                ),
                EvidenceItem(
                    fact=f"{len(failed_tasks)} task(s) failed: {[t.task_id for t in failed_tasks]}",
                    source="task_instances",
                ),
            ]
            for snippet in log_snippets:
                evidence.append(EvidenceItem(
                    fact=f"task_log:{snippet.task_id} (try {snippet.try_number})",
                    source="log",
                    detail=snippet.content,
                ))

            context_data = {
                "dag_id": dag_id,
                "run_id": run_id,
                "dag_run_state": str(dag_run.state),
                "duration_seconds": dag_run.duration_seconds,
                "failed_tasks": [
                    {
                        "task_id": t.task_id,
                        "try_number": t.try_number,
                        "state": str(t.state),
                        "duration_seconds": t.duration_seconds,
                    }
                    for t in failed_tasks
                ],
                "log_snippets": [
                    {"task_id": s.task_id, "content": s.content}
                    for s in log_snippets
                ],
            }

            raw = await self._llm.call_reasoning(
                intent="run_investigation",
                context=context_data,
                user_message=message,
                history=history,
                model=self._model,
            )
            completed.append("llm_call")

            parsed = raw if isinstance(raw, dict) else self._validator.parse_or_repair(str(raw), "run_investigation")

            confidence = self._scorer.score(parsed, evidence)

            failed_summaries = [
                FailedTaskSummary(
                    task_id=t.task_id,
                    try_number=t.try_number,
                    state=str(t.state),
                    duration_seconds=t.duration_seconds,
                )
                for t in failed_tasks
            ]

            recs = [
                Recommendation(
                    text=r.get("text", ""),
                    priority=r.get("priority", "medium"),
                    rationale=r.get("rationale", ""),
                )
                for r in parsed.get("recommendations", [])
            ]

            safe_actions: list[SafeActionSpec] = []
            if failed_tasks:
                safe_actions.append(SafeActionSpec(
                    action_type="retry_failed",
                    label="Retry failed tasks",
                    description=f"Retry {len(failed_tasks)} failed task(s) in this run.",
                    requires_confirmation=True,
                ))

            return RunInvestigationResponse(
                summary=parsed.get("summary", f"Investigation of {dag_id}/{run_id}"),
                answer=parsed.get("answer", ""),
                confidence=confidence,
                evidence=evidence + [
                    EvidenceItem(fact=e.get("fact", ""), source=e.get("source", "log"))
                    for e in parsed.get("evidence", [])
                ],
                dag_id=dag_id,
                dag_run_id=run_id,
                failed_tasks=failed_summaries,
                likely_root_cause=parsed.get("likely_root_cause", ""),
                probable_failure_category=parsed.get("probable_failure_category", "unknown"),
                resolution_steps=parsed.get("resolution_steps", []),
                supporting_log_snippets=log_snippets,
                recommendations=recs,
                safe_actions=safe_actions,
                follow_up_questions=parsed.get("follow_up_questions", []),
            )

        except Exception as exc:
            return self._error_partial(exc, completed)
