from __future__ import annotations

from aria_plugin.models.dag_models import DagRunState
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

_MAX_DAGS_PER_INVESTIGATION = 3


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
        dag_run_pairs: list[tuple[str, str | None]] | None = None,
    ) -> RunInvestigationResponse | PartialResponse:
        run_id = page_context.dag_run_id

        # Build investigation_targets as (dag_id, run_id_hint) tuples.
        # run_id_hint is set when the caller already knows the exact run to investigate
        # (e.g. escalated from nl_query with structured rows). When None, the run is
        # looked up via the run service.
        if dag_run_pairs:
            # Deduplicate by dag_id, preserving first occurrence, cap at 5.
            # run_id may be None when the nl_query used an aggregation — in that case
            # the loop falls back to fetching the most recent failed run per DAG.
            seen: dict[str, str | None] = {}
            for d, r in dag_run_pairs:
                if d not in seen and len(seen) < 5:
                    seen[d] = r
            investigation_targets: list[tuple[str, str | None]] = list(seen.items())
        else:
            dag_id = page_context.dag_id or self._dag_id_from_history(history)
            if not dag_id:
                return self._partial(
                    "I need a dag_id to investigate a run. Please navigate to a DAG or DAG run page, "
                    "or include the dag_id in your question."
                )
            if page_context.dag_id or run_id:
                investigation_targets = [(dag_id, run_id)]
            else:
                all_from_history = self._dag_ids_from_history(history)
                all_dags = (all_from_history or [dag_id])[:_MAX_DAGS_PER_INVESTIGATION]
                investigation_targets = [(d, None) for d in all_dags]

        all_evidence: list[EvidenceItem] = []
        all_failed_summaries: list[FailedTaskSummary] = []
        all_log_snippets: list[LogSnippet] = []
        per_dag_contexts: list[dict] = []

        for did, rid_hint in investigation_targets:
            try:
                if rid_hint:
                    dag_run = await self._dag_run_svc.get_run(did, rid_hint)
                    rid = rid_hint
                else:
                    runs = await self._dag_run_svc.get_last_n_runs(did, n=10)
                    if len(investigation_targets) > 1:
                        failed = [r for r in runs if r.state == DagRunState.FAILED]
                        if not failed:
                            continue
                        dag_run = failed[0]
                    else:
                        if not runs:
                            return self._partial(f"No runs found for DAG '{did}'.")
                        dag_run = runs[0]
                    rid = dag_run.run_id

                failed_tasks = await self._task_svc.get_failed_tasks(did, rid)

                # Some dag_runs are marked FAILED with no task instance in FAILED or
                # UPSTREAM_FAILED state (e.g. manually marked failed via the UI/API, an
                # on_failure_callback error, or a run-level timeout/SLA miss). Without an
                # explicit note the LLM sees "0 tasks failed" and either drops the run or
                # wrongly implies nothing went wrong.
                run_level_failure_note: str | None = None
                if not failed_tasks and dag_run.state == DagRunState.FAILED:
                    run_level_failure_note = (
                        f"DAG run '{rid}' in '{did}' is marked '{dag_run.state}' but no task "
                        "instances are FAILED or UPSTREAM_FAILED — the failure likely originated "
                        "at the run level (manually marked failed, an on_failure_callback/DAG-level "
                        "error, or a run timeout/SLA miss) rather than from a specific task."
                    )

                log_snippets_this: list[LogSnippet] = []
                for task in failed_tasks[:3]:
                    try:
                        raw_log = await self._log_svc.get_task_log(did, rid, task.task_id, task.try_number)
                        if raw_log:
                            snippet = self._log_svc.extract_snippets(raw_log, max_chars=2000)
                            log_snippets_this.append(LogSnippet(
                                task_id=task.task_id,
                                try_number=task.try_number,
                                content=snippet,
                                extracted_at="auto-extracted high-signal lines",
                            ))
                    except Exception:
                        pass

                all_log_snippets.extend(log_snippets_this)
                all_failed_summaries.extend([
                    FailedTaskSummary(
                        task_id=t.task_id,
                        try_number=t.try_number,
                        state=str(t.state),
                        duration_seconds=t.duration_seconds,
                    )
                    for t in failed_tasks
                ])
                all_evidence.extend([
                    EvidenceItem(
                        fact=f"DAG run '{rid}' in '{did}' has state '{dag_run.state}'",
                        source="dag_run",
                    ),
                    EvidenceItem(
                        fact=f"{len(failed_tasks)} task(s) failed in '{did}': {[t.task_id for t in failed_tasks]}",
                        source="task_instances",
                    ),
                ])
                if run_level_failure_note:
                    all_evidence.append(EvidenceItem(fact=run_level_failure_note, source="dag_run"))
                for s in log_snippets_this:
                    all_evidence.append(EvidenceItem(
                        fact=f"task_log:{did}/{s.task_id} (try {s.try_number})",
                        source="log",
                        detail=s.content,
                    ))
                dag_context: dict = {
                    "dag_id": did,
                    "run_id": rid,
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
                        for s in log_snippets_this
                    ],
                }
                if run_level_failure_note:
                    dag_context["run_level_failure_note"] = run_level_failure_note
                per_dag_contexts.append(dag_context)
            except Exception as exc:
                if len(investigation_targets) == 1:
                    return self._error_partial(exc, [])
                # For multi-DAG, skip DAGs that raise errors and continue.

        if not per_dag_contexts:
            return self._partial("No failed runs found for the requested DAG(s).")

        # Single-DAG: flat context (preserves existing prompt compatibility).
        # Multi-DAG: nested under dag_investigations so the LLM sees all DAGs.
        if len(per_dag_contexts) == 1:
            context_data = per_dag_contexts[0]
        else:
            context_data = {
                "dag_investigations": per_dag_contexts,
                "total_dags_investigated": len(per_dag_contexts),
            }

        raw = await self._llm.call_reasoning(
            intent="run_investigation",
            context=context_data,
            user_message=message,
            history=history,
            model=self._model,
        )

        parsed = raw if isinstance(raw, dict) else self._validator.parse_or_repair(str(raw), "run_investigation")
        confidence = self._scorer.score(parsed, all_evidence)

        recs = [
            Recommendation(
                text=r.get("text", ""),
                priority=r.get("priority", "medium"),
                rationale=r.get("rationale", ""),
            )
            for r in parsed.get("recommendations", [])
        ]

        safe_actions: list[SafeActionSpec] = []
        action_targets: list[dict] = []
        if all_failed_summaries:
            n_runs = len(per_dag_contexts)
            safe_actions.append(SafeActionSpec(
                action_type="retry_failed",
                label="Retry failed tasks",
                description=f"Retry {len(all_failed_summaries)} failed task(s) across {n_runs} run(s).",
                requires_confirmation=True,
            ))
            # Exact per-DAG targets for the agentic approval workflow — keeps the
            # (dag_id, run_id) grouping that all_failed_summaries flattens away.
            for ctx in per_dag_contexts:
                task_ids = [t["task_id"] for t in ctx["failed_tasks"]]
                if task_ids:
                    action_targets.append({
                        "dag_id": ctx["dag_id"],
                        "run_id": ctx["run_id"],
                        "task_ids": task_ids,
                    })

        primary = per_dag_contexts[0]
        return RunInvestigationResponse(
            summary=parsed.get("summary", f"Investigation of {len(per_dag_contexts)} DAG run(s)"),
            answer=parsed.get("answer", ""),
            confidence=confidence,
            evidence=all_evidence + [
                EvidenceItem(fact=e.get("fact", ""), source=e.get("source", "log"))
                for e in parsed.get("evidence", [])
                if isinstance(e, dict)
            ],
            dag_id=primary["dag_id"],
            dag_run_id=primary["run_id"],
            failed_tasks=all_failed_summaries,
            likely_root_cause=parsed.get("likely_root_cause", ""),
            probable_failure_category=parsed.get("probable_failure_category", "unknown"),
            resolution_steps=parsed.get("resolution_steps", []),
            supporting_log_snippets=all_log_snippets,
            recommendations=recs,
            safe_actions=safe_actions,
            action_targets=action_targets,
            follow_up_questions=parsed.get("follow_up_questions", []),
        )
