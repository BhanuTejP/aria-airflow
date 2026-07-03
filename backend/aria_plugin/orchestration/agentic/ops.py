"""Shared agentic primitives used by both engines (Phase 5).

Everything that is *not* the cross-turn pause lives here: target resolution,
proposal copy, RBAC, action execution + immediate validation, background-poller
launch, and the "did it work?" follow-up. Both ``BuiltinAgenticEngine`` and
``LangGraphAgenticEngine`` orchestrate these — only the way the approval pause is
modelled differs.
"""
from __future__ import annotations

import asyncio
import logging
import time
from dataclasses import dataclass

from aria_plugin.models.actions import PendingAction
from aria_plugin.models.dag_models import TaskInstanceState
from aria_plugin.models.requests import ChatRequest, PageContext
from aria_plugin.models.responses import (
    BaseAssistantResponse, ConfidenceLevel, FactAnswerResponse,
    PartialResponse, PermissionDeniedResponse,
)
from aria_plugin.orchestration import action_poller, action_validator, agentic_actions
from aria_plugin.orchestration.confidence_scorer import ConfidenceScorer
from aria_plugin.orchestration.output_validator import StructuredOutputValidator
from aria_plugin.orchestration.prompt_assembler import PromptAssembler
from aria_plugin.orchestration.workflows.safe_action import SafeActionWorkflow

log = logging.getLogger("assistant.agentic")


@dataclass
class SafeActionResolution:
    """Outcome of resolving an explicit action request. Either proceed to a proposal
    (proceed=True with action_type + targets) or return ``response`` directly."""
    proceed: bool
    action_type: str | None = None
    targets: list[dict] | None = None
    response: BaseAssistantResponse | None = None


class AgenticOps:
    def __init__(self, ctx) -> None:
        self.ctx = ctx
        # Components needed to build the SafeActionWorkflow for target resolution.
        self._prompt_assembler = PromptAssembler(settings=ctx.settings)
        self._output_validator = StructuredOutputValidator(llm_service=ctx.llm_service)
        self._confidence_scorer = ConfidenceScorer()

    # ------------------------------- helpers ------------------------------- #

    @staticmethod
    def fact(answer: str, summary: str = "") -> FactAnswerResponse:
        return FactAnswerResponse(
            summary=summary, answer=answer, confidence=ConfidenceLevel.NOT_APPLICABLE,
        )

    def make_safe_action_workflow(self, effective_model: str) -> SafeActionWorkflow:
        ctx = self.ctx
        return SafeActionWorkflow(
            action_service=ctx.action_service,
            task_service=ctx.task_service,
            rbac=ctx.rbac,
            session_store=ctx.session_store,
            token_ttl_seconds=ctx.settings.action_token_ttl_seconds,
            llm_service=ctx.llm_service,
            prompt_assembler=self._prompt_assembler,
            output_validator=self._output_validator,
            confidence_scorer=self._confidence_scorer,
            model=effective_model,
        )

    def proposal_prompt(self, action_type: str, targets: list[dict], total_runs: int = 0) -> str:
        """Pure proposal copy (no persistence). Used by both engines."""
        spec = agentic_actions.get(action_type)
        n_runs = len(targets)
        n_tasks = sum(len(t["task_ids"]) for t in targets)
        cap_note = f" (first {n_runs} of {total_runs})" if total_runs > n_runs else ""
        prompt = (
            f"I can {spec.proposal_phrase} — {n_tasks} task(s) across {n_runs} run(s){cap_note}. "
            "Want me to proceed? (yes / no)"
        )
        if spec.caution:
            prompt = f"{spec.caution}\n\n{prompt}"
        return prompt

    def pending_reminder(self, action_type: str, targets: list[dict]) -> str:
        """One-line note re-surfaced after an unrelated/clarifying turn with a live proposal."""
        spec = agentic_actions.get(action_type)
        label = spec.short_label if spec else action_type.replace("_", " ")
        return f"*(The {label} I proposed is still pending — yes / no?)*"

    def make_pending(self, session_id: str, action_type: str, targets: list[dict], total_runs: int = 0) -> PendingAction:
        spec = agentic_actions.get(action_type)
        required = self.ctx.rbac.get_required_permission(action_type) or "can_edit_dag_run"
        n_runs = len(targets)
        n_tasks = sum(len(t["task_ids"]) for t in targets)
        return PendingAction(
            action_type=action_type,
            targets=targets,
            total_runs=total_runs,
            label=f"{spec.short_label} {n_tasks} failed task(s) across {n_runs} run(s)",
            proposing_session=session_id,
            requires_permission=required,
        )

    # --------------------------- target resolution ------------------------- #

    async def build_retry_targets(self, response: BaseAssistantResponse) -> tuple[list[dict], int]:
        """Exact {dag_id, run_id, task_ids} retry targets from a response. Prefers an
        investigation's structured ``action_targets``; else resolves failed tasks per
        nl_query ``query_rows`` (dag_id, run_id). Capped at 5 runs.

        Returns (targets, total_eligible) where total_eligible is the full count of
        runs with failed tasks before the cap — use it to surface "(first 5 of N)"."""
        action_targets = getattr(response, "action_targets", None)
        if action_targets:
            eligible = [t for t in action_targets if t.get("run_id") and t.get("task_ids")]
            return eligible[:5], len(eligible)

        query_rows = getattr(response, "query_rows", None)
        if not query_rows:
            return [], 0

        seen: set[tuple[str, str]] = set()
        targets: list[dict] = []
        total_eligible = 0
        for r in query_rows:
            dag_id = r.get("dag_id")
            run_id = r.get("run_id")
            if not dag_id or not run_id:
                continue
            key = (dag_id, run_id)
            if key in seen:
                continue
            seen.add(key)
            try:
                failed = await self.ctx.task_service.get_failed_tasks(dag_id, run_id)
            except Exception as exc:
                log.warning("[agentic] could not resolve failed tasks for %s/%s: %s",
                            dag_id, run_id, exc)
                continue
            task_ids = [t.task_id for t in failed]
            if task_ids:
                total_eligible += 1
                if len(targets) < 5:
                    targets.append({"dag_id": dag_id, "run_id": run_id, "task_ids": task_ids})
        return targets, total_eligible

    async def resolve_safe_action(
        self,
        request: ChatRequest,
        page_context: PageContext,
        history: list[dict],
        user_permissions: list[str],
        effective_model: str,
    ) -> SafeActionResolution:
        """Resolve an explicit action request into a proposal or a terminal response."""
        wf = self.make_safe_action_workflow(effective_model)
        resolved = wf.resolve_action(request.message, page_context, history)
        if isinstance(resolved, PartialResponse):
            return SafeActionResolution(proceed=False, response=resolved)
        action_type, dag_id, run_id = resolved

        spec = agentic_actions.get(action_type)
        if spec is None:
            # Not an agentic action (e.g. trigger_dag) → legacy dry-run/token flow.
            legacy = await wf.execute(
                request.message, page_context, request.session_id, history,
                user_permissions=user_permissions,
            )
            return SafeActionResolution(proceed=False, response=legacy)

        # RBAC before any data fetch — approval does not bypass the permission check.
        required = self.ctx.rbac.get_required_permission(action_type) or "can_edit_dag_run"
        if not self.ctx.rbac.can_perform_action(action_type, user_permissions):
            return SafeActionResolution(proceed=False, response=PermissionDeniedResponse(
                summary="Permission denied",
                answer=(
                    f"You don't have permission to {action_type.replace('_', ' ')} "
                    f"(requires '{required}'). Ask an operator with that role."
                ),
                required_permission=required,
                user_roles=user_permissions,
            ))

        task_ids = await wf.failed_task_ids(dag_id, run_id)
        if not task_ids:
            return SafeActionResolution(proceed=False, response=self.fact(
                f"There are no failed tasks to {spec.short_label} on {dag_id} (run {run_id})."
            ))

        targets = [{"dag_id": dag_id, "run_id": run_id, "task_ids": task_ids}]
        return SafeActionResolution(proceed=True, action_type=action_type, targets=targets)

    def propose_permission_note(self, action_type: str, user_permissions: list[str]) -> str | None:
        """If the proposing user lacks the permission, return a 'who can' note; else None."""
        if self.ctx.rbac.can_perform_action(action_type, user_permissions):
            return None
        required = self.ctx.rbac.get_required_permission(action_type) or "can_edit_dag_run"
        return (
            f"These failed runs can be acted on, but you don't have permission "
            f"(requires '{required}'). Ask an operator with that role."
        )

    def actions_disabled_note(self) -> str:
        """Note appended to auto-proposals when `enable_actions=False`."""
        return "These failed runs can be acted on, but actions are disabled in this environment."

    # ----------------------------- execution ------------------------------- #

    async def run_action(
        self, pending: PendingAction, session_id: str, user_id: str, user_permissions: list[str]
    ) -> BaseAssistantResponse:
        """Execute an approved action: RBAC re-check, allow-list guard, run via the
        registry executor, cache + immediately validate, and launch the poller."""
        ctx = self.ctx
        if not ctx.settings.enable_actions:
            ctx.session_store.set(session_id, "last_action_audit", {
                "outcome": "denied",
                "pending_action_id": pending.id,
                "action_type": pending.action_type,
            })
            return self.fact("Actions are disabled in this environment — no changes were made.")
        if not ctx.rbac.can_perform_action(pending.action_type, user_permissions):
            required = ctx.rbac.get_required_permission(pending.action_type) or "unknown"
            ctx.session_store.set(session_id, "last_action_audit", {
                "outcome": "denied",
                "pending_action_id": pending.id,
                "action_type": pending.action_type,
            })
            return PermissionDeniedResponse(
                summary="Permission denied",
                answer=(
                    f"You don't have permission to {pending.action_type.replace('_', ' ')}. "
                    f"Required: {required}."
                ),
                required_permission=required,
                user_roles=user_permissions,
            )

        spec = agentic_actions.get(pending.action_type)
        if spec is None:
            ctx.session_store.set(session_id, "last_action_audit", {
                "outcome": "noop",
                "pending_action_id": pending.id,
                "action_type": pending.action_type,
            })
            return self.fact(f"The action '{pending.action_type}' isn't supported yet.")
        executor = getattr(ctx.action_service, spec.executor)

        # S1: Re-validate targets at execution time — only act on still-failed tasks.
        live_targets = await self._filter_live_failed_targets(ctx.task_service, pending.targets)
        if live_targets is not None and not live_targets:
            ctx.session_store.set(session_id, "last_action_audit", {
                "outcome": "noop",
                "pending_action_id": pending.id,
                "action_type": pending.action_type,
            })
            return self.fact(
                "All proposed tasks are already resolved — nothing to do.",
                summary="Action executed",
            )
        targets_to_run = live_targets if live_targets is not None else pending.targets

        triggered_targets: list[dict] = []
        failures: list[str] = []
        for tgt in targets_to_run:
            dag_id = tgt.get("dag_id")
            run_id = tgt.get("run_id")
            task_ids = tgt.get("task_ids") or []
            if not dag_id or not run_id or not task_ids:
                continue
            try:
                # Extra per-target fields beyond the base (dag_id, run_id, task_ids) signature
                # — currently only apply_fix_and_retry's original_snippet/replacement_snippet —
                # get forwarded as kwargs so ActionService executors can stay a plain registry
                # of (dag_id, run_id, task_ids, **extra) callables.
                extra_kwargs = {
                    k: v for k, v in tgt.items() if k not in ("dag_id", "run_id", "task_ids")
                }
                await executor(dag_id, run_id, task_ids, **extra_kwargs)
                triggered_targets.append({"dag_id": dag_id, "run_id": run_id, "task_ids": list(task_ids)})
            except Exception as exc:
                log.error("[agentic] %s failed for %s/%s: %s", spec.action_type, dag_id, run_id, exc)
                failures.append(f"{dag_id}: {exc}")

        triggered = list(dict.fromkeys(t["dag_id"] for t in triggered_targets))
        n_triggered_runs = len(triggered_targets)
        cap_note = (
            f" (first {n_triggered_runs} of {pending.total_runs} runs)"
            if pending.total_runs > n_triggered_runs else ""
        )
        if triggered and not failures:
            outcome = "executed"
            answer = f"{spec.gerund}… ✅ Triggered {spec.short_label} on {', '.join(triggered)}{cap_note}."
        elif triggered and failures:
            outcome = "partial"
            answer = (
                f"Triggered {spec.short_label} on {', '.join(triggered)}{cap_note}. "
                f"Could not {spec.short_label}: {'; '.join(failures)}."
            )
        elif failures:
            # Nothing was actually triggered — don't invite a "did it work?" follow-up or
            # spawn a poller (there's nothing to poll), and don't overwrite
            # last_executed_action with an empty target list, which previously made the
            # next "did it work?" return a contentless "Outcome: " with nothing after it.
            ctx.session_store.set(session_id, "last_action_audit", {
                "outcome": "failed",
                "pending_action_id": pending.id,
                "action_type": pending.action_type,
            })
            return self.fact(
                f"Couldn't trigger the {spec.short_label}: {'; '.join(failures)}.",
                summary="Action failed",
            )
        else:
            ctx.session_store.set(session_id, "last_action_audit", {
                "outcome": "noop",
                "pending_action_id": pending.id,
                "action_type": pending.action_type,
            })
            return self.fact(
                f"There was nothing to {spec.short_label} — no failed tasks resolved for the proposed action.",
                summary="Action executed",
            )

        ctx.session_store.set(session_id, "last_action_audit", {
            "outcome": outcome,
            "pending_action_id": pending.id,
            "action_type": pending.action_type,
        })
        ctx.session_store.set(session_id, "last_executed_action", {
            "action_type": pending.action_type,
            "targets": triggered_targets,
            "executed_at": time.time(),
            "user_id": user_id,
        })

        try:
            result = await action_validator.validate_retry_targets(ctx.task_service, triggered_targets)
            note = result.trigger_note()
            if note:
                answer += f"\n\n{note}."
        except Exception as exc:
            log.warning("[agentic] immediate validation failed: %s", exc)
        answer += "\n\nI'll confirm the outcome — ask \"did it work?\" in a moment, or I can check now."

        stream_session = self._spawn_poller(session_id, user_id, triggered_targets)
        resp = self.fact(answer, summary="Action executed")
        resp.action_stream_session = stream_session
        return resp

    async def _filter_live_failed_targets(
        self, task_service, targets: list[dict]
    ) -> list[dict] | None:
        """S1: Return targets filtered to only tasks still in a failed state.

        - Tasks confirmed succeeded/in-progress are dropped.
        - Tasks not found in the live instances list are kept conservatively.
        - Targets whose run is gone (get_task_instances raises) are skipped entirely.
        Returns None on unexpected error (caller falls back to original targets)."""
        _FAILED = {TaskInstanceState.FAILED, TaskInstanceState.UPSTREAM_FAILED}
        try:
            live: list[dict] = []
            for tgt in targets:
                dag_id = tgt.get("dag_id")
                run_id = tgt.get("run_id")
                task_ids = list(tgt.get("task_ids") or [])
                if not dag_id or not run_id or not task_ids:
                    continue
                try:
                    tis = await task_service.get_task_instances(dag_id, run_id)
                except Exception:
                    # Run gone — skip this target (noop, not an executor failure)
                    log.debug("[agentic] S1: run %s/%s gone, skipping", dag_id, run_id)
                    continue
                by_id = {ti.task_id: ti for ti in tis}
                still_needed: list[str] = []
                for tid in task_ids:
                    ti = by_id.get(tid)
                    if ti is None:
                        # Task not found in live instances — keep conservatively
                        still_needed.append(tid)
                    elif ti.state in _FAILED:
                        still_needed.append(tid)
                    # else: confirmed succeeded/in-progress → drop
                if still_needed:
                    # Preserve any extra fields (e.g. apply_fix_and_retry's snippet data) —
                    # only task_ids is actually recomputed here.
                    live.append({**tgt, "dag_id": dag_id, "run_id": run_id, "task_ids": still_needed})
            return live
        except Exception as exc:
            log.warning("[agentic] S1 pre-execution re-validation error, proceeding with original targets: %s", exc)
            return None

    def _spawn_poller(self, session_id: str, user_id: str, targets: list[dict]) -> str | None:
        hub = getattr(self.ctx, "action_progress_hub", None)
        if hub is None:
            return None
        coro = action_poller.poll_action(
            task_service=self.ctx.task_service,
            dag_run_service=self.ctx.dag_run_service,
            session_store=self.ctx.session_store,
            hub=hub,
            session_id=session_id,
            targets=targets,
            interval=self.ctx.settings.agentic_poll_interval_seconds,
            max_attempts=self.ctx.settings.agentic_poll_max_attempts,
        )
        try:
            task = asyncio.create_task(coro)
        except RuntimeError:
            coro.close()
            return None
        # Open the channel only after the task is scheduled — prevents a
        # publisher-less channel when create_task raises above.
        hub.start(session_id, user_id)
        tasks = getattr(self.ctx, "background_tasks", None)
        if tasks is not None:
            tasks.add(task)
            task.add_done_callback(tasks.discard)
        return session_id

    # ------------------------------ followup ------------------------------- #

    async def followup(self, request: ChatRequest, user_id: str = "") -> BaseAssistantResponse:
        ctx = self.ctx
        last = ctx.session_store.get(request.session_id, "last_executed_action")
        if not last:
            return self.fact(
                "I don't have a recent action to check on. Ask me to investigate a failed "
                "run and I can retry it, then I'll be able to report how it went."
            )
        owner = last.get("user_id", "")
        if owner and user_id and owner != user_id:
            return self.fact(
                "I don't have a recent action to check on. Ask me to investigate a failed "
                "run and I can retry it, then I'll be able to report how it went."
            )
        targets = last.get("targets", [])
        action_label = (last.get("action_type") or "action").replace("_", " ")

        cached = ctx.session_store.get(request.session_id, action_poller.OUTCOME_KEY)
        if cached and cached.get("resolved") and cached.get("summary"):
            return self.fact(
                f"Outcome of the {action_label} you approved:\n\n{cached['summary']}",
                summary="Action outcome",
            )

        report = await action_validator.summarize_followup(
            ctx.task_service, ctx.dag_run_service, targets
        )
        return self.fact(
            f"Outcome of the {action_label} you approved:\n\n{report}",
            summary="Action outcome",
        )
