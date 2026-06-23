from __future__ import annotations

import asyncio
import logging
import time

from aria_plugin.context import AppContext

log = logging.getLogger("assistant.dispatcher")
from aria_plugin.models.actions import PendingAction
from aria_plugin.models.audit import AuditRecord
from aria_plugin.models.requests import ChatRequest, PageContext
from aria_plugin.models.responses import (
    BaseAssistantResponse, ConfidenceLevel, DebugMetadata, FactAnswerResponse,
    PartialResponse, PermissionDeniedResponse,
)
from aria_plugin.orchestration import action_poller, action_validator, agentic_actions
from aria_plugin.orchestration.confidence_scorer import ConfidenceScorer
from aria_plugin.orchestration.confirmation_detector import classify_confirmation
from aria_plugin.orchestration.context_resolver import ContextResolver
from aria_plugin.orchestration.intent_router import IntentRouter
from aria_plugin.orchestration.output_validator import StructuredOutputValidator
from aria_plugin.orchestration.prompt_assembler import PromptAssembler
from aria_plugin.orchestration.workflows.analytics import AnalyticsWorkflow
from aria_plugin.orchestration.workflows.fact_lookup import FactLookupWorkflow
from aria_plugin.orchestration.workflows.general_chat import GeneralChatWorkflow
from aria_plugin.orchestration.workflows.knowledge_qa import KnowledgeQAWorkflow
from aria_plugin.orchestration.workflows.log_analysis import LogAnalysisWorkflow
from aria_plugin.orchestration.workflows.nl_query import NLQueryWorkflow
from aria_plugin.orchestration.workflows.recommendation import RecommendationWorkflow
from aria_plugin.orchestration.workflows.run_investigation import RunInvestigationWorkflow
from aria_plugin.orchestration.workflows.safe_action import SafeActionWorkflow
from aria_plugin.orchestration.response_evaluator import should_escalate_to_investigation


class WorkflowDispatcher:
    def __init__(self, ctx: AppContext) -> None:
        self._ctx = ctx
        self._intent_router = IntentRouter(settings=ctx.settings, llm_service=ctx.llm_service)
        self._context_resolver = ContextResolver()
        self._prompt_assembler = PromptAssembler(settings=ctx.settings)
        self._output_validator = StructuredOutputValidator(llm_service=ctx.llm_service)
        self._confidence_scorer = ConfidenceScorer()

    async def dispatch(
        self,
        request: ChatRequest,
        user_id: str = "unknown",
        user_permissions: list[str] | None = None,
    ) -> BaseAssistantResponse:
        start = time.monotonic()
        history = self._ctx.session_store.get_history(request.session_id)
        log.debug("[dispatcher] session=%s history_length=%d", request.session_id, len(history))

        # Agentic pre-routing interceptor: if an action is parked awaiting approval,
        # the next turn is interpreted as a confirmation BEFORE normal intent routing.
        if self._ctx.settings.agentic_actions_enabled:
            intercepted = await self._intercept_pending_action(request, user_id, user_permissions or [])
            if intercepted is not None:
                response, executed_type = intercepted
                return await self._finalize(
                    request, response, user_id, start,
                    intent="agentic_approval",
                    routing_source="confirmation_detector",
                    routing_confidence=1.0,
                    action_executed=executed_type is not None,
                    action_type=executed_type,
                )

        resolved = self._context_resolver.resolve(None, request.message)
        enriched = PageContext(
            page_type=resolved.page_type,
            dag_id=resolved.dag_id,
            dag_run_id=resolved.dag_run_id,
            task_id=resolved.task_id,
            try_number=resolved.try_number,
            map_index=resolved.map_index,
        )
        if resolved.dag_id:
            log.info(
                "[dispatcher] entity_extraction dag_id=%r extracted from message",
                resolved.dag_id,
            )

        effective_model = request.model or self._ctx.llm_service._effective_default_model()
        routing = await self._intent_router.classify(
            request.message,
            enriched.model_dump(),
            model=effective_model,
            history=history,
        )
        log.info(
            "[dispatcher] intent=%s routing_source=%s confidence=%.2f session=%s",
            routing.intent, routing.routing_source, routing.confidence, request.session_id,
        )

        workflow_intent = routing.intent
        # action_followup ("did it work?") re-queries the last executed action's state.
        # Only active with the feature flag; otherwise treat as a normal data query.
        if routing.intent == "action_followup":
            if self._ctx.settings.agentic_actions_enabled:
                response = await self._handle_action_followup(request)
                return await self._finalize(
                    request, response, user_id, start,
                    intent="action_followup",
                    routing_source=routing.routing_source,
                    routing_confidence=routing.confidence,
                    page_context=enriched,
                )
            workflow_intent = "nl_query"

        # safe_action: when agentic actions are on, an explicit action request goes
        # through the conversational propose → approve → execute → poll machine instead
        # of the legacy dry-run/confirmation-token path.
        if routing.intent == "safe_action" and self._ctx.settings.agentic_actions_enabled:
            response, proposed = await self._propose_safe_action(
                request, enriched, history, user_permissions or [], effective_model
            )
            return await self._finalize(
                request, response, user_id, start,
                intent="safe_action",
                routing_source=routing.routing_source,
                routing_confidence=routing.confidence,
                page_context=enriched,
                action_recommended=proposed,
            )

        response = await self._run_workflow(workflow_intent, request, enriched, history, user_permissions or [], effective_model)

        # Evaluator: catch investigation questions that slipped through to data workflows
        # and received only metadata. Escalate to run_investigation as a fallback.
        if should_escalate_to_investigation(routing.intent, request.message, response.answer):
            log.info(
                "[dispatcher] evaluator triggered escalation: intent=%s had no diagnostic content, "
                "retrying as run_investigation", routing.intent,
            )
            # Extract (dag_id, run_id) pairs from structured nl_query rows so
            # run_investigation uses the exact runs already found, not re-derived text.
            dag_run_pairs: list[tuple[str, str | None]] | None = None
            query_rows = getattr(response, "query_rows", None)
            if query_rows:
                seen_dids: set[str] = set()
                pairs: list[tuple[str, str | None]] = []
                for r in query_rows:
                    did = r.get("dag_id")
                    if did and did not in seen_dids:
                        pairs.append((did, r.get("run_id") or None))
                        seen_dids.add(did)
                dag_run_pairs = pairs or None

            history_with_nl = history + [{"user": request.message, "assistant": response.answer[:600]}]
            escalated = await self._run_workflow(
                "run_investigation", request, enriched, history_with_nl, user_permissions or [], effective_model,
                dag_run_pairs=dag_run_pairs,
            )
            if not isinstance(escalated, PartialResponse):
                response = escalated

        # Auto-proposal: if the response surfaced failed runs and the user can remediate,
        # park a PendingAction and append the approval prompt (feature-flagged).
        action_proposed = False
        if self._ctx.settings.agentic_actions_enabled:
            action_proposed = await self._maybe_propose_action(
                request, response, user_permissions or []
            )

        return await self._finalize(
            request, response, user_id, start,
            intent=routing.intent,
            routing_source=routing.routing_source,
            routing_confidence=routing.confidence,
            page_context=enriched,
            action_recommended=action_proposed,
        )

    async def _finalize(
        self,
        request: ChatRequest,
        response: BaseAssistantResponse,
        user_id: str,
        start: float,
        intent: str,
        routing_source: str,
        routing_confidence: float,
        page_context: PageContext | None = None,
        action_recommended: bool = False,
        action_executed: bool = False,
        action_type: str | None = None,
    ) -> BaseAssistantResponse:
        elapsed_ms = (time.monotonic() - start) * 1000
        log.info(
            "[dispatcher] done intent=%s routing_source=%s latency=%.0fms response_type=%s",
            intent, routing_source, elapsed_ms, response.response_type,
        )

        if self._ctx.settings.dev_mode:
            response.debug_metadata = DebugMetadata(
                intent=intent,
                routing_source=routing_source,
                routing_confidence=routing_confidence,
                latency_ms=elapsed_ms,
            )

        # Store the answer (richer — contains entity names like dag_ids) falling back to
        # summary. Truncate so history doesn't bloat context for long list responses.
        history_text = (response.answer or response.summary)[:600]
        self._ctx.session_store.append_exchange(
            request.session_id,
            {"user": request.message, "assistant": history_text},
        )

        pc = page_context
        record = AuditRecord(
            session_id=request.session_id,
            user_id=user_id,
            page_type=pc.page_type if pc else "",
            dag_id=pc.dag_id if pc else None,
            dag_run_id=pc.dag_run_id if pc else None,
            task_id=pc.task_id if pc else None,
            intent=intent,
            confidence=str(response.confidence),
            routing_source=routing_source,
            routing_confidence=routing_confidence,
            latency_ms=elapsed_ms,
            action_recommended=action_recommended,
            action_executed=action_executed,
            action_type=action_type,
        )
        await self._ctx.audit_service.log_request(record)

        return response

    async def _run_workflow(
        self,
        intent: str,
        request: ChatRequest,
        page_context: PageContext,
        history: list[dict],
        user_permissions: list[str],
        effective_model: str = "",
        dag_run_pairs: list[tuple[str, str | None]] | None = None,
    ) -> BaseAssistantResponse:
        ctx = self._ctx
        pc = page_context
        msg = request.message
        sid = request.session_id
        hist = history
        wf_args = dict(
            llm_service=ctx.llm_service,
            prompt_assembler=self._prompt_assembler,
            output_validator=self._output_validator,
            confidence_scorer=self._confidence_scorer,
            model=effective_model,
        )

        if intent == "general_chat":
            wf = GeneralChatWorkflow(**wf_args)
            return await wf.execute(msg, pc, sid, hist)

        if intent == "run_investigation":
            wf = RunInvestigationWorkflow(
                dag_run_service=ctx.dag_run_service,
                task_service=ctx.task_service,
                log_service=ctx.log_service,
                **wf_args,
            )
            return await wf.execute(msg, pc, sid, hist, dag_run_pairs=dag_run_pairs)

        if intent == "log_analysis":
            wf = LogAnalysisWorkflow(log_service=ctx.log_service, **wf_args)
            return await wf.execute(msg, pc, sid, hist)

        if intent == "cross_run_analytics":
            wf = AnalyticsWorkflow(analytics_service=ctx.analytics_service, **wf_args)
            return await wf.execute(msg, pc, sid, hist)

        if intent == "recommendation":
            wf = RecommendationWorkflow(
                dag_run_service=ctx.dag_run_service,
                task_service=ctx.task_service,
                airflow_adapter=ctx.airflow_adapter,
                **wf_args,
            )
            return await wf.execute(msg, pc, sid, hist)

        if intent == "nl_query":
            wf = NLQueryWorkflow(
                airflow_adapter=ctx.airflow_adapter,
                **wf_args,
            )
            return await wf.execute(msg, pc, sid, hist)

        if intent == "knowledge_qa":
            wf = KnowledgeQAWorkflow(knowledge_service=ctx.knowledge_service, **wf_args)
            return await wf.execute(msg, pc, sid, hist)

        if intent == "safe_action":
            wf = self._make_safe_action_workflow(effective_model)
            return await wf.execute(msg, pc, sid, hist, user_permissions=user_permissions)

        wf = FactLookupWorkflow(
            dag_service=ctx.dag_service,
            dag_run_service=ctx.dag_run_service,
            **wf_args,
        )
        return await wf.execute(msg, pc, sid, hist)

    # ------------------------------------------------------------------ #
    # Agentic approval workflow (flag-gated). Allow-listed action types live in
    # orchestration/agentic_actions.REGISTRY.                                    #
    # ------------------------------------------------------------------ #

    async def _intercept_pending_action(
        self, request: ChatRequest, user_id: str, user_permissions: list[str]
    ) -> tuple[BaseAssistantResponse, str | None] | None:
        """Handle the turn after a proposal. Returns (response, executed_action_type)
        when a pending action was present (executed_action_type is None unless an action
        actually ran), or None to fall through to normal routing."""
        store = self._ctx.session_store
        raw = store.get_pending_action(request.session_id)
        if not raw:
            return None

        decision = classify_confirmation(request.message)
        log.info(
            "[dispatcher] pending action present, confirmation=%s session=%s",
            decision, request.session_id,
        )

        if decision == "reject":
            store.clear_pending_action(request.session_id)
            return self._fact("Okay, I won't make any changes."), None

        if decision == "approve":
            # Single-consume: clear before executing so a duplicate "yes" can't re-fire.
            store.clear_pending_action(request.session_id)
            pending = PendingAction.model_validate(raw)
            resp = await self._execute_pending(pending, request.session_id, user_id, user_permissions)
            return resp, pending.action_type

        # Unrelated → drop the proposal and continue to normal routing.
        store.clear_pending_action(request.session_id)
        return None

    async def _execute_pending(
        self, pending: PendingAction, session_id: str, user_id: str, user_permissions: list[str]
    ) -> BaseAssistantResponse:
        # RBAC is re-enforced at execution — the approval turn is necessary, not sufficient.
        if not self._ctx.rbac.can_perform_action(pending.action_type, user_permissions):
            required = self._ctx.rbac.get_required_permission(pending.action_type) or "unknown"
            return PermissionDeniedResponse(
                summary="Permission denied",
                answer=(
                    f"You don't have permission to {pending.action_type.replace('_', ' ')}. "
                    f"Required: {required}."
                ),
                required_permission=required,
                user_roles=user_permissions,
            )

        # Allow-list guard (defense in depth — only registry actions can execute).
        spec = agentic_actions.get(pending.action_type)
        if spec is None:
            return self._fact(f"The action '{pending.action_type}' isn't supported yet.")
        executor = getattr(self._ctx.action_service, spec.executor)

        triggered_targets: list[dict] = []
        failures: list[str] = []
        for tgt in pending.targets:
            dag_id = tgt.get("dag_id")
            run_id = tgt.get("run_id")
            task_ids = tgt.get("task_ids") or []
            if not dag_id or not run_id or not task_ids:
                continue
            try:
                await executor(dag_id, run_id, task_ids)
                triggered_targets.append({"dag_id": dag_id, "run_id": run_id, "task_ids": list(task_ids)})
            except Exception as exc:
                log.error("[dispatcher] %s failed for %s/%s: %s", spec.action_type, dag_id, run_id, exc)
                failures.append(f"{dag_id}: {exc}")

        triggered = [t["dag_id"] for t in triggered_targets]
        if triggered and not failures:
            answer = f"{spec.gerund}… ✅ Triggered {spec.short_label} on {', '.join(triggered)}."
        elif triggered and failures:
            answer = (
                f"Triggered {spec.short_label} on {', '.join(triggered)}. "
                f"Could not {spec.short_label}: {'; '.join(failures)}."
            )
        elif failures:
            answer = f"Couldn't trigger the {spec.short_label}: {'; '.join(failures)}."
        else:
            return self._fact(
                f"There was nothing to {spec.short_label} — no failed tasks resolved for the proposed action.",
                summary="Action executed",
            )

        # Remember the executed action so a later "did it work?" can re-query its state.
        self._ctx.session_store.set(
            session_id,
            "last_executed_action",
            {
                "action_type": pending.action_type,
                "targets": triggered_targets,
                "executed_at": time.time(),
            },
        )

        # Immediate, bounded validation — report only positive movement (a task that
        # hasn't propagated yet is not reported as a failure; the followup is honest).
        try:
            result = await action_validator.validate_retry_targets(
                self._ctx.task_service, triggered_targets
            )
            note = result.trigger_note()
            if note:
                answer += f"\n\n{note}."
        except Exception as exc:
            log.warning("[dispatcher] immediate validation failed: %s", exc)
        answer += "\n\nI'll confirm the outcome — ask \"did it work?\" in a moment, or I can check now."

        # Spawn a bounded background poller that tracks the outcome and streams progress
        # over the action_progress hub (consumed by GET /chat/actions/stream).
        stream_session = self._spawn_action_poller(session_id, user_id, triggered_targets)

        resp = self._fact(answer, summary="Action executed")
        resp.action_stream_session = stream_session
        return resp

    def _spawn_action_poller(
        self, session_id: str, user_id: str, targets: list[dict]
    ) -> str | None:
        """Open a progress channel and launch the background poller. Returns the
        session_id the client should subscribe to, or None if streaming is unavailable."""
        hub = getattr(self._ctx, "action_progress_hub", None)
        if hub is None:
            return None
        hub.start(session_id, user_id)
        coro = action_poller.poll_action(
            task_service=self._ctx.task_service,
            dag_run_service=self._ctx.dag_run_service,
            session_store=self._ctx.session_store,
            hub=hub,
            session_id=session_id,
            targets=targets,
            interval=self._ctx.settings.agentic_poll_interval_seconds,
            max_attempts=self._ctx.settings.agentic_poll_max_attempts,
        )
        try:
            task = asyncio.create_task(coro)
        except RuntimeError:
            # No running loop (shouldn't happen under the ASGI server) — skip streaming.
            coro.close()
            return None
        tasks = getattr(self._ctx, "background_tasks", None)
        if tasks is not None:
            tasks.add(task)
            task.add_done_callback(tasks.discard)
        return session_id

    async def _handle_action_followup(self, request: ChatRequest) -> BaseAssistantResponse:
        last = self._ctx.session_store.get(request.session_id, "last_executed_action")
        if not last:
            return self._fact(
                "I don't have a recent action to check on. Ask me to investigate a failed "
                "run and I can retry it, then I'll be able to report how it went."
            )
        targets = last.get("targets", [])
        action_label = (last.get("action_type") or "action").replace("_", " ")

        # Prefer the background poller's resolved snapshot if it has settled — it
        # reflects the terminal state, whereas a fresh live query may race the poll.
        cached = self._ctx.session_store.get(request.session_id, action_poller.OUTCOME_KEY)
        if cached and cached.get("resolved") and cached.get("summary"):
            return self._fact(
                f"Outcome of the {action_label} you approved:\n\n{cached['summary']}",
                summary="Action outcome",
            )

        report = await action_validator.summarize_followup(
            self._ctx.task_service, self._ctx.dag_run_service, targets
        )
        return self._fact(
            f"Outcome of the {action_label} you approved:\n\n{report}",
            summary="Action outcome",
        )

    async def _maybe_propose_action(
        self,
        request: ChatRequest,
        response: BaseAssistantResponse,
        user_permissions: list[str],
    ) -> bool:
        """Park a retry_failed PendingAction when the response surfaced failed runs.
        Returns True if a proposal was stored. Mutates response.answer in place."""
        targets = await self._build_retry_targets(response)
        if not targets:
            return False

        action_type = "retry_failed"
        required = self._ctx.rbac.get_required_permission(action_type) or "can_edit_dag_run"
        if not self._ctx.rbac.can_perform_action(action_type, user_permissions):
            response.answer = (
                f"{response.answer}\n\nThese failed runs can be retried, but you don't have "
                f"permission to do so (requires '{required}'). Ask an operator with that role."
            )
            return False

        prompt = self._store_proposal(request.session_id, action_type, targets)
        response.answer = f"{response.answer}\n\n{prompt}"
        return True

    def _store_proposal(self, session_id: str, action_type: str, targets: list[dict]) -> str:
        """Park a PendingAction for an allow-listed action and return the approval
        prompt (with any action-specific caution copy prepended)."""
        spec = agentic_actions.get(action_type)
        required = self._ctx.rbac.get_required_permission(action_type) or "can_edit_dag_run"
        n_runs = len(targets)
        n_tasks = sum(len(t["task_ids"]) for t in targets)
        pending = PendingAction(
            action_type=action_type,
            targets=targets,
            label=f"{spec.short_label} {n_tasks} failed task(s) across {n_runs} run(s)",
            proposing_session=session_id,
            requires_permission=required,
        )
        self._ctx.session_store.set_pending_action(
            session_id,
            pending.model_dump(),
            ttl_seconds=self._ctx.settings.action_token_ttl_seconds,
        )
        prompt = (
            f"I can {spec.proposal_phrase} — {n_tasks} task(s) across {n_runs} run(s). "
            "Want me to proceed? (yes / no)"
        )
        if spec.caution:
            prompt = f"{spec.caution}\n\n{prompt}"
        log.info(
            "[dispatcher] parked pending %s targets=%d session=%s",
            action_type, n_runs, session_id,
        )
        return prompt

    def _make_safe_action_workflow(self, effective_model: str) -> SafeActionWorkflow:
        ctx = self._ctx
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

    async def _propose_safe_action(
        self,
        request: ChatRequest,
        page_context: PageContext,
        history: list[dict],
        user_permissions: list[str],
        effective_model: str,
    ) -> tuple[BaseAssistantResponse, bool]:
        """Turn an explicit action request into an agentic proposal (yes/no approval).
        Returns (response, proposed). Falls back to the legacy confirmation-token path
        for non-allow-listed actions (e.g. trigger_dag)."""
        wf = self._make_safe_action_workflow(effective_model)
        resolved = wf.resolve_action(request.message, page_context, history)
        if isinstance(resolved, PartialResponse):
            return resolved, False
        action_type, dag_id, run_id = resolved

        spec = agentic_actions.get(action_type)
        if spec is None:
            # Not an agentic action (e.g. trigger_dag) → legacy dry-run/token flow.
            legacy = await wf.execute(
                request.message, page_context, request.session_id, history,
                user_permissions=user_permissions,
            )
            return legacy, False

        # RBAC before any data fetch — approval does not bypass the permission check.
        required = self._ctx.rbac.get_required_permission(action_type) or "can_edit_dag_run"
        if not self._ctx.rbac.can_perform_action(action_type, user_permissions):
            return PermissionDeniedResponse(
                summary="Permission denied",
                answer=(
                    f"You don't have permission to {action_type.replace('_', ' ')} "
                    f"(requires '{required}'). Ask an operator with that role."
                ),
                required_permission=required,
                user_roles=user_permissions,
            ), False

        task_ids = await wf.failed_task_ids(dag_id, run_id)
        if not task_ids:
            return self._fact(
                f"There are no failed tasks to {spec.short_label} on {dag_id} (run {run_id})."
            ), False

        targets = [{"dag_id": dag_id, "run_id": run_id, "task_ids": task_ids}]
        prompt = self._store_proposal(request.session_id, action_type, targets)
        return self._fact(prompt, summary="Action proposed"), True

    async def _build_retry_targets(
        self, response: BaseAssistantResponse
    ) -> list[dict]:
        """Resolve exact {dag_id, run_id, task_ids} retry targets from a response.

        Prefers an investigation's structured ``action_targets`` (already carries
        task_ids). Otherwise reuses the nl_query ``query_rows`` plumbing: for each
        distinct (dag_id, run_id) row, resolve the failed tasks via task_service so
        we never retry tasks we haven't confirmed failed. Capped at 5 runs."""
        # Investigation path — targets already resolved with task_ids.
        action_targets = getattr(response, "action_targets", None)
        if action_targets:
            return [t for t in action_targets if t.get("run_id") and t.get("task_ids")][:5]

        # nl_query path — resolve failed tasks per (dag_id, run_id) row.
        query_rows = getattr(response, "query_rows", None)
        if not query_rows:
            return []

        seen: set[tuple[str, str]] = set()
        targets: list[dict] = []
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
                failed = await self._ctx.task_service.get_failed_tasks(dag_id, run_id)
            except Exception as exc:
                log.warning("[dispatcher] could not resolve failed tasks for %s/%s: %s",
                            dag_id, run_id, exc)
                continue
            task_ids = [t.task_id for t in failed]
            if task_ids:
                targets.append({"dag_id": dag_id, "run_id": run_id, "task_ids": task_ids})
            if len(targets) >= 5:
                break
        return targets

    @staticmethod
    def _fact(answer: str, summary: str = "") -> FactAnswerResponse:
        return FactAnswerResponse(
            summary=summary,
            answer=answer,
            confidence=ConfidenceLevel.NOT_APPLICABLE,
        )
