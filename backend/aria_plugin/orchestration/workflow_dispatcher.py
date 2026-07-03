from __future__ import annotations

import logging
import time

from aria_plugin.context import AppContext

log = logging.getLogger("assistant.dispatcher")
from aria_plugin.models.actions import PendingAction
from aria_plugin.models.audit import AuditRecord
from aria_plugin.models.requests import ChatRequest, PageContext
from aria_plugin.models.responses import BaseAssistantResponse, DebugMetadata, PartialResponse
from aria_plugin.orchestration.agentic import build_engine
from aria_plugin.orchestration.confidence_scorer import ConfidenceScorer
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
from aria_plugin.orchestration.response_evaluator import should_escalate_to_investigation


class WorkflowDispatcher:
    def __init__(self, ctx: AppContext) -> None:
        self._ctx = ctx
        self._intent_router = IntentRouter(settings=ctx.settings, llm_service=ctx.llm_service)
        self._context_resolver = ContextResolver()
        self._prompt_assembler = PromptAssembler(settings=ctx.settings)
        self._output_validator = StructuredOutputValidator(llm_service=ctx.llm_service)
        self._confidence_scorer = ConfidenceScorer()
        # Shared agentic engine (carries cross-turn state). Reuse the one on the
        # AppContext when present so the LangGraph checkpointer survives across the
        # per-request dispatcher; build a builtin one otherwise (e.g. unit tests).
        self._agentic = getattr(ctx, "agentic_engine", None) or build_engine(ctx)

    async def dispatch(
        self,
        request: ChatRequest,
        user_id: str = "unknown",
        user_permissions: list[str] | None = None,
        allow_actions: bool = True,
    ) -> BaseAssistantResponse:
        start = time.monotonic()
        history = self._ctx.session_store.get_history(request.session_id)
        log.debug("[dispatcher] session=%s history_length=%d", request.session_id, len(history))

        # Agentic pre-routing interceptor: if an action is parked awaiting approval,
        # the next turn is interpreted as a confirmation BEFORE normal intent routing.
        # Skipped on GET endpoints (allow_actions=False) — GET must never execute mutations.
        if self._ctx.settings.agentic_actions_enabled and allow_actions:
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
                response = await self._handle_action_followup(request, user_id)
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
        # Skipped on GET (allow_actions=False) to avoid parking a PendingAction on a non-POST.
        if routing.intent == "safe_action" and self._ctx.settings.agentic_actions_enabled and allow_actions:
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
        # Skipped on GET (allow_actions=False) — GET must never write cross-turn state (C4).
        action_proposed = False
        if self._ctx.settings.agentic_actions_enabled and allow_actions:
            action_proposed = await self._maybe_propose_action(
                request, response, user_permissions or []
            )

        # C3: re-surface the still-pending proposal as a one-line reminder when this
        # clarifying turn didn't produce a new proposal (preserves the parked action).
        if not action_proposed and allow_actions and self._ctx.settings.agentic_actions_enabled:
            reminder = await self._agentic.get_pending_reminder(request.session_id)
            if reminder:
                response.answer = f"{response.answer}\n\n{reminder}"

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

        action_outcome: str | None = None
        pending_action_id: str | None = None
        if intent == "agentic_approval":
            audit_data = self._ctx.session_store.get(request.session_id, "last_action_audit")
            if audit_data:
                action_outcome = audit_data.get("outcome")
                pending_action_id = audit_data.get("pending_action_id")
                action_executed = action_outcome in {"executed", "partial"}
                action_type = action_type or audit_data.get("action_type")
        elif action_recommended:
            # L6: link the proposing-turn audit row to the same id that will appear on the
            # execution-turn row, enabling a full propose→approve→execute join.
            pending_action_id = self._ctx.session_store.get(request.session_id, "last_proposed_action_id")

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
            action_outcome=action_outcome,
            pending_action_id=pending_action_id,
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
                airflow_adapter=ctx.airflow_adapter,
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
            wf = self._agentic.ops.make_safe_action_workflow(effective_model)
            return await wf.execute(msg, pc, sid, hist, user_permissions=user_permissions)

        wf = FactLookupWorkflow(
            dag_service=ctx.dag_service,
            dag_run_service=ctx.dag_run_service,
            **wf_args,
        )
        return await wf.execute(msg, pc, sid, hist)

    # ------------------------------------------------------------------ #
    # Agentic approval workflow — delegated to the pluggable AgenticEngine #
    # (builtin | langgraph). Thin wrappers keep call sites + tests stable. #
    # ------------------------------------------------------------------ #

    async def _intercept_pending_action(
        self, request: ChatRequest, user_id: str, user_permissions: list[str]
    ) -> tuple[BaseAssistantResponse, str | None] | None:
        return await self._agentic.intercept(request, user_id, user_permissions)

    async def _execute_pending(
        self, pending: PendingAction, session_id: str, user_id: str, user_permissions: list[str]
    ) -> BaseAssistantResponse:
        return await self._agentic.execute_pending(pending, session_id, user_id, user_permissions)

    async def _maybe_propose_action(
        self, request: ChatRequest, response: BaseAssistantResponse, user_permissions: list[str]
    ) -> bool:
        return await self._agentic.maybe_propose(request, response, user_permissions)

    async def _propose_safe_action(
        self,
        request: ChatRequest,
        page_context: PageContext,
        history: list[dict],
        user_permissions: list[str],
        effective_model: str,
    ) -> tuple[BaseAssistantResponse, bool]:
        return await self._agentic.propose_safe_action(
            request, page_context, history, user_permissions, effective_model
        )

    async def _handle_action_followup(self, request: ChatRequest, user_id: str = "") -> BaseAssistantResponse:
        return await self._agentic.followup(request, user_id)
