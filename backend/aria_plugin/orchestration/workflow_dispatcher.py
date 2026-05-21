from __future__ import annotations

import logging
import time

from aria_plugin.context import AppContext

log = logging.getLogger("assistant.dispatcher")
from aria_plugin.models.audit import AuditRecord
from aria_plugin.models.requests import ChatRequest, PageContext
from aria_plugin.models.responses import BaseAssistantResponse, DebugMetadata, PartialResponse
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

        response = await self._run_workflow(routing.intent, request, enriched, history, user_permissions or [], effective_model)

        # Evaluator: catch investigation questions that slipped through to data workflows
        # and received only metadata. Escalate to run_investigation as a fallback.
        if should_escalate_to_investigation(routing.intent, request.message, response.answer):
            log.info(
                "[dispatcher] evaluator triggered escalation: intent=%s had no diagnostic content, "
                "retrying as run_investigation", routing.intent,
            )
            # Inject the nl_query answer into history so _dag_id_from_history can
            # extract the dag_id that was just discovered (not yet in persisted history).
            history_with_nl = history + [{"user": request.message, "assistant": response.answer[:600]}]
            escalated = await self._run_workflow(
                "run_investigation", request, enriched, history_with_nl, user_permissions or [], effective_model
            )
            if not isinstance(escalated, PartialResponse):
                response = escalated

        elapsed_ms = (time.monotonic() - start) * 1000
        log.info(
            "[dispatcher] done intent=%s routing_source=%s latency=%.0fms response_type=%s",
            routing.intent, routing.routing_source, elapsed_ms, response.response_type,
        )

        if self._ctx.settings.dev_mode:
            response.debug_metadata = DebugMetadata(
                intent=routing.intent,
                routing_source=routing.routing_source,
                routing_confidence=routing.confidence,
                latency_ms=elapsed_ms,
            )

        # Store the answer (richer — contains entity names like dag_ids) falling back to
        # summary. Truncate so history doesn't bloat context for long list responses.
        history_text = (response.answer or response.summary)[:600]
        self._ctx.session_store.append_exchange(
            request.session_id,
            {"user": request.message, "assistant": history_text},
        )

        record = AuditRecord(
            session_id=request.session_id,
            user_id=user_id,
            page_type=enriched.page_type,
            dag_id=enriched.dag_id,
            dag_run_id=enriched.dag_run_id,
            task_id=enriched.task_id,
            intent=routing.intent,
            confidence=str(response.confidence),
            routing_source=routing.routing_source,
            routing_confidence=routing.confidence,
            latency_ms=elapsed_ms,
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
            return await wf.execute(msg, pc, sid, hist)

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
            wf = SafeActionWorkflow(
                action_service=ctx.action_service,
                task_service=ctx.task_service,
                rbac=ctx.rbac,
                session_store=ctx.session_store,
                token_ttl_seconds=ctx.settings.action_token_ttl_seconds,
                **wf_args,
            )
            return await wf.execute(msg, pc, sid, hist, user_permissions=user_permissions)

        wf = FactLookupWorkflow(
            dag_service=ctx.dag_service,
            dag_run_service=ctx.dag_run_service,
            **wf_args,
        )
        return await wf.execute(msg, pc, sid, hist)
