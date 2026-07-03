"""Builtin agentic engine — the hand-rolled state machine from Phases 1–4.

Cross-turn state is a single pending-action slot in the session store, consumed on
the next turn by a confirmation interceptor. TTL and single-consume come from the
store's ``set_pending_action`` / ``get_pending_action`` / ``clear_pending_action``.
"""
from __future__ import annotations

import logging

from aria_plugin.models.actions import PendingAction
from aria_plugin.models.requests import ChatRequest, PageContext
from aria_plugin.models.responses import BaseAssistantResponse
from aria_plugin.orchestration.agentic.base import AgenticEngine
from aria_plugin.orchestration.confirmation_detector import (
    classify_confirmation,
    is_disambiguation_candidate,
    llm_disambiguate,
)

log = logging.getLogger("assistant.agentic")


class BuiltinAgenticEngine(AgenticEngine):
    async def intercept(
        self, request: ChatRequest, user_id: str, user_permissions: list[str]
    ) -> tuple[BaseAssistantResponse, str | None] | None:
        store = self.ops.ctx.session_store
        raw = store.get_pending_action(request.session_id)
        if not raw:
            return None

        decision = classify_confirmation(request.message)
        log.info("[agentic/builtin] pending action present, confirmation=%s session=%s",
                 decision, request.session_id)

        if (
            decision == "unrelated"
            and self.ops.ctx.settings.agentic_llm_disambiguation_enabled
            and is_disambiguation_candidate(request.message)
        ):
            decision = await llm_disambiguate(request.message, self.ops.ctx.llm_service)
            log.info("[agentic/builtin] llm_disambiguate result=%s session=%s",
                     decision, request.session_id)

        if decision == "reject":
            store.clear_pending_action(request.session_id)
            return self.ops.fact("Okay, I won't make any changes."), None

        if decision == "approve":
            # Single-consume: clear before executing so a duplicate "yes" can't re-fire.
            store.clear_pending_action(request.session_id)
            pending = PendingAction.model_validate(raw)
            resp = await self.ops.run_action(
                pending, request.session_id, user_id, user_permissions
            )
            return resp, pending.action_type

        # Unrelated → preserve the proposal for the next turn (C3); fall through to routing.
        return None

    async def get_pending_reminder(self, session_id: str) -> str | None:
        raw = self.ops.ctx.session_store.get_pending_action(session_id)
        if raw is None:
            return None
        return self.ops.pending_reminder(raw["action_type"], raw.get("targets", []))

    async def maybe_propose(
        self, request: ChatRequest, response: BaseAssistantResponse, user_permissions: list[str]
    ) -> bool:
        targets, total_runs = await self.ops.build_retry_targets(response)
        if not targets:
            return False

        if not self.ops.ctx.settings.enable_actions:
            response.answer = f"{response.answer}\n\n{self.ops.actions_disabled_note()}"
            return False

        # run_investigation can propose a different action (e.g. apply_fix_and_retry) via
        # response.safe_actions — default to retry_failed for response types (nl_query
        # escalation, etc.) that don't set it.
        action_type = "retry_failed"
        safe_actions = getattr(response, "safe_actions", None)
        if safe_actions:
            action_type = safe_actions[0].action_type
        note = self.ops.propose_permission_note(action_type, user_permissions)
        if note is not None:
            response.answer = f"{response.answer}\n\n{note}"
            return False

        prompt = self._store_and_prompt(request.session_id, action_type, targets, total_runs)
        response.answer = f"{response.answer}\n\n{prompt}"
        return True

    async def propose_safe_action(
        self,
        request: ChatRequest,
        page_context: PageContext,
        history: list[dict],
        user_permissions: list[str],
        effective_model: str,
    ) -> tuple[BaseAssistantResponse, bool]:
        if not self.ops.ctx.settings.enable_actions:
            return self.ops.fact("Actions are disabled in this environment."), False
        res = await self.ops.resolve_safe_action(
            request, page_context, history, user_permissions, effective_model
        )
        if not res.proceed:
            return res.response, False
        prompt = self._store_and_prompt(request.session_id, res.action_type, res.targets)
        return self.ops.fact(prompt, summary="Action proposed"), True

    def _store_and_prompt(self, session_id: str, action_type: str, targets: list[dict], total_runs: int = 0) -> str:
        pending = self.ops.make_pending(session_id, action_type, targets, total_runs)
        self.ops.ctx.session_store.set_pending_action(
            session_id, pending.model_dump(),
            ttl_seconds=self.ops.ctx.settings.action_token_ttl_seconds,
        )
        # L6: stash the stable id so the proposing-turn audit record can link to the execution.
        self.ops.ctx.session_store.set(session_id, "last_proposed_action_id", pending.id)
        log.info("[agentic/builtin] parked pending %s targets=%d session=%s",
                 action_type, len(targets), session_id)
        return self.ops.proposal_prompt(action_type, targets, total_runs)
