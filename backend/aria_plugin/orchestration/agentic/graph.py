"""LangGraph agentic engine (Phase 5, optional extra).

Re-platforms the approval loop onto LangGraph: the "explicit approval turn" becomes
LangGraph's ``interrupt()`` and cross-turn state lives in a checkpointer keyed by
``session_id``. The graph is::

    START → propose ──(approve)──▶ execute ─▶ END
                   └──(reject)───▶ cancel  ─▶ END

``propose`` raises an interrupt carrying the proposal prompt and suspends; the next
turn resumes it with the user's decision (and the approval-turn user_id/permissions,
so RBAC is re-enforced at execution). All node bodies delegate to ``AgenticOps`` —
the same primitives the builtin engine uses — so behaviour is identical.

Guardrails preserved: RBAC at execution (in ops.run_action), single-consume (the
checkpoint completes after one resume), TTL (created_at checked on resume), allow-list
(ops.run_action), audit/poller (ops.run_action). Importing this module requires
``langgraph`` (the ``[agentic]`` extra).
"""
from __future__ import annotations

import asyncio
import logging
import time
from uuid import uuid4

from langgraph.checkpoint.memory import MemorySaver
from langgraph.graph import END, START, StateGraph
from langgraph.types import Command, interrupt

from aria_plugin.models.actions import PendingAction
from aria_plugin.models.requests import ChatRequest, PageContext
from aria_plugin.models.responses import BaseAssistantResponse, parse_assistant_response
from aria_plugin.orchestration.agentic.base import AgenticEngine
from aria_plugin.orchestration.agentic.ops import AgenticOps
from aria_plugin.orchestration.agentic.state import AgentState
from aria_plugin.orchestration.confirmation_detector import (
    classify_confirmation,
    is_disambiguation_candidate,
    llm_disambiguate,
)

log = logging.getLogger("assistant.agentic")


class LangGraphAgenticEngine(AgenticEngine):
    def __init__(self, ops: AgenticOps) -> None:
        super().__init__(ops)
        self._checkpointer = MemorySaver()
        self._graph = self._build_graph()
        # session_id → created_at; used to sweep expired threads so MemorySaver doesn't grow unbounded.
        self._threads: dict[str, float] = {}
        # Per-session lock: prevents concurrent approvals from double-executing (M2).
        self._locks: dict[str, asyncio.Lock] = {}

    # ------------------------------- graph --------------------------------- #

    def _build_graph(self):
        ops = self.ops

        async def propose(state: AgentState) -> dict:
            # Suspends here on the proposing turn; on resume, returns the decision payload.
            payload = interrupt(state["prompt"])
            return {
                "decision": payload.get("decision", "reject"),
                "exec_user_id": payload.get("user_id", ""),
                "exec_perms": payload.get("user_permissions", []),
            }

        def route(state: AgentState) -> str:
            return "execute" if state.get("decision") == "approve" else "cancel"

        async def execute(state: AgentState) -> dict:
            # L6: reuse the id generated at propose time so propose↔execute audit rows share it.
            pending = PendingAction(
                id=state.get("pending_action_id") or uuid4().hex,
                action_type=state["action_type"],
                targets=state["targets"],
            )
            resp = await ops.run_action(
                pending, state["session_id"], state.get("exec_user_id", ""), state.get("exec_perms", []),
            )
            return {"response": resp.model_dump(), "executed_action_type": state["action_type"]}

        async def cancel(state: AgentState) -> dict:
            return {
                "response": ops.fact("Okay, I won't make any changes.").model_dump(),
                "executed_action_type": None,
            }

        g = StateGraph(AgentState)
        g.add_node("propose", propose)
        g.add_node("execute", execute)
        g.add_node("cancel", cancel)
        g.add_edge(START, "propose")
        g.add_conditional_edges("propose", route, {"execute": "execute", "cancel": "cancel"})
        g.add_edge("execute", END)
        g.add_edge("cancel", END)
        return g.compile(checkpointer=self._checkpointer)

    def _config(self, session_id: str) -> dict:
        return {"configurable": {"thread_id": session_id}}

    def _get_lock(self, session_id: str) -> asyncio.Lock:
        """Return the per-session lock, creating it lazily."""
        if session_id not in self._locks:
            self._locks[session_id] = asyncio.Lock()
        return self._locks[session_id]

    async def _delete_thread(self, session_id: str) -> None:
        """Remove a resolved/expired proposal from the checkpointer and the thread registry."""
        self._threads.pop(session_id, None)
        self._locks.pop(session_id, None)
        try:
            await self._checkpointer.adelete_thread(session_id)
        except Exception as exc:  # pragma: no cover - defensive
            log.warning("[agentic/langgraph] delete_thread failed session=%s: %s", session_id, exc)

    async def _sweep(self) -> None:
        """Delete threads whose proposals have exceeded the TTL — opportunistic GC."""
        ttl = self.ops.ctx.settings.action_token_ttl_seconds
        now = time.time()
        expired = [sid for sid, t in list(self._threads.items()) if now - t > ttl]
        for sid in expired:
            await self._delete_thread(sid)

    async def _start(
        self, session_id: str, action_type: str, targets: list[dict], prompt: str, pending_action_id: str = ""
    ) -> None:
        """Run propose → interrupt; the suspended checkpoint holds the proposal."""
        await self._sweep()
        # Replace any existing parked proposal so proposals are never stacked (C3).
        if await self._pending_snapshot(session_id):
            await self._discard(session_id)
        async with self._get_lock(session_id):
            created = time.time()
            self._threads[session_id] = created
            await self._graph.ainvoke(
                {
                    "session_id": session_id,
                    "action_type": action_type,
                    "targets": targets,
                    "prompt": prompt,
                    "pending_action_id": pending_action_id,
                    "created_at": created,
                },
                self._config(session_id),
            )

    async def _pending_snapshot(self, session_id: str):
        try:
            snap = await self._graph.aget_state(self._config(session_id))
        except Exception:
            return None
        return snap if getattr(snap, "next", None) else None

    async def _discard(self, session_id: str) -> None:
        """Consume a paused proposal without acting on it (single-consume), then clean up."""
        try:
            await self._graph.ainvoke(Command(resume={"decision": "reject"}), self._config(session_id))
        except Exception as exc:  # pragma: no cover - defensive
            log.warning("[agentic/langgraph] discard failed session=%s: %s", session_id, exc)
        await self._delete_thread(session_id)

    # ------------------------------ interface ------------------------------ #

    async def intercept(
        self, request: ChatRequest, user_id: str, user_permissions: list[str]
    ) -> tuple[BaseAssistantResponse, str | None] | None:
        await self._sweep()
        async with self._get_lock(request.session_id):
            snap = await self._pending_snapshot(request.session_id)
            if snap is None:
                return None

            # TTL parity: a stale proposal can't fire.
            created = (snap.values or {}).get("created_at", 0.0)
            if time.time() - created > self.ops.ctx.settings.action_token_ttl_seconds:
                await self._discard(request.session_id)
                return None

            decision = classify_confirmation(request.message)
            log.info("[agentic/langgraph] pending action present, confirmation=%s session=%s",
                     decision, request.session_id)

            if (
                decision == "unrelated"
                and self.ops.ctx.settings.agentic_llm_disambiguation_enabled
                and is_disambiguation_candidate(request.message)
            ):
                decision = await llm_disambiguate(request.message, self.ops.ctx.llm_service)
                log.info("[agentic/langgraph] llm_disambiguate result=%s session=%s",
                         decision, request.session_id)

            config = self._config(request.session_id)

            if decision == "reject":
                result = await self._graph.ainvoke(Command(resume={"decision": "reject"}), config)
                await self._delete_thread(request.session_id)
                return parse_assistant_response(result["response"]), None

            if decision == "approve":
                result = await self._graph.ainvoke(
                    Command(resume={
                        "decision": "approve",
                        "user_id": user_id,
                        "user_permissions": user_permissions,
                    }),
                    config,
                )
                await self._delete_thread(request.session_id)
                return parse_assistant_response(result["response"]), result.get("executed_action_type")

            # Unrelated → preserve the proposal for the next turn (C3); fall through.
            return None

    async def get_pending_reminder(self, session_id: str) -> str | None:
        snap = await self._pending_snapshot(session_id)
        if snap is None:
            return None
        return self.ops.pending_reminder(
            (snap.values or {}).get("action_type", ""),
            (snap.values or {}).get("targets", []),
        )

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
        pending_action_id = uuid4().hex
        prompt = self.ops.proposal_prompt(action_type, targets, total_runs)
        await self._start(request.session_id, action_type, targets, prompt, pending_action_id)
        # L6: stash the stable id so the proposing-turn audit record can link to the execution.
        self.ops.ctx.session_store.set(request.session_id, "last_proposed_action_id", pending_action_id)
        response.answer = f"{response.answer}\n\n{prompt}"
        log.info("[agentic/langgraph] parked pending %s targets=%d session=%s",
                 action_type, len(targets), request.session_id)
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
        pending_action_id = uuid4().hex
        prompt = self.ops.proposal_prompt(res.action_type, res.targets)
        await self._start(request.session_id, res.action_type, res.targets, prompt, pending_action_id)
        # L6: stash the stable id so the proposing-turn audit record can link to the execution.
        self.ops.ctx.session_store.set(request.session_id, "last_proposed_action_id", pending_action_id)
        return self.ops.fact(prompt, summary="Action proposed"), True
