"""AgenticEngine interface (Phase 5).

Two methods are identical across engines (``execute_pending`` and ``followup``) and
live here; the three that orchestrate the approval pause are abstract.
"""
from __future__ import annotations

from abc import ABC, abstractmethod

from aria_plugin.models.actions import PendingAction
from aria_plugin.models.requests import ChatRequest, PageContext
from aria_plugin.models.responses import BaseAssistantResponse
from aria_plugin.orchestration.agentic.ops import AgenticOps


class AgenticEngine(ABC):
    def __init__(self, ops: AgenticOps) -> None:
        self.ops = ops

    @abstractmethod
    async def intercept(
        self, request: ChatRequest, user_id: str, user_permissions: list[str]
    ) -> tuple[BaseAssistantResponse, str | None] | None:
        """On the turn after a proposal: execute on approval, clear on rejection, or
        return None to fall through to normal routing (no/expired/unrelated).
        Unrelated turns preserve the pending proposal for the next turn."""

    @abstractmethod
    async def get_pending_reminder(self, session_id: str) -> str | None:
        """Return a one-line reminder if a live proposal is parked for this session, else None.
        Called after answering a clarifying/unrelated turn to re-surface the proposal."""

    @abstractmethod
    async def maybe_propose(
        self, request: ChatRequest, response: BaseAssistantResponse, user_permissions: list[str]
    ) -> bool:
        """Auto-propose a retry after a data/investigation response surfaced failed
        runs. Mutates ``response.answer`` in place; returns True if a proposal was made."""

    @abstractmethod
    async def propose_safe_action(
        self,
        request: ChatRequest,
        page_context: PageContext,
        history: list[dict],
        user_permissions: list[str],
        effective_model: str,
    ) -> tuple[BaseAssistantResponse, bool]:
        """Turn an explicit action request into a proposal. Returns (response, proposed)."""

    # --- identical across engines ------------------------------------------ #

    async def execute_pending(
        self, pending: PendingAction, session_id: str, user_id: str, user_permissions: list[str]
    ) -> BaseAssistantResponse:
        return await self.ops.run_action(pending, session_id, user_id, user_permissions)

    async def followup(self, request: ChatRequest, user_id: str = "") -> BaseAssistantResponse:
        return await self.ops.followup(request, user_id)
