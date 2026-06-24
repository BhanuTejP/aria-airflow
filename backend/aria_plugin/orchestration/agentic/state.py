"""Typed graph state threaded through the LangGraph agentic engine (Phase 5)."""
from __future__ import annotations

from typing import TypedDict


class AgentState(TypedDict, total=False):
    session_id: str
    action_type: str
    targets: list[dict]
    prompt: str
    pending_action_id: str     # stable id linking propose↔execute audit rows (L6)
    created_at: float          # for TTL parity with the builtin pending-action slot
    # filled on resume:
    decision: str              # "approve" | "reject"
    exec_user_id: str
    exec_perms: list[str]
    # filled by execute/cancel:
    response: dict             # model_dump of the final response
    executed_action_type: str | None
