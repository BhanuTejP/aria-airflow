"""Agentic action engine (Phase 5).

The propose → approve → execute → validate → report loop is factored behind an
``AgenticEngine`` interface with two interchangeable implementations:

  - ``builtin``  — the hand-rolled state machine (Phases 1–4): a pending-action slot
    in the session store, consumed on the next turn by a confirmation interceptor.
  - ``langgraph`` — the same loop re-platformed onto LangGraph, where the approval
    pause is LangGraph's ``interrupt()`` primitive and cross-turn state lives in a
    checkpointer. Optional extra (``pip install 'aria-airflow[agentic]'``); selected
    via ``ASSISTANT_AGENTIC_ENGINE=langgraph``.

Both share all primitives (target resolution, RBAC, execution, validation, polling)
via ``AgenticOps`` — only the orchestration of the pause differs. The observable
behaviour is identical, which is what the parity tests assert.
"""
from __future__ import annotations

import logging

from aria_plugin.orchestration.agentic.base import AgenticEngine
from aria_plugin.orchestration.agentic.builtin import BuiltinAgenticEngine
from aria_plugin.orchestration.agentic.ops import AgenticOps

log = logging.getLogger("assistant.agentic")


def build_engine(ctx) -> AgenticEngine:
    """Construct the agentic engine selected by settings, falling back to the builtin
    engine if langgraph is requested but not installed."""
    ops = AgenticOps(ctx)
    name = getattr(ctx.settings, "agentic_engine", "builtin")
    if name == "langgraph":
        try:
            from aria_plugin.orchestration.agentic.graph import LangGraphAgenticEngine
        except ImportError as exc:  # pragma: no cover - exercised only without the extra
            log.warning(
                "[agentic] ASSISTANT_AGENTIC_ENGINE=langgraph but langgraph is not "
                "installed (%s); falling back to the builtin engine. "
                "Install with: pip install 'aria-airflow[agentic]'", exc,
            )
        else:
            log.info("[agentic] using LangGraph agentic engine")
            return LangGraphAgenticEngine(ops)
    return BuiltinAgenticEngine(ops)


__all__ = ["AgenticEngine", "AgenticOps", "BuiltinAgenticEngine", "build_engine"]
