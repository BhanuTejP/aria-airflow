"""Registry of agentic action types (Phase 4).

The agentic approval machine (propose → approve → execute → poll) is driven by
this table rather than hardcoding ``retry_failed``. Each entry names the
``ActionService`` executor (all share the ``(dag_id, run_id, task_ids)`` signature)
and the human copy used in the proposal, the trigger line, and the caution shown
for the more impactful actions.

Allow-list discipline (guardrail #7): only the keys here can be proposed or
executed agentically. Anything else is refused at execution.
"""
from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class AgenticActionSpec:
    action_type: str
    executor: str          # ActionService method name; sig (dag_id, run_id, task_ids)
    gerund: str            # trigger-line verb, e.g. "Retrying"
    short_label: str       # noun phrase, e.g. "retry"
    proposal_phrase: str   # what the proposal offers to do
    caution: str = ""      # extra confirmation copy for higher-impact actions


REGISTRY: dict[str, AgenticActionSpec] = {
    "retry_failed": AgenticActionSpec(
        action_type="retry_failed",
        executor="execute_retry",
        gerund="Retrying",
        short_label="retry",
        proposal_phrase="retry the failed task(s)",
    ),
    "clear_downstream": AgenticActionSpec(
        action_type="clear_downstream",
        executor="execute_clear_downstream",
        gerund="Clearing",
        short_label="clear & re-run downstream",
        proposal_phrase="clear the failed task(s) and re-run everything downstream",
        caution=(
            "Heads up: this re-runs the failed task(s) **and everything downstream of them**, "
            "so already-completed downstream results will be recomputed."
        ),
    ),
}

ALLOW_LIST = frozenset(REGISTRY)


def get(action_type: str) -> AgenticActionSpec | None:
    return REGISTRY.get(action_type)
