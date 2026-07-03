"""Registry of agentic action types (Phase 4).

The agentic approval machine (propose → approve → execute → poll) is driven by
this table rather than hardcoding ``retry_failed``. Each entry names the
``ActionService`` executor (base signature ``(dag_id, run_id, task_ids)``; actions
whose target dicts carry extra fields — e.g. ``apply_fix_and_retry``'s
``original_snippet``/``replacement_snippet`` — get those passed as extra keyword
args by ``AgenticOps.run_action``) and the human copy used in the proposal, the
trigger line, and the caution shown for the more impactful actions.

Allow-list discipline (guardrail #7): only the keys here can be proposed or
executed agentically. Anything else is refused at execution.
"""
from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class AgenticActionSpec:
    action_type: str
    executor: str          # ActionService method name; base sig (dag_id, run_id, task_ids)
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
    "apply_fix_and_retry": AgenticActionSpec(
        action_type="apply_fix_and_retry",
        executor="execute_apply_fix_and_retry",
        gerund="Applying",
        short_label="apply the fix & retry",
        proposal_phrase="apply the suggested fix to the DAG's source file and retry the failed task(s)",
        caution=(
            "⚠️ This **writes to the DAG's source file on disk** (a timestamped `.bak` copy of "
            "the original is kept alongside it first). The new file still needs to pass a syntax "
            "check before anything is written, but Aria can't guarantee the fix is *logically* "
            "correct — review the suggested code above before approving. Airflow may also take a "
            "moment to notice the file changed, so an immediate retry can still run the old code."
        ),
    ),
}

ALLOW_LIST = frozenset(REGISTRY)


def get(action_type: str) -> AgenticActionSpec | None:
    return REGISTRY.get(action_type)
