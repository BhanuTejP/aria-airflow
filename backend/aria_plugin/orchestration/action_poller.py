"""Background poller that tracks an executed action to its outcome (Phase 3).

After a retry is triggered, ``poll_action`` re-queries the targets at a fixed
interval, publishing a progress event each round to the ``ActionProgressHub`` and
caching the latest snapshot in the session store (so a later "did it work?" returns
the resolved outcome instantly). It is **bounded** — it stops at the first terminal
state (every task succeeded or settled back to failed) or after ``max_attempts`` —
so it never blocks on a long-running DAG forever.
"""
from __future__ import annotations

import asyncio
import logging
import time

from aria_plugin.orchestration import action_validator

log = logging.getLogger("assistant.action_poller")

# Session-store key holding the latest cached outcome snapshot.
OUTCOME_KEY = "last_action_outcome"


def _build_event(attempt: int, result: "action_validator.ValidationResult", done: bool) -> dict:
    targets = []
    for o in result.outcomes:
        targets.append({
            "dag_id": o.dag_id,
            "run_id": o.run_id,
            "succeeded": o.succeeded,
            "in_progress": o.in_progress,
            "still_failed": o.still_failed,
            "unknown": o.unknown,
            "run_state": o.run_state,
        })
    return {
        "attempt": attempt,
        "done": done,
        "targets": targets,
        "summary": result.followup_report(),
    }


def _is_terminal(result: "action_validator.ValidationResult") -> bool:
    # Terminal once nothing is still in flight: every targeted task has either
    # succeeded or settled back to a failed state, and none are unknown.
    for o in result.outcomes:
        if o.in_progress or o.unknown:
            return False
    return True


async def poll_action(
    *,
    task_service,
    dag_run_service,
    session_store,
    hub,
    session_id: str,
    targets: list[dict],
    interval: float,
    max_attempts: int,
) -> dict:
    """Poll until terminal or max_attempts; publish + cache each round. Returns the
    final event. Each round re-queries live task state and (best-effort) run state."""
    final_event: dict = {}
    for attempt in range(1, max_attempts + 1):
        result = await action_validator.validate_retry_targets(task_service, targets)
        if dag_run_service is not None:
            for o in result.outcomes:
                try:
                    run = await dag_run_service.get_run(o.dag_id, o.run_id)
                    o.run_state = str(getattr(run.state, "value", run.state))
                except Exception:
                    pass

        terminal = _is_terminal(result) or attempt >= max_attempts
        event = _build_event(attempt, result, done=terminal)
        final_event = event

        try:
            hub.publish(session_id, event)
        except Exception as exc:
            log.warning("[action_poller] publish failed session=%s: %s", session_id, exc)
        try:
            session_store.set(session_id, OUTCOME_KEY, {
                "targets": targets,
                "summary": event["summary"],
                "resolved": terminal,
                "updated_at": time.time(),
            })
        except Exception as exc:
            log.warning("[action_poller] cache failed session=%s: %s", session_id, exc)

        if terminal:
            log.info("[action_poller] terminal session=%s attempt=%d", session_id, attempt)
            break
        await asyncio.sleep(interval)

    return final_event
