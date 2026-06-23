"""Post-execution validation for the agentic action workflow (Phase 2).

Two surfaces:
  - ``validate_retry_targets`` + ``ValidationResult.trigger_note`` — the *immediate*,
    bounded check run right after a retry is triggered. It only reports *positive*
    movement (tasks now queued/running/succeeded); it never reports "still failing",
    because the trigger may not have propagated yet (eventual consistency) and a false
    alarm one line under "✅ Triggered" would be misleading.
  - ``summarize_followup`` — the honest outcome report, run when the user later asks
    "did it work?". Here we *do* report tasks that are still failing, plus the run state.

Both re-query live state; neither blocks waiting for long runs to finish.
"""
from __future__ import annotations

from dataclasses import dataclass, field

from aria_plugin.models.dag_models import TaskInstanceState

# States that mean the trigger was accepted and the task is on its way (not failed).
_IN_PROGRESS_STATES = {
    TaskInstanceState.QUEUED,
    TaskInstanceState.RUNNING,
    TaskInstanceState.UP_FOR_RETRY,
    TaskInstanceState.UP_FOR_RESCHEDULE,
    TaskInstanceState.SCHEDULED,
    TaskInstanceState.DEFERRED,
}
_FAILED_STATES = {TaskInstanceState.FAILED, TaskInstanceState.UPSTREAM_FAILED}


@dataclass
class TargetOutcome:
    dag_id: str
    run_id: str
    succeeded: list[str] = field(default_factory=list)
    in_progress: list[str] = field(default_factory=list)
    still_failed: list[str] = field(default_factory=list)
    unknown: list[str] = field(default_factory=list)  # task not found in re-query
    run_state: str | None = None

    @property
    def moved(self) -> int:
        """Tasks that left the failed state (succeeded or back in progress)."""
        return len(self.succeeded) + len(self.in_progress)


@dataclass
class ValidationResult:
    outcomes: list[TargetOutcome] = field(default_factory=list)

    @property
    def any_movement(self) -> bool:
        return any(o.moved for o in self.outcomes)

    def trigger_note(self) -> str:
        """Positive-only movement summary for the immediate post-trigger check."""
        parts: list[str] = []
        for o in self.outcomes:
            bits: list[str] = []
            if o.succeeded:
                bits.append(f"{len(o.succeeded)} already succeeded")
            if o.in_progress:
                bits.append(f"{len(o.in_progress)} now queued/running")
            if bits:
                parts.append(f"{o.dag_id}: " + ", ".join(bits))
        return "; ".join(parts)

    def followup_report(self) -> str:
        """Honest per-target outcome for a 'did it work?' follow-up."""
        lines: list[str] = []
        for o in self.outcomes:
            segs: list[str] = []
            if o.succeeded:
                segs.append(f"✅ {len(o.succeeded)} succeeded ({', '.join(o.succeeded)})")
            if o.in_progress:
                segs.append(f"⏳ {len(o.in_progress)} still running ({', '.join(o.in_progress)})")
            if o.still_failed:
                segs.append(f"❌ {len(o.still_failed)} still failing ({', '.join(o.still_failed)})")
            if o.unknown:
                segs.append(f"❓ {len(o.unknown)} not found ({', '.join(o.unknown)})")
            prefix = f"{o.dag_id} (run {o.run_id})"
            if o.run_state:
                prefix += f" — run is {o.run_state}"
            lines.append(f"{prefix}: " + "; ".join(segs) if segs else f"{prefix}: no tasks to check")
        return "\n".join(lines)


async def validate_retry_targets(task_service, targets: list[dict]) -> ValidationResult:
    """Re-query each target's task instances and classify the previously-failed tasks."""
    outcomes: list[TargetOutcome] = []
    for t in targets:
        dag_id = t.get("dag_id")
        run_id = t.get("run_id")
        task_ids = list(t.get("task_ids") or [])
        if not dag_id or not run_id or not task_ids:
            continue
        oc = TargetOutcome(dag_id=dag_id, run_id=run_id)
        try:
            tis = await task_service.get_task_instances(dag_id, run_id)
        except Exception:
            oc.unknown = sorted(task_ids)
            outcomes.append(oc)
            continue
        by_id = {ti.task_id: ti for ti in tis}
        for tid in sorted(task_ids):
            ti = by_id.get(tid)
            if ti is None:
                oc.unknown.append(tid)
            elif ti.state == TaskInstanceState.SUCCESS:
                oc.succeeded.append(tid)
            elif ti.state in _FAILED_STATES:
                oc.still_failed.append(tid)
            else:
                # queued/running/up_for_retry/scheduled/skipped/etc → moved off failed
                oc.in_progress.append(tid)
        outcomes.append(oc)
    return ValidationResult(outcomes=outcomes)


async def summarize_followup(
    task_service, dag_run_service, targets: list[dict]
) -> str:
    """Build the 'did it work?' outcome report: task states + run state per target."""
    result = await validate_retry_targets(task_service, targets)
    if dag_run_service is not None:
        for o in result.outcomes:
            try:
                run = await dag_run_service.get_run(o.dag_id, o.run_id)
                o.run_state = str(getattr(run.state, "value", run.state))
            except Exception:
                pass
    return result.followup_report()
