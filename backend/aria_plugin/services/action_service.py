from __future__ import annotations

from aria_plugin.adapters.base import AirflowAdapter
from aria_plugin.config import AssistantSettings
from aria_plugin.models.responses import DryRunPlan


class ActionService:
    def __init__(self, adapter: AirflowAdapter, settings: AssistantSettings) -> None:
        self._adapter = adapter
        self._settings = settings

    async def dry_run_retry(
        self, dag_id: str, run_id: str, task_ids: list[str]
    ) -> DryRunPlan:
        return DryRunPlan(
            affected_dag_id=dag_id,
            affected_run_id=run_id,
            affected_task_ids=task_ids,
            action_description=f"Retry {len(task_ids)} task(s): {', '.join(task_ids)}",
            estimated_impact="Each task will re-run from the beginning of its latest try.",
            is_reversible=False,
        )

    async def dry_run_clear_downstream(
        self, dag_id: str, run_id: str, task_ids: list[str]
    ) -> DryRunPlan:
        return DryRunPlan(
            affected_dag_id=dag_id,
            affected_run_id=run_id,
            affected_task_ids=task_ids,
            action_description=f"Clear {len(task_ids)} downstream task(s): {', '.join(task_ids)}",
            estimated_impact="Cleared tasks will be re-scheduled and re-run.",
            is_reversible=False,
        )

    async def execute_retry(
        self, dag_id: str, run_id: str, task_ids: list[str]
    ) -> bool:
        if not self._settings.enable_actions:
            raise PermissionError("Actions are disabled in this environment.")
        for task_id in task_ids:
            await self._adapter.retry_task(dag_id, run_id, task_id)
        return True

    async def execute_clear_downstream(
        self, dag_id: str, run_id: str, task_ids: list[str]
    ) -> bool:
        if not self._settings.enable_actions:
            raise PermissionError("Actions are disabled in this environment.")
        return await self._adapter.clear_task_instances(dag_id, run_id, task_ids)

    async def execute_apply_fix_and_retry(
        self,
        dag_id: str,
        run_id: str,
        task_ids: list[str],
        original_snippet: str = "",
        replacement_snippet: str = "",
    ) -> bool:
        if not self._settings.enable_actions:
            raise PermissionError("Actions are disabled in this environment.")
        if not original_snippet or not replacement_snippet:
            raise ValueError("No fix snippet available to apply.")
        written_at = await self._adapter.apply_dag_fix(dag_id, original_snippet, replacement_snippet)
        # Wait (bounded) for Airflow to notice the file changed before retrying, instead
        # of firing immediately and risking a retry against the still-old code. Proceeds
        # either way once the timeout elapses — a bounded wait beats an indefinite one.
        await self._adapter.wait_for_dag_reparse(dag_id, written_at)
        for task_id in task_ids:
            await self._adapter.retry_task(dag_id, run_id, task_id)
        return True
