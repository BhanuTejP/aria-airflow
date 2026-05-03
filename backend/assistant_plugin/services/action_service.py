from __future__ import annotations

from assistant_plugin.adapters.base import AirflowAdapter
from assistant_plugin.config import AssistantSettings
from assistant_plugin.models.responses import DryRunPlan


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
