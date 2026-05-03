from __future__ import annotations

from assistant_plugin.adapters.base import AirflowAdapter
from assistant_plugin.models.dag_models import TaskInstanceInfo, TaskInstanceState


_FAILED_STATES = {TaskInstanceState.FAILED, TaskInstanceState.UPSTREAM_FAILED}


class TaskService:
    def __init__(self, adapter: AirflowAdapter) -> None:
        self._adapter = adapter

    async def get_task_instances(
        self, dag_id: str, run_id: str
    ) -> list[TaskInstanceInfo]:
        return await self._adapter.get_task_instances(dag_id, run_id)

    async def get_failed_tasks(
        self, dag_id: str, run_id: str
    ) -> list[TaskInstanceInfo]:
        tis = await self._adapter.get_task_instances(dag_id, run_id)
        return [t for t in tis if t.state == TaskInstanceState.FAILED]

    async def get_upstream_blockers(
        self, dag_id: str, run_id: str
    ) -> list[TaskInstanceInfo]:
        tis = await self._adapter.get_task_instances(dag_id, run_id)
        return [t for t in tis if t.state == TaskInstanceState.UPSTREAM_FAILED]

    async def get_mapped_tasks(
        self, dag_id: str, run_id: str, task_id: str
    ) -> list[TaskInstanceInfo]:
        tis = await self._adapter.get_task_instances(dag_id, run_id)
        return [t for t in tis if t.task_id == task_id and t.is_mapped]
