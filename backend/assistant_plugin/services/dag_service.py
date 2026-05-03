from __future__ import annotations

from assistant_plugin.adapters.base import AirflowAdapter
from assistant_plugin.models.dag_models import DagInfo


class DagService:
    def __init__(self, adapter: AirflowAdapter) -> None:
        self._adapter = adapter

    async def get_dag(self, dag_id: str) -> DagInfo:
        return await self._adapter.get_dag(dag_id)

    async def list_dags(self, limit: int = 100) -> list[DagInfo]:
        return await self._adapter.list_dags(limit=limit)

    async def get_dag_owners(self, dag_id: str) -> list[str]:
        dag = await self._adapter.get_dag(dag_id)
        return dag.owners

    async def get_dag_tags(self, dag_id: str) -> list[str]:
        dag = await self._adapter.get_dag(dag_id)
        return dag.tags

    async def get_dag_schedule(self, dag_id: str) -> str | None:
        dag = await self._adapter.get_dag(dag_id)
        return dag.schedule
