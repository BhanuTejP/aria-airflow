from __future__ import annotations

from assistant_plugin.adapters.base import AirflowAdapter
from assistant_plugin.models.dag_models import DagRunInfo, DagRunState, DagRunComparison


class DagRunService:
    def __init__(self, adapter: AirflowAdapter) -> None:
        self._adapter = adapter

    async def get_run(self, dag_id: str, run_id: str) -> DagRunInfo:
        return await self._adapter.get_dag_run(dag_id, run_id)

    async def get_last_n_runs(self, dag_id: str, n: int = 10) -> list[DagRunInfo]:
        return await self._adapter.get_dag_runs(dag_id, limit=n)

    async def get_last_successful_run(self, dag_id: str) -> DagRunInfo | None:
        runs = await self._adapter.get_dag_runs(dag_id, limit=50)
        for run in runs:
            if run.state == DagRunState.SUCCESS:
                return run
        return None

    async def compare_runs(
        self, dag_id: str, current_run_id: str, reference_run_id: str
    ) -> DagRunComparison:
        from assistant_plugin.models.dag_models import TaskInstanceState

        current_tis = await self._adapter.get_task_instances(dag_id, current_run_id)
        ref_tis = await self._adapter.get_task_instances(dag_id, reference_run_id)

        current_map = {t.task_id: t for t in current_tis}
        ref_map = {t.task_id: t for t in ref_tis}

        new_failures = [
            tid for tid, ti in current_map.items()
            if ti.state == TaskInstanceState.FAILED
            and (tid not in ref_map or ref_map[tid].state != TaskInstanceState.FAILED)
        ]
        recovered = [
            tid for tid, ti in ref_map.items()
            if ti.state == TaskInstanceState.FAILED
            and current_map.get(tid, ti).state == TaskInstanceState.SUCCESS
        ]

        current_run = await self._adapter.get_dag_run(dag_id, current_run_id)
        ref_run = await self._adapter.get_dag_run(dag_id, reference_run_id)
        delta = None
        if current_run.duration_seconds and ref_run.duration_seconds:
            delta = current_run.duration_seconds - ref_run.duration_seconds

        return DagRunComparison(
            dag_id=dag_id,
            current_run_id=current_run_id,
            reference_run_id=reference_run_id,
            new_failures=new_failures,
            recovered_tasks=recovered,
            duration_delta_seconds=delta,
        )
