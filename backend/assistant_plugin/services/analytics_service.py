from __future__ import annotations

from assistant_plugin.adapters.base import AirflowAdapter
from assistant_plugin.models.dag_models import DagRunState, DagRunStats, TaskStats


class AnalyticsService:
    def __init__(self, adapter: AirflowAdapter) -> None:
        self._adapter = adapter

    async def failure_rate_by_dag(self, window_days: int = 7) -> list[DagRunStats]:
        from datetime import datetime, timezone, timedelta
        cutoff = datetime.now(timezone.utc) - timedelta(days=window_days)
        dags = await self._adapter.list_dags(limit=200)
        results: list[DagRunStats] = []
        for dag in dags:
            runs = await self._adapter.get_dag_runs(dag.dag_id, limit=500, start_date=cutoff)
            if not runs:
                continue
            total = len(runs)
            failed = sum(1 for r in runs if r.state == DagRunState.FAILED)
            success = sum(1 for r in runs if r.state == DagRunState.SUCCESS)
            running = sum(1 for r in runs if r.state == DagRunState.RUNNING)
            durations = [
                r.duration_seconds for r in runs if r.duration_seconds is not None
            ]
            avg_dur = sum(durations) / len(durations) if durations else None
            results.append(DagRunStats(
                dag_id=dag.dag_id,
                total_runs=total,
                success_count=success,
                failed_count=failed,
                running_count=running,
                failure_rate=failed / total if total else 0.0,
                avg_duration_seconds=avg_dur,
                window_days=window_days,
            ))
        return results

    async def rank_by_instability(
        self, window_days: int = 30, limit: int = 20
    ) -> list[DagRunStats]:
        stats = await self.failure_rate_by_dag(window_days=window_days)
        return sorted(stats, key=lambda s: s.failure_rate, reverse=True)[:limit]

    async def timeout_rate_by_task(
        self,
        dag_id: str,
        window_days: int = 30,
        timeout_threshold_seconds: float = 3600.0,
    ) -> list[TaskStats]:
        runs = await self._adapter.get_dag_runs(dag_id, limit=50)
        task_durations: dict[str, list[float]] = {}
        task_failures: dict[str, int] = {}

        for run in runs:
            tis = await self._adapter.get_task_instances(dag_id, run.run_id)
            for ti in tis:
                task_durations.setdefault(ti.task_id, [])
                task_failures.setdefault(ti.task_id, 0)
                if ti.duration_seconds is not None:
                    task_durations[ti.task_id].append(ti.duration_seconds)
                from assistant_plugin.models.dag_models import TaskInstanceState
                if ti.state == TaskInstanceState.FAILED:
                    task_failures[ti.task_id] += 1

        results: list[TaskStats] = []
        for task_id, durations in task_durations.items():
            total = len(durations)
            timeout_count = sum(1 for d in durations if d >= timeout_threshold_seconds)
            sorted_d = sorted(durations)
            p95 = sorted_d[int(len(sorted_d) * 0.95)] if sorted_d else None
            results.append(TaskStats(
                dag_id=dag_id,
                task_id=task_id,
                total_instances=total,
                failure_count=task_failures.get(task_id, 0),
                timeout_count=timeout_count,
                failure_rate=task_failures.get(task_id, 0) / total if total else 0.0,
                avg_duration_seconds=sum(durations) / total if total else None,
                p95_duration_seconds=p95,
            ))
        return results
