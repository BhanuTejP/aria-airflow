from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

from aria_plugin.adapters.base import AirflowAdapter
from aria_plugin.models.dag_models import (
    DagInfo, DagRunInfo, DagRunState, TaskInstanceInfo, TaskInstanceState,
)

_ADMIN_PERMISSIONS = [
    "can_read_dag", "can_read_dag_run", "can_read_log",
    "can_edit_dag_run", "can_create_dag_run", "can_edit_dag_code",
]
_VIEWER_PERMISSIONS = ["can_read_dag", "can_read_dag_run", "can_read_log"]

_MOCK_LOG = """[2026-05-07 00:01:05,123] {taskinstance.py:1234} INFO - Dependencies all met; queuing instance.
[2026-05-07 00:01:06,001] {extract_sales_data.py:45} INFO - Connecting to sales database
[2026-05-07 00:01:07,500] {extract_sales_data.py:52} ERROR - Failed to connect to database
Traceback (most recent call last):
  File "/opt/airflow/dags/etl_daily.py", line 52, in execute
    conn = psycopg2.connect(host="db.internal", port=5432, dbname="sales")
psycopg2.OperationalError: could not connect to server: Connection refused
\tIs the server running on host "db.internal" accepting TCP/IP connections on port 5432?
[2026-05-07 00:01:07,510] {taskinstance.py:1892} ERROR - Task failed with exception
"""


class MockAdapter(AirflowAdapter):

    def __init__(
        self,
        dag_fixtures: dict[str, Any] | None = None,
        run_fixtures: dict[str, Any] | None = None,
    ) -> None:
        self._dags: dict[str, DagInfo] = {}
        self._runs: dict[str, list[DagRunInfo]] = {}
        self._task_instances: dict[str, list[TaskInstanceInfo]] = {}

        if dag_fixtures:
            self._load_dag_fixtures(dag_fixtures)
        if run_fixtures:
            self._load_run_fixtures(run_fixtures)

    def _parse_dt(self, s: str | None) -> datetime | None:
        if not s:
            return None
        return datetime.fromisoformat(s)

    def _load_dag_fixtures(self, data: dict[str, Any]) -> None:
        for d in data.get("dags", []):
            self._dags[d["dag_id"]] = DagInfo(**d)

    def _load_run_fixtures(self, data: dict[str, Any]) -> None:
        for dag_id, runs in data.get("runs", {}).items():
            self._runs[dag_id] = [
                DagRunInfo(
                    dag_id=r["dag_id"],
                    run_id=r["run_id"],
                    state=DagRunState(r["state"]),
                    start_date=self._parse_dt(r.get("start_date")),
                    end_date=self._parse_dt(r.get("end_date")),
                    logical_date=self._parse_dt(r.get("logical_date")),
                )
                for r in runs
            ]
        for run_id, tis in data.get("task_instances", {}).items():
            self._task_instances[run_id] = [
                TaskInstanceInfo(
                    dag_id=t["dag_id"],
                    run_id=t["run_id"],
                    task_id=t["task_id"],
                    try_number=t.get("try_number", 1),
                    state=TaskInstanceState(t["state"]),
                    start_date=self._parse_dt(t.get("start_date")),
                    end_date=self._parse_dt(t.get("end_date")),
                )
                for t in tis
            ]

    async def get_dag(self, dag_id: str) -> DagInfo:
        if dag_id not in self._dags:
            raise KeyError(f"DAG not found: {dag_id}")
        return self._dags[dag_id]

    async def list_dags(self, limit: int = 100, offset: int = 0) -> list[DagInfo]:
        return list(self._dags.values())[offset : offset + limit]

    async def get_dag_run(self, dag_id: str, run_id: str) -> DagRunInfo:
        for run in self._runs.get(dag_id, []):
            if run.run_id == run_id:
                return run
        raise KeyError(f"Run not found: {dag_id}/{run_id}")

    async def get_dag_runs(
        self, dag_id: str, limit: int = 25, start_date: datetime | None = None
    ) -> list[DagRunInfo]:
        runs = self._runs.get(dag_id, [])
        if start_date:
            runs = [r for r in runs if r.start_date and r.start_date >= start_date]
        return runs[:limit]

    async def get_task_instances(self, dag_id: str, run_id: str) -> list[TaskInstanceInfo]:
        return self._task_instances.get(run_id, [])

    async def get_task_log(
        self, dag_id: str, run_id: str, task_id: str, try_number: int
    ) -> str:
        return _MOCK_LOG

    async def trigger_dag_run(self, dag_id: str, conf: dict) -> DagRunInfo:
        return DagRunInfo(
            dag_id=dag_id,
            run_id=f"manual__{datetime.now(timezone.utc).isoformat()}",
            state=DagRunState.QUEUED,
        )

    async def retry_task(self, dag_id: str, run_id: str, task_id: str) -> bool:
        return True

    async def clear_task_instances(
        self, dag_id: str, run_id: str, task_ids: list[str]
    ) -> bool:
        return True

    async def apply_dag_fix(
        self, dag_id: str, original_snippet: str, replacement_snippet: str
    ) -> datetime:
        return datetime.now(timezone.utc)

    async def wait_for_dag_reparse(
        self, dag_id: str, since: datetime, timeout_seconds: float = 15.0, poll_interval: float = 2.0
    ) -> bool:
        return True

    async def get_user_permissions(self, user_token: str) -> list[str]:
        if "admin" in user_token.lower():
            return _ADMIN_PERMISSIONS
        if "viewer" in user_token.lower():
            return _VIEWER_PERMISSIONS
        return _ADMIN_PERMISSIONS
