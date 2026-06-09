from __future__ import annotations

from datetime import datetime

import httpx

from aria_plugin.adapters.base import AirflowAdapter, AirflowAuthError
from aria_plugin.config import AssistantSettings
from aria_plugin.models.dag_models import (
    DagInfo, DagRunInfo, DagRunState, TaskInstanceInfo, TaskInstanceState,
)


class AirflowRestAdapter(AirflowAdapter):

    def __init__(self, settings: AssistantSettings) -> None:
        self._base = settings.airflow_base_url.rstrip("/")
        self._token = settings.airflow_api_token
        self._client = httpx.AsyncClient(
            base_url=f"{self._base}/api/v1",
            timeout=30.0,
        )

    def _headers(self, user_token: str = "") -> dict[str, str]:
        token = user_token or self._token
        return {"Authorization": f"Bearer {token}"} if token else {}

    def _raise_for_status(self, r: httpx.Response) -> None:
        if r.status_code in (401, 403):
            raise AirflowAuthError(
                f"Airflow API returned HTTP {r.status_code} — your AIRFLOW_API_TOKEN is "
                "invalid or expired. Please update the token in your .env file and restart."
            )
        r.raise_for_status()

    async def get_dag(self, dag_id: str) -> DagInfo:
        r = await self._client.get(f"/dags/{dag_id}", headers=self._headers())
        self._raise_for_status(r)
        data = r.json()
        return DagInfo(
            dag_id=data["dag_id"],
            description=data.get("description", ""),
            owners=data.get("owners", []),
            tags=[t["name"] for t in data.get("tags", [])],
            schedule=data.get("timetable_summary") or data.get("schedule_interval", {}).get("value"),
            is_paused=data.get("is_paused", False),
            fileloc=data.get("fileloc", ""),
        )

    async def list_dags(self, limit: int = 100, offset: int = 0) -> list[DagInfo]:
        r = await self._client.get("/dags", params={"limit": limit, "offset": offset}, headers=self._headers())
        self._raise_for_status(r)
        return [
            DagInfo(
                dag_id=d["dag_id"],
                description=d.get("description", ""),
                owners=d.get("owners", []),
                tags=[t["name"] for t in d.get("tags", [])],
                schedule=d.get("timetable_summary") or (d.get("schedule_interval") or {}).get("value"),
                is_paused=d.get("is_paused", False),
                fileloc=d.get("fileloc", ""),
            )
            for d in r.json().get("dags", [])
        ]

    async def get_dag_run(self, dag_id: str, run_id: str) -> DagRunInfo:
        r = await self._client.get(f"/dags/{dag_id}/dagRuns/{run_id}", headers=self._headers())
        self._raise_for_status(r)
        data = r.json()
        return DagRunInfo(
            dag_id=dag_id,
            run_id=run_id,
            state=DagRunState(data["state"]),
            start_date=data.get("start_date"),
            end_date=data.get("end_date"),
            logical_date=data.get("logical_date"),
        )

    async def get_dag_runs(
        self, dag_id: str, limit: int = 25, start_date: datetime | None = None
    ) -> list[DagRunInfo]:
        params: dict = {"limit": limit, "order_by": "-start_date"}
        if start_date:
            params["start_date_gte"] = start_date.isoformat()
        r = await self._client.get(
            f"/dags/{dag_id}/dagRuns",
            params=params,
            headers=self._headers(),
        )
        self._raise_for_status(r)
        return [
            DagRunInfo(
                dag_id=dag_id,
                run_id=d["dag_run_id"],
                state=DagRunState(d["state"]),
                start_date=d.get("start_date"),
                end_date=d.get("end_date"),
            )
            for d in r.json().get("dag_runs", [])
        ]

    async def get_task_instances(self, dag_id: str, run_id: str) -> list[TaskInstanceInfo]:
        r = await self._client.get(
            f"/dags/{dag_id}/dagRuns/{run_id}/taskInstances",
            headers=self._headers(),
        )
        self._raise_for_status(r)
        return [
            TaskInstanceInfo(
                dag_id=dag_id,
                run_id=run_id,
                task_id=t["task_id"],
                try_number=t.get("try_number", 1),
                state=TaskInstanceState(t.get("state", "none")),
                start_date=t.get("start_date"),
                end_date=t.get("end_date"),
                map_index=t.get("map_index", -1),
            )
            for t in r.json().get("task_instances", [])
        ]

    async def get_task_log(
        self, dag_id: str, run_id: str, task_id: str, try_number: int
    ) -> str:
        r = await self._client.get(
            f"/dags/{dag_id}/dagRuns/{run_id}/taskInstances/{task_id}/logs/{try_number}",
            headers={**self._headers(), "Accept": "text/plain"},
        )
        self._raise_for_status(r)
        return r.text

    async def trigger_dag_run(self, dag_id: str, conf: dict) -> DagRunInfo:
        raise NotImplementedError("Live trigger not yet wired")

    async def retry_task(self, dag_id: str, run_id: str, task_id: str) -> bool:
        raise NotImplementedError("Live retry not yet wired")

    async def clear_task_instances(
        self, dag_id: str, run_id: str, task_ids: list[str]
    ) -> bool:
        raise NotImplementedError("Live clear not yet wired")

    async def get_user_permissions(self, user_token: str) -> list[str]:
        raise NotImplementedError("Permission check not yet wired")
