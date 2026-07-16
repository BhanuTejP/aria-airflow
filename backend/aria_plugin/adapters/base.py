from __future__ import annotations

from abc import ABC, abstractmethod
from datetime import datetime


class AirflowAuthError(Exception):
    """Raised when an Airflow API call fails due to a missing, invalid, or expired token."""

from aria_plugin.models.dag_models import (
    DagInfo, DagRunInfo, DagRunComparison, DagRunStats, TaskInstanceInfo, TaskStats,
)


class AirflowAdapter(ABC):

    @abstractmethod
    async def get_dag(self, dag_id: str) -> DagInfo: ...

    @abstractmethod
    async def list_dags(self, limit: int = 100, offset: int = 0) -> list[DagInfo]: ...

    @abstractmethod
    async def get_dag_run(self, dag_id: str, run_id: str) -> DagRunInfo: ...

    @abstractmethod
    async def get_dag_runs(
        self, dag_id: str, limit: int = 25, start_date: datetime | None = None
    ) -> list[DagRunInfo]: ...

    @abstractmethod
    async def get_task_instances(self, dag_id: str, run_id: str) -> list[TaskInstanceInfo]: ...

    @abstractmethod
    async def get_task_log(
        self, dag_id: str, run_id: str, task_id: str, try_number: int
    ) -> str: ...

    @abstractmethod
    async def trigger_dag_run(self, dag_id: str, conf: dict) -> DagRunInfo: ...

    @abstractmethod
    async def retry_task(self, dag_id: str, run_id: str, task_id: str) -> bool: ...

    @abstractmethod
    async def clear_task_instances(
        self, dag_id: str, run_id: str, task_ids: list[str]
    ) -> bool: ...

    @abstractmethod
    async def get_user_permissions(self, user_token: str) -> list[str]: ...

    async def get_dag_source(self, dag_id: str) -> str:
        return ""

    async def apply_dag_fix(
        self, dag_id: str, original_snippet: str, replacement_snippet: str
    ) -> datetime:
        """Replace an exact, unique substring of the DAG's source file and write it back,
        returning the UTC write time. Not supported by every adapter — default raises so
        callers get a clear error instead of a silent no-op."""
        raise NotImplementedError(f"DAG source editing is not supported by this adapter for '{dag_id}'.")

    async def wait_for_dag_reparse(
        self, dag_id: str, since: datetime, timeout_seconds: float = 15.0, poll_interval: float = 2.0
    ) -> bool:
        """Poll until Airflow has reparsed the DAG file since `since`. Default: assume
        already current (adapters that can't check this shouldn't block on it)."""
        return True
