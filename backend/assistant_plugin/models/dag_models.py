from __future__ import annotations

from datetime import datetime
from enum import Enum
from typing import Any

from pydantic import BaseModel, Field


class DagRunState(str, Enum):
    QUEUED = "queued"
    RUNNING = "running"
    SUCCESS = "success"
    FAILED = "failed"
    SKIPPED = "skipped"


class TaskInstanceState(str, Enum):
    QUEUED = "queued"
    RUNNING = "running"
    SUCCESS = "success"
    FAILED = "failed"
    UP_FOR_RETRY = "up_for_retry"
    UP_FOR_RESCHEDULE = "up_for_reschedule"
    UPSTREAM_FAILED = "upstream_failed"
    SKIPPED = "skipped"
    DEFERRED = "deferred"
    REMOVED = "removed"
    SCHEDULED = "scheduled"


class DagInfo(BaseModel):
    dag_id: str
    description: str = ""
    owners: list[str] = Field(default_factory=list)
    tags: list[str] = Field(default_factory=list)
    schedule: str | None = None
    is_paused: bool = False
    fileloc: str = ""
    last_parsed_time: datetime | None = None
    next_dagrun: datetime | None = None
    extra: dict[str, Any] = Field(default_factory=dict)


class DagRunInfo(BaseModel):
    dag_id: str
    run_id: str
    state: DagRunState
    start_date: datetime | None = None
    end_date: datetime | None = None
    logical_date: datetime | None = None
    conf: dict[str, Any] = Field(default_factory=dict)
    note: str = ""

    @property
    def duration_seconds(self) -> float | None:
        if self.start_date and self.end_date:
            return (self.end_date - self.start_date).total_seconds()
        return None


class TaskInstanceInfo(BaseModel):
    dag_id: str
    run_id: str
    task_id: str
    try_number: int = 1
    state: TaskInstanceState
    start_date: datetime | None = None
    end_date: datetime | None = None
    hostname: str = ""
    map_index: int = -1
    note: str = ""

    @property
    def duration_seconds(self) -> float | None:
        if self.start_date and self.end_date:
            return (self.end_date - self.start_date).total_seconds()
        return None

    @property
    def is_mapped(self) -> bool:
        return self.map_index >= 0


class DagRunComparison(BaseModel):
    dag_id: str
    current_run_id: str
    reference_run_id: str
    new_failures: list[str] = Field(default_factory=list)
    recovered_tasks: list[str] = Field(default_factory=list)
    duration_delta_seconds: float | None = None
    state_changes: dict[str, tuple[str, str]] = Field(default_factory=dict)


class DagRunStats(BaseModel):
    dag_id: str
    total_runs: int
    success_count: int
    failed_count: int
    running_count: int
    failure_rate: float
    avg_duration_seconds: float | None = None
    window_days: int = 30


class TaskStats(BaseModel):
    dag_id: str
    task_id: str
    total_instances: int
    failure_count: int
    timeout_count: int
    failure_rate: float
    avg_duration_seconds: float | None = None
    p95_duration_seconds: float | None = None
