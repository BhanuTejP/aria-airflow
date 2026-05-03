from datetime import datetime, timezone
from assistant_plugin.models.dag_models import (
    DagInfo, DagRunInfo, TaskInstanceInfo, DagRunState, TaskInstanceState,
)


def test_dag_info_fields():
    dag = DagInfo(
        dag_id="my_dag",
        description="A test DAG",
        owners=["alice"],
        tags=["etl"],
        schedule="@daily",
        is_paused=False,
        fileloc="/dags/my_dag.py",
    )
    assert dag.dag_id == "my_dag"
    assert dag.owners == ["alice"]


def test_dag_run_info_state_enum():
    run = DagRunInfo(
        dag_id="my_dag",
        run_id="manual__2026-01-01",
        state=DagRunState.FAILED,
        start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
        end_date=datetime(2026, 1, 1, 1, tzinfo=timezone.utc),
    )
    assert run.state == DagRunState.FAILED


def test_task_instance_duration():
    ti = TaskInstanceInfo(
        dag_id="my_dag",
        run_id="manual__2026-01-01",
        task_id="extract",
        try_number=1,
        state=TaskInstanceState.FAILED,
        start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
        end_date=datetime(2026, 1, 1, 0, 10, tzinfo=timezone.utc),
    )
    assert ti.duration_seconds == 600.0
