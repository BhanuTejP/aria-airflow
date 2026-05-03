import pytest
from assistant_plugin.services.dag_service import DagService
from assistant_plugin.services.dag_run_service import DagRunService
from assistant_plugin.services.task_service import TaskService
from assistant_plugin.services.log_service import LogService
from assistant_plugin.models.dag_models import TaskInstanceState
from assistant_plugin.security.secrets_redactor import SecretsRedactor


async def test_dag_service_get_dag(mock_adapter):
    svc = DagService(adapter=mock_adapter)
    dag = await svc.get_dag("etl_daily")
    assert dag.dag_id == "etl_daily"


async def test_dag_service_get_dag_not_found(mock_adapter):
    svc = DagService(adapter=mock_adapter)
    with pytest.raises(KeyError):
        await svc.get_dag("nonexistent_dag")


async def test_dag_run_service_get_run(mock_adapter):
    svc = DagRunService(adapter=mock_adapter)
    run = await svc.get_run("etl_daily", "scheduled__2026-05-07T00:00:00+00:00")
    assert run.state.value == "failed"


async def test_dag_run_service_last_successful_run(mock_adapter):
    svc = DagRunService(adapter=mock_adapter)
    run = await svc.get_last_successful_run("etl_daily")
    assert run is not None
    assert run.state.value == "success"


async def test_task_service_get_failed_tasks(mock_adapter):
    svc = TaskService(adapter=mock_adapter)
    failed = await svc.get_failed_tasks("etl_daily", "scheduled__2026-05-07T00:00:00+00:00")
    assert len(failed) == 1
    assert failed[0].task_id == "extract_sales_data"


async def test_task_service_get_upstream_blockers(mock_adapter):
    svc = TaskService(adapter=mock_adapter)
    blockers = await svc.get_upstream_blockers("etl_daily", "scheduled__2026-05-07T00:00:00+00:00")
    assert any(t.state == TaskInstanceState.UPSTREAM_FAILED for t in blockers)


async def test_log_service_extract_snippets(mock_adapter):
    redactor = SecretsRedactor()
    svc = LogService(adapter=mock_adapter, secrets_redactor=redactor)
    log = await svc.get_task_log("etl_daily", "scheduled__2026-05-07T00:00:00+00:00", "extract_sales_data", 2)
    snippets = svc.extract_snippets(log, max_chars=2000)
    assert "psycopg2.OperationalError" in snippets
