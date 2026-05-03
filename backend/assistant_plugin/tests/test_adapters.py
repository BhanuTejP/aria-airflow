import pytest
from assistant_plugin.adapters.mock import MockAdapter
from assistant_plugin.models.dag_models import DagRunState, TaskInstanceState


@pytest.fixture
def adapter(dag_fixtures, run_fixtures):
    return MockAdapter(dag_fixtures=dag_fixtures, run_fixtures=run_fixtures)


async def test_mock_get_dag(adapter):
    dag = await adapter.get_dag("etl_daily")
    assert dag.dag_id == "etl_daily"
    assert "data-engineering" in dag.owners


async def test_mock_list_dags(adapter):
    dags = await adapter.list_dags()
    assert len(dags) == 3


async def test_mock_get_dag_run(adapter):
    run = await adapter.get_dag_run("etl_daily", "scheduled__2026-05-07T00:00:00+00:00")
    assert run.state == DagRunState.FAILED


async def test_mock_get_task_instances(adapter):
    tis = await adapter.get_task_instances("etl_daily", "scheduled__2026-05-07T00:00:00+00:00")
    assert len(tis) == 3
    failed = [t for t in tis if t.state == TaskInstanceState.FAILED]
    assert len(failed) == 1
    assert failed[0].task_id == "extract_sales_data"


async def test_mock_get_task_log(adapter):
    log = await adapter.get_task_log("etl_daily", "scheduled__2026-05-07T00:00:00+00:00", "extract_sales_data", 2)
    assert "psycopg2.OperationalError" in log


async def test_mock_get_user_permissions_admin(adapter):
    perms = await adapter.get_user_permissions("admin-token")
    assert "can_read_dag" in perms
    assert "can_edit_dag_run" in perms


async def test_mock_get_user_permissions_viewer(adapter):
    perms = await adapter.get_user_permissions("viewer-token")
    assert "can_read_dag" in perms
    assert "can_edit_dag_run" not in perms
