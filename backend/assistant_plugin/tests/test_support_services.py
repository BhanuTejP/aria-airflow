import pytest
from assistant_plugin.services.analytics_service import AnalyticsService
from assistant_plugin.services.action_service import ActionService
from assistant_plugin.config import AssistantSettings


async def test_analytics_failure_rate(mock_adapter, settings):
    svc = AnalyticsService(adapter=mock_adapter)
    stats = await svc.failure_rate_by_dag(window_days=30)
    etl = next((s for s in stats if s.dag_id == "etl_daily"), None)
    assert etl is not None
    assert 0.0 <= etl.failure_rate <= 1.0


async def test_analytics_rank_by_instability(mock_adapter):
    svc = AnalyticsService(adapter=mock_adapter)
    ranked = await svc.rank_by_instability(window_days=14, limit=10)
    assert len(ranked) >= 1
    assert ranked[0].failure_rate >= ranked[-1].failure_rate


async def test_action_service_dry_run_retry(mock_adapter, settings):
    svc = ActionService(adapter=mock_adapter, settings=settings)
    plan = await svc.dry_run_retry(
        dag_id="etl_daily",
        run_id="scheduled__2026-05-07T00:00:00+00:00",
        task_ids=["extract_sales_data"],
    )
    assert "extract_sales_data" in plan.affected_task_ids
    assert plan.is_reversible is False


async def test_action_service_dry_run_clear(mock_adapter, settings):
    svc = ActionService(adapter=mock_adapter, settings=settings)
    plan = await svc.dry_run_clear_downstream(
        dag_id="etl_daily",
        run_id="scheduled__2026-05-07T00:00:00+00:00",
        task_ids=["transform_data", "load_warehouse"],
    )
    assert len(plan.affected_task_ids) == 2
