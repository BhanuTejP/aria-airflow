from __future__ import annotations

from fastapi import APIRouter, Query

from assistant_plugin.api.dependencies import AppContextDep
from assistant_plugin.models.requests import PageContext

router = APIRouter()


@router.get("")
async def resolve_context(
    ctx: AppContextDep,
    dag_id: str | None = Query(default=None),
    run_id: str | None = Query(default=None),
    task_id: str | None = Query(default=None),
    page_type: str = Query(default="nav"),
) -> dict:
    page_ctx = PageContext(
        page_type=page_type, dag_id=dag_id, dag_run_id=run_id, task_id=task_id
    )
    result: dict = {"page_context": page_ctx.model_dump()}
    if dag_id:
        try:
            dag = await ctx.dag_service.get_dag(dag_id)
            result["dag"] = {
                "dag_id": dag.dag_id,
                "description": dag.description,
                "owners": dag.owners,
            }
        except Exception:
            result["dag"] = None
    return result
