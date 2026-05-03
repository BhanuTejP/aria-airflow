from __future__ import annotations

from fastapi import APIRouter, Query

from assistant_plugin.api.dependencies import AppContextDep

router = APIRouter()


@router.get("/failure-rate")
async def failure_rate(
    ctx: AppContextDep,
    window_days: int = Query(default=30, ge=1, le=365),
    limit: int = Query(default=20, ge=1, le=100),
) -> dict:
    stats = await ctx.analytics_service.failure_rate_by_dag(window_days=window_days)
    ranked = sorted(stats, key=lambda s: s.failure_rate, reverse=True)[:limit]
    return {
        "window_days": window_days,
        "results": [s.model_dump() for s in ranked],
    }


@router.get("/instability")
async def instability(
    ctx: AppContextDep,
    window_days: int = Query(default=30),
    limit: int = Query(default=10),
) -> dict:
    ranked = await ctx.analytics_service.rank_by_instability(
        window_days=window_days, limit=limit
    )
    return {"window_days": window_days, "ranked": [s.model_dump() for s in ranked]}
