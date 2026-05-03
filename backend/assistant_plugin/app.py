from __future__ import annotations

from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from fastapi.staticfiles import StaticFiles

from assistant_plugin.config import get_settings
from assistant_plugin.context import build_app_context


@asynccontextmanager
async def lifespan(app: FastAPI):
    settings = get_settings()
    ctx = await build_app_context(settings)
    app.state.ctx = ctx
    yield
    await ctx.audit_store.close()


def create_app() -> FastAPI:
    app = FastAPI(
        title="Airflow Enterprise Assistant",
        version="1.0.0",
        lifespan=lifespan,
        docs_url="/assistant/docs",
        openapi_url="/assistant/openapi.json",
    )
    app.add_middleware(
        CORSMiddleware,
        allow_origins=["*"],
        allow_methods=["*"],
        allow_headers=["*"],
    )

    from assistant_plugin.api.v1 import router as v1_router

    app.include_router(v1_router, prefix="/v1")

    static_dir = Path(__file__).parent / "static"
    if static_dir.exists():
        app.mount("/ui", StaticFiles(directory=str(static_dir), html=True), name="ui")

    return app
