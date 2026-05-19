from __future__ import annotations

from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

from aria_plugin.config import get_settings
from aria_plugin.context import build_app_context


@asynccontextmanager
async def lifespan(app: FastAPI):
    settings = get_settings()
    ctx = await build_app_context(settings)
    app.state.ctx = ctx
    yield
    await ctx.audit_store.close()


def create_app() -> FastAPI:
    app = FastAPI(
        title="ARIA",
        version="1.0.0",
        lifespan=lifespan,
        docs_url="/docs",
        openapi_url="/openapi.json",
    )
    app.add_middleware(
        CORSMiddleware,
        allow_origins=["*"],
        allow_methods=["*"],
        allow_headers=["*"],
    )

    from aria_plugin.api.v1 import router as v1_router

    app.include_router(v1_router, prefix="/api/v1")

    static_dir = Path(__file__).parent / "static"
    if static_dir.exists():
        @app.get("/", include_in_schema=False)
        async def serve_ui() -> FileResponse:
            return FileResponse(str(static_dir / "index.html"))

        assets_dir = static_dir / "assets"
        if assets_dir.exists():
            app.mount("/assets", StaticFiles(directory=str(assets_dir)), name="assets")

    return app
