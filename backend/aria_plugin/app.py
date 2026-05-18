from __future__ import annotations

import logging
import logging.handlers
import os
from contextlib import asynccontextmanager
from datetime import datetime
from pathlib import Path

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

from aria_plugin.config import AssistantSettings, get_settings
from aria_plugin.context import build_app_context
from aria_plugin.security.auth_middleware import AriaAuthMiddleware


def _configure_logging(settings: AssistantSettings) -> None:
    """Wire up the assistant.* logger hierarchy to a dedicated rotating log file."""
    level = getattr(logging, settings.log_level.upper(), logging.INFO)

    log = logging.getLogger("assistant")
    if log.handlers:
        return  # already configured (e.g. plugin reloaded)

    log.setLevel(level)

    formatter = logging.Formatter(
        fmt="%(asctime)s [%(levelname)-8s] %(message)s  [%(name)s]",
        datefmt="%Y-%m-%dT%H:%M:%S",
    )

    # Always log to stderr so output appears in the webserver terminal.
    stream_handler = logging.StreamHandler()
    stream_handler.setFormatter(formatter)
    log.addHandler(stream_handler)

    # Write to $AIRFLOW_HOME/logs/aria/<date>/aria_assistant_<timestamp>.log
    # Date folder makes daily archival easy; timestamp in filename marks each
    # webserver start so restarts create a fresh file within the same day.
    airflow_home = os.environ.get("AIRFLOW_HOME")
    if airflow_home:
        now = datetime.now()
        date_str = now.strftime("%Y-%m-%d")
        ts_str = now.strftime("%Y%m%d_%H%M%S")
        log_dir = Path(airflow_home) / "logs" / "aria" / date_str
        try:
            log_dir.mkdir(parents=True, exist_ok=True)
            log_file = log_dir / f"aria_assistant_{ts_str}.log"
            file_handler = logging.handlers.RotatingFileHandler(
                log_file,
                maxBytes=10 * 1024 * 1024,  # 10 MB — rotates as .1/.2/... if huge
                backupCount=3,
                encoding="utf-8",
            )
            file_handler.setFormatter(formatter)
            log.addHandler(file_handler)
            log.info("[aria] logging to %s (level=%s)", log_file, settings.log_level)
        except OSError as exc:
            log.warning("[aria] could not create log file at %s: %s", log_dir, exc)

    log.propagate = False  # don't double-log via the root logger


@asynccontextmanager
async def lifespan(app: FastAPI):
    settings = get_settings()
    _configure_logging(settings)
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
    app.add_middleware(AriaAuthMiddleware)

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
