from __future__ import annotations

from urllib.parse import quote

from fastapi import HTTPException, status
from fastapi.responses import JSONResponse, RedirectResponse
from starlette.middleware.base import BaseHTTPMiddleware
from starlette.requests import Request

from airflow.api_fastapi.core_api.security import resolve_user_from_token

_BYPASS_PATHS = {"/assistant/v1/health"}
_UI_PREFIX = "/assistant/ui"


class AriaAuthMiddleware(BaseHTTPMiddleware):
    async def dispatch(self, request: Request, call_next):
        if request.url.path in _BYPASS_PATHS:
            return await call_next(request)

        token = _extract_token(request)
        try:
            request.state.user = await resolve_user_from_token(token)
        except HTTPException as exc:
            if request.url.path.startswith(_UI_PREFIX):
                next_url = quote(str(request.url), safe="")
                return RedirectResponse(url=f"/login?next={next_url}", status_code=302)
            return JSONResponse(
                status_code=exc.status_code,
                content={"detail": exc.detail},
            )

        return await call_next(request)


def _extract_token(request: Request) -> str | None:
    auth = request.headers.get("Authorization", "")
    if auth.startswith("Bearer "):
        return auth[7:]
    return request.cookies.get("_token") or None
