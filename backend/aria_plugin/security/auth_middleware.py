from __future__ import annotations

from urllib.parse import quote

from fastapi.responses import JSONResponse, RedirectResponse
from starlette import status
from starlette.exceptions import HTTPException
from starlette.middleware.base import BaseHTTPMiddleware, RequestResponseEndpoint
from starlette.requests import Request

try:
    from airflow.api_fastapi.core_api.security import resolve_user_from_token
except ImportError:
    resolve_user_from_token = None  # type: ignore[assignment]  # not available outside Airflow runtime

_BYPASS_PATHS = {"/assistant/v1/health"}
_UI_PREFIX = "/assistant/ui"


class AriaAuthMiddleware(BaseHTTPMiddleware):
    async def dispatch(self, request: Request, call_next: RequestResponseEndpoint):
        if request.url.path in _BYPASS_PATHS:
            return await call_next(request)

        token = _extract_token(request)
        request.state.token = token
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
        except Exception:
            return JSONResponse(status_code=500, content={"detail": "Internal server error"})

        return await call_next(request)


def _extract_token(request: Request) -> str | None:
    auth = request.headers.get("Authorization", "")
    if auth.startswith("Bearer "):
        return auth[7:]
    return request.cookies.get("_token") or None
