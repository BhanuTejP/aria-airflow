from __future__ import annotations

from unittest.mock import AsyncMock, patch

import pytest
from fastapi import HTTPException, status
from fastapi.testclient import TestClient
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import PlainTextResponse
from starlette.routing import Route
from starlette.testclient import TestClient as StarletteTestClient


def _make_app():
    from aria_plugin.security.auth_middleware import AriaAuthMiddleware

    async def homepage(request: Request):
        user = getattr(request.state, "user", None)
        return PlainTextResponse(f"ok:{user}")

    async def health(request: Request):
        return PlainTextResponse("healthy")

    app = Starlette(routes=[
        Route("/assistant/v1/health", health),
        Route("/assistant/v1/chat", homepage),
        Route("/assistant/ui/", homepage),
    ])
    app.add_middleware(AriaAuthMiddleware)
    return app


@patch("aria_plugin.security.auth_middleware.resolve_user_from_token", new_callable=AsyncMock)
def test_health_bypasses_auth(mock_resolve):
    client = StarletteTestClient(_make_app(), raise_server_exceptions=False)
    resp = client.get("/assistant/v1/health")
    assert resp.status_code == 200
    assert resp.text == "healthy"
    mock_resolve.assert_not_called()


@patch("aria_plugin.security.auth_middleware.resolve_user_from_token", new_callable=AsyncMock)
def test_valid_cookie_sets_user(mock_resolve):
    mock_resolve.return_value = "user_alice"
    client = StarletteTestClient(_make_app(), raise_server_exceptions=False)
    resp = client.get("/assistant/v1/chat", cookies={"_token": "valid.jwt.token"})
    assert resp.status_code == 200
    assert "user_alice" in resp.text
    mock_resolve.assert_awaited_once_with("valid.jwt.token")


@patch("aria_plugin.security.auth_middleware.resolve_user_from_token", new_callable=AsyncMock)
def test_valid_bearer_sets_user(mock_resolve):
    mock_resolve.return_value = "user_bob"
    client = StarletteTestClient(_make_app(), raise_server_exceptions=False)
    resp = client.get(
        "/assistant/v1/chat",
        headers={"Authorization": "Bearer valid.bearer.token"},
    )
    assert resp.status_code == 200
    mock_resolve.assert_awaited_once_with("valid.bearer.token")


@patch("aria_plugin.security.auth_middleware.resolve_user_from_token", new_callable=AsyncMock)
def test_missing_token_api_returns_401(mock_resolve):
    mock_resolve.side_effect = HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Not authenticated")
    client = StarletteTestClient(_make_app(), raise_server_exceptions=False)
    resp = client.get("/assistant/v1/chat")
    assert resp.status_code == 401
    assert resp.json() == {"detail": "Not authenticated"}


@patch("aria_plugin.security.auth_middleware.resolve_user_from_token", new_callable=AsyncMock)
def test_missing_token_ui_redirects_to_login(mock_resolve):
    mock_resolve.side_effect = HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Not authenticated")
    client = StarletteTestClient(_make_app(), raise_server_exceptions=False, follow_redirects=False)
    resp = client.get("/assistant/ui/")
    assert resp.status_code == 302
    assert "/login" in resp.headers["location"]
    assert "next=" in resp.headers["location"]


@patch("aria_plugin.security.auth_middleware.resolve_user_from_token", new_callable=AsyncMock)
def test_invalid_token_api_returns_403(mock_resolve):
    mock_resolve.side_effect = HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail="Invalid JWT token")
    client = StarletteTestClient(_make_app(), raise_server_exceptions=False)
    resp = client.get("/assistant/v1/chat", cookies={"_token": "bad.token"})
    assert resp.status_code == 403
    assert resp.json() == {"detail": "Invalid JWT token"}
