from __future__ import annotations

from typing import Annotated

from fastapi import Depends, Request

from assistant_plugin.context import AppContext
from assistant_plugin.security.auth import extract_user_id, extract_user_token


def get_app_context(request: Request) -> AppContext:
    return request.app.state.ctx


def get_user_token(request: Request) -> str:
    return extract_user_token(request)


def get_user_id(request: Request) -> str:
    return extract_user_id(request)


AppContextDep = Annotated[AppContext, Depends(get_app_context)]
UserTokenDep = Annotated[str, Depends(get_user_token)]
UserIdDep = Annotated[str, Depends(get_user_id)]
