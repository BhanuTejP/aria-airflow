from __future__ import annotations

from typing import Annotated

from fastapi import Depends, Request

from aria_plugin.context import AppContext
from aria_plugin.security.auth import extract_user_id


def get_app_context(request: Request) -> AppContext:
    return request.app.state.ctx


def get_user_id(request: Request) -> str:
    return extract_user_id(request)


AppContextDep = Annotated[AppContext, Depends(get_app_context)]
UserIdDep = Annotated[str, Depends(get_user_id)]
