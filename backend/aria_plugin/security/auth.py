from __future__ import annotations

from starlette.requests import Request


def extract_user_id(request: Request) -> str:
    user = getattr(request.state, "user", None)
    if user is None:
        return "unknown"
    return getattr(user, "get_id", lambda: str(user))()
