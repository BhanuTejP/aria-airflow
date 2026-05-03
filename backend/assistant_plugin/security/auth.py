from __future__ import annotations

from fastapi import Request


def extract_user_token(request: Request) -> str:
    auth = request.headers.get("Authorization", "")
    if auth.startswith("Bearer "):
        return auth[7:]
    return request.cookies.get("session", "")


def extract_user_id(request: Request) -> str:
    return request.headers.get("X-Airflow-User", "unknown")
