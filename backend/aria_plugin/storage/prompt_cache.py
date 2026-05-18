from __future__ import annotations

import time


class PromptCache:
    def __init__(self, default_ttl_seconds: int = 300) -> None:
        self._ttl = default_ttl_seconds
        self._store: dict[str, tuple[object, float]] = {}

    def get(self, key: str) -> object | None:
        entry = self._store.get(key)
        if entry is None:
            return None
        value, expires_at = entry
        if time.time() > expires_at:
            del self._store[key]
            return None
        return value

    def set(self, key: str, value: object, ttl_seconds: int | None = None) -> None:
        ttl = ttl_seconds if ttl_seconds is not None else self._ttl
        self._store[key] = (value, time.time() + ttl)

    def invalidate(self, key: str) -> None:
        self._store.pop(key, None)
