from __future__ import annotations

import json
import logging
import time
from abc import ABC, abstractmethod
from uuid import uuid4

log = logging.getLogger("assistant.session_store")


class SessionStore(ABC):
    @abstractmethod
    def get(self, session_id: str, key: str) -> object | None: ...

    @abstractmethod
    def set(self, session_id: str, key: str, value: object) -> None: ...

    @abstractmethod
    def get_history(self, session_id: str) -> list[dict]: ...

    @abstractmethod
    def append_exchange(self, session_id: str, exchange: dict) -> None: ...

    @abstractmethod
    def store_confirmation_token(
        self, session_id: str, payload: dict, ttl_seconds: int
    ) -> str: ...

    @abstractmethod
    def consume_confirmation_token(
        self, session_id: str, token: str
    ) -> dict | None: ...

    @abstractmethod
    def set_pending_action(
        self, session_id: str, action: dict, ttl_seconds: int
    ) -> None: ...

    @abstractmethod
    def get_pending_action(self, session_id: str) -> dict | None: ...

    @abstractmethod
    def clear_pending_action(self, session_id: str) -> None: ...


class InMemorySessionStore(SessionStore):
    def __init__(self, max_exchanges: int = 20, ttl_seconds: int = 7200) -> None:
        self._max_exchanges = max_exchanges
        self._ttl = ttl_seconds
        self._data: dict[str, dict] = {}

    def _ensure_session(self, session_id: str) -> dict:
        now = time.time()
        # Evict expired sessions to prevent unbounded memory growth.
        expired = [sid for sid, d in self._data.items() if now - d.get("_ts", 0) > self._ttl]
        for sid in expired:
            del self._data[sid]
        if session_id not in self._data:
            self._data[session_id] = {"_ts": now, "history": [], "tokens": {}}
        self._data[session_id]["_ts"] = now
        return self._data[session_id]

    def get(self, session_id: str, key: str) -> object | None:
        return self._data.get(session_id, {}).get(key)

    def set(self, session_id: str, key: str, value: object) -> None:
        sess = self._ensure_session(session_id)
        sess[key] = value

    def get_history(self, session_id: str) -> list[dict]:
        return self._data.get(session_id, {}).get("history", [])

    def append_exchange(self, session_id: str, exchange: dict) -> None:
        sess = self._ensure_session(session_id)
        history: list[dict] = sess["history"]
        history.append(exchange)
        if len(history) > self._max_exchanges:
            sess["history"] = history[-self._max_exchanges:]

    def store_confirmation_token(
        self, session_id: str, payload: dict, ttl_seconds: int = 300
    ) -> str:
        sess = self._ensure_session(session_id)
        token = uuid4().hex
        sess["tokens"][token] = (payload, time.time() + ttl_seconds)
        return token

    def consume_confirmation_token(
        self, session_id: str, token: str
    ) -> dict | None:
        sess = self._data.get(session_id, {})
        entry = sess.get("tokens", {}).pop(token, None)
        if entry is None:
            return None
        payload, expires_at = entry
        if time.time() > expires_at:
            return None
        return payload

    def set_pending_action(
        self, session_id: str, action: dict, ttl_seconds: int = 300
    ) -> None:
        sess = self._ensure_session(session_id)
        sess["pending_action"] = (action, time.time() + ttl_seconds)

    def get_pending_action(self, session_id: str) -> dict | None:
        entry = self._data.get(session_id, {}).get("pending_action")
        if entry is None:
            return None
        action, expires_at = entry
        if time.time() > expires_at:
            # Expired pending actions are treated as absent and dropped lazily.
            self._data[session_id].pop("pending_action", None)
            return None
        return action

    def clear_pending_action(self, session_id: str) -> None:
        sess = self._data.get(session_id)
        if sess is not None:
            sess.pop("pending_action", None)


class RedisSessionStore(SessionStore):
    """Redis-backed session store. Requires the `redis` package."""

    _HISTORY_SUFFIX = ":history"
    _TOKEN_SUFFIX = ":token:"
    _KV_SUFFIX = ":kv:"
    _PENDING_SUFFIX = ":pending_action"

    def __init__(
        self,
        url: str = "redis://localhost:6379/0",
        max_exchanges: int = 20,
        ttl_seconds: int = 86400,
    ) -> None:
        import redis as redis_lib
        self._r = redis_lib.from_url(url, decode_responses=True)
        self._max_exchanges = max_exchanges
        self._ttl = ttl_seconds
        log.info("[session_store] RedisSessionStore connected to %s", url)

    def _hkey(self, session_id: str) -> str:
        return f"aria:session:{session_id}{self._HISTORY_SUFFIX}"

    def _kkey(self, session_id: str, key: str) -> str:
        return f"aria:session:{session_id}{self._KV_SUFFIX}{key}"

    def _tkey(self, session_id: str, token: str) -> str:
        return f"aria:session:{session_id}{self._TOKEN_SUFFIX}{token}"

    def _pkey(self, session_id: str) -> str:
        return f"aria:session:{session_id}{self._PENDING_SUFFIX}"

    def get(self, session_id: str, key: str) -> object | None:
        val = self._r.get(self._kkey(session_id, key))
        return json.loads(val) if val is not None else None

    def set(self, session_id: str, key: str, value: object) -> None:
        self._r.setex(self._kkey(session_id, key), self._ttl, json.dumps(value))

    def get_history(self, session_id: str) -> list[dict]:
        raw = self._r.lrange(self._hkey(session_id), 0, -1)
        return [json.loads(r) for r in raw]

    def append_exchange(self, session_id: str, exchange: dict) -> None:
        key = self._hkey(session_id)
        self._r.rpush(key, json.dumps(exchange))
        self._r.ltrim(key, -self._max_exchanges, -1)
        self._r.expire(key, self._ttl)

    def store_confirmation_token(
        self, session_id: str, payload: dict, ttl_seconds: int = 300
    ) -> str:
        token = uuid4().hex
        self._r.setex(self._tkey(session_id, token), ttl_seconds, json.dumps(payload))
        return token

    def consume_confirmation_token(
        self, session_id: str, token: str
    ) -> dict | None:
        key = self._tkey(session_id, token)
        val = self._r.getdel(key)
        return json.loads(val) if val is not None else None

    def set_pending_action(
        self, session_id: str, action: dict, ttl_seconds: int = 300
    ) -> None:
        self._r.setex(self._pkey(session_id), ttl_seconds, json.dumps(action))

    def get_pending_action(self, session_id: str) -> dict | None:
        val = self._r.get(self._pkey(session_id))
        return json.loads(val) if val is not None else None

    def clear_pending_action(self, session_id: str) -> None:
        self._r.delete(self._pkey(session_id))
