"""In-process pub/sub hub for streaming background action progress (Phase 3).

The background poller publishes progress events for an executed action; the SSE
endpoint subscribes and forwards them to the client. Design notes:

  - **Owner-scoped.** A channel records the user_id that approved the action;
    ``subscribe`` refuses a mismatched user so progress can't leak across users
    (the session id is client-generated and otherwise unauthenticated).
  - **Retained history.** The poller usually publishes its first event before the
    client connects, so each channel keeps the events seen so far and replays them
    to a new subscriber. This makes the stream correct regardless of connect timing.
  - **Single process only.** Backed by ``asyncio.Queue`` in memory — fine for the
    in-memory/single-worker deployment. A multi-worker rollout would back this with
    Redis pub/sub (out of scope here; the interface stays the same).

A terminal event carries ``{"done": True}``; subscribers stop when they see it.
"""
from __future__ import annotations

import asyncio
import logging
import time

log = logging.getLogger("assistant.action_progress")

_MAX_RETAINED = 50
_CHANNEL_TTL_SECONDS = 1800  # drop idle channels after 30 min


class _Channel:
    def __init__(self, owner_user_id: str) -> None:
        self.owner_user_id = owner_user_id
        self.history: list[dict] = []
        self.subscribers: set[asyncio.Queue] = set()
        self.done = False
        self.updated_at = time.time()


class ActionProgressHub:
    def __init__(self) -> None:
        self._channels: dict[str, _Channel] = {}

    def _evict_expired(self) -> None:
        now = time.time()
        stale = [sid for sid, ch in self._channels.items() if now - ch.updated_at > _CHANNEL_TTL_SECONDS]
        for sid in stale:
            del self._channels[sid]

    def start(self, session_id: str, owner_user_id: str) -> None:
        """Open (or reset) a channel for a freshly executed action."""
        self._evict_expired()
        self._channels[session_id] = _Channel(owner_user_id)
        log.info("[action_progress] channel opened session=%s owner=%s", session_id, owner_user_id)

    def publish(self, session_id: str, event: dict) -> None:
        ch = self._channels.get(session_id)
        if ch is None:
            return
        ch.updated_at = time.time()
        ch.history.append(event)
        if len(ch.history) > _MAX_RETAINED:
            ch.history = ch.history[-_MAX_RETAINED:]
        if event.get("done"):
            ch.done = True
        for q in list(ch.subscribers):
            q.put_nowait(event)

    def subscribe(self, session_id: str, user_id: str) -> asyncio.Queue | None:
        """Return a queue pre-seeded with retained history, or None if the channel
        is absent or owned by another user."""
        ch = self._channels.get(session_id)
        if ch is None:
            return None
        if ch.owner_user_id not in ("", user_id):
            log.warning(
                "[action_progress] subscribe denied session=%s owner=%s requester=%s",
                session_id, ch.owner_user_id, user_id,
            )
            return None
        q: asyncio.Queue = asyncio.Queue()
        for event in ch.history:
            q.put_nowait(event)
        ch.subscribers.add(q)
        return q

    def unsubscribe(self, session_id: str, queue: asyncio.Queue) -> None:
        ch = self._channels.get(session_id)
        if ch is not None:
            ch.subscribers.discard(queue)

    def is_done(self, session_id: str) -> bool:
        ch = self._channels.get(session_id)
        return ch is None or ch.done
