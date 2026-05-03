from __future__ import annotations

from assistant_plugin.models.audit import AuditRecord
from assistant_plugin.storage.audit_store import AuditStore


class AuditService:
    def __init__(self, audit_store: AuditStore) -> None:
        self._store = audit_store

    async def log_request(self, record: AuditRecord) -> None:
        await self._store.write(record)

    async def log_action(self, record: AuditRecord) -> None:
        await self._store.write(record)

    async def log_llm_call(self, record: AuditRecord) -> None:
        await self._store.write(record)

    async def query_audit_trail(
        self, session_id: str | None = None, limit: int = 100
    ) -> list[AuditRecord]:
        return await self._store.query(session_id=session_id, limit=limit)
