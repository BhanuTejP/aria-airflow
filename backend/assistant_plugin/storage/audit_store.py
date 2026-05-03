from __future__ import annotations

from abc import ABC, abstractmethod

import aiosqlite

from assistant_plugin.models.audit import AuditRecord


class AuditStore(ABC):
    @abstractmethod
    async def initialize(self) -> None: ...

    @abstractmethod
    async def write(self, record: AuditRecord) -> None: ...

    @abstractmethod
    async def query(
        self, session_id: str | None = None, limit: int = 100
    ) -> list[AuditRecord]: ...

    @abstractmethod
    async def close(self) -> None: ...


class SQLiteAuditStore(AuditStore):
    def __init__(self, db_path: str = "./assistant_audit.db") -> None:
        self._path = db_path
        self._db: aiosqlite.Connection | None = None

    async def initialize(self) -> None:
        self._db = await aiosqlite.connect(self._path)
        await self._db.execute("""
            CREATE TABLE IF NOT EXISTS audit_records (
                record_id TEXT PRIMARY KEY,
                timestamp TEXT NOT NULL,
                session_id TEXT NOT NULL,
                user_id TEXT,
                intent TEXT,
                model_name TEXT,
                latency_ms REAL,
                action_executed INTEGER,
                payload TEXT
            )
        """)
        await self._db.commit()

    async def write(self, record: AuditRecord) -> None:
        assert self._db is not None
        payload = record.model_dump_json()
        await self._db.execute(
            """INSERT OR REPLACE INTO audit_records
               (record_id, timestamp, session_id, user_id, intent, model_name,
                latency_ms, action_executed, payload)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            (
                record.record_id,
                record.timestamp.isoformat(),
                record.session_id,
                record.user_id,
                record.intent,
                record.model_name,
                record.latency_ms,
                int(record.action_executed),
                payload,
            ),
        )
        await self._db.commit()

    async def query(
        self, session_id: str | None = None, limit: int = 100
    ) -> list[AuditRecord]:
        assert self._db is not None
        if session_id:
            cursor = await self._db.execute(
                "SELECT payload FROM audit_records WHERE session_id = ? ORDER BY timestamp DESC LIMIT ?",
                (session_id, limit),
            )
        else:
            cursor = await self._db.execute(
                "SELECT payload FROM audit_records ORDER BY timestamp DESC LIMIT ?",
                (limit,),
            )
        rows = await cursor.fetchall()
        return [AuditRecord.model_validate_json(row[0]) for row in rows]

    async def close(self) -> None:
        if self._db:
            await self._db.close()
