from __future__ import annotations

import re
from dataclasses import dataclass

from assistant_plugin.models.requests import PageContext


@dataclass
class ResolvedContext:
    page_type: str
    dag_id: str | None
    dag_run_id: str | None
    task_id: str | None
    try_number: int | None
    map_index: int | None


class ContextResolver:
    def resolve(
        self, page_context: PageContext | None, message: str
    ) -> ResolvedContext:
        ctx = page_context or PageContext()
        dag_id = ctx.dag_id or self._extract_dag_id(message)
        run_id = ctx.dag_run_id or self._extract_run_id(message)
        task_id = ctx.task_id or self._extract_task_id(message)
        return ResolvedContext(
            page_type=ctx.page_type,
            dag_id=dag_id,
            dag_run_id=run_id,
            task_id=task_id,
            try_number=ctx.try_number,
            map_index=ctx.map_index,
        )

    def _extract_dag_id(self, message: str) -> str | None:
        match = re.search(r"\bdag[_\s]+id[:\s]+([a-z0-9_]+)", message, re.IGNORECASE)
        return match.group(1) if match else None

    def _extract_run_id(self, message: str) -> str | None:
        match = re.search(r"\brun[_\s]+id[:\s]+(\S+)", message, re.IGNORECASE)
        return match.group(1) if match else None

    def _extract_task_id(self, message: str) -> str | None:
        match = re.search(r"\btask[_\s]+id[:\s]+([a-z0-9_]+)", message, re.IGNORECASE)
        return match.group(1) if match else None
