from __future__ import annotations

import re

from assistant_plugin.adapters.base import AirflowAdapter
from assistant_plugin.security.secrets_redactor import SecretsRedactor

_ERROR_MARKERS = re.compile(
    r"(ERROR|CRITICAL|Traceback|Exception|Error:|FAILED|timeout|Connection refused)",
    re.IGNORECASE,
)


class LogService:
    def __init__(
        self,
        adapter: AirflowAdapter,
        secrets_redactor: SecretsRedactor,
    ) -> None:
        self._adapter = adapter
        self._redactor = secrets_redactor

    async def get_task_log(
        self,
        dag_id: str,
        run_id: str,
        task_id: str,
        try_number: int,
    ) -> str:
        raw = await self._adapter.get_task_log(dag_id, run_id, task_id, try_number)
        return self._redactor.redact(raw)

    def extract_snippets(self, log: str, max_chars: int = 3000) -> str:
        lines = log.splitlines()
        selected: list[int] = []
        for i, line in enumerate(lines):
            if _ERROR_MARKERS.search(line):
                for j in range(max(0, i - 2), min(len(lines), i + 5)):
                    if j not in selected:
                        selected.append(j)

        if not selected:
            tail_lines = lines[-50:]
            return "\n".join(tail_lines)[:max_chars]

        snippet = "\n".join(lines[i] for i in sorted(selected))
        return snippet[:max_chars]
