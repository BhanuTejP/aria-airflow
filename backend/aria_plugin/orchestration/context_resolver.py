from __future__ import annotations

import re
from dataclasses import dataclass

from aria_plugin.models.requests import PageContext

# Context-aware patterns tried in order; first non-excluded match wins.
_DAG_CONTEXT_PATTERNS: list[re.Pattern] = [
    re.compile(r'\bdag[_\s]id[:\s=]+([a-z0-9_]+)', re.IGNORECASE),
    re.compile(r'\b([a-z][a-z0-9]*(?:_[a-z0-9]+)+)\s+dag\b', re.IGNORECASE),
    re.compile(r'\bwhy\s+(?:is|did)\s+([a-z][a-z0-9_]{2,})\s+(?:fail|failing|broken)', re.IGNORECASE),
    re.compile(r'\b(?:debug|investigate)\s+([a-z][a-z0-9_]{2,})\b', re.IGNORECASE),
]

_TASK_CONTEXT_PATTERNS: list[re.Pattern] = [
    re.compile(r'\btask[_\s]id[:\s=]+([a-z0-9_]+)', re.IGNORECASE),
    re.compile(r'\btask\s+([a-z][a-z0-9_]{2,})\b', re.IGNORECASE),
    re.compile(r'\b([a-z][a-z0-9]*(?:_[a-z0-9]+)+)\s+task\b', re.IGNORECASE),
]

# Anything in these sets is NOT a valid entity candidate.
_CONTEXT_PATTERN_EXCLUDED = frozenset({
    "the", "this", "that", "it", "its", "my", "our", "your", "their",
    "a", "an", "all", "any",
    "dag", "run", "task", "pipeline", "workflow", "job", "process",
})
_FIELD_NAMES = frozenset({
    "dag_id", "run_id", "task_id", "dag_run_id", "task_instance",
    "dag_run", "dag_runs", "task_runs", "page_type", "try_number", "map_index",
})

# Suffixes that mark a snake_case token as a task/operator name, not a dag_id.
# Prevents "fail_task" or "load_operator" from being misidentified as a DAG.
_TASK_NAME_SUFFIXES = ("_task", "_operator", "_sensor", "_hook", "_branch", "_trigger")

# Fallback: any snake_case token (word_with_underscores) is almost certainly an ID.
_SNAKE_CASE = re.compile(r'\b([a-z][a-z0-9]*(?:_[a-z0-9]+)+)\b')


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
        msg = message.lower()
        for pattern in _DAG_CONTEXT_PATTERNS:
            m = pattern.search(msg)
            if m:
                candidate = m.group(1)
                if candidate not in _CONTEXT_PATTERN_EXCLUDED:
                    return candidate
        # Fallback: first snake_case token that is not a known field name and
        # does not look like a task/operator name (those end with _task, _operator, etc.).
        for candidate in _SNAKE_CASE.findall(msg):
            if candidate not in _FIELD_NAMES and not candidate.endswith(_TASK_NAME_SUFFIXES):
                return candidate
        return None

    def _extract_run_id(self, message: str) -> str | None:
        m = re.search(r'\brun[_\s]id[:\s=]+(\S+)', message, re.IGNORECASE)
        if not m:
            return None
        value = m.group(1).strip("\"'.,;:")
        return value or None

    def _extract_task_id(self, message: str) -> str | None:
        msg = message.lower()
        for pattern in _TASK_CONTEXT_PATTERNS:
            m = pattern.search(msg)
            if m:
                candidate = m.group(1)
                if candidate not in _CONTEXT_PATTERN_EXCLUDED:
                    return candidate
        # Fallback: snake_case tokens with task-indicator suffixes are task IDs.
        for candidate in _SNAKE_CASE.findall(msg):
            if candidate not in _FIELD_NAMES and candidate.endswith(_TASK_NAME_SUFFIXES):
                return candidate
        return None
