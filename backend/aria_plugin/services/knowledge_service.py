from __future__ import annotations

import re
from dataclasses import dataclass
from pathlib import Path


@dataclass
class KnowledgeResult:
    title: str
    source: str
    excerpt: str
    score: float


_DEFAULT_KNOWLEDGE_DIR = Path(__file__).parent.parent / "knowledge"


class KnowledgeService:
    def __init__(self, knowledge_dir: Path | None = None) -> None:
        self._dir = knowledge_dir or _DEFAULT_KNOWLEDGE_DIR

    async def search_runbooks(self, query: str, limit: int = 3) -> list[KnowledgeResult]:
        return self._search_markdown(query, limit)

    async def get_faq(self, query: str, limit: int = 3) -> list[KnowledgeResult]:
        return self._search_markdown(query, limit)

    async def retrieve_standards(self, query: str) -> list[KnowledgeResult]:
        return self._search_markdown(query, 5)

    def _search_markdown(self, query: str, limit: int) -> list[KnowledgeResult]:
        if not self._dir.exists():
            return []
        terms = query.lower().split()
        results: list[KnowledgeResult] = []
        for md_file in self._dir.glob("**/*.md"):
            text = md_file.read_text(encoding="utf-8")
            score = sum(text.lower().count(t) for t in terms)
            if score > 0:
                excerpt = self._extract_excerpt(text, terms)
                results.append(KnowledgeResult(
                    title=md_file.stem.replace("_", " ").title(),
                    source=str(md_file.relative_to(self._dir)),
                    excerpt=excerpt,
                    score=float(score),
                ))
        results.sort(key=lambda r: r.score, reverse=True)
        return results[:limit]

    def _extract_excerpt(self, text: str, terms: list[str]) -> str:
        lines = text.splitlines()
        for i, line in enumerate(lines):
            if any(t in line.lower() for t in terms):
                start = max(0, i - 1)
                end = min(len(lines), i + 3)
                return "\n".join(lines[start:end])
        return text[:300]
