from __future__ import annotations

import json
import re
from typing import Any


class StructuredOutputValidator:
    def __init__(self, llm_service: Any | None) -> None:
        self._llm = llm_service

    def parse_or_repair(self, raw: str, intent: str) -> dict[str, Any]:
        cleaned = self._strip_fences(raw)
        try:
            return json.loads(cleaned)
        except json.JSONDecodeError:
            return self._fallback(raw)

    def _strip_fences(self, text: str) -> str:
        match = re.search(r"```(?:json)?\s*([\s\S]+?)\s*```", text)
        return match.group(1) if match else text.strip()

    def _fallback(self, raw: str) -> dict[str, Any]:
        return {
            "summary": "Response could not be parsed as structured JSON.",
            "answer": raw[:2000],
            "confidence": "low",
        }
