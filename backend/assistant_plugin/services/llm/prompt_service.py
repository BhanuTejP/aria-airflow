from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from assistant_plugin.services.llm.adapters.base import PromptPayload

_PROMPTS_DIR = Path(__file__).parent.parent.parent / "prompts"


class PromptService:
    def __init__(self, prompts_dir: Path | None = None) -> None:
        self._dir = prompts_dir or _PROMPTS_DIR
        self._cache: dict[str, str] = {}

    def get_template(self, name: str) -> str:
        if name not in self._cache:
            path = self._dir / f"{name}.md"
            if not path.exists():
                raise FileNotFoundError(f"Prompt template not found: {path}")
            self._cache[name] = path.read_text(encoding="utf-8").strip()
        return self._cache[name]

    def build_prompt(
        self,
        intent: str,
        context: dict[str, Any],
        user_message: str,
        history: list[dict] | None = None,
    ) -> PromptPayload:
        system_text = self.get_template("system")
        domain_text = self.get_template("domain_airflow")
        intent_text = self.get_template(f"intent_{intent}")
        full_system = f"{system_text}\n\n{domain_text}\n\n{intent_text}"

        context_block = f"<airflow_context>\n{json.dumps(context, default=str, indent=2)}\n</airflow_context>"

        messages: list[dict[str, str]] = []
        for exchange in (history or []):
            if "user" in exchange:
                messages.append({"role": "user", "content": exchange["user"]})
            if "assistant" in exchange:
                messages.append({"role": "assistant", "content": exchange["assistant"]})

        messages.append({"role": "user", "content": f"{context_block}\n\n{user_message}"})
        return PromptPayload(system=full_system, messages=messages)
