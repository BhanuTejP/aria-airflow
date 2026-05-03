from __future__ import annotations

from typing import Any

from assistant_plugin.config import AssistantSettings
from assistant_plugin.services.llm.prompt_service import PromptService
from assistant_plugin.services.llm.adapters.base import PromptPayload


class PromptAssembler:
    def __init__(self, settings: AssistantSettings) -> None:
        self._settings = settings
        self._prompt_service = PromptService()

    def assemble(
        self,
        intent: str,
        context: dict[str, Any],
        user_message: str,
        history: list[dict] | None = None,
    ) -> PromptPayload:
        return self._prompt_service.build_prompt(intent, context, user_message, history)
