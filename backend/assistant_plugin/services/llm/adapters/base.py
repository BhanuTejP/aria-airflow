from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, AsyncIterator, Protocol, runtime_checkable


@dataclass
class PromptPayload:
    system: str
    messages: list[dict[str, str]]
    extra: dict[str, Any] = field(default_factory=dict)


@dataclass
class LLMResponse:
    content: str
    model: str
    prompt_tokens: int = 0
    completion_tokens: int = 0
    cached_tokens: int = 0


@runtime_checkable
class LLMAdapter(Protocol):
    async def complete(
        self, prompt: PromptPayload, model: str, **kwargs: Any
    ) -> LLMResponse: ...

    async def stream(
        self, prompt: PromptPayload, model: str, **kwargs: Any
    ) -> AsyncIterator[str]: ...

    def count_tokens(self, text: str) -> int: ...
