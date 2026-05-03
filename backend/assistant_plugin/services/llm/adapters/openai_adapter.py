from __future__ import annotations

import logging
from typing import Any, AsyncIterator

from assistant_plugin.services.llm.adapters.base import LLMResponse, PromptPayload

log = logging.getLogger("assistant.llm.openai")


class OpenAIAdapter:
    def __init__(
        self,
        api_key: str,
        base_url: str | None = None,
        extra_headers: dict | None = None,
    ) -> None:
        from openai import AsyncOpenAI
        self._client = AsyncOpenAI(
            api_key=api_key,
            base_url=base_url,
            default_headers=extra_headers or {},
        )

    async def complete(
        self, prompt: PromptPayload, model: str, **kwargs: Any
    ) -> LLMResponse:
        messages = [{"role": "system", "content": prompt.system}] + prompt.messages
        log.debug("[openai] request model=%s messages=%d", model, len(messages))
        try:
            response = await self._client.chat.completions.create(
                model=model,
                messages=messages,
                max_tokens=kwargs.get("max_tokens", 4096),
            )
        except Exception as exc:
            log.error("[openai] API error model=%s error=%s", model, exc)
            raise
        content = response.choices[0].message.content or ""
        usage = response.usage
        log.debug("[openai] response model=%s prompt_tokens=%d completion_tokens=%d",
                  model, usage.prompt_tokens if usage else 0, usage.completion_tokens if usage else 0)
        return LLMResponse(
            content=content,
            model=model,
            prompt_tokens=usage.prompt_tokens if usage else 0,
            completion_tokens=usage.completion_tokens if usage else 0,
        )

    async def stream(
        self, prompt: PromptPayload, model: str, **kwargs: Any
    ) -> AsyncIterator[str]:
        messages = [{"role": "system", "content": prompt.system}] + prompt.messages
        async with self._client.chat.completions.create(
            model=model,
            messages=messages,
            max_tokens=kwargs.get("max_tokens", 4096),
            stream=True,
        ) as stream:
            async for chunk in stream:
                delta = chunk.choices[0].delta.content or ""
                if delta:
                    yield delta

    def count_tokens(self, text: str) -> int:
        return len(text) // 4
