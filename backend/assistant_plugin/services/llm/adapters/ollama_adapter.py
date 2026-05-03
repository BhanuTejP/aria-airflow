from __future__ import annotations

from typing import Any, AsyncIterator

import httpx

from assistant_plugin.services.llm.adapters.base import LLMResponse, PromptPayload


class OllamaAdapter:
    """LLM adapter for a locally running Ollama server.

    Ollama exposes an OpenAI-compatible endpoint at /v1 and its own model
    discovery API at /api/tags. No API key is required.
    """

    def __init__(self, base_url: str = "http://localhost:11434", max_tokens: int = 1024) -> None:
        from openai import AsyncOpenAI

        self._base_url = base_url.rstrip("/")
        self._max_tokens = max_tokens
        self._client = AsyncOpenAI(
            api_key="ollama",  # required by SDK; ignored by Ollama
            base_url=f"{self._base_url}/v1",
        )

    async def complete(
        self, prompt: PromptPayload, model: str, **kwargs: Any
    ) -> LLMResponse:
        messages = [{"role": "system", "content": prompt.system}] + prompt.messages
        max_tokens = min(kwargs.get("max_tokens", self._max_tokens), self._max_tokens)
        response = await self._client.chat.completions.create(
            model=model,
            messages=messages,
            max_tokens=max_tokens,
        )
        content = response.choices[0].message.content or ""
        usage = response.usage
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
        max_tokens = min(kwargs.get("max_tokens", self._max_tokens), self._max_tokens)
        async with self._client.chat.completions.create(
            model=model,
            messages=messages,
            max_tokens=max_tokens,
            stream=True,
        ) as stream:
            async for chunk in stream:
                delta = chunk.choices[0].delta.content or ""
                if delta:
                    yield delta

    def count_tokens(self, text: str) -> int:
        return len(text) // 4

    async def list_models(self) -> list[dict[str, str]]:
        """Return models available on the local Ollama server."""
        async with httpx.AsyncClient(timeout=5.0) as client:
            response = await client.get(f"{self._base_url}/api/tags")
            response.raise_for_status()
            data = response.json()
        return [
            {"id": m["name"], "label": m["name"]}
            for m in data.get("models", [])
        ]

    async def is_reachable(self) -> bool:
        """Quick health check — returns False if the server is not running."""
        try:
            async with httpx.AsyncClient(timeout=3.0) as client:
                r = await client.get(f"{self._base_url}/api/tags")
                return r.status_code == 200
        except Exception:
            return False
