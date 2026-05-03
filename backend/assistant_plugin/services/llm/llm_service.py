from __future__ import annotations

import json
import logging
import re
from typing import Any, AsyncIterator

from assistant_plugin.config import AssistantSettings
from assistant_plugin.services.llm.adapters.base import LLMAdapter, LLMResponse, PromptPayload
from assistant_plugin.services.llm.prompt_service import PromptService

log = logging.getLogger("assistant.llm")

_KEYWORD_INTENTS: list[tuple[list[str], str]] = [
    (["why did", "why fail", "what failed", "root cause", "failed run", "failed task"], "run_investigation"),
    (["summarize log", "log error", "what error", "stack trace", "in the log"], "log_analysis"),
    (["frequently", "often fail", "trend", "unstable", "most fail", "last 30 days", "last 14 days", "over time"], "cross_run_analytics"),
    (["retry", "rerun", "clear downstream", "trigger", "restart the"], "safe_action"),
    (["what should", "recommend", "next step", "safest", "what to do"], "recommendation"),
    (["policy", "standard", "convention", "runbook", "best practice", "how should", "what is our"], "knowledge_qa"),
]
_DEFAULT_INTENT = "nl_query"


class LLMService:
    def __init__(
        self,
        settings: AssistantSettings,
        adapter: LLMAdapter | None = None,
    ) -> None:
        self._settings = settings
        self._adapter: LLMAdapter | None = adapter if adapter is not None else self._build_adapter()
        self._prompt_service = PromptService()

    def _build_adapter(self) -> LLMAdapter | None:
        if self._settings.ollama_enabled:
            from assistant_plugin.services.llm.adapters.ollama_adapter import OllamaAdapter
            return OllamaAdapter(
                base_url=self._settings.ollama_base_url,
                max_tokens=self._settings.ollama_max_tokens,
            )

        import json as _json
        api_key = self._settings.llm_api_key.get_secret_value()
        if not api_key:
            return None
        extra_headers = _json.loads(self._settings.llm_extra_headers or "{}")
        from assistant_plugin.services.llm.adapters.openai_adapter import OpenAIAdapter
        return OpenAIAdapter(
            api_key=api_key,
            base_url=self._settings.llm_base_url,
            extra_headers=extra_headers,
        )

    def _effective_default_model(self) -> str:
        if self._settings.ollama_enabled:
            return self._settings.ollama_default_model or ""
        return self._settings.llm_default_model

    async def route_intent(
        self, message: str, page_context: dict[str, Any]
    ) -> str:
        msg_lower = message.lower()
        for keywords, intent in _KEYWORD_INTENTS:
            if any(kw in msg_lower for kw in keywords):
                return intent
        if self._adapter is not None:
            try:
                return await self._llm_classify_intent(message, page_context)
            except Exception:
                pass
        return _DEFAULT_INTENT

    async def _llm_classify_intent(
        self, message: str, page_context: dict[str, Any]
    ) -> str:
        self._require_adapter()
        prompt = PromptPayload(
            system="You classify Airflow assistant queries. Reply with exactly one label from: nl_query, run_investigation, log_analysis, cross_run_analytics, recommendation, knowledge_qa, safe_action, fact_lookup. Use nl_query for ANY question about a specific DAG or task — including schedule interval, owner, tags, paused state, task count, run history, failures, durations, counts, statuses, or metrics. Use knowledge_qa ONLY for general Airflow concepts, policies, or best practices with no specific DAG name. No other text.",
            messages=[
                {"role": "user", "content": f"Context: {json.dumps(page_context)}\nQuery: {message}"}
            ],
        )
        response = await self._adapter.complete(
            prompt, model=self._effective_default_model(), max_tokens=20
        )
        label = response.content.strip().lower()
        valid = {"nl_query", "fact_lookup", "run_investigation", "log_analysis", "cross_run_analytics", "recommendation", "knowledge_qa", "safe_action"}
        return label if label in valid else _DEFAULT_INTENT

    def _require_adapter(self) -> None:
        if self._adapter is None:
            raise RuntimeError(
                "LLM adapter is not configured. Set the LLM_API_KEY environment variable."
            )

    async def call_reasoning(
        self,
        intent: str,
        context: dict[str, Any],
        user_message: str,
        history: list[dict] | None = None,
        model: str = "",
    ) -> dict[str, Any]:
        self._require_adapter()
        prompt = self._prompt_service.build_prompt(intent, context, user_message, history)
        response = await self._adapter.complete(  # type: ignore[union-attr]
            prompt, model=model or self._settings.llm_default_model, max_tokens=4096
        )
        return self._parse_json_response(response.content)

    async def call_summary(
        self,
        intent: str,
        context: dict[str, Any],
        user_message: str,
        history: list[dict] | None = None,
        model: str = "",
    ) -> dict[str, Any]:
        self._require_adapter()
        effective_model = model or self._settings.llm_default_model
        log.info("[llm] call_summary intent=%s model=%s", intent, effective_model)
        prompt = self._prompt_service.build_prompt(intent, context, user_message, history)
        response = await self._adapter.complete(  # type: ignore[union-attr]
            prompt, model=effective_model, max_tokens=2048
        )
        log.info("[llm] call_summary tokens=%d content=%r", response.completion_tokens, response.content[:300])
        return self._parse_json_response(response.content)

    async def call_raw(
        self,
        system: str,
        user_message: str,
        model: str = "",
        max_tokens: int = 512,
    ) -> str:
        """Direct LLM call with a custom system prompt. Returns raw string content."""
        self._require_adapter()
        effective_model = model or self._effective_default_model()
        log.info("[llm] call_raw model=%s max_tokens=%d user_message=%r", effective_model, max_tokens, user_message[:200])
        prompt = PromptPayload(system=system, messages=[{"role": "user", "content": user_message}])
        response = await self._adapter.complete(  # type: ignore[union-attr]
            prompt, model=effective_model, max_tokens=max_tokens
        )
        log.info("[llm] call_raw response tokens=%d content=%r", response.completion_tokens, response.content[:300])
        return response.content

    async def stream_response(
        self, intent: str, context: dict[str, Any], user_message: str, model: str = ""
    ) -> AsyncIterator[str]:
        self._require_adapter()
        prompt = self._prompt_service.build_prompt(intent, context, user_message)
        async for chunk in self._adapter.stream(  # type: ignore[union-attr]
            prompt, model=model or self._settings.llm_default_model
        ):
            yield chunk

    def _parse_json_response(self, content: str) -> dict[str, Any]:
        # Try fenced code block first, then raw content, then first {...} object
        match = re.search(r"```(?:json)?\s*([\s\S]+?)\s*```", content)
        if match:
            candidates = [match.group(1)]
        else:
            obj_match = re.search(r"\{[\s\S]*\}", content)
            candidates = [obj_match.group(0) if obj_match else "", content.strip()]

        for candidate in candidates:
            try:
                return json.loads(candidate)
            except json.JSONDecodeError:
                continue

        # Model returned plain text — wrap it so callers always get a dict
        return {"answer": content.strip(), "response_type": "plain_text"}
