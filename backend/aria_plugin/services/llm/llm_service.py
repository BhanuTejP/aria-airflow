from __future__ import annotations

import json
import logging
import re
from dataclasses import dataclass
from typing import Any, AsyncIterator

from aria_plugin.config import AssistantSettings
from aria_plugin.services.llm.adapters.base import LLMAdapter, LLMResponse, PromptPayload
from aria_plugin.services.llm.prompt_service import PromptService

log = logging.getLogger("assistant.llm")

_DEFAULT_INTENT = "nl_query"

_VALID_INTENTS = {
    "nl_query", "fact_lookup", "run_investigation", "log_analysis",
    "cross_run_analytics", "recommendation", "knowledge_qa", "safe_action", "general_chat",
}


@dataclass
class IntentClassification:
    intent: str
    confidence: float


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
            from aria_plugin.services.llm.adapters.ollama_adapter import OllamaAdapter
            return OllamaAdapter(
                base_url=self._settings.ollama_base_url,
                max_tokens=self._settings.ollama_max_tokens,
            )

        import json as _json
        api_key = self._settings.llm_api_key.get_secret_value()
        if not api_key:
            return None
        extra_headers = _json.loads(self._settings.llm_extra_headers or "{}")
        from aria_plugin.services.llm.adapters.openai_adapter import OpenAIAdapter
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
        self, message: str, page_context: dict[str, Any], model: str = "", history: list[dict] | None = None
    ) -> IntentClassification:
        if self._adapter is not None:
            try:
                return await self._llm_classify_intent(message, page_context, model=model, history=history)
            except Exception as exc:
                log.warning("[llm] route_intent LLM call failed: %s", exc)
        return IntentClassification(intent=_DEFAULT_INTENT, confidence=1.0)

    async def _llm_classify_intent(
        self, message: str, page_context: dict[str, Any], model: str = "", history: list[dict] | None = None
    ) -> IntentClassification:
        self._require_adapter()
        effective_model = model or self._effective_default_model()
        allowed = ", ".join(sorted(_VALID_INTENTS))
        history_block = ""
        if history:
            lines = "\n".join(
                f"Human: {h.get('user', '')}\nAria: {h.get('assistant', '')}"
                for h in history[-2:]
            )
            history_block = f"\n\nRecent conversation:\n{lines}"
        prompt = PromptPayload(
            system=(
                f"You classify Apache Airflow assistant queries. Allowed intents: {allowed}.\n\n"
                "Intent rules (apply the FIRST that matches):\n"
                "- general_chat: greetings, thanks, chitchat unrelated to Airflow\n"
                "- safe_action: user wants to PERFORM an action (retry, rerun, trigger, pause, unpause, clear, mark success, backfill)\n"
                "- run_investigation: WHY a specific DAG/task failed, is stuck, or is not working as expected\n"
                "- log_analysis: user wants to read, summarize, or interpret task/DAG logs\n"
                "- cross_run_analytics: trends, rates, or patterns ACROSS multiple runs over time (failure rate, flapping, historically)\n"
                "- recommendation: user wants advice on what action to take next\n"
                "- knowledge_qa: general Airflow concepts, best practices, or 'what is X?' with no specific DAG/run in mind\n"
                "- nl_query: any data question — counts, lists, states, schedules, durations, owners — that can be answered by querying the Airflow DB\n\n"
                "Key distinctions:\n"
                "  'show failed DAGs' → nl_query (listing)\n"
                "  'why did my_dag fail' → run_investigation (root cause)\n"
                "  'which DAGs fail most often' → cross_run_analytics (trend)\n"
                "  'what is a sensor' → knowledge_qa (concept)\n"
                'Reply with JSON only: {"intent": "<label>", "confidence": <0.0-1.0>}'
            ),
            messages=[
                {
                    "role": "user",
                    "content": (
                        (f"Identified entity: dag_id={page_context['dag_id']}\n" if page_context.get("dag_id") else "")
                        + history_block
                        + f"\nQuery: {message}"
                    ),
                }
            ],
        )
        response = await self._adapter.complete(
            prompt, model=effective_model, max_tokens=40
        )
        parsed = self._parse_json_response(response.content)
        intent = str(parsed.get("intent", _DEFAULT_INTENT)).strip().lower()
        confidence = float(parsed.get("confidence", 0.5))
        if intent not in _VALID_INTENTS:
            log.warning("[llm] _llm_classify_intent unknown intent %r, using default", intent)
            intent = _DEFAULT_INTENT
        log.info("[llm] _llm_classify_intent intent=%s confidence=%.2f", intent, confidence)
        return IntentClassification(intent=intent, confidence=confidence)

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
        effective_model = model or self._settings.llm_default_model
        log.info("[llm] call_reasoning intent=%s model=%s", intent, effective_model)
        prompt = self._prompt_service.build_prompt(intent, context, user_message, history)
        response = await self._adapter.complete(  # type: ignore[union-attr]
            prompt, model=effective_model, max_tokens=4096
        )
        log.info("[llm] call_reasoning tokens=%d content=%r", response.completion_tokens, response.content[:300])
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
