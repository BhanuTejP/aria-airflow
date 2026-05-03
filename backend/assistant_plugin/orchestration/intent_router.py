from __future__ import annotations

import logging
from typing import Any

from assistant_plugin.config import AssistantSettings

log = logging.getLogger("assistant.intent_router")

# Only route to specialized workflows for clearly non-data intents.
# Everything data/metrics/counts/status goes to nl_query.
_KEYWORD_INTENTS: list[tuple[list[str], str]] = [
    (["retry", "rerun", "trigger", "clear downstream", "restart the dag", "unpause", "pause the dag"], "safe_action"),
    (["why did", "root cause", "what caused", "investigate", "debug this run"], "run_investigation"),
    (["summarize log", "log error", "stack trace", "in the log", "log shows"], "log_analysis"),
    (["policy", "convention", "runbook", "best practice", "how should we"], "knowledge_qa"),
    (["recommend", "what should i do", "next step", "how do i recover"], "recommendation"),
]

_DEFAULT_INTENT = "nl_query"
_VALID_INTENTS = {"fact_lookup", "run_investigation", "log_analysis", "cross_run_analytics",
                  "recommendation", "knowledge_qa", "safe_action", "nl_query"}


class IntentRouter:
    def __init__(self, settings: AssistantSettings, llm_service: Any | None) -> None:
        self._settings = settings
        self._llm = llm_service

    async def classify(self, message: str, page_context: dict[str, Any]) -> str:
        msg_lower = message.lower()

        # Keyword shortcuts for non-data intents only
        for keywords, intent in _KEYWORD_INTENTS:
            if any(kw in msg_lower for kw in keywords):
                dag_requiring = {"run_investigation", "log_analysis", "safe_action"}
                if intent in dag_requiring and not page_context.get("dag_id"):
                    log.info("[intent_router] keyword→%s but no dag_id, falling back to %s", intent, _DEFAULT_INTENT)
                    return _DEFAULT_INTENT
                log.info("[intent_router] keyword match → %s", intent)
                return intent

        # Use LLM classification if available
        has_llm = self._llm and (
            self._settings.ollama_enabled or self._settings.llm_api_key.get_secret_value()
        )
        if has_llm:
            try:
                intent = await self._llm.route_intent(message, page_context)
                if intent not in _VALID_INTENTS:
                    log.warning("[intent_router] LLM returned unknown intent %r, using default", intent)
                    return _DEFAULT_INTENT
                dag_requiring = {"run_investigation", "log_analysis", "safe_action"}
                if intent in dag_requiring and not page_context.get("dag_id"):
                    log.info("[intent_router] LLM→%s but no dag_id, falling back to %s", intent, _DEFAULT_INTENT)
                    return _DEFAULT_INTENT
                log.info("[intent_router] LLM classified → %s", intent)
                return intent
            except Exception as exc:
                log.error("[intent_router] LLM classification failed: %s", exc)

        log.info("[intent_router] default → %s", _DEFAULT_INTENT)
        return _DEFAULT_INTENT
