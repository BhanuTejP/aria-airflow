from __future__ import annotations

import logging
import re
from dataclasses import dataclass, field
from typing import Any

from aria_plugin.config import AssistantSettings
from aria_plugin.orchestration import heuristic_scorer as hs

log = logging.getLogger("assistant.intent_router")

_GREETING_WORDS = {
    "hi", "hello", "hey", "howdy", "yo", "greetings", "sup", "hiya",
    "thanks", "thank", "you", "bye", "goodbye", "cheers", "cool", "ok",
    "okay", "great", "sure", "good", "morning", "afternoon", "evening",
    "there", "all",
}

# Referential pronouns/demonstratives that only make sense as follow-ups to a prior
# data query ("what are those", "show them", "list the rest"). Short messages
# containing any of these are routed directly to nl_query so the SQL generator
# can resolve the reference from conversation history.
_FOLLOWUP_REFS = {"those", "them", "these", "they", "rest", "remaining", "others"}
_FOLLOWUP_MAX_TOKENS = 6

# Diagnostic words that override the followup shortcut — "why these failed" is
# an investigation question, not a data listing, even though it contains "these".
_FOLLOWUP_DIAGNOSTIC_WORDS = {"why", "fail", "failed", "failing", "error", "broken", "issue", "problem", "cause", "reason"}


_KEYWORD_INTENTS: list[tuple[list[str], str]] = [
    # action_followup: "did it work?" after an executed action — checked first so it
    # beats nl_query/run_investigation on phrases like "did the retry work".
    ([
        "did it work", "did that work", "did it succeed", "did they succeed",
        "did the retry", "did the fix", "is it fixed", "is it resolved",
        "is it working now", "status of the retry", "did it pass",
        "are they running now", "did the tasks retry", "how did it go",
    ], "action_followup"),
    # safe_action: explicit action verbs — ordered before run_investigation so "retry" beats "why"
    ([
        "retry the", "retry failed", "retry all", "retry task",
        "rerun", "trigger the", "trigger dag",
        "clear downstream", "restart the dag", "unpause", "pause the",
        "mark success", "mark as success", "skip task", "kill task",
        "backfill",
    ], "safe_action"),
    # run_investigation: why-questions and root-cause phrases
    ([
        "why did", "why is", "why are", "why was", "why isn't", "why aren't",
        "why these", "why those", "why they", "why this",
        "root cause", "what caused", "what's wrong", "what went wrong",
        "reason for the failure", "reasons for the failure", "reasons for the fail",
        "what are the reasons", "cause of the failure", "cause of the fail",
        "got failed", "these failed", "those failed",
        "investigate", "debug this run",
        # "error logs for X" asks WHY failures happened, not just to view a log file
        "error logs for", "logs for these", "logs for the failure",
    ], "run_investigation"),
    # log_analysis: explicit log-viewing phrases; avoid short substrings like "the log"
    # that false-match inside words like "logic" / "logging" / "logical"
    ([
        "summarize log", "the logs", "log error", "stack trace",
        "log shows", "logs show", "in the log", "show log", "view log",
        "show the log", "check the log", "read the log", "from the log",
    ], "log_analysis"),
    (["frequently", "often fail", "most failures", "most unstable", "failure trend",
      "failure rate", "success rate", "over the last", "historically",
      "flaky", "unreliable dags", "recurring failure",
      "year to date", "ytd", "this quarter", "which tasks fail", "which dags fail"], "cross_run_analytics"),
    (["policy", "convention", "runbook", "best practice", "how should we",
      "known issues", "implementation of", "how is it implemented", "source code",
      "what does this task", "what does this dag"], "knowledge_qa"),
    (["recommend", "what should i do", "next step", "how do i recover",
      "recovery path", "safest", "how to fix", "how to resolve"], "recommendation"),
]

_DEFAULT_INTENT = "nl_query"
_CONFIDENCE_THRESHOLD = 0.70
_VALID_INTENTS = {
    "fact_lookup", "run_investigation", "log_analysis", "cross_run_analytics",
    "recommendation", "knowledge_qa", "safe_action", "nl_query", "general_chat",
    "action_followup",
}

# Referential words that signal the dag_id lives in conversation history, not the message.
# When a dag-requiring intent matches but page_context has no dag_id, we still allow routing
# through if the message is referential — the workflow will extract the dag from history.
_REFERENTIAL_CONTEXT_WORDS = {"these", "those", "they", "this", "it"}


@dataclass
class RoutingResult:
    intent: str
    routing_source: str  # greeting_rule | keyword_rule | heuristic | llm | llm_low_confidence | default
    confidence: float = 1.0


class IntentRouter:
    def __init__(self, settings: AssistantSettings, llm_service: Any | None) -> None:
        self._settings = settings
        self._llm = llm_service

    async def classify(self, message: str, page_context: dict[str, Any], model: str = "", history: list[dict] | None = None) -> RoutingResult:
        msg_stripped = message.strip()
        msg_lower = msg_stripped.lower()
        tokens = set(re.sub(r"[^a-z\s]", "", msg_lower).split())

        # 1 — Fast greeting rule: message tokens are a strict subset of conversational words.
        #     Keeps "hi", "hello there", "thanks!" out of the data pipeline entirely.
        #     Short-but-ambiguous messages ("what can you do?") fall through to LLM.
        is_pure_greeting = bool(tokens) and tokens.issubset(_GREETING_WORDS | {""})
        if is_pure_greeting:
            log.info("[intent_router] routing_source=greeting_rule intent=general_chat message=%r", msg_stripped[:60])
            return RoutingResult(intent="general_chat", routing_source="greeting_rule")

        # 1b — Follow-up referential rule: short messages with pronouns/demonstratives
        #      ("what are those", "show them", "list the rest") only make sense as
        #      follow-ups to a prior data query — route to nl_query so the SQL generator
        #      can resolve the reference from conversation history.
        is_data_followup = (
            len(tokens) <= _FOLLOWUP_MAX_TOKENS
            and bool(tokens & _FOLLOWUP_REFS)
            and not bool(tokens & _FOLLOWUP_DIAGNOSTIC_WORDS)
        )
        if is_data_followup:
            log.info("[intent_router] routing_source=followup_rule intent=nl_query message=%r", msg_stripped[:60])
            return RoutingResult(intent="nl_query", routing_source="followup_rule")

        is_referential = bool(tokens & _REFERENTIAL_CONTEXT_WORDS) and bool(history)

        # 2 — Keyword rules (deterministic, O(n) keywords)
        for keywords, intent in _KEYWORD_INTENTS:
            if any(kw in msg_lower for kw in keywords):
                dag_requiring = {"run_investigation", "log_analysis", "safe_action"}
                if intent in dag_requiring and not page_context.get("dag_id") and not is_referential:
                    log.info(
                        "[intent_router] routing_source=keyword_rule keyword→%s but no dag_id, "
                        "falling back to %s", intent, _DEFAULT_INTENT,
                    )
                    return RoutingResult(intent=_DEFAULT_INTENT, routing_source="keyword_rule", confidence=0.8)
                log.info("[intent_router] routing_source=keyword_rule intent=%s", intent)
                return RoutingResult(intent=intent, routing_source="keyword_rule")

        # 3 — Heuristic scoring: weighted keyword signals across all intent categories.
        #     Routes without LLM when one intent clearly dominates (score >= threshold,
        #     margin >= MARGIN above the second-best). Falls through to LLM if ambiguous.
        scores = hs.score_intents(msg_lower)
        heuristic = hs.pick_intent(scores)
        if heuristic:
            h_intent, h_score = heuristic
            dag_requiring = {"run_investigation", "log_analysis", "safe_action"}
            if h_intent in dag_requiring and not page_context.get("dag_id") and not is_referential:
                log.info(
                    "[intent_router] routing_source=heuristic heuristic→%s but no dag_id, "
                    "falling back to %s (scores: %s)",
                    h_intent, _DEFAULT_INTENT, hs.top_scores_summary(scores),
                )
                return RoutingResult(intent=_DEFAULT_INTENT, routing_source="heuristic", confidence=h_score)
            log.info(
                "[intent_router] routing_source=heuristic intent=%s score=%.2f (scores: %s)",
                h_intent, h_score, hs.top_scores_summary(scores),
            )
            return RoutingResult(intent=h_intent, routing_source="heuristic", confidence=h_score)

        log.debug(
            "[intent_router] heuristic inconclusive, calling LLM (scores: %s)",
            hs.top_scores_summary(scores),
        )

        # 4 — LLM semantic classifier (fallback for ambiguous messages)
        has_llm = self._llm and (
            self._settings.ollama_enabled or self._settings.llm_api_key.get_secret_value()
        )
        if has_llm:
            try:
                classification = await self._llm.route_intent(message, page_context, model=model, history=history)
                intent = classification.intent
                confidence = classification.confidence

                if intent not in _VALID_INTENTS:
                    log.warning(
                        "[intent_router] routing_source=llm returned unknown intent %r, using default", intent,
                    )
                    return RoutingResult(intent=_DEFAULT_INTENT, routing_source="llm", confidence=confidence)

                if confidence < _CONFIDENCE_THRESHOLD:
                    log.info(
                        "[intent_router] routing_source=llm_low_confidence intent=%s confidence=%.2f "
                        "< threshold=%.2f, falling back to %s",
                        intent, confidence, _CONFIDENCE_THRESHOLD, _DEFAULT_INTENT,
                    )
                    return RoutingResult(intent=_DEFAULT_INTENT, routing_source="llm_low_confidence", confidence=confidence)

                dag_requiring = {"run_investigation", "log_analysis", "safe_action"}
                if intent in dag_requiring and not page_context.get("dag_id") and not is_referential:
                    log.info(
                        "[intent_router] routing_source=llm intent=%s but no dag_id, falling back to %s",
                        intent, _DEFAULT_INTENT,
                    )
                    return RoutingResult(intent=_DEFAULT_INTENT, routing_source="llm", confidence=confidence)

                log.info(
                    "[intent_router] routing_source=llm intent=%s confidence=%.2f", intent, confidence,
                )
                return RoutingResult(intent=intent, routing_source="llm", confidence=confidence)

            except Exception as exc:
                log.error("[intent_router] LLM classification failed: %s", exc)

        # 5 — Default: no rule, heuristic, or LLM produced a usable result
        log.info("[intent_router] routing_source=default intent=%s", _DEFAULT_INTENT)
        return RoutingResult(intent=_DEFAULT_INTENT, routing_source="default")
