from __future__ import annotations

import difflib
import logging
import re

log = logging.getLogger("assistant.heuristic_scorer")

# Minimum total weight for a single intent to be routed without LLM.
THRESHOLD = 0.30

# Top intent must exceed the second-best by at least this much.
# Prevents routing when two intents score similarly (ambiguous → LLM).
MARGIN = 0.10

# Weighted keyword signals per intent.
# Each entry is (substring, weight). Substrings are matched case-insensitively
# against the lowercased message. Weights are additive — a message can match
# multiple keywords in the same intent category.
#
# Design rules:
#   - High-specificity phrases (e.g. "root cause") get higher weights (0.5–0.8)
#   - Ambiguous single words (e.g. "fail") get low weights (0.2–0.3)
#   - Weights per intent rarely need to exceed 1.0 total to exceed THRESHOLD
_KEYWORDS: dict[str, list[tuple[str, float]]] = {
    "run_investigation": [
        ("why did", 0.6),
        ("why is", 0.6),
        ("why are", 0.5),
        ("why was", 0.6),
        ("why isn't", 0.6),
        ("why aren't", 0.5),
        ("why these", 0.5),
        ("why those", 0.5),
        ("why they", 0.4),
        ("why this", 0.4),
        ("explain why", 0.6),
        ("root cause", 0.7),
        ("what caused", 0.6),
        ("what went wrong", 0.7),
        ("what's wrong", 0.6),
        ("got failed", 0.5),
        ("these failed", 0.4),
        ("those failed", 0.4),
        ("reasons for", 0.5),
        ("reason for", 0.4),
        ("cause of the", 0.5),
        ("what are the reasons", 0.6),
        ("investigate", 0.5),
        ("debug", 0.4),
        # "error logs for X" — asking about logs in the context of a failure is investigation
        ("error logs for", 0.7),
        ("logs for these", 0.6),
        ("logs for the failure", 0.6),
        ("not working", 0.4),
        ("not starting", 0.4),
        ("not finishing", 0.4),
        ("stuck", 0.4),
        ("hanging", 0.4),
        ("broken", 0.3),
        ("failing", 0.3),
        # "fail" removed — too broad, "show failed DAGs" should be nl_query not run_investigation
        ("exception", 0.3),
        ("issue with", 0.3),
    ],
    "log_analysis": [
        ("stack trace", 0.6),
        ("traceback", 0.5),
        ("log error", 0.6),
        ("error log", 0.5),
        ("the log", 0.4),
        ("log show", 0.6),
        ("summarize log", 0.7),
        ("in the log", 0.5),
        ("from the log", 0.5),
        ("log output", 0.5),
        ("show log", 0.5),
        ("view log", 0.5),
    ],
    "cross_run_analytics": [
        ("frequently", 0.4),
        ("often fail", 0.6),
        ("trend", 0.4),
        ("historically", 0.5),
        ("over time", 0.5),
        ("most fail", 0.5),
        ("most unstable", 0.6),
        ("most failures", 0.5),
        ("failure rate", 0.6),
        ("success rate", 0.6),
        ("over the last", 0.4),
        ("last 7 days", 0.5),
        ("last 30 days", 0.5),
        ("last week", 0.4),
        ("last month", 0.4),
        ("last quarter", 0.5),
        ("last year", 0.4),
        ("past month", 0.4),
        ("past week", 0.4),
        ("unstable", 0.4),
        ("unreliable", 0.4),
        ("flaky", 0.5),
        ("keeps failing", 0.5),
        ("keep failing", 0.5),
        ("flapping", 0.6),
        ("intermittent", 0.4),
        ("across runs", 0.5),
        ("compare runs", 0.5),
        ("failure pattern", 0.5),
        ("fail pattern", 0.4),
        ("recurring failure", 0.6),
        ("high failure", 0.5),
        ("failure history", 0.5),
        ("run history", 0.4),
        ("performance over", 0.4),
        ("in the last", 0.3),
        ("since last", 0.3),
        ("from 20", 0.3),          # "from 2025 till date", "from 2026"
        ("year to date", 0.5),
        ("ytd", 0.5),
        ("this quarter", 0.5),
        ("which tasks fail", 0.6),
        ("which dags fail", 0.6),
    ],
    "knowledge_qa": [
        ("best practice", 0.6),
        ("runbook", 0.7),
        ("convention", 0.5),
        ("policy", 0.5),
        ("how should we", 0.6),
        ("what is the standard", 0.6),
        ("what is our", 0.4),
        ("documentation", 0.4),
        # Concept-explanation patterns
        ("what is a dag", 0.8),
        ("what is a task", 0.8),
        ("what is a sensor", 0.8),
        ("what is a schedule", 0.7),
        ("what is a", 0.4),
        ("what is an", 0.4),
        ("what does", 0.4),
        ("how does", 0.4),
        ("difference between", 0.5),
        ("what are xcoms", 0.8),
        ("what are xcom", 0.7),
        ("explain xcoms", 0.7),
        ("explain airflow", 0.6),
        ("what means", 0.4),
    ],
    "recommendation": [
        ("recommend", 0.5),
        ("what should i do", 0.6),
        ("next step", 0.5),
        ("how do i recover", 0.6),
        ("recovery path", 0.6),
        ("safest", 0.5),
        ("what to do", 0.4),
        ("what would you suggest", 0.5),
        ("what do you recommend", 0.6),
        ("should i", 0.3),
        ("best way to", 0.4),
        ("how to fix", 0.4),
        ("how to resolve", 0.5),
    ],
    "action_followup": [
        ("did it work", 0.8),
        ("did that work", 0.7),
        ("did it succeed", 0.7),
        ("did they succeed", 0.7),
        ("did the retry", 0.8),
        ("did the fix", 0.7),
        ("is it fixed", 0.7),
        ("is it resolved", 0.7),
        ("is it working now", 0.7),
        ("status of the retry", 0.7),
        ("did it pass", 0.6),
        ("are they running now", 0.6),
        ("how did it go", 0.6),
    ],
    "safe_action": [
        ("retry the", 0.6),
        ("retry failed", 0.7),
        ("retry all", 0.5),
        ("retry task", 0.5),
        ("rerun", 0.5),
        ("trigger the", 0.5),
        ("trigger dag", 0.6),
        ("run the dag", 0.5),
        ("clear downstream", 0.8),
        ("restart the dag", 0.8),
        ("unpause", 0.7),
        ("pause the", 0.6),
        ("mark success", 0.7),
        ("mark as success", 0.8),
        ("skip task", 0.6),
        ("kill task", 0.7),
        ("backfill", 0.5),
    ],
    "nl_query": [
        # Listing / retrieval verbs
        ("how many", 0.5),
        ("list all", 0.4),
        ("show me", 0.35),
        ("show all", 0.4),
        ("show failed", 0.5),   # keeps "show failed DAGs" out of run_investigation
        ("show running", 0.4),
        ("show paused", 0.4),
        ("find all", 0.35),
        ("get all", 0.35),
        ("give me", 0.3),
        ("what are", 0.3),
        ("tell me", 0.25),
        ("count", 0.4),
        ("total", 0.35),
        # Schedule / status
        ("what is the schedule", 0.6),
        ("what is the status", 0.5),
        ("status of", 0.4),
        ("state of", 0.4),
        ("current state", 0.4),
        # Timing
        ("last run", 0.5),
        ("next run", 0.5),
        ("when did", 0.4),
        ("when will", 0.4),
        ("today", 0.25),
        ("yesterday", 0.3),
        # Entity filters
        ("which dag", 0.4),
        ("all dags", 0.4),
        ("all tasks", 0.35),
        ("active dag", 0.4),
        ("failed dag", 0.5),
        ("failed run", 0.4),
        ("paused dag", 0.4),
        ("running dag", 0.4),
        ("queued", 0.35),
        # Metrics
        ("duration", 0.3),
        ("how long", 0.35),
        # Hour-based recent windows — always listing, not analytics
        ("last 24 hours", 0.5),
        ("past 24 hours", 0.5),
        ("last hour", 0.5),
        ("past hour", 0.4),
        ("failed in the last", 0.5),
        ("hours ago", 0.4),
        # Ownership / metadata
        ("who owns", 0.5),
        ("owners of", 0.4),
        # Scoped queries
        ("tasks in", 0.35),
        ("tasks for", 0.35),
        ("runs for", 0.35),
        ("runs of", 0.35),
        # Summary / overview
        ("summary of", 0.4),
        ("give me a summary", 0.5),
        ("overview of", 0.4),
        # Worker / infrastructure
        ("worker health", 0.6),
        ("worker status", 0.5),
        ("slot pool", 0.5),
        ("pool usage", 0.5),
        ("pool capacity", 0.5),
        ("pool slots", 0.5),
        ("active workers", 0.5),
        ("running workers", 0.5),
    ],
}


# Words that appear in keyword phrases (length >= 4). Built once at import time.
# Used as the correction vocabulary — only words here can be suggested as fixes.
_KEYWORD_VOCAB: frozenset[str] = frozenset(
    word
    for keywords in _KEYWORDS.values()
    for kw, _ in keywords
    for word in kw.split()
    if len(word) >= 4
)


def _normalize_for_scoring(msg_lower: str) -> str:
    """
    Word-level fuzzy correction so common typos don't defeat keyword matching.
    Only corrects words ≥4 chars that are not already in the keyword vocabulary.
    Short words and exact matches pass through unchanged.
    """
    words = re.findall(r'\w+', msg_lower)
    corrected: list[str] = []
    for word in words:
        if len(word) < 4 or word in _KEYWORD_VOCAB:
            corrected.append(word)
        else:
            matches = difflib.get_close_matches(word, _KEYWORD_VOCAB, n=1, cutoff=0.82)
            if matches and matches[0] != word:
                log.debug("typo correction: %r → %r", word, matches[0])
                corrected.append(matches[0])
            else:
                corrected.append(word)
    return " ".join(corrected)


def score_intents(msg_lower: str) -> dict[str, float]:
    """Return the summed keyword weight for each intent against the lowercased message."""
    normalized = _normalize_for_scoring(msg_lower)
    return {
        intent: sum(w for kw, w in keywords if kw in normalized)
        for intent, keywords in _KEYWORDS.items()
    }


def pick_intent(scores: dict[str, float]) -> tuple[str, float] | None:
    """
    Return (intent, score) if one intent clearly dominates, or None if the
    message is too ambiguous to route without the LLM.
    """
    ranked = sorted(scores.items(), key=lambda x: x[1], reverse=True)
    top_intent, top_score = ranked[0]
    if top_score < THRESHOLD:
        return None
    second_score = ranked[1][1] if len(ranked) > 1 else 0.0
    if top_score - second_score < MARGIN - 1e-9:  # epsilon avoids float rounding (0.5-0.4 = 0.0999...)
        return None  # two intents too close → LLM for disambiguation
    return top_intent, top_score


def top_scores_summary(scores: dict[str, float], n: int = 3) -> str:
    """Compact log string showing the top-N scoring intents."""
    ranked = sorted(scores.items(), key=lambda x: x[1], reverse=True)
    return ", ".join(f"{k}={v:.2f}" for k, v in ranked[:n] if v > 0) or "none"
