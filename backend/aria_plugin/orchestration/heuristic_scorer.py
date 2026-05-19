from __future__ import annotations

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
        ("root cause", 0.7),
        ("what caused", 0.6),
        ("investigate", 0.5),
        ("debug", 0.4),
        ("not working", 0.4),
        ("broken", 0.3),
        ("failing", 0.3),
        ("fail", 0.2),
        ("error", 0.2),
        ("exception", 0.3),
        ("issue with", 0.2),
    ],
    "log_analysis": [
        ("stack trace", 0.6),
        ("traceback", 0.5),
        ("log error", 0.6),
        ("the log", 0.4),
        ("log show", 0.6),
        ("summarize log", 0.7),
        ("in the log", 0.5),
        ("from the log", 0.5),
        ("log output", 0.5),
    ],
    "cross_run_analytics": [
        ("frequently", 0.4),
        ("often fail", 0.6),
        ("trend", 0.4),
        ("historically", 0.5),
        ("over time", 0.5),
        ("most fail", 0.5),
        ("failure rate", 0.6),
        ("over the last", 0.4),
        ("unstable", 0.4),
        ("keeps failing", 0.4),
        ("keep failing", 0.4),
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
    ],
    "safe_action": [
        ("retry the", 0.6),
        ("rerun", 0.5),
        ("trigger the", 0.5),
        ("clear downstream", 0.8),
        ("restart the dag", 0.8),
        ("unpause", 0.7),
        ("pause the", 0.6),
    ],
    "nl_query": [
        ("how many", 0.5),
        ("list all", 0.4),
        ("show me", 0.35),
        ("count", 0.4),
        ("what is the schedule", 0.6),
        ("what is the status", 0.5),
        ("last run", 0.5),
        ("when did", 0.4),
        ("which dag", 0.4),
        ("active dag", 0.4),
        ("current state", 0.4),
        ("duration", 0.3),
    ],
}


def score_intents(msg_lower: str) -> dict[str, float]:
    """Return the summed keyword weight for each intent against the lowercased message."""
    return {
        intent: sum(w for kw, w in keywords if kw in msg_lower)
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
