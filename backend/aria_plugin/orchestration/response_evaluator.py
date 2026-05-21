from __future__ import annotations

# Keywords in the user's question that signal a diagnostic/investigation intent.
_INVESTIGATION_SIGNALS = frozenset({
    "why", "reason", "reasons", "cause", "causes",
    "what went wrong", "what's wrong", "what caused",
    "explain why", "root cause",
    # Phrase-level signals — survive typos in the preceding word
    # ("resaon for failure" still contains "for failure")
    "for failure", "for the failure", "of failure", "of the failure",
    "for failing", "behind the failure",
})

# Keywords that indicate the answer actually contains diagnostic content
# (task failures, log excerpts, error messages) rather than just metadata.
_DIAGNOSTIC_CONTENT_SIGNALS = frozenset({
    "error", "exception", "traceback", "failed task", "task failed",
    "upstream_failed", "log", "timeout", "memory", "import error",
    "connection", "permission", "exit code", "killed",
    "likely root cause", "failure category", "resolution",
    "try_number", "task_id",
})


def is_investigation_question(message: str) -> bool:
    msg = message.lower()
    return any(sig in msg for sig in _INVESTIGATION_SIGNALS)


def has_diagnostic_content(answer: str) -> bool:
    ans = answer.lower()
    return any(sig in ans for sig in _DIAGNOSTIC_CONTENT_SIGNALS)


def should_escalate_to_investigation(intent: str, message: str, answer: str) -> bool:
    """Return True when nl_query/fact_lookup answered an investigation question with only metadata.

    Catches routing gaps where "why/reasons/cause" questions slip through to data
    workflows that return DAG metadata instead of task logs and failure analysis.
    """
    if intent not in ("nl_query", "fact_lookup"):
        return False
    if not is_investigation_question(message):
        return False
    return not has_diagnostic_content(answer)
