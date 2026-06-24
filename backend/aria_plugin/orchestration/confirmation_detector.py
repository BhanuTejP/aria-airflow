"""Deterministic approve/reject classification for the agentic approval turn.

When a pending action is parked in the session, the dispatcher checks the next
message against this classifier *before* normal intent routing. Kept purely
keyword/regex based so the common path stays latency-free and reproducible; an
LLM disambiguation fallback is deliberately deferred (only worth it for genuinely
ambiguous messages, and only when a pending action exists).
"""
from __future__ import annotations

import re
from typing import Literal

Decision = Literal["approve", "reject", "unrelated"]

# Multi-word phrases checked as substrings (word boundaries don't help across spaces).
_APPROVE_PHRASES = (
    "go ahead", "do it", "go for it", "sounds good", "retry them",
    "retry the failed", "yes please", "please do",
)
_REJECT_PHRASES = (
    "no thanks", "no thank", "do not", "don't", "dont",
    "never mind", "nevermind", "not now", "leave it", "hold off",
)

# Single tokens matched on word boundaries so "no" doesn't fire on "now"/"nothing".
_APPROVE_WORDS = frozenset({
    "yes", "yep", "yeah", "yup", "y", "ok", "okay", "sure",
    "proceed", "confirm", "confirmed", "approve", "approved", "execute",
    "retry", "go",
})
_REJECT_WORDS = frozenset({
    "no", "nope", "n", "cancel", "stop", "abort", "skip", "decline",
})

_CONFIRM_WORDS = _APPROVE_WORDS | _REJECT_WORDS

# Politeness/glue words that are allowed alongside a confirmation without making the
# message "substantive". E.g. "yes please" → approve; "ok thanks" → approve.
_FILLER = frozenset({
    "please", "just", "thanks", "thank", "you", "it", "them", "that",
    "then", "right", "now",
})

_WORD_RE = re.compile(r"[a-z']+")


def classify_confirmation(message: str) -> Decision:
    """Classify a reply to a pending action proposal as approve / reject / unrelated.

    Reject is checked before approve so mixed signals like "no, don't retry" resolve
    to reject (the safe direction — never execute on an ambiguous yes).

    Multi-word phrases take priority (they are unambiguous by construction). For
    single-token confirmations, the message must be *essentially only* a confirmation:
    any substantive word (a DAG name, a question word, "instead", …) causes the message
    to classify as unrelated so that normal routing can answer the real question.
    """
    text = (message or "").strip().lower()
    if not text:
        return "unrelated"

    # 1. Multi-word phrases — unambiguous; reject checked first (safe direction).
    if any(p in text for p in _REJECT_PHRASES):
        return "reject"
    if any(p in text for p in _APPROVE_PHRASES):
        return "approve"

    # 2. Single-token path: only classify when nothing substantive accompanies the token.
    tokens = _WORD_RE.findall(text)
    substantive = [t for t in tokens if t not in _CONFIRM_WORDS and t not in _FILLER]
    if substantive:
        # A DAG name, "why", "fail", "instead", etc. is present — treat as a real query.
        return "unrelated"

    token_set = set(tokens)
    if token_set & _REJECT_WORDS:
        return "reject"
    if token_set & _APPROVE_WORDS:
        return "approve"

    return "unrelated"
