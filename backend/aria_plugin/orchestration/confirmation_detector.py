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

_WORD_RE = re.compile(r"[a-z']+")


def classify_confirmation(message: str) -> Decision:
    """Classify a reply to a pending action proposal as approve / reject / unrelated.

    Reject is checked before approve so mixed signals like "no, don't retry" resolve
    to reject (the safe direction — never execute on an ambiguous yes).
    """
    text = (message or "").strip().lower()
    if not text:
        return "unrelated"

    if any(p in text for p in _REJECT_PHRASES):
        return "reject"
    if any(p in text for p in _APPROVE_PHRASES):
        return "approve"

    words = set(_WORD_RE.findall(text))
    if words & _REJECT_WORDS:
        return "reject"
    if words & _APPROVE_WORDS:
        return "approve"

    return "unrelated"
