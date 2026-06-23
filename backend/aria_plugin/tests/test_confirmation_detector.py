from __future__ import annotations

import pytest

from aria_plugin.orchestration.confirmation_detector import classify_confirmation


@pytest.mark.parametrize("message", [
    "yes", "Yes", "yep", "yeah", "yup", "ok", "okay", "sure",
    "go ahead", "do it", "go for it", "proceed", "confirm", "approve",
    "retry them", "yes please", "sounds good", "execute",
])
def test_approve(message):
    assert classify_confirmation(message) == "approve"


@pytest.mark.parametrize("message", [
    "no", "No", "nope", "cancel", "stop", "abort", "skip",
    "no thanks", "don't", "do not", "never mind", "nevermind",
    "not now", "leave it", "hold off", "decline",
])
def test_reject(message):
    assert classify_confirmation(message) == "reject"


@pytest.mark.parametrize("message", [
    "what are the failed dags today?",
    "show me the logs",
    "why did it fail",
    "now show me the analytics",   # 'now' must not match 'no'
    "nothing happened yesterday",  # 'nothing' must not match 'no'
    "",
    "tell me more",
])
def test_unrelated(message):
    assert classify_confirmation(message) == "unrelated"


def test_mixed_signal_resolves_to_reject():
    # Safe direction: an ambiguous yes/no never executes.
    assert classify_confirmation("no, don't retry") == "reject"
