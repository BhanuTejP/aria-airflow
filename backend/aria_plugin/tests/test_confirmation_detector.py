from __future__ import annotations

import pytest

from aria_plugin.orchestration.confirmation_detector import classify_confirmation


@pytest.mark.parametrize("message", [
    "yes", "Yes", "yep", "yeah", "yup", "ok", "okay", "sure",
    "go ahead", "do it", "go for it", "proceed", "confirm", "approve",
    "retry them", "yes please", "sounds good", "execute",
    # filler alongside a confirmation is fine
    "ok please", "yes thanks", "sure please", "ok thank you",
])
def test_approve(message):
    assert classify_confirmation(message) == "approve"


@pytest.mark.parametrize("message", [
    "no", "No", "nope", "cancel", "stop", "abort", "skip",
    "no thanks", "don't", "do not", "never mind", "nevermind",
    "not now", "leave it", "hold off", "decline",
    # filler alongside a rejection is fine
    "no thank you", "nope please",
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
    # C1 regression cases: confirmation word + substantive content → unrelated
    "ok why did dag_x fail",
    "retry dag_y instead",
    # question words alongside a confirmation
    "yes but why",
    "ok what happened",
    # DAG-like token alongside a confirmation
    "yes dag_etl",
    # "instead" marks a redirect
    "ok instead show me logs",
])
def test_unrelated(message):
    assert classify_confirmation(message) == "unrelated"


def test_mixed_signal_resolves_to_reject():
    # Safe direction: an ambiguous yes/no never executes.
    assert classify_confirmation("no, don't retry") == "reject"


@pytest.mark.parametrize("message,expected", [
    # confirmation + trailing substantive content → unrelated (C1 regression matrix)
    ("ok why did it fail", "unrelated"),
    ("retry dag_y instead", "unrelated"),
    ("no, show me analytics", "unrelated"),  # single token "no" + substantive → unrelated
    ("yes please run the job", "approve"),   # phrase "yes please" fires before substantive check
    ("sure tell me more", "unrelated"),
    # pure confirmations with filler
    ("yes please", "approve"),
    ("ok thanks", "approve"),
    ("no thanks", "reject"),
    ("nope please", "reject"),
])
def test_confirmation_plus_content_matrix(message, expected):
    assert classify_confirmation(message) == expected
