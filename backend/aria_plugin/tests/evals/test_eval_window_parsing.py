"""Time-window parsing eval — golden message -> expected_days dataset.

Directly guards the 2026-06-23 regression where "last 24 hours" was parsed as
24 days (the "hour" unit weighted as 1 day instead of 1/24). Add deterministic
relative-window phrases to datasets/window_parsing.json. Absolute-date phrases
("from Jan 2026") are date-relative and belong in unit tests, not this dataset.
"""
from __future__ import annotations

import pytest

from aria_plugin.orchestration.workflows.analytics import _parse_window_days

from aria_plugin.tests.evals._harness import accuracy, load_dataset

_CASES = load_dataset("window_parsing")
_MIN_ACCURACY = 1.0


@pytest.mark.parametrize("case", _CASES, ids=[c["id"] for c in _CASES])
def test_window_parsing_case(case):
    got = _parse_window_days(case["message"])
    assert got == case["expected_days"], (
        f"[{case['id']}] {case['message']!r}\n"
        f"  expected={case['expected_days']} days, got={got} days"
    )


def test_window_parsing_accuracy():
    results: list[bool] = []
    failures: list[str] = []
    for case in _CASES:
        got = _parse_window_days(case["message"])
        ok = got == case["expected_days"]
        results.append(ok)
        if not ok:
            failures.append(f"{case['id']}: expected {case['expected_days']}d, got {got}d")

    acc = accuracy(results)
    print(f"\n[eval] window_parsing accuracy: {acc:.1%} ({sum(results)}/{len(results)})")
    assert acc >= _MIN_ACCURACY, f"accuracy {acc:.1%} < {_MIN_ACCURACY:.1%}\n" + "\n".join(failures)
