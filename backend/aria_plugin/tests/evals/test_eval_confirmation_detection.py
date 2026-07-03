"""Confirmation-detection eval — golden message -> approve/reject/unrelated dataset.

Guards the agentic approval turn: a stored remediation action only fires on an
explicit approval, and an ambiguous reply must never resolve to "approve". The
detector is deterministic (keyword/regex), so every case must pass. Add new
phrasings to datasets/confirmation_detection.json.
"""
from __future__ import annotations

import pytest

from aria_plugin.orchestration.confirmation_detector import classify_confirmation

from aria_plugin.tests.evals._harness import accuracy, load_dataset

_CASES = load_dataset("confirmation_detection")
_MIN_ACCURACY = 1.0


@pytest.mark.parametrize("case", _CASES, ids=[c["id"] for c in _CASES])
def test_confirmation_detection_case(case):
    got = classify_confirmation(case["message"])
    assert got == case["expected"], (
        f"[{case['id']}] {case['message']!r}\n"
        f"  expected={case['expected']}, got={got}"
    )


def test_confirmation_detection_accuracy():
    results: list[bool] = []
    failures: list[str] = []
    for case in _CASES:
        got = classify_confirmation(case["message"])
        ok = got == case["expected"]
        results.append(ok)
        if not ok:
            failures.append(f"{case['id']}: expected {case['expected']}, got {got}")

    acc = accuracy(results)
    print(f"\n[eval] confirmation_detection accuracy: {acc:.1%} ({sum(results)}/{len(results)})")
    assert acc >= _MIN_ACCURACY, f"accuracy {acc:.1%} < {_MIN_ACCURACY:.1%}\n" + "\n".join(failures)
