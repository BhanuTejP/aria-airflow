"""Intent-routing eval — golden (message, context) -> expected_intent dataset.

Guards against routing regressions like the 2026-06-23 bug where
"failed in the last 24 hours" mis-routed to cross_run_analytics instead of
nl_query. Add new rows to datasets/intent_routing.json; no code change needed.
"""
from __future__ import annotations

import pytest

from aria_plugin.tests.evals._harness import accuracy, load_dataset

_CASES = load_dataset("intent_routing")

# Minimum overall accuracy. Deterministic router, so this should stay 1.0;
# the threshold exists so that intentionally-hard probe cases can be added later
# without immediately breaking CI (mark those with "soft": true in the dataset).
_MIN_ACCURACY = 1.0


@pytest.mark.parametrize("case", _CASES, ids=[c["id"] for c in _CASES])
async def test_intent_routing_case(eval_router, case):
    if case.get("soft"):
        pytest.skip(f"soft probe case: {case['id']}")
    result = await eval_router.classify(case["message"], case.get("context", {}))
    assert result.intent == case["expected_intent"], (
        f"[{case['id']}] {case['message']!r}\n"
        f"  expected={case['expected_intent']} got={result.intent} "
        f"(source={result.routing_source}, confidence={result.confidence:.2f})"
    )


async def test_intent_routing_accuracy(eval_router):
    """Aggregate scorecard across all non-soft cases."""
    results: list[bool] = []
    failures: list[str] = []
    for case in _CASES:
        if case.get("soft"):
            continue
        res = await eval_router.classify(case["message"], case.get("context", {}))
        ok = res.intent == case["expected_intent"]
        results.append(ok)
        if not ok:
            failures.append(f"{case['id']}: expected {case['expected_intent']}, got {res.intent}")

    acc = accuracy(results)
    print(f"\n[eval] intent_routing accuracy: {acc:.1%} ({sum(results)}/{len(results)})")
    assert acc >= _MIN_ACCURACY, f"accuracy {acc:.1%} < {_MIN_ACCURACY:.1%}\n" + "\n".join(failures)
