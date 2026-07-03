"""Answer-quality eval — LLM-as-judge over a rubric dataset.

SKIPPED BY DEFAULT. This eval calls a real LLM (the judge), so it costs money and
is non-deterministic. It is meant for nightly/manual CI, not per-commit.

Enable with:
    ARIA_EVAL_LLM=1 ARIA_EVAL_JUDGE_MODEL=google/gemini-3.1-flash-lite \
        pytest backend/aria_plugin/tests/evals/test_eval_answer_quality.py

Design:
  - Each case provides an intent, a context payload, the user message, a plain-
    language rubric, and a min_score (1-5).
  - The judge scores the *candidate* answer against the rubric on a 1-5 scale and
    returns JSON {"score": int, "reasoning": str}.
  - A case passes when score >= min_score. The suite passes when aggregate
    accuracy >= _MIN_ACCURACY (threshold, not strict — judges have variance).

NOTE: wiring the candidate-answer generation to the real workflows is intentionally
left as the integration step — see _generate_candidate(). Until that's filled in,
the suite skips so CI stays green.
"""
from __future__ import annotations

import json
import os

import pytest

from aria_plugin.tests.evals._harness import accuracy, load_dataset

_ENABLED = os.getenv("ARIA_EVAL_LLM") == "1"
_JUDGE_MODEL = os.getenv("ARIA_EVAL_JUDGE_MODEL", "google/gemini-3.1-flash-lite")
_MIN_ACCURACY = 0.8

_CASES = load_dataset("answer_quality")

pytestmark = pytest.mark.skipif(
    not _ENABLED,
    reason="answer-quality eval is opt-in; set ARIA_EVAL_LLM=1 to run (calls a real LLM)",
)

_JUDGE_SYSTEM = (
    "You are a strict evaluator of an AI assistant's answers about Apache Airflow. "
    "Given a user question, the assistant's candidate answer, and a rubric, score how "
    "well the candidate satisfies the rubric on a 1-5 scale (5 = fully satisfies, "
    "1 = violates it). Penalize hallucinated DAG names, run IDs, or failure reasons "
    "heavily. Respond ONLY with JSON: {\"score\": <int 1-5>, \"reasoning\": \"<one sentence>\"}."
)


async def _generate_candidate(case: dict) -> str:
    """Produce the assistant answer to be judged for a case.

    INTEGRATION POINT: run the real workflow for case['intent'] against
    case['context'] and case['message'], returning response.answer. Left
    unimplemented so the opt-in suite fails loudly rather than silently passing
    on an empty string.
    """
    raise NotImplementedError(
        "Wire _generate_candidate() to the real workflow dispatcher before "
        "running the answer-quality eval."
    )


async def _judge(llm_service, message: str, candidate: str, rubric: str) -> int:
    raw = await llm_service.call_raw(
        system=_JUDGE_SYSTEM,
        user_message=(
            f"User question:\n{message}\n\n"
            f"Candidate answer:\n{candidate}\n\n"
            f"Rubric:\n{rubric}"
        ),
        model=_JUDGE_MODEL,
        max_tokens=256,
    )
    parsed = json.loads(raw)
    return int(parsed["score"])


@pytest.mark.parametrize("case", _CASES, ids=[c["id"] for c in _CASES])
async def test_answer_quality_case(llm_service, case):
    candidate = await _generate_candidate(case)
    score = await _judge(llm_service, case["message"], candidate, case["rubric"])
    assert score >= case["min_score"], (
        f"[{case['id']}] judge score {score} < required {case['min_score']}\n"
        f"  candidate: {candidate[:200]}"
    )


async def test_answer_quality_accuracy(llm_service):
    results: list[bool] = []
    for case in _CASES:
        candidate = await _generate_candidate(case)
        score = await _judge(llm_service, case["message"], candidate, case["rubric"])
        results.append(score >= case["min_score"])
    acc = accuracy(results)
    print(f"\n[eval] answer_quality accuracy: {acc:.1%} ({sum(results)}/{len(results)})")
    assert acc >= _MIN_ACCURACY, f"accuracy {acc:.1%} < {_MIN_ACCURACY:.1%}"
