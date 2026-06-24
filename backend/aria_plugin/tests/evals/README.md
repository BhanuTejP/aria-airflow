# Aria Eval Suite

Golden-dataset regression checks for Aria's probabilistic / heuristic surfaces.
Unlike spot unit tests, these are **datasets meant to grow** — every production
bug should become a row here so it can never silently regress.

## What's covered

| Eval | Dataset | Type | Runs in CI |
|---|---|---|---|
| Intent routing | `datasets/intent_routing.json` | deterministic, strict | ✅ always |
| Window parsing | `datasets/window_parsing.json` | deterministic, strict | ✅ always |
| Answer quality | `datasets/answer_quality.json` | LLM-judge, threshold | ⏸ opt-in |

The first two run with **no LLM and no API key** — the router is exercised with
`llm_service=None` (deterministic layers only), and the window parser is pure.
They're fast and belong in the per-commit CI gate.

## Running

```bash
# deterministic evals (default)
pytest backend/aria_plugin/tests/evals -v

# include the per-case scorecard output
pytest backend/aria_plugin/tests/evals -v -s

# answer-quality eval (opt-in — calls a real LLM, costs money)
ARIA_EVAL_LLM=1 ARIA_EVAL_JUDGE_MODEL=google/gemini-3.1-flash-lite \
    pytest backend/aria_plugin/tests/evals/test_eval_answer_quality.py -v -s
```

## Adding cases

Add a row to the relevant JSON dataset — no code change needed.

- **Intent routing:** `{id, message, context, expected_intent}`. Set `"soft": true`
  to add an aspirational probe case that's skipped by the strict gate (use while a
  routing improvement is still in progress).
- **Window parsing:** `{id, message, expected_days}`. Keep these to *relative*
  windows ("last N hours/days/weeks") — absolute dates ("from Jan 2026") are
  today-relative and belong in unit tests instead.
- **Answer quality:** `{id, intent, context, message, rubric, min_score}`.

**When you fix a bug in a probabilistic surface, add the failing input here first.**
The two regressions this suite was seeded from:
- `last_24_hours` — "last 24 hours" mis-parsed as 24 days (window unit bug)
- `failed_runs_last_24h` — same query mis-routed to analytics instead of nl_query

## Answer-quality integration (TODO)

`test_eval_answer_quality.py` is scaffolded but the candidate-answer generation
(`_generate_candidate`) and an `llm_service` fixture for the judge are left as the
integration step. Wire `_generate_candidate` to the real `WorkflowDispatcher` so
the judge scores actual workflow output, then provide a live `llm_service` fixture
(the default `conftest.py` only has a mocked one).
