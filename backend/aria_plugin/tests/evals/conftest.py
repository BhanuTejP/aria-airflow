from __future__ import annotations

import pytest

from aria_plugin.orchestration.intent_router import IntentRouter


@pytest.fixture
def eval_router(settings):
    """Router with no LLM service — exercises only the deterministic layers
    (greeting / keyword / heuristic / default). Keeps the routing eval fast and
    reproducible in CI without an API key. Cases requiring LLM disambiguation
    belong in the answer-quality eval, not here."""
    return IntentRouter(settings=settings, llm_service=None)
