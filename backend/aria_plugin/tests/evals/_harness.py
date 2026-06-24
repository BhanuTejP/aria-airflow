"""Shared helpers for the eval suite.

Evals are golden-dataset regression checks for the probabilistic / heuristic
surfaces of Aria: intent routing, time-window parsing, and (optionally) answer
quality via an LLM judge. Each dataset lives as JSON under ``datasets/`` so cases
can be added without touching test code — add a row, get a new guarded case.

Conventions:
  - Deterministic surfaces (router with no LLM, window parser) use strict
    per-case assertions: every case must pass.
  - Probabilistic surfaces (LLM judge) use an accuracy threshold instead, since
    occasional single-case variance is expected.
"""
from __future__ import annotations

import json
from pathlib import Path

DATASETS_DIR = Path(__file__).parent / "datasets"


def load_dataset(name: str) -> list[dict]:
    """Load a JSON eval dataset by filename stem (e.g. 'intent_routing')."""
    path = DATASETS_DIR / f"{name}.json"
    return json.loads(path.read_text(encoding="utf-8"))


def accuracy(results: list[bool]) -> float:
    """Fraction of True results; 0.0 for an empty list."""
    return sum(results) / len(results) if results else 0.0
