from __future__ import annotations

import time
from uuid import uuid4

from pydantic import BaseModel, Field


class PendingAction(BaseModel):
    """A remediation action proposed to the user, awaiting an explicit approval turn.

    Stored in the session store between turns. The dispatcher consumes it once the
    user approves/rejects (single-consume) and it expires via the store's TTL so a
    stale "yes" several turns later cannot fire an action.

    ``targets`` carries the exact, already-resolved entities to act on, e.g.
    ``[{"dag_id": "etl", "run_id": "run_1", "task_ids": ["a", "b"]}, ...]`` — derived
    at propose time from structured query rows / investigation contexts, never
    re-parsed from prose at execution.
    """

    id: str = Field(default_factory=lambda: uuid4().hex)
    action_type: str
    targets: list[dict] = Field(default_factory=list)
    total_runs: int = 0
    label: str = ""
    created_at: float = Field(default_factory=time.time)
    proposing_session: str = ""
    requires_permission: str = ""
