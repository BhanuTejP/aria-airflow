from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import AsyncMock

from aria_plugin.models.dag_models import DagRunState, TaskInstanceState
from aria_plugin.orchestration import action_poller as ap
from aria_plugin.orchestration.action_progress import ActionProgressHub
from aria_plugin.storage.session_store import InMemorySessionStore


def _ti(task_id, state):
    return SimpleNamespace(task_id=task_id, state=state)


# ------------------------------- the hub --------------------------------- #

async def test_hub_publish_then_subscribe_replays_history():
    hub = ActionProgressHub()
    hub.start("s1", "u1")
    hub.publish("s1", {"attempt": 1, "done": False})
    # subscriber connects AFTER the first publish — must still receive it
    q = hub.subscribe("s1", "u1")
    assert q is not None
    assert q.get_nowait() == {"attempt": 1, "done": False}


async def test_hub_owner_mismatch_denied():
    hub = ActionProgressHub()
    hub.start("s1", "alice")
    assert hub.subscribe("s1", "bob") is None


async def test_hub_unknown_session_returns_none():
    hub = ActionProgressHub()
    assert hub.subscribe("nope", "u1") is None


async def test_hub_fanout_and_done():
    hub = ActionProgressHub()
    hub.start("s1", "u1")
    q = hub.subscribe("s1", "u1")
    hub.publish("s1", {"attempt": 1, "done": False})
    hub.publish("s1", {"attempt": 2, "done": True})
    assert q.get_nowait()["attempt"] == 1
    assert q.get_nowait()["done"] is True
    assert hub.is_done("s1") is True


# ------------------------------ the poller ------------------------------- #

def _ctx_pieces(task_states, run_state=DagRunState.RUNNING):
    task_service = SimpleNamespace(get_task_instances=AsyncMock(
        return_value=[_ti(tid, st) for tid, st in task_states.items()]
    ))
    dag_run_service = SimpleNamespace(get_run=AsyncMock(
        return_value=SimpleNamespace(state=run_state)
    ))
    return task_service, dag_run_service


async def test_poll_terminal_on_first_attempt_when_resolved():
    task_service, dag_run_service = _ctx_pieces(
        {"a": TaskInstanceState.SUCCESS, "b": TaskInstanceState.FAILED},
        run_state=DagRunState.FAILED,
    )
    hub = ActionProgressHub()
    hub.start("s1", "u1")
    store = InMemorySessionStore()
    targets = [{"dag_id": "etl", "run_id": "r1", "task_ids": ["a", "b"]}]

    final = await ap.poll_action(
        task_service=task_service, dag_run_service=dag_run_service,
        session_store=store, hub=hub, session_id="s1", targets=targets,
        interval=0.0, max_attempts=5,
    )

    # a + b are both terminal (success / failed) → done on attempt 1, no further polls
    assert final["done"] is True
    assert final["attempt"] == 1
    task_service.get_task_instances.assert_awaited_once()
    cached = store.get("s1", ap.OUTCOME_KEY)
    assert cached["resolved"] is True
    assert "run is failed" in cached["summary"]


async def test_poll_stops_at_max_attempts_when_still_running():
    # Task never settles → poller must stop at max_attempts and mark done anyway
    task_service, dag_run_service = _ctx_pieces({"a": TaskInstanceState.RUNNING})
    hub = ActionProgressHub()
    hub.start("s1", "u1")
    store = InMemorySessionStore()
    targets = [{"dag_id": "etl", "run_id": "r1", "task_ids": ["a"]}]

    final = await ap.poll_action(
        task_service=task_service, dag_run_service=dag_run_service,
        session_store=store, hub=hub, session_id="s1", targets=targets,
        interval=0.0, max_attempts=3,
    )

    assert final["attempt"] == 3
    assert final["done"] is True
    assert task_service.get_task_instances.await_count == 3


async def test_poll_publishes_to_subscriber():
    task_service, dag_run_service = _ctx_pieces({"a": TaskInstanceState.SUCCESS})
    hub = ActionProgressHub()
    hub.start("s1", "u1")
    q = hub.subscribe("s1", "u1")
    store = InMemorySessionStore()

    await ap.poll_action(
        task_service=task_service, dag_run_service=dag_run_service,
        session_store=store, hub=hub, session_id="s1",
        targets=[{"dag_id": "etl", "run_id": "r1", "task_ids": ["a"]}],
        interval=0.0, max_attempts=1,
    )

    event = q.get_nowait()
    assert event["done"] is True
    assert event["targets"][0]["succeeded"] == ["a"]
