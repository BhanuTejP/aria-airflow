from __future__ import annotations

from aria_plugin.orchestration import agentic_actions as aa


def test_allow_list_matches_registry():
    assert aa.ALLOW_LIST == frozenset(aa.REGISTRY)


def test_retry_and_clear_are_allow_listed():
    assert "retry_failed" in aa.ALLOW_LIST
    assert "clear_downstream" in aa.ALLOW_LIST


def test_non_registry_action_absent():
    assert aa.get("pause_dag") is None
    assert "trigger_dag" not in aa.ALLOW_LIST


def test_executor_names_exist_on_action_service():
    from aria_plugin.services.action_service import ActionService
    for spec in aa.REGISTRY.values():
        assert hasattr(ActionService, spec.executor), spec.executor


def test_clear_has_caution_copy_retry_does_not():
    assert aa.get("clear_downstream").caution
    assert not aa.get("retry_failed").caution
