from __future__ import annotations

_ACTION_PERMISSION_MAP: dict[str, str] = {
    "retry_failed": "can_edit_dag_run",
    "clear_downstream": "can_edit_dag_run",
    "trigger_dag": "can_create_dag_run",
    "view_logs": "can_read_log",
    "view_dag": "can_read_dag",
    # Writing to a DAG's source file is a materially more dangerous capability than
    # retrying/clearing task instances (a bad edit can break parsing for the whole file,
    # not just one run) — deliberately gated behind its own permission rather than
    # reusing can_edit_dag_run, so retry/clear access doesn't silently imply code-write access.
    "apply_fix_and_retry": "can_edit_dag_code",
}


class RBACService:
    def can_perform_action(
        self, action_type: str, user_permissions: list[str]
    ) -> bool:
        required = _ACTION_PERMISSION_MAP.get(action_type)
        if required is None:
            return False
        return required in user_permissions

    def get_required_permission(self, action_type: str) -> str | None:
        return _ACTION_PERMISSION_MAP.get(action_type)

    def filter_allowed_actions(
        self, candidate_actions: list[str], user_permissions: list[str]
    ) -> list[str]:
        return [a for a in candidate_actions if self.can_perform_action(a, user_permissions)]
