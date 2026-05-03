from __future__ import annotations

from datetime import datetime, timedelta, timezone

from assistant_plugin.models.requests import PageContext
from assistant_plugin.models.responses import (
    ActionPlanResponse, ConfirmationRequiredResponse, EntityRef,
    PartialResponse, PermissionDeniedResponse,
)
from assistant_plugin.orchestration.confidence_scorer import ConfidenceScorer
from assistant_plugin.orchestration.output_validator import StructuredOutputValidator
from assistant_plugin.orchestration.prompt_assembler import PromptAssembler
from assistant_plugin.orchestration.workflows.base import BaseWorkflow
from assistant_plugin.security.rbac import RBACService
from assistant_plugin.services.action_service import ActionService
from assistant_plugin.services.task_service import TaskService
from assistant_plugin.storage.session_store import SessionStore


def _detect_action_type(message: str) -> str:
    msg = message.lower()
    if "clear" in msg:
        return "clear_downstream"
    if "trigger" in msg:
        return "trigger_dag"
    return "retry_failed"


class SafeActionWorkflow(BaseWorkflow):
    def __init__(
        self,
        action_service: ActionService,
        task_service: TaskService,
        rbac: RBACService,
        session_store: SessionStore,
        token_ttl_seconds: int,
        llm_service,
        prompt_assembler: PromptAssembler,
        output_validator: StructuredOutputValidator,
        confidence_scorer: ConfidenceScorer,
        model: str = "",
    ) -> None:
        super().__init__(llm_service, prompt_assembler, output_validator, confidence_scorer, model=model)
        self._action_svc = action_service
        self._task_svc = task_service
        self._rbac = rbac
        self._session_store = session_store
        self._token_ttl = token_ttl_seconds

    async def execute(
        self,
        message: str,
        page_context: PageContext,
        session_id: str,
        history: list[dict],
        user_permissions: list[str] | None = None,
    ) -> ActionPlanResponse | ConfirmationRequiredResponse | PermissionDeniedResponse | PartialResponse:
        dag_id = page_context.dag_id
        run_id = page_context.dag_run_id

        if not (dag_id and run_id):
            return self._partial("I need dag_id and dag_run_id to propose an action. Navigate to a DAG run page.")

        action_type = _detect_action_type(message)
        perms = user_permissions or []

        if not self._rbac.can_perform_action(action_type, perms):
            required = self._rbac.get_required_permission(action_type) or "unknown"
            return PermissionDeniedResponse(
                summary="Permission denied",
                answer=f"You don't have permission to perform '{action_type}'. Required: {required}.",
                required_permission=required,
                user_roles=perms,
            )

        completed: list[str] = []
        try:
            if action_type == "retry_failed":
                failed = await self._task_svc.get_failed_tasks(dag_id, run_id)
                task_ids = [t.task_id for t in failed]
                plan = await self._action_svc.dry_run_retry(dag_id, run_id, task_ids)
            elif action_type == "clear_downstream":
                failed = await self._task_svc.get_failed_tasks(dag_id, run_id)
                task_ids = [t.task_id for t in failed]
                plan = await self._action_svc.dry_run_clear_downstream(dag_id, run_id, task_ids)
            else:
                plan = await self._action_svc.dry_run_retry(dag_id, run_id, [])
            completed.append("dry_run")

            token = self._session_store.store_confirmation_token(
                session_id,
                {"action_type": action_type, "dag_id": dag_id, "run_id": run_id, "task_ids": plan.affected_task_ids},
                ttl_seconds=self._token_ttl,
            )
            completed.append("store_token")

            expires_at = datetime.now(timezone.utc) + timedelta(seconds=self._token_ttl)
            impacted = [EntityRef(type="task", id=tid, display_name=tid) for tid in plan.affected_task_ids]

            action_plan = ActionPlanResponse(
                summary=f"Ready to {action_type.replace('_', ' ')} on {dag_id}",
                answer=plan.action_description,
                action_type=action_type,
                dry_run_plan=plan,
                required_confirmation=True,
                impacted_entities=impacted,
                confirmation_token=token,
                follow_up_questions=["Confirm the action to proceed."],
            )

            return ConfirmationRequiredResponse(
                summary=action_plan.summary,
                answer=f"{plan.action_description}\n\nThis will affect {len(plan.affected_task_ids)} task(s). Confirm to proceed.",
                pending_action=action_plan,
                expires_at=expires_at,
            )
        except Exception as exc:
            return self._error_partial(exc, completed)
