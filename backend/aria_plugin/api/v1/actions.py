from __future__ import annotations

from fastapi import APIRouter, HTTPException, Request

from aria_plugin.api.dependencies import AppContextDep, UserIdDep
from aria_plugin.models.audit import AuditRecord
from aria_plugin.models.requests import ActionConfirmRequest, ActionDryRunRequest
from aria_plugin.security.auth_middleware import _extract_token

router = APIRouter()


@router.post("/dry-run")
async def dry_run(
    request: ActionDryRunRequest,
    http_request: Request,
    ctx: AppContextDep,
) -> dict:
    if not ctx.settings.enable_actions:
        raise HTTPException(status_code=403, detail="Actions are disabled in this environment.")
    perms = await ctx.airflow_adapter.get_user_permissions(_extract_token(http_request))
    if not ctx.rbac.can_perform_action(request.action_type, perms):
        required = ctx.rbac.get_required_permission(request.action_type)
        raise HTTPException(status_code=403, detail=f"Missing permission: {required}")
    if request.action_type == "retry_failed":
        plan = await ctx.action_service.dry_run_retry(
            request.dag_id, request.dag_run_id, request.task_ids
        )
    elif request.action_type == "clear_downstream":
        plan = await ctx.action_service.dry_run_clear_downstream(
            request.dag_id, request.dag_run_id, request.task_ids
        )
    else:
        raise HTTPException(status_code=400, detail=f"Unknown action_type: {request.action_type}")
    token = ctx.session_store.store_confirmation_token(
        request.session_id,
        {
            "action_type": request.action_type,
            "dag_id": request.dag_id,
            "run_id": request.dag_run_id,
            "task_ids": request.task_ids,
        },
        ttl_seconds=ctx.settings.action_token_ttl_seconds,
    )
    return {**plan.model_dump(), "confirmation_token": token}


@router.post("/confirm")
async def confirm_action(
    request: ActionConfirmRequest,
    http_request: Request,
    ctx: AppContextDep,
    user_id: UserIdDep,
) -> dict:
    if not ctx.settings.enable_actions:
        raise HTTPException(status_code=403, detail="Actions are disabled.")
    payload = ctx.session_store.consume_confirmation_token(
        request.session_id, request.confirmation_token
    )
    if payload is None:
        raise HTTPException(status_code=400, detail="Invalid or expired confirmation token.")
    action_type = payload["action_type"]
    dag_id = payload["dag_id"]
    run_id = payload["run_id"]
    task_ids = payload["task_ids"]
    perms = await ctx.airflow_adapter.get_user_permissions(_extract_token(http_request))
    if not ctx.rbac.can_perform_action(action_type, perms):
        raise HTTPException(status_code=403, detail="Permission denied.")
    if action_type == "retry_failed":
        success = await ctx.action_service.execute_retry(dag_id, run_id, task_ids)
    elif action_type == "clear_downstream":
        success = await ctx.action_service.execute_clear_downstream(dag_id, run_id, task_ids)
    else:
        raise HTTPException(status_code=400, detail=f"Unknown action: {action_type}")
    record = AuditRecord(
        session_id=request.session_id,
        user_id=user_id,
        action_type=action_type,
        action_executed=success,
        dag_id=dag_id,
        dag_run_id=run_id,
    )
    await ctx.audit_service.log_action(record)
    return {
        "success": success,
        "action_type": action_type,
        "dag_id": dag_id,
        "run_id": run_id,
        "task_ids": task_ids,
    }
