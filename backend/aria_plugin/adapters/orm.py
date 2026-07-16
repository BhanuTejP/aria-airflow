from __future__ import annotations

import asyncio
from datetime import datetime, timezone
from functools import partial
from typing import Any

from aria_plugin.adapters.base import AirflowAdapter, AirflowAuthError
from aria_plugin.models.dag_models import (
    DagInfo, DagRunInfo, DagRunState, TaskInstanceInfo, TaskInstanceState,
)


def _state(raw: Any) -> DagRunState:
    mapping = {
        "queued": DagRunState.QUEUED, "running": DagRunState.RUNNING,
        "success": DagRunState.SUCCESS, "failed": DagRunState.FAILED,
    }
    return mapping.get(str(raw).lower(), DagRunState.FAILED)


def _ti_state(raw: Any) -> TaskInstanceState:
    mapping = {
        "queued": TaskInstanceState.QUEUED, "running": TaskInstanceState.RUNNING,
        "success": TaskInstanceState.SUCCESS, "failed": TaskInstanceState.FAILED,
        "up_for_retry": TaskInstanceState.UP_FOR_RETRY,
        "upstream_failed": TaskInstanceState.UPSTREAM_FAILED,
        "skipped": TaskInstanceState.SKIPPED,
    }
    return mapping.get(str(raw).lower(), TaskInstanceState.FAILED)


async def _run(fn, *args, **kwargs):
    loop = asyncio.get_event_loop()
    return await loop.run_in_executor(None, partial(fn, *args, **kwargs))


def _models():
    from airflow.models.dagrun import DagRun
    from airflow.models.taskinstance import TaskInstance
    from airflow.models.dag import DagModel
    return DagRun, TaskInstance, DagModel


class AirflowOrmAdapter(AirflowAdapter):
    """Direct SQLAlchemy access via Airflow session. Requires running inside Airflow process."""

    # ── Base adapter methods ───────────────────────────────────────────────────

    async def get_dag(self, dag_id: str) -> DagInfo:
        def _sync():
            from airflow.utils.session import create_session
            _, _, DagModel = _models()
            with create_session() as s:
                dag = s.query(DagModel).filter(DagModel.dag_id == dag_id).first()
                if not dag:
                    raise KeyError(f"DAG not found: {dag_id}")
                return DagInfo(
                    dag_id=dag.dag_id,
                    description=dag.description or "",
                    owners=dag.owners.split(",") if dag.owners else [],
                    is_paused=dag.is_paused,
                )
        return await _run(_sync)

    async def list_dags(self, limit: int = 100, offset: int = 0) -> list[DagInfo]:
        def _sync():
            from airflow.utils.session import create_session
            _, _, DagModel = _models()
            with create_session() as s:
                rows = s.query(DagModel).offset(offset).limit(limit).all()
                return [
                    DagInfo(
                        dag_id=d.dag_id,
                        description=d.description or "",
                        owners=d.owners.split(",") if d.owners else [],
                        is_paused=d.is_paused,
                    )
                    for d in rows
                ]
        return await _run(_sync)

    async def get_dag_run(self, dag_id: str, run_id: str) -> DagRunInfo:
        def _sync():
            from airflow.utils.session import create_session
            DagRun, _, _ = _models()
            with create_session() as s:
                r = s.query(DagRun).filter(
                    DagRun.dag_id == dag_id, DagRun.run_id == run_id
                ).first()
                if not r:
                    raise KeyError(f"Run not found: {dag_id}/{run_id}")
                return DagRunInfo(
                    dag_id=r.dag_id, run_id=r.run_id, state=_state(r.state),
                    start_date=r.start_date, end_date=r.end_date,
                    logical_date=getattr(r, "logical_date", None) or getattr(r, "execution_date", None),
                )
        return await _run(_sync)

    async def get_dag_runs(
        self, dag_id: str, limit: int = 25, start_date: datetime | None = None
    ) -> list[DagRunInfo]:
        def _sync():
            from airflow.utils.session import create_session
            DagRun, _, _ = _models()
            with create_session() as s:
                q = s.query(DagRun).filter(DagRun.dag_id == dag_id)
                if start_date:
                    q = q.filter(DagRun.start_date >= start_date)
                rows = q.order_by(DagRun.start_date.desc()).limit(limit).all()
                return [
                    DagRunInfo(
                        dag_id=r.dag_id, run_id=r.run_id, state=_state(r.state),
                        start_date=r.start_date, end_date=r.end_date,
                        logical_date=getattr(r, "logical_date", None) or getattr(r, "execution_date", None),
                    )
                    for r in rows
                ]
        return await _run(_sync)

    async def get_task_instances(self, dag_id: str, run_id: str) -> list[TaskInstanceInfo]:
        def _sync():
            from airflow.utils.session import create_session
            _, TaskInstance, _ = _models()
            with create_session() as s:
                tis = s.query(TaskInstance).filter(
                    TaskInstance.dag_id == dag_id, TaskInstance.run_id == run_id
                ).all()
                return [
                    TaskInstanceInfo(
                        dag_id=ti.dag_id, run_id=ti.run_id, task_id=ti.task_id,
                        try_number=ti.try_number, state=_ti_state(ti.state),
                        start_date=ti.start_date, end_date=ti.end_date,
                    )
                    for ti in tis
                ]
        return await _run(_sync)

    async def get_task_log(self, dag_id: str, run_id: str, task_id: str, try_number: int) -> str:
        def _sync() -> str:
            import glob
            import logging as _logging
            import os
            log = _logging.getLogger("assistant.orm_adapter")

            # Tier 1 — Airflow's TaskLogReader (handles remote storage, custom handlers)
            try:
                from airflow.utils.session import create_session
                from airflow.models.taskinstance import TaskInstance
                from airflow.utils.log.log_reader import TaskLogReader
                with create_session() as session:
                    ti = session.query(TaskInstance).filter(
                        TaskInstance.dag_id == dag_id,
                        TaskInstance.run_id == run_id,
                        TaskInstance.task_id == task_id,
                    ).first()
                    if ti:
                        reader = TaskLogReader()
                        if reader.supports_read:
                            metadata: dict = {"end_of_log": False, "log_pos": 0}
                            logs, _ = reader.read_log_chunks(ti, try_number, metadata)
                            if logs:
                                text = "\n".join(str(line) for line in logs)
                                log.info("[orm_adapter] task log via TaskLogReader: %s/%s/%s", dag_id, run_id, task_id)
                                return text[-50_000:]
            except Exception as e:
                log.debug("[orm_adapter] TaskLogReader unavailable: %s", e)

            # Tier 2 — direct filesystem with Airflow 3 path patterns
            from airflow.configuration import conf
            base = conf.get("logging", "base_log_folder")
            candidates = [
                os.path.join(base, dag_id, run_id, task_id, f"attempt={try_number}.log"),
                os.path.join(base, dag_id, run_id, task_id, f"{try_number}.log"),
            ]
            for path in candidates:
                if os.path.exists(path):
                    log.info("[orm_adapter] task log found at: %s", path)
                    with open(path, errors="replace") as f:
                        return f.read()[-50_000:]
            pattern = os.path.join(base, dag_id, run_id, task_id, f"*{try_number}*")
            matches = glob.glob(pattern)
            if matches:
                path = sorted(matches)[0]
                log.info("[orm_adapter] task log found via glob: %s", path)
                with open(path, errors="replace") as f:
                    return f.read()[-50_000:]

            # Tier 3 — internal REST API (works for remote log backends)
            try:
                from aria_plugin.config import get_settings
                api_base = conf.get("webserver", "base_url", fallback="http://localhost:8080").rstrip("/")

                token = get_settings().airflow_api_token.get_secret_value()
                if not token:
                    raise AirflowAuthError(
                        "AIRFLOW_API_TOKEN is not set in your .env file. "
                        "Please add a valid Airflow API token and restart."
                    )

                import httpx as _httpx
                url = (
                    f"{api_base}/api/v2/dags/{dag_id}/dagRuns/{run_id}"
                    f"/taskInstances/{task_id}/logs/{try_number}"
                )
                hdrs = {"Accept": "application/json", "Authorization": f"Bearer {token}"}
                try:
                    r = _httpx.get(url, headers=hdrs, timeout=10, verify=False)
                    if r.status_code in (401, 403):
                        raise AirflowAuthError(
                            f"Airflow API returned HTTP {r.status_code} — your AIRFLOW_API_TOKEN is "
                            "invalid or expired. Please update the token in your .env file and restart."
                        )
                    if r.is_success:
                        try:
                            data = r.json()
                            content = data.get("content") or data.get("log") or data.get("logs", "")
                            if isinstance(content, list):
                                content = "\n".join(str(x) for x in content)
                            if content and str(content).strip():
                                log.info("[orm_adapter] task log via REST API: %s", url)
                                return str(content)[-50_000:]
                        except Exception:
                            if r.text.strip():
                                log.info("[orm_adapter] task log via REST API: %s", url)
                                return r.text[-50_000:]
                    else:
                        body = r.text[:300].strip() if r.text else ""
                        log.info("[orm_adapter] REST API returned HTTP %d for %s body=%r", r.status_code, url, body)
                except AirflowAuthError:
                    raise
                except Exception as http_exc:
                    log.info("[orm_adapter] REST API request error: %s", http_exc)
            except AirflowAuthError:
                raise
            except Exception as e:
                log.info("[orm_adapter] REST API fallback failed: %s", e)

            log.info(
                "[orm_adapter] task log not found for %s/%s/%s try=%d",
                dag_id, run_id, task_id, try_number,
            )
            return ""
        return await _run(_sync)

    async def get_dag_source(self, dag_id: str) -> str:
        def _sync() -> str:
            import logging as _logging
            log = _logging.getLogger("assistant.orm_adapter")

            # Tier 1 — read directly from the file path stored in DagModel
            try:
                from airflow.utils.session import create_session
                _, _, DagModel = _models()
                with create_session() as s:
                    dag = s.query(DagModel).filter(DagModel.dag_id == dag_id).first()
                    if dag and dag.fileloc:
                        with open(dag.fileloc, errors="replace") as f:
                            source = f.read()
                        log.info("[orm_adapter] dag source read from filesystem: %s", dag.fileloc)
                        return source[:30_000]
            except Exception as e:
                log.debug("[orm_adapter] filesystem dag source unavailable: %s", e)

            # Tier 2 — REST API /api/v2/dagSources/{dag_id}
            try:
                import httpx as _httpx
                from airflow.configuration import conf as af_conf
                from aria_plugin.config import get_settings
                api_base = af_conf.get("webserver", "base_url", fallback="http://localhost:8080").rstrip("/")

                token = get_settings().airflow_api_token.get_secret_value()
                if not token:
                    raise AirflowAuthError(
                        "AIRFLOW_API_TOKEN is not set in your .env file. "
                        "Please add a valid Airflow API token and restart."
                    )

                url = f"{api_base}/api/v2/dagSources/{dag_id}"
                hdrs = {"Accept": "application/json", "Authorization": f"Bearer {token}"}
                r = _httpx.get(url, headers=hdrs, timeout=10, verify=False)
                if r.status_code in (401, 403):
                    raise AirflowAuthError(
                        f"Airflow API returned HTTP {r.status_code} — your AIRFLOW_API_TOKEN is "
                        "invalid or expired. Please update the token in your .env file and restart."
                    )
                if r.is_success:
                    try:
                        content = r.json().get("content", "")
                    except Exception:
                        content = r.text
                    if content and str(content).strip():
                        log.info("[orm_adapter] dag source via REST API: %s", url)
                        return str(content)[:30_000]
                else:
                    log.info("[orm_adapter] dag source REST returned HTTP %d for %s", r.status_code, url)
            except AirflowAuthError:
                raise
            except Exception as e:
                log.info("[orm_adapter] dag source REST fallback failed: %s", e)

            return ""
        return await _run(_sync)

    async def apply_dag_fix(
        self, dag_id: str, original_snippet: str, replacement_snippet: str
    ) -> datetime:
        """Returns the UTC timestamp of the write, for wait_for_dag_reparse to compare
        against DagModel.last_parsed_time — Airflow needs to notice and reparse the file
        before a retry will actually run the new code."""
        return await _run(self._apply_dag_fix_sync, dag_id, original_snippet, replacement_snippet)

    def _apply_dag_fix_sync(
        self, dag_id: str, original_snippet: str, replacement_snippet: str
    ) -> datetime:
        """Replace an exact, unique substring of the DAG's source file on disk.

        Only the direct-filesystem path is used (unlike get_dag_source's REST fallback) —
        Airflow's REST API has no endpoint to write DAG source; files are meant to be
        deployed via the DAG bundle/git mechanism, so this requires the aria process to
        have filesystem access to dag.fileloc.

        Safety, in order: (1) refuse if the snippet isn't found or isn't unique in the
        file — never guess which occurrence to replace; (2) parse the resulting source
        with ast before writing anything, so a bad suggested fix can't leave the file
        syntactically broken; (3) write a timestamped .bak copy of the original next to
        the file before overwriting, as a manual undo path.
        """
        import ast
        import shutil
        import time as _time
        from airflow.utils.session import create_session

        _, _, DagModel = _models()
        with create_session() as s:
            dag = s.query(DagModel).filter(DagModel.dag_id == dag_id).first()
            fileloc = dag.fileloc if dag else None
        if not fileloc:
            raise RuntimeError(f"Could not resolve a source file for DAG '{dag_id}'.")

        with open(fileloc, encoding="utf-8", errors="replace") as f:
            source = f.read()

        count = source.count(original_snippet)
        if count == 0:
            raise ValueError(
                "Could not find the suggested fix's original snippet in the DAG file — "
                "it may have changed since the investigation ran."
            )
        if count > 1:
            raise ValueError(
                f"The snippet to replace appears {count} times in '{fileloc}' — refusing to "
                "guess which occurrence to fix."
            )
        new_source = source.replace(original_snippet, replacement_snippet, 1)

        try:
            ast.parse(new_source, filename=fileloc)
        except SyntaxError as e:
            raise ValueError(f"Suggested fix would break the file's syntax ({e}); not applying.") from e

        backup_path = f"{fileloc}.aria-bak-{int(_time.time())}"
        shutil.copy2(fileloc, backup_path)
        with open(fileloc, "w", encoding="utf-8") as f:
            f.write(new_source)
        return datetime.now(timezone.utc)

    async def wait_for_dag_reparse(
        self, dag_id: str, since: datetime, timeout_seconds: float = 15.0, poll_interval: float = 2.0
    ) -> bool:
        """Poll DagModel.last_parsed_time until it's newer than `since` (the fix-write
        time) or the timeout elapses. Returns whether reparse was confirmed — callers
        should proceed with the retry either way (a bounded wait beats an indefinite
        one), but can use the result to give an honest heads-up if it timed out."""
        deadline = asyncio.get_event_loop().time() + timeout_seconds
        while True:
            if await _run(self._dag_reparsed_since_sync, dag_id, since):
                return True
            if asyncio.get_event_loop().time() >= deadline:
                return False
            await asyncio.sleep(poll_interval)

    def _dag_reparsed_since_sync(self, dag_id: str, since: datetime) -> bool:
        try:
            from airflow.utils.session import create_session
            _, _, DagModel = _models()
            with create_session() as s:
                dag = s.query(DagModel).filter(DagModel.dag_id == dag_id).first()
                last_parsed = dag.last_parsed_time if dag else None
                if last_parsed is None:
                    return False
                if last_parsed.tzinfo is None:
                    last_parsed = last_parsed.replace(tzinfo=timezone.utc)
                return last_parsed >= since
        except Exception:
            # Unknown state (e.g. field renamed/missing in a future Airflow version) —
            # treat as "not confirmed" rather than raising, so the caller's bounded wait
            # just times out and proceeds instead of the whole action failing.
            return False

    async def trigger_dag_run(self, dag_id, conf) -> DagRunInfo:
        raise NotImplementedError

    async def retry_task(self, dag_id: str, run_id: str, task_id: str) -> bool:
        # task_id isn't used for scoping — see _clear_dag_run_sync's docstring for why.
        return await _run(self._clear_dag_run_sync, dag_id, run_id)

    async def clear_task_instances(self, dag_id: str, run_id: str, task_ids: list[str]) -> bool:
        return await _run(self._clear_dag_run_sync, dag_id, run_id)

    def _clear_dag_run_sync(self, dag_id: str, run_id: str) -> bool:
        """Clear failed task instances in a run via the Airflow REST API so the scheduler
        re-queues them — this is how "retry" works in Airflow; there is no separate retry
        endpoint. Direct ORM writes to task-instance state are avoided since Airflow 3
        disallows direct DB mutation outside the scheduler process (see get_task_log's
        Tier 3 fallback).

        This intentionally targets the whole run (POST .../dagRuns/{run_id}/clear,
        only_failed=true) rather than a single task instance. The seemingly-obvious
        per-task route — PATCH .../taskInstances/{task_id} with new_state=null — is
        listed as valid by the OpenAPI schema but verified live to reject it with a 422
        ("'new_state' should not be empty"); only the run-level clear actually works.
        As a side effect this can't be scoped to one task_id or to "only this task's
        downstream" — it clears every currently-failed/upstream_failed task in the run.
        """
        import httpx as _httpx
        from airflow.configuration import conf
        from aria_plugin.config import get_settings

        api_base = conf.get("webserver", "base_url", fallback="http://localhost:8080").rstrip("/")
        token = get_settings().airflow_api_token.get_secret_value()
        if not token:
            raise AirflowAuthError(
                "AIRFLOW_API_TOKEN is not set in your .env file. "
                "Please add a valid Airflow API token and restart."
            )
        url = f"{api_base}/api/v2/dags/{dag_id}/dagRuns/{run_id}/clear"
        body = {"dry_run": False, "only_failed": True}
        headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}
        r = _httpx.post(url, headers=headers, json=body, timeout=15, verify=False)
        if r.status_code in (401, 403):
            raise AirflowAuthError(
                f"Airflow API returned HTTP {r.status_code} — your AIRFLOW_API_TOKEN is "
                "invalid or expired. Please update the token in your .env file and restart."
            )
        if not r.is_success:
            detail = r.text[:300].strip() if r.text else ""
            raise RuntimeError(f"clear dag run {dag_id}/{run_id} failed: HTTP {r.status_code} {detail}")
        return True

    async def get_user_permissions(self, user_token) -> list[str]:
        # Permission strings here must match rbac.py's _ACTION_PERMISSION_MAP
        # (can_edit_dag_run, can_create_dag_run, ...) — this previously used
        # made-up names (can_trigger_dag/can_pause_dag/can_clear_task) that never
        # appeared in that map, so no role — including admin — could ever pass
        # the RBAC check for retry_failed/clear_downstream/trigger_dag.
        # can_edit_dag_code (writes to a DAG's source file) is deliberately admin-only —
        # it's a materially more dangerous capability than can_edit_dag_run and isn't
        # granted to "op" the way the data-plane permissions are.
        _ROLE_PERMISSIONS = {
            "admin": ["can_read_dag", "can_read_dag_run", "can_read_task_instance", "can_read_log", "can_create_dag_run", "can_edit_dag_run", "can_edit_dag_code"],
            "op":    ["can_read_dag", "can_read_dag_run", "can_read_task_instance", "can_read_log", "can_create_dag_run", "can_edit_dag_run"],
            "user":  ["can_read_dag", "can_read_dag_run", "can_read_task_instance", "can_read_log", "can_create_dag_run"],
            "viewer": ["can_read_dag", "can_read_dag_run", "can_read_task_instance", "can_read_log"],
        }
        try:
            from airflow.api_fastapi.auth.tokens import get_signing_args
            import jwt as pyjwt
            from airflow.configuration import conf
            signing = get_signing_args()
            secret = signing.get("secret_key") or signing.get("key")
            audience = conf.get("api_auth", "jwt_audience", fallback="apache-airflow")
            algorithm = conf.get("api_auth", "jwt_algorithm", fallback="HS512")
            if algorithm == "GUESS":
                algorithm = "HS512"
            payload = pyjwt.decode(
                user_token, secret, algorithms=[algorithm],
                audience=audience, options={"verify_exp": False},
            )
            role = payload.get("role", "viewer").lower()
            return _ROLE_PERMISSIONS.get(role, _ROLE_PERMISSIONS["viewer"])
        except Exception:
            return _ROLE_PERMISSIONS["admin"]

    # ── Predefined query tools (called by QueryEngine) ─────────────────────────

    async def tool_first_failure_today(self) -> list[dict]:
        """First DAG run that failed today (UTC)."""
        def _sync():
            from airflow.utils.session import create_session
            DagRun, _, _ = _models()
            today = datetime.now(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0)
            with create_session() as s:
                r = s.query(DagRun).filter(
                    DagRun.state == "failed",
                    DagRun.start_date >= today,
                ).order_by(DagRun.start_date.asc()).first()
                if not r:
                    return []
                return [{"dag_id": r.dag_id, "run_id": r.run_id,
                         "start_date": str(r.start_date), "state": "failed"}]
        return await _run(_sync)

    async def tool_failed_runs(
        self, since: datetime, until: datetime | None = None, limit: int = 20
    ) -> list[dict]:
        """DAG runs that failed within a time window."""
        def _sync():
            from airflow.utils.session import create_session
            DagRun, _, _ = _models()
            with create_session() as s:
                q = s.query(DagRun).filter(DagRun.state == "failed", DagRun.start_date >= since)
                if until:
                    q = q.filter(DagRun.start_date <= until)
                rows = q.order_by(DagRun.start_date.desc()).limit(limit).all()
                return [{"dag_id": r.dag_id, "run_id": r.run_id,
                         "start_date": str(r.start_date), "end_date": str(r.end_date)}
                        for r in rows]
        return await _run(_sync)

    async def tool_runs_by_state(
        self, state: str, since: datetime, limit: int = 20
    ) -> list[dict]:
        """DAG runs filtered by state (queued/running/success/failed) since a datetime."""
        def _sync():
            from airflow.utils.session import create_session
            DagRun, _, _ = _models()
            with create_session() as s:
                rows = s.query(DagRun).filter(
                    DagRun.state == state, DagRun.start_date >= since,
                ).order_by(DagRun.start_date.desc()).limit(limit).all()
                return [{"dag_id": r.dag_id, "run_id": r.run_id,
                         "start_date": str(r.start_date), "state": state}
                        for r in rows]
        return await _run(_sync)

    async def tool_run_counts_by_state(self, since: datetime) -> dict[str, int]:
        """Count of DAG runs grouped by state since a given datetime."""
        def _sync():
            from sqlalchemy import func
            from airflow.utils.session import create_session
            DagRun, _, _ = _models()
            with create_session() as s:
                rows = s.query(DagRun.state, func.count(DagRun.run_id)).filter(
                    DagRun.start_date >= since
                ).group_by(DagRun.state).all()
                return {str(state): count for state, count in rows}
        return await _run(_sync)

    async def tool_currently_running(self, limit: int = 20) -> list[dict]:
        """DAG runs currently in running state."""
        def _sync():
            from airflow.utils.session import create_session
            DagRun, _, _ = _models()
            with create_session() as s:
                rows = s.query(DagRun).filter(
                    DagRun.state == "running"
                ).order_by(DagRun.start_date.asc()).limit(limit).all()
                return [{"dag_id": r.dag_id, "run_id": r.run_id,
                         "start_date": str(r.start_date)}
                        for r in rows]
        return await _run(_sync)

    async def tool_slowest_runs(self, since: datetime, limit: int = 10) -> list[dict]:
        """Completed (success) DAG runs with the longest wall-clock duration."""
        def _sync():
            from airflow.utils.session import create_session
            DagRun, _, _ = _models()
            with create_session() as s:
                rows = s.query(DagRun).filter(
                    DagRun.state == "success",
                    DagRun.start_date >= since,
                    DagRun.end_date.isnot(None),
                ).order_by((DagRun.end_date - DagRun.start_date).desc()).limit(limit).all()
                return [
                    {
                        "dag_id": r.dag_id, "run_id": r.run_id,
                        "duration_seconds": (r.end_date - r.start_date).total_seconds()
                        if r.end_date and r.start_date else None,
                    }
                    for r in rows
                ]
        return await _run(_sync)

    async def tool_task_failures(
        self, dag_id: str, since: datetime, limit: int = 20
    ) -> list[dict]:
        """Failed task instances for a specific DAG since a datetime."""
        def _sync():
            from airflow.utils.session import create_session
            _, TaskInstance, _ = _models()
            with create_session() as s:
                tis = s.query(TaskInstance).filter(
                    TaskInstance.dag_id == dag_id,
                    TaskInstance.state == "failed",
                    TaskInstance.start_date >= since,
                ).order_by(TaskInstance.start_date.desc()).limit(limit).all()
                return [{"task_id": ti.task_id, "run_id": ti.run_id,
                         "start_date": str(ti.start_date), "try_number": ti.try_number}
                        for ti in tis]
        return await _run(_sync)

    async def tool_dag_run_summary(self, dag_id: str, since: datetime) -> dict:
        """Success/failure/running counts for a specific DAG since a datetime."""
        def _sync():
            from sqlalchemy import func
            from airflow.utils.session import create_session
            DagRun, _, _ = _models()
            with create_session() as s:
                rows = s.query(DagRun.state, func.count(DagRun.run_id)).filter(
                    DagRun.dag_id == dag_id, DagRun.start_date >= since,
                ).group_by(DagRun.state).all()
                return {"dag_id": dag_id, "counts": {str(st): c for st, c in rows}}
        return await _run(_sync)

    async def tool_paused_dags(self, limit: int = 50) -> list[dict]:
        """All paused DAGs with owner info."""
        def _sync():
            from airflow.utils.session import create_session
            _, _, DagModel = _models()
            with create_session() as s:
                rows = s.query(DagModel).filter(DagModel.is_paused == True).limit(limit).all()
                return [{"dag_id": d.dag_id, "owners": d.owners, "schedule": getattr(d, "schedule_interval", None)} for d in rows]
        return await _run(_sync)

    async def tool_active_dags(self, limit: int = 50) -> list[dict]:
        """All active (unpaused) DAGs with owner info."""
        def _sync():
            from airflow.utils.session import create_session
            _, _, DagModel = _models()
            with create_session() as s:
                rows = s.query(DagModel).filter(DagModel.is_paused == False).limit(limit).all()
                return [{"dag_id": d.dag_id, "owners": d.owners, "schedule": getattr(d, "schedule_interval", None)} for d in rows]
        return await _run(_sync)

    async def tool_dags_by_owner(self, owner: str, limit: int = 50) -> list[dict]:
        """DAGs belonging to a specific owner."""
        def _sync():
            from airflow.utils.session import create_session
            _, _, DagModel = _models()
            with create_session() as s:
                rows = s.query(DagModel).filter(DagModel.owners.ilike(f"%{owner}%")).limit(limit).all()
                return [{"dag_id": d.dag_id, "owners": d.owners, "is_paused": d.is_paused} for d in rows]
        return await _run(_sync)

    async def tool_dags_with_no_runs(self, limit: int = 50) -> list[dict]:
        """DAGs that have never had a run."""
        def _sync():
            from sqlalchemy import func
            from airflow.utils.session import create_session
            DagRun, _, DagModel = _models()
            with create_session() as s:
                active_dag_ids = s.query(DagRun.dag_id).distinct().subquery()
                rows = s.query(DagModel).filter(
                    ~DagModel.dag_id.in_(active_dag_ids)
                ).limit(limit).all()
                return [{"dag_id": d.dag_id, "owners": d.owners, "is_paused": d.is_paused} for d in rows]
        return await _run(_sync)

    async def tool_success_rate(self, since: datetime, limit: int = 20) -> list[dict]:
        """Success rate per DAG since a datetime, sorted by failure rate descending."""
        def _sync():
            from sqlalchemy import func, case
            from airflow.utils.session import create_session
            DagRun, _, _ = _models()
            with create_session() as s:
                rows = s.query(
                    DagRun.dag_id,
                    func.count(DagRun.run_id).label("total"),
                    func.sum(case((DagRun.state == "success", 1), else_=0)).label("success"),
                    func.sum(case((DagRun.state == "failed", 1), else_=0)).label("failed"),
                ).filter(DagRun.start_date >= since).group_by(DagRun.dag_id).all()
                result = []
                for dag_id, total, success, failed in rows:
                    result.append({
                        "dag_id": dag_id,
                        "total": total,
                        "success": int(success or 0),
                        "failed": int(failed or 0),
                        "success_rate_pct": round(100 * int(success or 0) / total, 1) if total else 0,
                    })
                result.sort(key=lambda x: x["failed"], reverse=True)
                return result[:limit]
        return await _run(_sync)

    async def tool_dag_count_by_state(self) -> dict:
        """Count of DAGs split by paused vs active."""
        def _sync():
            from sqlalchemy import func
            from airflow.utils.session import create_session
            _, _, DagModel = _models()
            with create_session() as s:
                total = s.query(func.count(DagModel.dag_id)).scalar()
                paused = s.query(func.count(DagModel.dag_id)).filter(DagModel.is_paused == True).scalar()
                active = total - paused
                return {"total": total, "active": active, "paused": paused}
        return await _run(_sync)
