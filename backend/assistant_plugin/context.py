from __future__ import annotations

from dataclasses import dataclass

from assistant_plugin.adapters.base import AirflowAdapter
from assistant_plugin.config import AssistantSettings
from assistant_plugin.security.rbac import RBACService
from assistant_plugin.security.secrets_redactor import SecretsRedactor
from assistant_plugin.services.action_service import ActionService
from assistant_plugin.services.analytics_service import AnalyticsService
from assistant_plugin.services.audit_service import AuditService
from assistant_plugin.services.dag_run_service import DagRunService
from assistant_plugin.services.dag_service import DagService
from assistant_plugin.services.knowledge_service import KnowledgeService
from assistant_plugin.services.log_service import LogService
from assistant_plugin.services.llm.llm_service import LLMService
from assistant_plugin.services.task_service import TaskService
from assistant_plugin.storage.audit_store import AuditStore
from assistant_plugin.storage.prompt_cache import PromptCache
from assistant_plugin.storage.session_store import SessionStore


@dataclass
class AppContext:
    settings: AssistantSettings
    airflow_adapter: AirflowAdapter
    dag_service: DagService
    dag_run_service: DagRunService
    task_service: TaskService
    log_service: LogService
    analytics_service: AnalyticsService
    knowledge_service: KnowledgeService
    action_service: ActionService
    audit_service: AuditService
    llm_service: LLMService
    session_store: SessionStore
    audit_store: AuditStore
    prompt_cache: PromptCache
    secrets_redactor: SecretsRedactor
    rbac: RBACService


async def build_app_context(settings: AssistantSettings) -> AppContext:
    if settings.airflow_adapter == "mock":
        from assistant_plugin.adapters.mock import MockAdapter
        adapter: AirflowAdapter = MockAdapter()
    elif settings.airflow_adapter == "orm":
        from assistant_plugin.adapters.orm import AirflowOrmAdapter
        adapter = AirflowOrmAdapter()
    else:
        from assistant_plugin.adapters.rest import AirflowRestAdapter
        adapter = AirflowRestAdapter(settings)

    if settings.session_store_backend == "redis":
        from assistant_plugin.storage.session_store import RedisSessionStore  # type: ignore[attr-defined]
        session_store: SessionStore = RedisSessionStore(settings.redis_url)
    else:
        from assistant_plugin.storage.session_store import InMemorySessionStore
        session_store = InMemorySessionStore(
            max_exchanges=settings.session_max_exchanges,
            ttl_seconds=settings.session_ttl_seconds,
        )

    if settings.audit_store_backend == "postgres":
        from assistant_plugin.storage.audit_store import PostgresAuditStore  # type: ignore[attr-defined]
        audit_store: AuditStore = PostgresAuditStore()
    else:
        from assistant_plugin.storage.audit_store import SQLiteAuditStore
        audit_store = SQLiteAuditStore(settings.audit_db_path)

    await audit_store.initialize()

    secrets_redactor = SecretsRedactor()
    rbac = RBACService()
    llm_service = LLMService(settings=settings)

    return AppContext(
        settings=settings,
        airflow_adapter=adapter,
        dag_service=DagService(adapter=adapter),
        dag_run_service=DagRunService(adapter=adapter),
        task_service=TaskService(adapter=adapter),
        log_service=LogService(adapter=adapter, secrets_redactor=secrets_redactor),
        analytics_service=AnalyticsService(adapter=adapter),
        knowledge_service=KnowledgeService(),
        action_service=ActionService(adapter=adapter, settings=settings),
        audit_service=AuditService(audit_store=audit_store),
        llm_service=llm_service,
        session_store=session_store,
        audit_store=audit_store,
        prompt_cache=PromptCache(),
        secrets_redactor=secrets_redactor,
        rbac=rbac,
    )
