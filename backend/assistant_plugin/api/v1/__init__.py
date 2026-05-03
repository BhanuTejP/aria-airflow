from fastapi import APIRouter

from assistant_plugin.api.v1.actions import router as actions_router
from assistant_plugin.api.v1.analytics import router as analytics_router
from assistant_plugin.api.v1.chat import router as chat_router
from assistant_plugin.api.v1.context import router as context_router
from assistant_plugin.api.v1.health import router as health_router
from assistant_plugin.api.v1.models import router as models_router

router = APIRouter()
router.include_router(health_router)
router.include_router(chat_router, prefix="/chat", tags=["chat"])
router.include_router(context_router, prefix="/context", tags=["context"])
router.include_router(analytics_router, prefix="/analytics", tags=["analytics"])
router.include_router(actions_router, prefix="/actions", tags=["actions"])
router.include_router(models_router, prefix="/models", tags=["models"])
