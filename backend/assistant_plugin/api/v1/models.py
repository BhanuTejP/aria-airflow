from __future__ import annotations

import json
import logging
from pathlib import Path

from fastapi import APIRouter, HTTPException

from assistant_plugin.api.dependencies import AppContextDep

log = logging.getLogger(__name__)

router = APIRouter()

_MODELS_CONFIG = Path(__file__).parent.parent.parent / "models_config.json"


@router.get("")
async def list_models(ctx: AppContextDep) -> dict:
    if ctx.settings.ollama_enabled:
        from assistant_plugin.services.llm.adapters.ollama_adapter import OllamaAdapter
        adapter = OllamaAdapter(base_url=ctx.settings.ollama_base_url)
        try:
            models = await adapter.list_models()
        except Exception as exc:
            log.error("Failed to fetch Ollama models from %s: %s", ctx.settings.ollama_base_url, exc)
            models = []
        default = ctx.settings.ollama_default_model or (models[0]["id"] if models else "")
        reachable = bool(models)
        return {"models": models, "default": default, "provider": "ollama", "ollama_reachable": reachable}

    if not _MODELS_CONFIG.exists():
        raise HTTPException(status_code=500, detail="models_config.json not found")
    data = json.loads(_MODELS_CONFIG.read_text(encoding="utf-8"))
    return {
        "models": data.get("models", []),
        "default": ctx.settings.llm_default_model,
        "provider": "openai_compatible",
    }
