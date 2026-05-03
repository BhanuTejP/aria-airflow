from __future__ import annotations

import pytest
from fastapi import FastAPI


def test_create_app_returns_fastapi_instance():
    from assistant_plugin.app import create_app

    app = create_app()
    assert isinstance(app, FastAPI)


def test_create_app_registers_v1_routes():
    from assistant_plugin.app import create_app

    app = create_app()
    paths = {r.path for r in app.routes}
    assert "/v1/health" in paths
    assert "/v1/chat" in paths
    assert "/v1/context" in paths
    assert "/v1/analytics/failure-rate" in paths
    assert "/v1/actions/dry-run" in paths
    assert "/v1/actions/confirm" in paths


def test_plugin_class_attributes():
    from assistant_plugin.plugin import AirflowEnterpriseAssistantPlugin

    assert AirflowEnterpriseAssistantPlugin.name == "airflow_enterprise_assistant"
    assert len(AirflowEnterpriseAssistantPlugin.fastapi_apps) == 1
    assert AirflowEnterpriseAssistantPlugin.fastapi_apps[0]["url_prefix"] == "/assistant"
