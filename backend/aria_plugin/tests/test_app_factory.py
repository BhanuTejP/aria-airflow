from __future__ import annotations

import pytest
from fastapi import FastAPI


def test_create_app_returns_fastapi_instance():
    from aria_plugin.app import create_app

    app = create_app()
    assert isinstance(app, FastAPI)


def test_create_app_registers_v1_routes():
    from aria_plugin.app import create_app

    app = create_app()
    paths = {r.path for r in app.routes}
    assert "/v1/health" in paths
    assert "/v1/chat" in paths
    assert "/v1/context" in paths
    assert "/v1/analytics/failure-rate" in paths
    assert "/v1/actions/dry-run" in paths
    assert "/v1/actions/confirm" in paths


def test_plugin_class_attributes():
    from aria_plugin.plugin import AriaPlugin

    assert AriaPlugin.name == "aria"
    assert len(AriaPlugin.fastapi_apps) == 1
    assert AriaPlugin.fastapi_apps[0]["url_prefix"] == "/assistant"
