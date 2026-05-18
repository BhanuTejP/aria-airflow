"""
Airflow 3.x plugin registration.

The FastAPI app is mounted at /assistant via fastapi_apps.
The React UI is served from /assistant/ui.
"""
from __future__ import annotations

from airflow.plugins_manager import AirflowPlugin

from aria_plugin.app import create_app

_app = create_app()


class AriaPlugin(AirflowPlugin):
    name = "aria"

    fastapi_apps = [
        {
            "app": _app,
            "url_prefix": "/assistant",
            "name": "ARIA",
        }
    ]
