"""
Airflow 3.x plugin registration.

The FastAPI app is mounted at /aria via fastapi_apps.
The React UI is served from /aria/ (root of the mounted app).
The nav item is registered via external_views with an absolute href.
"""
from __future__ import annotations

from airflow.plugins_manager import AirflowPlugin

from aria_plugin.app import create_app

_app = create_app()

class AriaPlugin(AirflowPlugin):
    name = "aria"

    external_views = [
        {
            "name": "ARIA",
            "category": "Custom Menu",
            "href": "/aria/",
            "url_route": "aria",
            "destination": "nav",
        }
    ]

    fastapi_apps = [
        {
            "app": _app,
            "url_prefix": "/aria",
            "name": "ARIA",
        }
    ]
