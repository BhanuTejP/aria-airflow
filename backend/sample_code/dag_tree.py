import os
from typing import List, Dict, Any

from fastapi import APIRouter, Depends, HTTPException
from fastapi.responses import HTMLResponse
from fastapi.staticfiles import StaticFiles

from pydantic import BaseModel
from sqlalchemy.orm import Session

from airflow.models import DagModel, DagRun
from airflow.plugins_manager import AirflowPlugin
from airflow.utils.session import create_session


# -------------------------------------------------------------------
# Constants & Router
# -------------------------------------------------------------------

UI_DIST_DIR = os.path.join(os.path.dirname(__file__), "dist")

router = APIRouter(tags=["DAGs Tree View"])


# -------------------------------------------------------------------
# Database Dependency
# -------------------------------------------------------------------

def get_session():
    """Provides a SQLAlchemy session using Airflow's session factory."""
    with create_session() as session:
        yield session


# -------------------------------------------------------------------
# DAG APIs
# -------------------------------------------------------------------

@router.get("/api/dags")
def get_dags(session: Session = Depends(get_session)):
    """Return all DAGs with metadata."""
    all_dags = session.query(DagModel).order_by(DagModel.dag_id).all()

    return {
        "dags": [
            {
                "dag_id": dag.dag_id,
                "is_paused": dag.is_paused,
                "is_active": dag.get_is_active(),
                "description": dag.description or "",
                "owners": dag.owners or "",
                "fileloc": dag.fileloc,
                "tags": [tag.name for tag in dag.tags] if hasattr(dag, "tags") else [],
            }
            for dag in all_dags
        ]
    }


# -------------------------------------------------------------------
# DAG State Update
# -------------------------------------------------------------------

class DagStateRequest(BaseModel):
    dag_ids: List[str]
    is_paused: bool


@router.post("/api/dags/state")
def update_dags_state(
    request: DagStateRequest,
    session: Session = Depends(get_session),
):
    """Pause or unpause multiple DAGs."""
    dags = (
        session.query(DagModel)
        .filter(DagModel.dag_id.in_(request.dag_ids))
        .all()
    )

    updated_count = 0
    for dag in dags:
        if dag.is_paused != request.is_paused:
            dag.is_paused = request.is_paused
            updated_count += 1

    return {
        "message": f"Successfully updated {updated_count} DAG(s)",
        "updated_count": updated_count,
    }


# -------------------------------------------------------------------
# DAG Runs
# -------------------------------------------------------------------

class DagRunRequest(BaseModel):
    dag_ids: List[str]


@router.post("/api/dagruns")
def get_dag_runs(
    request: DagRunRequest,
    session: Session = Depends(get_session),
):
    """Fetch DAG runs for one or more DAGs."""
    if not request.dag_ids:
        raise HTTPException(status_code=400, detail="dag_ids is required")

    response: Dict[str, Any] = {}

    for dag_id in request.dag_ids:
        try:
            runs = (
                session.query(DagRun)
                .filter(DagRun.dag_id == dag_id)
                .order_by(DagRun.execution_date.desc())
                .all()
            )

            response[dag_id] = {
                "success": True,
                "runs": [
                    {
                        "run_id": r.run_id,
                        "state": r.state,
                        "execution_date": str(r.execution_date),
                        "start_date": str(r.start_date),
                        "end_date": str(r.end_date),
                        "data_interval_start": str(r.data_interval_start),
                        "data_interval_end": str(r.data_interval_end),
                    }
                    for r in runs
                ],
            }

        except Exception as dag_error:
            response[dag_id] = {
                "success": False,
                "error": f"Failed to fetch runs for DAG '{dag_id}': {dag_error}",
            }

    return response


# -------------------------------------------------------------------
# UI: React App Entrypoint
# -------------------------------------------------------------------

@router.get("/")
def serve_dag_tree_view():
    """Serve the React UI."""
    index_path = os.path.join(UI_DIST_DIR, "index.html")

    if not os.path.exists(index_path):
        raise HTTPException(status_code=404, detail="UI not found")

    with open(index_path, "r", encoding="utf-8") as file:
        html_content = file.read()

    style_injection = """
    <style>
      html, body {
        width: 100%;
        min-height: 100vh;
        margin: 0;
        padding: 0;
        min-width: 1000px;
        overflow-x: auto;
      }
    </style>
    </head>
    """

    html_content = html_content.replace("</head>", style_injection)

    response = HTMLResponse(content=html_content)
    response.headers.update(
        {
            "Cache-Control": "no-cache, no-store, must-revalidate",
            "Pragma": "no-cache",
            "Expires": "0",
        }
    )
    return response


# -------------------------------------------------------------------
# Static Assets
# -------------------------------------------------------------------

assets_path = os.path.join(UI_DIST_DIR, "assets")
if os.path.exists(assets_path):
    router.mount(
        "/assets",
        StaticFiles(directory=assets_path),
        name="Tree_View_Assets",
    )


# -------------------------------------------------------------------
# Airflow Plugin Registration
# -------------------------------------------------------------------

fastapi_app_package = {
    "app": router,
    "url_prefix": "/dagsTreeView",
    "name": "DAGs Tree View API",
}

external_view_package = {
    "name": "DAGs Tree View",
    "category": "Custom Menu",
    "href": "dagsTreeView/",
    "url_route": "dagsTreeView",
    "destination": "nav",
}


class DagsTreeViewPlugin(AirflowPlugin):
    name = "dags_tree_view_plugin"
    fastapi_apps = [fastapi_app_package]
    external_views = [external_view_package]