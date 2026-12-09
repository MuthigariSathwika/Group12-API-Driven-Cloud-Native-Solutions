"""
FastAPI wrapper for the existing Prefect Cloud API helper modules.

Run:
    uvicorn main:app --reload
Then open:
    http://127.0.0.1:8000/docs
"""
from typing import Any, Dict, List, Optional

import requests
from fastapi import FastAPI, HTTPException, Query

from config import settings
from flowAPI import get_flow, list_recent_flow_runs
from deploymentAPI import get_deployment

app = FastAPI(
    title="Cloud Data Pipeline API",
    description=(
        "Swagger UI for retrieving this project's Prefect flow, deployment, "
        "and recent flow-run details. These endpoints call the existing "
        "Prefect Cloud REST API helpers."
    ),
    version="1.0.0",
)

@app.get("/", tags=["General"])
def root() -> Dict[str, str]:
    """API welcome endpoint; Swagger documentation is available at /docs."""
    return {
        "message": "Cloud Data Pipeline API is running",
        "swagger_ui": "/docs",
        "openapi_schema": "/openapi.json",
    }


@app.get("/health", tags=["General"])
def health() -> Dict[str, str]:
    """Check that the FastAPI service is responding (does not test Prefect credentials)."""
    return {"status": "healthy"}


def _raise_api_error(exc: Exception) -> None:
    """Convert configuration/network/Prefect errors into useful HTTP responses."""
    if isinstance(exc, ValueError):
        raise HTTPException(status_code=400, detail=str(exc))
    if isinstance(exc, requests.exceptions.Timeout):
        raise HTTPException(status_code=504, detail="Timed out while contacting Prefect Cloud.")
    if isinstance(exc, requests.exceptions.HTTPError):
        response = exc.response
        status = response.status_code if response is not None else 502
        try:
            detail: Any = response.json() if response is not None else str(exc)
        except ValueError:
            detail = response.text[:1000] if response is not None else str(exc)
        # Avoid returning request headers or credentials.
        raise HTTPException(status_code=status, detail=detail)
    if isinstance(exc, requests.exceptions.RequestException):
        raise HTTPException(status_code=502, detail=f"Could not contact Prefect Cloud: {exc}")
    raise HTTPException(status_code=500, detail="Unexpected server error while retrieving Prefect data.")


@app.get("/flow", tags=["Prefect Flow"], summary="Get flow details")
def read_flow(
    flow_id: Optional[str] = Query(
        default=None,
        description="Optional Prefect flow UUID. Uses PREFECT_FLOW_ID from environment when omitted.",
    ),
) -> Dict[str, Any]:
    """Return flow name, ID, tags, and created/updated timestamps."""
    try:
        return get_flow(flow_id)
    except Exception as exc:
        _raise_api_error(exc)


@app.get("/deployment", tags=["Prefect Deployment"], summary="Get deployment details")
def read_deployment(
    deployment_id: Optional[str] = Query(
        default=None,
        description="Optional deployment UUID. Uses PREFECT_DEPLOYMENT_ID from environment when omitted.",
    ),
) -> Dict[str, Any]:
    """Return deployment name, ID, status, schedule, tags, entrypoint, and work pool."""
    try:
        return get_deployment(deployment_id)
    except Exception as exc:
        _raise_api_error(exc)


@app.get("/flow-runs", tags=["Prefect Flow"], summary="List recent flow runs")
def read_flow_runs(
    flow_id: Optional[str] = Query(
        default=None,
        description="Optional Prefect flow UUID. Uses PREFECT_FLOW_ID from environment when omitted.",
    ),
    limit: int = Query(default=5, ge=1, le=50, description="Number of recent runs to return (1–50)."),
) -> List[Dict[str, Any]]:
    """Return recent run names, states, and timestamps."""
    try:
        return list_recent_flow_runs(flow_id=flow_id, limit=limit)
    except Exception as exc:
        _raise_api_error(exc)


@app.get("/application-status", tags=["Application Overview"], summary="Get combined application details")
def application_status() -> Dict[str, Any]:
    """
    Return a combined response suitable for demonstrating Activity 3.2:
    flow details, deployment details, and recent flow runs.
    """
    try:
        flow = get_flow()
        deployment = get_deployment()
        runs = list_recent_flow_runs(limit=5)

        return {
            "application": "Cloud Data Pipeline",
            "flow": {
                "name": flow.get("name"),
                "id": flow.get("id"),
                "tags": flow.get("tags", []),
                "created": flow.get("created"),
                "updated": flow.get("updated"),
            },
            "deployment": {
                "name": deployment.get("name"),
                "id": deployment.get("id"),
                "status": deployment.get("status"),
                "tags": deployment.get("tags", []),
                "schedule": deployment.get("schedules") or deployment.get("schedule"),
                "entrypoint": deployment.get("entrypoint"),
                "work_pool_name": deployment.get("work_pool_name"),
                "updated": deployment.get("updated"),
            },
            "recent_flow_runs": [
                {
                    "name": run.get("name"),
                    "state": run.get("state_name"),
                    "start_time": run.get("start_time"),
                    "end_time": run.get("end_time"),
                }
                for run in runs
            ],
        }
    except Exception as exc:
        _raise_api_error(exc)
