"""
flowAPI.py  --  Prefect Cloud REST API: Flow Info
=======================================================
Fetches this project's flow metadata (id, name, tags, created/updated
timestamps) directly from the Prefect Cloud REST API, and lists its
recent flow runs -- a lightweight way to check pipeline health without
opening the Prefect UI.

Credentials are loaded entirely from environment variables (see
config.py) -- never hardcoded.

Run:
    cp ../.env.example ../.env   # fill in real values first
    python flowAPI.py
"""

import logging

import requests

from config import settings

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("flowAPI")


def get_flow(flow_id: str = None) -> dict:
    """
    Fetch a single flow's details from Prefect Cloud.

    Args:
        flow_id: Flow UUID. Defaults to PREFECT_FLOW_ID from the
                 environment if not provided.

    Returns:
        dict: the flow's JSON representation.
    """
    settings.validate()
    flow_id = flow_id or settings.PREFECT_FLOW_ID
    if not flow_id:
        raise ValueError("No flow_id provided and PREFECT_FLOW_ID is not set.")

    url = f"{settings.workspace_base_url}/flows/{flow_id}"
    logger.info("Fetching flow info from %s", url)

    response = requests.get(url, headers=settings.auth_headers, timeout=15)
    logger.info("HTTP status code: %s %s", response.status_code, response.reason)
    response.raise_for_status()
    data = response.json()

    logger.info("Flow name : %s", data.get("name"))
    logger.info("Flow id   : %s", data.get("id"))
    logger.info("Tags      : %s", data.get("tags"))
    logger.info("Created   : %s", data.get("created"))
    logger.info("Updated   : %s", data.get("updated"))
    return data


def list_recent_flow_runs(flow_id: str = None, limit: int = 5) -> list:
    """
    List the most recent flow runs for a given flow, most recent first.

    Args:
        flow_id: Flow UUID. Defaults to PREFECT_FLOW_ID from the environment.
        limit: Max number of runs to return.

    Returns:
        list: flow run summaries (name, state, start/end times).
    """
    settings.validate()
    flow_id = flow_id or settings.PREFECT_FLOW_ID
    if not flow_id:
        raise ValueError("No flow_id provided and PREFECT_FLOW_ID is not set.")

    url = f"{settings.workspace_base_url}/flow_runs/filter"
    payload = {
        "flows": {"id": {"any_": [flow_id]}},
        "flow_runs": {"state": {"type": {"any_": ["COMPLETED", "FAILED", "RUNNING"]}}},
        "sort": "START_TIME_DESC",
        "limit": limit,
    }
    logger.info("Fetching last %d flow run(s) for flow_id=%s", limit, flow_id)

    response = requests.post(url, headers=settings.auth_headers, json=payload, timeout=15)
    logger.info("HTTP status code: %s %s", response.status_code, response.reason)
    response.raise_for_status()
    runs = response.json()

    for run in runs:
        logger.info("Run: %s | state=%s | start=%s", run.get("name"), run.get("state_name"), run.get("start_time"))
    return runs


def run():
    """Entry point for standalone execution: flow info + recent runs."""
    flow = get_flow()
    recent_runs = list_recent_flow_runs()
    return {"flow": flow, "recent_runs": recent_runs}


if __name__ == "__main__":
    run()
