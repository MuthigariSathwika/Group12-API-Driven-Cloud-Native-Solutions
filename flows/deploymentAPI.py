"""
deploymentAPI.py  --  Prefect Cloud REST API: Deployment Info
====================================================================
Fetches this project's deployment details (name, status, schedule, work
pool, tags, entrypoint) directly from the Prefect Cloud REST API -- useful
for scripting/monitoring outside the Prefect UI itself (e.g. a status-check
job, a Slack bot, a custom dashboard).

Credentials are loaded entirely from environment variables (see
config.py) -- never hardcoded.

Run:
    cp ../.env.example ../.env   # fill in real values first
    python deploymentAPI.py
"""

import logging

import requests

from config import settings

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("deploymentAPI")


def get_deployment(deployment_id: str = None) -> dict:
    """
    Fetch a single deployment's details from Prefect Cloud.

    Args:
        deployment_id: Deployment UUID. Defaults to PREFECT_DEPLOYMENT_ID
                        from the environment if not provided.

    Returns:
        dict: the deployment's JSON representation.
    """
    settings.validate()
    deployment_id = deployment_id or settings.PREFECT_DEPLOYMENT_ID
    if not deployment_id:
        raise ValueError("No deployment_id provided and PREFECT_DEPLOYMENT_ID is not set.")

    url = f"{settings.workspace_base_url}/deployments/{deployment_id}"
    logger.info("Fetching deployment info from %s", url)

    response = requests.get(url, headers=settings.auth_headers, timeout=15)
    logger.info("HTTP status code: %s %s", response.status_code, response.reason)
    response.raise_for_status()
    data = response.json()

    schedules = data.get("schedules") or []
    interval = schedules[0].get("schedule", {}).get("interval") if schedules else data.get("schedule")
    logger.info("Deployment name   : %s", data.get("name"))
    logger.info("Deployment id     : %s", data.get("id"))
    logger.info("Status            : %s", data.get("status"))
    logger.info("Tags              : %s", data.get("tags"))
    logger.info("Schedule interval : %s", interval)
    logger.info("Entrypoint        : %s", data.get("entrypoint"))
    logger.info("Work pool         : %s", data.get("work_pool_name"))
    logger.info("Last updated      : %s", data.get("updated"))
    return data


def run():
    """Entry point for standalone execution."""
    return get_deployment()


if __name__ == "__main__":
    run()
