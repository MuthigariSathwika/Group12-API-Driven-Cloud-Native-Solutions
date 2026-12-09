"""
apiTests.py  --  Prefect Cloud REST API: status-code tests
================================================================
Assignment activity 3.3 -- exercises the same built-in Prefect REST API as
flowAPI.py / deploymentAPI.py and VERIFIES the HTTP status code of each call,
including deliberate failures:

    200  valid requests (flow, deployment, runs, logs, artifacts, counts)
    404  unknown flow id
    422  malformed request body
    401  invalid API key (Prefect Cloud only)

Each request/response pair is saved as JSON in docs/api_samples/ so it can be
pasted into the report next to your Postman / API-client screenshots.

Run:
    cp ../.env.example ../.env   # fill in real values first
    python apiTests.py
"""

import json
import logging
import os
import uuid

import requests

from config import settings

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("apiTests")

SAMPLES_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "docs", "api_samples")
os.makedirs(SAMPLES_DIR, exist_ok=True)


def _call(name, method, path, expected, body=None, headers=None, results=None):
    """Send one request, compare its status with `expected`, save the sample."""
    url = f"{settings.workspace_base_url}{path}"
    response = requests.request(method, url, headers=headers or settings.auth_headers, json=body, timeout=15)
    ok = response.status_code == expected
    try:
        payload = response.json()
    except ValueError:
        payload = response.text
    with open(os.path.join(SAMPLES_DIR, f"{name}.json"), "w") as fh:
        json.dump({"request": {"method": method, "url": url, "body": body},
                   "response": {"status": response.status_code, "body": payload}}, fh, indent=2, default=str)
    logger.info("[%s] %-28s %-4s %-26s -> %s (expected %s, %.3fs)", "PASS" if ok else "FAIL",
                name, method, path.split("/")[1] if "/" in path else path, response.status_code, expected,
                response.elapsed.total_seconds())
    results.append((name, method, path, response.status_code, expected, ok))
    return payload


def run():
    """Run every test and print a summary table."""
    settings.validate()
    results = []

    flow_id = settings.PREFECT_FLOW_ID or (flows[0]["id"] if flows else None)
    deployment_id = settings.PREFECT_DEPLOYMENT_ID or (deployments[0]["id"] if deployments else None)

    flows = _call("01_list_flows", "POST", "/flows/filter", 200, {"limit": 10}, results=results)
    deployments = _call("02_list_deployments", "POST", "/deployments/filter", 200, {"limit": 10}, results=results)
    _call("03_recent_flow_runs", "POST", "/flow_runs/filter", 200,
          {"limit": 5, "sort": "START_TIME_DESC",
           "flow_runs": {"state": {"type": {"any_": ["COMPLETED", "FAILED", "RUNNING"]}}}}, results=results)
    _call("04_logs", "POST", "/logs/filter", 200, {"limit": 5, "sort": "TIMESTAMP_DESC"}, results=results)
    _call("05_run_count", "POST", "/flow_runs/count", 200, {"flows": { "id": {"any_": [flow_id]}}, "deployments": { "id": {"any_": [deployment_id]}}, "flow_runs": { "state": { "type": {"any_": ["COMPLETED"]}}}}, results=results)

    if flow_id:
        _call("06_flow_by_id", "GET", f"/flows/{flow_id}", 200, results=results)
    if deployment_id:
        _call("07_deployment_by_id", "GET", f"/deployments/{deployment_id}", 200, results=results)

    _call("08_unknown_flow_404", "GET", f"/flows/{uuid.uuid4()}", 404, results=results)
    _call("09_bad_body_422", "POST", "/flows/filter", 422, {"limit": "not-a-number"}, results=results)
    if settings.PREFECT_API_KEY and "api.prefect.cloud" in settings.BASE_URL:
        _call("10_bad_key_401", "GET", f"/flows/{uuid.uuid4()}", 401,
              headers={"Authorization": "Bearer pnu_invalid"}, results=results)

    print("\n" + "=" * 86)
    print(f"{'Test':26}{'Method':8}{'Endpoint':30}{'Status':8}{'Expected':10}{'Result'}")
    print("=" * 86)
    for name, method, path, status, expected, ok in results:
        print(f"{name:26}{method:8}{path[:28]:30}{status:<8}{expected:<10}{'PASS' if ok else 'FAIL'}")
    print("=" * 86)
    print(f"{sum(r[-1] for r in results)}/{len(results)} tests passed")
    return results


if __name__ == "__main__":
    run()
