"""
config.py
---------
Centralized, environment-driven configuration for the Prefect Cloud REST
API helper scripts (deploymentAPI.py, flowAPI.py).

SECURITY NOTE: An earlier version of this project had a live Prefect
Cloud API key hardcoded directly in these files. That key must be
treated as compromised -- rotate/revoke it in the Prefect Cloud UI.
Every credential now comes from environment variables loaded via
python-dotenv; nothing sensitive is committed to source control.
"""

import os
from dotenv import load_dotenv

load_dotenv()


class Settings:
    """Typed wrapper around the Prefect Cloud environment variables."""

    PREFECT_API_KEY: str = os.getenv("PREFECT_API_KEY", "")
    PREFECT_ACCOUNT_ID: str = os.getenv("PREFECT_ACCOUNT_ID", "")
    PREFECT_WORKSPACE_ID: str = os.getenv("PREFECT_WORKSPACE_ID", "")
    PREFECT_DEPLOYMENT_ID: str = os.getenv("PREFECT_DEPLOYMENT_ID", "")
    PREFECT_FLOW_ID: str = os.getenv("PREFECT_FLOW_ID", "")

    BASE_URL: str = "https://api.prefect.cloud/api"

    @property
    def workspace_base_url(self) -> str:
        """Base URL scoped to the configured account + workspace."""
        return f"{self.BASE_URL}/accounts/{self.PREFECT_ACCOUNT_ID}/workspaces/{self.PREFECT_WORKSPACE_ID}"

    @property
    def auth_headers(self) -> dict:
        """Standard bearer-auth headers for Prefect Cloud REST calls."""
        return {
            "Authorization": f"Bearer {self.PREFECT_API_KEY}",
            "Content-Type": "application/json",
        }

    def validate(self) -> None:
        """Raise a clear error if required credentials are missing."""
        missing = [
            name for name in ("PREFECT_API_KEY", "PREFECT_ACCOUNT_ID", "PREFECT_WORKSPACE_ID")
            if not getattr(self, name)
        ]
        if missing:
            raise EnvironmentError(
                f"Missing required Prefect Cloud env vars: {', '.join(missing)}. "
                f"Copy .env.example to .env and fill in real values."
            )


settings = Settings()
