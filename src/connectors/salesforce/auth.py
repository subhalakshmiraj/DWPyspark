"""Salesforce authentication for Bulk API 2.0 / REST."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Dict, Optional
from urllib.parse import urljoin

import requests

from src.common.logging_utils import get_logger

logger = get_logger(__name__)

DEFAULT_API_VERSION = "59.0"


@dataclass(frozen=True)
class SalesforceSession:
    access_token: str
    instance_url: str
    api_version: str = DEFAULT_API_VERSION

    @property
    def data_url(self) -> str:
        return f"{self.instance_url.rstrip('/')}/services/data/v{self.api_version}"

    def auth_headers(self, content_type: Optional[str] = "application/json") -> Dict[str, str]:
        headers = {
            "Authorization": f"Bearer {self.access_token}",
            "Accept": "application/json",
        }
        if content_type:
            headers["Content-Type"] = content_type
        return headers


def _login_host(domain: str) -> str:
    """
    domain:
      - login  -> https://login.salesforce.com
      - test   -> https://test.salesforce.com
      - custom My Domain host, e.g. mycompany.my.salesforce.com
    """
    d = (domain or "login").strip().lower()
    if d in {"login", "production", "prod"}:
        return "https://login.salesforce.com"
    if d in {"test", "sandbox"}:
        return "https://test.salesforce.com"
    if d.startswith("https://"):
        return d.rstrip("/")
    return f"https://{d}"


def authenticate(conn: Dict[str, Any]) -> SalesforceSession:
    """
    Authenticate using username-password OAuth (same pattern Informatica often uses).

    Required: username, password
    Optional: security_token (appended to password), client_id, client_secret, domain, api_version

    For Connected App password flow, set client_id / client_secret.
    If omitted, uses the legacy Salesforce CLI / resource-owner defaults many orgs still allow
    only when a Connected App is configured — prefer setting SF_CLIENT_ID / SF_CLIENT_SECRET.
    """
    username = conn.get("username") or conn.get("user")
    password = conn.get("password")
    token = conn.get("security_token") or conn.get("token") or ""
    domain = conn.get("domain", "login")
    api_version = str(conn.get("api_version") or DEFAULT_API_VERSION)

    if not username or password is None:
        raise ValueError("Salesforce connection requires username and password")

    # Salesforce expects password + security token concatenated when token is enabled
    full_password = f"{password}{token}" if token else str(password)

    client_id = conn.get("client_id") or conn.get("consumer_key")
    client_secret = conn.get("client_secret") or conn.get("consumer_secret")

    if not client_id or not client_secret:
        raise ValueError(
            "Salesforce Connected App credentials are required for Bulk API 2.0. "
            "Set SF_CLIENT_ID and SF_CLIENT_SECRET (OAuth client_id / client_secret) in .env, "
            "and ensure the Connected App allows the password flow (or use a sandbox app)."
        )

    token_url = urljoin(_login_host(domain) + "/", "services/oauth2/token")
    payload = {
        "grant_type": "password",
        "client_id": client_id,
        "client_secret": client_secret,
        "username": username,
        "password": full_password,
    }

    logger.info(
        "Authenticating to Salesforce domain=%s user=%s api=v%s",
        domain,
        username,
        api_version,
    )
    resp = requests.post(token_url, data=payload, timeout=60)
    if resp.status_code >= 400:
        raise RuntimeError(
            f"Salesforce auth failed ({resp.status_code}): {resp.text[:500]}"
        )

    body = resp.json()
    access_token = body.get("access_token")
    instance_url = body.get("instance_url")
    if not access_token or not instance_url:
        raise RuntimeError(f"Salesforce auth response missing token/instance_url: {body}")

    return SalesforceSession(
        access_token=access_token,
        instance_url=instance_url,
        api_version=api_version,
    )
