"""OAuth 2.0 login for the integration user.

Supported flows:
  * client_credentials - External Client App / Connected App with the Client
    Credentials Flow enabled and a run-as user.
  * jwt - JWT Bearer Flow with a certificate uploaded to the app.

The Pub/Sub API needs three values on every call: the access token, the
instance URL and the org Id (tenant id). Session.refresh() gets all three.
"""
from __future__ import annotations

import logging
import threading
import time
from dataclasses import dataclass

import requests

from .config import SalesforceConfig

log = logging.getLogger(__name__)


class AuthError(RuntimeError):
    pass


@dataclass
class Credentials:
    access_token: str
    instance_url: str
    tenant_id: str
    issued_at: float


class Session:
    """Thread-safe holder of the current credentials. Call refresh() on 401/UNAUTHENTICATED."""

    def __init__(self, cfg: SalesforceConfig, http: requests.Session | None = None):
        self.cfg = cfg
        self.http = http or requests.Session()
        self._lock = threading.Lock()
        self._creds: Credentials | None = None

    def get(self) -> Credentials:
        with self._lock:
            if self._creds is None:
                self._creds = self._login()
            return self._creds

    def refresh(self, stale: Credentials | None = None) -> Credentials:
        """Log in again, unless another thread already replaced the stale token."""
        with self._lock:
            if self._creds is None or stale is None or self._creds.access_token == stale.access_token:
                self._creds = self._login()
            return self._creds

    # ------------------------------------------------------------------
    def _login(self) -> Credentials:
        url = self.cfg.login_url.rstrip("/") + "/services/oauth2/token"
        if self.cfg.auth == "client_credentials":
            data = {
                "grant_type": "client_credentials",
                "client_id": self.cfg.client_id,
                "client_secret": self.cfg.client_secret,
            }
        elif self.cfg.auth == "jwt":
            data = {
                "grant_type": "urn:ietf:params:oauth:grant-type:jwt-bearer",
                "assertion": self._jwt_assertion(),
            }
        else:
            raise AuthError(f"unknown auth type {self.cfg.auth!r}")
        resp = self.http.post(url, data=data, timeout=30)
        if resp.status_code != 200:
            raise AuthError(f"login failed ({resp.status_code}): {resp.text[:300]}")
        body = resp.json()
        token, instance = body["access_token"], body["instance_url"]
        tenant = self._org_id(token, instance, body)
        log.info("logged in to %s (org %s)", instance, tenant)
        return Credentials(token, instance, tenant, time.time())

    def _org_id(self, token: str, instance: str, token_body: dict) -> str:
        # The token response "id" is https://login.salesforce.com/id/<orgId>/<userId>
        ident = token_body.get("id", "")
        parts = ident.rstrip("/").split("/")
        if len(parts) >= 2 and parts[-2].startswith("00D"):
            return parts[-2]
        resp = self.http.get(
            instance.rstrip("/") + "/services/oauth2/userinfo",
            headers={"Authorization": f"Bearer {token}"},
            timeout=30,
        )
        resp.raise_for_status()
        return resp.json()["organization_id"]

    def _jwt_assertion(self) -> str:
        import jwt  # PyJWT, only needed for this flow

        with open(self.cfg.private_key_file, "rb") as fh:
            key = fh.read()
        aud = self.cfg.jwt_audience
        if not aud:
            sandbox = "sandbox" in self.cfg.login_url or "test.salesforce.com" in self.cfg.login_url
            aud = "https://test.salesforce.com" if sandbox else "https://login.salesforce.com"
        claims = {
            "iss": self.cfg.client_id,
            "sub": self.cfg.username,
            "aud": aud,
            "exp": int(time.time()) + 180,
        }
        return jwt.encode(claims, key, algorithm="RS256")
