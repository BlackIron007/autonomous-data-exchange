"""Headless Multi-Modal ConnectionBroker shared across CLI and Web UI."""

from __future__ import annotations

import json
import secrets
import sqlite3
import time
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from pathlib import Path
from typing import Any
from urllib.parse import urlencode

import httpx
from pydantic import BaseModel

from gtadx.auth.oauth import (
    SingleFlightTokenManager,
    build_jwt_client_assertion,
    generate_pkce_pair,
)
from gtadx.auth.vault import AuthType, CredentialRecord, SecretVault


class AuthFlowType(StrEnum):
    """Supported interactive or headless auth initiation flows."""

    PKCE_BROWSER = "pkce_browser"
    DEVICE_CODE = "device_code"


class AuthSessionStatus(StrEnum):
    """Lifecycle states of a stateful ConnectionBroker auth session."""

    PENDING = "PENDING"
    COMPLETED = "COMPLETED"
    EXPIRED = "EXPIRED"


class AuthSession(BaseModel):
    """Persistent auth session supporting both web callback URLs and RFC 8628 device flow."""

    session_id: str
    profile_name: str
    flow_type: AuthFlowType
    authorization_url: str
    token_url: str
    client_id: str
    state: str
    code_verifier: str | None = None
    redirect_uri: str | None = None
    device_code: str | None = None
    user_code: str | None = None
    verification_uri: str | None = None
    scopes: list[str]
    expires_at_utc: str
    status: AuthSessionStatus = AuthSessionStatus.PENDING


class ConnectionBroker:
    """Headless multi-modal credential and OAuth session broker."""

    def __init__(self, vault: SecretVault, session_db_path: Path | str = ":memory:") -> None:
        self.vault = vault
        self.token_manager = SingleFlightTokenManager(vault)
        self._conn = sqlite3.connect(str(session_db_path), check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._init_db()

    def _init_db(self) -> None:
        self._conn.execute(
            """
            CREATE TABLE IF NOT EXISTS auth_sessions (
                session_id TEXT PRIMARY KEY,
                payload_json TEXT NOT NULL
            )
            """
        )
        self._conn.commit()

    def _save_session(self, session: AuthSession) -> None:
        self._conn.execute(
            """
            INSERT INTO auth_sessions (session_id, payload_json)
            VALUES (?, ?)
            ON CONFLICT(session_id) DO UPDATE SET payload_json = excluded.payload_json
            """,
            (session.session_id, session.model_dump_json()),
        )
        self._conn.commit()

    def get_session(self, session_id: str) -> AuthSession | None:
        """Retrieve an AuthSession by ID."""
        row = self._conn.execute(
            "SELECT payload_json FROM auth_sessions WHERE session_id = ?",
            (session_id,),
        ).fetchone()
        if row is None:
            return None
        return AuthSession.model_validate_json(row["payload_json"])

    def register_static_profile(
        self,
        *,
        profile_name: str,
        auth_type: AuthType,
        api_key: str | None = None,
        access_token: str | None = None,
        db_uri: str | None = None,
        header_name: str = "Authorization",
        header_prefix: str = "Bearer",
    ) -> CredentialRecord:
        """Store an API key, static Bearer token, or DB URI profile in the vault."""
        record = CredentialRecord(
            profile_name=profile_name,
            auth_type=auth_type,
            api_key=api_key,
            access_token=access_token,
            db_uri=db_uri,
            header_name=header_name,
            header_prefix=header_prefix,
        )
        self.vault.set(record)
        return record

    def import_sf_cli_session(
        self,
        *,
        profile_name: str,
        sf_org_display_json: str | dict[str, Any],
        api_version: str = "v61.0",
    ) -> CredentialRecord:
        """Developer convenience: import `sf org display --json` session into encrypted vault."""
        parsed = (
            json.loads(sf_org_display_json)
            if isinstance(sf_org_display_json, str)
            else sf_org_display_json
        )
        res = parsed.get("result", parsed)
        access_token = str(res.get("accessToken") or "")
        instance_url = str(res.get("instanceUrl") or "")
        if not access_token or not instance_url:
            raise ValueError("sf org display JSON must contain accessToken and instanceUrl")

        record = CredentialRecord(
            profile_name=profile_name,
            auth_type=AuthType.BEARER,
            access_token=access_token,
            extra={
                "instance_url": instance_url.rstrip("/"),
                "api_version": api_version,
                "org_id": str(res.get("id", "")),
                "username": str(res.get("username", "")),
            },
        )
        self.vault.set(record)
        return record

    def start_pkce_session(
        self,
        *,
        profile_name: str,
        auth_url: str,
        token_url: str,
        client_id: str,
        redirect_uri: str,
        scopes: list[str] | None = None,
        ttl_seconds: int = 600,
    ) -> AuthSession:
        """Create a stateful OAuth 2.1 PKCE browser session usable by Web UI or CLI."""
        verifier, challenge = generate_pkce_pair()
        state = secrets.token_urlsafe(24)
        session_id = secrets.token_urlsafe(16)
        scope_list = scopes or []
        query = urlencode(
            {
                "response_type": "code",
                "client_id": client_id,
                "redirect_uri": redirect_uri,
                "state": state,
                "code_challenge": challenge,
                "code_challenge_method": "S256",
                **({"scope": " ".join(scope_list)} if scope_list else {}),
            }
        )
        sep = "&" if "?" in auth_url else "?"
        session = AuthSession(
            session_id=session_id,
            profile_name=profile_name,
            flow_type=AuthFlowType.PKCE_BROWSER,
            authorization_url=f"{auth_url}{sep}{query}",
            token_url=token_url,
            client_id=client_id,
            state=state,
            code_verifier=verifier,
            redirect_uri=redirect_uri,
            scopes=scope_list,
            expires_at_utc=(datetime.now(UTC) + timedelta(seconds=ttl_seconds)).isoformat(),
        )
        self._save_session(session)
        return session

    async def complete_pkce_session(
        self,
        *,
        session_id: str,
        code: str,
        state: str,
        http_client: httpx.AsyncClient,
    ) -> CredentialRecord:
        """Verify state and exchange PKCE authorization code for tokens."""
        session = self.get_session(session_id)
        if session is None:
            raise KeyError(f"Unknown auth session: {session_id!r}")
        if session.status != AuthSessionStatus.PENDING:
            raise ValueError(f"Auth session {session_id!r} is already {session.status}")
        if datetime.now(UTC) > datetime.fromisoformat(session.expires_at_utc):
            self._save_session(session.model_copy(update={"status": AuthSessionStatus.EXPIRED}))
            raise TimeoutError(f"Auth session {session_id!r} expired")
        if not secrets.compare_digest(session.state, state):
            raise PermissionError("OAuth state mismatch")

        resp = await http_client.post(
            session.token_url,
            data={
                "grant_type": "authorization_code",
                "code": code,
                "redirect_uri": session.redirect_uri or "",
                "client_id": session.client_id,
                "code_verifier": session.code_verifier or "",
            },
        )
        resp.raise_for_status()
        payload = resp.json()
        record = CredentialRecord(
            profile_name=session.profile_name,
            auth_type=AuthType.OAUTH2,
            access_token=payload["access_token"],
            refresh_token=payload.get("refresh_token"),
            expires_at_epoch=time.time() + float(payload.get("expires_in", 3600)),
            client_id=session.client_id,
            token_url=session.token_url,
            scopes=session.scopes,
        )
        self.vault.set(record)
        self._save_session(session.model_copy(update={"status": AuthSessionStatus.COMPLETED}))
        return record

    async def start_device_flow(
        self,
        *,
        profile_name: str,
        device_auth_url: str,
        token_url: str,
        client_id: str,
        http_client: httpx.AsyncClient,
        scopes: list[str] | None = None,
    ) -> AuthSession:
        """Initiate an RFC 8628 headless Device Authorization Grant session."""
        scope_list = scopes or []
        resp = await http_client.post(
            device_auth_url,
            data={
                "client_id": client_id,
                **({"scope": " ".join(scope_list)} if scope_list else {}),
            },
        )
        resp.raise_for_status()
        payload = resp.json()
        expires_in = int(payload.get("expires_in", 600))
        verification_uri = payload.get("verification_uri_complete") or payload["verification_uri"]
        session = AuthSession(
            session_id=secrets.token_urlsafe(16),
            profile_name=profile_name,
            flow_type=AuthFlowType.DEVICE_CODE,
            authorization_url=verification_uri,
            token_url=token_url,
            client_id=client_id,
            state=secrets.token_urlsafe(12),
            device_code=payload["device_code"],
            user_code=payload["user_code"],
            verification_uri=verification_uri,
            scopes=scope_list,
            expires_at_utc=(datetime.now(UTC) + timedelta(seconds=expires_in)).isoformat(),
        )
        self._save_session(session)
        return session

    async def poll_device_flow(
        self,
        *,
        session_id: str,
        http_client: httpx.AsyncClient,
    ) -> CredentialRecord:
        """Exchange an authorized RFC 8628 device_code for OAuth tokens."""
        session = self.get_session(session_id)
        if session is None:
            raise KeyError(f"Unknown auth session: {session_id!r}")
        if not session.device_code:
            raise ValueError(f"Auth session {session_id!r} is not a device flow session")

        resp = await http_client.post(
            session.token_url,
            data={
                "grant_type": "urn:ietf:params:oauth:grant-type:device_code",
                "device_code": session.device_code,
                "client_id": session.client_id,
            },
        )
        resp.raise_for_status()
        payload = resp.json()
        record = CredentialRecord(
            profile_name=session.profile_name,
            auth_type=AuthType.OAUTH2,
            access_token=payload["access_token"],
            refresh_token=payload.get("refresh_token"),
            expires_at_epoch=time.time() + float(payload.get("expires_in", 3600)),
            client_id=session.client_id,
            token_url=session.token_url,
            scopes=session.scopes,
        )
        self.vault.set(record)
        self._save_session(session.model_copy(update={"status": AuthSessionStatus.COMPLETED}))
        return record

    async def exchange_jwt_bearer(
        self,
        *,
        profile_name: str,
        token_url: str,
        issuer: str,
        subject: str,
        signing_secret: str,
        http_client: httpx.AsyncClient,
        scopes: list[str] | None = None,
    ) -> CredentialRecord:
        """Perform an RFC 7523 / Workload Identity short-lived JWT Bearer exchange."""
        assertion = build_jwt_client_assertion(
            issuer=issuer,
            subject=subject,
            audience=token_url,
            signing_secret=signing_secret,
        )
        scope_list = scopes or []
        resp = await http_client.post(
            token_url,
            data={
                "grant_type": "urn:ietf:params:oauth:grant-type:jwt-bearer",
                "assertion": assertion,
                **({"scope": " ".join(scope_list)} if scope_list else {}),
            },
        )
        resp.raise_for_status()
        payload = resp.json()
        record = CredentialRecord(
            profile_name=profile_name,
            auth_type=AuthType.JWT_BEARER,
            access_token=payload["access_token"],
            expires_at_epoch=time.time() + float(payload.get("expires_in", 900)),
            client_id=issuer,
            client_secret=signing_secret,
            token_url=token_url,
            scopes=scope_list,
            extra={"subject": subject},
        )
        self.vault.set(record)
        return record

    async def get_auth_headers(
        self,
        profile_name: str,
        http_client: httpx.AsyncClient,
    ) -> dict[str, str]:
        """Return ready-to-send HTTP authorization headers, refreshing single-flight if needed."""
        record = await self.token_manager.get_valid_credential(profile_name, http_client)
        if record.auth_type == AuthType.API_KEY:
            token = record.api_key or ""
            if record.header_prefix:
                return {record.header_name: f"{record.header_prefix} {token}".strip()}
            return {record.header_name: token}
        if record.access_token:
            return {record.header_name: f"{record.header_prefix} {record.access_token}".strip()}
        return {}

    def close(self) -> None:
        self._conn.close()
