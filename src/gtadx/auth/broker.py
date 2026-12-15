"""Headless Multi-Modal ConnectionBroker shared across CLI and Web UI."""

from __future__ import annotations

import contextlib
import json
import secrets
import sqlite3
import threading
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
from gtadx.auth.vault import (
    AuthType,
    CredentialRecord,
    SecretVault,
    validate_header_name,
    validate_http_credential_value,
)


class AuthFlowType(StrEnum):
    """Supported interactive or headless auth initiation flows."""

    PKCE_BROWSER = "pkce_browser"
    DEVICE_CODE = "device_code"


class AuthSessionStatus(StrEnum):
    """Lifecycle states of a stateful ConnectionBroker auth session."""

    PENDING = "PENDING"
    EXCHANGING = "EXCHANGING"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"
    EXPIRED = "EXPIRED"


class AuthSession(BaseModel):
    """Persistent auth session supporting web callback URLs and RFC 8628 device flow."""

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
    owner_session_id: str = "default"
    frontend_origin: str | None = None
    side: str | None = None
    conn_id: str | None = None
    provider_id: str | None = None
    instance_url: str | None = None
    protocol: str | None = None
    profile_template: str | None = None
    api_version: str = "v61.0"
    allow_private_network: bool = False
    result_conn_id: str | None = None
    result_status: str | None = None
    result_protocol: str | None = None
    result_entity_count: int | None = None
    result_error: str | None = None
    result_error_detail: dict[str, Any] | None = None


class ConnectionBroker:
    """Headless multi-modal credential and OAuth session broker."""

    def __init__(
        self,
        vault: SecretVault,
        session_db_path: Path | str = ":memory:",
        *,
        allow_private_network: bool = False,
    ) -> None:
        self.vault = vault
        self.token_manager = SingleFlightTokenManager(
            vault, allow_private_network=allow_private_network
        )
        self._db_lock = threading.Lock()
        self._conn = sqlite3.connect(str(session_db_path), check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._init_db()

    def _init_db(self) -> None:
        with self._db_lock:
            self._conn.execute(
                """
                CREATE TABLE IF NOT EXISTS auth_sessions (
                    session_id TEXT PRIMARY KEY,
                    state TEXT,
                    payload_json TEXT NOT NULL
                )
                """
            )
            cols = {
                str(r["name"])
                for r in self._conn.execute("PRAGMA table_info(auth_sessions)").fetchall()
            }
            if "state" not in cols:
                self._conn.execute("ALTER TABLE auth_sessions ADD COLUMN state TEXT")
                rows = self._conn.execute(
                    "SELECT session_id, payload_json FROM auth_sessions"
                ).fetchall()
                for r in rows:
                    with contextlib.suppress(Exception):
                        loaded = AuthSession.model_validate_json(r["payload_json"])
                        self._conn.execute(
                            "UPDATE auth_sessions SET state = ? WHERE session_id = ?",
                            (loaded.state, r["session_id"]),
                        )
            self._conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_auth_sessions_state ON auth_sessions(state)"
            )
            self._conn.commit()

    def _save_session(self, session: AuthSession) -> None:
        with self._db_lock:
            self._save_session_unlocked(session)

    def _save_session_unlocked(self, session: AuthSession) -> None:
        self._conn.execute(
            """
            INSERT INTO auth_sessions (session_id, state, payload_json)
            VALUES (?, ?, ?)
            ON CONFLICT(session_id) DO UPDATE SET
                state = excluded.state,
                payload_json = excluded.payload_json
            """,
            (session.session_id, session.state, session.model_dump_json()),
        )
        self._conn.commit()

    def get_session(self, session_id: str) -> AuthSession | None:
        """Retrieve an AuthSession by ID."""
        with self._db_lock:
            row = self._conn.execute(
                "SELECT payload_json FROM auth_sessions WHERE session_id = ?",
                (session_id,),
            ).fetchone()
        if row is None:
            return None
        return AuthSession.model_validate_json(row["payload_json"])

    def get_session_by_state(self, state: str) -> AuthSession | None:
        """Retrieve an AuthSession by its CSRF state token."""
        if not state:
            return None
        with self._db_lock:
            row = self._conn.execute(
                "SELECT payload_json FROM auth_sessions WHERE state = ?",
                (state,),
            ).fetchone()
        if row is None:
            return None
        return AuthSession.model_validate_json(row["payload_json"])

    def _ephemeral_secret_profile(self, session_id: str) -> str:
        return f"__pkce_secret_{session_id}"

    def claim_pending_pkce_state(self, state: str) -> AuthSession:
        """Atomically transition a PENDING, non-expired PKCE session by state -> EXCHANGING."""
        if not state:
            raise KeyError("Missing OAuth state")
        with self._db_lock:
            row = self._conn.execute(
                "SELECT payload_json FROM auth_sessions WHERE state = ?",
                (state,),
            ).fetchone()
            if row is None:
                raise KeyError("Unknown OAuth state")
            session = AuthSession.model_validate_json(row["payload_json"])
            if session.flow_type != AuthFlowType.PKCE_BROWSER:
                raise ValueError("Invalid OAuth session type")
            if session.status != AuthSessionStatus.PENDING:
                raise ValueError(f"OAuth session is already {session.status.value}")
            if datetime.now(UTC) > datetime.fromisoformat(session.expires_at_utc):
                expired = session.model_copy(
                    update={
                        "status": AuthSessionStatus.EXPIRED,
                        "result_status": "expired",
                        "result_error": "Sign-in session timed out. Please try again.",
                    }
                )
                self._save_session_unlocked(expired)
                with contextlib.suppress(Exception):
                    self.vault.delete(self._ephemeral_secret_profile(session.session_id))
                raise TimeoutError(f"OAuth state {state!r} expired")
            claimed = session.model_copy(update={"status": AuthSessionStatus.EXCHANGING})
            self._save_session_unlocked(claimed)
            return claimed

    def mark_session_failed(self, session_id: str, error_message: str) -> AuthSession | None:
        """Transition a session to FAILED and wipe any ephemeral client_secret."""
        with contextlib.suppress(Exception):
            self.vault.delete(self._ephemeral_secret_profile(session_id))
        with self._db_lock:
            row = self._conn.execute(
                "SELECT payload_json FROM auth_sessions WHERE session_id = ?",
                (session_id,),
            ).fetchone()
            if row is None:
                return None
            session = AuthSession.model_validate_json(row["payload_json"])
            updated = session.model_copy(
                update={
                    "status": AuthSessionStatus.FAILED,
                    "result_status": "error",
                    "result_error": error_message,
                }
            )
            self._save_session_unlocked(updated)
            return updated

    def mark_session_completed(
        self,
        session_id: str,
        *,
        result_status: str = "connected",
        result_conn_id: str | None = None,
        instance_url: str | None = None,
        result_protocol: str | None = None,
        result_entity_count: int | None = None,
        result_error: str | None = None,
        result_error_detail: dict[str, Any] | None = None,
    ) -> AuthSession | None:
        with self._db_lock:
            row = self._conn.execute(
                "SELECT payload_json FROM auth_sessions WHERE session_id = ?",
                (session_id,),
            ).fetchone()
            if row is None:
                return None
            session = AuthSession.model_validate_json(row["payload_json"])
            updates: dict[str, Any] = {
                "status": AuthSessionStatus.COMPLETED,
                "result_status": result_status,
                "result_conn_id": result_conn_id,
                "result_protocol": result_protocol,
                "result_entity_count": result_entity_count,
                "result_error": result_error,
                "result_error_detail": result_error_detail,
            }
            if instance_url:
                updates["instance_url"] = instance_url
            updated = session.model_copy(update=updates)
            self._save_session_unlocked(updated)
            return updated

    def register_static_profile(
        self,
        *,
        profile_name: str,
        auth_type: AuthType,
        api_key: str | None = None,
        access_token: str | None = None,
        db_uri: str | None = None,
        header_name: str = "Authorization",
        header_prefix: str | None = None,
        client_id: str | None = None,
        client_secret: str | None = None,
        token_url: str | None = None,
        scopes: list[str] | None = None,
    ) -> CredentialRecord:
        """Store an API key, Bearer token, DB URI, or OAuth client_credentials profile in vault."""
        clean_header = validate_header_name(header_name)
        if header_prefix is None:
            resolved_prefix = (
                ""
                if auth_type == AuthType.API_KEY and clean_header.lower() != "authorization"
                else "Bearer"
            )
        else:
            resolved_prefix = header_prefix.strip()
        clean_api_key = (
            validate_http_credential_value(api_key, "API key") if api_key is not None else None
        )
        clean_access_token = (
            validate_http_credential_value(access_token, "Access token")
            if access_token is not None
            else None
        )
        clean_client_id = (
            validate_http_credential_value(client_id, "Client ID")
            if client_id is not None
            else None
        )
        clean_client_secret = (
            validate_http_credential_value(client_secret, "Client secret")
            if client_secret is not None
            else None
        )
        if resolved_prefix:
            resolved_prefix = validate_http_credential_value(resolved_prefix, "Header prefix")
        if auth_type == AuthType.CLIENT_CREDENTIALS and (
            not token_url or not clean_client_id or not clean_client_secret
        ):
            raise ValueError(
                "OAuth client credentials require token_url, client_id, and client_secret."
            )
        record = CredentialRecord(
            profile_name=profile_name,
            auth_type=auth_type,
            api_key=clean_api_key,
            access_token=clean_access_token,
            db_uri=db_uri,
            header_name=clean_header,
            header_prefix=resolved_prefix,
            client_id=clean_client_id,
            client_secret=clean_client_secret,
            token_url=token_url,
            scopes=list(scopes or []),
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
        client_secret: str | None = None,
        owner_session_id: str = "default",
        frontend_origin: str | None = None,
        side: str | None = None,
        conn_id: str | None = None,
        provider_id: str | None = None,
        instance_url: str | None = None,
        protocol: str | None = None,
        profile_template: str | None = None,
        api_version: str = "v61.0",
        allow_private_network: bool = False,
        prompt: str | None = "login",
    ) -> AuthSession:
        """Create a stateful OAuth 2.1 PKCE browser session usable by Web UI or CLI."""
        verifier, challenge = generate_pkce_pair()
        state = secrets.token_urlsafe(24)
        session_id = secrets.token_urlsafe(16)
        scope_list = scopes or []
        clean_prompt = prompt.strip() if prompt else ""
        query = urlencode(
            {
                "response_type": "code",
                "client_id": client_id,
                "redirect_uri": redirect_uri,
                "state": state,
                "code_challenge": challenge,
                "code_challenge_method": "S256",
                **({"scope": " ".join(scope_list)} if scope_list else {}),
                **({"prompt": clean_prompt} if clean_prompt else {}),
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
            owner_session_id=owner_session_id,
            frontend_origin=frontend_origin,
            side=side,
            conn_id=conn_id,
            provider_id=provider_id,
            instance_url=instance_url,
            protocol=protocol,
            profile_template=profile_template,
            api_version=api_version,
            allow_private_network=allow_private_network,
        )
        # Keep optional confidential client_secret strictly in SecretVault, never in SQLite state.
        if client_secret:
            self.vault.set(
                CredentialRecord(
                    profile_name=self._ephemeral_secret_profile(session_id),
                    auth_type=AuthType.OAUTH2,
                    client_id=client_id,
                    client_secret=client_secret,
                    token_url=token_url,
                )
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
        preclaimed_session: AuthSession | None = None,
    ) -> CredentialRecord:
        """Verify state and exchange PKCE authorization code for tokens."""
        session = preclaimed_session or self.get_session(session_id)
        if session is None:
            raise KeyError(f"Unknown auth session: {session_id!r}")
        if preclaimed_session is None:
            if session.status != AuthSessionStatus.PENDING:
                raise ValueError(f"Auth session {session_id!r} is already {session.status}")
            if datetime.now(UTC) > datetime.fromisoformat(session.expires_at_utc):
                self._save_session(
                    session.model_copy(
                        update={
                            "status": AuthSessionStatus.EXPIRED,
                            "result_status": "expired",
                        }
                    )
                )
                with contextlib.suppress(Exception):
                    self.vault.delete(self._ephemeral_secret_profile(session_id))
                raise TimeoutError(f"Auth session {session_id!r} expired")
            if not secrets.compare_digest(session.state, state):
                raise PermissionError("OAuth state mismatch")

        ephemeral_key = self._ephemeral_secret_profile(session.session_id)
        ephemeral = self.vault.get(ephemeral_key)
        client_secret = ephemeral.client_secret if ephemeral is not None else None
        try:
            form_data: dict[str, str] = {
                "grant_type": "authorization_code",
                "code": code,
                "redirect_uri": session.redirect_uri or "",
                "client_id": session.client_id,
                "code_verifier": session.code_verifier or "",
            }
            if client_secret:
                form_data["client_secret"] = client_secret
            resp = await http_client.post(session.token_url, data=form_data)
            resp.raise_for_status()
            payload = resp.json()
        finally:
            with contextlib.suppress(Exception):
                self.vault.delete(ephemeral_key)

        raw_expires = payload.get("expires_in")
        expires_at_epoch: float | None = None
        if raw_expires is not None:
            with contextlib.suppress(TypeError, ValueError):
                expires_at_epoch = time.time() + float(raw_expires)

        raw_scope = payload.get("scope")
        if isinstance(raw_scope, str) and raw_scope.strip():
            granted_scopes = [s for s in raw_scope.split() if s]
        elif isinstance(raw_scope, list):
            granted_scopes = [str(s).strip() for s in raw_scope if str(s).strip()]
        else:
            granted_scopes = list(session.scopes)

        token_instance_url = str(payload.get("instance_url") or session.instance_url or "").strip()
        extra: dict[str, str] = {}
        if token_instance_url:
            extra["instance_url"] = token_instance_url.rstrip("/")

        record = CredentialRecord(
            profile_name=session.profile_name,
            auth_type=AuthType.OAUTH2,
            access_token=payload["access_token"],
            refresh_token=payload.get("refresh_token"),
            expires_at_epoch=expires_at_epoch,
            client_id=session.client_id,
            client_secret=client_secret,
            token_url=session.token_url,
            auth_url=session.authorization_url.split("?")[0],
            redirect_uri=session.redirect_uri,
            scopes=granted_scopes,
            extra=extra,
        )
        self.vault.set(record)
        self._save_session(
            session.model_copy(
                update={
                    "status": AuthSessionStatus.COMPLETED,
                    "result_status": None,
                    "instance_url": extra.get("instance_url") or session.instance_url,
                }
            )
        )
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

    def _format_auth_headers(self, record: CredentialRecord) -> dict[str, str]:
        if record.auth_type == AuthType.API_KEY:
            token = record.api_key or ""
            if record.header_prefix:
                return {record.header_name: f"{record.header_prefix} {token}".strip()}
            return {record.header_name: token}
        if record.access_token:
            if record.header_prefix:
                return {record.header_name: f"{record.header_prefix} {record.access_token}".strip()}
            return {record.header_name: record.access_token}
        return {}

    def can_auto_refresh(self, profile_name: str) -> bool:
        """Return True if the stored profile supports automated token renewal."""
        record = self.vault.get(profile_name)
        if record is None:
            return False
        return self.token_manager.can_auto_refresh(record)

    async def get_auth_headers(
        self,
        profile_name: str,
        http_client: httpx.AsyncClient,
    ) -> dict[str, str]:
        """Return ready-to-send HTTP authorization headers, refreshing single-flight if needed."""
        record = await self.token_manager.get_valid_credential(profile_name, http_client)
        return self._format_auth_headers(record)

    async def force_refresh_auth_headers(
        self,
        profile_name: str,
        http_client: httpx.AsyncClient,
        *,
        failed_headers: dict[str, str] | None = None,
    ) -> dict[str, str]:
        """Reactively renew credentials after a 401 and return updated headers."""
        current = self.vault.get(profile_name)
        failed_token: str | None = None
        if current is not None and failed_headers:
            sent_val = failed_headers.get(current.header_name)
            if sent_val:
                prefix = f"{current.header_prefix} " if current.header_prefix else ""
                failed_token = (
                    sent_val[len(prefix) :]
                    if prefix and sent_val.startswith(prefix)
                    else sent_val
                )
        refreshed = await self.token_manager.force_refresh_credential(
            profile_name,
            http_client,
            failed_token=failed_token,
        )
        return self._format_auth_headers(refreshed)

    def close(self) -> None:
        self._conn.close()
