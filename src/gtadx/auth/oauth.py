"""Single-flight OAuth 2.1, RFC 8628 Device Flow, and JWT Bearer / Workload Identity helpers."""

from __future__ import annotations

import asyncio
import base64
import hashlib
import secrets
import time
from collections.abc import Callable
from typing import TYPE_CHECKING, Any

import httpx
import jwt

from gtadx.auth.vault import AuthType, CredentialRecord, SecretVault
from gtadx.connectors.base import CredentialExpiredError
from gtadx.security.ssrf import SSRFGuardedTransport, validate_url_async

if TYPE_CHECKING:
    from gtadx.auth.broker import ConnectionBroker

__all__ = [
    "CredentialExpiredError",
    "PKCEPair",
    "SingleFlightTokenManager",
    "build_jwt_client_assertion",
    "execute_with_auth_refresh",
    "generate_pkce_pair",
]

PKCEPair = tuple[str, str]


def generate_pkce_pair() -> tuple[str, str]:
    """Generate a (code_verifier, S256 code_challenge) pair per RFC 7636."""
    verifier = base64.urlsafe_b64encode(secrets.token_bytes(32)).rstrip(b"=").decode("ascii")
    digest = hashlib.sha256(verifier.encode("ascii")).digest()
    challenge = base64.urlsafe_b64encode(digest).rstrip(b"=").decode("ascii")
    return verifier, challenge


def build_jwt_client_assertion(
    *,
    issuer: str,
    subject: str,
    audience: str,
    signing_secret: str,
    algorithm: str = "HS256",
    ttl_seconds: int = 300,
    extra_claims: dict[str, Any] | None = None,
) -> str:
    """Build a short-lived signed JWT assertion for RFC 7523 / Workload Identity exchange."""
    now = int(time.time())
    payload: dict[str, Any] = {
        "iss": issuer,
        "sub": subject,
        "aud": audience,
        "iat": now,
        "exp": now + ttl_seconds,
        "jti": secrets.token_hex(16),
    }
    if extra_claims:
        payload.update(extra_claims)
    return str(jwt.encode(payload, signing_secret, algorithm=algorithm))


class SingleFlightTokenManager:
    """Coordinates concurrent token refreshes with per-profile single-flight locks."""

    def __init__(
        self,
        vault: SecretVault,
        *,
        expiry_skew_seconds: float = 30.0,
        allow_private_network: bool = False,
    ) -> None:
        self._vault = vault
        self._skew = expiry_skew_seconds
        self._allow_private_network = allow_private_network
        self._locks: dict[str, asyncio.Lock] = {}
        self.refresh_count: int = 0

    def _lock_for(self, profile_name: str) -> asyncio.Lock:
        if profile_name not in self._locks:
            self._locks[profile_name] = asyncio.Lock()
        return self._locks[profile_name]

    def can_auto_refresh(self, record: CredentialRecord) -> bool:
        """Return True if this credential supports automated token acquisition/renewal."""
        if record.auth_type == AuthType.OAUTH2:
            return bool(record.refresh_token and record.token_url and record.client_id)
        if record.auth_type == AuthType.CLIENT_CREDENTIALS:
            return bool(record.token_url and record.client_id and record.client_secret)
        if record.auth_type == AuthType.JWT_BEARER:
            return bool(record.token_url and record.client_id and record.client_secret)
        return False

    def _needs_refresh(self, record: CredentialRecord) -> bool:
        if record.auth_type not in {
            AuthType.OAUTH2,
            AuthType.CLIENT_CREDENTIALS,
            AuthType.JWT_BEARER,
        }:
            return False
        if not record.access_token:
            return True
        if record.expires_at_epoch is None:
            return False
        return time.time() >= (record.expires_at_epoch - self._skew)

    async def get_valid_credential(
        self,
        profile_name: str,
        http_client: httpx.AsyncClient,
    ) -> CredentialRecord:
        """Return a non-expired credential, refreshing at most once under concurrent callers."""
        record = self._vault.get(profile_name)
        if record is None:
            raise KeyError(f"Unknown credential profile: {profile_name!r}")
        if not self._needs_refresh(record):
            return record

        async with self._lock_for(profile_name):
            # Re-read inside lock in case an earlier waiter already refreshed the token.
            latest = self._vault.get(profile_name)
            if latest is None:
                raise KeyError(f"Unknown credential profile: {profile_name!r}")
            if not self._needs_refresh(latest):
                return latest
            refreshed = await self._perform_refresh(latest, http_client)
            self._vault.set(refreshed)
            self.refresh_count += 1
            return refreshed

    async def force_refresh_credential(
        self,
        profile_name: str,
        http_client: httpx.AsyncClient,
        *,
        failed_token: str | None = None,
    ) -> CredentialRecord:
        """Reactively refresh credentials after an HTTP 401 under a single-flight lock."""
        async with self._lock_for(profile_name):
            latest = self._vault.get(profile_name)
            if latest is None:
                raise KeyError(f"Unknown credential profile: {profile_name!r}")
            # Another waiter may already have rotated the token while we queued on the lock.
            if (
                failed_token
                and latest.access_token
                and latest.access_token != failed_token
                and (
                    latest.expires_at_epoch is None
                    or time.time() < (latest.expires_at_epoch - self._skew)
                )
            ):
                return latest
            if not self.can_auto_refresh(latest):
                raise CredentialExpiredError(
                    "Your connection session or access token expired (HTTP 401). "
                    "Please sign in again or update credentials, then resume the transfer.",
                    profile_name=profile_name,
                )
            refreshed = await self._perform_refresh(latest, http_client)
            self._vault.set(refreshed)
            self.refresh_count += 1
            return refreshed

    async def _perform_refresh(
        self,
        record: CredentialRecord,
        http_client: httpx.AsyncClient,
    ) -> CredentialRecord:
        if not record.token_url:
            raise CredentialExpiredError(
                f"Connection profile {record.profile_name!r} lacks a token refresh endpoint.",
                profile_name=record.profile_name,
            )

        transport = getattr(http_client, "_transport", None)
        if not isinstance(transport, (SSRFGuardedTransport, httpx.MockTransport)):
            await validate_url_async(
                record.token_url,
                allow_private_network=self._allow_private_network,
            )

        data: dict[str, str]
        if record.auth_type == AuthType.JWT_BEARER:
            signing_secret = record.client_secret or ""
            assertion = build_jwt_client_assertion(
                issuer=record.client_id or record.profile_name,
                subject=record.extra.get("subject", record.client_id or record.profile_name),
                audience=record.token_url,
                signing_secret=signing_secret,
            )
            data = {
                "grant_type": "urn:ietf:params:oauth:grant-type:jwt-bearer",
                "assertion": assertion,
            }
            if record.scopes:
                data["scope"] = " ".join(record.scopes)
        elif record.auth_type == AuthType.CLIENT_CREDENTIALS:
            if not record.client_id or not record.client_secret:
                raise CredentialExpiredError(
                    f"Connection profile {record.profile_name!r} is missing client credentials.",
                    profile_name=record.profile_name,
                )
            data = {
                "grant_type": "client_credentials",
                "client_id": record.client_id,
                "client_secret": record.client_secret,
            }
            if record.scopes:
                data["scope"] = " ".join(record.scopes)
        else:
            if not record.refresh_token:
                raise CredentialExpiredError(
                    f"Connection profile {record.profile_name!r} has expired "
                    "and lacks a refresh token.",
                    profile_name=record.profile_name,
                )
            data = {
                "grant_type": "refresh_token",
                "refresh_token": record.refresh_token,
            }
            if record.client_id:
                data["client_id"] = record.client_id
            if record.client_secret:
                data["client_secret"] = record.client_secret

        resp = await http_client.post(record.token_url, data=data)
        if resp.status_code >= 400:
            raise CredentialExpiredError(
                "Authentication refresh was rejected by the identity provider "
                f"(HTTP {resp.status_code}). Please sign in again and resume.",
                profile_name=record.profile_name,
                status_code=401 if resp.status_code in {400, 401, 403} else resp.status_code,
            )
        payload = resp.json()
        access_token = str(payload.get("access_token") or "")
        if not access_token:
            raise CredentialExpiredError(
                "Token refresh response did not return a valid access_token.",
                profile_name=record.profile_name,
            )

        raw_expires = payload.get("expires_in")
        expires_at_epoch: float | None = None
        if raw_expires is not None:
            try:
                expires_at_epoch = time.time() + float(raw_expires)
            except (TypeError, ValueError):
                expires_at_epoch = None

        raw_scope = payload.get("scope")
        if isinstance(raw_scope, str) and raw_scope.strip():
            scopes = [s for s in raw_scope.split() if s]
        elif isinstance(raw_scope, list):
            scopes = [str(s).strip() for s in raw_scope if str(s).strip()]
        else:
            scopes = list(record.scopes)

        rotated_refresh = payload.get("refresh_token")
        next_refresh = str(rotated_refresh) if rotated_refresh else record.refresh_token
        return record.model_copy(
            update={
                "access_token": access_token,
                "refresh_token": next_refresh,
                "expires_at_epoch": expires_at_epoch,
                "scopes": scopes,
            }
        )


async def execute_with_auth_refresh(
    client: httpx.AsyncClient,
    method: str,
    url: str,
    *,
    broker: ConnectionBroker | None = None,
    auth_profile: str | None = None,
    token_client: httpx.AsyncClient | None = None,
    headers: dict[str, str] | None = None,
    accept_challenge: Callable[[httpx.Response], bool] | None = None,
    **request_kwargs: Any,
) -> httpx.Response:
    """Execute an HTTP request, transparently refreshing OAuth tokens once on HTTP 401."""
    refresh_client = token_client or client
    auth_headers = (
        await broker.get_auth_headers(auth_profile, refresh_client)
        if broker is not None and auth_profile
        else {}
    )
    merged_headers = {**auth_headers, **(headers or {})}
    resp = await client.request(method, url, headers=merged_headers, **request_kwargs)
    if resp.status_code != 401 or (accept_challenge and not accept_challenge(resp)):
        return resp

    if broker is None or not auth_profile:
        raise CredentialExpiredError(
            "Remote endpoint rejected credentials (HTTP 401). "
            "Please re-authenticate your connection and resume.",
            profile_name=auth_profile,
        )

    fresh_auth_headers = await broker.force_refresh_auth_headers(
        auth_profile,
        refresh_client,
        failed_headers=auth_headers,
    )
    retry_headers = {**fresh_auth_headers, **(headers or {})}
    retry_resp = await client.request(method, url, headers=retry_headers, **request_kwargs)
    if retry_resp.status_code == 401:
        if accept_challenge and not accept_challenge(retry_resp):
            return retry_resp
        raise CredentialExpiredError(
            "Remote endpoint still rejected refreshed credentials (HTTP 401). "
            "Please sign in again and resume.",
            profile_name=auth_profile,
        )
    return retry_resp
