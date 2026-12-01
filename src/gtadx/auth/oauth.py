"""Single-flight OAuth 2.1, RFC 8628 Device Flow, and JWT Bearer / Workload Identity helpers."""

from __future__ import annotations

import asyncio
import base64
import hashlib
import secrets
import time
from typing import Any

import httpx
import jwt

from gtadx.auth.vault import AuthType, CredentialRecord, SecretVault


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

    def __init__(self, vault: SecretVault, *, expiry_skew_seconds: float = 30.0) -> None:
        self._vault = vault
        self._skew = expiry_skew_seconds
        self._locks: dict[str, asyncio.Lock] = {}
        self.refresh_count: int = 0

    def _lock_for(self, profile_name: str) -> asyncio.Lock:
        if profile_name not in self._locks:
            self._locks[profile_name] = asyncio.Lock()
        return self._locks[profile_name]

    def _needs_refresh(self, record: CredentialRecord) -> bool:
        if record.auth_type not in {AuthType.OAUTH2, AuthType.JWT_BEARER}:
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

    async def _perform_refresh(
        self,
        record: CredentialRecord,
        http_client: httpx.AsyncClient,
    ) -> CredentialRecord:
        if not record.token_url:
            raise ValueError(f"Profile {record.profile_name!r} lacks token_url for refresh")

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
        else:
            if not record.refresh_token:
                raise ValueError(
                    f"Profile {record.profile_name!r} has expired token and no refresh_token"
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
        resp.raise_for_status()
        payload = resp.json()
        expires_in = float(payload.get("expires_in", 3600))
        return record.model_copy(
            update={
                "access_token": payload["access_token"],
                "refresh_token": payload.get("refresh_token", record.refresh_token),
                "expires_at_epoch": time.time() + expires_in,
            }
        )
