"""Unit tests for ConnectionBroker, EncryptedEnvelopeVault, OAuth flows, and single-flight."""

from __future__ import annotations

import asyncio
import time
from pathlib import Path
from urllib.parse import parse_qs, urlparse

import httpx
import jwt
import pytest
from cryptography.exceptions import InvalidTag

from gtadx.auth.broker import AuthSessionStatus, ConnectionBroker
from gtadx.auth.vault import AuthType, CredentialRecord, EncryptedEnvelopeVault


def test_encrypted_envelope_vault_roundtrip(tmp_path: Path) -> None:
    vault_path = tmp_path / "vault.enc"
    vault = EncryptedEnvelopeVault(vault_path, master_key="super-strong-master-key")
    rec = CredentialRecord(
        profile_name="crm_prod",
        auth_type=AuthType.API_KEY,
        api_key="secret-token-123",
    )
    vault.set(rec)
    assert vault.list_profiles() == ["crm_prod"]
    loaded = vault.get("crm_prod")
    assert loaded is not None
    assert loaded.api_key == "secret-token-123"
    assert "secret-token-123" not in vault_path.read_text(encoding="utf-8")

    wrong_vault = EncryptedEnvelopeVault(vault_path, master_key="wrong-key")
    with pytest.raises(InvalidTag):
        wrong_vault.get("crm_prod")

    vault.delete("crm_prod")
    assert vault.get("crm_prod") is None


@pytest.mark.asyncio
async def test_broker_pkce_device_and_jwt_bearer_flows(tmp_path: Path) -> None:
    vault = EncryptedEnvelopeVault(tmp_path / "vault.enc", master_key="test-key")
    broker = ConnectionBroker(vault, session_db_path=tmp_path / "sessions.sqlite")

    async def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/oauth/device":
            return httpx.Response(
                200,
                json={
                    "device_code": "dev-code-1",
                    "user_code": "ABCD-EFGH",
                    "verification_uri": "https://auth.example.com/device",
                    "expires_in": 600,
                },
            )
        if request.url.path == "/oauth/token":
            body = parse_qs(request.content.decode("utf-8"))
            grant = body["grant_type"][0]
            if grant == "urn:ietf:params:oauth:grant-type:jwt-bearer":
                decoded = jwt.decode(
                    body["assertion"][0],
                    "shared-hmac-secret-at-least-32-bytes",
                    algorithms=["HS256"],
                    audience="https://auth.example.com/oauth/token",
                )
                assert decoded["sub"] == "svc-gtadx"
                return httpx.Response(200, json={"access_token": "jwt-tok-1", "expires_in": 900})
            return httpx.Response(
                200,
                json={
                    "access_token": f"tok-{grant}",
                    "refresh_token": "ref-1",
                    "expires_in": 3600,
                },
            )
        return httpx.Response(404)

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        # 1. PKCE stateful session
        pkce_sess = broker.start_pkce_session(
            profile_name="web_app",
            auth_url="https://auth.example.com/authorize",
            token_url="https://auth.example.com/oauth/token",
            client_id="client-1",
            redirect_uri="http://127.0.0.1:8765/callback",
            scopes=["read", "write"],
        )
        qs = parse_qs(urlparse(pkce_sess.authorization_url).query)
        assert qs["code_challenge_method"] == ["S256"]

        with pytest.raises(PermissionError):
            await broker.complete_pkce_session(
                session_id=pkce_sess.session_id,
                code="auth-code-99",
                state="wrong-state",
                http_client=client,
            )

        rec = await broker.complete_pkce_session(
            session_id=pkce_sess.session_id,
            code="auth-code-99",
            state=pkce_sess.state,
            http_client=client,
        )
        assert rec.access_token == "tok-authorization_code"
        completed = broker.get_session(pkce_sess.session_id)
        assert completed is not None and completed.status == AuthSessionStatus.COMPLETED

        # 2. RFC 8628 Device Flow
        dev_sess = await broker.start_device_flow(
            profile_name="cli_device",
            device_auth_url="https://auth.example.com/oauth/device",
            token_url="https://auth.example.com/oauth/token",
            client_id="client-1",
            http_client=client,
        )
        assert dev_sess.user_code == "ABCD-EFGH"
        dev_rec = await broker.poll_device_flow(session_id=dev_sess.session_id, http_client=client)
        assert dev_rec.access_token == "tok-urn:ietf:params:oauth:grant-type:device_code"

        # 3. JWT Bearer / Workload Identity
        jwt_rec = await broker.exchange_jwt_bearer(
            profile_name="workload_svc",
            token_url="https://auth.example.com/oauth/token",
            issuer="gtadx-worker",
            subject="svc-gtadx",
            signing_secret="shared-hmac-secret-at-least-32-bytes",
            http_client=client,
        )
        assert jwt_rec.access_token == "jwt-tok-1"

    broker.close()


@pytest.mark.asyncio
async def test_single_flight_refresh_lock(tmp_path: Path) -> None:
    vault = EncryptedEnvelopeVault(tmp_path / "vault.enc", master_key="test-key")
    broker = ConnectionBroker(vault, session_db_path=tmp_path / "sessions.sqlite")
    vault.set(
        CredentialRecord(
            profile_name="oauth_expiring",
            auth_type=AuthType.OAUTH2,
            access_token="stale-token",
            refresh_token="refresh-xyz",
            expires_at_epoch=time.time() - 10,
            client_id="cid",
            token_url="https://auth.example.com/token",
        )
    )

    calls = 0

    async def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        await asyncio.sleep(0.05)
        return httpx.Response(
            200,
            json={
                "access_token": "fresh-token",
                "refresh_token": "refresh-xyz",
                "expires_in": 3600,
            },
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        results = await asyncio.gather(
            *[broker.get_auth_headers("oauth_expiring", client) for _ in range(10)]
        )
        assert calls == 1
        assert broker.token_manager.refresh_count == 1
        assert all(r["Authorization"] == "Bearer fresh-token" for r in results)

    broker.close()
