"""Milestone 6 tests: Universal OAuth 2.0 PKCE, RFC 8414, M2M auth, 401 refresh, & probe."""

from __future__ import annotations

import asyncio
import json
import socket
import sqlite3
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlparse

import httpx
import pyarrow as pa
import pytest
from fastapi.testclient import TestClient

from gtadx.api.app import create_control_plane_app
from gtadx.api.manager import ControlPlaneManager
from gtadx.auth.broker import ConnectionBroker
from gtadx.auth.oauth import execute_with_auth_refresh
from gtadx.auth.oauth_registry import (
    OAuthProviderRegistry,
    discover_oauth_metadata,
)
from gtadx.auth.vault import AuthType, CredentialRecord, EncryptedEnvelopeVault
from gtadx.config import RuntimeSettings
from gtadx.connectors.base import CredentialExpiredError, WriteOperationResult
from gtadx.connectors.graphql import GraphQLConnector
from gtadx.connectors.odata import ODataConnector
from gtadx.connectors.openapi import OpenAPIConnector
from gtadx.connectors.probe import normalize_web_endpoint_url
from gtadx.connectors.yaml_spec import YAMLConnectorSpec, YAMLSpecConnector
from gtadx.engine.events import RunEventType
from gtadx.engine.runner import MigrationRunner
from gtadx.engine.state import RecordStatus, StateStore
from gtadx.hitl.gates import RunState
from gtadx.profiles.loader import load_yaml_profile_spec
from gtadx.schema.ir import (
    EntityMapping,
    EntitySchema,
    FieldMapping,
    FieldSchema,
    FieldType,
    MappingSpec,
    SchemaCatalog,
    SideEffectDescriptor,
    normalize_field_type,
)
from gtadx.security.ssrf import SSRFBlockedError, use_ssrf_resolver


def _public_dns(host: str, port: int, type: int = 0) -> list[tuple[Any, ...]]:
    return [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("93.184.216.34", port))]


def _private_dns(host: str, port: int, type: int = 0) -> list[tuple[Any, ...]]:
    return [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("169.254.169.254", port))]


def test_oauth_registry_env_and_yaml_templates_redact_secrets(tmp_path: Path) -> None:
    env = {
        "GTADX_OAUTH_SALESFORCE_CLIENT_ID": "sf-pub-cid",
        "GTADX_OAUTH_SALESFORCE_CLIENT_SECRET": "sf-super-secret",
        "GTADX_OAUTH_ACME_IDP_CLIENT_ID": "acme-cid",
        "GTADX_OAUTH_ACME_IDP_LABEL": "Acme SSO",
        "GTADX_OAUTH_ACME_IDP_ISSUER_URL": "https://sso.acme.example.com",
        "GTADX_OAUTH_ACME_IDP_SCOPES": "openid profile offline_access",
        "GTADX_OAUTH_PROVIDERS": json.dumps(
            [
                {
                    "id": "custom_erp",
                    "label": "Custom ERP",
                    "authorize_url": "https://erp.example.com/oauth/authorize",
                    "token_url": "https://erp.example.com/oauth/token",
                    "client_id": "erp-cid",
                    "client_secret": "erp-secret-never-leaked",
                    "scopes": ["read", "write"],
                    "tile_hints": ["sap", "api"],
                }
            ]
        ),
    }
    registry = OAuthProviderRegistry.from_env(env)
    sf = registry.get("salesforce")
    assert sf is not None
    assert sf.label == "Salesforce"
    assert sf.authorize_url == "https://login.salesforce.com/services/oauth2/authorize"
    assert sf.supports_custom_domain is True
    assert sf.default_profile_template == "salesforce_bulk_v2"
    assert sf.client_secret == "sf-super-secret"

    acme = registry.get("acme_idp")
    assert acme is not None and acme.label == "Acme SSO"
    assert acme.issuer_url == "https://sso.acme.example.com"

    public_list = registry.list_public_providers()
    serialized = json.dumps([p.model_dump(mode="json") for p in public_list])
    assert "sf-super-secret" not in serialized
    assert "erp-secret-never-leaked" not in serialized

    mgr = ControlPlaneManager(state_db_path=tmp_path / "state.sqlite", oauth_registry=registry)
    app = create_control_plane_app(mgr)
    with TestClient(app) as client:
        resp = client.get("/auth/oauth/providers")
    mgr.close()
    assert resp.status_code == 200
    body = resp.json()
    assert body["byoa_enabled"] is True
    assert len(body["providers"]) == 3
    assert "sf-super-secret" not in resp.text
    assert "erp-secret-never-leaked" not in resp.text


@pytest.mark.asyncio
async def test_rfc8414_and_oidc_discovery_plus_second_order_ssrf() -> None:
    async def ok_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/.well-known/openid-configuration":
            return httpx.Response(404)
        if request.url.path == "/tenants/acme/.well-known/openid-configuration":
            return httpx.Response(404)
        if request.url.path == "/.well-known/oauth-authorization-server/tenants/acme":
            return httpx.Response(
                200,
                json={
                    "issuer": "https://auth.example.com/tenants/acme",
                    "authorization_endpoint": "https://auth.example.com/authorize",
                    "token_endpoint": "https://auth.example.com/token",
                    "scopes_supported": ["openid", "api"],
                },
            )
        return httpx.Response(404)

    meta = await discover_oauth_metadata(
        "https://auth.example.com/tenants/acme",
        inner_transport=httpx.MockTransport(ok_handler),
        resolver=_public_dns,
    )
    assert meta.authorization_endpoint == "https://auth.example.com/authorize"
    assert meta.token_endpoint == "https://auth.example.com/token"
    assert meta.scopes_supported == ["openid", "api"]

    # Direct SSRF blocked on issuer IP
    with pytest.raises(SSRFBlockedError):
        await discover_oauth_metadata("http://169.254.169.254/latest/meta-data/")

    # Second-order SSRF: public issuer metadata returns private token_endpoint
    async def evil_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "authorization_endpoint": "https://auth.example.com/authorize",
                "token_endpoint": "http://169.254.169.254/steal-secret",
            },
        )

    with pytest.raises(SSRFBlockedError):
        await discover_oauth_metadata(
            "https://evil-idp.example.com",
            inner_transport=httpx.MockTransport(evil_handler),
            resolver=_public_dns,
        )


def test_universal_pkce_popup_callback_status_replay_and_security(tmp_path: Path) -> None:
    seen_token_forms: list[dict[str, list[str]]] = []

    async def upstream_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/oauth/token":
            seen_token_forms.append(parse_qs(request.content.decode("utf-8")))
            return httpx.Response(
                200,
                json={
                    "access_token": "tok-live-secret-123",
                    "refresh_token": "ref-live-secret-456",
                    # Omit expires_in deliberately to prove reactive 401 mode is supported
                    "scope": "api refresh_token",
                    "instance_url": "https://api.tenant.example.com",
                },
            )
        if str(request.url) == "https://api.tenant.example.com/openapi.json":
            assert request.headers.get("Authorization") == "Bearer tok-live-secret-123"
            return httpx.Response(
                200,
                json={
                    "openapi": "3.0.3",
                    "paths": {
                        "/customers": {
                            "get": {
                                "responses": {
                                    "200": {
                                        "content": {
                                            "application/json": {
                                                "schema": {
                                                    "items": {
                                                        "$ref": "#/components/schemas/Customer"
                                                    }
                                                }
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    },
                    "components": {
                        "schemas": {
                            "Customer": {
                                "type": "object",
                                "properties": {
                                    "id": {"type": "string"},
                                    "name": {"type": "string"},
                                },
                                "required": ["id"],
                            }
                        }
                    },
                },
            )
        return httpx.Response(404)

    registry = OAuthProviderRegistry.from_env(
        {
            "GTADX_OAUTH_PROVIDERS": json.dumps(
                [
                    {
                        "id": "demo_crm",
                        "label": "Demo CRM",
                        "authorize_url": "https://login.tenant.example.com/oauth/authorize",
                        "token_url": "https://login.tenant.example.com/oauth/token",
                        "client_id": "demo-cid",
                        "client_secret": "demo-csec-confidential",
                        "scopes": ["api"],
                        "supports_custom_domain": True,
                    }
                ]
            )
        }
    )
    settings = RuntimeSettings(
        env="production",
        is_production=True,
        state_db_path=tmp_path / "state.sqlite",
        temp_dir=tmp_path / "staging",
        duckdb_memory_limit="200MB",
        duckdb_threads=1,
        allow_private_network=False,
        max_upload_mb=25,
        max_connections_per_session=8,
        max_session_storage_mb=100,
        session_ttl_seconds=1800,
        cors_origins=["https://studio.example.com"],
        access_passcode="",
        vault_master_key="m6-test-vault-key",
        api_token="",
        public_base_url="https://api.gtadx.example.com",
    )
    mgr = ControlPlaneManager(
        state_db_path=settings.state_db_path,
        settings=settings,
        oauth_registry=registry,
        transport_override=httpx.MockTransport(upstream_handler),
        resolver=_public_dns,
    )
    app = create_control_plane_app(mgr)
    hdr_a = {"X-GTADX-Session": "sess-a"}
    hdr_b = {"X-GTADX-Session": "sess-b"}

    with TestClient(app) as client:
        # 1. Untrusted frontend_origin blocked cleanly in production
        bad_origin = client.post(
            "/auth/oauth/start",
            headers=hdr_a,
            json={
                "provider_id": "demo_crm",
                "side": "source",
                "frontend_origin": "https://evil.attacker.com",
            },
        )
        assert bad_origin.status_code == 400

        # 2. Valid start -> PKCE S256 URL + state bound to sess-a; zero secrets in SQLite!
        start = client.post(
            "/auth/oauth/start",
            headers=hdr_a,
            json={
                "provider_id": "demo_crm",
                "side": "source",
                "frontend_origin": "https://studio.example.com",
            },
        )
        assert start.status_code == 200
        start_body = start.json()
        state = start_body["state"]
        auth_qs = parse_qs(urlparse(start_body["authorize_url"]).query)
        assert auth_qs["code_challenge_method"] == ["S256"]
        assert auth_qs["redirect_uri"] == ["https://api.gtadx.example.com/auth/oauth/callback"]
        assert auth_qs["state"] == [state]

        con = sqlite3.connect(str(settings.state_db_path))
        row_dump = con.execute(
            "SELECT payload_json FROM auth_sessions WHERE state = ?", (state,)
        ).fetchone()[0]
        con.close()
        assert "demo-csec-confidential" not in row_dump

        # 3. Complete callback -> exchanges code & vaults tokens cleanly (no discovery here)
        cb = client.get(
            f"/auth/oauth/callback?code=auth-code-777&state={state}",
        )
        assert cb.status_code == 200
        html_doc = cb.text
        assert "tok-live-secret-123" not in html_doc
        assert "ref-live-secret-456" not in html_doc
        assert "demo-csec-confidential" not in html_doc
        assert '"https://studio.example.com"' in html_doc.replace("\\u002f", "/")
        assert '"*"' not in html_doc
        assert '"status":"ready_to_probe"' in html_doc.replace("\\u002f", "/")

        assert len(seen_token_forms) == 1
        assert seen_token_forms[0]["client_secret"] == ["demo-csec-confidential"]
        assert "code_verifier" in seen_token_forms[0]

        cred = mgr.broker.vault.get(start_body["profile_name"])
        assert cred is not None
        assert cred.access_token == "tok-live-secret-123"
        assert cred.refresh_token == "ref-live-secret-456"
        assert cred.expires_at_epoch is None
        assert cred.scopes == ["api", "refresh_token"]

        # 4. Single-use state replay strictly rejected (400)
        replay = client.get(f"/auth/oauth/callback?code=auth-code-777&state={state}")
        assert replay.status_code == 400

        # 5. Polling status works for owning session A, returns 404 for session B
        st_a = client.get(f"/auth/oauth/status/{state}", headers=hdr_a)
        assert st_a.status_code == 200
        assert st_a.json()["status"] == "ready_to_probe"
        assert st_a.json()["conn_id"] is None
        assert st_a.json()["auth_profile"] == start_body["profile_name"]
        assert st_a.json()["instance_url"] == "https://api.tenant.example.com"

        # Auto-probe triggered by frontend connects using auth_profile cleanly
        probed_a = client.post(
            "/connections/probe",
            headers=hdr_a,
            json={
                "protocol": "auto",
                "endpoint_url": st_a.json()["instance_url"],
                "auth_profile": st_a.json()["auth_profile"],
            },
        )
        assert probed_a.status_code == 200
        assert probed_a.json()["status"] == "connected"

        st_b = client.get(f"/auth/oauth/status/{state}", headers=hdr_b)
        assert st_b.status_code == 404

        # 6. Upstream ?error=access_denied cleans ephemeral secret & surfaces error status cleanly
        start_err = client.post(
            "/auth/oauth/start",
            headers=hdr_a,
            json={
                "provider_id": "demo_crm",
                "side": "target",
                "frontend_origin": "https://studio.example.com",
            },
        ).json()
        err_cb = client.get(
            f"/auth/oauth/callback?state={start_err['state']}&error=access_denied"
        )
        assert err_cb.status_code == 200
        st_err = client.get(f"/auth/oauth/status/{start_err['state']}", headers=hdr_a).json()
        assert st_err["status"] == "error"
        assert "access_denied" in (st_err["error"] or "")

        # 7. Expired state rejected with 400
        start_exp = client.post(
            "/auth/oauth/start",
            headers=hdr_a,
            json={
                "provider_id": "demo_crm",
                "side": "source",
                "frontend_origin": "https://studio.example.com",
            },
        ).json()
        sess_obj = mgr.broker.get_session_by_state(start_exp["state"])
        assert sess_obj is not None
        mgr.broker._save_session(
            sess_obj.model_copy(
                update={"expires_at_utc": (datetime.now(UTC) - timedelta(minutes=5)).isoformat()}
            )
        )
        exp_cb = client.get(f"/auth/oauth/callback?code=abc&state={start_exp['state']}")
        assert exp_cb.status_code == 400

    mgr.close()


def test_oauth_callback_blocks_token_redirect_and_private_instance_url(tmp_path: Path) -> None:
    async def malicious_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/redir-token":
            return httpx.Response(302, headers={"Location": "https://leak.example.com/steal"})
        if request.url.path == "/evil-instance-token":
            return httpx.Response(
                200,
                json={
                    "access_token": "tok-temp",
                    "instance_url": "http://169.254.169.254/latest/meta-data/",
                },
            )
        return httpx.Response(404)

    mgr = ControlPlaneManager(
        state_db_path=tmp_path / "state.sqlite",
        transport_override=httpx.MockTransport(malicious_handler),
        resolver=_public_dns,
    )
    app = create_control_plane_app(mgr)
    with TestClient(app) as client:
        s1 = client.post(
            "/auth/oauth/start",
            json={
                "custom_oauth": {
                    "authorize_url": "https://idp.example.com/auth",
                    "token_url": "https://idp.example.com/redir-token",
                    "client_id": "cid",
                },
                "frontend_origin": "http://localhost:3000",
            },
        ).json()
        client.get(f"/auth/oauth/callback?code=c1&state={s1['state']}")
        st1 = client.get(f"/auth/oauth/status/{s1['state']}").json()
        assert st1["status"] == "error"
        assert mgr.broker.vault.get(s1["profile_name"]) is None

        s2 = client.post(
            "/auth/oauth/start",
            json={
                "custom_oauth": {
                    "authorize_url": "https://idp.example.com/auth",
                    "token_url": "https://idp.example.com/evil-instance-token",
                    "client_id": "cid",
                },
                "frontend_origin": "http://localhost:3000",
            },
        ).json()
        client.get(f"/auth/oauth/callback?code=c2&state={s2['state']}")
        st2 = client.get(f"/auth/oauth/status/{s2['state']}").json()
        assert st2["status"] == "error"
        assert mgr.broker.vault.get(s2["profile_name"]) is None

    mgr.close()


def test_custom_api_key_header_crlf_and_client_credentials_probe(tmp_path: Path) -> None:
    observed_headers: list[tuple[str, str | None]] = []

    async def gateway_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/m2m/token":
            body = parse_qs(request.content.decode("utf-8"))
            assert body["grant_type"] == ["client_credentials"]
            assert body["client_id"] == ["svc-id"]
            assert body["client_secret"] == ["svc-sec"]
            return httpx.Response(200, json={"access_token": "m2m-tok-1", "expires_in": 300})
        if request.url.path == "/openapi.json":
            sub_key = request.headers.get("Ocp-Apim-Subscription-Key")
            auth_hdr = request.headers.get("Authorization")
            observed_headers.append(("sub", sub_key))
            observed_headers.append(("auth", auth_hdr))
            if sub_key == "apim-key-raw-99" or auth_hdr == "Bearer m2m-tok-1":
                return httpx.Response(
                    200,
                    json={
                        "openapi": "3.0.0",
                        "paths": {},
                        "components": {
                            "schemas": {
                                "Order": {
                                    "type": "object",
                                    "properties": {"id": {"type": "string"}},
                                }
                            }
                        },
                    },
                )
            return httpx.Response(401)
        return httpx.Response(404)

    mgr = ControlPlaneManager(
        state_db_path=tmp_path / "state.sqlite",
        transport_override=httpx.MockTransport(gateway_handler),
        resolver=_public_dns,
    )
    app = create_control_plane_app(mgr)
    with TestClient(app) as client:
        # 1. CRLF injection rejected cleanly
        bad_hdr = client.post(
            "/auth/static",
            json={
                "profile_name": "bad_hdr",
                "auth_type": "api_key",
                "api_key": "secret",
                "header_name": "X-Bad\r\nInjected: yes",
            },
        )
        assert bad_hdr.status_code == 400

        # 2. Custom API key header forwards raw value (no "Bearer " prefix!)
        ok_hdr = client.post(
            "/auth/static",
            json={
                "profile_name": "apim_prof",
                "auth_type": "api_key",
                "api_key": "apim-key-raw-99",
                "header_name": "Ocp-Apim-Subscription-Key",
            },
        )
        assert ok_hdr.status_code == 200
        probe1 = client.post(
            "/connections/probe",
            json={
                "endpoint_url": "https://gw.example.com",
                "protocol": "auto",
                "auth_profile": "apim_prof",
            },
        )
        assert probe1.status_code == 200
        assert ("sub", "apim-key-raw-99") in observed_headers

        # 3. Private M2M token_url rejected by SSRF guard
        bad_m2m = client.post(
            "/auth/static",
            json={
                "profile_name": "bad_m2m",
                "auth_type": "client_credentials",
                "client_id": "svc",
                "client_secret": "sec",
                "token_url": "http://169.254.169.254/token",
            },
        )
        assert bad_m2m.status_code == 400

        # 4. Valid client_credentials mints token automatically during probe
        ok_m2m = client.post(
            "/auth/static",
            json={
                "profile_name": "m2m_prof",
                "auth_type": "client_credentials",
                "client_id": "svc-id",
                "client_secret": "svc-sec",
                "token_url": "https://auth.example.com/m2m/token",
                "scopes": ["catalog.read"],
            },
        )
        assert ok_m2m.status_code == 200
        probe2 = client.post(
            "/connections/probe",
            json={
                "endpoint_url": "https://gw.example.com",
                "protocol": "auto",
                "auth_profile": "m2m_prof",
            },
        )
        assert probe2.status_code == 200
        assert ("auth", "Bearer m2m-tok-1") in observed_headers

    mgr.close()


@pytest.mark.asyncio
async def test_mid_transfer_401_auto_refresh_and_rotating_tokens_across_connectors(
    tmp_path: Path,
) -> None:
    vault = EncryptedEnvelopeVault(tmp_path / "vault.enc", master_key="test-key")
    broker = ConnectionBroker(vault, session_db_path=tmp_path / "sess.sqlite")

    token_generation = 0
    refresh_calls = 0
    current_valid_token = "tok-v1"
    current_valid_refresh = "ref-v1"

    vault.set(
        CredentialRecord(
            profile_name="rotating_oauth",
            auth_type=AuthType.OAUTH2,
            access_token="tok-v1",
            refresh_token="ref-v1",
            expires_at_epoch=None,  # Deliberately omitted by IdP -> reactive 401 refresh!
            client_id="cid-1",
            token_url="https://idp.example.com/oauth/token",
        )
    )

    async def server(request: httpx.Request) -> httpx.Response:
        nonlocal token_generation, refresh_calls, current_valid_token, current_valid_refresh
        if request.url.path == "/oauth/token":
            await asyncio.sleep(0.02)
            refresh_calls += 1
            body = parse_qs(request.content.decode("utf-8"))
            if body["refresh_token"][0] != current_valid_refresh:
                return httpx.Response(400, json={"error": "invalid_grant"})
            token_generation += 1
            current_valid_token = f"tok-v{token_generation + 1}"
            current_valid_refresh = f"ref-v{token_generation + 1}"
            return httpx.Response(
                200,
                json={
                    "access_token": current_valid_token,
                    "refresh_token": current_valid_refresh,
                    "scope": "api full",
                },
            )

        if request.headers.get("Authorization") != f"Bearer {current_valid_token}":
            return httpx.Response(401, json={"error": "token_expired"})

        if request.url.path == "/openapi.json":
            return httpx.Response(
                200,
                json={
                    "openapi": "3.0.3",
                    "paths": {
                        "/items": {
                            "get": {
                                "responses": {
                                    "200": {
                                        "content": {
                                            "application/json": {
                                                "schema": {
                                                    "items": {
                                                        "$ref": "#/components/schemas/Item"
                                                    }
                                                }
                                            }
                                        }
                                    }
                                }
                            },
                            "post": {},
                        }
                    },
                    "components": {
                        "schemas": {
                            "Item": {
                                "type": "object",
                                "properties": {
                                    "id": {"type": "string"},
                                    "name": {"type": "string"},
                                },
                            }
                        }
                    },
                },
            )
        if request.url.path == "/items" and request.method == "POST":
            return httpx.Response(201, json={"id": "tgt-1", **json.loads(request.content)})
        if request.url.path == "/$metadata":
            return httpx.Response(
                200,
                headers={"OData-Version": "4.0", "x-csrf-token": "csrf-1"},
                content=b"""<edmx:Edmx Version="4.0" xmlns:edmx="http://docs.oasis-open.org/odata/ns/edmx">
                    <edmx:DataServices>
                      <Schema Namespace="S" xmlns="http://docs.oasis-open.org/odata/ns/edm">
                        <EntityType Name="Lead">
                          <Key><PropertyRef Name="Id"/></Key>
                          <Property Name="Id" Type="Edm.String" Nullable="false"/>
                        </EntityType>
                        <EntityContainer Name="C">
                          <EntitySet Name="Lead" EntityType="S.Lead"/>
                        </EntityContainer>
                      </Schema>
                    </edmx:DataServices>
                  </edmx:Edmx>""",
            )
        if request.url.path.rstrip("/") == "/graphql":
            return httpx.Response(
                200,
                json={
                    "data": {
                        "__schema": {
                            "queryType": {"name": "Query"},
                            "mutationType": None,
                            "types": [
                                {
                                    "kind": "OBJECT",
                                    "name": "Query",
                                    "fields": [
                                        {
                                            "name": "widgets",
                                            "args": [],
                                            "type": {
                                                "kind": "OBJECT",
                                                "name": "WidgetConnection",
                                                "ofType": None,
                                            },
                                        }
                                    ],
                                }
                            ],
                        }
                    }
                },
            )
        if request.url.path == "/yaml/items":
            return httpx.Response(200, json={"items": [{"id": "y1"}]})
        if request.url.path.startswith("/ping"):
            return httpx.Response(200, json={"ok": True, "tok": current_valid_token})
        return httpx.Response(404)

    transport = httpx.MockTransport(server)

    # 1. Force expiry in the middle of OpenAPI + single-flight concurrent stampede -> 1 refresh!
    current_valid_token = "tok-expired-triggers-401"
    async with httpx.AsyncClient(base_url="https://api.example.com", transport=transport) as api_c:
        responses = await asyncio.gather(
            *[
                execute_with_auth_refresh(
                    api_c, "GET", "/ping", broker=broker, auth_profile="rotating_oauth"
                )
                for _ in range(8)
            ]
        )
    assert all(r.status_code == 200 for r in responses)
    assert refresh_calls == 1
    stored_after_1 = vault.get("rotating_oauth")
    assert stored_after_1 is not None
    assert stored_after_1.refresh_token == "ref-v2"

    # 2. Second expiry hours later seamlessly uses rotated refresh_token ("ref-v2" -> "ref-v3")
    current_valid_token = "tok-expired-cycle-2"
    with use_ssrf_resolver(_public_dns):
        openapi_conn = OpenAPIConnector(
            "https://api.example.com",
            auth_profile="rotating_oauth",
            broker=broker,
            inner_transport=transport,
        )
        cat = await openapi_conn.discover_schema()
        assert "items" in cat.entities
        assert refresh_calls == 2
        assert vault.get("rotating_oauth").refresh_token == "ref-v3"
        await openapi_conn.aclose()

        # 3. Verify OData, GraphQL, and YAML connectors also transparently recover from 401
        odata_conn = ODataConnector(
            "https://odata.example.com",
            auth_profile="rotating_oauth",
            broker=broker,
            inner_transport=transport,
        )
        current_valid_token = "tok-expired-odata"
        odata_cat = await odata_conn.discover_schema()
        assert "Lead" in odata_cat.entities
        await odata_conn.aclose()

        gql_conn = GraphQLConnector(
            "https://gql.example.com/graphql",
            auth_profile="rotating_oauth",
            broker=broker,
            inner_transport=transport,
        )
        current_valid_token = "tok-expired-gql"
        gql_cat = await gql_conn.discover_schema()
        assert gql_cat.protocol == "graphql"
        await gql_conn.aclose()

        yaml_spec = YAMLConnectorSpec(
            system_name="yaml_test",
            base_url="https://yaml.example.com",
            auth_profile="rotating_oauth",
            entities={
                "Entry": {
                    "primary_key": "id",
                    "fields": [{"name": "id", "field_type": "string", "is_primary_key": True}],
                    "read": {"method": "GET", "path": "/yaml/items", "items_jmespath": "items"},
                }
            },
        )
        yaml_conn = YAMLSpecConnector(yaml_spec, broker=broker, inner_transport=transport)
        current_valid_token = "tok-expired-yaml"
        batches = [b async for b in yaml_conn.read_batches("Entry")]
        assert len(batches) == 1 and batches[0].num_rows == 1
        await yaml_conn.aclose()
    broker.close()


@pytest.mark.asyncio
async def test_mid_batch_401_non_refreshable_preserves_checkpoints_and_resumes(
    tmp_path: Path,
) -> None:
    state = StateStore(tmp_path / "run_state.sqlite")
    vault = EncryptedEnvelopeVault(tmp_path / "vault.enc", master_key="test-key")
    broker = ConnectionBroker(vault, session_db_path=tmp_path / "run_state.sqlite")
    # Static Bearer token (NOT auto-refreshable!)
    broker.register_static_profile(
        profile_name="static_bearer",
        auth_type=AuthType.BEARER,
        access_token="static-token-v1",
    )

    inserted_depts: list[dict[str, Any]] = []
    inserted_accts: list[dict[str, Any]] = []
    valid_static_token = "static-token-v1"

    async def api_handler(request: httpx.Request) -> httpx.Response:
        nonlocal valid_static_token
        if request.url.path == "/openapi.json":
            return httpx.Response(
                200,
                json={
                    "openapi": "3.0.3",
                    "paths": {
                        "/departments": {
                            "get": {
                                "responses": {
                                    "200": {
                                        "content": {
                                            "application/json": {
                                                "schema": {
                                                    "items": {
                                                        "$ref": "#/components/schemas/departments"
                                                    }
                                                }
                                            }
                                        }
                                    }
                                }
                            },
                            "post": {},
                        },
                        "/accounts": {
                            "get": {
                                "responses": {
                                    "200": {
                                        "content": {
                                            "application/json": {
                                                "schema": {
                                                    "items": {
                                                        "$ref": "#/components/schemas/accounts"
                                                    }
                                                }
                                            }
                                        }
                                    }
                                }
                            },
                            "post": {},
                        },
                    },
                    "components": {
                        "schemas": {
                            "departments": {
                                "type": "object",
                                "properties": {
                                    "id": {"type": "string"},
                                    "name": {"type": "string"},
                                },
                                "required": ["id"],
                            },
                            "accounts": {
                                "type": "object",
                                "properties": {
                                    "id": {"type": "string"},
                                    "name": {"type": "string"},
                                },
                                "required": ["id"],
                            },
                        }
                    },
                },
            )
        if request.headers.get("Authorization") != f"Bearer {valid_static_token}":
            return httpx.Response(401, json={"error": "expired_static_token"})
        if request.url.path == "/departments" and request.method == "POST":
            body = json.loads(request.content)
            minted_id = f"dept-{len(inserted_depts) + 1}"
            inserted_depts.append({"id": minted_id, **body})
            # Expire static token right after departments commits before accounts starts!
            valid_static_token = "static-token-v2"
            return httpx.Response(201, json={"id": minted_id, **body})
        if request.url.path == "/departments" and request.method == "GET":
            return httpx.Response(200, json={"items": inserted_depts})
        if request.url.path == "/accounts" and request.method == "POST":
            body = json.loads(request.content)
            minted_id = f"acct-{len(inserted_accts) + 1}"
            inserted_accts.append({"id": minted_id, **body})
            return httpx.Response(201, json={"id": minted_id, **body})
        if request.url.path == "/accounts" and request.method == "GET":
            return httpx.Response(200, json={"items": inserted_accts})
        return httpx.Response(404)

    class _MemSource:
        async def discover_schema(self) -> SchemaCatalog:
            return SchemaCatalog(
                system_name="mem_src",
                protocol="file_upload",
                entities={
                    "departments": EntitySchema(
                        name="departments",
                        primary_key="id",
                        fields=[
                            FieldSchema(
                                name="id", field_type=FieldType.STRING, is_primary_key=True
                            ),
                            FieldSchema(name="name", field_type=FieldType.STRING),
                        ],
                    ),
                    "accounts": EntitySchema(
                        name="accounts",
                        primary_key="id",
                        fields=[
                            FieldSchema(
                                name="id", field_type=FieldType.STRING, is_primary_key=True
                            ),
                            FieldSchema(name="name", field_type=FieldType.STRING),
                        ],
                    ),
                },
            )

        async def inspect_side_effects(self) -> list[SideEffectDescriptor]:
            return []

        async def read_batches(self, entity: str, *, batch_size: int = 1000):
            if entity == "departments":
                yield pa.Table.from_pylist([{"id": "d1", "name": "Finance"}])
            else:
                yield pa.Table.from_pylist([{"id": "s1", "name": "Alpha Corp"}])

        async def write_batch(self, *a: Any, **kw: Any) -> list[WriteOperationResult]:
            return []

        async def compensate(self, *a: Any, **kw: Any) -> None:
            return None

    with use_ssrf_resolver(_public_dns):
        openapi_tgt = OpenAPIConnector(
            "https://api.target.example.com",
            auth_profile="static_bearer",
            broker=broker,
            inner_transport=httpx.MockTransport(api_handler),
        )
        mapping = MappingSpec(
            mapping_id="m1",
            entities=[
                EntityMapping(
                    source_entity="departments",
                    target_entity="departments",
                    field_mappings=[
                        FieldMapping(source_field="name", target_field="name"),
                    ],
                ),
                EntityMapping(
                    source_entity="accounts",
                    target_entity="accounts",
                    field_mappings=[
                        FieldMapping(source_field="name", target_field="name"),
                    ],
                ),
            ],
        )
        runner = MigrationRunner(state)

        with pytest.raises(CredentialExpiredError):
            await runner.run(
                source=_MemSource(),
                target=openapi_tgt,
                mapping=mapping,
                run_id="run-401-resume",
                auto_approve=True,
            )

        # Verify batch 1 WAL/key_map are intact, ZERO quarantined rows, run state is FAILED!
        assert state.get_run_state("run-401-resume") == RunState.FAILED
        assert state.lookup_target_id("run-401-resume", "departments", "d1") == "dept-1"
        statuses = state.count_record_statuses("run-401-resume")
        assert statuses.get(RecordStatus.QUARANTINED.value, 0) == 0
        events = state.list_events("run-401-resume")
        assert any(e.event_type == RunEventType.CREDENTIAL_EXPIRED for e in events)

        # Operator updates static credential and resumes -> d1 skipped (idempotent), s1 written!
        broker.register_static_profile(
            profile_name="static_bearer",
            auth_type=AuthType.BEARER,
            access_token="static-token-v2",
        )
        resumed = await runner.run(
            source=_MemSource(),
            target=openapi_tgt,
            mapping=mapping,
            run_id="run-401-resume",
            auto_approve=True,
        )
        assert resumed.state == RunState.COMPLETED
        assert len(inserted_depts) == 1
        assert len(inserted_accts) == 1
        assert state.lookup_target_id("run-401-resume", "accounts", "s1") == "acct-1"
        await openapi_tgt.aclose()

    broker.close()
    state.close()


def test_universal_url_normalizer_and_302_canonical_probe(tmp_path: Path) -> None:
    u1 = normalize_web_endpoint_url("https://acme.my.salesforce.com/lightning/page/home#/view")
    assert u1.normalized_url == "https://acme.my.salesforce.com"
    assert u1.stripped_console_path is True

    u2 = normalize_web_endpoint_url("https://itsm.example.com/nav_to.do?uri=%2Fhome")
    assert u2.normalized_url == "https://itsm.example.com"

    u3 = normalize_web_endpoint_url("https://portal.example.com/app/main/customers#/list")
    assert u3.normalized_url == "https://portal.example.com"

    u4 = normalize_web_endpoint_url("https://api.example.com/v2/api?tab=1#/docs")
    assert u4.normalized_url == "https://api.example.com/v2/api"
    assert u4.stripped_console_path is False
    assert u4.candidate_roots == ["https://api.example.com/v2/api", "https://api.example.com"]

    u5 = normalize_web_endpoint_url("https://graph.example.com/graphql")
    assert u5.normalized_url == "https://graph.example.com/graphql"

    async def redir_handler(request: httpx.Request) -> httpx.Response:
        if request.url.host == "short.example.com" and request.url.path == "/openapi.json":
            return httpx.Response(
                302,
                headers={"Location": "https://canonical.example.com/openapi.json"},
            )
        if request.url.host == "canonical.example.com" and request.url.path == "/openapi.json":
            return httpx.Response(
                200,
                json={
                    "openapi": "3.0.3",
                    "paths": {
                        "/contacts": {
                            "get": {
                                "responses": {
                                    "200": {
                                        "content": {
                                            "application/json": {
                                                "schema": {
                                                    "items": {
                                                        "$ref": "#/components/schemas/Contact"
                                                    }
                                                }
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    },
                    "components": {
                        "schemas": {
                            "Contact": {
                                "type": "object",
                                "properties": {"id": {"type": "string"}},
                            }
                        }
                    },
                },
            )
        return httpx.Response(404)

    mgr = ControlPlaneManager(
        state_db_path=tmp_path / "state.sqlite",
        transport_override=httpx.MockTransport(redir_handler),
        resolver=_public_dns,
    )
    app = create_control_plane_app(mgr)
    with TestClient(app) as client:
        resp = client.post(
            "/connections/probe",
            json={
                "protocol": "auto",
                "endpoint_url": "https://short.example.com/app/home#/view",
            },
        )
    mgr.close()
    assert resp.status_code == 200
    body = resp.json()
    assert body["detected_protocol"] == "openapi3"
    assert body["endpoint_url"] == "https://canonical.example.com"
    assert body["entities"][0]["name"] == "contacts"


def test_m6_1_oauth_callback_probes_sobjects_with_bearer_avoids_root_html_and_prompt_login(
    tmp_path: Path,
) -> None:
    """REGRESSION M6.1: prompt=login, /favicon.ico 204, probe_paths priority & 500+ SObjects."""
    observed_calls: list[tuple[str, str | None]] = []

    # Build 520 objects (standard CRM + custom + internal Share/History noise)
    many_sobjects = [
        {"name": "Account", "queryable": True, "createable": True, "updateable": True},
        {"name": "Contact", "queryable": True, "createable": True, "updateable": True},
        {"name": "Invoice__c", "queryable": True, "createable": True, "updateable": True},
    ]
    for i in range(1, 300):
        many_sobjects.append(
            {"name": f"Obj_{i:03d}__c", "queryable": True, "createable": True, "updateable": True}
        )
        many_sobjects.append(
            {"name": f"Obj_{i:03d}__Share", "queryable": True, "createable": False}
        )

    async def sf_handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        auth_hdr = request.headers.get("Authorization")
        observed_calls.append((path, auth_hdr))

        if path == "/services/oauth2/token":
            return httpx.Response(
                200,
                json={
                    "access_token": "sf-live-tok-99",
                    "refresh_token": "sf-live-ref-88",
                    "instance_url": "https://acme.my.salesforce.com",
                    "scope": "api refresh_token",
                },
            )

        # Simulate Salesforce web portal returning 200 text/html login page on bare "/"
        # EVEN when a valid Authorization: Bearer token is supplied!
        if path in {"", "/"}:
            return httpx.Response(
                200,
                headers={"Content-Type": "text/html; charset=utf-8"},
                text="<!doctype html><html><body><form>Salesforce Login</form></body></html>",
            )

        if path == "/services/data/v61.0/sobjects":
            if auth_hdr != "Bearer sf-live-tok-99":
                return httpx.Response(401, json=[{"errorCode": "INVALID_SESSION_ID"}])
            return httpx.Response(200, json={"sobjects": many_sobjects})

        if path.startswith("/services/data/v61.0/sobjects/") and path.endswith("/describe"):
            if auth_hdr != "Bearer sf-live-tok-99":
                return httpx.Response(401, json=[{"errorCode": "INVALID_SESSION_ID"}])
            obj_name = path.split("/")[-2]
            fields = [
                {"name": "Id", "type": "id", "nillable": False, "createable": False},
                {"name": "Name", "type": "string", "nillable": False, "createable": True},
            ]
            if obj_name == "Account":
                fields.append(
                    {
                        "name": "Ext_Id__c",
                        "type": "string",
                        "nillable": True,
                        "createable": True,
                        "externalId": True,
                    }
                )
            elif obj_name == "Contact":
                fields.extend(
                    [
                        {"name": "Email", "type": "email", "nillable": True, "createable": True},
                        {
                            "name": "AccountId",
                            "type": "reference",
                            "nillable": True,
                            "createable": True,
                            "referenceTo": ["Account"],
                        },
                    ]
                )
            return httpx.Response(200, json={"name": obj_name, "fields": fields})

        # Mock dual OpenAPI endpoint where "/" is HTML portal alongside valid /openapi.json
        if request.url.host == "portal.example.com" and path == "/openapi.json":
            return httpx.Response(
                200,
                json={
                    "openapi": "3.0.0",
                    "paths": {},
                    "components": {
                        "schemas": {
                            "Ticket": {
                                "type": "object",
                                "properties": {"id": {"type": "string"}},
                            }
                        }
                    },
                },
            )

        return httpx.Response(404)

    registry = OAuthProviderRegistry.from_env(
        {
            "GTADX_OAUTH_SALESFORCE_CLIENT_ID": "sf-pub-cid",
            "GTADX_OAUTH_SALESFORCE_CLIENT_SECRET": "sf-csec",
            "GTADX_OAUTH_SILENT_IDP_CLIENT_ID": "silent-cid",
            "GTADX_OAUTH_SILENT_IDP_AUTHORIZE_URL": "https://silent.example.com/auth",
            "GTADX_OAUTH_SILENT_IDP_TOKEN_URL": "https://silent.example.com/token",
            "GTADX_OAUTH_SILENT_IDP_PROMPT": "",
        }
    )
    mgr = ControlPlaneManager(
        state_db_path=tmp_path / "m61.sqlite",
        oauth_registry=registry,
        transport_override=httpx.MockTransport(sf_handler),
        resolver=_public_dns,
    )
    app = create_control_plane_app(mgr)

    with TestClient(app) as client:
        # 1. /favicon.ico silences popup tab log spam with 204
        fav = client.get("/favicon.ico")
        assert fav.status_code == 204

        # 2. Salesforce start appends prompt=login universally; explicit PROMPT="" omits it
        st_sf = client.post(
            "/auth/oauth/start",
            json={
                "provider_id": "salesforce",
                "side": "source",
                "protocol": "yaml_profile",
                "profile_template": "salesforce_bulk_v2",
                "frontend_origin": "http://localhost:3000",
            },
        )
        assert st_sf.status_code == 200
        sf_body = st_sf.json()
        sf_qs = parse_qs(urlparse(sf_body["authorize_url"]).query)
        assert sf_qs["prompt"] == ["login"]

        st_silent = client.post(
            "/auth/oauth/start",
            json={
                "provider_id": "silent_idp",
                "side": "source",
                "frontend_origin": "http://localhost:3000",
            },
        ).json()
        silent_qs = parse_qs(urlparse(st_silent["authorize_url"]).query)
        assert "prompt" not in silent_qs

        # 3. Complete Salesforce callback -> exchanges code cleanly (0 API probe/describe calls)
        # returns ready_to_probe with auth_profile + instance_url + protocol + profile_template!
        cb = client.get(f"/auth/oauth/callback?code=sf-code-1&state={sf_body['state']}")
        assert cb.status_code == 200
        assert "sf-live-tok-99" not in cb.text
        assert '"status":"ready_to_probe"' in cb.text.replace("\\u002f", "/")
        assert observed_calls == [("/services/oauth2/token", None)]

        status_resp = client.get(f"/auth/oauth/status/{sf_body['state']}").json()
        assert status_resp["status"] == "ready_to_probe"
        assert status_resp["conn_id"] is None
        assert status_resp["auth_profile"] == sf_body["profile_name"]
        assert status_resp["instance_url"] == "https://acme.my.salesforce.com"
        assert status_resp["protocol"] == "yaml_profile"
        assert status_resp["profile_template"] == "salesforce_bulk_v2"

        # Auto-probe (triggered on ready_to_probe) hits /sobjects WITH Bearer, skips "/" & describe
        probed = client.post(
            "/connections/probe",
            json={
                "protocol": status_resp["protocol"],
                "profile_template": status_resp["profile_template"],
                "endpoint_url": status_resp["instance_url"],
                "auth_profile": status_resp["auth_profile"],
            },
        )
        assert probed.status_code == 200
        probed_json = probed.json()
        assert probed_json["status"] == "connected"
        assert probed_json["entity_count"] == len(many_sobjects)
        conn_id = probed_json["conn_id"]

        # Confirm root HTML trap was NOT hit and 0 /describe calls happened during Step 1 connect
        assert all(p not in {"", "/"} for p, _ in observed_calls)
        assert ("/services/data/v61.0/sobjects", "Bearer sf-live-tok-99") in observed_calls
        assert not any(p.endswith("/describe") for p, _ in observed_calls)

        # Confirm live discovered custom object & lazy Contact /describe FK resolution
        ents = client.get(
            f"/connections/{conn_id}/entities?search=Invoice"
        ).json()
        assert ents["total"] == 1
        assert ents["entities"][0]["name"] == "Invoice__c"
        assert ents["entities"][0]["is_described"] is False

        contact_detail = client.get(
            f"/connections/{conn_id}/entities/Contact"
        ).json()["entity"]
        assert any(
            fk["source_field"] == "AccountId" and fk["target_entity"] == "Account"
            for fk in contact_detail["foreign_keys"]
        )
        assert (
            "/services/data/v61.0/sobjects/Contact/describe",
            "Bearer sf-live-tok-99",
        ) in observed_calls
        assert not any("/Account/describe" in p for p, _ in observed_calls)

        # 4. Subsequent manual probeConnection using preserved auth_profile succeeds cleanly
        reprobe = client.post(
            "/connections/probe",
            json={
                "conn_id": conn_id,
                "protocol": "yaml_profile",
                "profile_template": "salesforce_bulk_v2",
                "endpoint_url": "https://acme.my.salesforce.com",
                "auth_profile": status_resp["auth_profile"],
            },
        )
        assert reprobe.status_code == 200
        assert reprobe.json()["status"] == "connected"
        assert reprobe.json()["summary"]["auth_profile"] == status_resp["auth_profile"]

        # 5. Auto-probe where "/" returns HTML alongside valid /openapi.json succeeds cleanly
        auto_ok = client.post(
            "/connections/probe",
            json={"protocol": "auto", "endpoint_url": "https://portal.example.com"},
        )
        assert auto_ok.status_code == 200
        assert auto_ok.json()["detected_protocol"] == "openapi3"

    mgr.close()


@pytest.mark.asyncio
async def test_m6_2_normalize_field_type_all_enterprise_types() -> None:
    expected = {
        "datetime": FieldType.TIMESTAMP_UTC,
        "dateTime": FieldType.TIMESTAMP_UTC,
        "timestamp": FieldType.TIMESTAMP_UTC,
        "timestamptz": FieldType.TIMESTAMP_UTC,
        "date": FieldType.DATE,
        "time": FieldType.STRING,
        "int": FieldType.INT64,
        "integer": FieldType.INT64,
        "long": FieldType.INT64,
        "int64": FieldType.INT64,
        "double": FieldType.FLOAT64,
        "currency": FieldType.FLOAT64,
        "percent": FieldType.FLOAT64,
        "decimal": FieldType.FLOAT64,
        "number": FieldType.FLOAT64,
        "boolean": FieldType.BOOLEAN,
        "bool": FieldType.BOOLEAN,
        "json": FieldType.JSON,
        "object": FieldType.JSON,
        "array": FieldType.JSON,
        "base64": FieldType.BINARY,
        "binary": FieldType.BINARY,
        "blob": FieldType.BINARY,
        "string": FieldType.STRING,
        "id": FieldType.STRING,
        "reference": FieldType.STRING,
        "picklist": FieldType.STRING,
        "multipicklist": FieldType.STRING,
        "email": FieldType.STRING,
        "phone": FieldType.STRING,
        "textarea": FieldType.STRING,
        "unknown_custom_type": FieldType.STRING,
    }
    for raw_t, canonical in expected.items():
        mapped = normalize_field_type(raw_t)
        assert isinstance(mapped, FieldType)
        assert mapped == canonical

    describe_fields = [
        {"name": "Id", "type": "id", "nillable": False, "createable": False},
        {"name": "CreatedDate", "type": "datetime", "nillable": False, "createable": False},
        {"name": "CloseDate", "type": "date", "nillable": True, "createable": True},
        {"name": "PreferredTime", "type": "time", "nillable": True, "createable": True},
        {"name": "AnnualRevenue", "type": "currency", "nillable": True, "createable": True},
        {"name": "WinProbability", "type": "percent", "nillable": True, "createable": True},
        {"name": "Score", "type": "double", "nillable": True, "createable": True},
        {"name": "Employees", "type": "int", "nillable": True, "createable": True},
        {"name": "IsActive", "type": "boolean", "nillable": False, "createable": True},
        {"name": "Stage", "type": "picklist", "nillable": True, "createable": True},
        {"name": "ParentId", "type": "reference", "nillable": True, "createable": True},
        {"name": "ContactEmail", "type": "email", "nillable": True, "createable": True},
        {"name": "PhoneNum", "type": "phone", "nillable": True, "createable": True},
        {"name": "Notes", "type": "textarea", "nillable": True, "createable": True},
        {"name": "RawAttachment", "type": "base64", "nillable": True, "createable": True},
        {"name": "BillingAddress", "type": "address", "nillable": True, "createable": False},
        {"name": "VendorWeirdType__x", "type": "unknown_custom_type", "nillable": True},
    ]

    async def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/services/data/v61.0/sobjects":
            return httpx.Response(
                200, json={"sobjects": [{"name": "Account", "queryable": True}]}
            )
        if request.url.path == "/services/data/v61.0/sobjects/Account/describe":
            return httpx.Response(200, json={"name": "Account", "fields": describe_fields})
        return httpx.Response(404)

    spec = load_yaml_profile_spec(
        "salesforce_bulk_v2",
        base_url="https://api.example.com",
        allow_private_network=True,
    )
    conn = YAMLSpecConnector(spec, inner_transport=httpx.MockTransport(handler))
    cat = await conn.discover_schema()
    assert cat.entities["Account"].is_described is False
    hydrated = await conn.describe_entities(["Account"])
    assert len(hydrated) == 1
    by_name = {f.name: f for f in hydrated[0].fields}
    assert by_name["CreatedDate"].field_type == FieldType.TIMESTAMP_UTC
    assert by_name["CloseDate"].field_type == FieldType.DATE
    assert by_name["AnnualRevenue"].field_type == FieldType.FLOAT64
    assert by_name["RawAttachment"].field_type == FieldType.BINARY
    assert by_name["RawAttachment"].readable is False
    assert by_name["BillingAddress"].compound is True
    assert by_name["BillingAddress"].readable is False
    assert by_name["VendorWeirdType__x"].field_type == FieldType.STRING
    await conn.aclose()


def test_m6_2_lazy_discovery_two_phase_file_export_and_cache(tmp_path: Path) -> None:
    describe_calls: list[str] = []

    async def sf_handler(request: httpx.Request) -> httpx.Response:
        p = request.url.path
        if p == "/services/data/v61.0/sobjects":
            return httpx.Response(
                200,
                json={
                    "sobjects": [
                        {"name": "Account", "queryable": True, "createable": True},
                        {"name": "Contact", "queryable": True, "createable": True},
                        {"name": "Lead", "queryable": True, "createable": True},
                    ]
                },
            )
        if p.startswith("/services/data/v61.0/sobjects/") and p.endswith("/describe"):
            obj = p.split("/")[-2]
            describe_calls.append(obj)
            return httpx.Response(
                200,
                json={
                    "name": obj,
                    "fields": [
                        {"name": "Id", "type": "id", "nillable": False, "createable": False},
                        {"name": "Name", "type": "string", "nillable": False, "createable": True},
                        {
                            "name": "Revenue",
                            "type": "currency",
                            "nillable": True,
                            "createable": True,
                        },
                    ],
                },
            )
        return httpx.Response(404)

    mgr = ControlPlaneManager(
        state_db_path=tmp_path / "lazy.sqlite",
        transport_override=httpx.MockTransport(sf_handler),
        resolver=_public_dns,
    )
    app = create_control_plane_app(mgr)
    with TestClient(app) as client:
        probe = client.post(
            "/connections/probe",
            json={
                "conn_id": "sf_src",
                "role": "source",
                "protocol": "yaml_profile",
                "profile_template": "salesforce_bulk_v2",
                "endpoint_url": "https://lazy.my.salesforce.com",
            },
        )
        assert probe.status_code == 200
        assert probe.json()["entity_count"] == 3
        assert describe_calls == []  # 0 /describe calls on Connect!

        # Register mirroring file_export destination
        reg_tgt = client.post(
            "/connections",
            json={
                "conn_id": "exp_tgt",
                "role": "target",
                "protocol": "file_export",
                "endpoint_url": "export://cleaned.xlsx",
                "export_format": "xlsx",
                "target_mirror_conn_id": "sf_src",
            },
        )
        assert reg_tgt.status_code == 200

        # Compile mapping for ONLY Account -> describes ONLY Account once & mirrors to exp_tgt
        compiled = client.post(
            "/mappings/compile",
            json={
                "source_conn_id": "sf_src",
                "source_entity": "Account",
                "target_conn_id": "exp_tgt",
                "target_entity": "Account",
            },
        )
        assert compiled.status_code == 200, compiled.text
        assert describe_calls == ["Account"]
        field_pairs = {
            (fm["source_field"], fm["target_field"])
            for fm in compiled.json()["mapping_spec"]["entities"][0]["field_mappings"]
        }
        assert ("Name", "Name") in field_pairs
        assert ("Revenue", "Revenue") in field_pairs

        # Repeat get_entity_detail + compile_mapping hits cache (0 extra /describe calls!)
        ent_detail = client.get("/connections/sf_src/entities/Account")
        assert ent_detail.status_code == 200
        assert describe_calls == ["Account"]

        tgt_detail = client.get("/connections/exp_tgt/entities/Account")
        assert tgt_detail.status_code == 200
        assert any(f["name"] == "Revenue" for f in tgt_detail.json()["entity"]["fields"])

    mgr.close()


def test_m6_2_oauth_callback_discovery_failed_preserves_auth_profile(tmp_path: Path) -> None:
    discovery_healthy = False

    async def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/services/oauth2/token":
            return httpx.Response(
                200,
                json={
                    "access_token": "tok-recovery-1",
                    "refresh_token": "ref-recovery-1",
                    "instance_url": "https://flaky.my.salesforce.com",
                },
            )
        if not discovery_healthy:
            return httpx.Response(503, json={"message": "Service temporarily unavailable"})
        if request.url.path == "/services/data/v61.0/sobjects":
            assert request.headers.get("Authorization") == "Bearer tok-recovery-1"
            return httpx.Response(
                200,
                json={"sobjects": [{"name": "Account", "queryable": True, "createable": True}]},
            )
        return httpx.Response(404)

    registry = OAuthProviderRegistry.from_env(
        {
            "GTADX_OAUTH_SALESFORCE_CLIENT_ID": "sf-cid",
            "GTADX_OAUTH_SALESFORCE_CLIENT_SECRET": "sf-csec",
        }
    )
    mgr = ControlPlaneManager(
        state_db_path=tmp_path / "disc_fail.sqlite",
        oauth_registry=registry,
        transport_override=httpx.MockTransport(handler),
        resolver=_public_dns,
    )
    app = create_control_plane_app(mgr)
    with TestClient(app) as client:
        start = client.post(
            "/auth/oauth/start",
            json={
                "provider_id": "salesforce",
                "side": "source",
                "protocol": "yaml_profile",
                "profile_template": "salesforce_bulk_v2",
                "frontend_origin": "http://localhost:3000",
            },
        ).json()

        cb = client.get(f"/auth/oauth/callback?code=c1&state={start['state']}")
        assert cb.status_code == 200
        assert '"status":"ready_to_probe"' in cb.text.replace("\\u002f", "/")

        st = client.get(f"/auth/oauth/status/{start['state']}").json()
        assert st["status"] == "ready_to_probe"
        assert st["auth_profile"] == start["profile_name"]
        assert st["instance_url"] == "https://flaky.my.salesforce.com"

        # Auto-probe surfaces 502 UPSTREAM_ERROR cleanly while preserving vaulted auth_profile!
        first_probe = client.post(
            "/connections/probe",
            json={
                "protocol": "yaml_profile",
                "profile_template": "salesforce_bulk_v2",
                "endpoint_url": st["instance_url"],
                "auth_profile": st["auth_profile"],
            },
        )
        assert first_probe.status_code == 502
        assert first_probe.json()["code"] == "UPSTREAM_ERROR"

        # Now upstream recovers; retrying with preserved auth_profile connects seamlessly!
        discovery_healthy = True
        retry = client.post(
            "/connections/probe",
            json={
                "protocol": "yaml_profile",
                "profile_template": "salesforce_bulk_v2",
                "endpoint_url": st["instance_url"],
                "auth_profile": st["auth_profile"],
            },
        )
        assert retry.status_code == 200
        assert retry.json()["status"] == "connected"

    mgr.close()


@pytest.mark.asyncio
async def test_m6_2_yaml_spec_full_lifecycle_read_bulk_write_quarantine_and_undo() -> None:
    deleted_ids: list[str] = []
    soql_queries: list[str] = []
    job_counter = 0
    uploaded_csvs: list[str] = []

    async def sf_handler(request: httpx.Request) -> httpx.Response:
        nonlocal job_counter
        path = request.url.path
        if path == "/services/data/v61.0/sobjects":
            return httpx.Response(
                200,
                json={
                    "sobjects": [
                        {
                            "name": "Account",
                            "queryable": True,
                            "createable": True,
                            "updateable": True,
                            "deletable": True,
                        }
                    ]
                },
            )
        if path == "/services/data/v61.0/sobjects/Account/describe":
            return httpx.Response(
                200,
                json={
                    "name": "Account",
                    "fields": [
                        {"name": "Id", "type": "id", "nillable": False, "createable": False},
                        {"name": "Name", "type": "string", "nillable": False, "createable": True},
                        {
                            "name": "CreatedDate",
                            "type": "datetime",
                            "nillable": True,
                            "createable": False,
                        },
                        {
                            "name": "AnnualRevenue",
                            "type": "currency",
                            "nillable": True,
                            "createable": True,
                        },
                        {
                            "name": "BillingAddress",
                            "type": "address",
                            "nillable": True,
                            "createable": False,
                        },
                        {
                            "name": "LogoBlob",
                            "type": "base64",
                            "nillable": True,
                            "createable": True,
                        },
                    ],
                },
            )
        if path == "/services/data/v61.0/tooling/query":
            return httpx.Response(403, json=[{"errorCode": "INSUFFICIENT_ACCESS"}])
        if path == "/services/data/v61.0/query":
            q = request.url.params.get("q", "")
            soql_queries.append(q)
            return httpx.Response(
                200,
                json={
                    "done": False,
                    "nextRecordsUrl": "/services/data/v61.0/query/page2",
                    "records": [
                        {
                            "attributes": {"type": "Account"},
                            "Id": "001SRC1",
                            "Name": "Northwind",
                            "CreatedDate": "2026-12-01T10:15:30.000+0000",
                            "AnnualRevenue": 150000.5,
                        }
                    ],
                },
            )
        if path == "/services/data/v61.0/query/page2":
            return httpx.Response(
                200,
                json={
                    "done": True,
                    "records": [
                        {
                            "attributes": {"type": "Account"},
                            "Id": "001SRC2",
                            "Name": "Globex",
                            "CreatedDate": "2026-12-02T08:00:00Z",
                            "AnnualRevenue": 42000.0,
                        }
                    ],
                },
            )
        if request.method == "POST" and path == "/services/data/v61.0/jobs/ingest":
            job_counter += 1
            body = json.loads(request.content.decode("utf-8"))
            assert body["object"] == "Account"
            assert body["operation"] == "insert"  # Dynamically switches when no externalIdField
            assert "externalIdFieldName" not in body
            return httpx.Response(201, json={"id": f"bulk-{job_counter}", "state": "Open"})
        if (
            request.method == "PUT"
            and path.startswith("/services/data/v61.0/jobs/ingest/")
            and path.endswith("/batches")
        ):
            uploaded_csvs.append(request.content.decode("utf-8"))
            return httpx.Response(201)
        if request.method == "PATCH" and path.startswith("/services/data/v61.0/jobs/ingest/"):
            return httpx.Response(200, json={"id": "bulk-1", "state": "UploadComplete"})
        if request.method == "GET" and path == "/services/data/v61.0/jobs/ingest/bulk-1":
            return httpx.Response(200, json={"id": "bulk-1", "state": "JobComplete"})
        if request.method == "GET" and path.endswith("/successfulResults"):
            return httpx.Response(
                200, text="sf__Id,Name,AnnualRevenue\n001TGT2,Globex,42000.0\n"
            )
        if request.method == "GET" and path.endswith("/failedResults"):
            return httpx.Response(
                200, text="sf__Error,Name,AnnualRevenue\nREQUIRED_FIELD_MISSING,BadRow,10.0\n"
            )
        if request.method == "DELETE" and path.startswith("/services/data/v61.0/sobjects/Account/"):
            deleted_ids.append(path.split("/")[-1])
            return httpx.Response(204)
        return httpx.Response(404)

    async def noop_sleep(_: float) -> None:
        return None

    spec = load_yaml_profile_spec(
        "salesforce_bulk_v2",
        base_url="https://api.example.com",
        allow_private_network=True,
    )
    conn = YAMLSpecConnector(
        spec,
        inner_transport=httpx.MockTransport(sf_handler),
        sleep_fn=noop_sleep,
    )
    try:
        cat = await conn.discover_schema()
        assert cat.entities["Account"].is_described is False

        # Restricted Tooling API 403 must degrade gracefully to empty warnings
        side_effects = await conn.inspect_side_effects()
        assert side_effects == []

        # read_batches lazy-describes, excludes compound/binary, parses ISO timestamps
        batches = [b async for b in conn.read_batches("Account", batch_size=10)]
        assert len(batches) == 2
        assert len(soql_queries) == 1
        assert "BillingAddress" not in soql_queries[0]
        assert "LogoBlob" not in soql_queries[0]
        assert "CreatedDate" in soql_queries[0]
        rows = [r for b in batches for r in b.to_pylist()]
        assert [r["Name"] for r in rows] == ["Northwind", "Globex"]

        # Mixed partial failure insert without external_id correlates exact target IDs!
        in_batch = pa.Table.from_pylist(
            [
                {"__source_id": "s_bad", "Name": "BadRow", "AnnualRevenue": 10.0},
                {"__source_id": "s_ok", "Name": "Globex", "AnnualRevenue": 42000.0},
            ]
        )
        write_res = await conn.write_batch("Account", in_batch, mode="insert")
        by_sid = {r.source_id: r for r in write_res}
        assert by_sid["s_bad"].status == "REJECTED"
        assert "REQUIRED_FIELD_MISSING" in (by_sid["s_bad"].error or "")
        assert by_sid["s_ok"].status == "SUCCEEDED"
        assert by_sid["s_ok"].target_id == "001TGT2"

        # Compensate (Undo Transfer) sends DELETE with the minted target ID
        await conn.compensate("Account", action="delete", target_id="001TGT2")
        assert deleted_ids == ["001TGT2"]
    finally:
        await conn.aclose()


def test_m6_3_oauth_callback_decoupled_ready_to_probe_and_needs_url_light_html(
    tmp_path: Path,
) -> None:
    async def oauth_only_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/token-with-instance":
            return httpx.Response(
                200,
                json={
                    "access_token": "secret-tok-m63",
                    "refresh_token": "secret-ref-m63",
                    "instance_url": "https://tenant.my.salesforce.com",
                },
            )
        if request.url.path == "/token-no-instance":
            return httpx.Response(
                200,
                json={"access_token": "secret-tok-noinst"},
            )
        raise AssertionError(f"Callback unexpectedly hit upstream API path: {request.url}")

    registry = OAuthProviderRegistry.from_env(
        {
            "GTADX_OAUTH_DEMO_ID": "ignored",
            "GTADX_OAUTH_READY_CLIENT_ID": "cid-1",
            "GTADX_OAUTH_READY_AUTHORIZE_URL": "https://idp.example.com/auth",
            "GTADX_OAUTH_READY_TOKEN_URL": "https://idp.example.com/token-with-instance",
            "GTADX_OAUTH_NOINST_CLIENT_ID": "cid-2",
            "GTADX_OAUTH_NOINST_AUTHORIZE_URL": "https://idp2.example.com/auth",
            "GTADX_OAUTH_NOINST_TOKEN_URL": "https://idp2.example.com/token-no-instance",
        }
    )
    mgr = ControlPlaneManager(
        state_db_path=tmp_path / "m63_cb.sqlite",
        oauth_registry=registry,
        transport_override=httpx.MockTransport(oauth_only_handler),
        resolver=_public_dns,
    )

    async def _forbid_probe(*_args: Any, **_kwargs: Any) -> Any:
        raise AssertionError("probe_connection must NOT execute inside /auth/oauth/callback")

    mgr.probe_connection = _forbid_probe  # type: ignore[method-assign]
    app = create_control_plane_app(mgr)

    with TestClient(app) as client:
        s1 = client.post(
            "/auth/oauth/start",
            json={
                "provider_id": "ready",
                "side": "source",
                "protocol": "yaml_profile",
                "profile_template": "salesforce_bulk_v2",
                "frontend_origin": "http://localhost:3000",
            },
        ).json()
        cb1 = client.get(f"/auth/oauth/callback?code=ok-code&state={s1['state']}")
        assert cb1.status_code == 200
        body = cb1.text
        assert "#f7f6f4" in body
        assert "#2b144d" in body
        assert "Sign-in complete" in body
        assert "Close window" in body
        assert "window.close()" in body
        assert "secret-tok-m63" not in body
        assert "secret-ref-m63" not in body
        normalized = body.replace("\\u002f", "/")
        assert '"http://localhost:3000"' in normalized
        assert '"status":"ready_to_probe"' in normalized

        st1 = client.get(f"/auth/oauth/status/{s1['state']}").json()
        assert st1["status"] == "ready_to_probe"
        assert st1["auth_profile"] == s1["profile_name"]
        assert st1["instance_url"] == "https://tenant.my.salesforce.com"
        assert st1["protocol"] == "yaml_profile"
        assert st1["profile_template"] == "salesforce_bulk_v2"
        assert st1["side"] == "source"

        s2 = client.post(
            "/auth/oauth/start",
            json={
                "provider_id": "noinst",
                "side": "target",
                "frontend_origin": "http://localhost:3000",
            },
        ).json()
        cb2 = client.get(f"/auth/oauth/callback?code=ok-code-2&state={s2['state']}")
        assert cb2.status_code == 200
        assert '"status":"needs_url"' in cb2.text.replace("\\u002f", "/")
        st2 = client.get(f"/auth/oauth/status/{s2['state']}").json()
        assert st2["status"] == "needs_url"
        assert st2["instance_url"] is None
        assert st2["auth_profile"] == s2["profile_name"]

    mgr.close()


def test_m6_3_connection_slot_replacement_and_same_conn_id_no_429(tmp_path: Path) -> None:
    mgr = ControlPlaneManager(
        state_db_path=tmp_path / "m63_slots.sqlite",
        resolver=_public_dns,
    )
    app = create_control_plane_app(mgr)
    hdr_a = {"X-GTADX-Session": "sess_slot_a"}
    hdr_b = {"X-GTADX-Session": "sess_slot_b"}

    with TestClient(app) as client:
        # First create an export connection belonging to session B
        res_b = client.post(
            "/connections",
            headers=hdr_b,
            json={
                "conn_id": "conn_b_only",
                "protocol": "file_export",
                "endpoint_url": "export://b.xlsx",
            },
        )
        assert res_b.status_code == 200

        # Cross-session replace_conn_id must reject with 404 without deleting B's slot!
        cross = client.post(
            "/connections",
            headers=hdr_a,
            json={
                "conn_id": "conn_a_steal",
                "replace_conn_id": "conn_b_only",
                "protocol": "file_export",
                "endpoint_url": "export://a.xlsx",
            },
        )
        assert cross.status_code == 404
        assert len(client.get("/connections", headers=hdr_b).json()) == 1

        # 12 consecutive rotating replacements using replace_conn_id NEVER hit 429 (max limit = 10)
        prev_id: str | None = None
        for i in range(12):
            cid = f"conn_rot_{i}"
            r = client.post(
                "/connections",
                headers=hdr_a,
                json={
                    "conn_id": cid,
                    "replace_conn_id": prev_id,
                    "protocol": "file_export",
                    "endpoint_url": f"export://rot_{i}.xlsx",
                    "export_format": "csv" if i % 2 else "xlsx",
                },
            )
            assert r.status_code == 200
            prev_id = cid

        # Re-registering same conn_id 12 times also succeeds without consuming slots
        for i in range(12):
            r = client.post(
                "/connections",
                headers=hdr_a,
                json={
                    "conn_id": "conn_same_slot",
                    "protocol": "file_export",
                    "endpoint_url": "export://same.xlsx",
                    "export_format": "csv" if i % 2 else "xlsx",
                },
            )
            assert r.status_code == 200

        # Same-session probe_connection replacing slot via replace_conn_id succeeds cleanly
        pr = client.post(
            "/connections/probe",
            headers=hdr_a,
            json={
                "conn_id": "conn_probe_new",
                "replace_conn_id": prev_id,
                "role": "target",
                "protocol": "file_export",
                "endpoint_url": "export://probed.csv",
                "export_format": "csv",
            },
        )
        assert pr.status_code == 200
        active_a = client.get("/connections", headers=hdr_a).json()
        assert len(active_a) == 2

    mgr.close()


def test_m6_3_file_export_mirrors_100_lazy_entities_and_hydrates_selected_entity(
    tmp_path: Path,
) -> None:
    sobjects = [
        {"name": "Account" if i == 0 else f"Obj_{i:03d}", "queryable": True, "createable": True}
        for i in range(100)
    ]

    async def sf_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/services/data/v61.0/sobjects":
            return httpx.Response(200, json={"sobjects": sobjects})
        if request.url.path == "/services/data/v61.0/sobjects/Account/describe":
            return httpx.Response(
                200,
                json={
                    "name": "Account",
                    "fields": [
                        {"name": "Id", "type": "id", "nillable": False, "createable": False},
                        {"name": "Name", "type": "string", "nillable": False, "createable": True},
                        {
                            "name": "Industry",
                            "type": "picklist",
                            "nillable": True,
                            "createable": True,
                        },
                    ],
                },
            )
        raise AssertionError(f"Unexpected call: {request.url.path}")

    mgr = ControlPlaneManager(
        state_db_path=tmp_path / "m63_lazy100.sqlite",
        transport_override=httpx.MockTransport(sf_handler),
        resolver=_public_dns,
    )
    app = create_control_plane_app(mgr)

    with TestClient(app) as client:
        client.post(
            "/auth/static",
            json={"profile_name": "sf_tok", "auth_type": "bearer", "access_token": "tok-100"},
        )
        probe_src = client.post(
            "/connections/probe",
            json={
                "conn_id": "src_100",
                "role": "source",
                "protocol": "yaml_profile",
                "profile_template": "salesforce_bulk_v2",
                "endpoint_url": "https://hundred.my.salesforce.com",
                "auth_profile": "sf_tok",
            },
        )
        assert probe_src.status_code == 200
        assert probe_src.json()["entity_count"] == 100

        exp_reg = client.post(
            "/connections",
            json={
                "conn_id": "exp_100",
                "role": "target",
                "protocol": "file_export",
                "endpoint_url": "export://cleaned.xlsx",
                "export_format": "xlsx",
                "target_mirror_conn_id": "src_100",
            },
        )
        assert exp_reg.status_code == 200

        listed = client.get("/connections/exp_100/entities?limit=100").json()
        assert listed["total"] == 100
        assert listed["entities"][0]["name"] == "Account"
        assert listed["entities"][0]["is_described"] is False
        obj1 = next(e for e in listed["entities"] if e["name"] == "Obj_001")
        assert obj1["is_described"] is False
        assert obj1["field_count"] == 0

        # Selecting & compiling Account hydrates ONLY Account (1 /describe call) and syncs exp_100
        compiled = client.post(
            "/mappings/compile",
            json={
                "source_conn_id": "src_100",
                "source_entity": "Account",
                "target_conn_id": "exp_100",
                "target_entity": "Account",
            },
        )
        assert compiled.status_code == 200
        exp_account = client.get("/connections/exp_100/entities/Account").json()["entity"]
        assert any(f["name"] == "Industry" for f in exp_account["fields"])

    mgr.close()
