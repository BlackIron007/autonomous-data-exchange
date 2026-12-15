"""M7.8 tests: full-catalog discovery (>250), writable guards, ASCII auth, OAuth install_url."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import httpx
import pytest
import sqlalchemy as sa
from fastapi.testclient import TestClient

from gtadx.api.app import create_control_plane_app
from gtadx.api.manager import ControlPlaneManager
from gtadx.auth.oauth_registry import OAuthProviderRegistry
from gtadx.connectors.odata import parse_csdl_metadata
from gtadx.connectors.sql import SQLConnector
from gtadx.connectors.yaml_spec import YAMLSpecConnector
from gtadx.profiles.loader import load_yaml_profile_spec


def _public_dns(host: str, port: int, **kwargs: Any) -> list[Any]:
    return [(2, 1, 6, "", ("93.184.216.34", port))]


@pytest.mark.asyncio
async def test_m78_full_catalog_discovery_beyond_250_and_writability_flags() -> None:
    """YAMLSpecConnector discovers all 400+ org objects (>250) and tracks createable->writable."""
    sobjects: list[dict[str, Any]] = []
    # Put 280 custom objects alphabetically before Vendor__c and Z_Lead / Opportunity
    for i in range(1, 301):
        sobjects.append(
            {
                "name": f"A_Custom_{i:03d}__c",
                "queryable": True,
                "createable": True,
                "updateable": True,
                "deletable": True,
            }
        )
    for i in range(1, 95):
        sobjects.append(
            {
                "name": f"System_Log_{i:03d}__History",
                "queryable": True,
                "createable": False,
                "updateable": False,
                "deletable": False,
            }
        )
    sobjects.extend(
        [
            {"name": "Lead", "queryable": True, "createable": True, "updateable": True},
            {"name": "Opportunity", "queryable": True, "createable": True, "updateable": True},
            {"name": "Vendor__c", "queryable": True, "createable": True, "updateable": True},
            {
                "name": "ReadOnly_Summary__mdt",
                "queryable": True,
                "createable": False,
                "updateable": False,
            },
        ]
    )
    assert len(sobjects) == 398

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/sobjects"):
            return httpx.Response(200, json={"sobjects": sobjects})
        return httpx.Response(404)

    spec = load_yaml_profile_spec(
        "salesforce_bulk_v2",
        base_url="https://acme.example.com",
    )
    conn = YAMLSpecConnector(
        spec,
        inner_transport=httpx.MockTransport(handler),
        resolver=_public_dns,
    )
    try:
        catalog = await conn.discover_schema()
    finally:
        await conn.aclose()

    assert len(catalog.entities) == 398
    assert "Lead" in catalog.entities
    assert "Opportunity" in catalog.entities
    assert "Vendor__c" in catalog.entities
    assert catalog.entities["Lead"].writable is True
    assert catalog.entities["Vendor__c"].writable is True
    assert catalog.entities["System_Log_001__History"].writable is False
    assert catalog.entities["ReadOnly_Summary__mdt"].writable is False


def test_m78_entities_writable_only_filter_and_excludes_synthetic_columns(
    tmp_path: Path,
) -> None:
    """Filter entities via writable_only and exclude __row_id from field_count."""
    sobjects = [
        {"name": f"Obj_{i:03d}__c", "queryable": True, "createable": True}
        for i in range(1, 310)
    ] + [
        {"name": "Lead", "queryable": True, "createable": True},
        {"name": "ReadOnlyAudit", "queryable": True, "createable": False},
        {"name": "OrgSummaryView", "queryable": True, "createable": False},
    ]

    async def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/services/data/v61.0/sobjects":
            return httpx.Response(200, json={"sobjects": sobjects})
        return httpx.Response(404)

    mgr = ControlPlaneManager(
        state_db_path=tmp_path / "m78_ent.sqlite",
        transport_override=httpx.MockTransport(handler),
        resolver=_public_dns,
    )
    app = create_control_plane_app(mgr)

    # 12-column CSV upload
    csv_header = ",".join([f"col_{i}" for i in range(1, 13)])
    csv_row = ",".join([f"val_{i}" for i in range(1, 13)])
    csv_bytes = f"{csv_header}\n{csv_row}\n".encode()

    with TestClient(app) as client:
        up = client.post(
            "/connections/upload",
            data={"conn_id": "src_12cols", "role": "source", "header_row": "1"},
            files={"file": ("twelve_cols.csv", csv_bytes, "text/csv")},
        )
        assert up.status_code == 200
        src_ents = client.get("/connections/src_12cols/entities").json()
        assert src_ents["entities"][0]["field_count"] == 12

        probe = client.post(
            "/connections/probe",
            json={
                "conn_id": "tgt_400",
                "role": "target",
                "protocol": "yaml_profile",
                "profile_template": "salesforce_bulk_v2",
                "endpoint_url": "https://acme.example.com",
            },
        )
        assert probe.status_code == 200
        assert probe.json()["entity_count"] == len(sobjects)

        all_ents = client.get("/connections/tgt_400/entities?limit=500").json()
        assert all_ents["total"] == len(sobjects)
        writable_ents = client.get(
            "/connections/tgt_400/entities?limit=500&writable_only=true"
        ).json()
        writable_names = {e["name"] for e in writable_ents["entities"]}
        assert "Lead" in writable_names
        assert "ReadOnlyAudit" not in writable_names
        assert "OrgSummaryView" not in writable_names
        assert writable_ents["total"] == len(sobjects) - 2

        search_lead = client.get(
            "/connections/tgt_400/entities?search=Lead&writable_only=true"
        ).json()
        assert [e["name"] for e in search_lead["entities"]] == ["Lead"]


@pytest.mark.asyncio
async def test_m78_sql_views_and_odata_readonly_marked_non_writable(tmp_path: Path) -> None:
    """Mark SQL views and OData EntitySets with Insertable/creatable=false as writable=False."""
    db_path = tmp_path / "views.sqlite"
    engine = sa.create_engine(f"sqlite:///{db_path}")
    with engine.begin() as conn:
        conn.execute(sa.text("CREATE TABLE Orders (id INTEGER PRIMARY KEY, total FLOAT)"))
        conn.execute(sa.text("CREATE VIEW v_order_totals AS SELECT id, total FROM Orders"))
    engine.dispose()

    sql_conn = SQLConnector(f"sqlite:///{db_path}", system_name="sqlite_views")
    try:
        sql_catalog = await sql_conn.discover_schema()
    finally:
        sql_conn.close()

    assert sql_catalog.entities["Orders"].writable is True
    assert sql_catalog.entities["v_order_totals"].writable is False

    csdl = b"""<?xml version="1.0" encoding="utf-8"?>
    <edmx:Edmx Version="4.0"
        xmlns:edmx="http://docs.oasis-open.org/odata/ns/edmx"
        xmlns:sap="http://www.sap.com/Protocols/SAPData">
      <edmx:DataServices>
        <Schema Namespace="Demo" xmlns="http://docs.oasis-open.org/odata/ns/edm">
          <EntityType Name="Vendor">
            <Key><PropertyRef Name="Id"/></Key>
            <Property Name="Id" Type="Edm.String" Nullable="false"/>
          </EntityType>
          <EntityType Name="LedgerSummary">
            <Key><PropertyRef Name="Id"/></Key>
            <Property Name="Id" Type="Edm.String" Nullable="false"/>
          </EntityType>
          <EntityContainer Name="Container">
            <EntitySet Name="Vendors" EntityType="Demo.Vendor"/>
            <EntitySet
              Name="LedgerSummaries"
              EntityType="Demo.LedgerSummary"
              sap:creatable="false"
            />
          </EntityContainer>
        </Schema>
      </edmx:DataServices>
    </edmx:Edmx>"""
    odata_catalog = parse_csdl_metadata(csdl, system_name="sap_demo")
    assert odata_catalog.entities["Vendors"].writable is True
    assert odata_catalog.entities["LedgerSummaries"].writable is False


def test_m78_non_ascii_credential_rejected_with_400(tmp_path: Path) -> None:
    """Reject terminal borders / non-ASCII / line breaks in /auth/static with HTTP 400."""
    mgr = ControlPlaneManager(
        state_db_path=tmp_path / "m78_auth.sqlite",
        resolver=_public_dns,
    )
    app = create_control_plane_app(mgr)

    with TestClient(app) as client:
        for bad_payload in [
            {"profile_name": "p1", "auth_type": "bearer", "access_token": "tok \u2502 border"},
            {"profile_name": "p2", "auth_type": "api_key", "api_key": "key\nline2"},
            {"profile_name": "p3", "auth_type": "bearer", "access_token": "caf\u00e9_tok"},
            {"profile_name": "p4", "auth_type": "bearer", "access_token": "   "},
        ]:
            resp = client.post("/auth/static", json=bad_payload)
            assert resp.status_code == 400
            detail = resp.json()["detail"].lower()
            assert "invalid characters" in detail or "terminal borders" in detail

        ok = client.post(
            "/auth/static",
            json={
                "profile_name": "p_ok",
                "auth_type": "bearer",
                "access_token": "  raw-ascii-token-123  ",
            },
        )
        assert ok.status_code == 200


def test_m78_oauth_install_url_https_only_exposed_on_providers(tmp_path: Path) -> None:
    """Expose https:// install_url on /auth/oauth/providers and reject non-https values."""
    registry = OAuthProviderRegistry.from_env(
        {
            "GTADX_OAUTH_SALESFORCE_CLIENT_ID": "sf-cid",
            "GTADX_OAUTH_SALESFORCE_CLIENT_SECRET": "sf-csec",
            "GTADX_OAUTH_SALESFORCE_INSTALL_URL": (
                "https://login.salesforce.com/packaging/installPackage.apexp?p0=04t12345"
            ),
            "GTADX_OAUTH_HUBSPOT_CLIENT_ID": "hs-cid",
            "GTADX_OAUTH_HUBSPOT_INSTALL_URL": "http://insecure.example.com/install",
            "GTADX_OAUTH_GOOGLE_CLIENT_ID": "g-cid",
            "GTADX_OAUTH_GOOGLE_INSTALL_URL": "javascript:alert(1)",
        }
    )
    mgr = ControlPlaneManager(
        state_db_path=tmp_path / "m78_oauth.sqlite",
        oauth_registry=registry,
        resolver=_public_dns,
    )
    app = create_control_plane_app(mgr)

    with TestClient(app) as client:
        resp = client.get("/auth/oauth/providers")
        assert resp.status_code == 200
        by_id = {p["id"]: p for p in resp.json()["providers"]}
        assert by_id["salesforce"]["install_url"] == (
            "https://login.salesforce.com/packaging/installPackage.apexp?p0=04t12345"
        )
        assert by_id["hubspot"]["install_url"] is None
        assert by_id["google"]["install_url"] is None
