"""Milestone 6.4 tests: network resilience, bounded preview, scoped parity, & PDF reports."""

from __future__ import annotations

import json
import socket
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

import httpx
import pyarrow as pa
import pytest
from fastapi.testclient import TestClient

from gtadx.api.app import create_control_plane_app
from gtadx.api.manager import ControlPlaneManager
from gtadx.auth.broker import ConnectionBroker
from gtadx.auth.vault import AuthType, CredentialRecord, EncryptedEnvelopeVault
from gtadx.config import RuntimeSettings
from gtadx.connectors import probe as _probe_mod
from gtadx.connectors.http_resilience import (
    POOL_LIMITS,
    UpstreamNetworkError,
    request_with_transient_retry,
)
from gtadx.connectors.yaml_spec import YAMLSpecConnector
from gtadx.engine.certificate import AuditCertificate, AuditCertificateGenerator
from gtadx.engine.reconcile import ParityReconciler
from gtadx.engine.state import RecordStatus, StateStore
from gtadx.hitl.gates import RunState
from gtadx.hitl.ledger import HITLLedger
from gtadx.profiles.loader import load_yaml_profile_spec
from gtadx.schema.ir import (
    EntityMapping,
    EntitySchema,
    FieldMapping,
    FieldSchema,
    FieldType,
    ForeignKeyEdge,
    MappingSpec,
    SchemaCatalog,
)
from gtadx.security.ssrf import use_ssrf_resolver


def _public_dns(host: str, port: int, type: int = 0) -> list[tuple[Any, ...]]:
    return [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("93.184.216.34", port))]


def _make_settings(tmp_path: Path) -> RuntimeSettings:
    return RuntimeSettings(
        env="development",
        is_production=False,
        state_db_path=tmp_path / "state.sqlite",
        temp_dir=tmp_path / "staging",
        duckdb_memory_limit="200MB",
        duckdb_threads=1,
        allow_private_network=False,
        max_upload_mb=25,
        max_connections_per_session=8,
        max_session_storage_mb=100,
        session_ttl_seconds=1800,
        cors_origins=["http://localhost:3000"],
        access_passcode="",
        vault_master_key="m64-test-vault-key",
        api_token="",
    )


def test_wan_timeout_and_pool_constants() -> None:
    assert _probe_mod._PROBE_TIMEOUT.connect == 6.0
    assert _probe_mod._PROBE_TIMEOUT.read == 8.0
    assert _probe_mod._PROBE_OVERALL_SECONDS == 12.0
    assert _probe_mod.DISCOVERY_TIMEOUT.connect == 10.0
    assert _probe_mod.DISCOVERY_TIMEOUT.read == 25.0
    assert _probe_mod.DISCOVERY_OVERALL_SECONDS == 30.0
    assert POOL_LIMITS.max_connections == 20
    assert POOL_LIMITS.max_keepalive_connections == 10


@pytest.mark.asyncio
async def test_transient_retry_connect_and_safe_read_timeout(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def _fast_sleep(_seconds: float) -> None:
        return None

    monkeypatch.setattr("gtadx.connectors.http_resilience.asyncio.sleep", _fast_sleep)

    attempts = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        if attempts < 3:
            raise httpx.ConnectTimeout("simulated handshake blip", request=request)
        return httpx.Response(200, json={"ok": True})

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        resp = await request_with_transient_retry(
            client,
            "GET",
            "https://api.example.com/v1/sobjects",
            max_attempts=3,
        )
    assert resp.status_code == 200
    assert attempts == 3

    # Safe GET ReadTimeout retries up to 3 attempts
    get_read_attempts = 0

    def read_timeout_handler(request: httpx.Request) -> httpx.Response:
        nonlocal get_read_attempts
        get_read_attempts += 1
        raise httpx.ReadTimeout("slow read", request=request)

    async with httpx.AsyncClient(transport=httpx.MockTransport(read_timeout_handler)) as client:
        with pytest.raises(UpstreamNetworkError) as exc_info:
            await request_with_transient_retry(
                client,
                "GET",
                "https://api.example.com/v1/sobjects",
                max_attempts=3,
            )
    assert exc_info.value.status_code == 504
    assert exc_info.value.code == "TIMEOUT"
    assert get_read_attempts == 3

    # Non-idempotent POST ReadTimeout must NOT silently retry (avoids duplicate writes)
    post_attempts = 0

    def post_timeout_handler(request: httpx.Request) -> httpx.Response:
        nonlocal post_attempts
        post_attempts += 1
        raise httpx.ReadTimeout("slow write response", request=request)

    async with httpx.AsyncClient(transport=httpx.MockTransport(post_timeout_handler)) as client:
        with pytest.raises(UpstreamNetworkError) as post_exc:
            await request_with_transient_retry(
                client,
                "POST",
                "https://api.example.com/v1/jobs",
                max_attempts=3,
            )
    assert post_exc.value.status_code == 504
    assert post_attempts == 1


def test_upstream_network_error_maps_to_structured_504_in_api(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def _fast_sleep(_seconds: float) -> None:
        return None

    monkeypatch.setattr("gtadx.connectors.http_resilience.asyncio.sleep", _fast_sleep)

    settings = _make_settings(tmp_path)

    def _always_timeout(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectTimeout("simulated timeout", request=request)

    transport = httpx.MockTransport(_always_timeout)
    with use_ssrf_resolver(_public_dns):
        manager = ControlPlaneManager(
            state_db_path=settings.state_db_path,
            settings=settings,
            transport_override=transport,
            resolver=_public_dns,
        )
        client = TestClient(create_control_plane_app(manager))
        resp = client.post(
            "/connections/probe",
            json={
                "conn_id": "src_timeout",
                "protocol": "yaml_profile",
                "profile_template": "salesforce_bulk_v2",
                "endpoint_url": "https://slow.my.salesforce.com",
            },
        )
    assert resp.status_code == 504
    body = resp.json()
    assert body["code"] in ("PROBE_TIMEOUT", "TIMEOUT")
    assert body["plain_english_reason"]
    assert "Traceback" not in json.dumps(body)


def test_preview_mapping_uses_max_rows_limit_and_caches_sample(tmp_path: Path) -> None:
    settings = _make_settings(tmp_path)

    query_urls: list[str] = []

    def sf_handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if url.endswith("/services/data/v61.0/sobjects"):
            return httpx.Response(
                200,
                json={
                    "sobjects": [
                        {
                            "name": "Contact",
                            "label": "Contact",
                            "queryable": True,
                            "createable": True,
                        }
                    ]
                },
            )
        if url.endswith("/services/data/v61.0/sobjects/Contact/describe"):
            return httpx.Response(
                200,
                json={
                    "name": "Contact",
                    "fields": [
                        {"name": "Id", "type": "id", "nillable": False, "createable": False},
                        {"name": "Name", "type": "string", "nillable": True, "createable": True},
                        {"name": "Email", "type": "email", "nillable": True, "createable": True},
                    ],
                },
            )
        if "/services/data/v61.0/query" in url:
            query_urls.append(url)
            return httpx.Response(
                200,
                json={
                    "totalSize": 10,
                    "done": False,
                    "nextRecordsUrl": "/services/data/v61.0/query/01gNEXT",
                    "records": [
                        {
                            "attributes": {"type": "Contact"},
                            "Id": f"003000{i}",
                            "Name": f"Alice {i}",
                            "Email": f"alice{i}@example.com",
                        }
                        for i in range(10)
                    ],
                },
            )
        if "01gNEXT" in url:
            raise AssertionError(
                "Preview with max_rows=10 must NOT follow nextRecordsUrl pagination"
            )
        return httpx.Response(404, json={"error": "not found", "url": url})

    transport = httpx.MockTransport(sf_handler)
    with use_ssrf_resolver(_public_dns):
        manager = ControlPlaneManager(
            state_db_path=settings.state_db_path,
            settings=settings,
            transport_override=transport,
            resolver=_public_dns,
        )
        manager.broker.vault.set(
            CredentialRecord(
                profile_name="sf_oauth_prof",
                auth_type=AuthType.BEARER,
                access_token="tok_test",
            ),
        )
        client = TestClient(create_control_plane_app(manager))
        client.post(
            "/connections",
            json={
                "conn_id": "src_sf",
                "protocol": "yaml_profile",
                "profile_template": "salesforce_bulk_v2",
                "endpoint_url": "https://acme.my.salesforce.com",
                "auth_profile": "sf_oauth_prof",
            },
        )
        client.post(
            "/connections",
            json={
                "conn_id": "tgt_exp",
                "protocol": "file_export",
                "endpoint_url": "export://cleaned.xlsx",
                "target_mirror_conn_id": "src_sf",
            },
        )
        comp = client.post(
            "/mappings/compile",
            json={
                "source_conn_id": "src_sf",
                "source_entity": "Contact",
                "target_conn_id": "tgt_exp",
                "target_entity": "Contact",
            },
        )
        assert comp.status_code == 200
        entity_mapping = comp.json()["mapping_spec"]["entities"][0]

        # 1st preview fetches exactly 1 SOQL query with LIMIT 10 and no nextRecordsUrl
        p1 = client.post(
            "/mappings/preview",
            json={
                "source_conn_id": "src_sf",
                "target_conn_id": "tgt_exp",
                "entity_mapping": entity_mapping,
                "redact_pii": True,
                "sample_size": 10,
                "refresh": False,
            },
        )
        assert p1.status_code == 200
        assert len(p1.json()["rows"]) == 10
        assert len(query_urls) == 1
        assert "LIMIT+10" in query_urls[0] or "LIMIT%2010" in query_urls[0]
        assert "***" in str(p1.json()["rows"][0]["source_row"]["Email"])

        # 2nd preview toggling redact_pii=False uses cache -> ZERO new HTTP query calls!
        p2 = client.post(
            "/mappings/preview",
            json={
                "source_conn_id": "src_sf",
                "target_conn_id": "tgt_exp",
                "entity_mapping": entity_mapping,
                "redact_pii": False,
                "sample_size": 10,
                "refresh": False,
            },
        )
        assert p2.status_code == 200
        assert len(query_urls) == 1
        assert p2.json()["rows"][0]["source_row"]["Email"] == "alice0@example.com"

        # 3rd preview with refresh=True hits the upstream server cleanly
        p3 = client.post(
            "/mappings/preview",
            json={
                "source_conn_id": "src_sf",
                "target_conn_id": "tgt_exp",
                "entity_mapping": entity_mapping,
                "redact_pii": True,
                "sample_size": 10,
                "refresh": True,
            },
        )
        assert p3.status_code == 200
        assert len(query_urls) == 2


@pytest.mark.asyncio
async def test_yaml_read_batches_direct_max_rows_limit(tmp_path: Path) -> None:
    urls: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        urls.append(str(request.url))
        return httpx.Response(
            200,
            json={
                "done": False,
                "nextRecordsUrl": "/services/data/v61.0/query/NEXTPAGE",
                "records": [{"Id": "1", "Name": "Row1"}, {"Id": "2", "Name": "Row2"}],
            },
        )

    vault = EncryptedEnvelopeVault(vault_path=tmp_path / "sec.enc", master_key="pw")
    vault.set(
        CredentialRecord(profile_name="prof", auth_type=AuthType.BEARER, access_token="tok")
    )
    broker = ConnectionBroker(vault=vault)
    spec = load_yaml_profile_spec(
        "salesforce_bulk_v2",
        base_url="https://api.example.com",
        auth_profile="prof",
    )
    with use_ssrf_resolver(_public_dns):
        conn = YAMLSpecConnector(
            spec=spec,
            broker=broker,
            inner_transport=httpx.MockTransport(handler),
            resolver=_public_dns,
        )
        conn.seed_catalog(
            SchemaCatalog(
                system_name="salesforce_bulk_v2",
                protocol="yaml_profile",
                entities={
                    "Contact": EntitySchema(
                        name="Contact",
                        primary_key="Id",
                        fields=[
                            FieldSchema(name="Id", field_type=FieldType.STRING),
                            FieldSchema(name="Name", field_type=FieldType.STRING),
                        ],
                    )
                },
            )
        )
        batches = [
            b async for b in conn.read_batches("Contact", batch_size=100, max_rows=2)
        ]
        await conn.aclose()
    assert len(urls) == 1
    assert "LIMIT+2" in urls[0] or "LIMIT%202" in urls[0]
    assert sum(b.num_rows for b in batches) == 2


class _StubTargetConnector:
    def __init__(self, rows: dict[str, list[dict[str, Any]]]) -> None:
        self._rows = rows

    async def read_batches(
        self,
        entity: str,
        batch_size: int = 100,
        watermark: str | None = None,
        max_rows: int | None = None,
    ) -> AsyncIterator[pa.Table]:
        yield pa.Table.from_pylist(self._rows[entity])


@pytest.mark.asyncio
async def test_parity_reconciler_ignores_unselected_external_parent_fks(tmp_path: Path) -> None:
    store = StateStore(tmp_path / "state.db")
    ledger = HITLLedger(store.conn)
    run_id = "run_scoped_parity"
    store.upsert_run(
        run_id=run_id,
        state=RunState.EXECUTING,
        source_name="src",
        target_name="tgt",
    )

    case_schema = EntitySchema(
        name="Case",
        primary_key="Id",
        fields=[FieldSchema(name="Id", field_type=FieldType.STRING, is_primary_key=True)],
    )
    # Child table has FK to SelectedParent AND FK to ExternalUnselectedParent
    child_schema = EntitySchema(
        name="AI_Agent_Conversation__c",
        primary_key="Id",
        fields=[
            FieldSchema(name="Id", field_type=FieldType.STRING, is_primary_key=True),
            FieldSchema(name="SelectedParentId", field_type=FieldType.STRING),
            FieldSchema(name="ExternalAgentId", field_type=FieldType.STRING),
        ],
        foreign_keys=[
            ForeignKeyEdge(
                source_entity="AI_Agent_Conversation__c",
                source_field="SelectedParentId",
                target_entity="Case",
                target_field="Id",
            ),
            ForeignKeyEdge(
                source_entity="AI_Agent_Conversation__c",
                source_field="ExternalAgentId",
                target_entity="AI_Agent__c",
                target_field="Id",
            ),
        ],
    )
    case_rows = []
    target_rows = []
    for i in range(5):
        store.set_record_state(
            run_id=run_id,
            entity="Case",
            source_id=f"c_{i}",
            target_id=f"tc_{i}",
            status=RecordStatus.SUCCEEDED,
        )
        store.put_key_mapping(
            run_id=run_id,
            source_entity="Case",
            source_ids=[f"c_{i}"],
            golden_source_id=f"c_{i}",
            target_entity="Case",
            target_id=f"tc_{i}",
        )
        store.set_record_state(
            run_id=run_id,
            entity="AI_Agent_Conversation__c",
            source_id=f"conv_{i}",
            target_id=f"tconv_{i}",
            status=RecordStatus.SUCCEEDED,
        )
        case_rows.append({"Id": f"tc_{i}"})
        target_rows.append(
            {
                "Id": f"tconv_{i}",
                "SelectedParentId": f"tc_{i}",
                "ExternalAgentId": f"unmigrated_agent_{i}",
            }
        )

    mapping = MappingSpec(
        entities=[
            EntityMapping(
                source_entity="Case",
                target_entity="Case",
                field_mappings=[FieldMapping(source_field="Id", target_field="Id")],
            ),
            EntityMapping(
                source_entity="AI_Agent_Conversation__c",
                target_entity="AI_Agent_Conversation__c",
                field_mappings=[
                    FieldMapping(source_field="Id", target_field="Id"),
                    FieldMapping(
                        source_field="SelectedParentId", target_field="SelectedParentId"
                    ),
                    FieldMapping(
                        source_field="ExternalAgentId", target_field="ExternalAgentId"
                    ),
                ],
            ),
        ]
    )
    catalog = SchemaCatalog(
        system_name="tgt",
        protocol="sql",
        entities={"Case": case_schema, "AI_Agent_Conversation__c": child_schema},
    )
    expected_tables = {
        "Case": pa.Table.from_pylist(case_rows),
        "AI_Agent_Conversation__c": pa.Table.from_pylist(target_rows),
    }

    reconciler = ParityReconciler()
    report = await reconciler.reconcile(
        run_id=run_id,
        mapping=mapping,
        target_catalog=catalog,
        target_connector=_StubTargetConnector(
            {"Case": case_rows, "AI_Agent_Conversation__c": target_rows}
        ),
        expected_source_tables=expected_tables,
        raw_source_counts={"Case": 5, "AI_Agent_Conversation__c": 5},
        merged_duplicate_counts={"Case": 0, "AI_Agent_Conversation__c": 0},
        quarantined_or_blocked_counts={"Case": 0, "AI_Agent_Conversation__c": 0},
        ledger=ledger,
    )
    assert report.passed is True
    conv_report = next(e for e in report.entities if e.target_entity == "AI_Agent_Conversation__c")
    assert conv_report.orphaned_fk_count == 0
    assert conv_report.passed is True

    # Genuine orphan against a SELECTED parent MUST still fail parity
    target_rows_bad = list(target_rows)
    target_rows_bad[0] = {
        "Id": "tconv_0",
        "SelectedParentId": "missing_tc_999",
        "ExternalAgentId": "unmigrated_agent_0",
    }
    bad_report = await reconciler.reconcile(
        run_id=run_id,
        mapping=mapping,
        target_catalog=catalog,
        target_connector=_StubTargetConnector(
            {"Case": case_rows, "AI_Agent_Conversation__c": target_rows_bad}
        ),
        expected_source_tables=expected_tables,
        raw_source_counts={"Case": 5, "AI_Agent_Conversation__c": 5},
        merged_duplicate_counts={"Case": 0, "AI_Agent_Conversation__c": 0},
        quarantined_or_blocked_counts={"Case": 0, "AI_Agent_Conversation__c": 0},
        ledger=ledger,
    )
    assert bad_report.passed is False
    bad_conv = next(e for e in bad_report.entities if e.target_entity == "AI_Agent_Conversation__c")
    assert bad_conv.orphaned_fk_count == 1
    assert bad_conv.passed is False


def test_certificate_pdf_and_editorial_html_endpoint(tmp_path: Path) -> None:
    cert = AuditCertificate(
        certificate_id="cert_m64_01",
        run_id="run_m64_01",
        generated_at_utc="2026-12-13T07:11:11.691574+00:00",
        run_state=RunState.COMPLETED,
        source_system="acme.my.salesforce.com",
        target_system="export://cleaned.xlsx",
        record_status_counts={"SUCCEEDED": 60},
        wal_entries_total=60,
        wal_compensated_total=0,
        certificate_sha256="a1b2c3d4e5f6" * 5 + "abcd",
        reconciliation={
            "run_id": "run_m64_01",
            "created_at_utc": "2026-12-13T07:11:00Z",
            "passed": True,
            "entities": [
                {
                    "source_entity": "Account",
                    "target_entity": "Account",
                    "source_total_rows": 60,
                    "merged_duplicates_count": 0,
                    "quarantined_or_blocked_count": 0,
                    "expected_target_rows": 60,
                    "actual_target_rows": 60,
                    "orphaned_fk_count": 0,
                    "passed": True,
                }
            ],
        },
        hitl_decisions=[
            {
                "run_id": "run_m64_01",
                "gate": "execution_approval",
                "decision": "APPROVED",
                "approver": "finance_lead",
                "decided_at_utc": "2026-12-13T07:10:02.123456+00:00",
                "artifact_hash": "99887766554433221100",
            }
        ],
    )
    gen = AuditCertificateGenerator()
    pdf_bytes = gen.render_pdf(cert)
    assert pdf_bytes.startswith(b"%PDF-1.")
    assert len(pdf_bytes) > 1200

    html = gen.render_html(cert)
    assert "Data Transfer Assurance Report" in html
    assert "Grant Thornton Bharat LLP" in html
    assert "Verified — 100% Match" in html
    assert "13 Dec 2026 · 07:11 UTC" in html
    assert "SUCCEEDED:" not in html
    assert "+00:00" not in html
    assert "<code>" not in html
    assert "SHA-256" not in html

    # Verify HTTP endpoint GET /runs/{id}/certificate?format=pdf
    settings = _make_settings(tmp_path)
    manager = ControlPlaneManager(state_db_path=settings.state_db_path, settings=settings)
    manager.state.upsert_run(
        run_id="run_pdf_ep",
        state=RunState.COMPLETED,
        source_name="upload://sample.csv",
        target_name="export://out.xlsx",
        session_id="default",
    )
    client = TestClient(create_control_plane_app(manager))
    pdf_resp = client.get("/runs/run_pdf_ep/certificate?format=pdf")
    assert pdf_resp.status_code == 200
    assert pdf_resp.headers["content-type"].startswith("application/pdf")
    assert 'filename="GT-ADX-Transfer-Report-run_pdf_ep.pdf"' in pdf_resp.headers[
        "content-disposition"
    ]
    assert pdf_resp.content.startswith(b"%PDF-1.")
