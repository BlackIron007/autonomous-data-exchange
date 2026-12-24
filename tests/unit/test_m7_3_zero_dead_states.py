"""Milestone 7.3 backend tests: zero silent drops, bulk errors, failure recovery & labels."""

from __future__ import annotations

import csv
import time
from typing import Any

import httpx
import pyarrow as pa
import pytest
from fastapi.testclient import TestClient

from gtadx.api.app import create_control_plane_app
from gtadx.api.manager import ControlPlaneManager
from gtadx.auth.vault import EncryptedEnvelopeVault
from gtadx.connectors.base import BulkJobFailedError
from gtadx.connectors.file_export import FileExportConnector
from gtadx.connectors.file_upload import FileUploadConnector, FileUploadOptions
from gtadx.connectors.yaml_spec import YAMLSpecConnector
from gtadx.engine.events import RunEventType
from gtadx.engine.runner import MigrationRunner, redact_proposals_for_ui
from gtadx.engine.state import StateStore
from gtadx.engine.transform import DuckDBTransformer
from gtadx.hitl.gates import RunState
from gtadx.hygiene.dedup import GoldenRecordDeduplicator
from gtadx.profiles.loader import load_yaml_profile_spec
from gtadx.schema.ai_mapper import AIMetadataCompiler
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


def _public_dns(host: str, port: int, **kwargs: Any) -> list[Any]:
    return [(2, 1, 6, "", ("93.184.216.34", port))]


class _PartiallyBrokenLLM:
    """Mock LLM that hallucinates invalid columns and omits the second table."""

    def __init__(self, *, raise_error: bool = False) -> None:
        self.raise_error = raise_error

    async def propose_mappings(
        self,
        *,
        source_catalog: SchemaCatalog,
        target_catalog: SchemaCatalog,
        redacted_samples: dict[str, list[dict[str, Any]]],
    ) -> dict[str, Any]:
        if self.raise_error:
            raise RuntimeError("Simulated LLM outage")
        return {
            "entities": [
                {
                    "source_entity": "Client_Accounts",
                    "target_entity": "Account",
                    "fields": [
                        {
                            "source_field": "Client Name",
                            "target_field": "Name",
                            "mapping_kind": "direct",
                            "confidence": 0.95,
                        },
                        {
                            "source_field": "Revenue",
                            "target_field": "Hallucinated__c",
                            "mapping_kind": "direct",
                            "confidence": 0.91,
                        },
                        {
                            "source_field": "Client Ref",
                            "target_field": "Id",
                            "mapping_kind": "direct",
                            "confidence": 0.88,
                        },
                    ],
                }
                # Key_Contacts intentionally omitted by the LLM!
            ]
        }


@pytest.mark.asyncio
async def test_compile_mapping_never_drops_tables_and_prefers_promoted_fks() -> None:
    """Partial/invalid or failing LLM proposals never drop tables and map FKs accurately."""
    src_cat = SchemaCatalog(
        system_name="excel",
        protocol="file_upload",
        entities={
            "Client_Accounts": EntitySchema(
                name="Client_Accounts",
                primary_key="Client Ref",
                fields=[
                    FieldSchema(
                        name="Client Ref", field_type=FieldType.STRING, is_primary_key=True
                    ),
                    FieldSchema(name="Client Name", field_type=FieldType.STRING),
                    FieldSchema(name="Revenue", field_type=FieldType.FLOAT64),
                ],
            ),
            "Key_Contacts": EntitySchema(
                name="Key_Contacts",
                primary_key="Contact Ref",
                fields=[
                    FieldSchema(
                        name="Contact Ref", field_type=FieldType.STRING, is_primary_key=True
                    ),
                    FieldSchema(name="First Name", field_type=FieldType.STRING),
                    FieldSchema(name="Last Name", field_type=FieldType.STRING),
                    FieldSchema(name="Client Ref", field_type=FieldType.STRING),
                ],
                foreign_keys=[
                    ForeignKeyEdge(
                        source_entity="Key_Contacts",
                        source_field="Client Ref",
                        target_entity="Client_Accounts",
                        target_field="Client Ref",
                    )
                ],
            ),
        },
    )
    tgt_cat = SchemaCatalog(
        system_name="crm",
        protocol="yaml_spec",
        entities={
            "Account": EntitySchema(
                name="Account",
                primary_key="Id",
                fields=[
                    FieldSchema(
                        name="Id",
                        field_type=FieldType.STRING,
                        is_primary_key=True,
                        writable=False,
                        read_only=True,
                        is_auto_number=True,
                    ),
                    FieldSchema(name="Name", field_type=FieldType.STRING, writable=True),
                    FieldSchema(name="AnnualRevenue", field_type=FieldType.FLOAT64, writable=True),
                ],
            ),
            "Contact": EntitySchema(
                name="Contact",
                primary_key="Id",
                fields=[
                    FieldSchema(
                        name="Id",
                        field_type=FieldType.STRING,
                        is_primary_key=True,
                        writable=False,
                        read_only=True,
                        is_auto_number=True,
                    ),
                    FieldSchema(name="FirstName", field_type=FieldType.STRING, writable=True),
                    FieldSchema(name="LastName", field_type=FieldType.STRING, writable=True),
                    FieldSchema(name="AccountId", field_type=FieldType.STRING, writable=True),
                    FieldSchema(name="ContactSource", field_type=FieldType.STRING, writable=True),
                ],
                foreign_keys=[
                    ForeignKeyEdge(
                        source_entity="Contact",
                        source_field="AccountId",
                        target_entity="Account",
                        target_field="Id",
                    )
                ],
            ),
        },
    )

    paired = {"Client_Accounts": "Account", "Key_Contacts": "Contact"}

    # 1. Partial/hallucinated LLM response + omitted second table -> both tables preserved
    compiler = AIMetadataCompiler(_PartiallyBrokenLLM(raise_error=False))
    prop = await compiler.compile_mapping(
        source_catalog=src_cat,
        target_catalog=tgt_cat,
        paired_targets_by_source=paired,
    )
    by_src = {em.source_entity: em for em in prop.mapping_spec.entities}
    assert set(by_src.keys()) == {"Client_Accounts", "Key_Contacts"}

    acc_targets = {
        fm.source_field: fm.target_field for fm in by_src["Client_Accounts"].field_mappings
    }
    assert acc_targets.get("Client Name") == "Name"
    assert acc_targets.get("Revenue") == "AnnualRevenue"
    assert "Hallucinated__c" not in acc_targets.values()
    assert "Id" not in acc_targets.values()

    contact_targets = {
        fm.source_field: fm.target_field for fm in by_src["Key_Contacts"].field_mappings
    }
    assert contact_targets.get("Client Ref") == "AccountId"
    assert contact_targets.get("First Name") == "FirstName"
    assert contact_targets.get("Last Name") == "LastName"

    # 2. LLM raises an error -> falls back deterministically, preserves both tables
    failing_compiler = AIMetadataCompiler(_PartiallyBrokenLLM(raise_error=True))
    fallback_prop = await failing_compiler.compile_mapping(
        source_catalog=src_cat,
        target_catalog=tgt_cat,
        paired_targets_by_source=paired,
    )
    assert {
        em.source_entity for em in fallback_prop.mapping_spec.entities
    } == {"Client_Accounts", "Key_Contacts"}


@pytest.mark.asyncio
async def test_yaml_spec_bulk_hardening_insert_filter_row_errors_and_job_error() -> None:
    """Verify insert default, createable filter, failedResults, and BulkJobFailedError."""
    job_payloads: list[dict[str, Any]] = []
    uploaded_csv_headers: list[list[str]] = []
    mode = {"case": "row_errors"}

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path.endswith("/sobjects"):
            return httpx.Response(200, json={"sobjects": [{"name": "Contact"}]})
        if "/sobjects/Contact/describe" in path:
            return httpx.Response(
                200,
                json={
                    "fields": [
                        {"name": "Id", "type": "id", "createable": False, "autoNumber": True},
                        {"name": "CreatedDate", "type": "datetime", "createable": False},
                        {"name": "FirstName", "type": "string", "createable": True},
                        {
                            "name": "LastName",
                            "type": "string",
                            "createable": True,
                            "nillable": False,
                        },
                    ]
                },
            )
        if request.method == "POST" and path.endswith("/jobs/ingest"):
            body = request.read().decode("utf-8")
            import json as _json

            job_payloads.append(_json.loads(body))
            return httpx.Response(200, json={"id": "job-bulk-73"})
        if request.method == "PUT" and "/batches" in path:
            csv_text = request.read().decode("utf-8")
            first_line = csv_text.splitlines()[0]
            uploaded_csv_headers.append(next(csv.reader([first_line])))
            return httpx.Response(201)
        if request.method == "PATCH" and "/jobs/ingest/job-bulk-73" in path:
            return httpx.Response(200, json={"state": "UploadComplete"})
        if request.method == "GET" and "/jobs/ingest/job-bulk-73" in path:
            if "successfulResults" in path:
                if mode["case"] == "row_errors":
                    return httpx.Response(
                        200, text="sf__Id,sf__Created,FirstName,LastName\nCON-1,true,Aarav,Mehta\n"
                    )
                return httpx.Response(404, json=[{"errorCode": "NOT_FOUND"}])
            if "failedResults" in path:
                if mode["case"] == "row_errors":
                    return httpx.Response(
                        200,
                        text=(
                            "sf__Id,sf__Error,FirstName,LastName\n"
                            ',REQUIRED_FIELD_MISSING:Required fields are missing: [LastName],Sia,\n'
                        ),
                    )
                return httpx.Response(404, json=[{"errorCode": "NOT_FOUND"}])
            return httpx.Response(
                200,
                json={
                    "id": "job-bulk-73",
                    "state": "Failed",
                    "errorMessage": "InvalidBatch : Field name not found : BadCol__c",
                },
            )
        return httpx.Response(200, json={})

    spec = load_yaml_profile_spec("salesforce_bulk_v2", base_url="https://api.example.com")
    assert spec.default_entity is not None and spec.default_entity.async_bulk_job is not None
    spec.default_entity.async_bulk_job.poll_interval_seconds = 0.0

    with use_ssrf_resolver(_public_dns):
        conn = YAMLSpecConnector(
            spec,
            inner_transport=httpx.MockTransport(handler),
            resolver=_public_dns,
        )
        await conn.discover_schema()
        await conn.describe_entities(["Contact"])

        # Case 1: Job state Failed with row-level results extracts successes + failures cleanly
        batch = pa.Table.from_pylist(
            [
                {
                    "__source_id": "SRC-1",
                    "Id": "SRC-1",
                    "CreatedDate": "2026-01-01",
                    "BadUnknownCol": "ignore-me",
                    "FirstName": "Aarav",
                    "LastName": "Mehta",
                },
                {
                    "__source_id": "SRC-2",
                    "Id": "SRC-2",
                    "CreatedDate": "2026-01-01",
                    "BadUnknownCol": "ignore-me",
                    "FirstName": "Sia",
                    "LastName": "",
                },
            ]
        )
        res = await conn.upsert_batch("Contact", batch, external_id_field="Id")
        assert job_payloads[0]["operation"] == "insert"
        assert "externalIdFieldName" not in job_payloads[0]
        assert uploaded_csv_headers[0] == ["FirstName", "LastName"]
        assert len(res) == 2
        assert res[0].status == "SUCCEEDED"
        assert res[0].target_id == "CON-1"
        assert res[1].status != "SUCCEEDED"
        assert "REQUIRED_FIELD_MISSING" in (res[1].error or "")

        # Case 2: Job-level Failed with no row results raises BulkJobFailedError with errorMessage
        mode["case"] = "job_level_failure"
        with pytest.raises(BulkJobFailedError) as exc_info:
            await conn.upsert_batch("Contact", batch, external_id_field="Id")
        assert exc_info.value.job_id == "job-bulk-73"
        assert exc_info.value.state == "Failed"
        assert "Field name not found : BadCol__c" in exc_info.value.error_message


@pytest.mark.parametrize("confirmed_empty", [True, False])
def test_background_run_failure_persists_detail_emits_event_and_retries(
    tmp_path: Any, confirmed_empty: bool,
) -> None:
    """Failed background run persists failure_detail, emits RUN_FAILED, and recovers on retry."""
    fail_flag = {"should_fail": True}
    jobs = []

    def tgt_handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path.endswith("/sobjects"):
            return httpx.Response(200, json={"sobjects": [{"name": "Account"}]})
        if "/sobjects/Account/describe" in path:
            return httpx.Response(
                200,
                json={
                    "fields": [
                        {"name": "Id", "type": "id", "createable": False, "autoNumber": True},
                        {"name": "Name", "type": "string", "createable": True},
                    ]
                },
            )
        if request.method == "POST" and path.endswith("/jobs/ingest"):
            jobs.append(request.method)
            return httpx.Response(200, json={"id": "job-fail-1"})
        if request.method == "PUT" and "/batches" in path:
            return httpx.Response(201)
        if request.method == "PATCH" and "/jobs/ingest/job-fail-1" in path:
            return httpx.Response(200, json={"state": "UploadComplete"})
        if request.method == "GET" and "/jobs/ingest/job-fail-1" in path:
            if fail_flag["should_fail"]:
                if "successfulResults" in path or "failedResults" in path:
                    return httpx.Response(404, json=[])
                return httpx.Response(
                    200,
                    json={
                        "id": "job-fail-1",
                        "state": "Failed",
                        **({"numberRecordsProcessed": 0} if confirmed_empty else {}),
                        "errorMessage": "InvalidBatch : Unable to find field TestBad__c",
                    },
                )
            if "successfulResults" in path:
                return httpx.Response(200, text="sf__Id,sf__Created,Name\nACC-99,true,Acme\n")
            if "failedResults" in path:
                return httpx.Response(200, text="sf__Id,sf__Error,Name\n")
            return httpx.Response(200, json={"state": "JobComplete"})
        if "tooling/query" in path:
            return httpx.Response(200, json={"records": []})
        if path.endswith("/query"):
            return httpx.Response(
                200,
                json={
                    "records": []
                    if fail_flag["should_fail"]
                    else [{"Id": "ACC-99", "Name": "Acme"}]
                },
            )
        return httpx.Response(200, json={})

    vault = EncryptedEnvelopeVault(tmp_path / "m73_vault.json", master_key="test-key-1234567890")
    manager = ControlPlaneManager(
        state_db_path=tmp_path / "m73_ctrl.sqlite",
        vault=vault,
        transport_override=httpx.MockTransport(tgt_handler),
        resolver=_public_dns,
    )
    store = manager.state
    app = create_control_plane_app(manager=manager)

    with use_ssrf_resolver(_public_dns), TestClient(app) as client:
        up_res = client.post(
            "/connections/upload",
            data={"conn_id": "src_csv", "role": "source"},
            files={"file": ("accounts.csv", b"Id,AccountName\nA1,Acme\n", "text/csv")},
        )
        assert up_res.status_code in (200, 201), up_res.text

        reg_res = client.post(
            "/connections",
            json={
                "conn_id": "tgt_crm",
                "role": "target",
                "protocol": "yaml_profile",
                "profile_template": "salesforce_bulk_v2",
                "endpoint_url": "https://api.example.com",
            },
        )
        assert reg_res.status_code in (200, 201), reg_res.text

        create_res = client.post(
            "/runs",
            json={
                "source_conn_id": "src_csv",
                "target_conn_id": "tgt_crm",
                "mapping": {
                    "entities": [
                        {
                            "source_entity": "accounts",
                            "target_entity": "Account",
                            "field_mappings": [
                                {"source_field": "AccountName", "target_field": "Name"}
                            ],
                        }
                    ]
                },
                "auto_approve": False,
            },
        )
        assert create_res.status_code in (200, 201)
        run_id = create_res.json()["run_id"]
        assert create_res.json()["state"] == "AWAITING_SCHEMA_APPROVAL"

        # Approve all gates cleanly and trigger background execution -> expects FAILED
        expected_next = {
            "schema_approval": ("AWAITING_HYGIENE_APPROVAL", "FAILED"),
            "hygiene_approval": ("AWAITING_EXECUTION_APPROVAL", "FAILED"),
            "execution_approval": ("FAILED", "COMPLETED"),
        }
        for gate in ("schema_approval", "hygiene_approval", "execution_approval"):
            gate_art = client.get(f"/runs/{run_id}/gates/{gate}").json()
            app_res = client.post(
                f"/runs/{run_id}/approve",
                json={
                    "gate": gate,
                    "approver": "tester",
                    "expected_artifact_hash": gate_art["artifact_hash"],
                },
            )
            assert app_res.status_code == 200, app_res.text
            res = client.post(f"/runs/{run_id}/resume", json={"background": True})
            assert res.status_code in (200, 202), res.text
            # Wait for background step to pause or reach FAILED
            for _ in range(200):
                summary = client.get(f"/runs/{run_id}").json()
                if summary["state"] in expected_next[gate]:
                    break
                time.sleep(0.05)

        failed_summary = client.get(f"/runs/{run_id}").json()
        assert failed_summary["state"] == "FAILED"
        fd = failed_summary["failure_detail"]
        assert fd is not None
        assert fd["code"] == "BULK_JOB_FAILED"
        assert "Unable to find field TestBad__c" in fd["plain_english_reason"]
        assert "Unable to find field TestBad__c" in fd["technical_detail"]
        assert store.get_run_failure_detail(run_id) == fd

        events = client.get(f"/runs/{run_id}/events").json()
        assert any(ev["event_type"] == RunEventType.RUN_FAILED.value for ev in events)

        # Flip upstream mock to succeed and click Retry Transfer (POST /resume background=True)
        fail_flag["should_fail"] = False
        retry_res = client.post(f"/runs/{run_id}/resume", json={"background": True})
        if not confirmed_empty:
            assert retry_res.status_code == 409
            assert store.unresolved_writes(run_id) == {("Account", "A1")}
            assert client.get(f"/runs/{run_id}").json()["state"] == "FAILED"
            assert jobs == ["POST"]
            return
        assert retry_res.status_code in (200, 202)
        final_summary: dict[str, Any] = {}
        for _ in range(200):
            final_summary = client.get(f"/runs/{run_id}").json()
            if final_summary["state"] == "COMPLETED":
                break
            time.sleep(0.05)
        assert final_summary["state"] == "COMPLETED"
        assert jobs == ["POST", "POST"]
        assert final_summary.get("failure_detail") is None
        assert store.get_run_failure_detail(run_id) is None


@pytest.mark.asyncio
async def test_default_if_empty_prevents_non_nullable_warning_and_fills_runner_output(
    tmp_path: Any,
) -> None:
    """FieldMapping(default_if_empty=...) fills blanks in preview_transform and MigrationRunner."""
    tgt_schema = EntitySchema(
        name="Contact",
        primary_key="Id",
        fields=[
            FieldSchema(name="Id", field_type=FieldType.STRING, is_primary_key=True),
            FieldSchema(name="FirstName", field_type=FieldType.STRING),
            FieldSchema(name="LastName", field_type=FieldType.STRING, nullable=False),
        ],
    )
    em = EntityMapping(
        source_entity="Key_Contacts",
        target_entity="Contact",
        field_mappings=[
            FieldMapping(source_field="Id", target_field="Id"),
            FieldMapping(source_field="FirstName", target_field="FirstName"),
            FieldMapping(
                source_field="LastName",
                target_field="LastName",
                default_if_empty="Unknown",
            ),
        ],
    )
    transformer = DuckDBTransformer()
    sample_rows = [
        {"Id": "C1", "FirstName": "Aarav", "LastName": ""},
        {"Id": "C2", "FirstName": "Diya", "LastName": "   "},
        {"Id": "C3", "FirstName": "Rohan", "LastName": "Patel"},
    ]
    preview = transformer.preview_transform(
        source_table=pa.Table.from_pylist(sample_rows),
        mapping=em,
        target_schema=tgt_schema,
        redact_pii=False,
    )
    assert preview.rows[0].target_row["LastName"] == "Unknown"
    assert preview.rows[1].target_row["LastName"] == "Unknown"
    assert preview.rows[2].target_row["LastName"] == "Patel"
    assert preview.rows[0].cell_warnings.get("LastName", []) == []
    assert preview.rows[1].cell_warnings.get("LastName", []) == []

    # End-to-end MigrationRunner + FileExportConnector
    csv_payload = b"Id,FirstName,LastName\nC1,Aarav,\nC2,Diya,   \n"
    src = FileUploadConnector(
        filename="contacts.csv",
        payload=csv_payload,
        system_name="src_contacts",
        options=FileUploadOptions(),
    )
    src_cat = await src.discover_schema()
    tgt = FileExportConnector(system_name="tgt_export", export_format="csv")
    tgt.configure_from_source(src_cat)
    runner = MigrationRunner(StateStore(tmp_path / "m73_default_state.sqlite"))
    res = await runner.run(
        source=src,
        target=tgt,
        mapping=MappingSpec(
            entities=[
                EntityMapping(
                    source_entity="contacts",
                    target_entity="contacts",
                    field_mappings=em.field_mappings,
                )
            ]
        ),
        run_id="run-m73-default",
        auto_approve=True,
    )
    assert res.state == RunState.COMPLETED
    exported: list[dict[str, Any]] = []
    async for batch in tgt.read_batches("contacts"):
        exported.extend(batch.to_pylist())
    assert [r["LastName"] for r in exported] == ["Unknown", "Unknown"]


def test_merge_proposal_display_label_uses_name_never_blocking_key() -> None:
    """MergeProposal.display_label formats human-readable names instead of 3-char blocking_key."""
    deduper = GoldenRecordDeduplicator()
    rows = pa.Table.from_pylist(
        [
            {"Id": "C1", "FirstName": "Aarav", "LastName": "Mehta", "Email": "aarav@example.com"},
            {"Id": "C2", "FirstName": "Aarav", "LastName": "Mehta", "Email": "aarav@example.com"},
        ]
    )
    out = deduper.deduplicate(
        entity="Key_Contacts",
        table=rows,
        primary_key="Id",
        fuzzy_fields=["LastName", "FirstName"],
        threshold=0.80,
    )
    assert len(out.proposals) == 1
    p = out.proposals[0]
    assert p.blocking_key == "meh"
    assert p.display_label == "Aarav Mehta"

    ui_serialized = redact_proposals_for_ui(out.proposals)
    assert ui_serialized[0]["display_label"] == "Aarav Mehta"
    assert ui_serialized[0]["golden_record"]["Email"] != "aarav@example.com"
