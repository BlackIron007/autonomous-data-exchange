"""Milestone 7.5 tests: Bulk CSV LF enforcement, <1s 100k vetoes, non-blocking IO & readiness."""

from __future__ import annotations

import asyncio
import csv
import io
import json
import time
from pathlib import Path
from typing import Any

import httpx
import pyarrow as pa
import pytest

from gtadx.api.app import create_control_plane_app
from gtadx.api.manager import ControlPlaneManager
from gtadx.api.models import ConnectionSummary, RegisterConnectionRequest
from gtadx.auth.broker import AuthType, ConnectionBroker, CredentialRecord
from gtadx.auth.vault import EncryptedEnvelopeVault
from gtadx.config import RuntimeSettings
from gtadx.connectors.file_export import FileExportConnector
from gtadx.connectors.file_upload import FileUploadOptions
from gtadx.connectors.yaml_spec import YAMLSpecConnector
from gtadx.profiles.loader import load_yaml_profile_spec
from gtadx.schema.ir import (
    EntityMapping,
    EntitySchema,
    FieldMapping,
    FieldSchema,
    FieldType,
    MappingSpec,
    SchemaCatalog,
)
from gtadx.security.ssrf import use_ssrf_resolver


def _public_dns(host: str, port: int, **kwargs: Any) -> list[Any]:
    return [(2, 1, 6, "", ("93.184.216.34", port))]


@pytest.mark.asyncio
async def test_bulk_csv_lf_line_endings_and_job_line_ending_payload(tmp_path: Path) -> None:
    """Verify YAMLSpecConnector emits strictly LF CSV bytes and lineEnding='LF' on job creation."""
    create_job_bodies: list[dict[str, Any]] = []
    uploaded_csv_bytes: list[bytes] = []

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path.endswith("/sobjects"):
            return httpx.Response(200, json={"sobjects": [{"name": "Account", "label": "Account"}]})
        if path.endswith("/sobjects/Account/describe"):
            return httpx.Response(
                200,
                json={
                    "name": "Account",
                    "fields": [
                        {
                            "name": "Id",
                            "type": "id",
                            "nillable": False,
                            "createable": False,
                            "updateable": False,
                        },
                        {
                            "name": "Name",
                            "type": "string",
                            "nillable": False,
                            "createable": True,
                            "updateable": True,
                        },
                        {
                            "name": "Description",
                            "type": "textarea",
                            "nillable": True,
                            "createable": True,
                            "updateable": True,
                        },
                    ],
                },
            )
        if path == "/services/data/v61.0/jobs/ingest" and request.method == "POST":
            create_job_bodies.append(json.loads(request.content.decode("utf-8")))
            return httpx.Response(200, json={"id": "job-lf-1", "state": "Open"})
        if path == "/services/data/v61.0/jobs/ingest/job-lf-1/batches" and request.method == "PUT":
            uploaded_csv_bytes.append(bytes(request.content))
            return httpx.Response(201, json={})
        if path == "/services/data/v61.0/jobs/ingest/job-lf-1" and request.method == "PATCH":
            return httpx.Response(200, json={"id": "job-lf-1", "state": "UploadComplete"})
        if path == "/services/data/v61.0/jobs/ingest/job-lf-1" and request.method == "GET":
            return httpx.Response(
                200,
                json={"id": "job-lf-1", "state": "JobComplete", "numberRecordsProcessed": 2},
            )
        if path.endswith("/successfulResults"):
            return httpx.Response(
                200,
                text=(
                    'sf__Id,sf__Created,Name,Description\n'
                    '001000000000001,true,Acme Co,"Line1\nLine2\nLine3"\n'
                    '001000000000002,true,Beta Co,"Single line"\n'
                ),
            )
        if path.endswith("/failedResults"):
            return httpx.Response(200, text="sf__Id,sf__Error,Name,Description\n")
        return httpx.Response(200, json={})

    spec = load_yaml_profile_spec("salesforce_bulk_v2", base_url="https://api.example.com")
    assert spec.default_entity is not None and spec.default_entity.async_bulk_job is not None
    assert spec.default_entity.async_bulk_job.create_job_body.get("lineEnding") == "LF"
    spec.default_entity.async_bulk_job.poll_interval_seconds = 0.0
    spec.auth_profile = "prof_lf_75"

    vault = EncryptedEnvelopeVault(tmp_path / "lf75_vault.enc", master_key="test-key-1234567890")
    broker = ConnectionBroker(vault, session_db_path=tmp_path / "lf75_vault.db")
    broker.vault.set(
        CredentialRecord(
            profile_name="prof_lf_75",
            auth_type=AuthType.OAUTH2,
            access_token="tok-lf-1",
            refresh_token="ref-lf-1",
            token_url="https://api.example.com/oauth/token",
            client_id="cid",
            client_secret="sec",
        )
    )

    with use_ssrf_resolver(_public_dns):
        conn = YAMLSpecConnector(
            spec,
            broker=broker,
            inner_transport=httpx.MockTransport(handler),
            resolver=_public_dns,
        )
        await conn.discover_schema()
        await conn.describe_entities(["Account"])

        batch = pa.Table.from_pylist(
            [
                {
                    "__source_id": "S1",
                    "Name": "Acme Co",
                    "Description": "Line1\r\nLine2\rLine3",
                },
                {
                    "__source_id": "S2",
                    "Name": "Beta Co",
                    "Description": "Single line",
                },
            ]
        )
        results = await conn.upsert_batch("Account", batch, external_id_field="Id")
        assert len(results) == 2
        assert create_job_bodies and create_job_bodies[0].get("lineEnding") == "LF"
        assert len(uploaded_csv_bytes) == 1
        raw_csv = uploaded_csv_bytes[0]
        assert b"\r\n" not in raw_csv
        assert b"\r" not in raw_csv
        assert b"\n" in raw_csv


@pytest.mark.asyncio
async def test_100k_row_instant_merge_vetoes_and_non_blocking_health_check(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """100k CSV: PUT /merge-vetoes completes in <1s with 0 source re-reads & fast /health."""
    monkeypatch.setenv("GTADX_TEMP_DIR", str(tmp_path / "gt_tmp"))
    monkeypatch.setenv("GTADX_DUCKDB_MEMORY_LIMIT", "256MB")

    total_raw_rows = 100_000
    dup_groups = 105
    buf = io.StringIO()
    writer = csv.writer(buf)
    writer.writerow(["Id", "AccountName", "Amount"])
    row_seq = 0
    for g in range(dup_groups):
        row_seq += 1
        writer.writerow([f"A{row_seq:06d}", f"DupGroupFirm_{g:03d}", "100.0"])
        row_seq += 1
        writer.writerow([f"A{row_seq:06d}", f"DupGroupFirm_{g:03d}", "100.0"])
    while row_seq < total_raw_rows:
        row_seq += 1
        writer.writerow([f"A{row_seq:06d}", f"UniqueFirm_{row_seq:06d}", "10.0"])
    csv_bytes = buf.getvalue().encode("utf-8")
    del buf

    settings = RuntimeSettings.from_env()
    mgr = ControlPlaneManager(state_db_path=tmp_path / "m75_100k_state.sqlite", settings=settings)
    app = create_control_plane_app(mgr)
    hdrs = {"X-GTADX-Session": "sess-m75"}

    try:
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://testserver",
        ) as client:
            summary = await mgr.register_file_upload_async(
                conn_id="src_100k_m75",
                filename="accounts_100k.csv",
                payload=csv_bytes,
                options=FileUploadOptions(max_upload_bytes=100 * 1024 * 1024),
                session_id="sess-m75",
            )
            del csv_bytes
            assert summary.conn_id == "src_100k_m75"

            src_conn = mgr._file_connectors["src_100k_m75"]
            read_calls = 0
            orig_read_batches = src_conn.read_batches

            async def _counting_read_batches(entity: str, **kwargs: Any):
                nonlocal read_calls
                read_calls += 1
                async for b in orig_read_batches(entity, **kwargs):
                    yield b

            src_conn.read_batches = _counting_read_batches  # type: ignore[method-assign]

            mgr.register_connection(
                RegisterConnectionRequest(
                    conn_id="tgt_100k_m75",
                    protocol="file_export",
                    endpoint_url="export://tgt_100k_m75.csv",
                    role="target",
                    export_format="csv",
                    target_mirror_conn_id="src_100k_m75",
                ),
                session_id="sess-m75",
            )

            mapping = MappingSpec(
                entities=[
                    EntityMapping(
                        source_entity="accounts_100k",
                        target_entity="accounts_100k",
                        fuzzy_match_fields=["AccountName"],
                        numeric_reconcile_fields=["Amount"],
                        field_mappings=[
                            FieldMapping(source_field="Id", target_field="Id"),
                            FieldMapping(source_field="AccountName", target_field="AccountName"),
                            FieldMapping(source_field="Amount", target_field="Amount"),
                        ],
                    )
                ]
            )
            create_resp = await client.post(
                "/runs",
                headers=hdrs,
                json={
                    "run_id": "run-m75-100k",
                    "source_conn_id": "src_100k_m75",
                    "target_conn_id": "tgt_100k_m75",
                    "mapping": mapping.model_dump(mode="json"),
                },
            )
            assert create_resp.status_code == 200
            g1 = (await client.get("/runs/run-m75-100k/gates/schema_approval", headers=hdrs)).json()
            await client.post(
                "/runs/run-m75-100k/approve",
                headers=hdrs,
                json={
                    "gate": "schema_approval",
                    "approver": "op",
                    "expected_artifact_hash": g1["artifact_hash"],
                },
            )

            r_bg = await client.post(
                "/runs/run-m75-100k/resume",
                headers=hdrs,
                json={"background": True},
            )
            assert r_bg.status_code == 202

            max_health_ms = 0.0
            cur_state = ""
            for _ in range(400):
                t0 = time.perf_counter()
                h_resp = await client.get("/health")
                dt_ms = (time.perf_counter() - t0) * 1000.0
                max_health_ms = max(max_health_ms, dt_ms)
                assert h_resp.status_code == 200
                cur_state = (await client.get("/runs/run-m75-100k", headers=hdrs)).json()["state"]
                if cur_state == "AWAITING_HYGIENE_APPROVAL":
                    break
                await asyncio.sleep(0.05)

            assert cur_state == "AWAITING_HYGIENE_APPROVAL"
            assert max_health_ms < 1000.0
            assert read_calls == 1

            g2 = (
                await client.get("/runs/run-m75-100k/gates/hygiene_approval", headers=hdrs)
            ).json()
            all_proposals = g2["payload"]["proposals"]
            assert len(all_proposals) == dup_groups
            veto_ids = [p["cluster_id"] for p in all_proposals[:50]]

            t_veto_start = time.perf_counter()
            veto_resp = await client.put(
                "/runs/run-m75-100k/merge-vetoes",
                headers=hdrs,
                json={"excluded_cluster_ids": veto_ids},
            )
            veto_elapsed = time.perf_counter() - t_veto_start
            assert veto_resp.status_code == 200
            assert veto_elapsed < 1.0
            assert read_calls == 1
            veto_data = veto_resp.json()
            assert veto_data["merged_duplicates"]["accounts_100k"] == dup_groups - 50

            app_g2 = await client.post(
                "/runs/run-m75-100k/approve",
                headers=hdrs,
                json={
                    "gate": "hygiene_approval",
                    "approver": "op",
                    "expected_artifact_hash": veto_data["gate2_artifact_hash"],
                },
            )
            assert app_g2.status_code == 200
            r3 = await client.post(
                "/runs/run-m75-100k/resume",
                headers=hdrs,
                json={"background": False},
            )
            assert r3.status_code == 200
            assert r3.json()["state"] == "AWAITING_EXECUTION_APPROVAL"
            assert read_calls == 1

            g3 = (
                await client.get("/runs/run-m75-100k/gates/execution_approval", headers=hdrs)
            ).json()
            await client.post(
                "/runs/run-m75-100k/approve",
                headers=hdrs,
                json={
                    "gate": "execution_approval",
                    "approver": "op",
                    "expected_artifact_hash": g3["artifact_hash"],
                },
            )
            r_final = await client.post(
                "/runs/run-m75-100k/resume",
                headers=hdrs,
                json={"background": False},
            )
            assert r_final.status_code == 200
            final_data = r_final.json()
            assert final_data["state"] == "COMPLETED"
            assert read_calls == 1
            expected_transferred = total_raw_rows - (dup_groups - 50)
            assert final_data["succeeded_count"] == expected_transferred
            assert final_data["reconciliation"]["passed"] is True
            summary_final = (await client.get("/runs/run-m75-100k", headers=hdrs)).json()
            assert summary_final["record_counts"]["SUCCEEDED"] == expected_transferred
    finally:
        mgr.close()


@pytest.mark.asyncio
async def test_full_dataset_pre_transfer_data_readiness_beyond_sample_window(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Data readiness SQL profiles ALL rows in clean_{idx}, catching row #50+ defects."""
    monkeypatch.setenv("GTADX_TEMP_DIR", str(tmp_path / "gt_tmp"))

    buf = io.StringIO()
    writer = csv.writer(buf)
    writer.writerow(["SrcId", "LastName", "AccountName", "Email", "AnnualRevenue"])
    for idx in range(1, 49):
        writer.writerow(
            [
                f"R{idx:03d}",
                f"Doe_{idx}",
                f"ValidFirm_{idx}",
                f"user{idx}@example.com",
                "125000.0",
            ]
        )
    # Place 4 real failures BEYOND the 10-row UI preview sample (rows 49-52)
    writer.writerow(["R049", "   ", "ValidFirm_49", "user49@example.com", "100.0"])
    writer.writerow(["R050", "Smith_50", "X" * 300, "user50@example.com", "100.0"])
    writer.writerow(["R051", "Jones_51", "ValidFirm_51", "bad@@mail..com", "100.0"])
    writer.writerow(
        ["R052", "Brown_52", "ValidFirm_52", "user52@example.com", "TBD - Pending Audit"]
    )

    settings = RuntimeSettings.from_env()
    mgr = ControlPlaneManager(state_db_path=tmp_path / "r75_state.sqlite", settings=settings)
    app = create_control_plane_app(mgr)
    hdrs = {"X-GTADX-Session": "sess-r75"}

    try:
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://testserver",
        ) as client:
            await mgr.register_file_upload_async(
                conn_id="src_r75",
                filename="contacts_r75.csv",
                payload=buf.getvalue().encode("utf-8"),
                session_id="sess-r75",
            )
            tgt_catalog = SchemaCatalog(
                system_name="tgt_r75",
                protocol="file_export",
                entities={
                    "Contact": EntitySchema(
                        name="Contact",
                        primary_key="Id",
                        fields=[
                            FieldSchema(
                                name="Id",
                                field_type=FieldType.STRING,
                                is_primary_key=True,
                                writable=False,
                            ),
                            FieldSchema(
                                name="LastName",
                                field_type=FieldType.STRING,
                                nullable=False,
                                writable=True,
                            ),
                            FieldSchema(
                                name="AccountName",
                                field_type=FieldType.STRING,
                                nullable=True,
                                writable=True,
                                max_length=255,
                            ),
                            FieldSchema(
                                name="Email",
                                field_type=FieldType.STRING,
                                nullable=True,
                                writable=True,
                                semantic_hint="email",
                            ),
                            FieldSchema(
                                name="AnnualRevenue",
                                field_type=FieldType.FLOAT64,
                                nullable=True,
                                writable=True,
                            ),
                        ],
                    )
                },
            )
            exp_conn = FileExportConnector(system_name="tgt_r75", catalog=tgt_catalog)
            mgr.register_injected_connector(
                "tgt_r75",
                exp_conn,
                summary=ConnectionSummary(
                    conn_id="tgt_r75",
                    protocol="file_export",
                    endpoint_url="export://tgt_r75.xlsx",
                ),
                session_id="sess-r75",
            )
            mgr._export_connectors["tgt_r75"] = exp_conn

            mapping = MappingSpec(
                entities=[
                    EntityMapping(
                        source_entity="contacts_r75",
                        target_entity="Contact",
                        field_mappings=[
                            FieldMapping(source_field="LastName", target_field="LastName"),
                            FieldMapping(source_field="AccountName", target_field="AccountName"),
                            FieldMapping(source_field="Email", target_field="Email"),
                            FieldMapping(
                                source_field="AnnualRevenue", target_field="AnnualRevenue"
                            ),
                        ],
                    )
                ]
            )
            await client.post(
                "/runs",
                headers=hdrs,
                json={
                    "run_id": "run-r75",
                    "source_conn_id": "src_r75",
                    "target_conn_id": "tgt_r75",
                    "mapping": mapping.model_dump(mode="json"),
                },
            )
            g1 = (await client.get("/runs/run-r75/gates/schema_approval", headers=hdrs)).json()
            await client.post(
                "/runs/run-r75/approve",
                headers=hdrs,
                json={
                    "gate": "schema_approval",
                    "approver": "op",
                    "expected_artifact_hash": g1["artifact_hash"],
                },
            )
            r2 = await client.post(
                "/runs/run-r75/resume", headers=hdrs, json={"background": False}
            )
            assert r2.status_code == 200
            assert r2.json()["state"] == "AWAITING_HYGIENE_APPROVAL"

            safety = (await client.get("/runs/run-r75/safety-preview", headers=hdrs)).json()
            issues = safety["data_readiness_issues"]
            by_key = {(i["field"], i["issue_type"]): i for i in issues}
            assert ("LastName", "REQUIRED_BLANK") in by_key
            assert by_key[("LastName", "REQUIRED_BLANK")]["affected_rows"] == 1
            assert by_key[("LastName", "REQUIRED_BLANK")]["suggested_action"] == "fill_default"
            assert (
                "Contact.LastName: 1 row is blank"
                in by_key[("LastName", "REQUIRED_BLANK")]["summary"]
            )

            assert ("AccountName", "MAX_LENGTH") in by_key
            assert by_key[("AccountName", "MAX_LENGTH")]["affected_rows"] == 1
            assert by_key[("AccountName", "MAX_LENGTH")]["suggested_action"] == "truncate"
            assert (
                "exceeds 255 characters"
                in by_key[("AccountName", "MAX_LENGTH")]["summary"]
            )

            assert ("Email", "INVALID_EMAIL") in by_key
            assert by_key[("Email", "INVALID_EMAIL")]["affected_rows"] == 1
            assert "invalid email addresses" in by_key[("Email", "INVALID_EMAIL")]["summary"]

            assert ("AnnualRevenue", "INVALID_NUMERIC") in by_key
            assert by_key[("AnnualRevenue", "INVALID_NUMERIC")]["affected_rows"] == 1
            assert (
                "unparseable numeric values"
                in by_key[("AnnualRevenue", "INVALID_NUMERIC")]["summary"]
            )
    finally:
        mgr.close()
