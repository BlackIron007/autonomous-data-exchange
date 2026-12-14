"""Milestone 7 tests: 100k-row disk-staged streaming, writable guards, async resume & forensics."""

from __future__ import annotations

import asyncio
import base64
import csv
import io
import sqlite3
import tracemalloc
import zlib
from pathlib import Path
from typing import Any

import httpx
import openpyxl
import pyarrow as pa
import pytest
from fastapi.testclient import TestClient

from gtadx.api.app import create_control_plane_app
from gtadx.api.manager import ControlPlaneManager
from gtadx.api.models import ConnectionSummary
from gtadx.connectors import file_export as file_export_mod
from gtadx.connectors import yaml_spec as yaml_spec_mod
from gtadx.connectors.file_export import FileExportConnector
from gtadx.connectors.file_upload import FileUploadConnector, FileUploadOptions
from gtadx.connectors.sql import SQLConnector
from gtadx.connectors.yaml_spec import YAMLConnectorSpec, YAMLSpecConnector
from gtadx.engine.certificate import AuditCertificate, AuditCertificateGenerator
from gtadx.engine.runner import MigrationRunner, get_run_stage_db_path
from gtadx.engine.state import StateStore
from gtadx.hitl.gates import GateName, RunState
from gtadx.profiles.loader import load_profile_template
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


def _extract_pdf_text_streams(pdf_bytes: bytes) -> list[str]:
    """Decompress ReportLab PDF streams with stdlib base64/zlib to verify rendered line layout."""
    out: list[str] = []
    pos = 0
    while True:
        s_idx = pdf_bytes.find(b"stream\n", pos)
        if s_idx == -1:
            break
        start = s_idx + len(b"stream\n")
        e_idx = pdf_bytes.find(b"endstream", start)
        if e_idx == -1:
            break
        chunk = pdf_bytes[start:e_idx].strip(b"\r\n")
        if not chunk.startswith(b"<~") and chunk.endswith(b"~>"):
            chunk = chunk[:-2]
        for attempt in (
            lambda b: zlib.decompress(base64.a85decode(b, adobe=False)),
            lambda b: zlib.decompress(b),
        ):
            try:
                out.append(attempt(chunk).decode("latin-1", errors="ignore"))
                break
            except Exception:
                continue
        pos = e_idx + len(b"endstream")
    return out


@pytest.mark.asyncio
async def test_100k_row_streaming_single_pass_disk_staged_export_and_parity(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Stream 100k CSV -> FileUpload -> MigrationRunner staging -> FileExport (.xlsx & .csv)."""
    monkeypatch.setenv("GTADX_TEMP_DIR", str(tmp_path / "gt_tmp"))
    monkeypatch.setenv("GTADX_DUCKDB_MEMORY_LIMIT", "200MB")

    # Build a 100,000-row CSV including:
    # - 1 exact 20-row duplicate cluster (verifying 5-row UI cap + total_records_in_cluster=20)
    # - leading +1 phones (verifying OOXML write_only Cell preservation without literal ')
    # - numeric amounts (verifying exact parity reconciliation sum)
    total_raw_rows = 100_000
    buf = io.StringIO()
    writer = csv.writer(buf)
    writer.writerow(["Id", "AccountName", "Phone", "Amount"])
    for idx in range(1, 21):
        writer.writerow([f"C{idx:06d}", "Mega Cluster Corp", "+18585550001", "100.0"])
    for idx in range(21, total_raw_rows + 1):
        writer.writerow(
            [
                f"C{idx:06d}",
                f"UniqueFirm_{idx:06d}",
                f"+1800555{idx % 10000:04d}",
                "10.0",
            ]
        )
    csv_bytes = buf.getvalue().encode("utf-8")
    del buf

    read_calls = 0
    src = FileUploadConnector(
        filename="contacts_100k.csv",
        payload=csv_bytes,
        system_name="csv_100k",
        options=FileUploadOptions(max_upload_bytes=100 * 1024 * 1024),
    )
    del csv_bytes

    orig_read_batches = src.read_batches

    async def _counting_read_batches(entity: str, **kwargs: Any):
        nonlocal read_calls
        read_calls += 1
        async for b in orig_read_batches(entity, **kwargs):
            yield b

    src.read_batches = _counting_read_batches  # type: ignore[method-assign]

    src_cat = await src.discover_schema()
    tgt = FileExportConnector(system_name="exp_100k", export_format="xlsx")
    tgt.configure_from_source(src_cat)

    mapping = MappingSpec(
        entities=[
            EntityMapping(
                source_entity="contacts_100k",
                target_entity="contacts_100k",
                fuzzy_match_fields=["AccountName"],
                numeric_reconcile_fields=["Amount"],
                field_mappings=[
                    FieldMapping(source_field="Id", target_field="Id"),
                    FieldMapping(source_field="AccountName", target_field="AccountName"),
                    FieldMapping(source_field="Phone", target_field="Phone"),
                    FieldMapping(source_field="Amount", target_field="Amount"),
                ],
            )
        ]
    )

    store = StateStore(tmp_path / "m7_100k_state.sqlite")
    runner = MigrationRunner(store)
    run_id = "run-m7-100k"

    tracemalloc.start()
    try:
        # Step Gate 1 -> Gate 2 -> Gate 3 -> Stage 4 to prove single-pass extraction across pauses
        r1 = await runner.run(source=src, target=tgt, mapping=mapping, run_id=run_id)
        assert r1.state == RunState.AWAITING_SCHEMA_APPROVAL
        runner.approve_gate(run_id=run_id, gate=GateName.SCHEMA_APPROVAL, approver="bench")

        r2 = await runner.run(source=src, target=tgt, mapping=mapping, run_id=run_id)
        assert r2.state == RunState.AWAITING_HYGIENE_APPROVAL
        assert read_calls == 1
        assert len(r2.merge_proposals) == 1
        prop = r2.merge_proposals[0]
        assert prop.total_records_in_cluster == 20
        assert len(prop.before_records or []) == 5
        runner.approve_gate(run_id=run_id, gate=GateName.HYGIENE_APPROVAL, approver="bench")

        r3 = await runner.run(source=src, target=tgt, mapping=mapping, run_id=run_id)
        assert r3.state == RunState.AWAITING_EXECUTION_APPROVAL
        assert read_calls == 1  # No second extraction after Gate 2 approval
        runner.approve_gate(run_id=run_id, gate=GateName.EXECUTION_APPROVAL, approver="bench")

        stage_db = get_run_stage_db_path(run_id)
        assert stage_db.exists()

        r4 = await runner.run(source=src, target=tgt, mapping=mapping, run_id=run_id)
        assert (
            read_calls == 1
        )  # Strictly single-pass extraction from source across entire lifecycle!
        assert r4.state == RunState.COMPLETED
        assert r4.reconciliation is not None and r4.reconciliation.passed is True
        expected_rows = total_raw_rows - 19  # 20 duplicates collapsed into 1 Golden Record
        assert r4.succeeded_count == expected_rows
        assert r4.reconciliation.entities[0].actual_target_rows == expected_rows
        # Check exact sum: 1 * 100.0 + (100_000 - 20) * 10.0 = 999_900.0
        assert abs(r4.reconciliation.entities[0].target_numeric_sums["Amount"] - 999_900.0) < 1e-6

        # Streaming CSV export
        csv_out, _, _ = tgt.export_bytes(fmt="csv")
        assert len(csv_out) > 1_000_000

        # Streaming XLSX write_only=True export
        xlsx_out, _, _ = tgt.export_bytes(fmt="xlsx")
        assert len(xlsx_out) > 1_000_000

        _cur, peak_py_bytes = tracemalloc.get_traced_memory()
        # Python heap stays bounded cleanly (< 350 MB even building 100k openpyxl XML zip)
        assert peak_py_bytes < 350 * 1024 * 1024

        runner.close()
        assert not stage_db.exists()
    finally:
        tracemalloc.stop()
        src.close()
        tgt.close()
        store.close()


@pytest.mark.asyncio
async def test_file_export_write_only_sheet_splitting_and_ooxml_protection(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify write_only=True splits > sheet limit cleanly into {sheet}_p2 and keeps phone OOXML."""
    monkeypatch.setattr(file_export_mod, "_EXCEL_MAX_DATA_ROWS", 15)
    cat = SchemaCatalog(
        system_name="split_src",
        protocol="file_upload",
        entities={
            "Leads": EntitySchema(
                name="Leads",
                primary_key="Id",
                fields=[
                    FieldSchema(name="Id", field_type=FieldType.STRING, is_primary_key=True),
                    FieldSchema(name="Phone", field_type=FieldType.STRING),
                ],
            )
        },
    )
    exp = FileExportConnector(system_name="split_exp", export_format="xlsx")
    try:
        exp.configure_from_source(cat)
        batch = pa.Table.from_pylist(
            [
                {"__source_id": f"L{i}", "Id": f"L{i}", "Phone": f"+1415555{i:04d}"}
                for i in range(1, 36)
            ]
        )
        res = await exp.write_batch("Leads", batch, mode="insert", id_field="Id")
        assert len(res) == 35 and all(r.status == "SUCCEEDED" for r in res)

        xlsx_bytes, _, _ = exp.export_bytes(fmt="xlsx")
        wb = openpyxl.load_workbook(io.BytesIO(xlsx_bytes), data_only=False)
        assert wb.sheetnames == ["Leads", "Leads_p2", "Leads_p3"]
        ws1 = wb["Leads"]
        ws2 = wb["Leads_p2"]
        ws3 = wb["Leads_p3"]
        # Header + 15 data rows each in part 1 & 2; header + 5 rows in part 3
        assert ws1.max_row == 16
        assert ws2.max_row == 16
        assert ws3.max_row == 6
        sample_cell = list(ws1.iter_rows(values_only=False))[1][1]
        assert sample_cell.value == "+14155550001"
        assert sample_cell.data_type == "s"
        assert sample_cell.number_format == "@"
        assert sample_cell.quotePrefix is True
    finally:
        exp.close()


@pytest.mark.asyncio
async def test_universal_writable_field_guard_and_bulk_v2_chunking(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Verify YAMLSpecConnector + SQLConnector strip read-only audit fields and chunk Bulk v2."""
    # 1. SQLConnector auto-number INSERT strips read-only id while PATCH retains it
    db_file = tmp_path / "sql_guard.sqlite"
    con = sqlite3.connect(str(db_file))
    con.execute("CREATE TABLE items (id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT NOT NULL)")
    con.commit()
    con.close()

    sql_conn = SQLConnector(f"sqlite:///{db_file}")
    sql_batch = pa.Table.from_pylist(
        [
            {
                "__source_id": "src-1",
                "id": 999,
                "name": "Widget",
                "CreatedDate": "2026-01-01",
                "SystemModstamp": "ts",
            }
        ]
    )
    sql_res = await sql_conn.write_batch("items", sql_batch, mode="insert", id_field="id")
    assert sql_res[0].status == "SUCCEEDED"
    assert sql_res[0].target_id == "1"  # Auto-increment minted 1, did not inject id=999

    # 2. YAMLSpecConnector (Salesforce Bulk 2.0) strips Id/CreatedDate/SystemModstamp & chunks jobs
    monkeypatch.setattr(yaml_spec_mod, "_BULK_JOB_MAX_ROWS", 3)
    jobs_uploaded_headers: list[list[str]] = []
    jobs_uploaded_rows: list[list[dict[str, str]]] = []
    deleted_ids: list[str] = []
    seq = {"n": 0}

    def sf_handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path.endswith("/sobjects/Account/describe"):
            return httpx.Response(
                200,
                json={
                    "name": "Account",
                    "fields": [
                        {"name": "Id", "type": "id", "createable": False, "nillable": False},
                        {"name": "Name", "type": "string", "createable": True, "nillable": False},
                        {
                            "name": "ExtKey__c",
                            "type": "string",
                            "createable": True,
                            "externalId": True,
                        },
                        {"name": "CreatedDate", "type": "datetime", "createable": False},
                        {"name": "SystemModstamp", "type": "datetime", "createable": False},
                    ],
                },
            )
        if path.endswith("/jobs/ingest") and request.method == "POST":
            seq["n"] += 1
            return httpx.Response(200, json={"id": f"job-{seq['n']}", "state": "Open"})
        if "/jobs/ingest/" in path and path.endswith("/batches"):
            text = request.content.decode("utf-8")
            reader = list(csv.DictReader(io.StringIO(text)))
            jobs_uploaded_headers.append(list(reader[0].keys()) if reader else [])
            jobs_uploaded_rows.append(reader)
            return httpx.Response(201)
        if "/jobs/ingest/" in path and request.method == "PATCH":
            return httpx.Response(200, json={"state": "UploadComplete"})
        if "/jobs/ingest/" in path and path.endswith("/successfulResults"):
            job_idx = int(path.rsplit("/", 2)[-2].split("-")[1]) - 1
            rows = jobs_uploaded_rows[job_idx]
            out = io.StringIO()
            cols = ["sf__Id", "sf__Created", *jobs_uploaded_headers[job_idx]]
            w = csv.DictWriter(out, fieldnames=cols)
            w.writeheader()
            for r_idx, r in enumerate(rows):
                if r.get("Name") == "BAD_ROW":
                    continue
                w.writerow({"sf__Id": f"001SF{job_idx}_{r_idx}", "sf__Created": "true", **r})
            return httpx.Response(200, content=out.getvalue().encode("utf-8"))
        if "/jobs/ingest/" in path and path.endswith("/failedResults"):
            job_idx = int(path.rsplit("/", 2)[-2].split("-")[1]) - 1
            rows = jobs_uploaded_rows[job_idx]
            out = io.StringIO()
            cols = ["sf__Id", "sf__Error", *jobs_uploaded_headers[job_idx]]
            w = csv.DictWriter(out, fieldnames=cols)
            w.writeheader()
            for r in rows:
                if r.get("Name") == "BAD_ROW":
                    w.writerow({"sf__Id": "", "sf__Error": "FIELD_CUSTOM_VALIDATION", **r})
            return httpx.Response(200, content=out.getvalue().encode("utf-8"))
        if "/jobs/ingest/" in path and request.method == "GET":
            return httpx.Response(200, json={"state": "JobComplete"})
        if request.method == "DELETE" and "/sobjects/Account/" in path:
            deleted_ids.append(path.rsplit("/", 1)[-1])
            return httpx.Response(204)
        return httpx.Response(200, json={"sobjects": [{"name": "Account", "createable": True}]})

    spec_dict = load_profile_template(
        "salesforce_bulk_v2",
        base_url="https://sf.example.com",
        allow_private_network=True,
    )
    sf_conn = YAMLSpecConnector(
        YAMLConnectorSpec.model_validate(spec_dict),
        inner_transport=httpx.MockTransport(sf_handler),
    )
    try:
        cat = await sf_conn.discover_schema()
        await sf_conn.describe_entities(["Account"])
        acc_schema = cat.entities["Account"]
        id_fld = acc_schema.get_field("Id")
        assert id_fld is not None and id_fld.read_only is True and id_fld.writable is False

        batch = pa.Table.from_pylist(
            [
                {
                    "__source_id": f"s{i}",
                    "Id": f"SRC_{i}",
                    "Name": "BAD_ROW" if i == 4 else f"Acme {i}",
                    "CreatedDate": "2026-01-01",
                    "SystemModstamp": "2026-01-01",
                }
                for i in range(1, 8)
            ]
        )
        results = await sf_conn.write_batch("Account", batch, mode="insert", id_field="Id")
        # 7 rows / max_rows=3 -> 3 bulk jobs
        assert len(jobs_uploaded_headers) == 3
        for hdr in jobs_uploaded_headers:
            assert hdr == ["Name"]
            assert "Id" not in hdr
            assert "CreatedDate" not in hdr
            assert "SystemModstamp" not in hdr

        by_sid = {r.source_id: r for r in results}
        assert by_sid["s1"].status == "SUCCEEDED" and by_sid["s1"].target_id == "001SF0_0"
        assert by_sid["s4"].status == "REJECTED"
        assert "FIELD_CUSTOM_VALIDATION" in (by_sid["s4"].error or "")
        assert by_sid["s7"].status == "SUCCEEDED" and by_sid["s7"].target_id == "001SF2_0"

        await sf_conn.compensate("Account", action="delete", target_id="001SF2_0")
        assert deleted_ids == ["001SF2_0"]
    finally:
        await sf_conn.aclose()


@pytest.mark.asyncio
async def test_background_resume_202_progress_events_and_stage_cleanup(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Verify POST /runs/{id}/resume?background=true returns 202, streams progress & cleans."""
    monkeypatch.setenv("GTADX_TEMP_DIR", str(tmp_path / "bg_tmp"))
    monkeypatch.setenv("GTADX_ALLOW_PRIVATE_NETWORK", "true")

    src_db = tmp_path / "bg_src.sqlite"
    tgt_db = tmp_path / "bg_tgt.sqlite"
    for p in (src_db, tgt_db):
        con = sqlite3.connect(str(p))
        con.execute("CREATE TABLE T1 (id INTEGER PRIMARY KEY, name TEXT)")
        con.execute("CREATE TABLE T2 (id INTEGER PRIMARY KEY, name TEXT)")
        con.commit()
        con.close()
    s_con = sqlite3.connect(str(src_db))
    s_con.execute("INSERT INTO T1 VALUES (1, 'Alpha'), (2, 'Beta')")
    s_con.execute("INSERT INTO T2 VALUES (10, 'Gamma')")
    s_con.commit()
    s_con.close()

    mgr = ControlPlaneManager(state_db_path=tmp_path / "state.sqlite")
    app = create_control_plane_app(mgr)
    hdrs = {"X-GTADX-Session": "sess-bg"}
    try:
        with TestClient(app) as client:
            client.post(
                "/connections",
                headers=hdrs,
                json={
                    "conn_id": "bg_src",
                    "protocol": "sql",
                    "endpoint_url": f"sqlite:///{src_db}",
                    "allow_private_network": True,
                },
            )
            client.post(
                "/connections",
                headers=hdrs,
                json={
                    "conn_id": "bg_tgt",
                    "protocol": "sql",
                    "endpoint_url": f"sqlite:///{tgt_db}",
                    "allow_private_network": True,
                },
            )
            mapping_payload = {
                "entities": [
                    {
                        "source_entity": t,
                        "target_entity": t,
                        "field_mappings": [
                            {"source_field": "id", "target_field": "id"},
                            {"source_field": "name", "target_field": "name"},
                        ],
                    }
                    for t in ("T1", "T2")
                ]
            }
            c_res = client.post(
                "/runs",
                headers=hdrs,
                json={
                    "run_id": "run-bg-1",
                    "source_conn_id": "bg_src",
                    "target_conn_id": "bg_tgt",
                    "mapping": mapping_payload,
                },
            )
            assert c_res.status_code == 200
            g1 = client.get("/runs/run-bg-1/gates/schema_approval", headers=hdrs).json()
            assert (
                client.post(
                    "/runs/run-bg-1/approve",
                    headers=hdrs,
                    json={
                        "gate": "schema_approval",
                        "approver": "op",
                        "expected_artifact_hash": g1["artifact_hash"],
                    },
                ).status_code
                == 200
            )

            # Non-blocking background resume returns 202 RUNNING immediately
            r_bg = client.post(
                "/runs/run-bg-1/resume",
                headers=hdrs,
                json={"background": True},
            )
            assert r_bg.status_code == 202
            assert r_bg.json()["status"] == "RUNNING"

            # Poll until Gate 2 AWAITING_HYGIENE_APPROVAL completes in background
            saw_live_progress = False
            for _ in range(40):
                summary = client.get("/runs/run-bg-1", headers=hdrs).json()
                lp = summary.get("live_progress") or summary.get("progress")
                if lp and lp.get("phase") == "profiling" and lp.get("total_tables") == 2:
                    saw_live_progress = True
                if summary["state"] == "AWAITING_HYGIENE_APPROVAL":
                    break
                await asyncio.sleep(0.05)
            assert summary["state"] == "AWAITING_HYGIENE_APPROVAL"
            assert saw_live_progress is True

            # Verify PROGRESS_UPDATED is ephemeral (does NOT pollute StateStore persistent events)
            events = client.get("/runs/run-bg-1/events", headers=hdrs).json()
            assert not any(e["event_type"] == "PROGRESS_UPDATED" for e in events)

            # Approve Gate 2 -> sync to Gate 3 -> Approve Gate 3 -> background=True to COMPLETED
            g2 = client.get("/runs/run-bg-1/gates/hygiene_approval", headers=hdrs).json()
            client.post(
                "/runs/run-bg-1/approve",
                headers=hdrs,
                json={
                    "gate": "hygiene_approval",
                    "approver": "op",
                    "expected_artifact_hash": g2["artifact_hash"],
                },
            )
            client.post("/runs/run-bg-1/resume", headers=hdrs, json={"background": False})
            g3 = client.get("/runs/run-bg-1/gates/execution_approval", headers=hdrs).json()
            client.post(
                "/runs/run-bg-1/approve",
                headers=hdrs,
                json={
                    "gate": "execution_approval",
                    "approver": "op",
                    "expected_artifact_hash": g3["artifact_hash"],
                },
            )
            r_bg2 = client.post(
                "/runs/run-bg-1/resume",
                headers=hdrs,
                json={"background": True},
            )
            assert r_bg2.status_code == 202

            for _ in range(40):
                summary = client.get("/runs/run-bg-1", headers=hdrs).json()
                if summary["state"] == "COMPLETED":
                    break
                await asyncio.sleep(0.05)
            assert summary["state"] == "COMPLETED"

            stage_db = get_run_stage_db_path("run-bg-1")
            assert stage_db.exists()
            mgr.cleanup_expired_sessions(ttl_seconds=0)
            assert not stage_db.exists()
    finally:
        mgr.close()


@pytest.mark.asyncio
async def test_complete_in_scope_links_and_fast_column_projected_forensics(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Verify Gate 1 returns all 10 in_scope_links and forensics projects ONLY candidate ID cols."""
    monkeypatch.setenv("GTADX_ALLOW_PRIVATE_NETWORK", "true")
    entities: dict[str, EntitySchema] = {}
    for i in range(10):
        fields = [
            FieldSchema(name="Id", field_type=FieldType.STRING, is_primary_key=True),
            FieldSchema(name="Parent_Ref", field_type=FieldType.STRING),
            *[FieldSchema(name=f"WideAttr_{w}", field_type=FieldType.STRING) for w in range(40)],
        ]
        fks = (
            [
                ForeignKeyEdge(
                    source_entity=f"Tbl_{i}",
                    source_field="Parent_Ref",
                    target_entity=f"Tbl_{i - 1}",
                    target_field="Id",
                )
            ]
            if i > 0
            else []
        )
        entities[f"Tbl_{i}"] = EntitySchema(
            name=f"Tbl_{i}", primary_key="Id", fields=fields, foreign_keys=fks
        )

    recorded_col_calls: list[tuple[str, int | None, list[str] | None]] = []

    class _MockWideConn:
        async def discover_schema(self) -> SchemaCatalog:
            return SchemaCatalog(system_name="wide", protocol="openapi3", entities=entities)

        async def inspect_side_effects(self) -> list[Any]:
            return []

        async def read_batches(
            self,
            entity: str,
            *,
            batch_size: int = 1000,
            max_rows: int | None = None,
            columns: list[str] | None = None,
        ):
            recorded_col_calls.append((entity, max_rows, columns))
            yield pa.Table.from_pylist([{"Id": "1", "Parent_Ref": None}])

    mgr = ControlPlaneManager(state_db_path=tmp_path / "state.sqlite")
    mgr.register_injected_connector(
        "wide_src",
        _MockWideConn(),  # type: ignore[arg-type]
        summary=ConnectionSummary(
            conn_id="wide_src", protocol="openapi3", endpoint_url="https://example.com"
        ),
        session_id="sess-links",
    )
    mgr.register_injected_connector(
        "wide_tgt",
        _MockWideConn(),  # type: ignore[arg-type]
        summary=ConnectionSummary(
            conn_id="wide_tgt", protocol="openapi3", endpoint_url="https://example.com"
        ),
        session_id="sess-links",
    )
    try:
        mapping = MappingSpec(
            entities=[
                EntityMapping(
                    source_entity=f"Tbl_{i}",
                    target_entity=f"Tbl_{i}",
                    field_mappings=[FieldMapping(source_field="Id", target_field="Id")],
                )
                for i in range(10)
            ]
        )
        res = await mgr.start_or_resume_run(
            run_id="run-links-10",
            source_conn_id="wide_src",
            target_conn_id="wide_tgt",
            mapping=mapping,
            session_id="sess-links",
        )
        assert res.state == RunState.AWAITING_SCHEMA_APPROVAL
        gate1 = mgr.get_gate_artifact(
            "run-links-10", GateName.SCHEMA_APPROVAL, session_id="sess-links"
        )
        links = gate1["payload"].get("in_scope_links", [])
        assert len(links) == 9
        assert links[0] == {
            "child_entity": "Tbl_1",
            "child_field": "Parent_Ref",
            "parent_entity": "Tbl_0",
            "parent_field": "Id",
        }

        await mgr.run_relationship_forensics("wide_src", session_id="sess-links")
        assert len(recorded_col_calls) == 10
        for _ent, m_rows, cols in recorded_col_calls:
            assert m_rows == 50
            assert cols is not None
            assert "Id" in cols
            assert all(not c.startswith("WideAttr_") for c in cols)
    finally:
        mgr.close()


def test_pdf_run_reference_header_single_line() -> None:
    """Verify Run Reference: run-377dad7186 renders on a single line cleanly in render_pdf()."""
    gen = AuditCertificateGenerator()
    cert = AuditCertificate(
        certificate_id="CERT-M7-001",
        run_id="run-377dad7186",
        generated_at_utc="2026-12-14T12:00:00Z",
        run_state=RunState.COMPLETED,
        source_system="Legacy_Upload.xlsx",
        target_system="Salesforce_Production",
        certificate_sha256="abc123def456",
        wal_entries_total=10,
        wal_compensated_total=0,
        record_status_counts={"SUCCEEDED": 10},
        entity_reports=[],
    )
    pdf_bytes = gen.render_pdf(cert)
    streams = "\n".join(_extract_pdf_text_streams(pdf_bytes))
    # Run Reference label and ID must sit together inside a single ReportLab Tj text operator
    assert "(Run Reference: run-377dad7186)" in streams
