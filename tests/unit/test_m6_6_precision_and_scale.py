"""Milestone 6.6 regression tests covering vetoes, quotePrefix, UTC, forensics & PDF."""

from __future__ import annotations

import asyncio
import base64
import csv
import io
import re
import sqlite3
import zlib
from pathlib import Path
from typing import Any

import openpyxl
import pyarrow as pa
import pytest
from fastapi.testclient import TestClient

from gtadx.api.app import create_control_plane_app
from gtadx.api.manager import ControlPlaneManager
from gtadx.connectors.file_export import FileExportConnector
from gtadx.connectors.sql import SQLConnector
from gtadx.engine.certificate import AuditCertificate, AuditCertificateGenerator
from gtadx.engine.duckdb_config import open_duckdb
from gtadx.engine.events import RunEventType
from gtadx.engine.runner import MigrationRunner
from gtadx.engine.state import StateStore
from gtadx.hitl.gates import RunState
from gtadx.hygiene.dedup import GoldenRecordDeduplicator
from gtadx.schema.ai_mapper import infer_identity_fields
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


def _extract_pdf_stream_text(pdf_bytes: bytes) -> str:
    """Decompress ASCII85+FlateDecode ReportLab PDF content streams cleanly."""
    chunks: list[str] = []
    for match in re.finditer(rb"stream\r?\n(.*?)endstream", pdf_bytes, re.DOTALL):
        raw = match.group(1).strip()
        if raw.endswith(b"~>"):
            raw = raw[:-2]
        decoded = raw
        try:
            decoded = zlib.decompress(base64.a85decode(raw, adobe=False))
        except Exception:
            try:
                decoded = zlib.decompress(raw)
            except zlib.error:
                decoded = raw
        chunks.append(decoded.decode("latin-1", errors="ignore"))
    return "\n".join(chunks)


def test_open_duckdb_pins_utc_timezone() -> None:
    con = open_duckdb()
    try:
        tz = con.execute("SELECT current_setting('TimeZone')").fetchone()[0]
        assert str(tz).upper() == "UTC"
        formatted = con.execute(
            "SELECT strftime(TIMESTAMPTZ '2026-12-13 10:15:00+00', '%Y-%m-%d %H:%M UTC')"
        ).fetchone()[0]
        assert formatted == "2026-12-13 10:15 UTC"
    finally:
        con.close()


def test_dedup_vetoes_external_id_monetary_parent_fk_exact_55_and_opt_in() -> None:
    dedup = GoldenRecordDeduplicator()

    # 1. External ID conflict veto (Opportunity.002 vs Opportunity.624)
    opp_schema = EntitySchema(
        name="Opportunity",
        primary_key="Id",
        external_id_field="External_ID__c",
        fields=[
            FieldSchema(name="Id", field_type=FieldType.STRING, is_primary_key=True),
            FieldSchema(name="Name", field_type=FieldType.STRING),
            FieldSchema(name="AccountId", field_type=FieldType.STRING),
            FieldSchema(name="StageName", field_type=FieldType.STRING),
            FieldSchema(
                name="External_ID__c",
                field_type=FieldType.STRING,
                is_external_id=True,
            ),
            FieldSchema(name="Amount", field_type=FieldType.FLOAT64),
        ],
    )
    opp_ext_tbl = pa.Table.from_pylist(
        [
            {
                "Id": "006A",
                "Name": "Enterprise Deal",
                "AccountId": "001A",
                "StageName": "Closed Won",
                "External_ID__c": "Opportunity.002",
                "Amount": 50000.0,
            },
            {
                "Id": "006B",
                "Name": "Enterprise Deal",
                "AccountId": "001A",
                "StageName": "Closed Won",
                "External_ID__c": "Opportunity.624",
                "Amount": 50000.0,
            },
        ]
    )
    out_ext = dedup.deduplicate(
        entity="Opportunity",
        table=opp_ext_tbl,
        primary_key="Id",
        fuzzy_fields=["Name"],
        entity_schema=opp_schema,
    )
    assert out_ext.proposals == []
    assert out_ext.output_row_count == 2

    # 2. Monetary Amount conflict veto (48860 vs 41860)
    opp_amt_tbl = pa.Table.from_pylist(
        [
            {
                "Id": "006C",
                "Name": "Enterprise Deal",
                "AccountId": "001A",
                "StageName": "Closed Won",
                "External_ID__c": None,
                "Amount": 48860.0,
            },
            {
                "Id": "006D",
                "Name": "Enterprise Deal",
                "AccountId": "001A",
                "StageName": "Closed Won",
                "External_ID__c": None,
                "Amount": 41860.0,
            },
        ]
    )
    out_amt = dedup.deduplicate(
        entity="Opportunity",
        table=opp_amt_tbl,
        primary_key="Id",
        fuzzy_fields=["Name"],
        entity_schema=opp_schema,
    )
    assert out_amt.proposals == []
    assert out_amt.output_row_count == 2

    # 3. Parent FK scoping via infer_identity_fields (non-audit FK only, excluding CreatedById)
    scheme_schema = EntitySchema(
        name="Allocated_Scheme__c",
        primary_key="Id",
        fields=[
            FieldSchema(name="Id", field_type=FieldType.STRING, is_primary_key=True),
            FieldSchema(name="Name", field_type=FieldType.STRING),
            FieldSchema(name="Dealer__c", field_type=FieldType.STRING),
            FieldSchema(name="CreatedById", field_type=FieldType.STRING),
        ],
        foreign_keys=[
            ForeignKeyEdge(
                source_entity="Allocated_Scheme__c",
                source_field="Dealer__c",
                target_entity="Account",
                target_field="Id",
            ),
            ForeignKeyEdge(
                source_entity="Allocated_Scheme__c",
                source_field="CreatedById",
                target_entity="User",
                target_field="Id",
            ),
        ],
    )
    inferred = infer_identity_fields(scheme_schema)
    assert inferred["exact_scope_fields"] == ["Dealer__c"]

    diff_parent_tbl = pa.Table.from_pylist(
        [
            {"Id": "S1", "Name": "Monsoon Bonus", "Dealer__c": "D001", "CreatedById": "U1"},
            {"Id": "S2", "Name": "Monsoon Bonus", "Dealer__c": "D002", "CreatedById": "U2"},
        ]
    )
    out_parent = dedup.deduplicate(
        entity="Allocated_Scheme__c",
        table=diff_parent_tbl,
        primary_key="Id",
        fuzzy_fields=["Name"],
        exact_scope_fields=inferred["exact_scope_fields"],
        entity_schema=scheme_schema,
    )
    assert out_parent.proposals == []
    assert out_parent.output_row_count == 2

    # 4. O(N) exact collapse handles >50 identical records for same parent FK cleanly
    exact_55 = [
        {"Id": f"S{i:03d}", "Name": "Monsoon Bonus", "Dealer__c": "D001", "CreatedById": "U1"}
        for i in range(55)
    ]
    out_55 = dedup.deduplicate(
        entity="Allocated_Scheme__c",
        table=pa.Table.from_pylist(exact_55),
        primary_key="Id",
        fuzzy_fields=["Name"],
        exact_scope_fields=inferred["exact_scope_fields"],
        entity_schema=scheme_schema,
    )
    assert out_55.output_row_count == 1
    assert len(out_55.proposals) == 1
    assert len(out_55.proposals[0].merged_source_ids) == 55
    assert out_55.proposals[0].auto_selected is True
    assert out_55.proposals[0].excluded is False

    # 5. Low-confidence (<0.95) or non-audit conflict defaults auto_selected=False & excluded=True
    fuzzy_conflict_tbl = pa.Table.from_pylist(
        [
            {
                "Id": "S1",
                "Name": "Acme Monsoon Bonus Partner",
                "Dealer__c": "D001",
                "CreatedById": "U1",
            },
            {
                "Id": "S2",
                "Name": "Acme Monsoon Bonus Partners",
                "Dealer__c": "D001",
                "CreatedById": "U1",
            },
        ]
    )
    out_fuzzy = dedup.deduplicate(
        entity="Allocated_Scheme__c",
        table=fuzzy_conflict_tbl,
        primary_key="Id",
        fuzzy_fields=["Name"],
        exact_scope_fields=inferred["exact_scope_fields"],
        entity_schema=scheme_schema,
        threshold=0.80,
    )
    assert len(out_fuzzy.proposals) == 1
    assert out_fuzzy.proposals[0].auto_selected is False
    assert out_fuzzy.proposals[0].excluded is True
    assert out_fuzzy.output_row_count == 2


@pytest.mark.asyncio
async def test_ooxml_xlsx_preserves_phone_and_text_without_visible_quote_and_csv_escapes() -> None:
    src_cat = SchemaCatalog(
        system_name="src",
        protocol="file_upload",
        entities={
            "Contacts": EntitySchema(
                name="Contacts",
                primary_key="Id",
                fields=[
                    FieldSchema(name="Id", field_type=FieldType.STRING, is_primary_key=True),
                    FieldSchema(name="Phone", field_type=FieldType.STRING),
                    FieldSchema(name="Label", field_type=FieldType.STRING),
                    FieldSchema(name="Formula", field_type=FieldType.STRING),
                    FieldSchema(name="Balance", field_type=FieldType.FLOAT64),
                ],
            )
        },
    )
    exp = FileExportConnector(system_name="ooxml_safe", export_format="xlsx")
    try:
        exp.configure_from_source(src_cat)
        batch = pa.Table.from_pylist(
            [
                {
                    "__source_id": "C1",
                    "Id": "C1",
                    "Phone": "+18585550100",
                    "Label": "-Enterprise-",
                    "Formula": '=HYPERLINK("http://evil","Click")',
                    "Balance": -15000.0,
                }
            ]
        )
        res = await exp.write_batch("Contacts", batch, mode="insert", id_field="Id")
        assert res[0].status == "SUCCEEDED"

        xlsx_bytes, _, _ = exp.export_bytes(fmt="xlsx")
        wb = openpyxl.load_workbook(io.BytesIO(xlsx_bytes), data_only=False)
        ws = wb["Contacts"]
        row = list(ws.iter_rows(values_only=False))[1]
        for cell, expected in [
            (row[1], "+18585550100"),
            (row[2], "-Enterprise-"),
            (row[3], '=HYPERLINK("http://evil","Click")'),
        ]:
            assert cell.value == expected
            assert cell.data_type == "s"
            assert cell.number_format == "@"
            assert cell.quotePrefix is True
        assert row[4].value == -15000.0
        assert row[4].data_type == "n"

        csv_bytes, _, _ = exp.export_bytes(fmt="csv")
        csv_row = list(csv.reader(io.StringIO(csv_bytes.decode("utf-8"))))[1]
        assert csv_row[1] == "'+18585550100"
        assert csv_row[2] == "'-Enterprise-"
        assert csv_row[3] == '\'=HYPERLINK("http://evil","Click")'
    finally:
        exp.close()


def test_entities_endpoint_accepts_limit_250_without_422(tmp_path: Path) -> None:
    src_cat = SchemaCatalog(
        system_name="big_org",
        protocol="file_upload",
        entities={
            f"Table_{i:03d}": EntitySchema(
                name=f"Table_{i:03d}",
                primary_key="Id",
                fields=[FieldSchema(name="Id", field_type=FieldType.STRING, is_primary_key=True)],
            )
            for i in range(260)
        },
    )
    exp = FileExportConnector(system_name="big_org", export_format="xlsx")
    exp.configure_from_source(src_cat)

    mgr = ControlPlaneManager(state_db_path=tmp_path / "state.sqlite")
    app = create_control_plane_app(mgr)
    client = TestClient(app)
    hdrs = {"X-GTADX-Session": "sess-260"}
    try:
        mgr._connections["src_260"] = {"conn_id": "src_260", "protocol": "file_export"}
        mgr._export_connectors["src_260"] = exp
        mgr._conn_session["src_260"] = "sess-260"
        mgr._catalog_cache["src_260"] = exp._catalog  # type: ignore[assignment]
        resp = client.get("/connections/src_260/entities?limit=250&offset=0", headers=hdrs)
        assert resp.status_code == 200
        body = resp.json()
        assert body["total"] == 260
        assert len(body["entities"]) == 250
    finally:
        exp.close()
        mgr.close()


@pytest.mark.asyncio
async def test_run_relationship_forensics_bounds_to_20_and_handles_timeout(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    db_path = tmp_path / "forty.sqlite"
    conn = sqlite3.connect(str(db_path))
    for i in range(40):
        conn.execute(f"CREATE TABLE T_{i:02d} (id INTEGER PRIMARY KEY, val TEXT)")
        conn.execute(f"INSERT INTO T_{i:02d} VALUES (1, 'row-{i}')")
    conn.commit()
    conn.close()

    monkeypatch.setenv("GTADX_ALLOW_PRIVATE_NETWORK", "true")
    mgr = ControlPlaneManager(state_db_path=tmp_path / "state.sqlite")
    app = create_control_plane_app(mgr)
    client = TestClient(app)
    hdrs = {"X-GTADX-Session": "sess-f"}
    try:
        reg = client.post(
            "/connections",
            headers=hdrs,
            json={
                "conn_id": "sql_40",
                "protocol": "sql",
                "endpoint_url": f"sqlite:///{db_path}",
                "allow_private_network": True,
            },
        )
        assert reg.status_code == 200

        _props, note, sampled, skipped = await mgr.run_relationship_forensics(
            "sql_40", session_id="sess-f"
        )
        assert sampled <= 10
        assert skipped == []
        assert note is not None and f"Scanned top {sampled} of 40 tables" in note

        async def _slow_sample(*args: Any, **kwargs: Any) -> pa.Table:
            await asyncio.sleep(0.5)
            return pa.Table.from_pylist([{"id": 1}])

        monkeypatch.setattr(mgr, "_sample_entity_table", _slow_sample)
        _props2, note2, sampled2, _ = await mgr.run_relationship_forensics(
            "sql_40", timeout_seconds=0.05, session_id="sess-f"
        )
        assert sampled2 == 0
        assert note2 is not None
    finally:
        mgr.close()


@pytest.mark.asyncio
async def test_pass2_emits_single_summary_event_per_entity(tmp_path: Path) -> None:
    src_db = tmp_path / "src_cycle.sqlite"
    tgt_db = tmp_path / "tgt_cycle.sqlite"

    s_con = sqlite3.connect(str(src_db))
    s_con.executescript(
        """
        CREATE TABLE Dept (dept_id INTEGER PRIMARY KEY, name TEXT, lead_emp_id INTEGER);
        CREATE TABLE Contact (
            contact_id INTEGER PRIMARY KEY,
            full_name TEXT,
            dept_id INTEGER,
            FOREIGN KEY (dept_id) REFERENCES Dept(dept_id)
        );
        """
    )
    for idx in range(1, 16):
        s_con.execute("INSERT INTO Dept VALUES (?, ?, ?)", (idx, f"Dept {idx}", idx))
        s_con.execute("INSERT INTO Contact VALUES (?, ?, ?)", (idx, f"Person {idx}", idx))
    s_con.commit()
    s_con.close()

    t_con = sqlite3.connect(str(tgt_db))
    t_con.executescript(
        """
        CREATE TABLE Dept (
            dept_id INTEGER PRIMARY KEY,
            name TEXT,
            lead_emp_id INTEGER,
            FOREIGN KEY (lead_emp_id) REFERENCES Contact(contact_id)
        );
        CREATE TABLE Contact (
            contact_id INTEGER PRIMARY KEY,
            full_name TEXT,
            dept_id INTEGER,
            FOREIGN KEY (dept_id) REFERENCES Dept(dept_id)
        );
        """
    )
    t_con.commit()
    t_con.close()

    src = SQLConnector(f"sqlite:///{src_db}")
    tgt = SQLConnector(f"sqlite:///{tgt_db}")
    store = StateStore(tmp_path / "runner_state.sqlite")
    runner = MigrationRunner(store)
    mapping = MappingSpec(
        entities=[
            EntityMapping(
                source_entity="Dept",
                target_entity="Dept",
                field_mappings=[
                    FieldMapping(source_field="dept_id", target_field="dept_id"),
                    FieldMapping(source_field="name", target_field="name"),
                    FieldMapping(source_field="lead_emp_id", target_field="lead_emp_id"),
                ],
            ),
            EntityMapping(
                source_entity="Contact",
                target_entity="Contact",
                field_mappings=[
                    FieldMapping(source_field="contact_id", target_field="contact_id"),
                    FieldMapping(source_field="full_name", target_field="full_name"),
                    FieldMapping(source_field="dept_id", target_field="dept_id"),
                ],
            ),
        ]
    )
    try:
        res = await runner.run(source=src, target=tgt, mapping=mapping, auto_approve=True)
        assert res.state == RunState.COMPLETED
        events = store.list_events(res.run_id)
        pass2_events = [e for e in events if e.event_type == RunEventType.PASS2_PATCHED]
        assert len(pass2_events) == 1
        assert pass2_events[0].payload == {"entity": "Contact", "records_patched": 15}
    finally:
        src.close()
        tgt.close()
        store.close()


def test_pdf_uses_winansi_text_wraps_keep_together_and_summarizes_empty_tables() -> None:
    active_entities = [
        {
            "source_entity": "Account",
            "target_entity": "Account",
            "source_total_rows": 12,
            "merged_duplicates_count": 2,
            "quarantined_or_blocked_count": 0,
            "expected_target_rows": 10,
            "actual_target_rows": 10,
            "orphaned_fk_count": 0,
            "passed": True,
        },
        {
            "source_entity": "Contact",
            "target_entity": "Contact",
            "source_total_rows": 25,
            "merged_duplicates_count": 0,
            "quarantined_or_blocked_count": 0,
            "expected_target_rows": 25,
            "actual_target_rows": 25,
            "orphaned_fk_count": 0,
            "passed": True,
        },
    ]
    empty_entities = [
        {
            "source_entity": f"Empty_Table_{i:02d}",
            "target_entity": f"Empty_Table_{i:02d}",
            "source_total_rows": 0,
            "merged_duplicates_count": 0,
            "quarantined_or_blocked_count": 0,
            "expected_target_rows": 0,
            "actual_target_rows": 0,
            "orphaned_fk_count": 0,
            "passed": True,
        }
        for i in range(43)
    ]
    cert = AuditCertificate(
        certificate_id="cert_m66",
        run_id="run_m66",
        generated_at_utc="2026-12-14T05:30:00+00:00",
        run_state=RunState.COMPLETED,
        source_system="Salesforce Prod",
        target_system="Export XLSX",
        record_status_counts={"SUCCEEDED": 35},
        wal_entries_total=35,
        wal_compensated_total=0,
        certificate_sha256="abcdef123456" * 5 + "abcd",
        reconciliation={
            "run_id": "run_m66",
            "created_at_utc": "2026-12-14T05:30:00Z",
            "passed": True,
            "entities": active_entities + empty_entities,
        },
        hitl_decisions=[
            {
                "run_id": "run_m66",
                "gate": "execution_approval",
                "decision": "APPROVED",
                "approver": "operator",
                "decided_at_utc": "2026-12-14T05:29:00+00:00",
                "artifact_hash": "hash1234567890",
            }
        ],
    )
    pdf_bytes = AuditCertificateGenerator().render_pdf(cert)
    assert pdf_bytes.startswith(b"%PDF-1.")
    stream_text = _extract_pdf_stream_text(pdf_bytes)
    assert "(cid:" not in stream_text
    assert "43 additional selected tables contained 0 source records" in stream_text
    assert "Empty_Table_42" not in stream_text
    assert "Account" in stream_text
    assert "Contact" in stream_text
