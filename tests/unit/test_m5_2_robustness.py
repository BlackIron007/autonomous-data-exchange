"""Tests for Milestone 5.2: SQLite URIs, messy files, auto-clean, heal, veto & certificate."""

from __future__ import annotations

import io
import sqlite3
from pathlib import Path

import openpyxl
import pyarrow as pa
import pytest
from fastapi.testclient import TestClient

from gtadx.api.app import create_control_plane_app
from gtadx.api.manager import ControlPlaneManager
from gtadx.connectors.file_upload import FileUploadConnector, FileUploadOptions
from gtadx.engine.certificate import AuditCertificate, AuditCertificateGenerator
from gtadx.engine.reconcile import EntityReconciliation, ReconciliationReport
from gtadx.hitl.gates import GateDecisionType, GateName, HITLDecision, RunState
from gtadx.hygiene.normalize import (
    format_auto_clean_summary,
    is_country_column,
    normalize_country_iso2,
    normalize_flexible_date,
    normalize_numeric_currency,
    standardize_table_for_mapping,
)
from gtadx.schema.ai_mapper import DeterministicMetadataMapper
from gtadx.schema.ir import (
    EntityMapping,
    EntitySchema,
    FieldMapping,
    FieldSchema,
    FieldType,
)
from gtadx.security.ssrf import normalize_sql_uri, validate_sql_uri


def test_cross_os_sqlite_uri_normalization_and_upload_sqlite(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    fake_home = tmp_path / "home_dir"
    (fake_home / "Desktop").mkdir(parents=True)
    tilde_db = fake_home / "Desktop" / "app.db"
    c = sqlite3.connect(str(tilde_db))
    c.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT)")
    c.execute("INSERT INTO items VALUES (1, 'CrossOS')")
    c.commit()
    c.close()

    monkeypatch.setenv("HOME", str(fake_home))
    monkeypatch.setenv("USERPROFILE", str(fake_home))

    # Windows paths & spaces
    assert normalize_sql_uri(r"C:\path\my app.db") == "sqlite:///C:/path/my%20app.db"
    assert normalize_sql_uri("C:/path/file.db") == "sqlite:///C:/path/file.db"
    assert normalize_sql_uri('"sqlite:///C:/path/file.db"') == "sqlite:///C:/path/file.db"

    # macOS / Linux POSIX 4-slash preservation + space URL-encoding
    mac_uri = normalize_sql_uri("/Users/alice/My Data/app.sqlite")
    assert mac_uri == "sqlite:////Users/alice/My%20Data/app.sqlite"
    assert (
        normalize_sql_uri("sqlite:////Users/alice/My Data/app.sqlite")
        == "sqlite:////Users/alice/My%20Data/app.sqlite"
    )

    # ~/ tilde expansion resolves to actual temp home DB cleanly
    validated_tilde = validate_sql_uri("~/Desktop/app.db", must_exist_sqlite=True)
    assert validated_tilde.startswith("sqlite:///")
    assert validated_tilde.endswith("/Desktop/app.db")

    # Non-existent POSIX DB still raises FileNotFoundError
    with pytest.raises(FileNotFoundError):
        validate_sql_uri("/Users/nonexistent_user_xyz/ghost.sqlite", must_exist_sqlite=True)

    # Space-containing SQLite path connects cleanly via API probe & SQLConnector
    space_dir = tmp_path / "My Data Folder"
    space_dir.mkdir()
    space_db = space_dir / "client data.sqlite"
    con = sqlite3.connect(str(space_db))
    con.execute("CREATE TABLE clients (id INTEGER PRIMARY KEY, company TEXT)")
    con.execute("INSERT INTO clients VALUES (1, 'Acme Corp')")
    con.commit()
    con.close()

    mgr = ControlPlaneManager(state_db_path=tmp_path / "cp_crossos.sqlite")
    with TestClient(create_control_plane_app(mgr)) as client:
        # Drag-and-drop SQLite via POST /connections/upload-sqlite
        sqlite_bytes = space_db.read_bytes()
        up = client.post(
            "/connections/upload-sqlite",
            data={"conn_id": "dropped_db", "role": "source"},
            files={"file": ("client data.sqlite", sqlite_bytes, "application/x-sqlite3")},
        )
        assert up.status_code == 200
        up_body = up.json()
        assert up_body["protocol"] == "sql"
        assert up_body["upload_diagnostics"]["sqlite_staged"] is True
        assert up_body["upload_diagnostics"]["entity_count"] == 1

        # Reject invalid non-SQLite spoofed upload cleanly with HTTP 400
        bad = client.post(
            "/connections/upload-sqlite",
            data={"conn_id": "bad_db", "role": "source"},
            files={"file": ("not_db.sqlite", b"not a sqlite header", "application/octet-stream")},
        )
        assert bad.status_code == 400

        # Auto-route .sqlite uploads posted to /connections/upload as well
        up2 = client.post(
            "/connections/upload",
            data={"conn_id": "dropped_db_2"},
            files={"file": ("client_two.db", sqlite_bytes, "application/octet-stream")},
        )
        assert up2.status_code == 200
        assert up2.json()["protocol"] == "sql"
    mgr.close()


@pytest.mark.asyncio
async def test_messy_file_auto_detection_bom_semicolon_and_banner_rows() -> None:
    # UTF-8 BOM + 2 banner rows + semicolon delimiter
    messy_csv = (
        "\ufeffQ4 Client Export - Confidential\n"
        "Generated on 2026-12-08\n"
        "CLIENT_ID;COMPANY;COUNTRY;BUDGET\n"
        "00101;Acme GmbH;India;1.250,50 €\n"
        "00102;Beta Ltd;Bharat;₹75,000.50\n"
    ).encode("utf-8")

    conn = FileUploadConnector(filename="sap_export.csv", payload=messy_csv)
    try:
        cat = await conn.discover_schema()
        diag = conn.diagnostics()
        assert diag["detected_header_row"] == 3
        assert diag["detected_delimiter"] == ";"
        assert diag["detected_encoding"] in {"utf-8-sig", "utf-8"}

        ent = cat.entities["sap_export"]
        assert [f.name for f in ent.fields] == ["CLIENT_ID", "COMPANY", "COUNTRY", "BUDGET"]
        assert ent.get_field("CLIENT_ID") is not None
        assert ent.get_field("CLIENT_ID").field_type == FieldType.STRING
    finally:
        conn.close()

    # Windows-1252 / Latin-1 CSV with pipe delimiter & leading blank lines
    win1252_csv = (
        "\n"
        "Monthly Summary\n"
        "ID|CITY|AMOUNT\n"
        "1|München|450\n"
    ).encode("cp1252")
    conn2 = FileUploadConnector(filename="euro.txt", payload=win1252_csv)
    try:
        diag2 = conn2.diagnostics()
        assert diag2["detected_delimiter"] == "|"
        assert diag2["detected_header_row"] == 3
        rows2: list[dict] = []
        async for b in conn2.read_batches("euro"):
            rows2.extend(b.to_pylist())
        assert rows2[0]["CITY"] == "München"
    finally:
        conn2.close()

    # Messy Excel workbook with banner in rows 1-2 & real headers on row 3, default options
    wb = openpyxl.Workbook()
    ws = wb.active
    assert ws is not None
    ws.title = "Clients"
    ws.append(["Q4 Client Export - Confidential"])
    ws.append([None])
    ws.append(["id", "company_name", "country"])
    ws.append([1, "Jordan", "Bharat"])
    buf = io.BytesIO()
    wb.save(buf)

    conn_xls = FileUploadConnector(
        filename="messy.xlsx",
        payload=buf.getvalue(),
        options=FileUploadOptions(),
    )
    try:
        assert conn_xls.diagnostics()["detected_header_row"] == 3
        assert [f.name for f in (await conn_xls.discover_schema()).entities["Clients"].fields] == [
            "id",
            "company_name",
            "country",
        ]
    finally:
        conn_xls.close()


def test_autonomous_currency_country_and_date_standardization() -> None:
    assert normalize_numeric_currency("₹75,000.50") == (75000.5, True)
    assert normalize_numeric_currency("1.250,50 €") == (1250.5, True)
    assert normalize_numeric_currency("$1,200", target_is_int=True) == (1200, True)

    assert normalize_country_iso2("Bharat") == "IN"
    assert normalize_country_iso2("United States") == "US"
    assert normalize_country_iso2("UK") == "GB"
    assert is_country_column("company_name") is False
    assert is_country_column("billing_country") is True

    assert normalize_flexible_date("14/05/1990", day_first=True) == ("1990-05-14", True)
    assert normalize_flexible_date("05-14-1990", day_first=False) == ("1990-05-14", True)
    assert normalize_flexible_date("2026/02/01", day_first=True) == ("2026-02-01", True)

    tbl = pa.table(
        {
            "id": ["1", "2"],
            "contact_name": ["Jordan", "Georgia"],
            "country": ["Bharat", "UK"],
            "budget": ["₹75,000.50", "$1,250.00"],
            "signup_date": ["14/05/1990", "01/06/2020"],
        }
    )
    tgt_schema = EntitySchema(
        name="Accounts",
        primary_key="id",
        fields=[
            FieldSchema(name="id", field_type=FieldType.STRING, is_primary_key=True),
            FieldSchema(name="contact_name", field_type=FieldType.STRING),
            FieldSchema(name="country", field_type=FieldType.STRING),
            FieldSchema(name="budget", field_type=FieldType.FLOAT64),
            FieldSchema(name="signup_date", field_type=FieldType.DATE),
        ],
    )
    emap = EntityMapping(
        source_entity="Accounts",
        target_entity="Accounts",
        field_mappings=[
            FieldMapping(source_field=c, target_field=c, mapping_kind="direct")
            for c in ["id", "contact_name", "country", "budget", "signup_date"]
        ],
    )
    standardized, counts = standardize_table_for_mapping(
        tbl, mapping=emap, target_schema=tgt_schema
    )
    py_rows = standardized.to_pylist()
    # Non-country person names ("Jordan", "Georgia") must NEVER be converted to JO/GE!
    assert [r["contact_name"] for r in py_rows] == ["Jordan", "Georgia"]
    assert [r["country"] for r in py_rows] == ["IN", "GB"]
    assert [r["budget"] for r in py_rows] == [75000.5, 1250.0]
    assert [r["signup_date"] for r in py_rows] == ["1990-05-14", "2020-06-01"]
    assert counts["country_standardized"] == 2
    assert counts["numeric_cleaned"] == 2
    assert counts["dates_standardized"] == 2

    summary = format_auto_clean_summary(counts, duplicate_groups=1)
    assert "Standardized 2 country values" in summary
    assert "cleaned 2 currency/numeric values" in summary
    assert "aligned 2 date values" in summary
    assert "proposed merging 1 duplicate group" in summary

    # Also verify string-typed CSV mirror columns (e.g. mixed currency/plain numbers & mixed dates)
    from gtadx.engine.transform import _mask_pii_fields

    str_tgt_schema = EntitySchema(
        name="Clients",
        primary_key="id",
        fields=[
            FieldSchema(name="id", field_type=FieldType.STRING, is_primary_key=True),
            FieldSchema(name="country", field_type=FieldType.STRING),
            FieldSchema(name="budget", field_type=FieldType.STRING),
            FieldSchema(name="onboard_date", field_type=FieldType.STRING),
        ],
    )
    str_emap = EntityMapping(
        source_entity="Clients",
        target_entity="Clients",
        field_mappings=[
            FieldMapping(source_field=c, target_field=c, mapping_kind="direct")
            for c in ["id", "country", "budget", "onboard_date"]
        ],
    )
    mixed_tbl = pa.table(
        {
            "id": ["C1", "C2", "C3"],
            "country": ["Bharat", "United States", "UK"],
            "budget": ["₹75,000.50", "50000", "$120,000.00"],
            "onboard_date": ["14/05/1990", "14-05-1990", "2024-03-01"],
        }
    )
    std_str, cnt_str = standardize_table_for_mapping(
        mixed_tbl, mapping=str_emap, target_schema=str_tgt_schema
    )
    str_rows = std_str.to_pylist()
    assert [r["country"] for r in str_rows] == ["IN", "US", "GB"]
    assert [r["budget"] for r in str_rows] == [75000.5, 50000.0, 120000.0]
    assert [r["onboard_date"] for r in str_rows] == ["1990-05-14", "1990-05-14", "2024-03-01"]
    assert cnt_str == {"country_standardized": 3, "numeric_cleaned": 2, "dates_standardized": 2}
    # Date-shaped values & float amounts must NOT be misclassified as phone numbers by PII masker
    masked_src = _mask_pii_fields(
        {
            "onboard_date": "14-05-1990",
            "budget": 120000.0,
            "alt_budget": "45250.25",
            "phone": "+1-555-010-8800",
        }
    )
    assert masked_src["onboard_date"] == "14-05-1990"
    assert masked_src["budget"] == 120000.0
    assert masked_src["alt_budget"] == "45250.25"
    assert masked_src["phone"] == "***-***-8800"


@pytest.mark.asyncio
async def test_broader_deterministic_self_healer_five_patterns() -> None:
    mapper = DeterministicMetadataMapper()
    schema = EntitySchema(
        name="Accounts",
        primary_key="id",
        fields=[
            FieldSchema(name="id", field_type=FieldType.STRING, is_primary_key=True),
            FieldSchema(name="budget", field_type=FieldType.FLOAT64),
            FieldSchema(
                name="industry",
                field_type=FieldType.STRING,
                picklist_values=["Technology", "Healthcare", "Financial Services"],
            ),
            FieldSchema(name="short_code", field_type=FieldType.STRING, max_length=6),
            FieldSchema(name="owner_name", field_type=FieldType.STRING, nullable=False),
        ],
    )

    # 1. Negative CHECK constraint
    r1 = await mapper.propose_repair_rule(
        entity_schema=schema,
        error_signature="CHECK constraint failed: budget >= 0",
        redacted_samples=[{"id": "1", "budget": -450.0}],
    )
    assert r1 and r1["repair_sql"] == 'ABS("budget")'

    # 2. Restricted picklist mismatch -> fuzzy matches 'Tech' -> 'Technology'
    r2 = await mapper.propose_repair_rule(
        entity_schema=schema,
        error_signature="Restricted picklist value invalid for industry",
        redacted_samples=[{"id": "2", "industry": "Tech"}],
    )
    assert r2 and r2["target_field"] == "industry"
    assert "'Technology'" in r2["repair_sql"]

    # 3. String truncation
    r3 = await mapper.propose_repair_rule(
        entity_schema=schema,
        error_signature="STRING_DATA_RIGHT_TRUNCATION value too long for short_code (max length 6)",
        redacted_samples=[{"id": "3", "short_code": "OVERLENGTH_CODE"}],
    )
    assert r3 and r3["repair_sql"] == 'SUBSTR(TRIM(CAST("short_code" AS VARCHAR)), 1, 6)'

    # 4. Dirty currency numeric string
    r4 = await mapper.propose_repair_rule(
        entity_schema=schema,
        error_signature="invalid input syntax for type numeric",
        redacted_samples=[{"id": "4", "budget": "$1,500.75"}],
    )
    assert r4 and r4["target_field"] == "budget" and "REGEXP_REPLACE" in r4["repair_sql"]

    # 5. Missing NOT NULL required value
    r5 = await mapper.propose_repair_rule(
        entity_schema=schema,
        error_signature="NOT NULL constraint failed: Accounts.owner_name",
        redacted_samples=[{"id": "5", "owner_name": None}],
    )
    assert r5 and r5["target_field"] == "owner_name" and r5["repair_sql"].startswith("COALESCE(")


def test_hitl_merge_veto_end_to_end(tmp_path: Path) -> None:
    src_db = tmp_path / "veto_src.sqlite"
    tgt_db = tmp_path / "veto_tgt.sqlite"
    c1 = sqlite3.connect(str(src_db))
    c1.execute("CREATE TABLE Clients (id TEXT PRIMARY KEY, company TEXT, email TEXT)")
    c1.execute("INSERT INTO Clients VALUES ('1', 'Acme Corp.', 'ops@acme.com')")
    c1.execute("INSERT INTO Clients VALUES ('2', 'ACME Corporation', 'ops@acme.com')")
    c1.commit()
    c1.close()

    c2 = sqlite3.connect(str(tgt_db))
    c2.execute("CREATE TABLE Clients (id TEXT PRIMARY KEY, company TEXT, email TEXT)")
    c2.commit()
    c2.close()

    mgr = ControlPlaneManager(state_db_path=tmp_path / "veto_state.sqlite")
    with TestClient(create_control_plane_app(mgr)) as client:
        client.post(
            "/connections",
            json={"conn_id": "s", "role": "source", "protocol": "sql", "endpoint_url": str(src_db)},
        )
        client.post(
            "/connections",
            json={"conn_id": "t", "role": "target", "protocol": "sql", "endpoint_url": str(tgt_db)},
        )
        comp = client.post(
            "/mappings/compile",
            json={
                "source_conn_id": "s",
                "source_entity": "Clients",
                "target_conn_id": "t",
                "target_entity": "Clients",
            },
        ).json()
        run = client.post(
            "/runs",
            json={
                "run_id": "run-veto-1",
                "source_conn_id": "s",
                "target_conn_id": "t",
                "mapping": comp["mapping_spec"],
            },
        ).json()
        client.post(
            "/runs/run-veto-1/approve",
            json={
                "gate": "schema_approval",
                "approver": "op",
                "expected_artifact_hash": run["paused_artifact_hash"],
            },
        )
        res2 = client.post("/runs/run-veto-1/resume", json={"auto_approve": False}).json()
        assert res2["state"] == "AWAITING_HYGIENE_APPROVAL"
        props = res2["merge_proposals"]
        assert len(props) == 1
        cluster_id = props[0]["cluster_id"]
        assert cluster_id == "Clients:1"

        # Veto the merge via PUT /runs/{run_id}/merge-vetoes
        veto = client.put(
            "/runs/run-veto-1/merge-vetoes",
            json={"excluded_cluster_ids": [cluster_id]},
        )
        assert veto.status_code == 200
        vbody = veto.json()
        assert vbody["merged_duplicates"]["Clients"] == 0
        assert vbody["proposals"][0]["excluded"] is True
        g2_hash = vbody["gate2_artifact_hash"]

        # Approve Gate 2 & Gate 3 and verify BOTH rows stay separate in destination!
        client.post(
            "/runs/run-veto-1/approve",
            json={"gate": "hygiene_approval", "approver": "op", "expected_artifact_hash": g2_hash},
        )
        res3 = client.post("/runs/run-veto-1/resume", json={"auto_approve": False}).json()
        client.post(
            "/runs/run-veto-1/approve",
            json={
                "gate": "execution_approval",
                "approver": "op",
                "expected_artifact_hash": res3["paused_artifact_hash"],
            },
        )
        fin = client.post("/runs/run-veto-1/resume", json={"auto_approve": False}).json()
        assert fin["state"] == "COMPLETED"
        assert fin["reconciliation"]["entities"][0]["actual_target_rows"] == 2
        assert fin["reconciliation"]["entities"][0]["merged_duplicates_count"] == 0
    mgr.close()


def test_boardroom_html_audit_certificate_xss_and_branding() -> None:
    cert = AuditCertificate(
        certificate_id="cert-exec-1",
        run_id="run-<script>alert(1)</script>",
        generated_at_utc="2026-12-08T07:00:00Z",
        run_state=RunState.COMPLETED,
        source_system="ERP <Prod>",
        target_system="Salesforce",
        reconciliation=ReconciliationReport(
            run_id="run-safe",
            created_at_utc="2026-12-08T07:00:00Z",
            passed=True,
            entities=[
                EntityReconciliation(
                    source_entity="Accounts",
                    target_entity="Accounts",
                    source_total_rows=10,
                    merged_duplicates_count=1,
                    quarantined_or_blocked_count=0,
                    expected_target_rows=9,
                    actual_target_rows=9,
                    orphaned_fk_count=0,
                    passed=True,
                )
            ],
        ),
        hitl_decisions=[
            HITLDecision(
                run_id="run-safe",
                gate=GateName.SCHEMA_APPROVAL,
                decision=GateDecisionType.APPROVED,
                approver="steward@gt",
                artifact_hash="0123456789abcdef0123456789abcdef",
                decided_at_utc="2026-12-08T07:00:00Z",
            )
        ],
        record_status_counts={"SUCCEEDED": 9},
        wal_entries_total=9,
        wal_compensated_total=0,
        certificate_sha256="abcdef0123456789",
    )
    html_out = AuditCertificateGenerator().render_html(cert)
    assert "Grant Thornton Bharat LLP" in html_out
    assert "#2b144d" in html_out
    assert "#00a4b3" in html_out
    assert "@media print" in html_out
    assert "<script>" not in html_out
    assert "&lt;script&gt;alert(1)&lt;/script&gt;" in html_out
