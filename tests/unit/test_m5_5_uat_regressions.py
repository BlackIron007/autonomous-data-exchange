"""Milestone 5.5 UAT & Chaos Gauntlet regression tests."""

from __future__ import annotations

import csv
import io
from pathlib import Path

import httpx
import openpyxl
import pytest
from fastapi.testclient import TestClient

from gtadx.api.app import create_control_plane_app
from gtadx.api.manager import ControlPlaneManager
from gtadx.connectors.file_export import sanitize_formula_cell
from gtadx.engine.certificate import AuditCertificate, AuditCertificateGenerator
from gtadx.engine.reconcile import EntityReconciliation, ReconciliationReport
from gtadx.engine.transform import build_field_projection_sql
from gtadx.hitl.gates import RunState
from gtadx.schema.ai_mapper import AIMetadataCompiler
from gtadx.schema.ir import FieldMapping
from gtadx.schema.llm_provider import LLMConfig, UniversalLLMClient


def _build_enterprise_messy_xlsx() -> bytes:
    wb = openpyxl.Workbook()
    ws1 = wb.active
    ws1.title = "Departments"
    ws1.append(["Grant Thornton Client Export"])
    ws1.append(["Confidential Migration Extract"])
    ws1.append([])
    ws1.append(["Dept Code", "Department Name", "Annual Budget"])
    ws1.append(["0010", "Advisory & Risk", "₹-15,000"])
    ws1.append(["0020", "Tax Consulting", "($2,500.00)"])
    ws1.append(["0030", '=HYPERLINK("http://evil.com","Click")', "$12,500.00"])
    ws1["B7"].data_type = "s"
    ws1.append([])

    ws2 = wb.create_sheet("Clients")
    ws2.append(
        [
            "Client ID",
            "Client Name",
            "Dept Code",
            "Email",
            "Phone",
            "Country",
            "Contract Value",
            "Onboard Date",
            "Aadhar",
            "PAN",
            "IBAN",
        ]
    )
    ws2.append(
        [
            "C-101",
            "Northwind Advisory India Pvt. Ltd.",
            "0010",
            "contact@northwind.in",
            "+91 98100 12345",
            "Bharat",
            "1.234,56 €",
            "14-May-1990",
            "1234 5678 9012",
            "ABCDE1234F",
            "DE89370400440532013000",
        ]
    )
    ws2.append(
        [
            "C-102",
            "Advisory Northwind",
            "0010",
            "contact@northwind.in",
            "9810012345",
            "Deutschland",
            "2.500,00 €",
            "2024/03/01",
            "1234 5678 9012",
            "ABCDE1234F",
            "DE89370400440532013000",
        ]
    )
    ws2.append(
        [
            "C-103",
            "Global Tech Services",
            "0020",
            "info@globaltech.com",
            "+49 30 1234567",
            "Deutschland",
            "1.234,56 €",
            "2024/03/01",
            "9876 5432 1098",
            "FGHIJ5678K",
            "GB29NWBK60161331926819",
        ]
    )
    ws2.append(
        [
            "C-104",
            "Global Food Services",
            "0030",
            "hello@globalfood.com",
            "+91 22 40001111",
            "Bharat",
            "950,00 €",
            "14-May-1990",
            "5555 6666 7777",
            "KLMNO9012L",
            "FR1420041010050500013M02606",
        ]
    )

    ws3 = wb.create_sheet("Empty_Notes")
    ws3.append(["Note ID", "Summary", "Owner"])
    buf = io.BytesIO()
    wb.save(buf)
    return buf.getvalue()


def test_corrupt_xlsx_and_empty_csv_return_400_without_temp_leak(tmp_path: Path) -> None:
    mgr = ControlPlaneManager(state_db_path=tmp_path / "state.sqlite")
    app = create_control_plane_app(mgr)
    client = TestClient(app)
    hdrs = {"X-GTADX-Session": "sess-corrupt"}
    try:
        r_fake = client.post(
            "/connections/upload",
            headers=hdrs,
            files={"file": ("fake.xlsx", b"Not a zip excel payload\n", "application/octet-stream")},
            data={"conn_id": "bad_xlsx"},
        )
        assert r_fake.status_code == 400
        detail = r_fake.json()["detail"]
        assert "valid Excel workbook" in detail
        assert str(tmp_path) not in detail

        r_empty = client.post(
            "/connections/upload",
            headers=hdrs,
            files={"file": ("empty.csv", b"", "text/csv")},
            data={"conn_id": "bad_csv"},
        )
        assert r_empty.status_code == 400
        assert "empty.csv" in r_empty.json()["detail"]
    finally:
        mgr.close()


def test_enterprise_messy_xlsx_fk_hygiene_pii_and_export_integrity(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GTADX_LLM_PROVIDER", "deterministic")
    mgr = ControlPlaneManager(state_db_path=tmp_path / "state.sqlite")
    app = create_control_plane_app(mgr)
    client = TestClient(app)
    hdrs = {"X-GTADX-Session": "sess-messy"}
    try:
        xlsx_bytes = _build_enterprise_messy_xlsx()
        up = client.post(
            "/connections/upload",
            headers=hdrs,
            files={
                "file": (
                    "enterprise_messy.xlsx",
                    xlsx_bytes,
                    "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                )
            },
            data={"conn_id": "src_messy", "role": "source", "auto_detect_header": "true"},
        )
        assert up.status_code == 200
        diag = up.json()["upload_diagnostics"]
        assert diag["detected_header_row"] == 4
        assert diag["sheets"]["Departments"]["primary_key"] == "Dept Code"
        assert diag["sheets"]["Clients"]["primary_key"] == "Client ID"
        assert diag["sheets"]["Empty_Notes"]["row_count"] == 0

        # Cross-sheet FK detected automatically AND via forensics without __row_id noise
        clients_detail = client.get("/connections/src_messy/entities/Clients", headers=hdrs).json()[
            "entity"
        ]
        assert any(
            fk["source_field"] == "Dept Code"
            and fk["target_entity"] == "Departments"
            and fk["target_field"] == "Dept Code"
            for fk in clients_detail["foreign_keys"]
        )
        forensics = client.post("/connections/src_messy/forensics", headers=hdrs).json()
        assert all(
            p["source_col"] != "__row_id" and p["target_col"] != "__row_id"
            for p in forensics["proposals"]
        )

        # Register file_export destination
        client.post(
            "/connections",
            headers=hdrs,
            json={
                "conn_id": "tgt_messy",
                "protocol": "file_export",
                "endpoint_url": "export://cleaned.xlsx",
                "export_format": "xlsx",
                "target_mirror_conn_id": "src_messy",
            },
        ).raise_for_status()

        # Compile & execute Departments + Clients (leaving Empty_Notes unselected)
        entities_spec = []
        for name in ["Departments", "Clients"]:
            comp = client.post(
                "/mappings/compile",
                headers=hdrs,
                json={
                    "source_conn_id": "src_messy",
                    "source_entity": name,
                    "target_conn_id": "tgt_messy",
                    "target_entity": name,
                },
            ).json()
            entities_spec.extend(comp["mapping_spec"]["entities"])

        run = client.post(
            "/runs",
            headers=hdrs,
            json={
                "source_conn_id": "src_messy",
                "target_conn_id": "tgt_messy",
                "mapping": {"entities": entities_spec},
                "auto_approve": False,
            },
        ).json()
        rid = run["run_id"]

        g1 = client.get(f"/runs/{rid}/gates/schema_approval", headers=hdrs).json()
        client.post(
            f"/runs/{rid}/approve",
            headers=hdrs,
            json={
                "gate": "schema_approval",
                "approver": "uat",
                "expected_artifact_hash": g1["artifact_hash"],
            },
        ).raise_for_status()
        client.post(f"/runs/{rid}/resume", headers=hdrs, json={"auto_approve": False})

        g2 = client.get(f"/runs/{rid}/gates/hygiene_approval", headers=hdrs).json()
        props = g2["payload"]["proposals"]
        assert len(props) == 1
        assert props[0]["entity"] == "Clients"
        # Conflicting Country / Contract Value / Date -> defaults to human-review opt-in
        assert props[0]["auto_selected"] is False
        assert props[0]["excluded"] is True
        # PII must be masked in Gate 2 comparison cards
        assert props[0]["golden_record"]["Email"] == "c***@northwind.in"
        assert props[0]["golden_record"]["Aadhar"] == "***9012"
        assert props[0]["golden_record"]["PAN"] == "***234F"
        assert props[0]["golden_record"]["IBAN"] == "***3000"
        # Country Deutschland -> DE, Bharat -> IN
        countries_seen = {r["Country"] for r in props[0]["before_records"]}
        assert countries_seen == {"IN", "DE"}

        # Operator explicitly opts into merging C-101 + C-102 in Step 3
        client.put(
            f"/runs/{rid}/merge-vetoes",
            headers=hdrs,
            json={"excluded_cluster_ids": []},
        ).raise_for_status()
        g2 = client.get(f"/runs/{rid}/gates/hygiene_approval", headers=hdrs).json()

        client.post(
            f"/runs/{rid}/approve",
            headers=hdrs,
            json={
                "gate": "hygiene_approval",
                "approver": "uat",
                "expected_artifact_hash": g2["artifact_hash"],
            },
        ).raise_for_status()
        client.post(f"/runs/{rid}/resume", headers=hdrs, json={"auto_approve": False})

        g3 = client.get(f"/runs/{rid}/gates/execution_approval", headers=hdrs).json()
        client.post(
            f"/runs/{rid}/approve",
            headers=hdrs,
            json={
                "gate": "execution_approval",
                "approver": "uat",
                "expected_artifact_hash": g3["artifact_hash"],
            },
        ).raise_for_status()
        final = client.post(
            f"/runs/{rid}/resume", headers=hdrs, json={"auto_approve": False}
        ).json()
        assert final["state"] == "COMPLETED"
        assert final["reconciliation"]["passed"] is True
        assert final["succeeded_count"] == 6

        # Export XLSX & CSV verification
        xlsx_out = client.get("/connections/tgt_messy/export?format=xlsx", headers=hdrs).content
        wb = openpyxl.load_workbook(io.BytesIO(xlsx_out), data_only=False)
        assert wb.sheetnames == ["Departments", "Clients"]

        dept_rows = list(wb["Departments"].iter_rows(values_only=False))
        assert len(dept_rows) == 4  # header + 3 rows
        assert dept_rows[1][0].value == "0010"
        assert dept_rows[1][0].data_type == "s"
        assert dept_rows[1][2].value == -15000.0
        assert dept_rows[1][2].data_type == "n"
        assert dept_rows[2][2].value == -2500.0
        assert dept_rows[2][2].data_type == "n"
        assert dept_rows[3][1].value == '=HYPERLINK("http://evil.com","Click")'
        assert dept_rows[3][1].data_type == "s"
        assert dept_rows[3][1].number_format == "@"
        assert dept_rows[3][1].quotePrefix is True

        client_rows = list(wb["Clients"].iter_rows(values_only=True))
        assert len(client_rows) == 4  # header + 3 rows (1 merged golden + 2 distinct Global firms)
        countries = {r[5] for r in client_rows[1:]}
        assert countries == {"IN", "DE"}

        csv_dept = client.get(
            "/connections/tgt_messy/export?format=csv&entity=Departments", headers=hdrs
        ).text
        parsed_csv = list(csv.reader(io.StringIO(csv_dept)))
        assert parsed_csv[1][0] == "0010"
        assert parsed_csv[1][2] == "-15000.0"
        assert parsed_csv[2][2] == "-2500.0"
        assert parsed_csv[3][1] == '\'=HYPERLINK("http://evil.com","Click")'
    finally:
        mgr.close()


def test_add_source_field_executes_without_binder_error_and_resets_on_reupload(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GTADX_LLM_PROVIDER", "deterministic")
    mgr = ControlPlaneManager(state_db_path=tmp_path / "state.sqlite")
    app = create_control_plane_app(mgr)
    client = TestClient(app)
    hdrs = {"X-GTADX-Session": "sess-src-field"}
    try:
        csv_a = b"Client ID,Client Name\nC1,Acme\nC2,Globex\n"
        client.post(
            "/connections/upload",
            headers=hdrs,
            files={"file": ("clients.csv", csv_a, "text/csv")},
            data={"conn_id": "src_f"},
        ).raise_for_status()
        client.post(
            "/connections",
            headers=hdrs,
            json={
                "conn_id": "tgt_f",
                "protocol": "file_export",
                "endpoint_url": "export://out.xlsx",
                "export_format": "xlsx",
                "target_mirror_conn_id": "src_f",
            },
        ).raise_for_status()

        # Add custom source field AND custom target field, then map Source_Note -> Target_Note
        client.post(
            "/connections/src_f/entities/clients/fields",
            headers=hdrs,
            json={"name": "Source_Note", "field_type": "string", "default_value": "N/A"},
        ).raise_for_status()
        client.post(
            "/connections/tgt_f/entities/clients/fields",
            headers=hdrs,
            json={"name": "Target_Note", "field_type": "string"},
        ).raise_for_status()

        comp = client.post(
            "/mappings/compile",
            headers=hdrs,
            json={
                "source_conn_id": "src_f",
                "source_entity": "clients",
                "target_conn_id": "tgt_f",
                "target_entity": "clients",
            },
        ).json()
        mapping_spec = comp["mapping_spec"]
        existing_fms = [
            fm
            for fm in mapping_spec["entities"][0]["field_mappings"]
            if fm["target_field"] != "Target_Note"
        ]
        existing_fms.append(
            {
                "source_field": "Source_Note",
                "source_fields": ["Source_Note"],
                "target_field": "Target_Note",
                "mapping_kind": "direct",
            }
        )
        mapping_spec["entities"][0]["field_mappings"] = existing_fms
        run = client.post(
            "/runs",
            headers=hdrs,
            json={
                "source_conn_id": "src_f",
                "target_conn_id": "tgt_f",
                "mapping": mapping_spec,
                "auto_approve": True,
            },
        )
        assert run.status_code == 200, run.text
        assert run.json()["state"] == "COMPLETED"

        # Re-uploading on the same conn_id clears Source_Note overlay cleanly
        client.post(
            "/connections/upload",
            headers=hdrs,
            files={"file": ("other.csv", b"Code,Label\nA,One\n", "text/csv")},
            data={"conn_id": "src_f"},
        ).raise_for_status()
        detail = client.get("/connections/src_f/entities/other", headers=hdrs).json()["entity"]
        assert all(f["name"] != "Source_Note" for f in detail["fields"])
    finally:
        mgr.close()


def test_ai_row_id_omission_and_upstream_provider_error_returns_502(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("OPENAI_API_KEY", "sk-test-fake")

    async def _mock_handler(request: httpx.Request) -> httpx.Response:
        if "chat/completions" in str(request.url):
            # First test: compile_mapping with __row_id proposal from LLM
            if b"schema mapper" in request.content:
                return httpx.Response(
                    200,
                    json={
                        "choices": [
                            {
                                "message": {
                                    "content": (
                                        '{"entities":[{"source_entity":"items",'
                                        '"target_entity":"items","fields":['
                                        '{"source_field":"__row_id","target_field":"__row_id",'
                                        '"confidence":0.95,"rationale":"pk"},'
                                        '{"source_field":"title","target_field":"title",'
                                        '"confidence":0.99,"rationale":"exact"}'
                                        "]}]}"
                                    )
                                }
                            }
                        ]
                    },
                )
            # Second test: simulate retired model 404 from upstream LLM
            return httpx.Response(404, json={"error": {"message": "Model not found"}})
        return httpx.Response(404)

    llm = UniversalLLMClient(
        config=LLMConfig(
            provider="openai",
            base_url="https://api.openai.com/v1",
            model="gpt-4o-mini",
            secret_ref="env://OPENAI_API_KEY",
        ),
        inner_transport=httpx.MockTransport(_mock_handler),
    )
    mgr = ControlPlaneManager(
        state_db_path=tmp_path / "state.sqlite",
        compiler=AIMetadataCompiler(llm_client=llm),
    )
    app = create_control_plane_app(mgr)
    client = TestClient(app)
    hdrs = {"X-GTADX-Session": "sess-ai-edge"}
    try:
        client.post(
            "/connections/upload",
            headers=hdrs,
            files={"file": ("items.csv", b"title\nAlpha\nBeta\n", "text/csv")},
            data={"conn_id": "src_ai"},
        ).raise_for_status()
        client.post(
            "/connections",
            headers=hdrs,
            json={
                "conn_id": "tgt_ai",
                "protocol": "file_export",
                "endpoint_url": "export://items.xlsx",
                "export_format": "xlsx",
                "target_mirror_conn_id": "src_ai",
            },
        ).raise_for_status()

        # __row_id proposed by LLM is cleanly omitted (no 400 Hallucinated target field error)
        comp = client.post(
            "/mappings/compile",
            headers=hdrs,
            json={
                "source_conn_id": "src_ai",
                "source_entity": "items",
                "target_conn_id": "tgt_ai",
                "target_entity": "items",
            },
        )
        assert comp.status_code == 200
        mapped_targets = [
            fm["target_field"]
            for fm in comp.json()["mapping_spec"]["entities"][0]["field_mappings"]
        ]
        assert mapped_targets == ["title"]

        # Upstream LLM 404 maps to clean HTTP 502 (never 500)
        rule_prev = client.post(
            "/rules/compile-preview",
            headers=hdrs,
            json={"source_conn_id": "src_ai", "entity": "items", "rule_text": "Exclude Alpha"},
        )
        assert rule_prev.status_code == 502
        assert rule_prev.json()["code"] == "AI_PROVIDER_ERROR"
    finally:
        mgr.close()


def test_certificate_paused_undone_badges_and_split_sql_and_sanitize() -> None:
    assert sanitize_formula_cell("-15000.0") == "-15000.0"
    assert sanitize_formula_cell("-1+1") == "'-1+1"

    fm_split = FieldMapping(
        source_field="Client Name",
        target_field="Second_Part",
        mapping_kind="split",
        split_delimiter="|",
        split_index=2,
    )
    sql = build_field_projection_sql(fm_split)
    assert "SPLIT_PART(CAST(\"Client Name\" AS VARCHAR), '|', 2)" in sql

    paused_cert = AuditCertificate(
        certificate_id="cert-1",
        run_id="run-1",
        generated_at_utc="2026-12-09T00:00:00Z",
        run_state=RunState.QUARANTINE_REVIEW,
        source_system="gauntlet4_source.sqlite",
        target_system="gauntlet4_target.sqlite",
        reconciliation=ReconciliationReport(
            run_id="run-1",
            created_at_utc="2026-12-09T00:00:00Z",
            passed=True,
            entities=[
                EntityReconciliation(
                    source_entity="Account",
                    target_entity="Account",
                    source_total_rows=2,
                    merged_duplicates_count=0,
                    quarantined_or_blocked_count=1,
                    expected_target_rows=1,
                    actual_target_rows=1,
                    orphaned_fk_count=0,
                    passed=True,
                )
            ],
        ),
        record_status_counts={"SUCCEEDED": 2, "QUARANTINED": 1, "BLOCKED_ON_PARENT": 1},
        certificate_sha256="deadbeef" * 8,
    )
    html_paused = AuditCertificateGenerator().render_html(paused_cert)
    assert "Paused" in html_paused
    assert "Verified — 100% Match" not in html_paused
    assert "SHA-256" not in html_paused
    assert "Verification Seal:" in html_paused

    undone_cert = paused_cert.model_copy(update={"run_state": RunState.ROLLED_BACK})
    html_undone = AuditCertificateGenerator().render_html(undone_cert)
    assert "Transfer Undone" in html_undone
    assert "Verified — 100% Match" not in html_undone


def test_picklist_precedes_country_hygiene() -> None:
    """Explicit picklist values must see raw source values before ISO country rewriting."""
    import pyarrow as pa

    from gtadx.engine.transform import DuckDBTransformer
    from gtadx.schema.ir import EntityMapping, EntitySchema, FieldSchema, FieldType

    tbl = pa.table({"ID": ["1", "2"], "Country": ["Bharat", "Deutschland"]})
    tgt_schema = EntitySchema(
        name="Clients",
        fields=[
            FieldSchema(name="ID", field_type=FieldType.STRING, is_primary_key=True),
            FieldSchema(
                name="Country",
                field_type=FieldType.STRING,
                semantic_hint="country",
            ),
        ],
        primary_key="ID",
    )
    mapping = EntityMapping(
        source_entity="Clients",
        target_entity="Clients",
        field_mappings=[
            FieldMapping(source_field="ID", target_field="ID", mapping_kind="direct"),
            FieldMapping(
                source_field="Country",
                target_field="Country",
                mapping_kind="picklist",
                picklist_map={"Bharat": "India_Custom"},
            ),
        ],
    )
    transformer = DuckDBTransformer()
    xray = transformer.preview_transform(
        source_table=tbl,
        mapping=mapping,
        target_schema=tgt_schema,
        redact_pii=False,
    )
    assert [r.target_row["Country"] for r in xray.rows] == ["India_Custom", "Deutschland"]

    out = transformer.transform_and_dedup(
        source_table=tbl,
        source_pk="ID",
        mapping=mapping,
        target_schema=tgt_schema,
    )
    assert out.column("Country").to_pylist() == ["India_Custom", "Deutschland"]


@pytest.mark.asyncio
async def test_llm_quoted_column_updates_and_hygiene_before_rules_preview(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Quoted LLM column_updates keys unwrap cleanly and rules run against standardized data."""
    import socket

    from gtadx.hygiene.rule_compiler import BusinessRuleCompiler
    from gtadx.schema.ir import EntitySchema, FieldSchema, FieldType
    from gtadx.security.ssrf import use_ssrf_resolver

    def fake_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/chat/completions"):
            return httpx.Response(
                200,
                json={
                    "choices": [
                        {
                            "message": {
                                "content": (
                                    '{"exclude_where_sql": null, '
                                    '"column_updates": {"\\"Country\\"": '
                                    '"CASE WHEN \\"Country\\" = \'DE\' '
                                    'AND TRY_CAST(\\"Contract Value\\" AS DOUBLE) >= 1000 '
                                    "THEN 'Germany' ELSE \\\"Country\\\" END\"}, "
                                    '"rationale": "Standardize high-value German label"}'
                                )
                            }
                        }
                    ]
                },
            )
        raise AssertionError(f"Unexpected URL: {request.url}")

    monkeypatch.setenv("OPENAI_API_KEY", "test-key")
    monkeypatch.setenv("GTADX_LLM_PROVIDER", "openai")
    monkeypatch.setenv("GTADX_LLM_BASE_URL", "https://api.openai.com/v1")
    monkeypatch.setenv("GTADX_LLM_MODEL", "gpt-4o-mini")
    transport = httpx.MockTransport(fake_handler)
    cfg = LLMConfig(
        provider="openai",
        base_url="https://api.openai.com/v1",
        model="gpt-4o-mini",
        secret_ref="env://OPENAI_API_KEY",
    )
    llm = UniversalLLMClient(config=cfg, inner_transport=transport)
    schema = EntitySchema(
        name="Clients",
        primary_key="Client ID",
        fields=[
            FieldSchema(name="Client ID", field_type=FieldType.STRING, is_primary_key=True),
            FieldSchema(name="Country", field_type=FieldType.STRING, semantic_hint="country"),
            FieldSchema(name="Contract Value", field_type=FieldType.STRING),
        ],
    )
    with use_ssrf_resolver(
        lambda *_a, **_kw: [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("93.184.216.34", 443))]
    ):
        compiler = BusinessRuleCompiler(llm_client=llm)
        spec = await compiler.compile(
            schema=schema,
            rule_text=(
                "Update Clients where Country is DE and Contract Value >= 1000 "
                "so Country is Germany"
            ),
        )
        assert "Country" in spec.column_updates
        assert '"Country"' not in spec.column_updates

        # Verify /rules/compile-preview standardizes DE + European currency before running rule SQL
        mgr = ControlPlaneManager(
            state_db_path=tmp_path / "state.sqlite",
            compiler=AIMetadataCompiler(llm_client=llm),
            transport_override=transport,
        )
        mgr.rule_compiler = compiler
        app = create_control_plane_app(mgr)
        client = TestClient(app)
        hdrs = {"X-GTADX-Session": "sess-rule-clean"}
        try:
            up = client.post(
                "/connections/upload",
                headers=hdrs,
                files={
                    "file": (
                        "enterprise_messy.xlsx",
                        _build_enterprise_messy_xlsx(),
                        "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                    )
                },
                data={
                    "conn_id": "src_messy_rule",
                    "role": "source",
                    "auto_detect_header": "true",
                },
            )
            assert up.status_code == 200
            prev = client.post(
                "/rules/compile-preview",
                headers=hdrs,
                json={
                    "source_conn_id": "src_messy_rule",
                    "entity": "Clients",
                    "rule_text": (
                        "Update Clients rows where Country is DE and Contract Value >= 1000 "
                        "so Country is Germany"
                    ),
                },
            )
            assert prev.status_code == 200, prev.text
            body = prev.json()
            assert body["rows_modified"] == 2
            assert any(d["after_row"].get("Country") == "Germany" for d in body["sample_diffs"])
        finally:
            mgr.close()
