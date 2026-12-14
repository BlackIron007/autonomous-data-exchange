"""Milestone 5.3 adversarial audit remediation, ISO 20275 dedup & cloud runtime tests."""

from __future__ import annotations

import concurrent.futures
import io
import sqlite3
import zipfile
from pathlib import Path

import pyarrow as pa
import pytest
from fastapi.testclient import TestClient
from starlette.websockets import WebSocketDisconnect

from gtadx.api.app import create_control_plane_app
from gtadx.api.manager import ControlPlaneManager
from gtadx.config import RuntimeSettings
from gtadx.connectors.file_export import FileExportConnector
from gtadx.connectors.file_upload import FileUploadConnector
from gtadx.engine.state import RecordStatus, StateStore
from gtadx.engine.transform import _mask_pii_fields
from gtadx.hitl.gates import GateDecisionType, GateName
from gtadx.hitl.ledger import HITLLedger
from gtadx.hygiene.dedup import GoldenRecordDeduplicator
from gtadx.hygiene.legal_forms import canonicalize_entity_name
from gtadx.hygiene.normalize import (
    cleanse_table,
    normalize_country_iso2,
    normalize_flexible_date,
    normalize_numeric_currency,
)
from gtadx.hygiene.rule_compiler import BusinessRuleEngine, deterministic_compile_business_rule
from gtadx.schema.ai_mapper import validate_safe_scalar_sql
from gtadx.schema.ir import (
    EntitySchema,
    FieldSchema,
    FieldType,
    SchemaCatalog,
)


def _sqlite_bytes_fixture(tmp_path: Path) -> bytes:
    db_file = tmp_path / "fixture.sqlite"
    con = sqlite3.connect(str(db_file))
    try:
        con.executescript(
            """
            CREATE TABLE Accounts (
                Id INTEGER PRIMARY KEY,
                Name TEXT NOT NULL,
                Budget REAL CHECK (Budget >= 0)
            );
            INSERT INTO Accounts (Id, Name, Budget) VALUES (1, 'Acme Pvt. Ltd.', 1000.0);
            """
        )
        con.commit()
    finally:
        con.close()
    return db_file.read_bytes()


def test_runtime_settings_cloud_agnostic_defaults(monkeypatch: pytest.MonkeyPatch) -> None:
    for key in list(RuntimeSettings.__dataclass_fields__.keys()):
        _ = key
    monkeypatch.setenv("GTADX_ENV", "production")
    monkeypatch.delenv("GTADX_STATE_DB", raising=False)
    monkeypatch.delenv("GTADX_DUCKDB_MEMORY_LIMIT", raising=False)
    monkeypatch.delenv("GTADX_DUCKDB_THREADS", raising=False)
    monkeypatch.delenv("GTADX_ALLOW_PRIVATE_NETWORK", raising=False)
    monkeypatch.delenv("GTADX_MAX_UPLOAD_MB", raising=False)

    prod_cfg = RuntimeSettings.from_env()
    assert prod_cfg.is_production is True
    assert prod_cfg.duckdb_memory_limit == "200MB"
    assert prod_cfg.duckdb_threads == 1
    assert prod_cfg.allow_private_network is False
    assert prod_cfg.max_upload_mb == 25
    assert "gtadx" in str(prod_cfg.state_db_path).lower()

    # Zero cloud-vendor env coupling inside app code
    src_text = Path("src/gtadx/config.py").read_text(encoding="utf-8")
    for vendor in ("RENDER", "VERCEL", "AWS_", "AZURE_", "GOOGLE_CLOUD"):
        assert vendor not in src_text


def test_iso_legal_forms_and_idf_dedup_prevent_false_merges() -> None:
    assert canonicalize_entity_name("Société Générale S.A.")[0] == "societe generale"
    assert canonicalize_entity_name("A.C.M.E. Pvt. Ltd.")[0] == "acme"
    assert canonicalize_entity_name("Munich Motors GmbH & Co. KG")[0] == "munich motors"
    assert canonicalize_entity_name("Grupo Pacifico S.A. de C.V.")[0] == "grupo pacifico"
    assert canonicalize_entity_name("Warsaw Logistics Sp. z o.o.")[0] == "warsaw logistics"

    tbl = pa.Table.from_pylist(
        [
            {"id": "1", "company": "Global Tech Services", "email": ""},
            {"id": "2", "company": "Global Food Services", "email": ""},
            {"id": "3", "company": "Northwind Global Advisors", "email": ""},
            {"id": "4", "company": "Global Advisors Northwind Pvt. Ltd.", "email": ""},
            {"id": "5", "company": "Global Retail Services", "email": ""},
        ]
    )
    dedup = GoldenRecordDeduplicator()
    out = dedup.deduplicate(
        entity="Clients",
        table=tbl,
        primary_key="id",
        fuzzy_fields=["company"],
        threshold=0.85,
    )
    # 3 & 4 must merge; 1 (Global Tech Services), 2 (Global Food Services), 5 must NOT merge!
    assert out.output_row_count == 4
    assert out.source_to_golden["4"] == "3"
    assert out.source_to_golden["1"] != out.source_to_golden["2"]


def test_normalization_negative_currency_dates_country_phone_and_pii() -> None:
    assert normalize_numeric_currency("₹-500") == (-500.0, True)
    assert normalize_numeric_currency("$-1,200.50") == (-1200.5, True)
    assert normalize_numeric_currency("($1,200.00)") == (-1200.0, True)
    assert normalize_numeric_currency("(₹500)") == (-500.0, True)
    assert normalize_numeric_currency("1.234,56 €") == (1234.56, True)
    assert normalize_numeric_currency("1 234,56") == (1234.56, True)

    assert normalize_flexible_date("14-May-1990")[0] == "1990-05-14"
    assert normalize_flexible_date("May 14, 1990")[0] == "1990-05-14"
    assert normalize_country_iso2("Bharat") == "IN"
    assert normalize_country_iso2("Unknown") == "Unknown"

    tbl = pa.Table.from_pylist(
        [{"country": "India", "phone": "02240018800", "name": "Mumbai Office"}]
    )
    cleaned = cleanse_table(
        tbl,
        semantic_hints={"country": "country", "phone": "phone"},
    )
    assert cleaned.to_pylist()[0]["phone"] == "+912240018800"

    masked = _mask_pii_fields(
        {
            "national_id": "123456789",
            "aadhar": "999988887777",
            "iban": "DE89370400440532013000",
            "routing_number": "021000021",
            "bank_account": "9876543210",
            "company": "Acme Corp",
        }
    )
    for k in ("national_id", "aadhar", "iban", "routing_number", "bank_account"):
        assert masked[k].startswith("***")
        assert len(masked[k]) <= 7
    assert masked["company"] == "Acme Corp"


def test_passcode_rate_limit_health_probes_and_ws_tickets(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setenv("GTADX_ACCESS_PASSCODE", "gt-preview-2026")
    monkeypatch.setenv("GTADX_MAX_UPLOAD_MB", "1")
    settings = RuntimeSettings.from_env()
    mgr = ControlPlaneManager(state_db_path=tmp_path / "state.sqlite", settings=settings)
    app = create_control_plane_app(mgr)

    try:
        with TestClient(app) as client:
            health = client.get("/health")
            assert health.status_code == 200
            body = health.json()
            assert body["passcode_required"] is True
            assert health.headers["X-Content-Type-Options"] == "nosniff"
            assert health.headers["X-Frame-Options"] == "DENY"

            assert client.get("/health/live").status_code == 200
            assert client.get("/health/ready").status_code == 200

            # Unauthenticated request fails with 401 (counts as failure #1)
            assert client.get("/connections").status_code == 401

            # Remaining 9 wrong passcode attempts return 401; 11th total triggers 429
            for _ in range(9):
                r_bad = client.post("/auth/passcode", json={"passcode": "wrong"})
                assert r_bad.status_code == 401
            r_locked = client.post("/auth/passcode", json={"passcode": "gt-preview-2026"})
            assert r_locked.status_code == 429

            # Fresh manager without failures validates valid passcode & WS ticket lifecycle
        mgr2 = ControlPlaneManager(state_db_path=tmp_path / "state2.sqlite", settings=settings)
        app2 = create_control_plane_app(mgr2)
        with TestClient(app2) as c2:
            assert (
                c2.post("/auth/passcode", json={"passcode": "gt-preview-2026"}).status_code == 200
            )
            headers_a = {
                "X-GTADX-Passcode": "gt-preview-2026",
                "X-GTADX-Session": "sess-alpha",
            }
            assert c2.get("/connections", headers=headers_a).status_code == 200

            # Upload sqlite + create run in session alpha
            sqlite_bytes = _sqlite_bytes_fixture(tmp_path)
            up = c2.post(
                "/connections/upload-sqlite",
                headers=headers_a,
                data={"conn_id": "src_a", "role": "source"},
                files={"file": ("db.sqlite", sqlite_bytes, "application/octet-stream")},
            )
            assert up.status_code == 200
            run_resp = c2.post(
                "/runs",
                headers=headers_a,
                json={
                    "run_id": "run-ws-1",
                    "source_conn_id": "src_a",
                    "target_conn_id": "src_a",
                    "mapping": {"entities": []},
                    "auto_approve": False,
                },
            )
            assert run_resp.status_code == 200

            # Ticket for wrong session fails 404
            t_bad = c2.post(
                "/auth/ws-ticket",
                headers={
                    "X-GTADX-Passcode": "gt-preview-2026",
                    "X-GTADX-Session": "sess-beta",
                },
                json={"run_id": "run-ws-1"},
            )
            assert t_bad.status_code == 404

            # Valid single-use ticket connects once and rejects second use
            t_ok = c2.post("/auth/ws-ticket", headers=headers_a, json={"run_id": "run-ws-1"})
            assert t_ok.status_code == 200
            ticket = t_ok.json()["ticket"]
            with c2.websocket_connect(f"/ws/runs/run-ws-1?ticket={ticket}") as ws:
                ev = ws.receive_json()
                assert ev["run_id"] == "run-ws-1"

            # Reusing same ticket or connecting without ticket closes cleanly
            with pytest.raises(WebSocketDisconnect), c2.websocket_connect(
                f"/ws/runs/run-ws-1?ticket={ticket}"
            ) as ws2:
                ws2.receive_json()
            with pytest.raises(WebSocketDisconnect), c2.websocket_connect(
                "/ws/runs/run-ws-1"
            ) as ws3:
                ws3.receive_json()
        mgr2.close()
    finally:
        mgr.close()


def test_session_isolation_quotas_streaming_413_and_private_lockout(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setenv("GTADX_ENV", "production")
    monkeypatch.setenv("GTADX_ALLOW_PRIVATE_NETWORK", "false")
    monkeypatch.setenv("GTADX_MAX_UPLOAD_MB", "1")
    monkeypatch.setenv("GTADX_MAX_CONNECTIONS_PER_SESSION", "2")
    settings = RuntimeSettings.from_env()
    mgr = ControlPlaneManager(state_db_path=tmp_path / "iso.sqlite", settings=settings)
    app = create_control_plane_app(mgr)

    try:
        with TestClient(app) as client:
            h_a = {"X-GTADX-Session": "alice"}
            h_b = {"X-GTADX-Session": "bob"}

            csv_data = b"id,name\n1,Acme India Pvt Ltd\n"
            r_up = client.post(
                "/connections/upload",
                headers=h_a,
                data={"conn_id": "alice_src", "role": "source"},
                files={"file": ("clients.csv", csv_data, "text/csv")},
            )
            assert r_up.status_code == 200

            # Bob cannot see or access Alice's connection
            assert client.get("/connections", headers=h_b).json() == []
            assert client.get("/connections/alice_src/entities", headers=h_b).status_code == 404
            assert len(client.get("/connections", headers=h_a).json()) == 1

            # Hosted private network lockout blocks SSRF override and raw host sqlite:// URI
            r_ssrf = client.post(
                "/connections/probe",
                headers=h_b,
                json={
                    "conn_id": "bob_local",
                    "role": "source",
                    "protocol": "openapi3",
                    "endpoint_url": "http://127.0.0.1:9000/openapi.json",
                    "allow_private_network": True,
                },
            )
            assert r_ssrf.status_code == 400
            assert r_ssrf.json()["code"] == "PRIVATE_NETWORK_DISABLED"

            r_host_sqlite = client.post(
                "/connections",
                headers=h_b,
                json={
                    "conn_id": "bob_host_sql",
                    "role": "source",
                    "protocol": "sql",
                    "endpoint_url": f"sqlite:///{tmp_path / 'x.sqlite'}",
                    "allow_private_network": False,
                },
            )
            assert r_host_sqlite.status_code == 400

            # Streaming >1 MB upload fails with HTTP 413
            oversized = b"a,b\n" + (b"x" * (1024 * 1024 + 512))
            r_big = client.post(
                "/connections/upload",
                headers=h_a,
                data={"conn_id": "alice_big", "role": "source"},
                files={"file": ("big.csv", oversized, "text/csv")},
            )
            assert r_big.status_code == 413

            # Per-session connection limit (2) blocks 3rd connection with 429
            assert (
                client.post(
                    "/connections",
                    headers=h_a,
                    json={
                        "conn_id": "alice_exp",
                        "role": "target",
                        "protocol": "file_export",
                        "endpoint_url": "export://alice.xlsx",
                        "export_format": "xlsx",
                    },
                ).status_code
                == 200
            )
            r_cap = client.post(
                "/connections",
                headers=h_a,
                json={
                    "conn_id": "alice_third",
                    "role": "target",
                    "protocol": "file_export",
                    "endpoint_url": "export://third.xlsx",
                    "export_format": "xlsx",
                },
            )
            assert r_cap.status_code == 429

        # Idle session TTL cleanup deletes staged directories on disk
        upload_dirs_before = list(mgr._file_connectors.values())
        assert upload_dirs_before
        staging_path = upload_dirs_before[0]._staging_dir
        assert staging_path.exists()
        mgr._session_last_seen["alice"] -= 5000.0
        evicted = mgr.cleanup_expired_sessions(ttl_seconds=1800)
        assert evicted >= 1
        assert not staging_path.exists()
    finally:
        mgr.close()


@pytest.mark.asyncio
async def test_sql_identifier_escaping_zip_sanitization_and_spaced_rules() -> None:
    # 1. Weird SQL-injection-like header + PK in dedup & CSV upload
    weird_csv = b'"id""; --","Co Name"\n1,"Acme Pvt Ltd"\n2,"Acme Private Limited"\n'
    conn = FileUploadConnector(filename="weird.csv", payload=weird_csv)
    try:
        cat = await conn.discover_schema()
        ent = next(iter(cat.entities.values()))
        tbl = pa.Table.from_pylist([{"id\"; --": "1", "Co Name": "Acme"}])
        _ = tbl
        # Read via read_batches + invalid watermark rejection
        batches = [b async for b in conn.read_batches(ent.name)]
        assert len(batches) == 1
        with pytest.raises(ValueError, match="Unknown watermark column"):
            async for _ in conn.read_batches(
                ent.name, watermark_column='evil" OR 1=1--', since_value="0"
            ):
                pass

        dedup = GoldenRecordDeduplicator()
        pk_name = ent.primary_key
        out_review = dedup.deduplicate(
            entity=ent.name,
            table=batches[0],
            primary_key=pk_name,
            fuzzy_fields=["Co Name"],
        )
        # Non-audit column `id"; --` differs when __row_id is PK -> defaults to human review opt-in
        assert len(out_review.proposals) == 1
        assert out_review.proposals[0].auto_selected is False
        assert out_review.proposals[0].excluded is True
        # When `id"; --` itself is the PK, merges automatically with SQL escaping
        out = dedup.deduplicate(
            entity=ent.name,
            table=batches[0],
            primary_key='id"; --',
            fuzzy_fields=["Co Name"],
        )
        assert out.output_row_count == 1
    finally:
        conn.close()

    # 2. Spaced header & keyword-in-string literal rules
    validate_safe_scalar_sql('("Annual Revenue" >= 5000000)')
    validate_safe_scalar_sql(
        'CASE WHEN ("Select Flag" = \'Drop\') THEN \'Select Tier\' ELSE \'Std\' END'
    )
    schema = EntitySchema(
        name="Accounts",
        primary_key="Id",
        fields=[
            FieldSchema(name="Id", field_type=FieldType.STRING, is_primary_key=True),
            FieldSchema(name="Annual Revenue", field_type=FieldType.FLOAT64),
            FieldSchema(name="Tier", field_type=FieldType.STRING),
            FieldSchema(name="Notes", field_type=FieldType.STRING),
        ],
    )
    rule = deterministic_compile_business_rule(
        schema=schema,
        rule_text=(
            "Exclude records where Notes is 'Drop', and set Tier = 'SelectVIP' "
            "when Annual Revenue >= 5000"
        ),
    )
    assert '"Annual Revenue"' in next(iter(rule.column_updates.values()))
    impact = BusinessRuleEngine().preview_impact(
        table=pa.Table.from_pylist(
            [
                {"Id": "1", "Annual Revenue": 10000.0, "Tier": "Std", "Notes": "Active"},
                {"Id": "2", "Annual Revenue": 100.0, "Tier": "Std", "Notes": "Drop"},
            ]
        ),
        schema=schema,
        rule=rule,
    )
    assert impact.rows_before == 2
    assert impact.rows_excluded == 1
    assert impact.rows_modified == 1

    # 2b. Messy currency string column typed as VARCHAR/STRING comparing against numeric literal
    str_rev_schema = EntitySchema(
        name="Clients",
        primary_key="Id",
        fields=[
            FieldSchema(name="Id", field_type=FieldType.STRING, is_primary_key=True),
            FieldSchema(name="Annual Revenue", field_type=FieldType.STRING),
            FieldSchema(name="Tier", field_type=FieldType.STRING),
            FieldSchema(name="Status", field_type=FieldType.STRING),
        ],
    )
    str_rule = deterministic_compile_business_rule(
        schema=str_rev_schema,
        rule_text=(
            "Exclude records where Status = 'Archived', and set Tier = 'Enterprise' "
            "when Annual Revenue >= 50000"
        ),
    )
    str_impact = BusinessRuleEngine().preview_impact(
        table=pa.Table.from_pylist(
            [
                {"Id": "1", "Annual Revenue": "75000", "Tier": "Standard", "Status": "Active"},
                {"Id": "2", "Annual Revenue": "₹-500", "Tier": "Standard", "Status": "Active"},
                {
                    "Id": "3",
                    "Annual Revenue": "($1,200.00)",
                    "Tier": "Standard",
                    "Status": "Active",
                },
                {"Id": "4", "Annual Revenue": "12000", "Tier": "Basic", "Status": "Archived"},
            ]
        ),
        schema=str_rev_schema,
        rule=str_rule,
    )
    assert str_impact.rows_before == 4
    assert str_impact.rows_excluded == 1
    assert str_impact.rows_modified == 1

    # 3. ZIP filename traversal sanitization
    cat_zip = SchemaCatalog(
        system_name="../../evil_sys",
        protocol="file_export",
        entities={
            "../../etc/passwd": EntitySchema(
                name="../../etc/passwd",
                primary_key="id",
                fields=[FieldSchema(name="id", field_type=FieldType.STRING, is_primary_key=True)],
            ),
            "safe": EntitySchema(
                name="safe",
                primary_key="id",
                fields=[FieldSchema(name="id", field_type=FieldType.STRING, is_primary_key=True)],
            ),
        },
    )
    exp = FileExportConnector(export_format="csv", catalog=cat_zip)
    try:
        zbytes, _, zip_name = exp.export_bytes(fmt="csv")
        assert ".." not in zip_name and "/" not in zip_name
        with zipfile.ZipFile(io.BytesIO(zbytes)) as zf:
            for member in zf.namelist():
                assert ".." not in member and "/" not in member and "\\" not in member
    finally:
        exp.close()


def test_sqlite_state_and_ledger_concurrent_thread_safety(tmp_path: Path) -> None:
    store = StateStore(tmp_path / "concurrent.sqlite")
    ledger = HITLLedger(store.conn, lock=store._lock)
    try:
        from gtadx.hitl.gates import RunState

        store.upsert_run(
            run_id="run-conc",
            state=RunState.DISCOVERING,
            source_name="s",
            target_name="t",
            session_id="sess-1",
        )

        def _worker(idx: int) -> None:
            for j in range(10):
                store.set_record_state(
                    run_id="run-conc",
                    entity="Accounts",
                    source_id=f"{idx}-{j}",
                    status=RecordStatus.SUCCEEDED,
                    target_id=f"T-{idx}-{j}",
                )
                ledger.save_gate_artifact(
                    run_id="run-conc",
                    gate=GateName.SCHEMA_APPROVAL,
                    artifact_hash=f"h-{idx}-{j}",
                    artifact_payload={"i": idx, "j": j},
                )
                ledger.record_decision(
                    run_id="run-conc",
                    gate=GateName.SCHEMA_APPROVAL,
                    decision=GateDecisionType.APPROVED,
                    approver="tester",
                    artifact_hash=f"h-{idx}-{j}",
                )

        with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
            futs = [pool.submit(_worker, i) for i in range(4)]
            for fut in futs:
                fut.result()

        assert store.count_record_statuses("run-conc")[RecordStatus.SUCCEEDED.value] == 40
        assert store.get_run_session_id("run-conc") == "sess-1"
    finally:
        store.close()


def test_synthetic_row_id_e2e_file_to_file_with_dedup_and_currency_rule(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """CSV without *_id PK preserves __row_id through dedup + rules + file export."""
    monkeypatch.setenv("GTADX_LLM_PROVIDER", "deterministic")
    mgr = ControlPlaneManager(state_db_path=tmp_path / "state.sqlite")
    app = create_control_plane_app(mgr, cors_origins=["http://localhost:3000"])
    client = TestClient(app)
    headers = {"X-GTADX-Session": "sess-synthetic-pk"}

    csv_bytes = (
        "Account Code,Company Name,Country,Phone,Annual Revenue,Status,Tier\n"
        'C-101,Northwind Global Advisors,India,+91-22-4001-8800,"₹75,000.00",Active,Standard\n'
        'C-102,Global Advisors Northwind Pvt. Ltd.,Bharat,,75000.00,Active,Standard\n'
        "C-103,Global Tech Services,United States,+1-415-555-0101,₹-500,Active,Standard\n"
        'C-104,Global Food Services,UK,,"($1,200.00)",Active,Standard\n'
        'C-105,Legacy Discontinued GmbH,Germany,,"1.234,56",Archived,Basic\n'
    ).encode()

    try:
        up = client.post(
            "/connections/upload",
            headers=headers,
            files={"file": ("clients_global.csv", io.BytesIO(csv_bytes), "text/csv")},
            data={"conn_id": "src_csv"},
        )
        assert up.status_code == 200
        ent_resp = client.get("/connections/src_csv/entities", headers=headers).json()["entities"]
        assert any(e["name"] == "clients_global" for e in ent_resp)

        reg = client.post(
            "/connections",
            headers=headers,
            json={
                "conn_id": "tgt_xlsx",
                "protocol": "file_export",
                "endpoint_url": "export://clients_global.xlsx",
                "export_format": "xlsx",
                "target_mirror_conn_id": "src_csv",
            },
        )
        assert reg.status_code == 200

        comp = client.post(
            "/mappings/compile",
            headers=headers,
            json={
                "source_conn_id": "src_csv",
                "source_entity": "clients_global",
                "target_conn_id": "tgt_xlsx",
                "target_entity": "clients_global",
            },
        )
        assert comp.status_code == 200
        mapping_spec = comp.json()["mapping_spec"]

        run_res = client.post(
            "/runs",
            headers=headers,
            json={
                "source_conn_id": "src_csv",
                "target_conn_id": "tgt_xlsx",
                "mapping": mapping_spec,
                "auto_approve": False,
            },
        )
        assert run_res.status_code == 200
        run_id = run_res.json()["run_id"]
        g1 = client.get(f"/runs/{run_id}/gates/schema_approval", headers=headers).json()
        assert (
            client.post(
                f"/runs/{run_id}/approve",
                headers=headers,
                json={
                    "gate": "schema_approval",
                    "expected_artifact_hash": g1["artifact_hash"],
                    "approver": "uat",
                },
            ).status_code
            == 200
        )
        r2 = client.post(f"/runs/{run_id}/resume", headers=headers, json={"auto_approve": False})
        assert r2.status_code == 200
        assert r2.json()["state"] == "AWAITING_HYGIENE_APPROVAL"

        rule_apply = client.post(
            "/rules/apply",
            headers=headers,
            json={
                "run_id": run_id,
                "source_conn_id": "src_csv",
                "entity": "clients_global",
                "rule_text": (
                    "Exclude records where Status = 'Archived', "
                    "and set Tier = 'Enterprise' when Annual Revenue >= 50000"
                ),
            },
        )
        assert rule_apply.status_code == 200

        g2 = client.get(f"/runs/{run_id}/gates/hygiene_approval", headers=headers).json()
        assert g2["payload"]["excluded_by_rule"]["clients_global"] == 1
        assert g2["payload"]["merged_duplicates"]["clients_global"] == 1

        assert (
            client.post(
                f"/runs/{run_id}/approve",
                headers=headers,
                json={
                    "gate": "hygiene_approval",
                    "expected_artifact_hash": g2["artifact_hash"],
                    "approver": "uat",
                },
            ).status_code
            == 200
        )
        r3 = client.post(f"/runs/{run_id}/resume", headers=headers, json={"auto_approve": False})
        assert r3.status_code == 200
        assert r3.json()["state"] == "AWAITING_EXECUTION_APPROVAL"

        g3 = client.get(f"/runs/{run_id}/gates/execution_approval", headers=headers).json()
        assert (
            client.post(
                f"/runs/{run_id}/approve",
                headers=headers,
                json={
                    "gate": "execution_approval",
                    "expected_artifact_hash": g3["artifact_hash"],
                    "approver": "uat",
                },
            ).status_code
            == 200
        )
        r4 = client.post(f"/runs/{run_id}/resume", headers=headers, json={"auto_approve": True})
        assert r4.status_code == 200
        assert r4.json()["state"] == "COMPLETED"
        assert r4.json()["reconciliation"]["passed"] is True

        dl = client.get("/connections/tgt_xlsx/export?format=xlsx", headers=headers)
        assert dl.status_code == 200
        import openpyxl

        wb = openpyxl.load_workbook(io.BytesIO(dl.content))
        ws = wb.active
        assert ws is not None
        rows = list(ws.iter_rows(values_only=True))
        hdr = list(rows[0])
        assert "__row_id" not in hdr
        assert len(rows) == 4  # 1 header + 3 surviving clean rows
        tier_idx = hdr.index("Tier")
        acct_idx = hdr.index("Account Code")
        by_acct = {r[acct_idx]: r for r in rows[1:]}
        assert set(by_acct.keys()) == {"C-101", "C-103", "C-104"}
        assert by_acct["C-101"][tier_idx] == "Enterprise"
    finally:
        mgr.close()


def test_unhandled_500_includes_cors_and_security_headers(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Unhandled exceptions inside CORSMiddleware still emit CORS + security headers."""
    mgr = ControlPlaneManager(state_db_path=tmp_path / "state.sqlite")
    app = create_control_plane_app(mgr, cors_origins=["http://localhost:3000"])

    def _boom(*_args: object, **_kwargs: object) -> object:
        raise RuntimeError("simulated internal failure")

    try:
        monkeypatch.setattr(mgr, "list_connections", _boom)
        client = TestClient(app, raise_server_exceptions=False)
        resp = client.get("/connections", headers={"Origin": "http://localhost:3000"})
        assert resp.status_code == 500
        assert resp.headers.get("access-control-allow-origin") == "http://localhost:3000"
        assert resp.headers.get("x-content-type-options") == "nosniff"
        assert resp.json()["error_title"] == "Unexpected Server Error"
    finally:
        mgr.close()
