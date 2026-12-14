"""Black-box Milestone 5 acceptance tests: 3-step live probe, .xlsx export, safety & self-heal."""

from __future__ import annotations

import asyncio
import io
import json
import socket
import sqlite3
import time
from pathlib import Path

import httpx
import openpyxl
import pytest
from fastapi.testclient import TestClient
from tests.fixtures.openapi_target_app import create_target_app

from gtadx.api.app import create_control_plane_app
from gtadx.api.manager import ControlPlaneManager
from gtadx.schema.ir import EntityMapping, FieldMapping, MappingSpec

_ODATA_METADATA_XML = """<?xml version="1.0" encoding="utf-8"?>
<edmx:Edmx Version="4.0" xmlns:edmx="http://docs.oasis-open.org/odata/ns/edmx">
  <edmx:DataServices>
    <Schema Namespace="SampleERP" xmlns="http://docs.oasis-open.org/odata/ns/edm">
      <EntityType Name="CostCenter">
        <Key><PropertyRef Name="Code" /></Key>
        <Property Name="Code" Type="Edm.String" Nullable="false" />
        <Property Name="Title" Type="Edm.String" Nullable="true" />
      </EntityType>
      <EntityContainer Name="Container">
        <EntitySet Name="CostCenters" EntityType="SampleERP.CostCenter" />
      </EntityContainer>
    </Schema>
  </edmx:DataServices>
</edmx:Edmx>
"""


def _assert_structured_probe_error(body: dict) -> None:
    for key in (
        "error_title",
        "plain_english_reason",
        "suggested_fix",
        "technical_detail",
        "steps",
        "detail",
    ):
        assert key in body, f"Missing structured probe error key {key!r} in {body!r}"
    assert isinstance(body["error_title"], str) and body["error_title"]
    assert isinstance(body["plain_english_reason"], str) and body["plain_english_reason"]
    assert isinstance(body["suggested_fix"], str) and body["suggested_fix"]
    assert isinstance(body["steps"], list) and len(body["steps"]) >= 1
    assert body.get("status") != "connected"


def _seed_source_parent_child_sqlite(db_path: Path) -> str:
    conn = sqlite3.connect(str(db_path))
    conn.executescript(
        """
        CREATE TABLE departments (
            id INTEGER PRIMARY KEY,
            name TEXT NOT NULL,
            budget REAL NOT NULL
        );
        CREATE TABLE employees (
            id INTEGER PRIMARY KEY,
            full_name TEXT NOT NULL,
            dept_id INTEGER REFERENCES departments(id)
        );
        """
    )
    conn.execute("INSERT INTO departments VALUES (1, 'Engineering', 500000.0)")
    conn.execute("INSERT INTO departments VALUES (2, 'NegativeOps', -25000.0)")
    conn.execute("INSERT INTO employees VALUES (10, 'Alice', 1)")
    conn.execute("INSERT INTO employees VALUES (11, 'Bob', 2)")
    conn.commit()
    conn.close()
    return f"sqlite:///{db_path}"


def _seed_target_constrained_sqlite(db_path: Path) -> str:
    conn = sqlite3.connect(str(db_path))
    conn.executescript(
        """
        CREATE TABLE departments (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            name TEXT NOT NULL,
            budget REAL NOT NULL CHECK (budget >= 0)
        );
        CREATE TABLE employees (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            full_name TEXT NOT NULL,
            dept_id INTEGER REFERENCES departments(id)
        );
        """
    )
    conn.commit()
    conn.close()
    return f"sqlite:///{db_path}"


def test_m5_live_probe_3_step_handshake_and_error_semantics(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # 1. SSRF private/metadata IP -> 400
    mgr_ssrf = ControlPlaneManager(state_db_path=tmp_path / "probe_ssrf.sqlite")
    with TestClient(create_control_plane_app(mgr_ssrf)) as client:
        resp_ssrf = client.post(
            "/connections/probe",
            json={
                "role": "source",
                "protocol": "auto",
                "endpoint_url": "http://169.254.169.254/latest",
                "allow_private_network": False,
            },
        )
        assert resp_ssrf.status_code == 400
        body_ssrf = resp_ssrf.json()
        _assert_structured_probe_error(body_ssrf)
        assert body_ssrf["steps"][0]["name"] == "Network Reachability"
        assert body_ssrf["steps"][0]["status"] == "failed"

        # 2. Missing source SQLite path -> 400 AND no ghost file created on disk
        missing_sqlite = tmp_path / "does_not_exist.sqlite"
        assert not missing_sqlite.exists()
        resp_missing_sql = client.post(
            "/connections/probe",
            json={
                "role": "source",
                "protocol": "sql",
                "endpoint_url": f"sqlite:///{missing_sqlite}",
            },
        )
        assert resp_missing_sql.status_code == 400
        _assert_structured_probe_error(resp_missing_sql.json())
        assert not missing_sqlite.exists(), "Missing source SQLite probe created a ghost file!"

        # 3. Existing valid SQLite source -> 200 with 3 passed steps + row counts
        valid_db = tmp_path / "valid_src.sqlite"
        _seed_source_parent_child_sqlite(valid_db)
        resp_valid_sql = client.post(
            "/connections/probe",
            json={
                "conn_id": "sql_src",
                "role": "source",
                "protocol": "sql",
                "endpoint_url": f"sqlite:///{valid_db}",
            },
        )
        assert resp_valid_sql.status_code == 200
        sql_body = resp_valid_sql.json()
        assert sql_body["status"] == "connected"
        assert sql_body["detected_protocol"] == "sql"
        assert len(sql_body["steps"]) == 3
        assert [s["status"] for s in sql_body["steps"]] == ["passed", "passed", "passed"]
        assert sql_body["entity_count"] == 2
        assert sql_body["total_rows"] == 4
        by_name = {e["name"]: e for e in sql_body["entities"]}
        assert by_name["departments"]["row_count"] == 2
        assert by_name["employees"]["row_count"] == 2
    mgr_ssrf.close()

    # 4. Dead/unresolvable public URL -> 502 with Network Reachability failed
    def dead_dns(host: str, port: int, type: int = 0):
        raise socket.gaierror(socket.EAI_NONAME, "Name or service not known")

    mgr_dead = ControlPlaneManager(
        state_db_path=tmp_path / "probe_dead.sqlite",
        resolver=dead_dns,
    )
    with TestClient(create_control_plane_app(mgr_dead)) as client:
        resp_dead = client.post(
            "/connections/probe",
            json={
                "role": "source",
                "protocol": "auto",
                "endpoint_url": "https://dead-host.invalid/api",
                "allow_private_network": False,
            },
        )
        assert resp_dead.status_code == 502
        dead_body = resp_dead.json()
        _assert_structured_probe_error(dead_body)
        assert dead_body["steps"][0]["name"] == "Network Reachability"
        assert dead_body["steps"][0]["status"] == "failed"
    mgr_dead.close()

    # 5. Hanging/slow endpoint -> 504 within configured budget (guarded against stalls)
    from gtadx.connectors import probe as probe_mod

    monkeypatch.setattr(probe_mod, "_PROBE_OVERALL_SECONDS", 1.0)

    async def slow_handler(request: httpx.Request) -> httpx.Response:
        await asyncio.sleep(5.0)
        return httpx.Response(200, json={"ok": True})

    mgr_slow = ControlPlaneManager(
        state_db_path=tmp_path / "probe_slow.sqlite",
        transport_override=httpx.MockTransport(slow_handler),
    )
    with TestClient(create_control_plane_app(mgr_slow)) as client:
        t0 = time.monotonic()
        resp_slow = client.post(
            "/connections/probe",
            json={
                "role": "source",
                "protocol": "auto",
                "endpoint_url": "http://127.0.0.1:8000/api",
                "allow_private_network": True,
            },
        )
        elapsed = time.monotonic() - t0
        assert resp_slow.status_code == 504
        assert elapsed <= 2.5, f"Probe timeout exceeded expected bound: {elapsed:.2f}s"
        _assert_structured_probe_error(resp_slow.json())
    mgr_slow.close()

    # 6. Auth-gated 401 & 403 endpoints -> 401/403 (AUTH_REQUIRED, never connected)
    for status_code in (401, 403):
        async def auth_handler(
            request: httpx.Request, code: int = status_code
        ) -> httpx.Response:
            return httpx.Response(
                code,
                headers={"WWW-Authenticate": "Bearer realm=\"enterprise\""},
                json={"error": "Authentication required"},
            )

        mgr_auth = ControlPlaneManager(
            state_db_path=tmp_path / f"probe_{status_code}.sqlite",
            transport_override=httpx.MockTransport(auth_handler),
        )
        with TestClient(create_control_plane_app(mgr_auth)) as client:
            resp_auth = client.post(
                "/connections/probe",
                json={
                    "role": "source",
                    "protocol": "auto",
                    "endpoint_url": "http://127.0.0.1:8000/services/data/v61.0",
                    "allow_private_network": True,
                },
            )
            assert resp_auth.status_code == status_code
            auth_body = resp_auth.json()
            _assert_structured_probe_error(auth_body)
            assert auth_body.get("code") == "AUTH_REQUIRED"
            step3 = next(s for s in auth_body["steps"] if s["step"] == 3)
            assert step3["name"] == "Auth & Discovery"
            assert step3["status"] in {"action_required", "failed"}
        mgr_auth.close()

    # 7. Valid OpenAPI 3.x endpoint (mocked ASGITransport) -> 200 with 3 passed steps
    target_app, _ = create_target_app()
    mgr_openapi = ControlPlaneManager(
        state_db_path=tmp_path / "probe_openapi.sqlite",
        transport_override=httpx.ASGITransport(app=target_app),
    )
    with TestClient(create_control_plane_app(mgr_openapi)) as client:
        resp_oa = client.post(
            "/connections/probe",
            json={
                "conn_id": "oa_tgt",
                "role": "target",
                "protocol": "auto",
                "endpoint_url": "http://127.0.0.1:8000",
                "allow_private_network": True,
            },
        )
        assert resp_oa.status_code == 200
        oa_body = resp_oa.json()
        assert oa_body["status"] == "connected"
        assert oa_body["detected_protocol"] == "openapi3"
        assert [s["status"] for s in oa_body["steps"]] == ["passed", "passed", "passed"]
        assert oa_body["entity_count"] >= 2
    mgr_openapi.close()

    # 8. Valid OData mocked $metadata probe -> 200 with 3 passed steps
    async def odata_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/$metadata"):
            return httpx.Response(
                200,
                headers={"OData-Version": "4.0", "Content-Type": "application/xml"},
                text=_ODATA_METADATA_XML,
            )
        return httpx.Response(404, json={"detail": "Not Found"})

    mgr_odata = ControlPlaneManager(
        state_db_path=tmp_path / "probe_odata.sqlite",
        transport_override=httpx.MockTransport(odata_handler),
    )
    with TestClient(create_control_plane_app(mgr_odata)) as client:
        resp_od = client.post(
            "/connections/probe",
            json={
                "conn_id": "sap_src",
                "role": "source",
                "protocol": "auto",
                "endpoint_url": "http://127.0.0.1:8000/odata",
                "allow_private_network": True,
            },
        )
        assert resp_od.status_code == 200
        od_body = resp_od.json()
        assert od_body["status"] == "connected"
        assert od_body["detected_protocol"] == "odata"
        assert [s["status"] for s in od_body["steps"]] == ["passed", "passed", "passed"]
        assert od_body["entity_count"] == 1
        assert od_body["entities"][0]["name"] == "CostCenters"
    mgr_odata.close()


def test_m5_file_to_file_xlsx_export_formula_escaping_and_rollback(tmp_path: Path) -> None:
    csv_payload = (
        b"EMP_ID,FULL_NAME,FORMULA_NOTE,AMOUNT\n"
        b"E001,Alice,=CMD|' /C calc'!A0,100.5\n"
        b"E002,Bob,+1+1,200.0\n"
        b"E003,Charlie,-2+2,300.0\n"
        b"E004,Dana,@SUM(A1),400.0\n"
    )

    mgr = ControlPlaneManager(state_db_path=tmp_path / "file_e2e.sqlite")
    with TestClient(create_control_plane_app(mgr)) as client:
        # 1. Upload CSV source containing formula-injection payloads
        up = client.post(
            "/connections/upload",
            files={"file": ("payroll.csv", csv_payload, "text/csv")},
            data={"conn_id": "src_csv"},
        )
        assert up.status_code == 200
        src_entities = client.get("/connections/src_csv/entities").json()["entities"]
        assert len(src_entities) == 1
        src_entity = src_entities[0]["name"]
        assert src_entities[0]["row_count"] == 4

        # 2. Register file_export destination mirrored from source
        reg_tgt = client.post(
            "/connections",
            json={
                "conn_id": "tgt_xlsx",
                "protocol": "file_export",
                "endpoint_url": "export://cleaned.xlsx",
                "export_format": "xlsx",
                "target_mirror_conn_id": "src_csv",
            },
        )
        assert reg_tgt.status_code == 200
        assert reg_tgt.json()["protocol"] == "file_export"

        # 3. Compile mapping -> verify non-synthetic columns including business PK pre-populated
        comp = client.post(
            "/mappings/compile",
            json={
                "source_conn_id": "src_csv",
                "source_entity": src_entity,
                "target_conn_id": "tgt_xlsx",
                "target_entity": src_entity,
            },
        )
        assert comp.status_code == 200
        mapping = MappingSpec.model_validate(comp.json()["mapping_spec"])
        mapped_targets = {fm.target_field for fm in mapping.entities[0].field_mappings}
        assert {"EMP_ID", "FULL_NAME", "FORMULA_NOTE", "AMOUNT"}.issubset(mapped_targets)
        assert "__row_id" not in mapped_targets
        mapping.entities[0].numeric_reconcile_fields = ["AMOUNT"]

        # 4. Run Gate 1 -> Gate 2 -> Gate 3 -> Execute
        start = client.post(
            "/runs",
            json={
                "run_id": "file-e2e-1",
                "source_conn_id": "src_csv",
                "target_conn_id": "tgt_xlsx",
                "mapping": mapping.model_dump(mode="json"),
                "auto_approve": False,
            },
        )
        assert start.status_code == 200
        assert start.json()["state"] == "AWAITING_SCHEMA_APPROVAL"

        for gate in ("schema_approval", "hygiene_approval", "execution_approval"):
            g_info = client.get(f"/runs/file-e2e-1/gates/{gate}").json()
            assert (
                client.post(
                    "/runs/file-e2e-1/approve",
                    json={
                        "gate": gate,
                        "approver": "consultant",
                        "expected_artifact_hash": g_info["artifact_hash"],
                    },
                ).status_code
                == 200
            )
            res = client.post("/runs/file-e2e-1/resume", json={"auto_approve": False})
            assert res.status_code == 200

        assert res.json()["state"] == "COMPLETED"
        assert res.json()["reconciliation"]["passed"] is True

        # 5. Download .xlsx & validate formula escaping via openpyxl
        exp = client.get("/connections/tgt_xlsx/export?format=xlsx")
        assert exp.status_code == 200
        assert "spreadsheetml.sheet" in exp.headers.get("content-type", "")

        wb = openpyxl.load_workbook(io.BytesIO(exp.content))
        ws = wb.active
        assert ws is not None
        raw_rows = list(ws.iter_rows(values_only=False))
        headers = [str(c.value) for c in raw_rows[0]]
        assert "EMP_ID" in headers
        assert "__source_id" not in headers
        assert "__row_id" not in headers
        assert len(raw_rows) == 5  # 1 header + 4 data rows

        emp_idx = headers.index("EMP_ID")
        note_idx = headers.index("FORMULA_NOTE")
        amt_idx = headers.index("AMOUNT")
        by_emp = {str(r[emp_idx].value): r for r in raw_rows[1:]}
        for emp_id, expected_note in [
            ("E001", "=CMD|' /C calc'!A0"),
            ("E002", "+1+1"),
            ("E003", "-2+2"),
            ("E004", "@SUM(A1)"),
        ]:
            cell = by_emp[emp_id][note_idx]
            assert cell.value == expected_note
            assert cell.data_type == "s"
            assert cell.number_format == "@"
            assert cell.quotePrefix is True
        assert by_emp["E001"][amt_idx].value == pytest.approx(100.5)

        # 6. Rollback cleanly compensates FileExportConnector
        rb = client.post(
            "/runs/file-e2e-1/rollback",
            json={"confirm_sequence_gaps": True},
        )
        assert rb.status_code == 200
        assert rb.json()["state"] == "ROLLED_BACK"
        assert rb.json()["compensated_count"] == 4

        exp_after = client.get("/connections/tgt_xlsx/export?format=xlsx")
        assert exp_after.status_code == 200
        wb_after = openpyxl.load_workbook(io.BytesIO(exp_after.content))
        ws_after = wb_after.active
        assert ws_after is not None
        rows_after = list(ws_after.iter_rows(values_only=True))
        assert len(rows_after) == 1  # Header only; all exported rows rolled back
    mgr.close()


def test_m5_live_safety_preview_and_cascading_self_heal_child_unblock(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GTADX_LLM_PROVIDER", "deterministic")
    src_db = tmp_path / "src_pc.sqlite"
    tgt_db = tmp_path / "tgt_pc.sqlite"
    src_uri = _seed_source_parent_child_sqlite(src_db)
    tgt_uri = _seed_target_constrained_sqlite(tgt_db)

    mgr = ControlPlaneManager(state_db_path=tmp_path / "pc_state.sqlite")
    with TestClient(create_control_plane_app(mgr)) as client:
        assert (
            client.post(
                "/connections",
                json={
                    "conn_id": "src_pc",
                    "role": "source",
                    "protocol": "sql",
                    "endpoint_url": src_uri,
                },
            ).status_code
            == 200
        )
        assert (
            client.post(
                "/connections",
                json={
                    "conn_id": "tgt_pc",
                    "role": "target",
                    "protocol": "sql",
                    "endpoint_url": tgt_uri,
                },
            ).status_code
            == 200
        )

        mapping = MappingSpec(
            entities=[
                EntityMapping(
                    source_entity="departments",
                    target_entity="departments",
                    numeric_reconcile_fields=["budget"],
                    field_mappings=[
                        FieldMapping(source_field="name", target_field="name"),
                        FieldMapping(source_field="budget", target_field="budget"),
                    ],
                ),
                EntityMapping(
                    source_entity="employees",
                    target_entity="employees",
                    field_mappings=[
                        FieldMapping(source_field="full_name", target_field="full_name"),
                        FieldMapping(source_field="dept_id", target_field="dept_id"),
                    ],
                ),
            ]
        )

        # Gate 1: Create run -> approve -> resume into Gate 2
        r1 = client.post(
            "/runs",
            json={
                "run_id": "pc-run-1",
                "source_conn_id": "src_pc",
                "target_conn_id": "tgt_pc",
                "mapping": mapping.model_dump(mode="json"),
                "auto_approve": False,
            },
        )
        assert r1.status_code == 200
        assert r1.json()["state"] == "AWAITING_SCHEMA_APPROVAL"

        g1 = client.get("/runs/pc-run-1/gates/schema_approval").json()
        assert (
            client.post(
                "/runs/pc-run-1/approve",
                json={
                    "gate": "schema_approval",
                    "approver": "architect",
                    "expected_artifact_hash": g1["artifact_hash"],
                },
            ).status_code
            == 200
        )
        r2 = client.post("/runs/pc-run-1/resume", json={"auto_approve": False})
        assert r2.status_code == 200
        assert r2.json()["state"] == "AWAITING_HYGIENE_APPROVAL"

        # Gate 2: Live Safety Preview returns live BlastRadiusReport
        safety = client.get("/runs/pc-run-1/safety-preview")
        assert safety.status_code == 200
        safety_body = safety.json()
        assert set(safety_body["affected_entities"]) == {"departments", "employees"}
        assert safety_body["estimated_inserts"] == {"departments": 2, "employees": 2}
        assert len(safety_body["sequence_findings"]) >= 1
        assert safety_body["irreversible_risk_score"] > 0
        assert len(safety_body["warnings"]) >= 1

        # Gate 2 -> Gate 3 -> Execute
        g2 = client.get("/runs/pc-run-1/gates/hygiene_approval").json()
        assert (
            client.post(
                "/runs/pc-run-1/approve",
                json={
                    "gate": "hygiene_approval",
                    "approver": "steward",
                    "expected_artifact_hash": g2["artifact_hash"],
                },
            ).status_code
            == 200
        )
        r3 = client.post("/runs/pc-run-1/resume", json={"auto_approve": False})
        assert r3.status_code == 200
        assert r3.json()["state"] == "AWAITING_EXECUTION_APPROVAL"

        g3 = client.get("/runs/pc-run-1/gates/execution_approval").json()
        assert (
            client.post(
                "/runs/pc-run-1/approve",
                json={
                    "gate": "execution_approval",
                    "approver": "ciso",
                    "expected_artifact_hash": g3["artifact_hash"],
                },
            ).status_code
            == 200
        )
        exec_res = client.post("/runs/pc-run-1/resume", json={"auto_approve": False})
        assert exec_res.status_code == 200
        exec_body = exec_res.json()
        assert exec_body["state"] == "QUARANTINE_REVIEW"
        assert exec_body["quarantined_count"] == 1
        assert exec_body["blocked_count"] == 1

        # Verify parent QUARANTINED and child BLOCKED_ON_PARENT with persisted payload
        q_resp = client.get("/runs/pc-run-1/quarantine")
        assert q_resp.status_code == 200
        q_body = q_resp.json()
        assert len(q_body["quarantined"]) == 1
        assert q_body["quarantined"][0]["entity"] == "departments"
        assert len(q_body["blocked_on_parent"]) == 1
        blocked_rec = q_body["blocked_on_parent"][0]
        assert blocked_rec["entity"] == "employees"
        persisted_payload = blocked_rec.get("payload") or json.loads(
            blocked_rec["payload_json"]
        )
        assert persisted_payload["full_name"] == "Bob"
        assert persisted_payload["dept_id"] == 2

        # Propose self-heal -> Gate 4 approve -> Apply self-heal (repairs parent + replays child)
        prop = client.post("/runs/pc-run-1/self-heal/propose")
        assert prop.status_code == 200
        prop_body = prop.json()
        assert len(prop_body["proposals"]) == 1
        assert prop_body["proposals"][0]["repair_sql"] == 'ABS("budget")'

        assert (
            client.post(
                "/runs/pc-run-1/approve",
                json={
                    "gate": "quarantine_resolution",
                    "approver": "steward",
                    "expected_artifact_hash": prop_body["artifact_hash"],
                },
            ).status_code
            == 200
        )
        apply_res = client.post(
            "/runs/pc-run-1/self-heal/apply",
            json={"auto_approve": False},
        )
        assert apply_res.status_code == 200
        assert apply_res.json() == {
            "repaired_succeeded": 1,
            "still_quarantined": 0,
            "unblocked_succeeded": 1,
        }

        # Run summary is COMPLETED with 0 quarantined/blocked and passing reconciliation
        run_summary = client.get("/runs/pc-run-1")
        assert run_summary.status_code == 200
        summary_body = run_summary.json()
        assert summary_body["state"] == "COMPLETED"
        counts = summary_body["record_counts"]
        assert counts.get("QUARANTINED", 0) == 0
        assert counts.get("BLOCKED_ON_PARENT", 0) == 0
        assert counts.get("SUCCEEDED", 0) == 4
        assert summary_body["reconciliation"]["passed"] is True

        # Audit Certificate reflects 100% parity (passed=True, 0 quarantined/blocked, 0 orphans)
        cert_resp = client.get("/runs/pc-run-1/certificate?format=json")
        assert cert_resp.status_code == 200
        cert = cert_resp.json()
        assert cert["run_state"] == "COMPLETED"
        assert cert["reconciliation"]["passed"] is True
        for ent_rec in cert["reconciliation"]["entities"]:
            assert ent_rec["quarantined_or_blocked_count"] == 0
            assert ent_rec["actual_target_rows"] == 2
            assert ent_rec["expected_target_rows"] == 2
            assert ent_rec["orphaned_fk_count"] == 0
            assert ent_rec["passed"] is True

    # Verify target SQLite actually holds both departments and both employees with valid FK
    check_conn = sqlite3.connect(str(tgt_db))
    depts = dict(check_conn.execute("SELECT name, id FROM departments").fetchall())
    emps = dict(check_conn.execute("SELECT full_name, dept_id FROM employees").fetchall())
    check_conn.close()
    assert set(depts.keys()) == {"Engineering", "NegativeOps"}
    assert emps == {"Alice": depts["Engineering"], "Bob": depts["NegativeOps"]}
    mgr.close()
