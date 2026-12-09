"""Regression tests for Milestone 5.1 UAT bug fixes and reliability hardening."""

from __future__ import annotations

import io
import sqlite3
from pathlib import Path

import httpx
import openpyxl
import pyarrow as pa
import pytest
from fastapi import FastAPI
from fastapi.responses import JSONResponse
from fastapi.testclient import TestClient

from gtadx.api.app import create_control_plane_app
from gtadx.api.manager import ControlPlaneManager
from gtadx.api.models import ConnectionSummary
from gtadx.connectors.openapi import OpenAPIConnector
from gtadx.engine.transform import DuckDBTransformer
from gtadx.schema.ir import (
    EntityMapping,
    EntitySchema,
    FieldMapping,
    FieldSchema,
    FieldType,
    MappingSpec,
)
from gtadx.security.ssrf import validate_sql_uri


def test_uat_auto_inferred_fuzzy_dedup_csv_to_xlsx_and_count(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GTADX_LLM_PROVIDER", "deterministic")
    csv_bytes = (
        b"client_id,company_name,email,status,amount\n"
        b"00101,Acme Corp.,ops@acme.com,Active,15000\n"
        b"00102,ACME Corporation,ops@acme.com,Active,15000\n"
        b"00103,Old Legacy Co,old@legacy.com,Archived,12000\n"
        b"00104,Beta Services Ltd,hi@beta.io,Active,25000\n"
    )
    mgr = ControlPlaneManager(state_db_path=tmp_path / "m51_dedup.sqlite")
    with TestClient(create_control_plane_app(mgr)) as client:
        up = client.post(
            "/connections/upload",
            files={"file": ("uat_clients.csv", csv_bytes, "text/csv")},
            data={"conn_id": "src_uat"},
        )
        assert up.status_code == 200

        tgt = client.post(
            "/connections",
            json={
                "conn_id": "tgt_xlsx",
                "protocol": "file_export",
                "endpoint_url": "export://cleaned.xlsx",
                "export_format": "xlsx",
                "target_mirror_conn_id": "src_uat",
            },
        )
        assert tgt.status_code == 200

        comp = client.post(
            "/mappings/compile",
            json={
                "source_conn_id": "src_uat",
                "source_entity": "uat_clients",
                "target_conn_id": "tgt_xlsx",
                "target_entity": "uat_clients",
            },
        )
        assert comp.status_code == 200
        mapping = comp.json()["mapping_spec"]
        em = mapping["entities"][0]
        assert "company_name" in em["fuzzy_match_fields"]
        assert "client_id" not in em["fuzzy_match_fields"]

        run_r = client.post(
            "/runs",
            json={
                "run_id": "uat-dedup-run",
                "source_conn_id": "src_uat",
                "target_conn_id": "tgt_xlsx",
                "mapping": mapping,
                "auto_approve": False,
            },
        )
        assert run_r.status_code == 200

        g1 = client.get("/runs/uat-dedup-run/gates/schema_approval").json()
        assert (
            client.post(
                "/runs/uat-dedup-run/approve",
                json={
                    "gate": "schema_approval",
                    "approver": "uat",
                    "expected_artifact_hash": g1["artifact_hash"],
                },
            ).status_code
            == 200
        )
        r2 = client.post("/runs/uat-dedup-run/resume", json={"auto_approve": False})
        assert r2.status_code == 200
        assert r2.json()["state"] == "AWAITING_HYGIENE_APPROVAL"

        hyg = client.get("/runs/uat-dedup-run/gates/hygiene_approval").json()["payload"]
        assert hyg["merged_duplicates"]["uat_clients"] == 1
        assert len(hyg["proposals"]) == 1
        prop = hyg["proposals"][0]
        assert set(prop["merged_source_ids"]) == {"00101", "00102"}
        assert len(prop["before_records"]) == 2
        assert prop["golden_record"] is not None

        # Apply Archived exclusion rule -> remaining rows drop from 3 to 2 cleanly
        apply_r = client.post(
            "/rules/apply",
            json={
                "run_id": "uat-dedup-run",
                "source_conn_id": "src_uat",
                "entity": "uat_clients",
                "rule_text": "Exclude records where status = 'Archived'",
            },
        )
        assert apply_r.status_code == 200
        safety = client.get("/runs/uat-dedup-run/safety-preview").json()
        assert safety["estimated_inserts"]["uat_clients"] == 2

        g2 = client.get("/runs/uat-dedup-run/gates/hygiene_approval").json()
        client.post(
            "/runs/uat-dedup-run/approve",
            json={
                "gate": "hygiene_approval",
                "approver": "uat",
                "expected_artifact_hash": g2["artifact_hash"],
            },
        )
        r3 = client.post("/runs/uat-dedup-run/resume", json={"auto_approve": False})
        assert r3.json()["state"] == "AWAITING_EXECUTION_APPROVAL"

        g3 = client.get("/runs/uat-dedup-run/gates/execution_approval").json()
        client.post(
            "/runs/uat-dedup-run/approve",
            json={
                "gate": "execution_approval",
                "approver": "uat",
                "expected_artifact_hash": g3["artifact_hash"],
            },
        )
        done = client.post("/runs/uat-dedup-run/resume", json={"auto_approve": False})
        assert done.json()["state"] == "COMPLETED"
        assert done.json()["succeeded_count"] == 2

        exp = client.get("/connections/tgt_xlsx/export?format=xlsx")
        assert exp.status_code == 200
        wb = openpyxl.load_workbook(io.BytesIO(exp.content))
        ws = wb["uat_clients"]
        data_rows = list(ws.iter_rows(min_row=2, values_only=True))
        assert len(data_rows) == 2

    mgr.close()


def test_uat_mask_pii_masks_emails_phones_dob_address_and_gov_ids() -> None:
    target = EntitySchema(
        name="Clients",
        primary_key="client_id",
        fields=[
            FieldSchema(name="client_id", field_type=FieldType.STRING, is_primary_key=True),
            FieldSchema(name="company_name", field_type=FieldType.STRING),
            FieldSchema(name="email", field_type=FieldType.STRING),
            FieldSchema(name="phone", field_type=FieldType.STRING),
            FieldSchema(name="gstin", field_type=FieldType.STRING),
            FieldSchema(name="dob", field_type=FieldType.STRING),
            FieldSchema(name="office_address", field_type=FieldType.STRING),
        ],
    )
    src = pa.table(
        {
            "client_id": ["00101"],
            "company_name": ["Acme Corp."],
            "email": ["ops@acme.com"],
            "phone": ["+91-22-4001-8800"],
            "gstin": ["27AAACA1234A1Z5"],
            "dob": ["1990-05-14"],
            "office_address": ["12 MG Road, Mumbai"],
        }
    )
    mapping = EntityMapping(
        source_entity="Clients",
        target_entity="Clients",
        field_mappings=[
            FieldMapping(source_field=c, target_field=c, mapping_kind="direct")
            for c in [
                "client_id",
                "company_name",
                "email",
                "phone",
                "gstin",
                "dob",
                "office_address",
            ]
        ],
    )
    masked = DuckDBTransformer().preview_transform(
        source_table=src, mapping=mapping, target_schema=target, redact_pii=True
    )
    r0 = masked.rows[0]
    assert r0.source_row["email"] == "o***@acme.com"
    assert r0.target_row["email"] == "o***@acme.com"
    assert r0.source_row["phone"] == "***-***-8800"
    assert r0.target_row["phone"] == "***-***-8800"
    assert r0.source_row["gstin"] == "***A1Z5"
    assert r0.source_row["dob"] == "****-**-**"
    assert "MG Road" not in str(r0.source_row["office_address"])

    unmasked = DuckDBTransformer().preview_transform(
        source_table=src, mapping=mapping, target_schema=target, redact_pii=False
    )
    assert unmasked.rows[0].source_row["email"] == "ops@acme.com"
    assert unmasked.rows[0].target_row["email"] == "ops@acme.com"


def test_uat_forensics_openapi_failure_returns_200_with_note(tmp_path: Path) -> None:
    failing_api = FastAPI(openapi_url=None)

    @failing_api.get("/openapi.json")
    async def spec():
        return {
            "openapi": "3.0.3",
            "info": {"title": "Petstore-like", "version": "1.0"},
            "paths": {
                "/pets": {
                    "get": {
                        "responses": {
                            "200": {
                                "content": {
                                    "application/json": {
                                        "schema": {
                                            "type": "array",
                                            "items": {"$ref": "#/components/schemas/Pet"},
                                        }
                                    }
                                }
                            }
                        }
                    }
                },
                "/orders": {
                    "get": {
                        "responses": {
                            "200": {
                                "content": {
                                    "application/json": {
                                        "schema": {
                                            "type": "array",
                                            "items": {"$ref": "#/components/schemas/Order"},
                                        }
                                    }
                                }
                            }
                        }
                    }
                },
            },
            "components": {
                "schemas": {
                    "Pet": {
                        "type": "object",
                        "properties": {
                            "id": {"type": "integer"},
                            "name": {"type": "string"},
                        },
                    },
                    "Order": {
                        "type": "object",
                        "properties": {
                            "id": {"type": "integer"},
                            "petId": {"type": "integer"},
                        },
                    },
                }
            },
        }

    @failing_api.get("/pets")
    async def list_pets():
        return JSONResponse(
            status_code=400, content={"detail": "Missing required status parameter"}
        )

    @failing_api.get("/orders")
    async def list_orders():
        return [{"id": 10, "petId": 1}]

    mgr = ControlPlaneManager(state_db_path=tmp_path / "forensics.sqlite")
    oa = OpenAPIConnector(
        "https://petstore3.example.com",
        allow_private_network=True,
        inner_transport=httpx.ASGITransport(app=failing_api),
    )
    mgr.register_injected_connector(
        "petstore",
        oa,
        summary=ConnectionSummary(
            conn_id="petstore",
            protocol="openapi3",
            endpoint_url="https://petstore3.example.com",
        ),
    )

    with TestClient(create_control_plane_app(mgr)) as client:
        res = client.post("/connections/petstore/forensics")
        assert res.status_code == 200
        body = res.json()
        assert body["proposals"] == []
        assert "pets" in body["skipped_entities"]
        assert body["note"] is not None
    mgr.close()


def test_uat_windows_sqlite_uri_normalization_and_missing_guard(tmp_path: Path) -> None:
    db_file = tmp_path / "uat_src.sqlite"
    con = sqlite3.connect(str(db_file))
    con.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT)")
    con.execute("INSERT INTO items VALUES (1, 'Widget')")
    con.commit()
    con.close()

    posix_path = db_file.as_posix()
    backslash_path = str(db_file)
    variants = [
        f"sqlite:///{posix_path}",
        f"sqlite:///{backslash_path}",
        f'"sqlite:///{posix_path}"',
        f" 'sqlite:///{posix_path}' ",
        f"sqlite:////{posix_path}",
        backslash_path,
    ]
    for raw_uri in variants:
        validated = validate_sql_uri(raw_uri, must_exist_sqlite=True)
        assert validated.startswith("sqlite:///")

    missing_file = tmp_path / "does_not_exist.sqlite"
    mgr = ControlPlaneManager(state_db_path=tmp_path / "win_probe.sqlite")
    with TestClient(create_control_plane_app(mgr)) as client:
        ok = client.post(
            "/connections/probe",
            json={
                "conn_id": "win_sql",
                "role": "source",
                "protocol": "sql",
                "endpoint_url": f' "sqlite:///{posix_path}" ',
            },
        )
        assert ok.status_code == 200
        assert ok.json()["entity_count"] == 1
        assert ok.json()["total_rows"] == 1

        miss = client.post(
            "/connections/probe",
            json={
                "role": "source",
                "protocol": "sql",
                "endpoint_url": f"sqlite:///{missing_file.as_posix()}",
            },
        )
        assert miss.status_code == 400
        assert miss.json()["code"] == "SQLITE_FILE_NOT_FOUND"
        assert not missing_file.exists()
    mgr.close()


def test_uat_deduplicated_timeline_events_and_humanized_quarantine_copy(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GTADX_LLM_PROVIDER", "deterministic")
    src_db = tmp_path / "tl_src.sqlite"
    tgt_db = tmp_path / "tl_tgt.sqlite"
    for p, is_tgt in ((src_db, False), (tgt_db, True)):
        c = sqlite3.connect(str(p))
        if is_tgt:
            c.execute(
                "CREATE TABLE Account ("
                "id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT, budget REAL CHECK (budget >= 0))"
            )
        else:
            c.execute("CREATE TABLE Account (id INTEGER PRIMARY KEY, name TEXT, budget REAL)")
            c.execute("INSERT INTO Account VALUES (1, 'Alpha Corp', 100.0)")
            c.execute("INSERT INTO Account VALUES (2, 'Beta Corp', -50.0)")
        c.commit()
        c.close()

    mgr = ControlPlaneManager(state_db_path=tmp_path / "tl_state.sqlite")
    with TestClient(create_control_plane_app(mgr)) as client:
        client.post(
            "/connections",
            json={
                "conn_id": "s",
                "role": "source",
                "protocol": "sql",
                "endpoint_url": f"sqlite:///{src_db.as_posix()}",
            },
        )
        client.post(
            "/connections",
            json={
                "conn_id": "t",
                "role": "target",
                "protocol": "sql",
                "endpoint_url": f"sqlite:///{tgt_db.as_posix()}",
            },
        )
        mapping = MappingSpec(
            entities=[
                EntityMapping(
                    source_entity="Account",
                    target_entity="Account",
                    field_mappings=[
                        FieldMapping(source_field="name", target_field="name"),
                        FieldMapping(source_field="budget", target_field="budget"),
                    ],
                )
            ]
        )
        client.post(
            "/runs",
            json={
                "run_id": "tl-run-1",
                "source_conn_id": "s",
                "target_conn_id": "t",
                "mapping": mapping.model_dump(mode="json"),
                "auto_approve": False,
            },
        )
        for gate in ("schema_approval", "hygiene_approval", "execution_approval"):
            art = client.get(f"/runs/tl-run-1/gates/{gate}").json()
            client.post(
                "/runs/tl-run-1/approve",
                json={
                    "gate": gate,
                    "approver": "uat",
                    "expected_artifact_hash": art["artifact_hash"],
                },
            )
            client.post("/runs/tl-run-1/resume", json={"auto_approve": False})

        evs = client.get("/runs/tl-run-1/events").json()
        discover_phases = [e for e in evs if e["event_type"] == "PHASE_STARTED"]
        schema_evs = [e for e in evs if e["event_type"] == "SCHEMA_DISCOVERED"]
        assert len(discover_phases) == 1
        assert len(schema_evs) == 1
        parity_evs = [e for e in evs if e["event_type"] == "PARITY_VERIFIED"]
        assert parity_evs and parity_evs[0]["payload"]["passed"] is False

        q = client.get("/runs/tl-run-1/quarantine").json()
        human_msg = q["quarantined"][0]["human_summary"]
        assert "Budget" in human_msg or "budget" in human_msg.lower()
        assert "sqlalche.me" not in human_msg
        assert "[SQL:" not in human_msg

        heal_prop = client.post("/runs/tl-run-1/self-heal/propose").json()
        fix_txt = heal_prop["proposals"][0]["human_fix_summary"]
        assert "positive" in fix_txt.lower()
        assert "ABS" not in fix_txt
    mgr.close()
