"""Adversarial M5 regression tests: self-heal, GraphQL probe, formula escaping, SSRF/HTML."""

from __future__ import annotations

import csv
import io
import socket
import sqlite3
from pathlib import Path
from typing import Any

import httpx
import openpyxl
import pyarrow as pa
import pytest
from fastapi.testclient import TestClient

from gtadx.api.app import create_control_plane_app
from gtadx.api.manager import ControlPlaneManager
from gtadx.connectors.file_export import FileExportConnector, sanitize_formula_cell
from gtadx.schema.ir import (
    EntityMapping,
    EntitySchema,
    FieldMapping,
    FieldSchema,
    FieldType,
    MappingSpec,
    SchemaCatalog,
)


def _public_dns(host: str, port: int, type: int = 0) -> list[tuple[Any, ...]]:
    return [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("93.184.216.34", port))]


def test_multihop_grandparent_parent_child_self_heal_and_parity(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """3-level Grandparent -> Parent -> multiple Children unblocks all levels to 100% parity."""
    monkeypatch.setenv("GTADX_LLM_PROVIDER", "deterministic")
    src_db = tmp_path / "src_3hop.sqlite"
    tgt_db = tmp_path / "tgt_3hop.sqlite"

    sc = sqlite3.connect(str(src_db))
    sc.executescript(
        """
        CREATE TABLE orgs (id INTEGER PRIMARY KEY, name TEXT NOT NULL, budget REAL NOT NULL);
        CREATE TABLE departments (
            id INTEGER PRIMARY KEY,
            name TEXT NOT NULL,
            org_id INTEGER REFERENCES orgs(id),
            dept_budget REAL NOT NULL
        );
        CREATE TABLE employees (
            id INTEGER PRIMARY KEY,
            full_name TEXT NOT NULL,
            dept_id INTEGER REFERENCES departments(id),
            salary REAL NOT NULL
        );
        INSERT INTO orgs VALUES (1, 'GoodOrg', 1000.0), (2, 'BadOrg', -500.0);
        INSERT INTO departments VALUES
            (10, 'Eng', 1, 300.0),
            (20, 'Ops', 2, 200.0),
            (21, 'QA', 2, 150.0);
        INSERT INTO employees VALUES
            (100, 'Alice', 10, 90.0),
            (101, 'Bob', 20, 80.0),
            (102, 'Carol', 20, 85.0),
            (103, 'Dave', 21, 75.0);
        """
    )
    sc.commit()
    sc.close()

    tc = sqlite3.connect(str(tgt_db))
    tc.executescript(
        """
        CREATE TABLE orgs (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            name TEXT NOT NULL,
            budget REAL NOT NULL CHECK (budget >= 0)
        );
        CREATE TABLE departments (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            name TEXT NOT NULL,
            org_id INTEGER REFERENCES orgs(id),
            dept_budget REAL NOT NULL
        );
        CREATE TABLE employees (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            full_name TEXT NOT NULL,
            dept_id INTEGER REFERENCES departments(id),
            salary REAL NOT NULL
        );
        """
    )
    tc.commit()
    tc.close()

    mgr = ControlPlaneManager(state_db_path=tmp_path / "state_3hop.sqlite")
    try:
        with TestClient(create_control_plane_app(mgr)) as client:
            assert (
                client.post(
                    "/connections",
                    json={
                        "conn_id": "src",
                        "role": "source",
                        "protocol": "sql",
                        "endpoint_url": f"sqlite:///{src_db}",
                    },
                ).status_code
                == 200
            )
            assert (
                client.post(
                    "/connections",
                    json={
                        "conn_id": "tgt",
                        "role": "target",
                        "protocol": "sql",
                        "endpoint_url": f"sqlite:///{tgt_db}",
                    },
                ).status_code
                == 200
            )

            mapping = MappingSpec(
                entities=[
                    EntityMapping(
                        source_entity="orgs",
                        target_entity="orgs",
                        numeric_reconcile_fields=["budget"],
                        field_mappings=[
                            FieldMapping(source_field="name", target_field="name"),
                            FieldMapping(source_field="budget", target_field="budget"),
                        ],
                    ),
                    EntityMapping(
                        source_entity="departments",
                        target_entity="departments",
                        numeric_reconcile_fields=["dept_budget"],
                        field_mappings=[
                            FieldMapping(source_field="name", target_field="name"),
                            FieldMapping(source_field="org_id", target_field="org_id"),
                            FieldMapping(source_field="dept_budget", target_field="dept_budget"),
                        ],
                    ),
                    EntityMapping(
                        source_entity="employees",
                        target_entity="employees",
                        numeric_reconcile_fields=["salary"],
                        field_mappings=[
                            FieldMapping(source_field="full_name", target_field="full_name"),
                            FieldMapping(source_field="dept_id", target_field="dept_id"),
                            FieldMapping(source_field="salary", target_field="salary"),
                        ],
                    ),
                ]
            )

            client.post(
                "/runs",
                json={
                    "run_id": "hop3",
                    "source_conn_id": "src",
                    "target_conn_id": "tgt",
                    "mapping": mapping.model_dump(mode="json"),
                    "auto_approve": False,
                },
            )
            for gate in ("schema_approval", "hygiene_approval", "execution_approval"):
                h = client.get(f"/runs/hop3/gates/{gate}").json()["artifact_hash"]
                assert (
                    client.post(
                        "/runs/hop3/approve",
                        json={"gate": gate, "approver": "op", "expected_artifact_hash": h},
                    ).status_code
                    == 200
                )
                r = client.post("/runs/hop3/resume", json={"auto_approve": False})

            assert r.json()["state"] == "QUARANTINE_REVIEW"
            assert r.json()["quarantined_count"] == 1
            assert r.json()["blocked_count"] == 5

            prop = client.post("/runs/hop3/self-heal/propose").json()
            client.post(
                "/runs/hop3/approve",
                json={
                    "gate": "quarantine_resolution",
                    "approver": "op",
                    "expected_artifact_hash": prop["artifact_hash"],
                },
            )
            heal = client.post("/runs/hop3/self-heal/apply", json={"auto_approve": False}).json()
            assert heal == {
                "repaired_succeeded": 1,
                "still_quarantined": 0,
                "unblocked_succeeded": 5,
            }

            summary = client.get("/runs/hop3").json()
            assert summary["state"] == "COMPLETED"
            assert summary["reconciliation"]["passed"] is True
            assert summary["record_counts"].get("BLOCKED_ON_PARENT", 0) == 0
            assert summary["record_counts"].get("SUCCEEDED", 0) == 9
    finally:
        mgr.close()


def test_blocked_on_parent_with_deferred_self_fk_preserves_manager_on_self_heal(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """REGRESSION: Unblocking BLOCKED_ON_PARENT with deferred FKs must replay Phase 2 patch."""
    monkeypatch.setenv("GTADX_LLM_PROVIDER", "deterministic")
    src_db = tmp_path / "src_cc.sqlite"
    tgt_db = tmp_path / "tgt_cc.sqlite"

    sc = sqlite3.connect(str(src_db))
    sc.executescript(
        """
        CREATE TABLE departments (id INTEGER PRIMARY KEY, name TEXT NOT NULL, budget REAL NOT NULL);
        CREATE TABLE employees (
            id INTEGER PRIMARY KEY,
            full_name TEXT NOT NULL,
            dept_id INTEGER REFERENCES departments(id),
            manager_id INTEGER REFERENCES employees(id)
        );
        INSERT INTO departments VALUES (1, 'Eng', 1000.0), (2, 'Ops', -100.0);
        INSERT INTO employees VALUES
            (10, 'Alice', 1, NULL),
            (11, 'Bob', 2, 10),
            (12, 'Carol', 2, 11);
        """
    )
    sc.commit()
    sc.close()

    tc = sqlite3.connect(str(tgt_db))
    tc.executescript(
        """
        CREATE TABLE departments (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            name TEXT NOT NULL,
            budget REAL NOT NULL CHECK (budget >= 0)
        );
        CREATE TABLE employees (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            full_name TEXT NOT NULL,
            dept_id INTEGER REFERENCES departments(id),
            manager_id INTEGER REFERENCES employees(id)
        );
        """
    )
    tc.commit()
    tc.close()

    mgr = ControlPlaneManager(state_db_path=tmp_path / "state_cc.sqlite")
    try:
        with TestClient(create_control_plane_app(mgr)) as client:
            client.post(
                "/connections",
                json={
                    "conn_id": "src",
                    "role": "source",
                    "protocol": "sql",
                    "endpoint_url": f"sqlite:///{src_db}",
                },
            )
            client.post(
                "/connections",
                json={
                    "conn_id": "tgt",
                    "role": "target",
                    "protocol": "sql",
                    "endpoint_url": f"sqlite:///{tgt_db}",
                },
            )
            mapping = MappingSpec(
                entities=[
                    EntityMapping(
                        source_entity="departments",
                        target_entity="departments",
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
                            FieldMapping(source_field="manager_id", target_field="manager_id"),
                        ],
                    ),
                ]
            )
            client.post(
                "/runs",
                json={
                    "run_id": "cc",
                    "source_conn_id": "src",
                    "target_conn_id": "tgt",
                    "mapping": mapping.model_dump(mode="json"),
                    "auto_approve": False,
                },
            )
            for gate in ("schema_approval", "hygiene_approval", "execution_approval"):
                h = client.get(f"/runs/cc/gates/{gate}").json()["artifact_hash"]
                client.post(
                    "/runs/cc/approve",
                    json={"gate": gate, "approver": "op", "expected_artifact_hash": h},
                )
                client.post("/runs/cc/resume", json={"auto_approve": False})

            prop = client.post("/runs/cc/self-heal/propose").json()
            client.post(
                "/runs/cc/approve",
                json={
                    "gate": "quarantine_resolution",
                    "approver": "op",
                    "expected_artifact_hash": prop["artifact_hash"],
                },
            )
            heal = client.post("/runs/cc/self-heal/apply", json={"auto_approve": False}).json()
            assert heal == {
                "repaired_succeeded": 1,
                "still_quarantined": 0,
                "unblocked_succeeded": 2,
            }

        chk = sqlite3.connect(str(tgt_db))
        by_name = {
            name: (eid, dept_id, mgr_id)
            for eid, name, dept_id, mgr_id in chk.execute(
                "SELECT id, full_name, dept_id, manager_id FROM employees"
            ).fetchall()
        }
        chk.close()
        assert by_name["Bob"][2] == by_name["Alice"][0]
        assert by_name["Carol"][2] == by_name["Bob"][0]
    finally:
        mgr.close()


@pytest.mark.asyncio
async def test_file_export_formula_whitespace_and_newline_and_synthetic_pk_rollback() -> None:
    """Verify tab/CR/LF formula escaping, negative float preservation, and synthetic PK rollback."""
    assert sanitize_formula_cell("\t=1+1") == "'\t=1+1"
    assert sanitize_formula_cell("\r+1+1") == "'\r+1+1"
    assert sanitize_formula_cell(" \t\r-1+1") == "' \t\r-1+1"
    assert sanitize_formula_cell("\t@SUM(1,2)") == "'\t@SUM(1,2)"
    assert sanitize_formula_cell(-42.5) == -42.5
    assert sanitize_formula_cell("-1+1") == "'-1+1"
    # REGRESSION: leading LF / CRLF must also be escaped against CSV/Excel formula injection
    assert sanitize_formula_cell("\n=1+1") == "'\n=1+1"
    assert sanitize_formula_cell("\r\n=1+1") == "'\r\n=1+1"

    src_cat = SchemaCatalog(
        system_name="src",
        protocol="file_upload",
        entities={
            "items": EntitySchema(
                name="items",
                primary_key="__row_id",
                fields=[
                    FieldSchema(name="__row_id", field_type=FieldType.STRING, is_primary_key=True),
                    FieldSchema(name="note", field_type=FieldType.STRING),
                    FieldSchema(name="amount", field_type=FieldType.FLOAT64),
                    FieldSchema(name="parent_ref", field_type=FieldType.STRING),
                ],
            )
        },
    )
    exp = FileExportConnector(system_name="probe_exp", export_format="xlsx")
    try:
        exp.configure_from_source(src_cat)
        batch = pa.Table.from_pylist(
            [
                {"__source_id": "1", "note": "\t=1+1", "amount": -42.5, "parent_ref": None},
                {"__source_id": "2", "note": "-1+1", "amount": 10.0, "parent_ref": None},
            ]
        )
        ins = await exp.write_batch("items", batch, mode="insert", id_field="__row_id")
        assert [r.status for r in ins] == ["SUCCEEDED", "SUCCEEDED"]
        await exp.write_batch(
            "items",
            pa.Table.from_pylist(
                [{"__source_id": "1", "__row_id": ins[0].target_id, "parent_ref": "2"}]
            ),
            mode="patch",
            id_field="__row_id",
        )
        xlsx_bytes, _, _ = exp.export_bytes(fmt="xlsx")
        wb = openpyxl.load_workbook(io.BytesIO(xlsx_bytes))
        raw_rows = list(wb["items"].iter_rows(values_only=False))
        assert raw_rows[1][1].value == -42.5
        assert raw_rows[2][0].value == "-1+1"
        assert raw_rows[2][0].data_type == "s"
        assert raw_rows[2][0].number_format == "@"
        assert raw_rows[2][0].quotePrefix is True

        csv_bytes, _, _ = exp.export_bytes(fmt="csv")
        csv_rows = list(csv.reader(io.StringIO(csv_bytes.decode("utf-8"))))
        assert csv_rows[1][0] == "'\t=1+1"

        await exp.compensate(
            "items",
            action="patch_null",
            target_id=ins[0].target_id,
            patch_fields={"parent_ref": "2"},
        )
        first_batch = await anext(exp.read_batches("items"))
        assert first_batch.to_pylist()[0]["parent_ref"] is None

        await exp.compensate("items", action="delete", target_id=ins[0].target_id)
        assert exp.row_count("items") == 1
    finally:
        exp.close()


def test_probe_graphql_auto_detect_and_plain_english_step_detail(tmp_path: Path) -> None:
    """REGRESSION: Auto-probe detecting /graphql must discover (200) without 'introspect'."""

    async def gql_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/graphql" and request.method == "POST":
            return httpx.Response(
                200,
                json={
                    "data": {
                        "__schema": {
                            "queryType": {"name": "Query"},
                            "mutationType": None,
                            "subscriptionType": None,
                            "types": [
                                {"kind": "OBJECT", "name": "Query", "fields": []},
                                {
                                    "kind": "OBJECT",
                                    "name": "Account",
                                    "fields": [
                                        {
                                            "name": "id",
                                            "type": {
                                                "kind": "NON_NULL",
                                                "name": None,
                                                "ofType": {
                                                    "kind": "SCALAR",
                                                    "name": "ID",
                                                    "ofType": None,
                                                },
                                            },
                                        },
                                        {
                                            "name": "name",
                                            "type": {
                                                "kind": "SCALAR",
                                                "name": "String",
                                                "ofType": None,
                                            },
                                        },
                                    ],
                                },
                            ],
                        }
                    }
                },
            )
        return httpx.Response(404)

    mgr = ControlPlaneManager(
        state_db_path=tmp_path / "gql_probe.sqlite",
        transport_override=httpx.MockTransport(gql_handler),
        resolver=_public_dns,
    )
    try:
        with TestClient(create_control_plane_app(mgr)) as client:
            resp = client.post(
                "/connections/probe",
                json={"protocol": "auto", "endpoint_url": "https://api.example.com"},
            )
            assert resp.status_code == 200, resp.text
            body = resp.json()
            assert body["status"] == "connected"
            assert body["detected_protocol"] == "graphql"
            assert "introspect" not in body["steps"][1]["detail"].lower()
    finally:
        mgr.close()


@pytest.mark.parametrize(
    ("protocol", "extra"),
    [
        ("auto", {}),
        ("openapi3", {}),
        ("odata", {}),
        ("graphql", {}),
        ("yaml_profile", {"profile_template": "salesforce_bulk_v2"}),
    ],
)
def test_probe_redirect_loopback_and_html_sso_across_all_protocols(
    tmp_path: Path, protocol: str, extra: dict[str, str]
) -> None:
    """302->127.0.0.1 returns 400 and 200 text/html never reports connected across all protocols."""

    async def redir_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(302, headers={"Location": "http://127.0.0.1/"})

    mgr_r = ControlPlaneManager(
        state_db_path=tmp_path / f"r_{protocol}.sqlite",
        transport_override=httpx.MockTransport(redir_handler),
        resolver=_public_dns,
    )
    try:
        with TestClient(create_control_plane_app(mgr_r)) as client:
            resp = client.post(
                "/connections/probe",
                json={
                    "protocol": protocol,
                    "endpoint_url": "https://partner.example.com/api",
                    "allow_private_network": False,
                    **extra,
                },
            )
            assert resp.status_code == 400
            assert resp.json()["code"] == "SSRF_BLOCKED"
    finally:
        mgr_r.close()

    async def html_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            headers={"Content-Type": "text/html; charset=utf-8"},
            text="<html><body><form>SSO Login</form></body></html>",
        )

    mgr_h = ControlPlaneManager(
        state_db_path=tmp_path / f"h_{protocol}.sqlite",
        transport_override=httpx.MockTransport(html_handler),
        resolver=_public_dns,
    )
    try:
        with TestClient(create_control_plane_app(mgr_h)) as client:
            resp = client.post(
                "/connections/probe",
                json={
                    "protocol": protocol,
                    "endpoint_url": "https://sso.example.com/api",
                    "allow_private_network": False,
                    **extra,
                },
            )
            assert resp.status_code == 401
            assert resp.json().get("status") != "connected"
    finally:
        mgr_h.close()
