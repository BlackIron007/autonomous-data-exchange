"""Unit tests for 3-step live probe, SQL URI SSRF validation, FileExport, and self-heal replay."""

from __future__ import annotations

import asyncio
import csv
import io
import socket
import sqlite3
import time
from pathlib import Path
from typing import Any

import httpx
import openpyxl
import pyarrow as pa
import pytest
from fastapi.testclient import TestClient

from gtadx.api.app import create_control_plane_app
from gtadx.api.manager import ControlPlaneManager
from gtadx.api.models import RegisterConnectionRequest
from gtadx.connectors.base import WriteEvidence, WriteOperationResult
from gtadx.connectors.file_export import FileExportConnector, sanitize_formula_cell
from gtadx.engine.state import RecordStatus
from gtadx.hitl.gates import GateName, RunState
from gtadx.schema.ir import (
    EntityMapping,
    EntitySchema,
    FieldMapping,
    FieldSchema,
    FieldType,
    ForeignKeyEdge,
    MappingSpec,
    SchemaCatalog,
    SideEffectDescriptor,
)
from gtadx.security.ssrf import (
    SSRFBlockedError,
    validate_sql_uri,
)


def _public_dns(host: str, port: int, type: int = 0) -> list[tuple[Any, ...]]:
    return [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("93.184.216.34", port))]


def _failing_dns(host: str, port: int, type: int = 0) -> list[tuple[Any, ...]]:
    raise socket.gaierror(11001, "getaddrinfo failed")


def _private_dns(host: str, port: int, type: int = 0) -> list[tuple[Any, ...]]:
    return [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("169.254.169.254", port))]


def _seed_sqlite(db_path: Path) -> str:
    conn = sqlite3.connect(str(db_path))
    conn.executescript(
        """
        CREATE TABLE accounts (
            id INTEGER PRIMARY KEY,
            name TEXT NOT NULL,
            revenue REAL
        );
        INSERT INTO accounts VALUES (1, 'Acme Corp', 1200.0);
        INSERT INTO accounts VALUES (2, 'Globex', 800.0);
        """
    )
    conn.commit()
    conn.close()
    return f"sqlite:///{db_path}"


def test_validate_sql_uri_blocks_private_ip_and_missing_source_sqlite(tmp_path: Path) -> None:
    with pytest.raises(SSRFBlockedError):
        validate_sql_uri("postgresql://user:pass@169.254.169.254:5432/prod")

    with pytest.raises(SSRFBlockedError):
        validate_sql_uri(
            "postgresql://user:pass@rebind.example.com:5432/prod",
            resolver=_private_dns,
        )

    assert (
        validate_sql_uri(
            "postgresql://user:pass@127.0.0.1:5432/dev",
            allow_private_network=True,
        )
        == "postgresql://user:pass@127.0.0.1:5432/dev"
    )

    missing_db = tmp_path / "does_not_exist.sqlite"
    with pytest.raises(FileNotFoundError):
        validate_sql_uri(f"sqlite:///{missing_db}", must_exist_sqlite=True)
    # Critical: no silent 0-table ghost file created on disk!
    assert not missing_db.exists()

    existing_uri = _seed_sqlite(tmp_path / "valid.sqlite")
    expected_posix_uri = f"sqlite:///{(tmp_path / 'valid.sqlite').as_posix()}"
    assert validate_sql_uri(existing_uri, must_exist_sqlite=True) == expected_posix_uri
    assert validate_sql_uri("sqlite:///:memory:", must_exist_sqlite=True) == "sqlite:///:memory:"


def test_probe_missing_source_sqlite_returns_400_without_ghost_file(tmp_path: Path) -> None:
    mgr = ControlPlaneManager(state_db_path=tmp_path / "state.sqlite")
    app = create_control_plane_app(mgr)
    missing_path = tmp_path / "ghost_check.sqlite"

    with TestClient(app) as client:
        resp = client.post(
            "/connections/probe",
            json={
                "role": "source",
                "protocol": "sql",
                "endpoint_url": f"sqlite:///{missing_path}",
            },
        )
    mgr.close()

    assert resp.status_code == 400
    body = resp.json()
    assert body["code"] == "SQLITE_FILE_NOT_FOUND"
    assert "error_title" in body and "plain_english_reason" in body and "detail" in body
    assert body["steps"][0]["status"] == "failed"
    assert not missing_path.exists()


def test_probe_private_sql_uri_returns_400(tmp_path: Path) -> None:
    mgr = ControlPlaneManager(state_db_path=tmp_path / "state.sqlite", resolver=_public_dns)
    app = create_control_plane_app(mgr)
    with TestClient(app) as client:
        resp = client.post(
            "/connections/probe",
            json={
                "role": "source",
                "protocol": "sql",
                "endpoint_url": "postgresql://admin:secret@169.254.169.254:5432/erp",
                "allow_private_network": False,
            },
        )
    mgr.close()
    assert resp.status_code == 400
    assert resp.json()["code"] == "SSRF_BLOCKED"
    assert "secret" not in resp.text


def test_probe_dns_resolution_error_returns_502(tmp_path: Path) -> None:
    mgr = ControlPlaneManager(state_db_path=tmp_path / "state.sqlite", resolver=_failing_dns)
    app = create_control_plane_app(mgr)
    with TestClient(app) as client:
        resp = client.post(
            "/connections/probe",
            json={
                "protocol": "auto",
                "endpoint_url": "https://nonexistent.invalid/api",
            },
        )
    mgr.close()

    assert resp.status_code == 502
    body = resp.json()
    assert body["code"] == "DNS_RESOLUTION_FAILED"
    assert body["steps"][0]["name"] == "Network Reachability"
    assert body["steps"][0]["status"] == "failed"
    assert body["detail"] == body["plain_english_reason"]


def test_probe_timeout_returns_504_within_budget(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from gtadx.connectors import probe as probe_mod

    monkeypatch.setattr(probe_mod, "_PROBE_OVERALL_SECONDS", 1.0)

    async def slow_handler(request: httpx.Request) -> httpx.Response:
        await asyncio.sleep(5.0)
        return httpx.Response(200, json={})

    mgr = ControlPlaneManager(
        state_db_path=tmp_path / "state.sqlite",
        transport_override=httpx.MockTransport(slow_handler),
        resolver=_public_dns,
    )
    app = create_control_plane_app(mgr)
    t0 = time.monotonic()
    with TestClient(app) as client:
        resp = client.post(
            "/connections/probe",
            json={
                "protocol": "auto",
                "endpoint_url": "https://slow.example.com",
            },
        )
    elapsed = time.monotonic() - t0
    mgr.close()

    assert resp.status_code == 504
    assert elapsed <= 2.5
    assert resp.json()["code"] == "TIMEOUT"


@pytest.mark.parametrize("status_code", [401, 403])
def test_probe_auth_gated_returns_auth_required_never_connected(
    tmp_path: Path, status_code: int
) -> None:
    async def auth_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            status_code,
            headers={
                "WWW-Authenticate": 'Bearer realm="api"',
                "Sforce-Limit-Info": "api-usage=1/100",
            },
            json={"error": "unauthorized"},
        )

    mgr = ControlPlaneManager(
        state_db_path=tmp_path / "state.sqlite",
        transport_override=httpx.MockTransport(auth_handler),
        resolver=_public_dns,
    )
    app = create_control_plane_app(mgr)
    with TestClient(app) as client:
        resp = client.post(
            "/connections/probe",
            json={
                "protocol": "auto",
                "endpoint_url": "https://crm.example.com",
            },
        )
    mgr.close()

    assert resp.status_code == status_code
    body = resp.json()
    assert body["code"] == "AUTH_REQUIRED"
    assert body.get("status") != "connected"
    assert body["steps"][2]["name"] == "Auth & Discovery"
    assert body["steps"][2]["status"] == ("action_required" if status_code == 401 else "failed")


def test_probe_redirect_hop_ssrf_returns_400(tmp_path: Path) -> None:
    async def redirect_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            302,
            headers={"Location": "http://169.254.169.254/latest/meta-data/"},
        )

    mgr = ControlPlaneManager(
        state_db_path=tmp_path / "state.sqlite",
        transport_override=httpx.MockTransport(redirect_handler),
        resolver=_public_dns,
    )
    app = create_control_plane_app(mgr)
    with TestClient(app) as client:
        resp = client.post(
            "/connections/probe",
            json={
                "protocol": "auto",
                "endpoint_url": "https://partner.example.com",
            },
        )
    mgr.close()

    assert resp.status_code == 400
    assert resp.json()["code"] == "SSRF_BLOCKED"


def test_probe_html_login_page_rejected_never_connected(tmp_path: Path) -> None:
    async def html_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            headers={"Content-Type": "text/html; charset=utf-8"},
            text="<!DOCTYPE html><html><body><form>Sign In</form></body></html>",
        )

    mgr = ControlPlaneManager(
        state_db_path=tmp_path / "state.sqlite",
        transport_override=httpx.MockTransport(html_handler),
        resolver=_public_dns,
    )
    app = create_control_plane_app(mgr)
    with TestClient(app) as client:
        resp = client.post(
            "/connections/probe",
            json={
                "protocol": "auto",
                "endpoint_url": "https://sso.example.com",
            },
        )
        assert resp.status_code == 401
        assert resp.json()["code"] == "AUTH_REQUIRED"

        # Also verify explicit yaml_profile performs live HTTP check and rejects 401/HTML
        resp_yaml = client.post(
            "/connections/probe",
            json={
                "protocol": "yaml_profile",
                "profile_template": "salesforce_bulk_v2",
                "endpoint_url": "https://sso.example.com",
            },
        )
        assert resp_yaml.status_code == 401
        assert resp_yaml.json()["code"] == "AUTH_REQUIRED"
    mgr.close()


def test_probe_sap_odata_profile_routes_to_odata_connector(tmp_path: Path) -> None:
    csdl = b"""<?xml version="1.0" encoding="utf-8"?>
    <edmx:Edmx Version="4.0" xmlns:edmx="http://docs.oasis-open.org/odata/ns/edmx">
      <edmx:DataServices>
        <Schema Namespace="API_BUSINESS_PARTNER" xmlns="http://docs.oasis-open.org/odata/ns/edm">
          <EntityType Name="A_BusinessPartner">
            <Key><PropertyRef Name="BusinessPartner"/></Key>
            <Property Name="BusinessPartner" Type="Edm.String" Nullable="false"/>
            <Property Name="BusinessPartnerFullName" Type="Edm.String"/>
          </EntityType>
          <EntityContainer Name="Container">
            <EntitySet
              Name="A_BusinessPartner"
              EntityType="API_BUSINESS_PARTNER.A_BusinessPartner"
            />
          </EntityContainer>
        </Schema>
      </edmx:DataServices>
    </edmx:Edmx>"""

    async def sap_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/$metadata"):
            return httpx.Response(
                200,
                headers={"Content-Type": "application/xml", "OData-Version": "4.0"},
                content=csdl,
            )
        return httpx.Response(404)

    mgr = ControlPlaneManager(
        state_db_path=tmp_path / "state.sqlite",
        transport_override=httpx.MockTransport(sap_handler),
        resolver=_public_dns,
    )
    app = create_control_plane_app(mgr)
    with TestClient(app) as client:
        resp = client.post(
            "/connections/probe",
            json={
                "conn_id": "sap_src",
                "protocol": "yaml_profile",
                "profile_template": "sap_s4hana_odata_v4",
                "endpoint_url": "https://sap.example.com/odata",
            },
        )
    mgr.close()

    assert resp.status_code == 200
    body = resp.json()
    assert body["status"] == "connected"
    assert body["detected_protocol"] == "odata"
    assert body["entity_count"] == 1
    assert body["entities"][0]["name"] == "A_BusinessPartner"


@pytest.mark.asyncio
async def test_file_export_connector_sanitizes_formulas_writes_patches_and_compensates() -> None:
    assert sanitize_formula_cell("=CMD|' /C calc'!A0") == "'=CMD|' /C calc'!A0"
    assert sanitize_formula_cell("  \t+1+1") == "'  \t+1+1"
    assert sanitize_formula_cell("-SUM(A1:A2)") == "'-SUM(A1:A2)"
    assert sanitize_formula_cell("@SUM(1,2)") == "'@SUM(1,2)"
    assert sanitize_formula_cell(42.5) == 42.5
    assert sanitize_formula_cell(-12) == -12

    src_cat = SchemaCatalog(
        system_name="src",
        protocol="file_upload",
        entities={
            "employees": EntitySchema(
                name="employees",
                primary_key="EMP_ID",
                fields=[
                    FieldSchema(
                        name="EMP_ID",
                        field_type=FieldType.STRING,
                        nullable=False,
                        is_primary_key=True,
                        is_auto_number=True,
                        read_only=True,
                    ),
                    FieldSchema(name="full_name", field_type=FieldType.STRING, nullable=False),
                    FieldSchema(name="salary", field_type=FieldType.FLOAT64, nullable=True),
                    FieldSchema(name="manager_id", field_type=FieldType.STRING, nullable=True),
                ],
            )
        },
    )
    exp = FileExportConnector(system_name="cleaned_staff", export_format="xlsx")
    try:
        tgt_cat = exp.configure_from_source(src_cat)
        emp_schema = tgt_cat.entities["employees"]
        assert all(not f.read_only for f in emp_schema.fields)
        assert emp_schema.primary_key == "EMP_ID"

        # Insert with extra column (custom field evolution) and formula payload
        batch = pa.Table.from_pylist(
            [
                {
                    "__source_id": "E1",
                    "EMP_ID": "E1",
                    "full_name": '=HYPERLINK("http://evil","Click")',
                    "salary": 95000.0,
                    "manager_id": None,
                    "custom_tag": "+vip",
                },
                {
                    "__source_id": "E2",
                    "EMP_ID": "E2",
                    "full_name": "Alice",
                    "salary": 88000.0,
                    "manager_id": None,
                    "custom_tag": "core",
                },
            ]
        )
        res = await exp.write_batch("employees", batch, mode="insert", id_field="EMP_ID")
        assert [r.status for r in res] == ["SUCCEEDED", "SUCCEEDED"]

        # Patch cyclic manager_id
        patch_res = await exp.write_batch(
            "employees",
            pa.Table.from_pylist([{"__source_id": "E1", "EMP_ID": "E1", "manager_id": "E2"}]),
            mode="patch",
            id_field="EMP_ID",
        )
        assert patch_res[0].status == "SUCCEEDED"

        # Verify read_batches strips internal columns
        read_tbls = [t async for t in exp.read_batches("employees")]
        assert len(read_tbls) == 1
        assert "__source_id" not in read_tbls[0].column_names
        assert read_tbls[0].num_rows == 2

        # Export XLSX & verify formula escaping + native numeric cells
        xlsx_bytes, mime, fname = exp.export_bytes(fmt="xlsx")
        assert fname == "cleaned_staff.xlsx"
        assert "spreadsheetml" in mime
        wb = openpyxl.load_workbook(io.BytesIO(xlsx_bytes))
        ws = wb["employees"]
        raw_rows = list(ws.iter_rows(values_only=False))
        assert tuple(c.value for c in raw_rows[0]) == (
            "EMP_ID",
            "full_name",
            "salary",
            "manager_id",
            "custom_tag",
        )
        e1_cells = next(r for r in raw_rows[1:] if r[0].value == "E1")
        assert e1_cells[1].value == '=HYPERLINK("http://evil","Click")'
        assert e1_cells[1].data_type == "s"
        assert e1_cells[1].number_format == "@"
        assert e1_cells[1].quotePrefix is True
        assert e1_cells[2].value == 95000.0
        assert e1_cells[3].value == "E2"
        assert e1_cells[4].value == "+vip"
        assert e1_cells[4].data_type == "s"
        assert e1_cells[4].quotePrefix is True

        # Export CSV & verify formula escaping
        csv_bytes, csv_mime, _ = exp.export_bytes(fmt="csv")
        assert "text/csv" in csv_mime
        parsed_csv = list(csv.reader(io.StringIO(csv_bytes.decode("utf-8"))))
        assert parsed_csv[1][1].startswith("'=")

        # Compensate patch_null and delete
        await exp.compensate(
            "employees", action="patch_null", target_id="E1", patch_fields={"manager_id": "E2"}
        )
        await exp.compensate("employees", action="delete", target_id="E2")
        assert exp.row_count("employees") == 1
    finally:
        exp.close()


def test_file_export_reverse_sync_compile_pk_and_export_endpoint(tmp_path: Path) -> None:
    mgr = ControlPlaneManager(state_db_path=tmp_path / "state.sqlite")
    app = create_control_plane_app(mgr)

    with TestClient(app) as client:
        # Register file_export destination FIRST referencing future source conn_id
        reg_tgt = client.post(
            "/connections",
            json={
                "conn_id": "tgt_export",
                "protocol": "file_export",
                "endpoint_url": "export://tgt_export.xlsx",
                "export_format": "xlsx",
                "target_mirror_conn_id": "src_csv",
            },
        )
        assert reg_tgt.status_code == 200

        # Now upload source CSV -> should auto-sync tgt_export schema
        csv_payload = b"EMP_ID,FULL_NAME,SALARY\nE01,Bob,70000\nE02,Carol,82000\n"
        up_resp = client.post(
            "/connections/upload",
            data={"conn_id": "src_csv"},
            files={"file": ("staff.csv", csv_payload, "text/csv")},
        )
        assert up_resp.status_code == 200

        tgt_ents = client.get("/connections/tgt_export/entities").json()
        assert tgt_ents["total"] == 1
        assert tgt_ents["entities"][0]["name"] == "staff"

        # Compile mapping must pre-populate EMP_ID (business PK) 1:1
        comp = client.post(
            "/mappings/compile",
            json={
                "source_conn_id": "src_csv",
                "source_entity": "staff",
                "target_conn_id": "tgt_export",
                "target_entity": "staff",
            },
        )
        assert comp.status_code == 200
        mapped_targets = {
            fm["target_field"]
            for fm in comp.json()["mapping_spec"]["entities"][0]["field_mappings"]
        }
        assert {"EMP_ID", "FULL_NAME", "SALARY"}.issubset(mapped_targets)

        # Export endpoint returns downloadable xlsx
        dl = client.get("/connections/tgt_export/export?format=xlsx")
        assert dl.status_code == 200
        assert "spreadsheetml" in dl.headers["content-type"]
    mgr.close()


class _HierarchicalValidationTarget:
    """Mock target rejecting negative department budget, enforcing parent FK on employees."""

    def __init__(self) -> None:
        self.departments: dict[str, dict[str, Any]] = {}
        self.employees: dict[str, dict[str, Any]] = {}
        self._seq = 0

    async def discover_schema(self) -> SchemaCatalog:
        return SchemaCatalog(
            system_name="hier_tgt",
            protocol="mock",
            entities={
                "departments": EntitySchema(
                    name="departments",
                    primary_key="id",
                    fields=[
                        FieldSchema(
                            name="id",
                            field_type=FieldType.STRING,
                            is_primary_key=True,
                            is_auto_number=True,
                            read_only=True,
                        ),
                        FieldSchema(name="name", field_type=FieldType.STRING, nullable=False),
                        FieldSchema(name="budget", field_type=FieldType.FLOAT64, nullable=False),
                    ],
                    side_effects=[
                        SideEffectDescriptor(
                            kind="validation_rule",
                            name="positive_budget",
                            entity="departments",
                            severity="medium",
                            description="Budget must be non-negative",
                        )
                    ],
                ),
                "employees": EntitySchema(
                    name="employees",
                    primary_key="id",
                    fields=[
                        FieldSchema(
                            name="id",
                            field_type=FieldType.STRING,
                            is_primary_key=True,
                            is_auto_number=True,
                            read_only=True,
                        ),
                        FieldSchema(name="full_name", field_type=FieldType.STRING, nullable=False),
                        FieldSchema(name="dept_id", field_type=FieldType.STRING, nullable=False),
                    ],
                    foreign_keys=[
                        ForeignKeyEdge(
                            source_entity="employees",
                            source_field="dept_id",
                            target_entity="departments",
                            target_field="id",
                            nullable=False,
                        )
                    ],
                ),
            },
        )

    async def inspect_side_effects(self) -> list[SideEffectDescriptor]:
        return (await self.discover_schema()).entities["departments"].side_effects

    async def read_batches(self, entity: str, *, batch_size: int = 1000):
        rows = list((self.departments if entity == "departments" else self.employees).values())
        if rows:
            yield pa.Table.from_pylist(rows)

    async def write_batch(
        self,
        entity: str,
        batch: pa.Table,
        *,
        mode: str,
        id_field: str = "id",
        source_id_field: str = "__source_id",
    ) -> list[WriteOperationResult]:
        results: list[WriteOperationResult] = []
        for row in batch.to_pylist():
            sid = str(row.pop(source_id_field))
            if entity == "departments":
                if float(row.get("budget", 0)) < 0:
                    results.append(
                        WriteOperationResult(
                            source_id=sid,
                            status="REJECTED",
                            evidence=WriteEvidence.NOT_APPLIED,
                            error=f"ValidationRule: negative budget '{row.get('budget')}'",
                        )
                    )
                    continue
                self._seq += 1
                tid = f"dept-{self._seq}"
                self.departments[tid] = {"id": tid, **row}
                results.append(
                    WriteOperationResult(source_id=sid, target_id=tid, status="SUCCEEDED")
                )
            else:
                if str(row.get("dept_id")) not in self.departments:
                    results.append(
                        WriteOperationResult(
                            source_id=sid,
                            status="REJECTED",
                            evidence=WriteEvidence.NOT_APPLIED,
                            error="FK parent department missing",
                        )
                    )
                    continue
                self._seq += 1
                tid = f"emp-{self._seq}"
                self.employees[tid] = {"id": tid, **row}
                results.append(
                    WriteOperationResult(source_id=sid, target_id=tid, status="SUCCEEDED")
                )
        return results

    async def compensate(
        self, entity: str, *, action: str, target_id: str, patch_fields=None
    ) -> None:
        store = self.departments if entity == "departments" else self.employees
        if action == "delete":
            store.pop(target_id, None)


@pytest.mark.asyncio
async def test_blocked_on_parent_replay_safety_preview_and_parity_refresh(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GTADX_LLM_PROVIDER", "deterministic")
    db_path = tmp_path / "src_hier.sqlite"
    conn = sqlite3.connect(str(db_path))
    conn.executescript(
        """
        CREATE TABLE src_depts (dept_id TEXT PRIMARY KEY, title TEXT, budget REAL);
        CREATE TABLE src_emps (emp_id TEXT PRIMARY KEY, emp_name TEXT, dept_ref TEXT);
        INSERT INTO src_depts VALUES ('d1', 'Engineering', 1000.0);
        INSERT INTO src_depts VALUES ('d2', 'BrokenDept', -500.0);
        INSERT INTO src_emps VALUES ('e1', 'Alice', 'd1');
        INSERT INTO src_emps VALUES ('e2', 'Bob', 'd2');
        """
    )
    conn.commit()
    conn.close()

    mgr = ControlPlaneManager(state_db_path=tmp_path / "cp.sqlite")
    mgr.register_connection(
        RegisterConnectionRequest(
            conn_id="src_sql",
            protocol="sql",
            endpoint_url=f"sqlite:///{db_path}",
            role="source",
        )
    )
    target = _HierarchicalValidationTarget()
    from gtadx.api.models import ConnectionSummary

    mgr.register_injected_connector(
        "tgt_mock",
        target,
        summary=ConnectionSummary(
            conn_id="tgt_mock", protocol="openapi3", endpoint_url="http://mock"
        ),
    )

    mapping = MappingSpec(
        entities=[
            EntityMapping(
                source_entity="src_depts",
                target_entity="departments",
                field_mappings=[
                    FieldMapping(source_field="title", target_field="name"),
                    FieldMapping(source_field="budget", target_field="budget"),
                ],
                numeric_reconcile_fields=["budget"],
            ),
            EntityMapping(
                source_entity="src_emps",
                target_entity="employees",
                field_mappings=[
                    FieldMapping(source_field="emp_name", target_field="full_name"),
                    FieldMapping(source_field="dept_ref", target_field="dept_id"),
                ],
            ),
        ]
    )

    # Start run and pause at Gate 2 to test /runs/{id}/safety-preview
    res1 = await mgr.start_or_resume_run(
        run_id="hier-run",
        source_conn_id="src_sql",
        target_conn_id="tgt_mock",
        mapping=mapping,
        auto_approve=False,
    )
    assert res1.state == RunState.AWAITING_SCHEMA_APPROVAL
    mgr.approve_gate(run_id="hier-run", gate=GateName.SCHEMA_APPROVAL, approver="tester")
    res2 = await mgr.resume_existing_run("hier-run", auto_approve=False)
    assert res2.state == RunState.AWAITING_HYGIENE_APPROVAL

    preview = await mgr.get_safety_preview("hier-run")
    assert preview.run_id == "hier-run"
    assert preview.estimated_inserts == {"departments": 2, "employees": 2}
    assert len(preview.sequence_findings) == 2
    assert len(preview.side_effects) == 1

    # Approve Gate 2 and Gate 3 -> d2 quarantined, e2 BLOCKED_ON_PARENT
    mgr.approve_gate(run_id="hier-run", gate=GateName.HYGIENE_APPROVAL, approver="tester")
    res3 = await mgr.resume_existing_run("hier-run", auto_approve=False)
    assert res3.state == RunState.AWAITING_EXECUTION_APPROVAL
    mgr.approve_gate(run_id="hier-run", gate=GateName.EXECUTION_APPROVAL, approver="tester")
    res4 = await mgr.resume_existing_run("hier-run", auto_approve=False)

    assert res4.state == RunState.QUARANTINE_REVIEW
    assert res4.quarantined_count == 1
    assert res4.blocked_count == 1
    assert res4.succeeded_count == 2

    # Self-heal propose + apply -> d2 repaired, e2 topologically unblocked & replayed!
    plan = await mgr.propose_self_heal("hier-run")
    assert len(plan.proposals) == 1
    mgr.approve_gate(run_id="hier-run", gate=GateName.QUARANTINE_RESOLUTION, approver="tester")
    heal_summary = await mgr.apply_self_heal("hier-run")
    assert heal_summary == {
        "repaired_succeeded": 1,
        "still_quarantined": 0,
        "unblocked_succeeded": 1,
    }
    assert len(target.departments) == 2
    assert len(target.employees) == 2

    # Run transitions to COMPLETED and ParityReconciler refreshed to 100% passed!
    summary = mgr.get_run_summary("hier-run")
    assert summary["state"] == RunState.COMPLETED.value
    assert summary["reconciliation"]["passed"] is True
    assert summary["record_counts"].get(RecordStatus.BLOCKED_ON_PARENT.value, 0) == 0
    assert summary["record_counts"].get(RecordStatus.SUCCEEDED.value, 0) == 4
    mgr.close()


def test_probe_hanging_dns_times_out_at_504_and_failed_probe_not_registered(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from gtadx.connectors import probe as probe_mod

    monkeypatch.setattr(probe_mod, "_PROBE_OVERALL_SECONDS", 1.0)

    def hanging_dns(host: str, port: int, type: int = 0) -> list[tuple[Any, ...]]:
        time.sleep(3.5)
        return _public_dns(host, port, type)

    mgr = ControlPlaneManager(state_db_path=tmp_path / "dns_hang.sqlite", resolver=hanging_dns)
    try:
        t0 = time.monotonic()
        with TestClient(create_control_plane_app(mgr)) as client:
            resp = client.post(
                "/connections/probe",
                json={
                    "conn_id": "hang_conn",
                    "protocol": "auto",
                    "endpoint_url": "https://hang.example.com/api",
                },
            )
            assert resp.status_code == 504
            assert resp.json()["code"] == "PROBE_TIMEOUT"
            assert time.monotonic() - t0 <= 2.5
            assert client.get("/connections").json() == []
    finally:
        mgr.close()

    # Failed Step 3 probe also must not leave conn_id registered
    async def fail_on_discover_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/openapi.json":
            return httpx.Response(500, json={"error": "boom"})
        return httpx.Response(404)

    mgr2 = ControlPlaneManager(
        state_db_path=tmp_path / "fail_reg.sqlite",
        transport_override=httpx.MockTransport(fail_on_discover_handler),
        resolver=_public_dns,
    )
    try:
        with TestClient(create_control_plane_app(mgr2)) as client:
            resp2 = client.post(
                "/connections/probe",
                json={
                    "conn_id": "broken_oa",
                    "protocol": "openapi3",
                    "endpoint_url": "https://broken.example.com",
                    "register_on_success": True,
                },
            )
            assert resp2.status_code == 502
            assert client.get("/connections").json() == []
    finally:
        mgr2.close()


def test_redact_text_strips_credentialed_uri_in_probe_step_detail(tmp_path: Path) -> None:
    from gtadx.security.redactor import redact_text

    cleaned = redact_text("Failed postgresql://admin:s3cr3tPass@10.0.0.5:5432/erp")
    assert "s3cr3tPass" not in cleaned
    assert "postgresql://***:***@10.0.0.5:5432/erp" in cleaned


def test_probe_invalid_url_port_returns_400(tmp_path: Path) -> None:
    mgr = ControlPlaneManager(state_db_path=tmp_path / "invalid_port.sqlite", resolver=_public_dns)
    try:
        with TestClient(create_control_plane_app(mgr)) as client:
            resp = client.post(
                "/connections/probe",
                json={
                    "protocol": "auto",
                    "endpoint_url": "https://example.com:99999/api",
                },
            )
            assert resp.status_code == 400
            body = resp.json()
            assert body["code"] == "INVALID_URI"
            assert body["steps"][0]["status"] == "failed"
    finally:
        mgr.close()
