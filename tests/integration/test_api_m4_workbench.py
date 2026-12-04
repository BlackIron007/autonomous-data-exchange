"""Integration tests for Milestone 4 Control Plane (LLM settings, upload, schema & X-Ray)."""

from __future__ import annotations

import io

import openpyxl
import pytest
from fastapi.testclient import TestClient

from gtadx.api.app import create_control_plane_app
from gtadx.api.manager import ControlPlaneManager
from gtadx.connectors.base import WriteOperationResult
from gtadx.schema.ir import (
    EntitySchema,
    FieldSchema,
    FieldType,
    SchemaCatalog,
)


class _DummyTargetConnector:
    supports_atomic_graph = True

    def __init__(self) -> None:
        self.catalog = SchemaCatalog(
            system_name="tgt",
            protocol="openapi3",
            entities={
                "Employee__c": EntitySchema(
                    name="Employee__c",
                    primary_key="Id",
                    natural_keys=["Emp_Code__c"],
                    fields=[
                        FieldSchema(
                            name="Id",
                            field_type=FieldType.STRING,
                            is_primary_key=True,
                            read_only=True,
                        ),
                        FieldSchema(
                            name="Emp_Code__c",
                            field_type=FieldType.STRING,
                            nullable=False,
                            is_external_id=True,
                        ),
                        FieldSchema(
                            name="Full_Name__c",
                            field_type=FieldType.STRING,
                            nullable=False,
                        ),
                        FieldSchema(
                            name="Region__c",
                            field_type=FieldType.STRING,
                        ),
                    ],
                )
            },
        )

    async def discover_schema(self) -> SchemaCatalog:
        return self.catalog

    async def inspect_side_effects(self):
        return []

    async def read_batches(self, entity: str, *, batch_size: int = 1000):
        if False:
            yield None

    async def write_batch(
        self, entity: str, batch, *, mode, id_field="id", source_id_field="__source_id"
    ):
        return [
            WriteOperationResult(source_id=str(i), target_id=f"T-{i}", status="SUCCEEDED")
            for i in range(batch.num_rows)
        ]

    async def compensate(self, entity: str, *, action, target_id: str, patch_fields=None) -> None:
        return None


def _build_xlsx_with_banner() -> bytes:
    wb = openpyxl.Workbook()
    ws = wb.active
    assert ws is not None
    ws.title = "Employees"
    ws.append(["CONFIDENTIAL EXPORT"])
    ws.append(["EMP_CODE", "FIRST_NAME", "LAST_NAME", "COUNTRY", "UPDATED_AT", "ssn"])
    for idx in range(1, 13):
        ws.append(
            [
                f"00{idx:03d}",
                f"User{idx}",
                "Sharma",
                "IN",
                f"2026-06-{idx:02d}",
                f"123-45-{1000 + idx}",
            ]
        )
    ws.append(["TOTAL ROWS: 12"])
    for r in range(3, 15):
        ws[f"A{r}"].number_format = "@"
    buf = io.BytesIO()
    wb.save(buf)
    return buf.getvalue()


def test_m4_llm_settings_file_upload_schema_overlay_and_xray_preview(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("OPENROUTER_API_KEY", "sk-or-secret-998877")
    monkeypatch.setenv("GTADX_ENV", "production")
    monkeypatch.delenv("GTADX_ALLOW_UI_SECRET_INPUT", raising=False)

    mgr = ControlPlaneManager(state_db_path=":memory:")
    tgt = _DummyTargetConnector()
    from gtadx.api.models import ConnectionSummary

    mgr.register_injected_connector(
        "tgt_crm",
        tgt,
        summary=ConnectionSummary(
            conn_id="tgt_crm",
            protocol="openapi3",
            endpoint_url="https://example.salesforce.com",
        ),
    )

    app = create_control_plane_app(mgr)
    with TestClient(app) as client:
        # 1. LLM settings defaults + zero plaintext echo + production secret guard
        llm_get = client.get("/settings/llm")
        assert llm_get.status_code == 200
        data = llm_get.json()
        assert data["provider"] == "openrouter"
        assert data["model"] == "meta-llama/llama-3-8b-instruct"
        assert data["secret_ref"] == "env://OPENROUTER_API_KEY"
        assert data["has_api_key"] is True
        assert "sk-or-secret-998877" not in llm_get.text
        assert data["allow_ui_secret_input"] is False

        # Production rejects raw key submission via UI (HTTP 403)
        raw_blocked = client.post(
            "/settings/llm",
            json={
                "provider": "openai",
                "api_key": "sk-raw-forbidden-in-prod",
            },
        )
        assert raw_blocked.status_code == 403

        # SSRF blocks private base_url when allow_private_network=False
        ssrf_err = client.post(
            "/settings/llm",
            json={
                "provider": "ollama",
                "base_url": "http://169.254.169.254/v1",
                "allow_private_network": False,
            },
        )
        assert ssrf_err.status_code == 400

        # Deterministic offline mode switches cleanly & passes probe
        sw = client.post(
            "/settings/llm",
            json={"provider": "deterministic", "secret_ref": ""},
        )
        assert sw.status_code == 200
        probe = client.post("/settings/llm/test")
        assert probe.status_code == 200
        assert probe.json()["ok"] is True

        # 2. Device file upload (.xlsx with header banner & footer + incremental watermark)
        up = client.post(
            "/connections/upload",
            files={"file": ("staff.xlsx", _build_xlsx_with_banner(), "application/octet-stream")},
            data={
                "conn_id": "excel_hr",
                "header_row": "2",
                "skip_footer_rows": "1",
                "sync_mode": "incremental",
                "watermark_column": "UPDATED_AT",
            },
        )
        assert up.status_code == 200
        assert up.json()["protocol"] == "file_upload"
        assert up.json()["upload_diagnostics"]["sheets"]["Employees"]["row_count"] == 12

        # 3. Create paused run at Gate 1, then customize schema + mapping -> 409 stale hash check
        start_res = client.post(
            "/runs",
            json={
                "run_id": "m4-run-1",
                "source_conn_id": "excel_hr",
                "target_conn_id": "tgt_crm",
                "mapping": {
                    "entities": [
                        {
                            "source_entity": "Employees",
                            "target_entity": "Employee__c",
                            "field_mappings": [
                                {
                                    "source_field": "EMP_CODE",
                                    "target_field": "Emp_Code__c",
                                    "mapping_kind": "direct",
                                },
                                {
                                    "source_fields": ["FIRST_NAME", "LAST_NAME"],
                                    "target_field": "Full_Name__c",
                                    "mapping_kind": "merge",
                                },
                            ],
                        }
                    ]
                },
            },
        )
        assert start_res.status_code == 200
        assert start_res.json()["state"] == "AWAITING_SCHEMA_APPROVAL"
        old_hash = start_res.json()["paused_artifact_hash"]

        # Add Virtual Object + Custom Target Field -> generates DDL + XML & invalidates Gate 1
        ve_res = client.post(
            "/connections/tgt_crm/entities",
            json={"name": "Virtual_Ledger__c", "primary_key": "Id"},
        )
        assert ve_res.status_code == 200

        fld_res = client.post(
            "/connections/tgt_crm/entities/Employee__c/fields",
            json={
                "name": "Cost_Center__c",
                "field_type": "string",
                "nullable": False,
                "default_value": "GT-IN-01",
                "is_external_id": True,
                "run_id": "m4-run-1",
            },
        )
        assert fld_res.status_code == 200
        fld_body = fld_res.json()
        assert 'ALTER TABLE "Employee__c" ADD COLUMN "Cost_Center__c"' in fld_body["sql_ddl"]
        assert "<fullName>Cost_Center__c</fullName>" in fld_body["salesforce_xml"]
        assert "m4-run-1" in fld_body["invalidated_run_ids"]

        # Approving with OLD hash returns HTTP 409!
        stale_res = client.post(
            "/runs/m4-run-1/approve",
            json={
                "gate": "schema_approval",
                "approver": "architect",
                "expected_artifact_hash": old_hash,
            },
        )
        assert stale_res.status_code == 409

        # 4. Update mapping manually (constant for Cost_Center__c) & check Gate 1 hash
        put_res = client.put(
            "/mappings/map-m4-1",
            json={
                "run_id": "m4-run-1",
                "mapping": {
                    "entities": [
                        {
                            "source_entity": "Employees",
                            "target_entity": "Employee__c",
                            "field_mappings": [
                                {
                                    "source_field": "EMP_CODE",
                                    "target_field": "Emp_Code__c",
                                    "mapping_kind": "direct",
                                },
                                {
                                    "source_fields": ["FIRST_NAME", "LAST_NAME"],
                                    "target_field": "Full_Name__c",
                                    "mapping_kind": "merge",
                                },
                                {
                                    "target_field": "Cost_Center__c",
                                    "mapping_kind": "constant",
                                    "constant_value": "GT-IN-01",
                                },
                                {
                                    "source_field": "COUNTRY",
                                    "target_field": "Region__c",
                                    "mapping_kind": "picklist",
                                    "picklist_map": {"IN": "APAC"},
                                    "picklist_default": "GLOBAL",
                                },
                            ],
                        }
                    ]
                },
            },
        )
        assert put_res.status_code == 200
        new_hash = put_res.json()["gate1_artifact_hash"]
        assert new_hash and new_hash != old_hash

        # 5. Live 10-Row X-Ray Data Preview against uploaded DuckDB sample rows
        xray = client.post(
            "/mappings/preview",
            json={
                "source_conn_id": "excel_hr",
                "target_conn_id": "tgt_crm",
                "entity_mapping": {
                    "source_entity": "Employees",
                    "target_entity": "Employee__c",
                    "field_mappings": [
                        {
                            "source_field": "EMP_CODE",
                            "target_field": "Emp_Code__c",
                            "mapping_kind": "direct",
                        },
                        {
                            "source_fields": ["FIRST_NAME", "LAST_NAME"],
                            "target_field": "Full_Name__c",
                            "mapping_kind": "merge",
                        },
                        {
                            "target_field": "Cost_Center__c",
                            "mapping_kind": "constant",
                            "constant_value": "GT-IN-01",
                        },
                        {
                            "source_field": "COUNTRY",
                            "target_field": "Region__c",
                            "mapping_kind": "picklist",
                            "picklist_map": {"IN": "APAC"},
                            "picklist_default": "GLOBAL",
                        },
                    ],
                },
                "redact_pii": True,
            },
        )
        assert xray.status_code == 200
        xray_body = xray.json()
        assert len(xray_body["rows"]) == 10
        assert xray_body["llm_tokens_at_runtime"] == 0
        row0 = xray_body["rows"][0]
        assert row0["source_row"]["EMP_CODE"] == "00001"
        assert row0["source_row"]["ssn"] == "***1001"
        assert row0["target_row"]["Full_Name__c"] == "User1 Sharma"
        assert row0["target_row"]["Cost_Center__c"] == "GT-IN-01"
        assert row0["target_row"]["Region__c"] == "APAC"

        # Fresh Gate 1 approval with new_hash succeeds cleanly!
        ok_app = client.post(
            "/runs/m4-run-1/approve",
            json={
                "gate": "schema_approval",
                "approver": "architect",
                "expected_artifact_hash": new_hash,
            },
        )
        assert ok_app.status_code == 200
