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
        self.written: dict[str, list[dict]] = {}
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
        import pyarrow as pa

        rows = self.written.get(entity, [])
        if rows:
            yield pa.Table.from_pylist(rows)

    async def write_batch(
        self, entity: str, batch, *, mode, id_field="id", source_id_field="__source_id"
    ):
        results = []
        bucket = self.written.setdefault(entity, [])
        for i, row in enumerate(batch.to_pylist()):
            tid = f"T-{len(bucket) + 1}"
            row["Id"] = tid
            bucket.append(row)
            results.append(
                WriteOperationResult(
                    source_id=str(row.get(source_id_field, i)),
                    target_id=tid,
                    status="SUCCEEDED",
                    created_payload=row,
                )
            )
        return results

    async def compensate(self, entity: str, *, action, target_id: str, patch_fields=None) -> None:
        return None


def _build_xlsx_with_banner() -> bytes:
    wb = openpyxl.Workbook()
    ws = wb.active
    assert ws is not None
    ws.title = "Employees"
    ws.append(["CONFIDENTIAL EXPORT"])
    ws.append(
        [
            "EMP_CODE",
            "FIRST_NAME",
            "LAST_NAME",
            "COUNTRY",
            "STATUS",
            "CC_REF",
            "UPDATED_AT",
            "ssn",
        ]
    )
    for idx in range(1, 13):
        ws.append(
            [
                f"00{idx:03d}",
                f"User{idx}",
                "Sharma",
                "IN",
                "Archived" if idx <= 2 else "Active",
                f"CC-{(idx % 5) + 1:02d}",
                f"2026-06-{idx:02d}",
                f"123-45-{1000 + idx}",
            ]
        )
    ws.append(["TOTAL ROWS: 12"])
    for r in range(3, 15):
        ws[f"A{r}"].number_format = "@"

    ws_cc = wb.create_sheet("Units")
    ws_cc.append(["UNIT EXPORT"])
    ws_cc.append(["UNIT_CODE", "UNIT_NAME"])
    for idx in range(1, 7):
        ws_cc.append([f"CC-{idx:02d}", f"Practice {idx}"])
    ws_cc.append(["FOOTER"])

    buf = io.BytesIO()
    wb.save(buf)
    return buf.getvalue()


def test_m4_health_file_upload_forensics_schema_rules_and_xray(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("OPENROUTER_API_KEY", "sk-or-secret-998877")
    monkeypatch.setenv("GTADX_LLM_PROVIDER", "openrouter")
    monkeypatch.setenv("GTADX_ENV", "production")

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
        # 1. LLM endpoints completely removed; /health exposes strictly read-only non-secret status
        assert client.get("/settings/llm").status_code == 404
        assert client.post("/settings/llm", json={"provider": "openai"}).status_code == 404
        h = client.get("/health")
        assert h.status_code == 200
        h_json = h.json()
        assert h_json["ai_mode"] == "metadata_ai"
        assert h_json["ai_status_label"] == "0 GPU · Metadata AI Active"
        assert "sk-or" not in h.text
        assert "openrouter.ai" not in h.text

        # Deterministic mode /health label when secret is absent
        monkeypatch.delenv("OPENROUTER_API_KEY", raising=False)
        h_det = client.get("/health")
        assert h_det.json()["ai_enabled"] is False
        assert h_det.json()["ai_mode"] == "deterministic"
        assert h_det.json()["ai_status_label"] == "0 GPU · Deterministic Mode"

        # Explicitly enable offline deterministic provider for rule compilation tests below
        monkeypatch.setenv("GTADX_LLM_PROVIDER", "deterministic")
        mgr.llm_config.provider = "deterministic"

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

        # 2b. Hidden Relationship Forensics & 1-click Promote -> Gate 1 invalidation
        forensics_res = client.post("/connections/excel_hr/forensics")
        assert forensics_res.status_code == 200
        proposals = forensics_res.json()["proposals"]
        assert any(
            p["source_entity"] == "Employees"
            and p["source_col"] == "CC_REF"
            and p["target_entity"] == "Units"
            and p["target_col"] == "UNIT_CODE"
            for p in proposals
        )

        # First promote CC_REF FK -> invalidates stale Gate 1 approval hash
        prom = client.post(
            "/connections/excel_hr/forensics/promote",
            json={
                "source_entity": "Employees",
                "source_col": "CC_REF",
                "target_entity": "Units",
                "target_col": "UNIT_CODE",
                "nullable": True,
                "run_id": "m4-run-1",
            },
        )
        assert prom.status_code == 200
        assert "m4-run-1" in prom.json()["invalidated_run_ids"]
        latest_g1 = client.get("/runs/m4-run-1/gates/schema_approval").json()["artifact_hash"]

        ok_app = client.post(
            "/runs/m4-run-1/approve",
            json={
                "gate": "schema_approval",
                "approver": "architect",
                "expected_artifact_hash": latest_g1,
            },
        )
        assert ok_app.status_code == 200

        # 6. Resume into Gate 2 (AWAITING_HYGIENE_APPROVAL) & exercise Plain-English Rule Compiler
        res2 = client.post("/runs/m4-run-1/resume", json={"auto_approve": False})
        assert res2.status_code == 200
        assert res2.json()["state"] == "AWAITING_HYGIENE_APPROVAL"
        old_g2_hash = res2.json()["paused_artifact_hash"]

        prev_rule = client.post(
            "/rules/compile-preview",
            json={
                "source_conn_id": "excel_hr",
                "entity": "Employees",
                "rule_text": (
                    "Exclude records where STATUS is 'Archived', "
                    "and set COUNTRY = 'GLOBAL' when FIRST_NAME = 'User3'"
                ),
            },
        )
        assert prev_rule.status_code == 200
        pr_body = prev_rule.json()
        assert pr_body["rows_before"] == 12
        assert pr_body["rows_excluded"] == 2
        assert pr_body["rows_modified"] == 1
        assert pr_body["llm_tokens_at_runtime"] == 0

        # Apply Rule -> updates Gate 2 hash -> DELETE removes & rehashes -> Re-apply & complete!
        app_rule = client.post(
            "/rules/apply",
            json={
                "run_id": "m4-run-1",
                "entity": "Employees",
                "rule_text": (
                    "Exclude records where STATUS is 'Archived', "
                    "and set COUNTRY = 'GLOBAL' when FIRST_NAME = 'User3'"
                ),
            },
        )
        assert app_rule.status_code == 200
        rule_id = app_rule.json()["rule"]["rule_id"]
        new_g2_hash = app_rule.json()["gate2_artifact_hash"]
        assert new_g2_hash and new_g2_hash != old_g2_hash

        # Stale old Gate 2 hash rejected (409)
        stale_g2 = client.post(
            "/runs/m4-run-1/approve",
            json={
                "gate": "hygiene_approval",
                "approver": "steward",
                "expected_artifact_hash": old_g2_hash,
            },
        )
        assert stale_g2.status_code == 409

        # Remove rule cleanly -> Gate 2 hash updates again
        del_res = client.delete(f"/runs/m4-run-1/rules/{rule_id}")
        assert del_res.status_code == 200
        assert del_res.json()["remaining_rules"] == []
        after_del_hash = del_res.json()["gate2_artifact_hash"]
        assert after_del_hash != new_g2_hash

        # Re-apply rule, approve Gate 2 & Gate 3, verify ParityReconciler COMPLETED with 10 rows!
        reapp = client.post(
            "/rules/apply",
            json={
                "run_id": "m4-run-1",
                "entity": "Employees",
                "rule_text": "Exclude records where STATUS is 'Archived'",
            },
        )
        final_g2_hash = reapp.json()["gate2_artifact_hash"]
        assert (
            client.post(
                "/runs/m4-run-1/approve",
                json={
                    "gate": "hygiene_approval",
                    "approver": "steward",
                    "expected_artifact_hash": final_g2_hash,
                },
            ).status_code
            == 200
        )
        res3 = client.post("/runs/m4-run-1/resume", json={"auto_approve": False})
        assert res3.status_code == 200
        assert res3.json()["state"] == "AWAITING_EXECUTION_APPROVAL"
        g3_hash = res3.json()["paused_artifact_hash"]
        assert (
            client.post(
                "/runs/m4-run-1/approve",
                json={
                    "gate": "execution_approval",
                    "approver": "ciso",
                    "expected_artifact_hash": g3_hash,
                },
            ).status_code
            == 200
        )
        final_res = client.post("/runs/m4-run-1/resume", json={"auto_approve": False})
        assert final_res.status_code == 200
        assert final_res.json()["state"] == "COMPLETED"
        assert final_res.json()["reconciliation"]["passed"] is True
        assert final_res.json()["reconciliation"]["entities"][0]["excluded_by_rule_count"] == 2
        assert final_res.json()["reconciliation"]["entities"][0]["actual_target_rows"] == 10
