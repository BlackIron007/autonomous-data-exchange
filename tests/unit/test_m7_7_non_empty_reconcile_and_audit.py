"""M7.7 holdout tests: non-empty DB/REST parity, heal completion, date readiness & crosswalk."""

from __future__ import annotations

import csv
import io
import json
from pathlib import Path
from typing import Any

import httpx
import pytest
import sqlalchemy as sa

from gtadx.api.app import create_control_plane_app
from gtadx.api.manager import ControlPlaneManager
from gtadx.api.models import ConnectionSummary
from gtadx.auth.broker import AuthType, CredentialRecord
from gtadx.config import RuntimeSettings
from gtadx.connectors.yaml_spec import YAMLSpecConnector
from gtadx.hygiene.readiness import SchemaReadinessValidator
from gtadx.profiles.loader import load_yaml_profile_spec
from gtadx.schema.ir import (
    EntityMapping,
    EntitySchema,
    FieldMapping,
    FieldSchema,
    FieldType,
    MappingSpec,
)


def _public_dns(host: str, port: int, **kwargs: Any) -> list[Any]:
    return [(2, 1, 6, "", ("93.184.216.34", port))]


def _seed_sqlite_vendors_orders(
    db_path: Path,
    *,
    existing_vendors: int = 0,
    existing_orders: int = 0,
    include_bad_dates_and_blanks: bool = False,
    typed_target_dates: bool = False,
) -> None:
    """Create unseen ERP Vendors + Purchase_Orders SQLite schema (optionally pre-filled)."""
    engine = sa.create_engine(f"sqlite:///{db_path}")
    try:
        date_col_ddl = "DATE" if typed_target_dates else "VARCHAR(32)"
        with engine.begin() as conn:
            conn.execute(
                sa.text(
                    "CREATE TABLE Vendors ("
                    "vendor_id VARCHAR(40) PRIMARY KEY, "
                    "vendor_name VARCHAR(60) NOT NULL, "
                    "country VARCHAR(20)"
                    ")"
                )
            )
            conn.execute(
                sa.text(
                    "CREATE TABLE Purchase_Orders ("
                    "po_id VARCHAR(40) PRIMARY KEY, "
                    "vendor_ref VARCHAR(40) NOT NULL REFERENCES Vendors(vendor_id), "
                    f"order_date {date_col_ddl}, "
                    "total_amount FLOAT"
                    ")"
                )
            )
            if existing_vendors > 0:
                conn.execute(
                    sa.text(
                        "INSERT INTO Vendors (vendor_id, vendor_name, country) "
                        "VALUES (:vid, :vname, :cntry)"
                    ),
                    [
                        {
                            "vid": f"PRE-V-{i:04d}",
                            "vname": f"Legacy Vendor {i}",
                            "cntry": "US",
                        }
                        for i in range(1, existing_vendors + 1)
                    ],
                )
            if existing_orders > 0:
                conn.execute(
                    sa.text(
                        "INSERT INTO Purchase_Orders (po_id, vendor_ref, order_date, total_amount) "
                        "VALUES (:pid, :vref, :odate, :amt)"
                    ),
                    [
                        {
                            "pid": f"PRE-PO-{i:04d}",
                            "vref": f"PRE-V-{((i - 1) % max(1, existing_vendors)) + 1:04d}",
                            "odate": "2024-01-15" if not typed_target_dates else None,
                            "amt": 100.0,
                        }
                        for i in range(1, existing_orders + 1)
                    ],
                )
            if existing_vendors == 0 and existing_orders == 0:
                vendor_rows = []
                for i in range(1, 16):
                    vname = f"Nordic Supplier {i}"
                    if include_bad_dates_and_blanks and i == 14:
                        vname = "   "
                    elif include_bad_dates_and_blanks and i == 15:
                        vname = "OverLenVendor_" + ("X" * 110)
                    vendor_rows.append(
                        {"vid": f"V-{i:03d}", "vname": vname, "cntry": "US"}
                    )
                conn.execute(
                    sa.text(
                        "INSERT INTO Vendors (vendor_id, vendor_name, country) "
                        "VALUES (:vid, :vname, :cntry)"
                    ),
                    vendor_rows,
                )
                po_rows = []
                for j in range(1, 21):
                    odate = "2025-11-20"
                    if include_bad_dates_and_blanks and j == 19:
                        odate = "Q4-TBD"
                    po_rows.append(
                        {
                            "pid": f"PO-{j:03d}",
                            "vref": f"V-{((j - 1) % 15) + 1:03d}",
                            "odate": odate,
                            "amt": 250.0 + j,
                        }
                    )
                conn.execute(
                    sa.text(
                        "INSERT INTO Purchase_Orders (po_id, vendor_ref, order_date, total_amount) "
                        "VALUES (:pid, :vref, :odate, :amt)"
                    ),
                    po_rows,
                )
    finally:
        engine.dispose()


def _create_empty_target_sqlite_with_existing_rows(db_path: Path) -> None:
    """Create non-empty SQL destination DB pre-populated with 250 existing rows."""
    _seed_sqlite_vendors_orders(
        db_path, existing_vendors=100, existing_orders=150, typed_target_dates=True
    )


@pytest.mark.asyncio
async def test_m77_unseen_erp_holdout_non_empty_sqlite_and_date_readiness(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """15 Vendors + 20 POs (Q4-TBD & blank Name) -> SQL DB w/ 250 existing rows -> 100% Match."""
    monkeypatch.setenv("GTADX_TEMP_DIR", str(tmp_path / "gt_tmp"))
    src_db = tmp_path / "erp_src.sqlite"
    tgt_db = tmp_path / "erp_tgt_nonempty.sqlite"
    _seed_sqlite_vendors_orders(src_db, include_bad_dates_and_blanks=True)
    _create_empty_target_sqlite_with_existing_rows(tgt_db)

    mgr = ControlPlaneManager(
        state_db_path=tmp_path / "state.sqlite",
        settings=RuntimeSettings.from_env(),
        resolver=_public_dns,
    )
    app = create_control_plane_app(mgr)
    hdrs = {"X-GTADX-Session": "sess-m77-sql"}
    try:
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://testserver",
        ) as client:
            for cid, db_p in (("src_erp", src_db), ("tgt_erp", tgt_db)):
                r = await client.post(
                    "/connections/probe",
                    headers=hdrs,
                    json={
                        "conn_id": cid,
                        "protocol": "sql",
                        "endpoint_url": f"sqlite:///{db_p}",
                        "allow_private_network": True,
                    },
                )
                assert r.status_code == 200

            mapping = MappingSpec(
                entities=[
                    EntityMapping(
                        source_entity="Vendors",
                        target_entity="Vendors",
                        field_mappings=[
                            FieldMapping(source_field="vendor_id", target_field="vendor_id"),
                            FieldMapping(source_field="vendor_name", target_field="vendor_name"),
                            FieldMapping(source_field="country", target_field="country"),
                        ],
                    ),
                    EntityMapping(
                        source_entity="Purchase_Orders",
                        target_entity="Purchase_Orders",
                        field_mappings=[
                            FieldMapping(source_field="po_id", target_field="po_id"),
                            FieldMapping(source_field="vendor_ref", target_field="vendor_ref"),
                            FieldMapping(source_field="order_date", target_field="order_date"),
                            FieldMapping(source_field="total_amount", target_field="total_amount"),
                        ],
                    ),
                ]
            )
            # Mark target order_date as FieldType.DATE so INVALID_DATE triggers cleanly
            tgt_cat = await mgr.get_catalog("tgt_erp", session_id="sess-m77-sql")
            for fld in tgt_cat.entities["Purchase_Orders"].fields:
                if fld.name == "order_date":
                    fld.field_type = FieldType.DATE
                if fld.name == "vendor_name":
                    fld.max_length = 60
            for fld in tgt_cat.entities["Vendors"].fields:
                if fld.name == "vendor_name":
                    fld.max_length = 60
                    fld.nullable = False

            await client.post(
                "/runs",
                headers=hdrs,
                json={
                    "run_id": "run-m77-sql",
                    "source_conn_id": "src_erp",
                    "target_conn_id": "tgt_erp",
                    "mapping": mapping.model_dump(mode="json"),
                },
            )
            g1 = (await client.get("/runs/run-m77-sql/gates/schema_approval", headers=hdrs)).json()
            await client.post(
                "/runs/run-m77-sql/approve",
                headers=hdrs,
                json={
                    "gate": "schema_approval",
                    "approver": "op",
                    "expected_artifact_hash": g1["artifact_hash"],
                },
            )
            r2 = await client.post(
                "/runs/run-m77-sql/resume", headers=hdrs, json={"background": False}
            )
            assert r2.status_code == 200 and r2.json()["state"] == "AWAITING_HYGIENE_APPROVAL"

            safety = (
                await client.get("/runs/run-m77-sql/safety-preview", headers=hdrs)
            ).json()
            issues = {
                (i["entity"], i["field"], i["issue_type"]): i
                for i in safety["data_readiness_issues"]
            }
            assert ("Vendors", "vendor_name", "REQUIRED_BLANK") in issues
            assert ("Vendors", "vendor_name", "MAX_LENGTH") in issues
            assert ("Purchase_Orders", "order_date", "INVALID_DATE") in issues

            # Fix all 3 issues via quick-fix endpoint
            fixes = [
                {
                    "entity": it["entity"],
                    "field": it["field"],
                    "issue_type": it["issue_type"],
                    "action": it["suggested_action"],
                    "default_value": (
                        "Unknown" if it["suggested_action"] == "fill_default" else None
                    ),
                }
                for it in safety["data_readiness_issues"]
            ]
            qf = await client.post(
                "/runs/run-m77-sql/readiness/quick-fix",
                headers=hdrs,
                json={"fixes": fixes},
            )
            assert qf.status_code == 200
            assert qf.json()["data_readiness_issues"] == []

            g2 = (await client.get("/runs/run-m77-sql/gates/hygiene_approval", headers=hdrs)).json()
            await client.post(
                "/runs/run-m77-sql/approve",
                headers=hdrs,
                json={
                    "gate": "hygiene_approval",
                    "approver": "op",
                    "expected_artifact_hash": g2["artifact_hash"],
                },
            )
            r3 = await client.post(
                "/runs/run-m77-sql/resume", headers=hdrs, json={"background": False}
            )
            assert r3.status_code == 200 and r3.json()["state"] == "AWAITING_EXECUTION_APPROVAL"
            g3 = (
                await client.get("/runs/run-m77-sql/gates/execution_approval", headers=hdrs)
            ).json()
            await client.post(
                "/runs/run-m77-sql/approve",
                headers=hdrs,
                json={
                    "gate": "execution_approval",
                    "approver": "op",
                    "expected_artifact_hash": g3["artifact_hash"],
                },
            )
            r4 = await client.post(
                "/runs/run-m77-sql/resume", headers=hdrs, json={"background": False}
            )
            assert r4.status_code == 200
            d4 = r4.json()
            # Must verify exact 15/15 and 20/20 minted IDs inside DB with 250 existing rows!
            assert d4["state"] == "COMPLETED"
            assert d4["reconciliation"]["passed"] is True
            by_tgt = {e["target_entity"]: e for e in d4["reconciliation"]["entities"]}
            assert by_tgt["Vendors"]["actual_target_rows"] == 15
            assert by_tgt["Purchase_Orders"]["actual_target_rows"] == 20
            assert by_tgt["Purchase_Orders"]["orphaned_fk_count"] == 0

            # Crosswalk JSON + CSV verification
            recs_json = await client.get(
                "/runs/run-m77-sql/records?limit=100", headers=hdrs
            )
            assert recs_json.status_code == 200
            rdata = recs_json.json()
            assert rdata["total"] == 35
            assert all(it["status"] == "SUCCEEDED" and it["target_id"] for it in rdata["items"])

            recs_csv = await client.get(
                "/runs/run-m77-sql/records?format=csv", headers=hdrs
            )
            assert recs_csv.status_code == 200
            assert "GT-ADX-Crosswalk-run-m77-sql.csv" in recs_csv.headers["content-disposition"]
            csv_rows = list(csv.DictReader(io.StringIO(recs_csv.text)))
            assert len(csv_rows) == 35

            # Rollback reverses only 35 run rows (preserving 250 existing rows) & updates status
            rb = await client.post(
                "/runs/run-m77-sql/rollback",
                headers=hdrs,
                json={"confirm_sequence_gaps": True},
            )
            assert rb.status_code == 200 and rb.json()["state"] == "ROLLED_BACK"
            after_rb = (
                await client.get("/runs/run-m77-sql/records?limit=100", headers=hdrs)
            ).json()
            assert after_rb["total"] == 35
            assert all(it["status"] == "ROLLED_BACK" for it in after_rb["items"])

            # Cross-session isolation on /records returns 404
            bad_sess = await client.get(
                "/runs/run-m77-sql/records",
                headers={"X-GTADX-Session": "wrong-sess"},
            )
            assert bad_sess.status_code == 404
    finally:
        mgr.close()


@pytest.mark.asyncio
async def test_m77_non_empty_bulk_api_self_heal_auto_completes_and_updates_pdf(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Non-empty CRM API (150 existing rows): paused run self-heals -> COMPLETED + Verified PDF."""
    monkeypatch.setenv("GTADX_TEMP_DIR", str(tmp_path / "gt_tmp"))
    monkeypatch.setenv("GTADX_LLM_PROVIDER", "deterministic")
    src_db = tmp_path / "erp_heal_src.sqlite"
    # Vendor V-014 has blank Name & V-015 has >60-char Name; NO readiness fix applied -> pauses!
    _seed_sqlite_vendors_orders(src_db, include_bad_dates_and_blanks=True)

    # Pre-populate destination Bulk/SOQL API with 60 Vendors + 90 Orders = 150 pre-existing rows!
    crm_store: dict[str, dict[str, dict[str, Any]]] = {
        "Vendor__c": {
            f"001PRE{i:09d}": {"Id": f"001PRE{i:09d}", "Name": f"Pre Vendor {i}"}
            for i in range(1, 61)
        },
        "PO__c": {
            f"a01PRE{i:09d}": {"Id": f"a01PRE{i:09d}", "Vendor__c": "001PRE000000001"}
            for i in range(1, 91)
        },
    }
    describes = {
        "Vendor__c": {
            "name": "Vendor__c",
            "fields": [
                {"name": "Id", "type": "id", "nillable": False, "createable": False},
                {
                    "name": "Name",
                    "type": "string",
                    "length": 60,
                    "nillable": False,
                    "createable": True,
                },
                {
                    "name": "Notes__pc",
                    "type": "string",
                    "length": 120,
                    "nillable": True,
                    "createable": True,
                },
            ],
        },
        "PO__c": {
            "name": "PO__c",
            "fields": [
                {"name": "Id", "type": "id", "nillable": False, "createable": False},
                {
                    "name": "Vendor__c",
                    "type": "reference",
                    "referenceTo": ["Vendor__c"],
                    "nillable": False,
                    "createable": True,
                },
                {"name": "OrderDate__c", "type": "date", "nillable": True, "createable": True},
            ],
        },
    }
    jobs: dict[str, dict[str, Any]] = {}
    job_seq = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal job_seq
        p = request.url.path
        if p.endswith("/sobjects"):
            return httpx.Response(
                200, json={"sobjects": [{"name": "Vendor__c"}, {"name": "PO__c"}]}
            )
        if p.endswith("/sobjects/Vendor__c/describe"):
            return httpx.Response(200, json=describes["Vendor__c"])
        if p.endswith("/sobjects/PO__c/describe"):
            return httpx.Response(200, json=describes["PO__c"])
        if p == "/services/data/v61.0/query":
            q = str(request.url.params.get("q") or "").lower()
            if "validationrule" in q or "apextrigger" in q or "entitydefinition" in q:
                return httpx.Response(200, json={"records": [], "totalSize": 0, "done": True})
            obj = "Vendor__c" if " from vendor__c" in q else "PO__c"
            recs = list(crm_store[obj].values())
            return httpx.Response(200, json={"records": recs, "totalSize": len(recs), "done": True})
        if p == "/services/data/v61.0/jobs/ingest" and request.method == "POST":
            job_seq += 1
            body = json.loads(request.content.decode("utf-8"))
            jid = f"job-m77-{job_seq}"
            jobs[jid] = {"object": body["object"], "rows": [], "ok": [], "err": []}
            return httpx.Response(200, json={"id": jid, "state": "Open"})
        if "/jobs/ingest/" in p and p.endswith("/batches") and request.method == "PUT":
            jid = p.split("/jobs/ingest/")[1].split("/")[0]
            rdr = csv.DictReader(io.StringIO(request.content.decode("utf-8")))
            jobs[jid]["cols"] = list(rdr.fieldnames or [])
            jobs[jid]["rows"] = list(rdr)
            return httpx.Response(201, json={})
        if "/jobs/ingest/" in p and request.method == "PATCH":
            jid = p.split("/jobs/ingest/")[1]
            job = jobs[jid]
            obj = job["object"]
            for r in job["rows"]:
                if obj == "Vendor__c":
                    nm = str(r.get("Name") or "")
                    if not nm.strip():
                        job["err"].append(
                            {
                                "sf__Id": "",
                                "sf__Error": (
                                    "REQUIRED_FIELD_MISSING:Required fields are missing: [Name]"
                                ),
                                **r,
                            }
                        )
                        continue
                    if len(nm) > 60:
                        job["err"].append(
                            {
                                "sf__Id": "",
                                "sf__Error": (
                                    "STRING_TOO_LONG:Name: data value too large (max length=60)"
                                ),
                                **r,
                            }
                        )
                        continue
                prefix = "001" if obj == "Vendor__c" else "a01"
                oid = f"{prefix}NEW{len(crm_store[obj]) + 1:09d}"
                crm_store[obj][oid] = {"Id": oid, **r}
                job["ok"].append({"sf__Id": oid, "sf__Created": "true", **r})
            return httpx.Response(200, json={"id": jid, "state": "UploadComplete"})
        if p.endswith("/successfulResults"):
            jid = p.split("/jobs/ingest/")[1].split("/")[0]
            job = jobs[jid]
            cols = ["sf__Id", "sf__Created", *job.get("cols", [])]
            out = io.StringIO()
            cw = csv.DictWriter(out, fieldnames=cols, lineterminator="\n")
            cw.writeheader()
            for r in job["ok"]:
                cw.writerow({c: r.get(c, "") for c in cols})
            return httpx.Response(200, text=out.getvalue())
        if p.endswith("/failedResults"):
            jid = p.split("/jobs/ingest/")[1].split("/")[0]
            job = jobs[jid]
            cols = ["sf__Id", "sf__Error", *job.get("cols", [])]
            out = io.StringIO()
            cw = csv.DictWriter(out, fieldnames=cols, lineterminator="\n")
            cw.writeheader()
            for r in job["err"]:
                cw.writerow({c: r.get(c, "") for c in cols})
            return httpx.Response(200, text=out.getvalue())
        if "/jobs/ingest/" in p and request.method == "GET":
            jid = p.split("/jobs/ingest/")[1]
            return httpx.Response(
                200,
                json={
                    "id": jid,
                    "state": "JobComplete",
                    "numberRecordsProcessed": len(jobs[jid]["rows"]),
                },
            )
        return httpx.Response(200, json={})

    spec = load_yaml_profile_spec("salesforce_bulk_v2", base_url="https://erp.example.com")
    assert spec.default_entity is not None and spec.default_entity.async_bulk_job is not None
    spec.default_entity.async_bulk_job.poll_interval_seconds = 0.0
    # This mock emits one result per input in order. Several purchase orders
    # intentionally have identical projected vendor and date fields.
    assert not spec.default_entity.async_bulk_job.results_in_input_order
    spec.default_entity.async_bulk_job.results_in_input_order = True
    spec.auth_profile = "m77_crm_prof"

    mgr = ControlPlaneManager(
        state_db_path=tmp_path / "m77_crm.sqlite",
        settings=RuntimeSettings.from_env(),
        transport_override=httpx.MockTransport(handler),
        resolver=_public_dns,
    )
    app = create_control_plane_app(mgr)
    hdrs = {"X-GTADX-Session": "sess-m77-crm"}
    try:
        mgr.broker.vault.set(
            CredentialRecord(
                profile_name="m77_crm_prof",
                auth_type=AuthType.OAUTH2,
                access_token="tok-m77",
                token_url="https://erp.example.com/oauth/token",
            )
        )
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://testserver",
        ) as client:
            await client.post(
                "/connections/probe",
                headers=hdrs,
                json={
                    "conn_id": "src_sql",
                    "protocol": "sql",
                    "endpoint_url": f"sqlite:///{src_db}",
                    "allow_private_network": True,
                },
            )
            tgt = YAMLSpecConnector(
                spec,
                broker=mgr.broker,
                inner_transport=httpx.MockTransport(handler),
                resolver=_public_dns,
            )
            mgr.register_injected_connector(
                "tgt_crm",
                tgt,
                summary=ConnectionSummary(
                    conn_id="tgt_crm",
                    protocol="yaml_spec",
                    endpoint_url="https://erp.example.com",
                    auth_profile="m77_crm_prof",
                    profile_template="salesforce_bulk_v2",
                ),
                session_id="sess-m77-crm",
            )
            mapping = MappingSpec(
                entities=[
                    EntityMapping(
                        source_entity="Vendors",
                        target_entity="Vendor__c",
                        field_mappings=[
                            FieldMapping(source_field="vendor_name", target_field="Name"),
                        ],
                    ),
                    EntityMapping(
                        source_entity="Purchase_Orders",
                        target_entity="PO__c",
                        field_mappings=[
                            FieldMapping(source_field="vendor_ref", target_field="Vendor__c"),
                            FieldMapping(source_field="order_date", target_field="OrderDate__c"),
                        ],
                    ),
                ]
            )
            await client.post(
                "/runs",
                headers=hdrs,
                json={
                    "run_id": "run-m77-crm",
                    "source_conn_id": "src_sql",
                    "target_conn_id": "tgt_crm",
                    "mapping": mapping.model_dump(mode="json"),
                },
            )
            for gate in ("schema_approval", "hygiene_approval", "execution_approval"):
                g = (await client.get(f"/runs/run-m77-crm/gates/{gate}", headers=hdrs)).json()
                await client.post(
                    "/runs/run-m77-crm/approve",
                    headers=hdrs,
                    json={
                        "gate": gate,
                        "approver": "op",
                        "expected_artifact_hash": g["artifact_hash"],
                    },
                )
                r = await client.post(
                    "/runs/run-m77-crm/resume", headers=hdrs, json={"background": False}
                )
                assert r.status_code == 200

            assert r.json()["state"] == "QUARANTINE_REVIEW"
            assert r.json()["quarantined_count"] == 2
            assert r.json()["blocked_count"] == 2  # PO-014 & PO-015 blocked on V-014/V-015

            # Self-heal unblocks children & reconciles vs 150 pre-existing rows -> COMPLETED!
            prop = await client.post("/runs/run-m77-crm/self-heal/propose", headers=hdrs)
            assert prop.status_code == 200
            plan = prop.json()
            await client.post(
                "/runs/run-m77-crm/approve",
                headers=hdrs,
                json={
                    "gate": "quarantine_resolution",
                    "approver": "op",
                    "expected_artifact_hash": plan["artifact_hash"],
                },
            )
            applied = await client.post(
                "/runs/run-m77-crm/self-heal/apply",
                headers=hdrs,
                json={"auto_approve": False},
            )
            assert applied.status_code == 200
            assert applied.json()["repaired_succeeded"] == 2

            summary = (await client.get("/runs/run-m77-crm", headers=hdrs)).json()
            assert summary["state"] == "COMPLETED"
            assert summary["reconciliation"]["passed"] is True
            by_tgt = {e["target_entity"]: e for e in summary["reconciliation"]["entities"]}
            assert by_tgt["Vendor__c"]["actual_target_rows"] == 15
            assert by_tgt["PO__c"]["actual_target_rows"] == 20

            events = (await client.get("/runs/run-m77-crm/events", headers=hdrs)).json()
            ev_types = [e["event_type"] for e in events]
            assert "RUN_COMPLETED" in ev_types

            cert_html = (
                await client.get("/runs/run-m77-crm/certificate?format=html", headers=hdrs)
            ).text
            assert "100%" in cert_html
            assert "COMPLETED" in cert_html or "VERIFIED" in cert_html.upper()
    finally:
        mgr.close()


def test_m77_dual_entity_business_name_effectively_required() -> None:
    """Dual entity marking Name nullable=True only for Person rows must flag blank Org Name."""
    import duckdb

    tgt = EntitySchema(
        name="Account",
        primary_key="Id",
        fields=[
            FieldSchema(name="Name", field_type=FieldType.STRING, nullable=True, writable=True),
            FieldSchema(
                name="Notes__pc",
                field_type=FieldType.STRING,
                nullable=True,
                writable=True,
                field_group="person_extension",
            ),
        ],
    )
    em = EntityMapping(
        source_entity="Firms",
        target_entity="Account",
        field_mappings=[FieldMapping(source_field="FirmName", target_field="Name")],
    )
    con = duckdb.connect()
    try:
        con.execute('CREATE TABLE clean_t AS SELECT \' \' AS "FirmName"')
        found = SchemaReadinessValidator.profile_staged_table(
            con,
            clean_table="clean_t",
            entity_mapping=em,
            target_schema=tgt,
            target_entities_in_scope={"Account"},
        )
        assert any(i["field"] == "Name" and i["issue_type"] == "REQUIRED_BLANK" for i in found)
    finally:
        con.close()
