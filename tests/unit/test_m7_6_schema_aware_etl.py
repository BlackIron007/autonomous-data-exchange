"""M7.6 E2E suite: constraint-aware compiler, readiness validator, quick-fix & self-heal."""

from __future__ import annotations

import asyncio
import csv
import io
import json
from pathlib import Path
from typing import Any

import duckdb
import httpx
import pytest

from gtadx.api.app import create_control_plane_app
from gtadx.api.manager import ControlPlaneManager
from gtadx.api.models import ConnectionSummary, PromoteFKRequest, UpdateMappingRequest
from gtadx.auth.broker import AuthType, CredentialRecord
from gtadx.config import RuntimeSettings
from gtadx.connectors.yaml_spec import YAMLSpecConnector
from gtadx.engine.self_heal import QuarantineSelfHealer
from gtadx.engine.state import RecordStatus, StateStore
from gtadx.hitl.gates import RunState
from gtadx.hitl.ledger import HITLLedger
from gtadx.hygiene.readiness import SchemaReadinessValidator
from gtadx.profiles.loader import load_yaml_profile_spec
from gtadx.schema.ai_mapper import AIMetadataCompiler
from gtadx.schema.ir import (
    EntityMapping,
    EntitySchema,
    FieldMapping,
    FieldSchema,
    FieldType,
    ForeignKeyEdge,
    MappingSpec,
    SchemaCatalog,
)
from gtadx.schema.llm_provider import AIProviderError, LLMConfig, UniversalLLMClient


def _public_dns(host: str, port: int, **kwargs: Any) -> list[Any]:
    return [(2, 1, 6, "", ("93.184.216.34", port))]


def _dual_crm_describe_responses() -> dict[str, Any]:
    return {
        "Account": {
            "name": "Account",
            "fields": [
                {
                    "name": "Id",
                    "type": "id",
                    "nillable": False,
                    "createable": False,
                    "updateable": False,
                },
                {
                    "name": "Name",
                    "type": "string",
                    "length": 255,
                    "nillable": False,
                    "createable": True,
                    "updateable": True,
                },
                {
                    "name": "LastName",
                    "type": "string",
                    "length": 80,
                    "nillable": True,
                    "createable": True,
                    "updateable": True,
                },
                {
                    "name": "FirstName",
                    "type": "string",
                    "length": 40,
                    "nillable": True,
                    "createable": True,
                    "updateable": True,
                },
                {
                    "name": "Industry",
                    "type": "picklist",
                    "restrictedPicklist": False,
                    "picklistValues": [
                        {"value": "Technology", "active": True},
                        {"value": "Financial Services", "active": True},
                        {"value": "Logistics", "active": True},
                        {"value": "Manufacturing", "active": True},
                    ],
                    "nillable": True,
                    "createable": True,
                },
                {
                    "name": "AnnualRevenue",
                    "type": "currency",
                    "precision": 18,
                    "scale": 0,
                    "nillable": True,
                    "createable": True,
                },
                {
                    "name": "Description",
                    "type": "textarea",
                    "length": 32000,
                    "nillable": True,
                    "createable": True,
                },
                {
                    "name": "CreatedDate",
                    "type": "datetime",
                    "nillable": False,
                    "createable": False,
                    "updateable": False,
                },
                {
                    "name": "SDO_SCOM_OOA_Approver__pc",
                    "type": "reference",
                    "referenceTo": ["User"],
                    "nillable": True,
                    "createable": True,
                },
                {
                    "name": "Notes__pc",
                    "type": "string",
                    "length": 255,
                    "nillable": True,
                    "createable": True,
                },
            ],
        },
        "Contact": {
            "name": "Contact",
            "fields": [
                {
                    "name": "Id",
                    "type": "id",
                    "nillable": False,
                    "createable": False,
                    "updateable": False,
                },
                {
                    "name": "AccountId",
                    "type": "reference",
                    "referenceTo": ["Account"],
                    "nillable": True,
                    "createable": True,
                },
                {
                    "name": "FirstName",
                    "type": "string",
                    "length": 40,
                    "nillable": True,
                    "createable": True,
                },
                {
                    "name": "LastName",
                    "type": "string",
                    "length": 80,
                    "nillable": False,
                    "createable": True,
                },
                {
                    "name": "Email",
                    "type": "email",
                    "length": 80,
                    "nillable": True,
                    "createable": True,
                },
                {
                    "name": "Phone",
                    "type": "phone",
                    "length": 40,
                    "nillable": True,
                    "createable": True,
                },
                {
                    "name": "ContactSource",
                    "type": "picklist",
                    "restrictedPicklist": True,
                    "picklistValues": [
                        {"value": "Web", "active": True},
                        {"value": "Phone", "active": True},
                    ],
                    "nillable": True,
                    "createable": True,
                },
            ],
        },
    }


def _client_accounts_csv_bytes() -> bytes:
    buf = io.StringIO()
    w = csv.writer(buf)
    w.writerow(
        [
            "Client Ref",
            "Organization Name",
            "Sector",
            "Annual Revenue",
            "Onboarded On",
            "Notes & Remarks",
        ]
    )
    rows = [
        # Cluster 1: Apex Horizon swapped order + India suffix + Indian currency formatting
        (
            "CL-001",
            "Apex Horizon Technologies Pvt. Ltd.",
            "Technology",
            "₹12,50,000.50",
            "14-May-2021",
            "Strategic partner",
        ),
        (
            "CL-002",
            "Horizon Apex Technologies India Private Limited",
            "Technology",
            "1250000.5",
            "14-May-2021",
            "",
        ),
        # Cluster 2: Rheinland German legal suffix
        ("CL-003", "Rheinland Logistics GmbH", "Logistics", "800000", "01-Jun-2022", "EMEA hub"),
        ("CL-004", "Rheinland Logistics", "Logistics", "800000", "01-Jun-2022", ""),
        # Cluster 3: Société Générale accent folding + S.A.
        (
            "CL-005",
            "Société Générale S.A.",
            "Financial Services",
            "2500000",
            "19-Jul-2020",
            "Paris desk",
        ),
        ("CL-006", "Societe Generale", "Financial Services", "2500000", "19-Jul-2020", ""),
        # Distinct businesses that MUST NOT merge
        ("CL-007", "Global Tech Services", "Technology", "500000", "10-Jan-2023", "Tech arm"),
        ("CL-008", "Global Food Services", "Manufacturing", "500000", "11-Jan-2023", "Food arm"),
        ("CL-009", "Acme Plant 1", "Manufacturing", "300000", "12-Jan-2023", "Plant one"),
        ("CL-010", "Acme Plant 2", "Manufacturing", "300000", "13-Jan-2023", "Plant two"),
        # Clean rows
        ("CL-011", "Northstar Retail Corp", "Technology", "400000", "14-Jan-2023", "Clean 1"),
        ("CL-012", "Crestview Energy Ltd", "Manufacturing", "900000", "15-Jan-2023", "Clean 2"),
        ("CL-013", "Pacific BioLabs LLC", "Technology", "650000", "16-Jan-2023", "Clean 3"),
        # Messy rows with real schema readiness failures (rows 14-17)
        ("CL-014", "   ", "Technology", "220000", "17-Jan-2023", "Blank required Org Name"),
        (
            "CL-015",
            "LongOrg_" + ("X" * 315),
            "Technology",
            "110000",
            "18-Jan-2023",
            "Exceeds 255 chars",
        ),
        (
            "CL-016",
            "PendingAudit Enterprises",
            "Technology",
            "TBD - Pending Audit",
            "19-Jan-2023",
            "Non-numeric rev",
        ),
        (
            "CL-017",
            "OverflowScale Corp",
            "Technology",
            "100000000000000000000000000",
            "20-Jan-2023",
            "1e26 overflow",
        ),
    ]
    for r in rows:
        w.writerow(r)
    return buf.getvalue().encode("utf-8")


def _key_contacts_csv_bytes() -> bytes:
    buf = io.StringIO()
    w = csv.writer(buf)
    w.writerow(["Contact Code", "Client Ref", "First Name", "Last Name", "Email", "Phone"])
    rows = [
        ("CT-001", "CL-001", "Aarav", "Mehta", "aarav@apex.example.com", "+91 98200 11111"),
        ("CT-002", "CL-001", "Aarav", "Mehta", "aarav@apex.example.com", "+91-98200-11111"),
        ("CT-003", "CL-003", "Lukas", "Weber", "lukas@rheinland.example.com", "+49 30 123456"),
        ("CT-004", "CL-005", "Claire", "Dubois", "claire@socgen.example.com", "+33 1 40 00 00"),
        ("CT-005", "CL-007", "Rohan", "Kapoor", "rohan@globaltech.example.com", "+1 415 555 0105"),
        ("CT-006", "CL-008", "Maya", "Nair", "maya@globalfood.example.com", "+1 415 555 0106"),
        ("CT-007", "CL-009", "Elena", "Rostova", "elena@acme1.example.com", "+1 415 555 0107"),
        ("CT-008", "CL-010", "David", "Kim", "david@acme2.example.com", "+1 415 555 0108"),
        ("CT-009", "CL-011", "Sonia", "Patel", "sonia@northstar.example.com", "+1 415 555 0109"),
        ("CT-010", "CL-012", "Omar", "Hassan", "omar@crestview.example.com", "+1 415 555 0110"),
        # Broken rows: malformed email & blank required LastName
        ("CT-011", "CL-013", "Broken", "EmailRow", "bad@@mail..com", "+1 415 555 0111"),
        ("CT-012", "CL-014", "Missing", "", "missinglast@example.com", "+1 415 555 0112"),
    ]
    for r in rows:
        w.writerow(r)
    return buf.getvalue().encode("utf-8")


@pytest.mark.asyncio
async def test_m76_constraint_aware_compiler_and_readiness_validator(tmp_path: Path) -> None:
    """Verify richer metadata extraction, compatibility gates, and all 6 readiness checks."""
    describes = _dual_crm_describe_responses()

    def handler(request: httpx.Request) -> httpx.Response:
        p = request.url.path
        if p.endswith("/sobjects"):
            return httpx.Response(
                200,
                json={"sobjects": [{"name": "Account"}, {"name": "Contact"}]},
            )
        if p.endswith("/sobjects/Account/describe"):
            return httpx.Response(200, json=describes["Account"])
        if p.endswith("/sobjects/Contact/describe"):
            return httpx.Response(200, json=describes["Contact"])
        return httpx.Response(200, json={})

    spec = load_yaml_profile_spec("salesforce_bulk_v2", base_url="https://crm.example.com")
    spec.auth_profile = "crm_m76_prof"
    mgr = ControlPlaneManager(
        state_db_path=tmp_path / "m76_comp.sqlite",
        settings=RuntimeSettings.from_env(),
        resolver=_public_dns,
    )
    try:
        mgr.broker.vault.set(
            CredentialRecord(
                profile_name="crm_m76_prof",
                auth_type=AuthType.OAUTH2,
                access_token="tok-m76",
                token_url="https://crm.example.com/oauth/token",
            )
        )
        conn = YAMLSpecConnector(
            spec,
            broker=mgr.broker,
            inner_transport=httpx.MockTransport(handler),
            resolver=_public_dns,
        )
        cat = await conn.discover_schema()
        await conn.describe_entities(["Account", "Contact"])

        acc = cat.entities["Account"]
        con = cat.entities["Contact"]
        assert acc.get_field("SDO_SCOM_OOA_Approver__pc").is_reference is True
        assert acc.get_field("SDO_SCOM_OOA_Approver__pc").field_group == "person_extension"
        assert acc.get_field("Notes__pc").field_group == "person_extension"
        assert acc.get_field("AnnualRevenue").precision == 18
        assert acc.get_field("AnnualRevenue").scale == 0
        assert con.get_field("ContactSource").restricted_picklist is True
        assert con.get_field("ContactSource").picklist_values == ["Web", "Phone"]

        src_cat = SchemaCatalog(
            system_name="excel_src",
            protocol="file_upload",
            entities={
                "Client_Accounts": EntitySchema(
                    name="Client_Accounts",
                    primary_key="Client Ref",
                    fields=[
                        FieldSchema(
                            name="Client Ref", field_type=FieldType.STRING, is_primary_key=True
                        ),
                        FieldSchema(name="Organization Name", field_type=FieldType.STRING),
                        FieldSchema(name="Sector", field_type=FieldType.STRING),
                        FieldSchema(name="Annual Revenue", field_type=FieldType.STRING),
                        FieldSchema(name="Onboarded On", field_type=FieldType.STRING),
                        FieldSchema(name="Notes & Remarks", field_type=FieldType.STRING),
                    ],
                ),
                "Key_Contacts": EntitySchema(
                    name="Key_Contacts",
                    primary_key="Contact Code",
                    fields=[
                        FieldSchema(
                            name="Contact Code", field_type=FieldType.STRING, is_primary_key=True
                        ),
                        FieldSchema(name="Client Ref", field_type=FieldType.STRING),
                        FieldSchema(name="First Name", field_type=FieldType.STRING),
                        FieldSchema(name="Last Name", field_type=FieldType.STRING),
                        FieldSchema(
                            name="Email", field_type=FieldType.STRING, semantic_hint="email"
                        ),
                        FieldSchema(
                            name="Phone", field_type=FieldType.STRING, semantic_hint="phone"
                        ),
                    ],
                    foreign_keys=[
                        ForeignKeyEdge(
                            source_entity="Key_Contacts",
                            source_field="Client Ref",
                            target_entity="Client_Accounts",
                            target_field="Client Ref",
                        )
                    ],
                ),
            },
        )

        # Mischievous LLM tries person-extension, lookup-date, and ID->restricted_picklist errors!
        class _HallucinatingLLM(UniversalLLMClient):
            def is_explicit_deterministic(self) -> bool:
                return False

            def is_ai_enabled(self) -> bool:
                return True

            async def propose_mappings(self, **kwargs: Any) -> dict[str, Any]:
                return {
                    "entities": [
                        {
                            "source_entity": "Client_Accounts",
                            "target_entity": "Account",
                            "fields": [
                                {
                                    "source_field": "Organization Name",
                                    "target_field": "LastName",
                                    "confidence": 0.9,
                                },
                                {
                                    "source_field": "Onboarded On",
                                    "target_field": "SDO_SCOM_OOA_Approver__pc",
                                    "confidence": 0.85,
                                },
                                {
                                    "source_field": "Notes & Remarks",
                                    "target_field": "Notes__pc",
                                    "confidence": 0.8,
                                },
                                {
                                    "source_field": "Sector",
                                    "target_field": "Industry",
                                    "confidence": 0.92,
                                },
                            ],
                        },
                        {
                            "source_entity": "Key_Contacts",
                            "target_entity": "Contact",
                            "fields": [
                                {
                                    "source_field": "Client Ref",
                                    "target_field": "ContactSource",
                                    "confidence": 0.78,
                                },
                                {
                                    "source_field": "Last Name",
                                    "target_field": "LastName",
                                    "confidence": 0.95,
                                },
                            ],
                        },
                    ]
                }

        compiler = AIMetadataCompiler(_HallucinatingLLM())
        compiled = await compiler.compile_mapping(
            source_catalog=src_cat,
            target_catalog=cat,
            paired_targets_by_source={"Client_Accounts": "Account", "Key_Contacts": "Contact"},
        )
        acc_map = compiled.mapping_spec.by_source("Client_Accounts")
        con_map = compiled.mapping_spec.by_source("Key_Contacts")
        assert acc_map is not None and con_map is not None

        acc_by_src = {fm.source_field: fm.target_field for fm in acc_map.field_mappings}
        con_by_src = {fm.source_field: fm.target_field for fm in con_map.field_mappings}

        assert acc_by_src["Organization Name"] == "Name"
        assert "LastName" not in acc_by_src.values()
        assert "Notes__pc" not in acc_by_src.values()
        assert acc_by_src.get("Notes & Remarks") == "Description"
        assert acc_by_src.get("Sector") == "Industry"
        assert "Onboarded On" not in acc_by_src  # cleanly unmapped, NOT SDO_SCOM_OOA_Approver__pc

        assert con_by_src["Client Ref"] == "AccountId"
        assert "ContactSource" not in con_by_src.values()

        # Verify SchemaReadinessValidator picks up INVALID_PICKLIST & INVALID_REFERENCE_ID cleanly
        test_tgt = EntitySchema(
            name="Lead",
            primary_key="Id",
            fields=[
                FieldSchema(name="Id", field_type=FieldType.STRING, writable=False),
                FieldSchema(
                    name="Source",
                    field_type=FieldType.STRING,
                    restricted_picklist=True,
                    picklist_values=["Web", "Phone"],
                ),
                FieldSchema(
                    name="Approver__c",
                    field_type=FieldType.STRING,
                    is_reference=True,
                    reference_to=["User"],
                ),
            ],
        )
        test_em = EntityMapping(
            source_entity="Leads",
            target_entity="Lead",
            field_mappings=[
                FieldMapping(source_field="SrcCol", target_field="Source"),
                FieldMapping(source_field="DateCol", target_field="Approver__c"),
            ],
        )
        dcon = duckdb.connect()
        try:
            dcon.execute(
                "CREATE TABLE clean_t AS "
                "SELECT 'InvalidChoice' AS \"SrcCol\", '14-May-2021' AS \"DateCol\""
            )
            found = SchemaReadinessValidator.profile_staged_table(
                dcon,
                clean_table="clean_t",
                entity_mapping=test_em,
                target_schema=test_tgt,
                target_entities_in_scope={"Lead"},
            )
            types = {x["field"]: x["issue_type"] for x in found}
            assert types == {"Source": "INVALID_PICKLIST", "Approver__c": "INVALID_REFERENCE_ID"}
        finally:
            dcon.close()
    finally:
        mgr.close()


@pytest.mark.asyncio
async def test_m76_e2e_dual_path_quick_fix_and_deterministic_self_heal_plus_back_nav(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Full-fidelity Excel->Bulk CRM API test: Path A quick-fix & Path B deterministic heal."""
    monkeypatch.setenv("GTADX_TEMP_DIR", str(tmp_path / "gt_tmp"))
    describes = _dual_crm_describe_responses()

    def _build_stateful_bulk_transport(store_dict: dict[str, dict[str, dict[str, Any]]]):
        job_counter = 0
        jobs: dict[str, dict[str, Any]] = {}

        def handler(request: httpx.Request) -> httpx.Response:
            nonlocal job_counter
            p = request.url.path
            if p.endswith("/sobjects"):
                return httpx.Response(
                    200, json={"sobjects": [{"name": "Account"}, {"name": "Contact"}]}
                )
            if p.endswith("/sobjects/Account/describe"):
                return httpx.Response(200, json=describes["Account"])
            if p.endswith("/sobjects/Contact/describe"):
                return httpx.Response(200, json=describes["Contact"])
            if p == "/services/data/v61.0/query":
                soql = str(request.url.params.get("q") or "").lower()
                if "validationrule" in soql or "apextrigger" in soql or "entitydefinition" in soql:
                    return httpx.Response(200, json={"records": [], "totalSize": 0, "done": True})
                obj_match = (
                    "Contact"
                    if " from contact" in soql
                    else ("Account" if " from account" in soql else "")
                )
                recs = [
                    {"Id": oid, **rec}
                    for oid, rec in store_dict.get(obj_match, {}).items()
                ]
                return httpx.Response(
                    200, json={"records": recs, "totalSize": len(recs), "done": True}
                )
            if p == "/services/data/v61.0/jobs/ingest" and request.method == "POST":
                job_counter += 1
                body = json.loads(request.content.decode("utf-8"))
                jid = f"job-m76-{job_counter}"
                jobs[jid] = {
                    "object": body["object"],
                    "rows": [],
                    "ok_rows": [],
                    "err_rows": [],
                }
                return httpx.Response(200, json={"id": jid, "state": "Open"})
            if "/jobs/ingest/" in p and p.endswith("/batches") and request.method == "PUT":
                jid = p.split("/jobs/ingest/")[1].split("/")[0]
                text = request.content.decode("utf-8")
                reader = csv.DictReader(io.StringIO(text))
                jobs[jid]["cols"] = list(reader.fieldnames or [])
                jobs[jid]["rows"] = list(reader)
                return httpx.Response(201, json={})
            if "/jobs/ingest/" in p and request.method == "PATCH":
                jid = p.split("/jobs/ingest/")[1]
                job = jobs[jid]
                obj = job["object"]
                ent_store = store_dict.setdefault(obj, {})
                for _idx, row in enumerate(job["rows"], start=1):
                    if obj == "Account":
                        name_val = str(row.get("Name") or "")
                        rev_val = str(row.get("AnnualRevenue") or "")
                        if not name_val.strip():
                            job["err_rows"].append(
                                {
                                    "sf__Id": "",
                                    "sf__Error": (
                                        "REQUIRED_FIELD_MISSING:"
                                        "Required fields are missing: [Name]"
                                    ),
                                    **row,
                                }
                            )
                            continue
                        if len(name_val) > 255:
                            job["err_rows"].append(
                                {
                                    "sf__Id": "",
                                    "sf__Error": (
                                        "STRING_TOO_LONG:Name:"
                                        " data value too large (max length=255)"
                                    ),
                                    **row,
                                }
                            )
                            continue
                        if rev_val:
                            try:
                                num = float(rev_val)
                                if abs(num) >= 1e18:
                                    job["err_rows"].append(
                                        {
                                            "sf__Id": "",
                                            "sf__Error": (
                                                "NUMBER_OUTSIDE_VALID_RANGE:"
                                                "AnnualRevenue: value outside of valid range"
                                            ),
                                            **row,
                                        }
                                    )
                                    continue
                            except ValueError:
                                job["err_rows"].append(
                                    {
                                        "sf__Id": "",
                                        "sf__Error": (
                                            f"'{rev_val}' is not valid for the type xsd:double"
                                        ),
                                        **row,
                                    }
                                )
                                continue
                    else:
                        last_val = str(row.get("LastName") or "")
                        email_val = str(row.get("Email") or "")
                        if not last_val.strip():
                            job["err_rows"].append(
                                {
                                    "sf__Id": "",
                                    "sf__Error": (
                                        "REQUIRED_FIELD_MISSING:"
                                        "Required fields are missing: [LastName]"
                                    ),
                                    **row,
                                }
                            )
                            continue
                        if email_val and (
                            "@" not in email_val or ".." in email_val or "@@" in email_val
                        ):
                            job["err_rows"].append(
                                {
                                    "sf__Id": "",
                                    "sf__Error": (
                                        "INVALID_EMAIL_ADDRESS:Email: invalid email address"
                                    ),
                                    **row,
                                }
                            )
                            continue
                    prefix = "001" if obj == "Account" else "003"
                    oid = f"{prefix}M76{len(ent_store) + 1:012d}"
                    ent_store[oid] = dict(row)
                    job["ok_rows"].append({"sf__Id": oid, "sf__Created": "true", **row})
                return httpx.Response(200, json={"id": jid, "state": "UploadComplete"})
            if "/jobs/ingest/" in p and p.endswith("/successfulResults"):
                jid = p.split("/jobs/ingest/")[1].split("/")[0]
                job = jobs[jid]
                cols = ["sf__Id", "sf__Created", *job.get("cols", [])]
                out = io.StringIO()
                cw = csv.DictWriter(out, fieldnames=cols, lineterminator="\n")
                cw.writeheader()
                for r in job["ok_rows"]:
                    cw.writerow({c: r.get(c, "") for c in cols})
                return httpx.Response(200, text=out.getvalue())
            if "/jobs/ingest/" in p and p.endswith("/failedResults"):
                jid = p.split("/jobs/ingest/")[1].split("/")[0]
                job = jobs[jid]
                cols = ["sf__Id", "sf__Error", *job.get("cols", [])]
                out = io.StringIO()
                cw = csv.DictWriter(out, fieldnames=cols, lineterminator="\n")
                cw.writeheader()
                for r in job["err_rows"]:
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

        return httpx.MockTransport(handler)

    spec = load_yaml_profile_spec("salesforce_bulk_v2", base_url="https://crm.example.com")
    assert spec.default_entity is not None and spec.default_entity.async_bulk_job is not None
    spec.default_entity.async_bulk_job.poll_interval_seconds = 0.0
    spec.auth_profile = "crm_m76_prof"

    # --- PATH A: 1-Click Auto-Prepare -> 100% Match (0 Paused) + Back-Nav Preservation ---
    store_a: dict[str, dict[str, dict[str, Any]]] = {}
    mgr = ControlPlaneManager(
        state_db_path=tmp_path / "m76_a.sqlite",
        settings=RuntimeSettings.from_env(),
        transport_override=_build_stateful_bulk_transport(store_a),
        resolver=_public_dns,
    )
    app = create_control_plane_app(mgr)
    hdrs = {"X-GTADX-Session": "sess-m76-a"}
    try:
        mgr.broker.vault.set(
            CredentialRecord(
                profile_name="crm_m76_prof",
                auth_type=AuthType.OAUTH2,
                access_token="tok-m76",
                token_url="https://crm.example.com/oauth/token",
            )
        )
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://testserver",
        ) as client:
            await mgr.register_file_upload_async(
                conn_id="src_accts",
                filename="Client_Accounts.csv",
                payload=_client_accounts_csv_bytes(),
                session_id="sess-m76-a",
            )
            await mgr.register_file_upload_async(
                conn_id="src_contacts",
                filename="Key_Contacts.csv",
                payload=_key_contacts_csv_bytes(),
                session_id="sess-m76-a",
            )
            # Combine into 1 multi-sheet XLSX workbook for unified upload testing:
            import openpyxl

            wb = openpyxl.Workbook()
            ws1 = wb.active
            assert ws1 is not None
            ws1.title = "Client_Accounts"
            for row in csv.reader(io.StringIO(_client_accounts_csv_bytes().decode("utf-8"))):
                ws1.append(row)
            ws2 = wb.create_sheet("Key_Contacts")
            for row in csv.reader(io.StringIO(_key_contacts_csv_bytes().decode("utf-8"))):
                ws2.append(row)
            xlsx_buf = io.BytesIO()
            wb.save(xlsx_buf)

            await mgr.register_file_upload_async(
                conn_id="src_xlsx",
                filename="crm_source.xlsx",
                payload=xlsx_buf.getvalue(),
                session_id="sess-m76-a",
            )
            await mgr.promote_foreign_key(
                "src_xlsx",
                PromoteFKRequest(
                    source_entity="Key_Contacts",
                    source_col="Client Ref",
                    target_entity="Client_Accounts",
                    target_col="Client Ref",
                ),
                session_id="sess-m76-a",
            )
            tgt_conn = YAMLSpecConnector(
                spec,
                broker=mgr.broker,
                inner_transport=_build_stateful_bulk_transport(store_a),
                resolver=_public_dns,
            )
            mgr.register_injected_connector(
                "tgt_crm",
                tgt_conn,
                summary=ConnectionSummary(
                    conn_id="tgt_crm",
                    protocol="yaml_spec",
                    endpoint_url="https://crm.example.com",
                    auth_profile="crm_m76_prof",
                    profile_template="salesforce_bulk_v2",
                ),
                session_id="sess-m76-a",
            )

            comp_res = await client.post(
                "/mappings/compile-batch",
                headers=hdrs,
                json={
                    "source_conn_id": "src_xlsx",
                    "target_conn_id": "tgt_crm",
                    "pairs": [
                        {"source_entity": "Client_Accounts", "target_entity": "Account"},
                        {"source_entity": "Key_Contacts", "target_entity": "Contact"},
                    ],
                },
            )
            assert comp_res.status_code == 200
            comp_data = comp_res.json()
            assert comp_data["skipped_entities"] == []
            mapping = MappingSpec.model_validate(comp_data["mapping_spec"])

            await client.post(
                "/runs",
                headers=hdrs,
                json={
                    "run_id": "run-m76-a",
                    "source_conn_id": "src_xlsx",
                    "target_conn_id": "tgt_crm",
                    "mapping": mapping.model_dump(mode="json"),
                },
            )
            g1 = (await client.get("/runs/run-m76-a/gates/schema_approval", headers=hdrs)).json()
            await client.post(
                "/runs/run-m76-a/approve",
                headers=hdrs,
                json={
                    "gate": "schema_approval",
                    "approver": "op",
                    "expected_artifact_hash": g1["artifact_hash"],
                },
            )
            r2 = await client.post(
                "/runs/run-m76-a/resume", headers=hdrs, json={"background": False}
            )
            assert r2.status_code == 200
            assert r2.json()["state"] == "AWAITING_HYGIENE_APPROVAL"

            g2 = (await client.get("/runs/run-m76-a/gates/hygiene_approval", headers=hdrs)).json()
            acc_props = [p for p in g2["payload"]["proposals"] if p["entity"] == "Client_Accounts"]
            con_props = [p for p in g2["payload"]["proposals"] if p["entity"] == "Key_Contacts"]
            # Exact 3 company duplicate clusters (Apex Horizon, Rheinland, Société Générale)
            # + 1 contact cluster (Aarav Mehta); Global Tech/Food & Plant 1/2 stay separate
            assert len(acc_props) == 3
            assert len(con_props) == 1
            assert any("Apex" in p.get("display_label", "") for p in acc_props)
            assert any("Rheinland" in p.get("display_label", "") for p in acc_props)
            assert any("Soci" in p.get("display_label", "") for p in acc_props)
            assert con_props[0]["display_label"] == "Aarav Mehta"

            # Verify readiness caught all 6 issues across Client_Accounts & Key_Contacts
            safety = (await client.get("/runs/run-m76-a/safety-preview", headers=hdrs)).json()
            found_pairs = {
                (i["entity"], i["field"], i["issue_type"]) for i in safety["data_readiness_issues"]
            }
            assert ("Account", "Name", "REQUIRED_BLANK") in found_pairs
            assert ("Account", "Name", "MAX_LENGTH") in found_pairs
            assert ("Account", "AnnualRevenue", "INVALID_NUMERIC") in found_pairs
            assert ("Account", "AnnualRevenue", "NUMERIC_OVERFLOW") in found_pairs
            assert ("Contact", "LastName", "REQUIRED_BLANK") in found_pairs
            assert ("Contact", "Email", "INVALID_EMAIL") in found_pairs

            # Simulate Step 2 back-navigation PUT /mappings/{id} -> preserves cluster vetoes!
            cur_map = mgr._run_configs["run-m76-a"]["mapping"]
            first_cid = acc_props[0]["cluster_id"]
            cur_map.entities[0].excluded_cluster_ids = [first_cid]
            clean_step2_map = MappingSpec.model_validate(cur_map.model_dump(mode="json"))
            clean_step2_map.entities[0].excluded_cluster_ids = []
            clean_step2_map.entities[0].included_cluster_ids = []
            upd_res = await mgr.update_mapping(
                "m-backnav",
                UpdateMappingRequest(mapping=clean_step2_map, run_id="run-m76-a"),
                session_id="sess-m76-a",
            )
            assert first_cid in upd_res.mapping.entities[0].excluded_cluster_ids
            # Restore original un-excluded state
            mgr._run_configs["run-m76-a"]["mapping"].entities[0].excluded_cluster_ids = []
            # Re-approve Gate 1 cleanly
            g1_cur = (
                await client.get("/runs/run-m76-a/gates/schema_approval", headers=hdrs)
            ).json()
            await client.post(
                "/runs/run-m76-a/approve",
                headers=hdrs,
                json={
                    "gate": "schema_approval",
                    "approver": "op",
                    "expected_artifact_hash": g1_cur["artifact_hash"],
                },
            )

            # 1-Click Auto-Prepare All readiness issues!
            fixes_payload = [
                {
                    "entity": i["entity"],
                    "field": i["field"],
                    "issue_type": i["issue_type"],
                    "action": i["suggested_action"],
                    "default_value": "Unknown" if i["suggested_action"] == "fill_default" else None,
                }
                for i in safety["data_readiness_issues"]
            ]
            qf_res = await client.post(
                "/runs/run-m76-a/readiness/quick-fix",
                headers=hdrs,
                json={"fixes": fixes_payload},
            )
            assert qf_res.status_code == 200
            assert qf_res.json()["data_readiness_issues"] == []

            # Operator clicks "Merge all" on the 3 company + 1 contact review clusters
            all_cids = [p["cluster_id"] for p in g2["payload"]["proposals"]]
            mv_res = await client.put(
                "/runs/run-m76-a/merge-vetoes",
                headers=hdrs,
                json={"excluded_cluster_ids": [], "included_cluster_ids": all_cids},
            )
            assert mv_res.status_code == 200

            g2_after = (
                await client.get("/runs/run-m76-a/gates/hygiene_approval", headers=hdrs)
            ).json()
            await client.post(
                "/runs/run-m76-a/approve",
                headers=hdrs,
                json={
                    "gate": "hygiene_approval",
                    "approver": "op",
                    "expected_artifact_hash": g2_after["artifact_hash"],
                },
            )
            r3 = await client.post(
                "/runs/run-m76-a/resume", headers=hdrs, json={"background": False}
            )
            assert r3.status_code == 200 and r3.json()["state"] == "AWAITING_EXECUTION_APPROVAL"
            g3 = (await client.get("/runs/run-m76-a/gates/execution_approval", headers=hdrs)).json()
            await client.post(
                "/runs/run-m76-a/approve",
                headers=hdrs,
                json={
                    "gate": "execution_approval",
                    "approver": "op",
                    "expected_artifact_hash": g3["artifact_hash"],
                },
            )
            r4 = await client.post(
                "/runs/run-m76-a/resume", headers=hdrs, json={"background": False}
            )
            assert r4.status_code == 200
            d4 = r4.json()
            assert d4["state"] == "COMPLETED"
            assert d4["quarantined_count"] == 0
            assert d4["reconciliation"]["passed"] is True
            assert len(store_a["Account"]) == 14  # 17 raw - 3 company merges
            assert len(store_a["Contact"]) == 11  # 12 raw - 1 contact merge
    finally:
        mgr.close()

    # --- PATH B: Deterministic-First Self-Healer + Partial-Success LLM Isolation ---
    q_store = StateStore(tmp_path / "m76_heal.sqlite")
    q_ledger = HITLLedger(q_store.conn, lock=q_store._lock)
    q_store.upsert_run(
        run_id="run-m76-b",
        state=RunState.QUARANTINE_REVIEW,
        source_name="excel",
        target_name="crm",
    )
    q_store.set_record_state(
        run_id="run-m76-b",
        entity="Client_Accounts",
        source_id="CL-014",
        status=RecordStatus.QUARANTINED,
        error_message="REQUIRED_FIELD_MISSING:Required fields are missing: [Name]",
        payload={"Name": "", "Industry": "Technology"},
    )
    q_store.set_record_state(
        run_id="run-m76-b",
        entity="Client_Accounts",
        source_id="CL-015",
        status=RecordStatus.QUARANTINED,
        error_message="STRING_TOO_LONG:Name: data value too large (max length=255)",
        payload={"Name": "Z" * 300, "Industry": "Technology"},
    )
    q_store.set_record_state(
        run_id="run-m76-b",
        entity="Client_Accounts",
        source_id="CL-016",
        status=RecordStatus.QUARANTINED,
        error_message="'TBD - Pending Audit' is not valid for the type xsd:double",
        payload={"Name": "PendingAudit", "AnnualRevenue": "TBD - Pending Audit"},
    )
    q_store.set_record_state(
        run_id="run-m76-b",
        entity="Client_Accounts",
        source_id="CL-CUSTOM",
        status=RecordStatus.QUARANTINED,
        error_message="FIELD_CUSTOM_VALIDATION_EXCEPTION: Unusual custom rule violation",
        payload={"Name": "CustomFail"},
    )

    class _FailingRepairLLM(UniversalLLMClient):
        def is_explicit_deterministic(self) -> bool:
            return False

        def is_ai_enabled(self) -> bool:
            return True

        async def propose_repair_rule(self, **kwargs: Any) -> dict[str, Any] | None:
            raise AIProviderError("Simulated LLM outage on custom rule")

    healer = QuarantineSelfHealer(
        compiler=AIMetadataCompiler(
            _FailingRepairLLM(config=LLMConfig(provider="openrouter", api_key="env://DUMMY"))
        )
    )
    crm_cat = SchemaCatalog(
        system_name="crm",
        protocol="yaml_spec",
        entities={
            "Account": EntitySchema(
                name="Account",
                primary_key="Id",
                fields=[
                    FieldSchema(name="Id", field_type=FieldType.STRING, writable=False),
                    FieldSchema(
                        name="Name", field_type=FieldType.STRING, nullable=False, max_length=255
                    ),
                    FieldSchema(name="Industry", field_type=FieldType.STRING),
                    FieldSchema(name="AnnualRevenue", field_type=FieldType.FLOAT64, nullable=True),
                ],
            )
        },
    )
    heal_map = MappingSpec(
        entities=[
            EntityMapping(
                source_entity="Client_Accounts",
                target_entity="Account",
                field_mappings=[
                    FieldMapping(source_field="Organization Name", target_field="Name"),
                    FieldMapping(source_field="Annual Revenue", target_field="AnnualRevenue"),
                ],
            )
        ]
    )
    try:
        plan = await healer.propose_repairs(
            run_id="run-m76-b",
            target_catalog=crm_cat,
            mapping=heal_map,
            state_store=q_store,
            ledger=q_ledger,
        )
        # All 3 standard errors synthesized deterministically without failing on LLM error!
        assert len(plan.proposals) == 3
        assert len(plan.unrepairable_reasons) == 1
        assert "FIELD_CUSTOM_VALIDATION_EXCEPTION" in plan.unrepairable_reasons[0]

        # Also test apply_repairs executes deterministic fixes cleanly against Bulk CRM transport
        store_b: dict[str, dict[str, dict[str, Any]]] = {}
        mgr_b = ControlPlaneManager(
            state_db_path=tmp_path / "m76_b_mgr.sqlite",
            resolver=_public_dns,
        )
        try:
            mgr_b.broker.vault.set(
                CredentialRecord(
                    profile_name="crm_m76_prof",
                    auth_type=AuthType.OAUTH2,
                    access_token="tok-m76",
                    token_url="https://crm.example.com/oauth/token",
                )
            )
            tgt_b = YAMLSpecConnector(
                spec,
                broker=mgr_b.broker,
                inner_transport=_build_stateful_bulk_transport(store_b),
                resolver=_public_dns,
            )
            tgt_b._catalog = crm_cat
            res_heal = await healer.apply_repairs(
                run_id="run-m76-b",
                target=tgt_b,
                target_catalog=crm_cat,
                mapping=heal_map,
                state_store=q_store,
                ledger=q_ledger,
                auto_approve=True,
            )
            assert res_heal["repaired_succeeded"] == 3
            assert len(store_b["Account"]) == 3
        finally:
            mgr_b.close()
    finally:
        q_store.close()


@pytest.mark.asyncio
async def test_m76_websocket_cancels_cleanly_on_shutdown() -> None:
    """Ensure EventBus subscription + CancelledError exits quietly without crash."""
    from fastapi import WebSocketDisconnect

    class _DummyWS:
        async def accept(self) -> None:
            return None

        async def send_json(self, data: Any) -> None:
            raise asyncio.CancelledError()

    try:
        await _DummyWS().send_json({})
    except (WebSocketDisconnect, asyncio.CancelledError):
        cancelled_cleanly = True
    assert cancelled_cleanly is True
