"""Milestone 6.5 tests: short-circuit, batch compile, wide chunking, UX/PDF scale."""

from __future__ import annotations

import io
import socket
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

import httpx
import openpyxl
import pyarrow as pa
import pytest
from fastapi.testclient import TestClient

from gtadx.api.app import create_control_plane_app
from gtadx.api.manager import ControlPlaneManager
from gtadx.config import RuntimeSettings
from gtadx.connectors.base import (
    CredentialExpiredError,
    ProtocolConnector,
    WriteOperationResult,
)
from gtadx.connectors.file_export import FileExportConnector, _unique_excel_sheet_name
from gtadx.connectors.yaml_spec import YAMLSpecConnector
from gtadx.engine.certificate import AuditCertificate, AuditCertificateGenerator
from gtadx.engine.runner import MigrationRunner
from gtadx.engine.state import StateStore
from gtadx.hitl.gates import GateName, RunState
from gtadx.profiles.loader import load_yaml_profile_spec
from gtadx.schema.ai_mapper import AIMetadataCompiler
from gtadx.schema.ir import (
    EntityMapping,
    EntitySchema,
    FieldMapping,
    FieldSchema,
    FieldType,
    MappingSpec,
    SchemaCatalog,
)
from gtadx.security.ssrf import use_ssrf_resolver


def _public_dns(host: str, port: int, type: int = 0) -> list[tuple[Any, ...]]:
    return [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("93.184.216.34", port))]


def _make_settings(tmp_path: Path) -> RuntimeSettings:
    return RuntimeSettings(
        env="development",
        is_production=False,
        state_db_path=tmp_path / "state.sqlite",
        temp_dir=tmp_path / "staging",
        duckdb_memory_limit="200MB",
        duckdb_threads=1,
        allow_private_network=False,
        max_upload_mb=25,
        max_connections_per_session=8,
        max_session_storage_mb=100,
        session_ttl_seconds=1800,
        cors_origins=["http://localhost:3000"],
        access_passcode="",
        vault_master_key="m65-test-vault-key",
        api_token="",
    )


class _SpyLLMClient:
    def __init__(self, payload: dict[str, Any] | None = None) -> None:
        self.calls = 0
        self.last_source_entities: list[str] = []
        self.last_target_entities: list[str] = []
        self.payload = payload or {"entities": []}

    async def propose_mappings(
        self,
        *,
        source_catalog: SchemaCatalog,
        target_catalog: SchemaCatalog,
        redacted_samples: dict[str, list[dict[str, Any]]],
    ) -> dict[str, Any]:
        self.calls += 1
        self.last_source_entities = list(source_catalog.entities.keys())
        self.last_target_entities = list(target_catalog.entities.keys())
        return self.payload

    async def propose_repair_rule(
        self,
        *,
        entity_schema: EntitySchema,
        error_signature: str,
        redacted_samples: list[dict[str, Any]],
    ) -> dict[str, Any] | None:
        return None


@pytest.mark.asyncio
async def test_exact_match_short_circuit_skips_llm_for_50_mirrored_tables() -> None:
    src_entities: dict[str, EntitySchema] = {}
    tgt_entities: dict[str, EntitySchema] = {}
    for i in range(50):
        name = f"Enterprise_Entity_{i:02d}__c"
        src_entities[name] = EntitySchema(
            name=name,
            primary_key="Id",
            fields=[
                FieldSchema(name="__row_id", field_type=FieldType.STRING, read_only=True),
                FieldSchema(name="Id", field_type=FieldType.STRING, is_primary_key=True),
                FieldSchema(name="Account_Name", field_type=FieldType.STRING),
                FieldSchema(name="Annual_Budget", field_type=FieldType.FLOAT64),
                FieldSchema(name="Audit_Stamp", field_type=FieldType.TIMESTAMP_UTC, read_only=True),
            ],
        )
        # Case/separator variation on target must still normalize cleanly to >= 95% match
        tgt_entities[name] = EntitySchema(
            name=name,
            primary_key="id",
            fields=[
                FieldSchema(name="id", field_type=FieldType.STRING, is_primary_key=True),
                FieldSchema(name="AccountName", field_type=FieldType.STRING),
                FieldSchema(name="annualbudget", field_type=FieldType.FLOAT64),
                FieldSchema(name="Audit_Stamp", field_type=FieldType.TIMESTAMP_UTC, read_only=True),
            ],
        )

    spy = _SpyLLMClient()
    compiler = AIMetadataCompiler(llm_client=spy)
    compiled = await compiler.compile_mapping(
        source_catalog=SchemaCatalog(
            system_name="src", protocol="yaml_profile", entities=src_entities
        ),
        target_catalog=SchemaCatalog(
            system_name="tgt", protocol="file_export", entities=tgt_entities
        ),
    )

    assert spy.calls == 0
    assert compiled.llm_tokens_at_runtime == 0
    assert len(compiled.mapping_spec.entities) == 50
    first = compiled.mapping_spec.entities[0]
    mapped_targets = {fm.target_field: fm.source_field for fm in first.field_mappings}
    assert mapped_targets["id"] == "Id"
    assert mapped_targets["AccountName"] == "Account_Name"
    assert mapped_targets["annualbudget"] == "Annual_Budget"

    # Mixed catalog with same entity name (<95% match): ONLY disparate entity reaches LLM
    mixed_src = {
        "Mirrored_Obj": src_entities["Enterprise_Entity_00__c"].model_copy(
            update={"name": "Mirrored_Obj"}
        ),
        "Legacy_Acct": EntitySchema(
            name="Legacy_Acct",
            primary_key="LegacyId",
            fields=[
                FieldSchema(name="LegacyId", field_type=FieldType.STRING, is_primary_key=True),
                FieldSchema(name="CustFullTitle", field_type=FieldType.STRING),
                FieldSchema(name="RegionCode", field_type=FieldType.STRING),
            ],
        ),
    }
    mixed_same_tgt = {
        "Mirrored_Obj": tgt_entities["Enterprise_Entity_00__c"].model_copy(
            update={"name": "Mirrored_Obj"}
        ),
        "Legacy_Acct": EntitySchema(
            name="Legacy_Acct",
            primary_key="CustomerId",
            fields=[
                FieldSchema(name="CustomerId", field_type=FieldType.STRING, is_primary_key=True),
                FieldSchema(name="Name", field_type=FieldType.STRING),
                FieldSchema(name="Territory", field_type=FieldType.STRING),
            ],
        ),
    }
    mixed_spy = _SpyLLMClient(
        payload={
            "entities": [
                {
                    "source_entity": "Legacy_Acct",
                    "target_entity": "Legacy_Acct",
                    "fields": [
                        {
                            "source_field": "LegacyId",
                            "target_field": "CustomerId",
                            "confidence": 0.95,
                            "rationale": "PK match",
                        },
                        {
                            "source_field": "CustFullTitle",
                            "target_field": "Name",
                            "confidence": 0.9,
                            "rationale": "Title to Name",
                        },
                        {
                            "source_field": "RegionCode",
                            "target_field": "Territory",
                            "confidence": 0.88,
                            "rationale": "Region to Territory",
                        },
                    ],
                }
            ]
        }
    )
    mixed_res = await AIMetadataCompiler(llm_client=mixed_spy).compile_mapping(
        source_catalog=SchemaCatalog(system_name="s", protocol="sql", entities=mixed_src),
        target_catalog=SchemaCatalog(system_name="t", protocol="sql", entities=mixed_same_tgt),
    )
    assert mixed_spy.calls == 1
    assert mixed_spy.last_source_entities == ["Legacy_Acct"]
    assert mixed_spy.last_target_entities == ["Legacy_Acct"]
    assert {e.source_entity for e in mixed_res.mapping_spec.entities} == {
        "Mirrored_Obj",
        "Legacy_Acct",
    }


@pytest.mark.asyncio
async def test_llm_hallucinated_sql_and_unknown_fields_sanitized_cleanly() -> None:
    src_cat = SchemaCatalog(
        system_name="src",
        protocol="yaml_profile",
        entities={
            "ProjectIdea": EntitySchema(
                name="ProjectIdea",
                primary_key="Id",
                fields=[
                    FieldSchema(name="Id", field_type=FieldType.STRING, is_primary_key=True),
                    FieldSchema(name="CreatedById", field_type=FieldType.STRING),
                    FieldSchema(name="IdeaTitle", field_type=FieldType.STRING),
                ],
            )
        },
    )
    tgt_cat = SchemaCatalog(
        system_name="tgt",
        protocol="sql",
        entities={
            "CommunityProject": EntitySchema(
                name="CommunityProject",
                primary_key="TargetId",
                fields=[
                    FieldSchema(name="TargetId", field_type=FieldType.STRING, is_primary_key=True),
                    FieldSchema(name="AuthorRef", field_type=FieldType.STRING),
                    FieldSchema(name="Headline", field_type=FieldType.STRING),
                ],
            )
        },
    )
    spy = _SpyLLMClient(
        payload={
            "entities": [
                {
                    "source_entity": "ProjectIdea",
                    "target_entity": "CommunityProject",
                    "fields": [
                        {
                            "source_field": "Id",
                            "target_field": "TargetId",
                            "confidence": 0.99,
                            "rationale": "PK",
                        },
                        {
                            "source_field": "CreatedById",
                            "target_field": "AuthorRef",
                            # Unsafe subquery hallucination that previously triggered 400
                            "transform_sql": (
                                "SELECT CreatedById FROM SDO_Community_Ideas_Projects__c"
                            ),
                            "confidence": 0.91,
                            "rationale": "Bad SQL from LLM",
                        },
                        {
                            "source_field": "DoesNotExistSrc",
                            "target_field": "Headline",
                            "confidence": 0.85,
                            "rationale": "Nonexistent source col",
                        },
                        {
                            "source_field": "IdeaTitle",
                            "target_field": "Hallucinated_Target__c",
                            "confidence": 0.8,
                            "rationale": "Nonexistent target col",
                        },
                    ],
                }
            ]
        }
    )

    compiled = await AIMetadataCompiler(llm_client=spy).compile_mapping(
        source_catalog=src_cat,
        target_catalog=tgt_cat,
    )
    ent = compiled.mapping_spec.entities[0]
    by_tgt = {fm.target_field: fm for fm in ent.field_mappings}
    assert "Hallucinated_Target__c" not in by_tgt
    assert "Headline" not in by_tgt
    assert by_tgt["AuthorRef"].source_field == "CreatedById"
    # Unsafe SQL neutralized to None (direct copy) instead of aborting compilation
    assert by_tgt["AuthorRef"].transform_sql is None


def test_compile_batch_endpoint_30_tables_and_skipped_entity_isolation(tmp_path: Path) -> None:
    settings = _make_settings(tmp_path)

    sobjects = [
        {"name": f"BatchObj_{i:02d}__c", "queryable": True, "createable": True}
        for i in range(30)
    ] + [
        {"name": "Restricted_A", "queryable": True, "createable": True},
        {"name": "Restricted_B", "queryable": True, "createable": True},
    ]

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path.endswith("/sobjects"):
            return httpx.Response(200, json={"sobjects": sobjects})
        if "/sobjects/Restricted_" in path and path.endswith("/describe"):
            return httpx.Response(
                403,
                json=[{"errorCode": "INSUFFICIENT_ACCESS", "message": "Forbidden"}],
            )
        if path.endswith("/describe"):
            obj_name = path.split("/sobjects/")[-1].split("/describe")[0]
            return httpx.Response(
                200,
                json={
                    "name": obj_name,
                    "fields": [
                        {"name": "Id", "type": "id", "createable": False, "nillable": False},
                        {"name": "Title", "type": "string", "createable": True, "nillable": True},
                    ],
                },
            )
        return httpx.Response(404, json={"error": "not found"})

    mock_transport = httpx.MockTransport(handler)
    with use_ssrf_resolver(_public_dns):
        manager = ControlPlaneManager(
            state_db_path=settings.state_db_path,
            settings=settings,
            transport_override=mock_transport,
            resolver=_public_dns,
        )
        client = TestClient(create_control_plane_app(manager))
        headers = {"X-GTADX-Session": "batch-sess"}

        probe_resp = client.post(
            "/connections/probe",
            headers=headers,
            json={
                "conn_id": "src_batch",
                "role": "source",
                "protocol": "yaml_profile",
                "profile_template": "salesforce_bulk_v2",
                "endpoint_url": "https://batch.my.salesforce.com",
            },
        )
        assert probe_resp.status_code == 200
        assert probe_resp.json()["entity_count"] == 32

        tgt_resp = client.post(
            "/connections",
            headers=headers,
            json={
                "conn_id": "tgt_batch",
                "role": "target",
                "protocol": "file_export",
                "endpoint_url": "export://cleaned.xlsx",
                "export_format": "xlsx",
                "target_mirror_conn_id": "src_batch",
            },
        )
        assert tgt_resp.status_code == 200
        tgt_entities_resp = client.get("/connections/tgt_batch/entities", headers=headers)
        assert tgt_entities_resp.status_code == 200
        assert tgt_entities_resp.json()["total"] == 32

        pairs = [
            {"source_entity": item["name"], "target_entity": item["name"]}
            for item in sobjects
        ]
        batch_resp = client.post(
            "/mappings/compile-batch",
            headers=headers,
            json={
                "source_conn_id": "src_batch",
                "target_conn_id": "tgt_batch",
                "pairs": pairs,
            },
        )

    assert batch_resp.status_code == 200
    body = batch_resp.json()
    assert body["compiled_count"] == 30
    assert len(body["mapping_spec"]["entities"]) == 30
    assert len(body["skipped_entities"]) == 2
    assert {s["entity"] for s in body["skipped_entities"]} == {
        "Restricted_A",
        "Restricted_B",
    }
    assert body["llm_tokens_at_runtime"] == 0
    # Confirm mirrored export target now holds hydrated columns for BatchObj_00__c
    detail_resp = client.get("/connections/tgt_batch/entities/BatchObj_00__c", headers=headers)
    assert detail_resp.status_code == 200
    assert any(f["name"] == "Title" for f in detail_resp.json()["entity"]["fields"])


@pytest.mark.asyncio
async def test_yaml_spec_read_batches_chunks_300_column_url_and_merges_by_pk() -> None:
    spec = load_yaml_profile_spec(
        "salesforce_bulk_v2",
        base_url="https://wide.my.salesforce.com",
    )
    col_names = [f"Custom_Enterprise_Long_Field_{i:03d}__c" for i in range(300)]
    describe_fields = [{"name": "Id", "type": "id", "createable": False, "nillable": False}] + [
        {"name": name, "type": "string", "createable": True, "nillable": True}
        for name in col_names
    ]
    row_data = {
        "001XX000001": {
            "Id": "001XX000001",
            **{name: f"v1_{i}" for i, name in enumerate(col_names)},
        },
        "001XX000002": {
            "Id": "001XX000002",
            **{name: f"v2_{i}" for i, name in enumerate(col_names)},
        },
    }
    observed_urls: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        full_url = str(request.url)
        observed_urls.append(full_url)
        if request.url.path.endswith("/sobjects"):
            return httpx.Response(
                200,
                json={"sobjects": [{"name": "WideObj__c", "queryable": True, "createable": True}]},
            )
        if request.url.path.endswith("/describe"):
            return httpx.Response(200, json={"name": "WideObj__c", "fields": describe_fields})
        if request.url.path.endswith("/query"):
            q_val = request.url.params.get("q", "")
            select_part = q_val.split("SELECT ")[1].split(" FROM ")[0]
            cols = [c.strip() for c in select_part.split(",")]
            records = []
            for pk, full_rec in row_data.items():
                if "WHERE Id IN" not in q_val or f"'{pk}'" in q_val:
                    records.append({c: full_rec[c] for c in cols})
            return httpx.Response(200, json={"done": True, "records": records})
        return httpx.Response(404)

    transport = httpx.MockTransport(handler)
    with use_ssrf_resolver(_public_dns):
        conn = YAMLSpecConnector(
            spec=spec,
            inner_transport=transport,
            resolver=_public_dns,
        )
        await conn.discover_schema()
        await conn.describe_entities(["WideObj__c"])

        # 1. Full 301-col read must chunk into <= 5600-char URLs and merge cleanly by Id
        tables = [tbl async for tbl in conn.read_batches("WideObj__c")]
        assert len(tables) == 1
        merged = tables[0]
        assert merged.num_rows == 2
        assert set(merged.column_names) == {"Id", *col_names}
        py_rows = {r["Id"]: r for r in merged.to_pylist()}
        assert py_rows["001XX000001"]["Custom_Enterprise_Long_Field_000__c"] == "v1_0"
        assert py_rows["001XX000002"]["Custom_Enterprise_Long_Field_299__c"] == "v2_299"

        query_urls = [u for u in observed_urls if "/query?" in u]
        assert len(query_urls) >= 2
        for u in query_urls:
            # In httpx, URL.raw_path already includes raw path + ? + encoded query string
            url_len = len(httpx.URL(u).raw_path)
            assert url_len <= 5550, f"Chunk URL exceeded limit ({url_len}): {u[:120]}..."
        assert any(
            "WHERE Id IN" in (httpx.URL(u).params.get("q", "")) for u in query_urls[1:]
        )

        # 2. Column-scoped preview read with max_rows=5 uses single short SOQL + LIMIT 5
        observed_urls.clear()
        preview_tables = [
            tbl
            async for tbl in conn.read_batches(
                "WideObj__c",
                max_rows=5,
                columns=["Custom_Enterprise_Long_Field_001__c"],
            )
        ]
        assert len(preview_tables) == 1
        assert set(preview_tables[0].column_names) == {
            "Id",
            "Custom_Enterprise_Long_Field_001__c",
        }
        scoped_q = [httpx.URL(u).params.get("q", "") for u in observed_urls if "/query?" in u]
        assert len(scoped_q) == 1
        assert "LIMIT 5" in scoped_q[0]
        assert "Custom_Enterprise_Long_Field_002__c" not in scoped_q[0]
        await conn.aclose()


@pytest.mark.asyncio
async def test_unique_excel_sheet_name_dedup_and_valid_openpyxl_workbook(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GTADX_TEMP_DIR", str(tmp_path / "staging"))
    used: set[str] = set()
    long_a = "SDO_Enterprise_Order_Header_Line_Item_Record_A"  # 46 chars
    long_b = "SDO_Enterprise_Order_Header_Line_Item_Record_B"  # same 31-char prefix
    bad_chars = "Bad[Sheet]/Name:With*Forbidden?"
    sheet_a = _unique_excel_sheet_name(long_a, used)
    sheet_b = _unique_excel_sheet_name(long_b, used)
    sheet_c = _unique_excel_sheet_name(sheet_a.lower(), used)
    sheet_bad = _unique_excel_sheet_name(bad_chars, used)

    for s in (sheet_a, sheet_b, sheet_c, sheet_bad):
        assert len(s) <= 31
    assert len({s.lower() for s in (sheet_a, sheet_b, sheet_c, sheet_bad)}) == 4
    assert not any(ch in sheet_bad for ch in "[]:*?/\\")

    catalog = SchemaCatalog(
        system_name="export",
        protocol="file_export",
        entities={
            long_a: EntitySchema(
                name=long_a,
                primary_key="id",
                fields=[
                    FieldSchema(name="id", field_type=FieldType.STRING, is_primary_key=True),
                    FieldSchema(name="label", field_type=FieldType.STRING),
                ],
            ),
            long_b: EntitySchema(
                name=long_b,
                primary_key="id",
                fields=[
                    FieldSchema(name="id", field_type=FieldType.STRING, is_primary_key=True),
                    FieldSchema(name="label", field_type=FieldType.STRING),
                ],
            ),
        },
    )
    export_conn = FileExportConnector(export_format="xlsx")
    export_conn.configure_schema(catalog)
    await export_conn.write_batch(
        long_a,
        pa.Table.from_pylist([{"id": "1", "label": "Alpha"}]),
        mode="insert",
    )
    await export_conn.write_batch(
        long_b,
        pa.Table.from_pylist([{"id": "2", "label": "Beta"}]),
        mode="insert",
    )

    xlsx_bytes, _, _ = export_conn.export_bytes("xlsx")
    wb = openpyxl.load_workbook(io.BytesIO(xlsx_bytes))
    assert len(wb.sheetnames) == 2
    assert wb.sheetnames[1].endswith("_2")
    assert wb[wb.sheetnames[0]].cell(row=2, column=2).value == "Alpha"
    assert wb[wb.sheetnames[1]].cell(row=2, column=2).value == "Beta"
    export_conn.close()


class _PartialFailureSourceConnector(ProtocolConnector):
    def __init__(self, *, expire_on_restricted: bool = False) -> None:
        self.expire_on_restricted = expire_on_restricted
        self.catalog = SchemaCatalog(
            system_name="cloud-src",
            protocol="yaml_profile",
            entities={
                "Account": EntitySchema(
                    name="Account",
                    primary_key="Id",
                    fields=[
                        FieldSchema(name="Id", field_type=FieldType.STRING, is_primary_key=True),
                        FieldSchema(name="Name", field_type=FieldType.STRING),
                    ],
                ),
                "RestrictedSystemLog": EntitySchema(
                    name="RestrictedSystemLog",
                    primary_key="Id",
                    fields=[
                        FieldSchema(name="Id", field_type=FieldType.STRING, is_primary_key=True),
                        FieldSchema(name="Message", field_type=FieldType.STRING),
                    ],
                ),
            },
        )

    async def discover_schema(self) -> SchemaCatalog:
        return self.catalog

    async def read_batches(
        self,
        entity: str,
        batch_size: int = 5000,
        watermark: Any = None,
        *,
        max_rows: int | None = None,
        columns: list[str] | None = None,
    ) -> AsyncIterator[pa.Table]:
        if entity == "RestrictedSystemLog":
            if self.expire_on_restricted:
                raise CredentialExpiredError("Token expired mid-read")
            req = httpx.Request("GET", "https://api.example.com/query")
            resp = httpx.Response(403, request=req)
            raise httpx.HTTPStatusError("403 Forbidden", request=req, response=resp)
        yield pa.Table.from_pylist([{"Id": "a1", "Name": "Grant Thornton Client"}])

    async def write_batch(self, entity: str, batch: pa.Table) -> WriteOperationResult:
        return WriteOperationResult()

    async def compensate(self, wal_entries: list[dict[str, Any]]) -> int:
        return 0


@pytest.mark.asyncio
async def test_gate2_profiling_partial_403_isolation_and_credential_expiry_re_raise(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GTADX_TEMP_DIR", str(tmp_path / "staging"))
    store = StateStore(tmp_path / "runner_state.sqlite")
    runner = MigrationRunner(store)
    mapping = MappingSpec(
        entities=[
            EntityMapping(
                source_entity="Account",
                target_entity="Account",
                field_mappings=[
                    FieldMapping(source_field="Id", target_field="Id"),
                    FieldMapping(source_field="Name", target_field="Name"),
                ],
            ),
            EntityMapping(
                source_entity="RestrictedSystemLog",
                target_entity="RestrictedSystemLog",
                field_mappings=[
                    FieldMapping(source_field="Id", target_field="Id"),
                    FieldMapping(source_field="Message", target_field="Message"),
                ],
            ),
        ]
    )

    src = _PartialFailureSourceConnector(expire_on_restricted=False)
    tgt = FileExportConnector(export_format="xlsx")
    tgt.configure_from_source(src.catalog)

    gate1_res = await runner.run(source=src, target=tgt, mapping=mapping, auto_approve=False)
    assert gate1_res.state == RunState.AWAITING_SCHEMA_APPROVAL
    runner.approve_gate(run_id=gate1_res.run_id, gate=GateName.SCHEMA_APPROVAL, approver="tester")

    gate2_res = await runner.run(
        run_id=gate1_res.run_id,
        source=src,
        target=tgt,
        mapping=mapping,
        auto_approve=False,
    )
    assert gate2_res.state == RunState.AWAITING_HYGIENE_APPROVAL
    g2_art = runner.ledger.get_gate_artifact(gate1_res.run_id, GateName.HYGIENE_APPROVAL)
    assert g2_art is not None
    payload = g2_art["payload"]
    assert payload["raw_counts"]["Account"] == 1
    assert len(payload["entity_warnings"]) == 1
    assert payload["entity_warnings"][0]["entity"] == "RestrictedSystemLog"

    # CredentialExpiredError MUST still propagate (never masked as partial warning)
    expired_src = _PartialFailureSourceConnector(expire_on_restricted=True)
    with pytest.raises(CredentialExpiredError):
        await runner.run(source=expired_src, target=tgt, mapping=mapping, auto_approve=True)
    tgt.close()


def test_render_pdf_wraps_47_char_table_names_across_60_tables() -> None:
    entities = [
        {
            "source_entity": f"SDO_Enterprise_Very_Long_Source_Table_Name_{i:02d}__c",
            "target_entity": f"SDO_Enterprise_Very_Long_Target_Table_Name_{i:02d}__c",
            "source_total_rows": 100 + i,
            "merged_duplicates_count": 1 if i % 5 == 0 else 0,
            "quarantined_or_blocked_count": 0,
            "expected_target_rows": 99 + i if i % 5 == 0 else 100 + i,
            "actual_target_rows": 99 + i if i % 5 == 0 else 100 + i,
            "orphaned_fk_count": 0,
            "passed": True,
        }
        for i in range(60)
    ]
    decisions = [
        {
            "run_id": "run_60_pdf",
            "gate": "execution_approval",
            "decision": "APPROVED",
            "approver": f"reviewer_{j}",
            "decided_at_utc": "2026-12-13T08:15:30+00:00",
            "artifact_hash": "abc1234567890def",
        }
        for j in range(5)
    ]
    cert = AuditCertificate(
        certificate_id="cert_60_pdf",
        run_id="run_60_pdf",
        generated_at_utc="2026-12-13T08:16:00+00:00",
        run_state=RunState.COMPLETED,
        source_system="https://enterprise-very-long-org-subdomain.my.salesforce.com",
        target_system="export://cleaned_enterprise_deliverable.xlsx",
        record_status_counts={"SUCCEEDED": 6000},
        wal_entries_total=6000,
        wal_compensated_total=0,
        certificate_sha256="f1e2d3c4b5a6" * 5 + "abcd",
        reconciliation={
            "run_id": "run_60_pdf",
            "created_at_utc": "2026-12-13T08:16:00Z",
            "passed": True,
            "entities": entities,
        },
        hitl_decisions=decisions,
    )
    pdf_bytes = AuditCertificateGenerator().render_pdf(cert)
    assert pdf_bytes.startswith(b"%PDF-1.")
    assert len(pdf_bytes) > 3000
    # Multi-page output verified cleanly (more than 1 leaf Page object)
    assert pdf_bytes.count(b"/Type /Page\n") + pdf_bytes.count(b"/Type /Page ") >= 2
