"""Milestone 8.0 tests: DuckDB schema-bind validator, structured rule IR & resumable rollback."""

from __future__ import annotations

import json
import urllib.parse
from typing import Any

import httpx
import pyarrow as pa
import pytest
import sqlalchemy as sa
from fastapi.testclient import TestClient

from gtadx.api.app import create_control_plane_app
from gtadx.api.manager import ControlPlaneManager
from gtadx.connectors.base import CompensationEvidence, CompensationReceipt, compensation_request
from gtadx.connectors.identity import destination_identities
from gtadx.connectors.odata import ODataConnector
from gtadx.connectors.openapi import OpenAPIConnector
from gtadx.connectors.sql import SQLConnector
from gtadx.connectors.yaml_spec import YAMLConnectorSpec, YAMLSpecConnector
from gtadx.engine.runner import MigrationRunner
from gtadx.engine.sql_probe import validate_expression_against_schema
from gtadx.engine.state import RecordStatus, StateStore, WALAction
from gtadx.hitl.gates import GateName, RunState
from gtadx.hygiene.rule_compiler import (
    BusinessRuleCompiler,
    BusinessRuleEngine,
    BusinessRuleSpec,
    StructuredRuleCondition,
    StructuredRuleIR,
    compile_structured_rule,
    deterministic_compile_business_rule,
    validate_business_rule_sql,
)
from gtadx.profiles.loader import load_profile_template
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
from gtadx.schema.llm_provider import LLMConfig, UniversalLLMClient


def _prescription_line_entity() -> EntitySchema:
    return EntitySchema(
        name="Prescription Line",
        primary_key="Prescription Line ID",
        fields=[
            FieldSchema(
                name="Prescription Line ID", field_type=FieldType.STRING, is_primary_key=True
            ),
            FieldSchema(name="Route", field_type=FieldType.STRING),
            FieldSchema(name="Dosage", field_type=FieldType.STRING),
            FieldSchema(name="Quantity", field_type=FieldType.INT64),
        ],
    )


def _care_action_entity() -> EntitySchema:
    return EntitySchema(
        name="Care_Action",
        primary_key="Care Action ID",
        fields=[
            FieldSchema(name="Care Action ID", field_type=FieldType.STRING, is_primary_key=True),
            FieldSchema(name="Action Status", field_type=FieldType.STRING),
            FieldSchema(name="Priority", field_type=FieldType.INT64),
            FieldSchema(name="Title", field_type=FieldType.STRING),
        ],
    )


def test_sql_probe_validates_exact_quoted_columns_and_rejects_placeholders() -> None:
    ent = _prescription_line_entity()
    validate_expression_against_schema('TRIM("Route")', ent)
    validate_expression_against_schema('"Quantity" > 5', ent, expect_boolean=True)

    with pytest.raises(ValueError, match="col"):
        validate_expression_against_schema("TRIM(col)", ent)

    with pytest.raises(ValueError):
        validate_expression_against_schema('"Route"', ent, expect_boolean=True)

    with pytest.raises(ValueError):
        validate_expression_against_schema('COALESCE("Route", FALSE)', ent, expect_boolean=True)


@pytest.mark.asyncio
async def test_llm_placeholder_trim_col_neutralized_and_prompt_clean() -> None:
    captured_prompt = ""

    class _MockLLM:
        async def propose_mappings(
            self,
            *,
            source_catalog: SchemaCatalog,
            target_catalog: SchemaCatalog,
            redacted_samples: dict[str, list[dict[str, Any]]],
        ) -> dict[str, Any]:
            return {
                "entities": [
                    {
                        "source_entity": "Prescription Line",
                        "target_entity": "Prescription_Line__c",
                        "fields": [
                            {
                                "source_field": "Route",
                                "target_field": "Route__c",
                                "confidence": 0.95,
                                "rationale": "Exact match",
                                "transform_sql": "TRIM(col)",
                                "mapping_kind": "sql_expr",
                            },
                            {
                                "source_field": "Dosage",
                                "target_field": "Dosage__c",
                                "confidence": 0.95,
                                "rationale": "Valid quoted expr",
                                "transform_sql": 'TRIM("Dosage")',
                                "mapping_kind": "sql_expr",
                            },
                        ],
                    }
                ]
            }

        async def propose_repair_rule(self, **kwargs: Any) -> dict[str, Any] | None:
            return None

    src_ent = _prescription_line_entity()
    tgt_ent = EntitySchema(
        name="Prescription_Line__c",
        primary_key="Id",
        fields=[
            FieldSchema(
                name="Id", field_type=FieldType.STRING, is_primary_key=True, read_only=True
            ),
            FieldSchema(name="Route__c", field_type=FieldType.STRING),
            FieldSchema(name="Dosage__c", field_type=FieldType.STRING),
        ],
    )
    compiler = AIMetadataCompiler(llm_client=_MockLLM())
    compiled = await compiler.compile_mapping(
        source_catalog=SchemaCatalog(
            system_name="src", protocol="file", entities={"Prescription Line": src_ent}
        ),
        target_catalog=SchemaCatalog(
            system_name="tgt", protocol="yaml_spec", entities={"Prescription_Line__c": tgt_ent}
        ),
        sample_rows_by_entity={
            "Prescription Line": [
                {
                    "Prescription Line ID": "PL-1",
                    "Route": " Oral ",
                    "Dosage": " 10mg ",
                    "Quantity": 2,
                }
            ]
        },
    )
    fms = {fm.target_field: fm for fm in compiled.mapping_spec.entities[0].field_mappings}
    assert fms["Route__c"].transform_sql is None
    assert fms["Route__c"].mapping_kind == "direct"
    assert fms["Dosage__c"].transform_sql == 'TRIM("Dosage")'

    # Ensure UniversalLLMClient prompt removes generic TRIM(col) placeholder
    def _handler(request: httpx.Request) -> httpx.Response:
        nonlocal captured_prompt
        body = json.loads(request.content.decode("utf-8"))
        captured_prompt = body["messages"][0]["content"]
        return httpx.Response(
            200,
            json={"choices": [{"message": {"content": '{"entities": []}'}}]},
        )

    cfg = LLMConfig(
        provider="openai",
        base_url="https://api.example.test/v1",
        model="gpt-4o-mini",
        secret_ref="env://TEST_LLM_KEY_M8",
        allow_private_network=False,
        fallback_to_deterministic=False,
    )
    client = UniversalLLMClient(
        config=cfg,
        inner_transport=httpx.MockTransport(_handler),
        dns_resolver=lambda host, port, *a, **kw: [
            (2, 1, 6, "", ("93.184.216.34", int(port or 443)))
        ],
    )
    import os

    os.environ["TEST_LLM_KEY_M8"] = "sk-test-placeholder-only"
    try:
        await client.propose_mappings(
            source_catalog=SchemaCatalog(
                system_name="src", protocol="file", entities={"Prescription Line": src_ent}
            ),
            target_catalog=SchemaCatalog(
                system_name="tgt", protocol="yaml_spec", entities={"Prescription_Line__c": tgt_ent}
            ),
            redacted_samples={},
        )
    finally:
        os.environ.pop("TEST_LLM_KEY_M8", None)

    assert "TRIM(col)" not in captured_prompt
    assert 'TRIM("Route")' in captured_prompt
    assert "NEVER generic placeholders" in captured_prompt


def test_put_mappings_rejects_trim_col_with_http_400() -> None:
    mgr = ControlPlaneManager(state_db_path=":memory:")
    src_ent = _prescription_line_entity()
    tgt_ent = EntitySchema(
        name="Prescription_Line__c",
        primary_key="Id",
        fields=[
            FieldSchema(name="Id", field_type=FieldType.STRING, is_primary_key=True),
            FieldSchema(name="Route__c", field_type=FieldType.STRING),
        ],
    )

    class _FakeSrc:
        async def discover_schema(self) -> SchemaCatalog:
            return SchemaCatalog(
                system_name="src", protocol="sql", entities={"Prescription Line": src_ent}
            )

        async def inspect_side_effects(self) -> list[Any]:
            return []

        async def read_batches(self, entity: str, **kw: Any):
            yield pa.Table.from_pylist([])

        async def write_batch(self, *a: Any, **kw: Any) -> list[Any]:
            return []

        async def compensate(self, *a: Any, **kw: Any) -> None:
            return None

    class _FakeTgt:
        async def discover_schema(self) -> SchemaCatalog:
            return SchemaCatalog(
                system_name="tgt", protocol="sql", entities={"Prescription_Line__c": tgt_ent}
            )

        async def inspect_side_effects(self) -> list[Any]:
            return []

        async def read_batches(self, entity: str, **kw: Any):
            yield pa.Table.from_pylist([])

        async def write_batch(self, *a: Any, **kw: Any) -> list[Any]:
            return []

        async def compensate(self, *a: Any, **kw: Any) -> None:
            return None

    from gtadx.api.models import ConnectionSummary

    mgr.register_injected_connector(
        "src_conn",
        _FakeSrc(),
        summary=ConnectionSummary(conn_id="src_conn", protocol="sql", endpoint_url="sqlite:///:memory:"),
    )
    mgr.register_injected_connector(
        "tgt_conn",
        _FakeTgt(),
        summary=ConnectionSummary(conn_id="tgt_conn", protocol="sql", endpoint_url="sqlite:///:memory:"),
    )

    app = create_control_plane_app(mgr)
    with TestClient(app) as client:
        # Compile batch to associate mapping_id -> src_conn
        c_resp = client.post(
            "/mappings/compile-batch",
            json={
                "source_conn_id": "src_conn",
                "target_conn_id": "tgt_conn",
                "mapping_id": "map-m8",
                "pairs": [
                    {
                        "source_entity": "Prescription Line",
                        "target_entity": "Prescription_Line__c",
                    }
                ],
            },
        )
        assert c_resp.status_code == 200

        bad_mapping = {
            "entities": [
                {
                    "source_entity": "Prescription Line",
                    "target_entity": "Prescription_Line__c",
                    "field_mappings": [
                        {
                            "source_field": "Route",
                            "target_field": "Route__c",
                            "mapping_kind": "sql_expr",
                            "transform_sql": "TRIM(col)",
                        }
                    ],
                }
            ]
        }
        put_resp = client.put("/mappings/map-m8", json={"mapping": bad_mapping})
        assert put_resp.status_code == 400
        assert "does not exist" in put_resp.json()["detail"].lower()

        good_mapping = {
            "entities": [
                {
                    "source_entity": "Prescription Line",
                    "target_entity": "Prescription_Line__c",
                    "field_mappings": [
                        {
                            "source_field": "Route",
                            "target_field": "Route__c",
                            "mapping_kind": "sql_expr",
                            "transform_sql": 'TRIM("Route")',
                        }
                    ],
                }
            ]
        }
        ok_resp = client.put("/mappings/map-m8", json={"mapping": good_mapping})
        assert ok_resp.status_code == 200


@pytest.mark.asyncio
async def test_runner_preflight_blocks_unbound_transform_sql_before_writes() -> None:
    store = StateStore(":memory:")
    runner = MigrationRunner(store)
    writes_seen = 0

    class _Src:
        async def discover_schema(self) -> SchemaCatalog:
            return SchemaCatalog(
                system_name="src",
                protocol="sql",
                entities={"Prescription Line": _prescription_line_entity()},
            )

        async def inspect_side_effects(self) -> list[Any]:
            return []

        async def read_batches(self, entity: str, **kw: Any):
            yield pa.Table.from_pylist(
                [
                    {
                        "Prescription Line ID": "1",
                        "Route": "Oral",
                        "Dosage": "5mg",
                        "Quantity": 1,
                    }
                ]
            )

        async def write_batch(self, *a: Any, **kw: Any) -> list[Any]:
            return []

        async def compensate(self, *a: Any, **kw: Any) -> None:
            return None

    class _Tgt:
        async def discover_schema(self) -> SchemaCatalog:
            return SchemaCatalog(
                system_name="tgt",
                protocol="sql",
                entities={
                    "Prescription_Line__c": EntitySchema(
                        name="Prescription_Line__c",
                        primary_key="Id",
                        fields=[
                            FieldSchema(
                                name="Id", field_type=FieldType.STRING, is_primary_key=True
                            ),
                            FieldSchema(name="Route__c", field_type=FieldType.STRING),
                        ],
                    )
                },
            )

        async def inspect_side_effects(self) -> list[Any]:
            return []

        async def read_batches(self, entity: str, **kw: Any):
            yield pa.Table.from_pylist([])

        async def write_batch(self, *a: Any, **kw: Any) -> list[Any]:
            nonlocal writes_seen
            writes_seen += 1
            return []

        async def compensate(self, *a: Any, **kw: Any) -> None:
            return None

    bad_map = MappingSpec(
        entities=[
            EntityMapping(
                source_entity="Prescription Line",
                target_entity="Prescription_Line__c",
                field_mappings=[
                    FieldMapping(
                        source_field="Route",
                        target_field="Route__c",
                        mapping_kind="sql_expr",
                        transform_sql="TRIM(col)",
                    )
                ],
            )
        ]
    )
    with pytest.raises(ValueError, match="col"):
        await runner.run(source=_Src(), target=_Tgt(), mapping=bad_map, auto_approve=True)
    assert writes_seen == 0


@pytest.mark.asyncio
async def test_structured_business_rule_compiler_and_exact_row_counts() -> None:
    schema = _care_action_entity()
    tbl = pa.Table.from_pylist(
        [
            {"Care Action ID": "1", "Action Status": "Completed", "Priority": 1, "Title": "A"},
            {"Care Action ID": "2", "Action Status": " cancelled ", "Priority": 2, "Title": "B"},
            {"Care Action ID": "3", "Action Status": "Open", "Priority": 5, "Title": "C"},
            {"Care Action ID": "4", "Action Status": None, "Priority": 10, "Title": "D"},
        ]
    )
    engine = BusinessRuleEngine()

    # 1. Deterministic NL: "Remove care actions that are completed"
    r1 = deterministic_compile_business_rule(
        schema=schema, rule_text="Remove care actions that are completed"
    )
    p1 = engine.preview_impact(table=tbl, schema=schema, rule=r1)
    assert p1.rows_before == 4
    assert p1.rows_excluded == 1

    # 2. Deterministic NL: "Remove care actions that are either completed or cancelled"
    r2 = deterministic_compile_business_rule(
        schema=schema,
        rule_text="Remove care actions that are either completed or cancelled",
    )
    p2 = engine.preview_impact(table=tbl, schema=schema, rule=r2)
    assert p2.rows_before == 4
    assert p2.rows_excluded == 2
    assert r2.exclude_where_sql and "coalesce" not in r2.exclude_where_sql.lower()

    # 3. Structured IR numeric filter + fuzzy column match
    r3 = compile_structured_rule(
        StructuredRuleIR(
            action="exclude",
            logic="AND",
            conditions=[StructuredRuleCondition(column="priority", op="gte", value=5)],
            rationale="Skip low priority",
        ),
        schema=schema,
        rule_text="Exclude priority >= 5",
    )
    p3 = engine.preview_impact(table=tbl, schema=schema, rule=r3)
    assert p3.rows_excluded == 2

    # 4. Structured IR update rule (bare literal string value + case-insensitive condition)
    r4 = compile_structured_rule(
        StructuredRuleIR(
            action="update",
            logic="AND",
            conditions=[StructuredRuleCondition(column="status", op="eq", value="open")],
            column_updates={"Action Status": "In Progress"},
            rationale="Promote open items",
        ),
        schema=schema,
        rule_text="Set status to In Progress when open",
    )
    p4 = engine.preview_impact(table=tbl, schema=schema, rule=r4)
    assert p4.rows_excluded == 0
    assert p4.rows_modified == 1

    # 5. LLM returning COALESCE(varchar, FALSE) on attempt 1 retries into structured IR cleanly
    attempts = 0

    class _RetryingRuleLLM:
        def is_explicit_deterministic(self) -> bool:
            return False

        def is_ai_enabled(self) -> bool:
            return True

        async def compile_business_rule(self, **kwargs: Any) -> dict[str, Any]:
            nonlocal attempts
            attempts += 1
            if attempts == 1:
                return {"where_sql": 'COALESCE("Action Status", FALSE)'}
            return {
                "action": "exclude",
                "logic": "OR",
                "conditions": [
                    {"column": "action status", "op": "in", "value": ["completed", "cancelled"]}
                ],
                "rationale": "Exclude completed or cancelled",
            }

    compiler = BusinessRuleCompiler(llm_client=_RetryingRuleLLM())  # type: ignore[arg-type]
    r5 = await compiler.compile(
        schema=schema,
        rule_text="Remove care actions that are either completed or cancelled",
    )
    assert attempts == 2
    p5 = engine.preview_impact(table=tbl, schema=schema, rule=r5)
    assert p5.rows_excluded == 2

    # 6. Direct validation strictly rejects COALESCE(varchar, FALSE)
    with pytest.raises(ValueError):
        validate_business_rule_sql(
            BusinessRuleSpec(
                rule_id="bad",
                entity="Care_Action",
                rule_text="bad",
                exclude_where_sql='COALESCE("Action Status", FALSE)',
            ),
            schema,
        )


@pytest.mark.asyncio
async def test_yaml_batch_delete_500_ids_idempotent_and_chunk_checkpoint_resume() -> None:
    rendered = load_profile_template(
        "salesforce_bulk_v2",
        base_url="https://acme.my.salesforce.com",
        auth_profile="sf_test",
        api_version="v61.0",
        allow_private_network=False,
    )
    spec = YAMLConnectorSpec.model_validate(rendered)
    calls: list[httpx.Request] = []
    fail_second_batch = True
    # This fixture guarantees refusal before execution for this exact code.
    spec.entities["Account"].batch_delete.refusal_codes = frozenset({"SERVER_UNAVAILABLE"})

    def _handler(request: httpx.Request) -> httpx.Response:
        calls.append(request)
        if request.url.path == "/services/data/v61.0/composite/sobjects":
            ids = urllib.parse.unquote(request.url.params["ids"]).split(",")
            assert len(ids) <= 200
            if fail_second_batch and len(calls) == 2:
                return httpx.Response(
                    200,
                    json=[
                        {
                            "id": tid,
                            "success": False,
                            "errors": [{"statusCode": "SERVER_UNAVAILABLE", "message": "boom"}],
                        }
                        for tid in ids
                    ],
                )
            results = []
            for idx, tid in enumerate(ids):
                if idx == 0:
                    results.append(
                        {
                            "id": tid,
                            "success": False,
                            "errors": [
                                {"statusCode": "ENTITY_IS_DELETED", "message": "already gone"}
                            ],
                        }
                    )
                else:
                    results.append({"id": tid, "success": True, "errors": []})
            return httpx.Response(200, json=results)
        return httpx.Response(404)

    conn = YAMLSpecConnector(
        spec,
        inner_transport=httpx.MockTransport(_handler),
        resolver=lambda host, port, *a, **kw: [
            (2, 1, 6, "", ("93.184.216.34", int(port or 443)))
        ],
    )
    try:
        # Direct 500-ID batch delete => exactly 3 calls (200, 200, 100)
        ids_500 = [f"001XX000000{i:04d}AA" for i in range(500)]
        fail_second_batch = False
        res = await conn.compensate_batch("Account", action="delete", target_ids=ids_500)
        assert len(calls) == 3
        assert len(res.succeeded_ids) == 500
        assert res.failed_errors == {}

        # Now test per-chunk WAL checkpointing + partial resume via MigrationRunner
        calls.clear()
        fail_second_batch = True
        store = StateStore(":memory:")
        runner = MigrationRunner(store)
        run_id = "run-rb-resume"
        store.upsert_run(
            run_id=run_id,
            state=RunState.COMPLETED,
            source_name="src",
            target_name="tgt",
        )
        wal_rows = [
            (WALAction.CREATED, "Account", tid, f"src-{i}", None)
            for i, tid in enumerate(ids_500)
        ]
        spec.metadata_discovery = None  # This isolated endpoint serves the static Account schema.
        store.pin_destinations(run_id, destination_identities(
            conn, await conn.discover_schema(), {"Account"},
        ))
        store.append_wal_bulk(run_id=run_id, entries=wal_rows)
        store.set_record_states_bulk(
            [
                {
                    "run_id": run_id,
                    "entity": "Account",
                    "source_id": f"src-{i}",
                    "status": RecordStatus.SUCCEEDED,
                    "target_id": tid,
                }
                for i, tid in enumerate(ids_500)
            ]
        )
        mapping = MappingSpec(
            entities=[
                EntityMapping(
                    source_entity="Account",
                    target_entity="Account",
                    field_mappings=[],
                )
            ]
        )
        rb1 = await runner.rollback(run_id=run_id, target=conn, mapping=mapping)
        assert rb1.state == RunState.COMPLETED
        assert rb1.compensated_count == 300  # chunk 1 (200) + chunk 3 (100) succeeded!
        assert rb1.failed_count == 200
        assert "Reversed 300 of 500 records" in (rb1.error_message or "")
        assert len(store.get_applied_wal_reverse(run_id)) == 200

        # Resume rollback: only remaining 200 IDs sent (1 call, zero duplicate deletes!)
        calls.clear()
        fail_second_batch = False
        rb2 = await runner.rollback(run_id=run_id, target=conn, mapping=mapping)
        assert rb2.state == RunState.ROLLED_BACK
        assert rb2.compensated_count == 200
        assert len(calls) == 1
        assert len(store.get_applied_wal_reverse(run_id)) == 0
    finally:
        await conn.aclose()


@pytest.mark.asyncio
async def test_sql_odata_openapi_batch_rollback_and_idempotency(tmp_path) -> None:
    # 1. SQL chunked IN delete (0 rows deleted = idempotent success)
    db_file = tmp_path / "rb_sql.sqlite"
    eng = sa.create_engine(f"sqlite:///{db_file}")
    with eng.begin() as c:
        c.execute(sa.text("CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT)"))
        c.execute(
            sa.text("INSERT INTO items (id, name) VALUES (:i, :n)"),
            [{"i": i, "n": f"item-{i}"} for i in range(1, 601)],
        )
    eng.dispose()
    sql_conn = SQLConnector(f"sqlite:///{db_file}")
    try:
        res_sql = await sql_conn.compensate_batch(
            "items",
            action="delete",
            target_ids=[str(i) for i in range(1, 651)],  # includes 50 absent rows
        )
        assert len(res_sql.succeeded_ids) == 650
        assert res_sql.failed_errors == {}
    finally:
        sql_conn.close()

    # 2. Neither endpoint 404 nor an uncorrelated body proves record absence.
    odata_seen = 0

    def _odata_handler(request: httpx.Request) -> httpx.Response:
        nonlocal odata_seen
        if request.url.path == "/$metadata":
            xml = (
                '<edmx:Edmx Version="4.0" xmlns:edmx="http://docs.oasis-open.org/odata/ns/edmx">'
                '<edmx:DataServices><Schema Namespace="S" xmlns="http://docs.oasis-open.org/odata/ns/edm">'
                '<EntityType Name="Item"><Key><PropertyRef Name="Id"/></Key>'
                '<Property Name="Id" Type="Edm.String" Nullable="false"/></EntityType>'
                '<EntityContainer Name="C">'
                '<EntitySet Name="Items" EntityType="S.Item"/></EntityContainer>'
                "</Schema></edmx:DataServices></edmx:Edmx>"
            )
            return httpx.Response(200, content=xml.encode("utf-8"), headers={"x-csrf-token": "tok"})
        if request.method == "DELETE":
            odata_seen += 1
            if odata_seen == 2:
                return httpx.Response(404)
            if odata_seen == 3:
                return httpx.Response(400, text='{"error": "ENTITY_IS_DELETED"}')
            return httpx.Response(204)
        return httpx.Response(404)

    # Bypass real DNS for test host
    from gtadx.security.ssrf import use_ssrf_resolver

    with use_ssrf_resolver(
        lambda host, port, *a, **kw: [(2, 1, 6, "", ("93.184.216.34", int(port or 443)))]
    ):
        odata = ODataConnector(
            "https://odata.example.test",
            inner_transport=httpx.MockTransport(_odata_handler),
        )
        try:
            ores = await odata.compensate_batch(
                "Items", action="delete", target_ids=["a", "b", "c", "d"]
            )
            assert ores.succeeded_ids == ["a", "d"] and set(ores.failed_errors) == {"b", "c"}
            assert odata_seen == 4
        finally:
            await odata.aclose()

        openapi_seen = 0

        def _oa_handler(request: httpx.Request) -> httpx.Response:
            nonlocal openapi_seen
            if request.url.path == "/openapi.json":
                return httpx.Response(
                    200,
                    json={
                        "openapi": "3.0.3",
                        "paths": {
                            "/items": {
                                "get": {
                                    "responses": {
                                        "200": {
                                            "content": {
                                                "application/json": {
                                                    "schema": {
                                                        "type": "array",
                                                        "items": {
                                                            "$ref": "#/components/schemas/Item"
                                                        },
                                                    }
                                                }
                                            }
                                        }
                                    }
                                }
                            },
                            "/items/{id}": {"delete": {"responses": {"204": {}}}},
                        },
                        "components": {
                            "schemas": {
                                "Item": {
                                    "type": "object",
                                    "properties": {"id": {"type": "string"}},
                                }
                            }
                        },
                    },
                )
            if request.method == "DELETE":
                openapi_seen += 1
                return httpx.Response(404 if openapi_seen == 1 else 204)
            return httpx.Response(404)

        oa = OpenAPIConnector(
            "https://api.example.test",
            inner_transport=httpx.MockTransport(_oa_handler),
        )
        try:
            ares = await oa.compensate_batch("items", action="delete", target_ids=["x", "y"])
            assert ares.succeeded_ids == ["y"] and set(ares.failed_errors) == {"x"}
            assert openapi_seen == 2
        finally:
            await oa.aclose()


def test_background_rollback_endpoint_returns_202_and_completes() -> None:
    mgr = ControlPlaneManager(state_db_path=":memory:")
    deleted: list[str] = []

    class _FakeTarget:
        def destination_address(self, schema):
            return "background"

        async def discover_schema(self) -> SchemaCatalog:
            return self.catalog()

        def catalog(self) -> SchemaCatalog:
            return SchemaCatalog(
                system_name="tgt",
                protocol="sql",
                entities={
                    "Child": EntitySchema(
                        name="Child",
                        primary_key="id",
                        fields=[FieldSchema(name="id", field_type=FieldType.STRING)],
                        foreign_keys=[
                            ForeignKeyEdge(
                                source_entity="Child",
                                source_field="parent_id",
                                target_entity="Parent",
                                target_field="id",
                            )
                        ],
                    ),
                    "Parent": EntitySchema(
                        name="Parent",
                        primary_key="id",
                        fields=[FieldSchema(name="id", field_type=FieldType.STRING)],
                    ),
                },
            )

        async def inspect_side_effects(self) -> list[Any]:
            return []

        async def read_batches(self, entity: str, **kw: Any):
            yield pa.Table.from_pylist([])

        async def write_batch(self, *a: Any, **kw: Any) -> list[Any]:
            return []

        async def compensate(
            self, entity: str, *, action, target_id: str, patch_fields=None
        ) -> CompensationReceipt:
            deleted.append(f"{entity}:{target_id}")
            return compensation_request(entity, action, target_id).with_evidence(
                CompensationEvidence.VERIFIED
            )

    from gtadx.api.models import ConnectionSummary

    mgr.register_injected_connector(
        "tgt_bg",
        _FakeTarget(),
        summary=ConnectionSummary(conn_id="tgt_bg", protocol="sql", endpoint_url="sqlite:///:memory:"),
    )
    run_id = "run-bg-rb"
    mgr.state.upsert_run(
        run_id=run_id,
        state=RunState.COMPLETED,
        source_name="src",
        target_name="tgt",
        session_id="default",
    )
    mgr._run_session[run_id] = "default"
    mgr._run_configs[run_id] = {
        "source_conn_id": "tgt_bg",
        "target_conn_id": "tgt_bg",
        "mapping": MappingSpec(
            entities=[
                EntityMapping(source_entity="Parent", target_entity="Parent", field_mappings=[]),
                EntityMapping(source_entity="Child", target_entity="Child", field_mappings=[]),
            ]
        ),
    }
    mgr.state.pin_destinations(run_id, destination_identities(
        _FakeTarget(), _FakeTarget().catalog(), {"Child", "Parent"},
    ))
    mgr.state.append_wal_bulk(
        run_id=run_id,
        entries=[
            (WALAction.CREATED, "Parent", "p1", "sp1", None),
            (WALAction.CREATED, "Child", "c1", "sc1", None),
        ],
    )
    # Persist rollback_order in SCHEMA_APPROVAL gate artifact: Child before Parent
    mgr.runner.ledger.save_gate_artifact(
        run_id=run_id,
        gate=GateName.SCHEMA_APPROVAL,
        artifact_hash="h1",
        artifact_payload={"plan": {"rollback_order": ["Child", "Parent"]}},
    )

    app = create_control_plane_app(mgr)
    with TestClient(app) as client:
        rb = client.post(
            f"/runs/{run_id}/rollback?background=true",
            json={"confirm_sequence_gaps": True},
        )
        assert rb.status_code == 202
        assert rb.json()["state"] == "ROLLING_BACK"

        import time

        deadline = time.time() + 5.0
        final_state = ""
        while time.time() < deadline:
            r = client.get(f"/runs/{run_id}")
            assert r.status_code == 200
            final_state = r.json()["state"]
            if final_state == "ROLLED_BACK":
                break
            time.sleep(0.05)

        assert final_state == "ROLLED_BACK"
        assert deleted == ["Child:c1", "Parent:p1"]
