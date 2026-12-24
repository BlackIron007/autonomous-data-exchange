"""Milestone 7.2 backend tests: idempotency, LLM hardening, safety scoping & E2E."""

from __future__ import annotations

import json
from typing import Any

import httpx
import pyarrow as pa
import pytest
from fastapi.testclient import TestClient

from gtadx.api.app import create_control_plane_app
from gtadx.api.manager import ControlPlaneManager
from gtadx.auth.broker import ConnectionBroker
from gtadx.auth.vault import EncryptedEnvelopeVault
from gtadx.connectors.base import WriteOperationResult, call_inspect_side_effects
from gtadx.connectors.graphql import GraphQLConnector
from gtadx.connectors.odata import ODataConnector
from gtadx.connectors.openapi import OpenAPIConnector
from gtadx.connectors.yaml_spec import YAMLProfileSpec, YAMLSpecConnector
from gtadx.engine.runner import MigrationRunner
from gtadx.engine.self_heal import QuarantineSelfHealer, classify_quarantine_error
from gtadx.engine.state import RecordStatus, StateStore
from gtadx.hitl.gates import RunState
from gtadx.hitl.ledger import HITLLedger
from gtadx.hygiene.normalize import normalize_numeric_currency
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
from gtadx.security.ssrf import use_ssrf_resolver


def _public_dns(host: str, port: int, **kwargs: Any) -> list[Any]:
    return [(2, 1, 6, "", ("93.184.216.34", port))]


@pytest.mark.asyncio
async def test_yaml_spec_supports_idempotency_key_and_profiles() -> None:
    """YAML profiles declare supports_idempotency_key=False and omit Idempotency-Key."""
    assert YAMLProfileSpec.__name__ == "YAMLConnectorSpec"
    bulk_tmpl = load_yaml_profile_spec("salesforce_bulk_v2", base_url="https://api.example.com")
    comp_tmpl = load_yaml_profile_spec(
        "salesforce_composite_graph", base_url="https://api.example.com"
    )
    assert bulk_tmpl.supports_idempotency_key is False
    assert comp_tmpl.supports_idempotency_key is False

    seen_headers: list[dict[str, str]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen_headers.append({k.lower(): v for k, v in request.headers.items()})
        path = request.url.path
        if path.endswith("/sobjects"):
            return httpx.Response(200, json={"sobjects": [{"name": "Account"}]})
        if "/sobjects/Account/describe" in path:
            return httpx.Response(
                200,
                json={
                    "fields": [
                        {"name": "Id", "type": "id", "createable": False, "autoNumber": True},
                        {"name": "Name", "type": "string", "createable": True},
                    ]
                },
            )
        if request.method == "POST" and path.endswith("/jobs/ingest"):
            return httpx.Response(200, json={"id": "job-1"})
        if request.method == "PUT" and "/batches" in path:
            return httpx.Response(201)
        if request.method == "PATCH" and "/jobs/ingest/job-1" in path:
            return httpx.Response(200, json={"state": "UploadComplete"})
        if request.method == "GET" and "/jobs/ingest/job-1" in path:
            if "successfulResults" in path:
                return httpx.Response(200, text="sf__Id,sf__Created,Name\nACC-1,true,Acme\n")
            if "failedResults" in path:
                return httpx.Response(200, text="sf__Id,sf__Error,Name\n")
            return httpx.Response(200, json={"state": "JobComplete"})
        return httpx.Response(201, json={"id": "ACC-1"})

    spec = load_yaml_profile_spec("salesforce_bulk_v2", base_url="https://api.example.com")
    assert spec.default_entity is not None
    assert spec.default_entity.async_bulk_job is not None
    spec.default_entity.async_bulk_job.poll_interval_seconds = 0.0
    with use_ssrf_resolver(_public_dns):
        conn = YAMLSpecConnector(
            spec,
            inner_transport=httpx.MockTransport(handler),
            resolver=_public_dns,
        )
        await conn.discover_schema()
        batch = pa.Table.from_pylist([{"__source_id": "s1", "Name": "Acme"}])
        res = await conn.write_batch(
            "Account", batch, mode="insert", idempotency_key="run1:Account:0"
        )
        assert len(res) == 1
        assert res[0].status == "SUCCEEDED"
        assert res[0].effect == "CREATED"
        assert all("idempotency-key" not in hdr for hdr in seen_headers)


@pytest.mark.asyncio
async def test_universal_runtime_idempotency_fallback_across_connectors() -> None:
    """OpenAPI, YAML, OData, and GraphQL auto-disable Idempotency-Key after 400 rejection."""
    # 1. YAMLSpecConnector runtime fallback
    yaml_calls: list[bool] = []

    def yaml_handler(req: httpx.Request) -> httpx.Response:
        if req.method == "POST":
            has_idem = "idempotency-key" in {k.lower() for k in req.headers}
            yaml_calls.append(has_idem)
            if has_idem:
                return httpx.Response(
                    400,
                    json=[{"errorCode": "IDEMPOTENCY_NOT_SUPPORTED", "message": "Not supported"}],
                )
            return httpx.Response(201, json={"id": "Y-1"})
        return httpx.Response(404)

    with use_ssrf_resolver(_public_dns):
        yaml_conn = YAMLSpecConnector(
            YAMLProfileSpec(
                system_name="yaml_idem",
                base_url="https://api.example.com",
                supports_idempotency_key=True,
                entities={
                    "Account": {
                        "primary_key": "id",
                        "insert": {"method": "POST", "path": "/accounts", "id_jmespath": "id"},
                    }
                },
            ),
            inner_transport=httpx.MockTransport(yaml_handler),
            resolver=_public_dns,
        )
        yaml_conn.seed_catalog(
            SchemaCatalog(
                system_name="yaml_idem",
                protocol="yaml_spec",
                entities={
                    "Account": EntitySchema(
                        name="Account",
                        primary_key="id",
                        fields=[
                            FieldSchema(name="id", field_type=FieldType.STRING, writable=False),
                            FieldSchema(name="Name", field_type=FieldType.STRING),
                        ],
                    )
                },
            )
        )
        b1 = pa.Table.from_pylist([{"__source_id": "s1", "Name": "Acme"}])
        res1 = await yaml_conn.write_batch("Account", b1, mode="insert", idempotency_key="k1")
        assert res1[0].status == "SUCCEEDED"
        res2 = await yaml_conn.write_batch("Account", b1, mode="insert", idempotency_key="k2")
        assert res2[0].status == "SUCCEEDED"
        assert yaml_calls == [True, False, False]

        # 2. OpenAPIConnector runtime fallback
        oa_calls: list[bool] = []
        oa_spec = {
            "paths": {
                "/items": {
                    "post": {
                        "requestBody": {
                            "content": {
                                "application/json": {
                                    "schema": {"$ref": "#/components/schemas/Item"}
                                }
                            }
                        }
                    }
                }
            },
            "components": {
                "schemas": {
                    "Item": {
                        "type": "object",
                        "properties": {
                            "id": {"type": "string", "readOnly": True},
                            "name": {"type": "string"},
                        },
                    }
                }
            },
        }

        def oa_handler(req: httpx.Request) -> httpx.Response:
            if req.method == "GET":
                return httpx.Response(200, json=oa_spec)
            has_idem = "idempotency-key" in {k.lower() for k in req.headers}
            oa_calls.append(has_idem)
            if has_idem:
                return httpx.Response(422, json={"error": "Idempotency header unsupported"})
            return httpx.Response(201, json={"id": "OA-1"})

        oa_conn = OpenAPIConnector(
            "https://api.example.com",
            openapi_path="/openapi.json",
            inner_transport=httpx.MockTransport(oa_handler),
        )
        oa_res1 = await oa_conn.write_batch("items", b1, mode="insert", idempotency_key="ok1")
        oa_res2 = await oa_conn.write_batch("items", b1, mode="insert", idempotency_key="ok2")
        assert oa_res1[0].status == "SUCCEEDED" and oa_res2[0].status == "SUCCEEDED"
        assert oa_calls == [True, False, False]

        # 3. ODataConnector runtime fallback
        od_calls: list[bool] = []

        def od_handler(req: httpx.Request) -> httpx.Response:
            if req.method == "GET":
                return httpx.Response(200, headers={"x-csrf-token": "csrf-tok"})
            has_idem = "idempotency-key" in {k.lower() for k in req.headers}
            od_calls.append(has_idem)
            if has_idem:
                return httpx.Response(400, text="IDEMPOTENCY_NOT_SUPPORTED")
            return httpx.Response(
                200,
                json={"responses": [{"id": "1", "status": 201, "body": {"id": "OD-1"}}]},
            )

        od_conn = ODataConnector(
            "https://odata.example.com",
            batch_format="json",
            inner_transport=httpx.MockTransport(od_handler),
        )
        od_conn._catalog = SchemaCatalog(
            system_name="od",
            protocol="odata",
            entities={
                "Accounts": EntitySchema(
                    name="Accounts",
                    primary_key="id",
                    fields=[
                        FieldSchema(name="id", field_type=FieldType.STRING, writable=False),
                        FieldSchema(name="Name", field_type=FieldType.STRING),
                    ],
                )
            },
        )
        od_res = await od_conn.write_batch("Accounts", b1, mode="insert", idempotency_key="odk1")
        assert od_res[0].status == "SUCCEEDED"
        assert od_calls == [True, False]

        # 4. GraphQLConnector runtime fallback
        gql_calls: list[bool] = []

        def gql_handler(req: httpx.Request) -> httpx.Response:
            body_obj = json.loads(req.content.decode("utf-8", errors="ignore") or "{}")
            query_str = str(body_obj.get("query", "")).lstrip()
            if not query_str.startswith("mutation"):
                return httpx.Response(200, json={"data": {}})
            has_idem = "idempotency-key" in {k.lower() for k in req.headers}
            gql_calls.append(has_idem)
            if has_idem:
                return httpx.Response(400, text="Idempotency not supported for mutations")
            return httpx.Response(
                200, json={"data": {"m0": {"account": {"id": "GQ-1"}, "userErrors": []}}}
            )

        gql_conn = GraphQLConnector(
            "https://gql.example.com/graphql",
            sdl_text="type Query { ping: String } type Account { id: ID! Name: String }",
            inner_transport=httpx.MockTransport(gql_handler),
        )
        gql_res = await gql_conn.write_batch("Account", b1, mode="insert", idempotency_key="gqk1")
        assert gql_res[0].status == "SUCCEEDED"
        assert gql_calls == [True, False]


def test_indian_lakh_crore_currency_normalization() -> None:
    """Indian lakh/crore comma notation parses accurately alongside US & EU currencies."""
    assert normalize_numeric_currency("₹12,50,000.50") == (1250000.5, True)
    assert normalize_numeric_currency("₹1,25,00,000") == (12500000.0, True)
    assert normalize_numeric_currency("-₹2,50,000") == (-250000.0, True)
    assert normalize_numeric_currency("$1,250,000.50") == (1250000.5, True)
    assert normalize_numeric_currency("1.250.500,75 €") == (1250500.75, True)


@pytest.mark.asyncio
async def test_ai_mapper_excludes_audit_fields_caps_60_and_enforces_json_mode(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """LLM mapper removes read-only audit fields, caps >60 targets cleanly, and retries 400."""
    monkeypatch.setenv("OR_TEST_KEY", "sk-or-test")
    captured_bodies: list[dict[str, Any]] = []

    def llm_handler(req: httpx.Request) -> httpx.Response:
        body = json.loads(req.content.decode("utf-8"))
        captured_bodies.append(body)
        if len(captured_bodies) == 1:
            return httpx.Response(400, text="response_format json_object is not supported")
        reply = {
            "entities": [
                {
                    "source_entity": "Client_Accounts",
                    "target_entity": "Account",
                    "fields": [
                        {
                            "source_field": "Client Name",
                            "target_field": "Name",
                            "confidence": 0.96,
                            "rationale": "Matched client name",
                            "transform_sql": None,
                        },
                        {
                            "source_field": "Onboarded On",
                            "target_field": "CreatedDate",
                            "confidence": 0.91,
                            "rationale": "Should be stripped",
                            "transform_sql": None,
                        },
                    ],
                }
            ]
        }
        return httpx.Response(
            200, json={"choices": [{"message": {"content": json.dumps(reply)}}]}
        )

    client = UniversalLLMClient(
        config=LLMConfig(
            provider="openrouter",
            model="openai/gpt-4o-mini",
            base_url="https://openrouter.ai/api/v1",
            secret_ref="env://OR_TEST_KEY",
            fallback_to_deterministic=False,
        ),
        dns_resolver=_public_dns,
        inner_transport=httpx.MockTransport(llm_handler),
    )

    tgt_fields: list[FieldSchema] = [
        FieldSchema(name="Id", field_type=FieldType.STRING, is_primary_key=True, writable=False),
        FieldSchema(name="CreatedDate", field_type=FieldType.TIMESTAMP_UTC, writable=False),
        FieldSchema(name="CreatedById", field_type=FieldType.STRING, read_only=True),
        FieldSchema(name="LastModifiedDate", field_type=FieldType.TIMESTAMP_UTC, read_only=True),
        FieldSchema(name="SystemModstamp", field_type=FieldType.TIMESTAMP_UTC, read_only=True),
        FieldSchema(name="IsDeleted", field_type=FieldType.BOOLEAN, writable=False),
        FieldSchema(name="IsLocked", field_type=FieldType.BOOLEAN, read_only=True),
        FieldSchema(name="MayEdit", field_type=FieldType.BOOLEAN, read_only=True),
        FieldSchema(name="MasterRecordId", field_type=FieldType.STRING, read_only=True),
        FieldSchema(name="Name", field_type=FieldType.STRING, nullable=False),
        FieldSchema(name="Phone", field_type=FieldType.STRING, semantic_hint="phone"),
        FieldSchema(name="AnnualRevenue", field_type=FieldType.FLOAT64),
        FieldSchema(name="BillingCountry", field_type=FieldType.STRING),
        FieldSchema(name="ReqCode__c", field_type=FieldType.STRING, nullable=False),
    ]
    tgt_fields.extend(
        FieldSchema(name=f"Noise_Field_{i:03d}__c", field_type=FieldType.STRING)
        for i in range(286)
    )
    src_cat = SchemaCatalog(
        system_name="excel",
        protocol="file_upload",
        entities={
            "Client_Accounts": EntitySchema(
                name="Client_Accounts",
                primary_key="Client Ref",
                fields=[
                    FieldSchema(
                        name="Client Ref", field_type=FieldType.STRING, is_primary_key=True
                    ),
                    FieldSchema(name="Client Name", field_type=FieldType.STRING),
                    FieldSchema(
                        name="Work Phone", field_type=FieldType.STRING, semantic_hint="phone"
                    ),
                    FieldSchema(name="Onboarded On", field_type=FieldType.DATE),
                ],
            )
        },
    )
    tgt_cat = SchemaCatalog(
        system_name="crm",
        protocol="yaml_spec",
        entities={
            "Account": EntitySchema(name="Account", primary_key="Id", fields=tgt_fields)
        },
    )

    compiled = await AIMetadataCompiler(llm_client=client).compile_mapping(
        source_catalog=src_cat, target_catalog=tgt_cat
    )
    assert len(captured_bodies) == 2
    assert captured_bodies[0]["response_format"] == {"type": "json_object"}
    assert captured_bodies[0]["max_tokens"] == 2048
    assert "response_format" not in captured_bodies[1]

    prompt_payload = json.loads(captured_bodies[0]["messages"][1]["content"])
    tgt_prompt_fields = prompt_payload["target_catalog"]["entities"]["Account"]["fields"]
    sent_tgt_names = [f["name"] for f in tgt_prompt_fields]
    assert len(sent_tgt_names) <= 60
    forbidden = (
        "Id",
        "CreatedDate",
        "SystemModstamp",
        "IsDeleted",
        "MayEdit",
        "MasterRecordId",
    )
    for col in forbidden:
        assert col not in sent_tgt_names
    for core in ("Name", "Phone", "AnnualRevenue", "ReqCode__c"):
        assert core in sent_tgt_names

    mapped_targets = {fm.target_field for fm in compiled.mapping_spec.entities[0].field_mappings}
    assert "Name" in mapped_targets
    assert "CreatedDate" not in mapped_targets


@pytest.mark.asyncio
async def test_propose_self_heal_502_protocol_skip_and_pattern_dedup(tmp_path: Any) -> None:
    """Protocol errors skip AI, identical data errors dedup, and LLM failures yield 502."""
    assert classify_quarantine_error("HTTP 400: IDEMPOTENCY_NOT_SUPPORTED") == "system_protocol"
    assert classify_quarantine_error("HTTP 403: INSUFFICIENT_ACCESS") == "system_protocol"
    assert (
        classify_quarantine_error("FIELD_CUSTOM_VALIDATION_EXCEPTION: invalid budget")
        == "data_validation"
    )

    store = StateStore(tmp_path / "state.db")
    ledger = HITLLedger(store.conn)
    run_id = "run_dedup_1"
    store.upsert_run(
        run_id=run_id, state=RunState.QUARANTINE_REVIEW, source_name="s", target_name="t"
    )
    for idx in range(10):
        err_obj = [
            {
                "errorCode": "FIELD_CUSTOM_VALIDATION_EXCEPTION",
                "message": f"Bad budget -{idx + 10} for user u{idx}@acme.com",
            }
        ]
        store.set_record_state(
            run_id=run_id,
            entity="Client_Accounts",
            source_id=f"d{idx}",
            status=RecordStatus.QUARANTINED,
            error_message=json.dumps(err_obj),
            payload={"Client Name": f"Co {idx}", "Budget": -(idx + 10)},
        )
    for idx in range(5):
        store.set_record_state(
            run_id=run_id,
            entity="Client_Accounts",
            source_id=f"p{idx}",
            status=RecordStatus.QUARANTINED,
            error_message="HTTP 400: IDEMPOTENCY_NOT_SUPPORTED",
            payload={"Client Name": f"Proto {idx}", "Budget": 100},
        )

    llm_calls = 0

    class _CountingCompiler:
        async def propose_repair_rule(self, **kwargs: Any) -> dict[str, Any]:
            nonlocal llm_calls
            llm_calls += 1
            return {
                "target_field": "Revenue",
                "repair_sql": 'ABS("Budget")',
                "confidence": 0.95,
                "rationale": "Fix negative",
            }

    tgt_cat = SchemaCatalog(
        system_name="t",
        protocol="yaml_spec",
        entities={
            "Account": EntitySchema(
                name="Account",
                primary_key="Id",
                fields=[
                    FieldSchema(name="Id", field_type=FieldType.STRING, writable=False),
                    FieldSchema(name="Revenue", field_type=FieldType.FLOAT64),
                ],
            )
        },
    )
    mapping = MappingSpec(
        entities=[
            EntityMapping(
                source_entity="Client_Accounts",
                target_entity="Account",
                field_mappings=[FieldMapping(source_field="Budget", target_field="Revenue")],
            )
        ]
    )
    healer = QuarantineSelfHealer(compiler=_CountingCompiler())  # type: ignore[arg-type]
    plan = await healer.propose_repairs(
        run_id=run_id,
        mapping=mapping,
        target_catalog=tgt_cat,
        state_store=store,
        ledger=ledger,
    )
    assert llm_calls == 1
    assert len(plan.proposals) == 1
    assert len(plan.proposals[0].affected_source_ids) == 10

    mgr = ControlPlaneManager(state_db_path=tmp_path / "cp.db")
    app = create_control_plane_app(manager=mgr)
    client = TestClient(app, raise_server_exceptions=False)
    mgr._run_configs["run_502"] = {"session_id": "default"}
    mgr._run_session["run_502"] = "default"
    mgr.state.upsert_run(
        run_id="run_502",
        state=RunState.QUARANTINE_REVIEW,
        source_name="src",
        target_name="tgt",
    )
    mgr.state.set_record_state(
        run_id="run_502",
        entity="Account",
        source_id="q1",
        status=RecordStatus.QUARANTINED,
        error_message="HTTP 400: IDEMPOTENCY_NOT_SUPPORTED",
        payload={"Name": "Acme"},
    )
    q_resp = client.get("/runs/run_502/quarantine")
    assert q_resp.status_code == 200
    assert q_resp.json()["quarantined"][0]["error_category"] == "system_protocol"

    async def _fail_propose(*args: Any, **kwargs: Any) -> Any:
        raise AIProviderError("Truncated LLM response", technical_detail="Unterminated JSON")

    mgr.propose_self_heal = _fail_propose  # type: ignore[method-assign]
    resp = client.post("/runs/run_502/self-heal/propose")
    assert resp.status_code == 502
    assert resp.json()["code"] == "AI_SYNTHESIS_FAILED"


@pytest.mark.asyncio
async def test_inspect_side_effects_scoped_to_selected_target_entities() -> None:
    """inspect_side_effects scopes SOQL query and filters rules to selected targets."""
    seen_q: list[str] = []

    def handler(req: httpx.Request) -> httpx.Response:
        if "/tooling/query" in req.url.path:
            seen_q.append(req.url.params.get("q", ""))
            return httpx.Response(
                200,
                json={
                    "records": [
                        {
                            "Id": "03d1",
                            "ValidationName": "Account_Require_Phone",
                            "EntityDefinition": {"QualifiedApiName": "Account"},
                        },
                        {
                            "Id": "03d2",
                            "ValidationName": "FSL_Polygon_Rule",
                            "EntityDefinition": {"QualifiedApiName": "FSL__Polygon__c"},
                        },
                        {
                            "Id": "03d3",
                            "ValidationName": "ServiceAppt_Check",
                            "EntityDefinition": {"QualifiedApiName": "ServiceAppointment"},
                        },
                    ]
                },
            )
        return httpx.Response(200, json={})

    spec = load_yaml_profile_spec("salesforce_bulk_v2", base_url="https://api.example.com")
    with use_ssrf_resolver(_public_dns):
        conn = YAMLSpecConnector(
            spec, inner_transport=httpx.MockTransport(handler), resolver=_public_dns
        )
        scoped = await call_inspect_side_effects(conn, entities=["Account", "Contact"])
        assert len(scoped) == 1
        assert scoped[0].name == "Account_Require_Phone"
        assert scoped[0].entity == "Account"
        assert seen_q
        assert "EntityDefinition.QualifiedApiName IN ('Account', 'Contact')" in seen_q[0]


@pytest.mark.asyncio
async def test_oauth_pkce_leaves_result_status_for_manager_probe(tmp_path: Any) -> None:
    """complete_pkce_session leaves result_status None until manager probes instance URL."""
    vault = EncryptedEnvelopeVault(tmp_path / "vault.enc", master_key="test-key-1234567890")
    broker = ConnectionBroker(vault, session_db_path=tmp_path / "vault.db")
    sess = broker.start_pkce_session(
        profile_name="prof_dst",
        auth_url="https://login.example.com/auth",
        token_url="https://login.example.com/token",
        client_id="cid",
        redirect_uri="http://localhost:8000/cb",
    )

    def token_handler(req: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "access_token": "tok",
                "refresh_token": "ref",
                "instance_url": "https://na1.example.com",
            },
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(token_handler)) as hc:
        await broker.complete_pkce_session(
            session_id=sess.session_id,
            code="auth-code-123",
            state=sess.state,
            http_client=hc,
        )
    saved = broker.get_session(sess.session_id)
    assert saved is not None
    assert saved.status == "COMPLETED"
    assert saved.result_status is None
    assert saved.instance_url == "https://na1.example.com"


@pytest.mark.asyncio
@pytest.mark.parametrize("ambiguous", [None, "Account", "Contact"])
async def test_end_to_end_excel_to_cloud_api_quarantine_heal_and_undo(
    tmp_path: Any, ambiguous: str | None, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Full Excel (Client_Accounts + Key_Contacts) -> Cloud API write, heal, & Undo."""
    monkeypatch.setenv("GTADX_TEMP_DIR", str(tmp_path / "stage"))
    deletes = []
    store_db: dict[str, dict[str, dict[str, Any]]] = {"Account": {}, "Contact": {}}
    seen_post_headers: list[dict[str, str]] = []
    seen_post_bodies: list[dict[str, Any]] = []
    seq = {"n": 0}

    def api_handler(req: httpx.Request) -> httpx.Response:
        path = req.url.path
        if path.endswith("/sobjects"):
            return httpx.Response(
                200, json={"sobjects": [{"name": "Account"}, {"name": "Contact"}]}
            )
        if path.endswith("/Account/describe"):
            return httpx.Response(
                200,
                json={
                    "fields": [
                        {"name": "Id", "type": "id", "createable": False, "autoNumber": True},
                        {"name": "CreatedDate", "type": "datetime", "createable": False},
                        {"name": "Name", "type": "string", "createable": True},
                        {"name": "AnnualRevenue", "type": "double", "createable": True},
                    ]
                },
            )
        if path.endswith("/Contact/describe"):
            return httpx.Response(
                200,
                json={
                    "fields": [
                        {"name": "Id", "type": "id", "createable": False, "autoNumber": True},
                        {"name": "LastName", "type": "string", "createable": True},
                        {
                            "name": "AccountId",
                            "type": "reference",
                            "createable": True,
                            "referenceTo": ["Account"],
                        },
                    ]
                },
            )
        if req.method == "POST" and path.endswith("/sobjects/Account"):
            seen_post_headers.append({k.lower(): v for k, v in req.headers.items()})
            body = json.loads(req.content.decode("utf-8"))
            seen_post_bodies.append(body)
            rev = body.get("AnnualRevenue")
            if rev is not None and float(rev) < 0:
                err = [
                    {
                        "errorCode": "FIELD_CUSTOM_VALIDATION_EXCEPTION",
                        "message": "AnnualRevenue must be positive",
                    }
                ]
                return httpx.Response(400, json=err)
            seq["n"] += 1
            oid = f"0010000000000{seq['n']:02d}"
            store_db["Account"][oid] = {**body, "Id": oid}
            if ambiguous == "Account" and rev == 50:
                return httpx.Response(200, json={"id": oid})
            return httpx.Response(201, json={"id": oid, "success": True})
        if req.method == "POST" and path.endswith("/sobjects/Contact"):
            seen_post_headers.append({k.lower(): v for k, v in req.headers.items()})
            body = json.loads(req.content.decode("utf-8"))
            seen_post_bodies.append(body)
            seq["n"] += 1
            oid = f"0030000000000{seq['n']:02d}"
            store_db["Contact"][oid] = {**body, "Id": oid}
            if ambiguous == "Contact" and body["LastName"] == "Bob":
                return httpx.Response(200, json={"id": oid})
            return httpx.Response(201, json={"id": oid, "success": True})
        if req.method == "DELETE" and "/sobjects/" in path:
            deletes.append(path)
            parts = path.strip("/").split("/")
            ent, rec_id = parts[-2], parts[-1]
            store_db[ent].pop(rec_id, None)
            return httpx.Response(204)
        return httpx.Response(404)

    class _MemSource:
        async def discover_schema(self) -> SchemaCatalog:
            return SchemaCatalog(
                system_name="excel",
                protocol="file_upload",
                entities={
                    "Client_Accounts": EntitySchema(
                        name="Client_Accounts",
                        primary_key="Client Ref",
                        fields=[
                            FieldSchema(
                                name="Client Ref",
                                field_type=FieldType.STRING,
                                is_primary_key=True,
                            ),
                            FieldSchema(name="Client Name", field_type=FieldType.STRING),
                            FieldSchema(name="Revenue", field_type=FieldType.FLOAT64),
                        ],
                    ),
                    "Key_Contacts": EntitySchema(
                        name="Key_Contacts",
                        primary_key="Contact Ref",
                        fields=[
                            FieldSchema(
                                name="Contact Ref",
                                field_type=FieldType.STRING,
                                is_primary_key=True,
                            ),
                            FieldSchema(name="Full Name", field_type=FieldType.STRING),
                            FieldSchema(name="Client Ref", field_type=FieldType.STRING),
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

        async def inspect_side_effects(self) -> list[Any]:
            return []

        async def read_batches(self, entity: str, *, batch_size: int = 1000, **kw: Any):
            if entity == "Client_Accounts":
                yield pa.Table.from_pylist(
                    [
                        {"Client Ref": "C1", "Client Name": "Acme Corp", "Revenue": 5000.0},
                        {"Client Ref": "C2", "Client Name": "Beta LLC", "Revenue": -50.0},
                    ]
                )
            else:
                yield pa.Table.from_pylist(
                    [
                        {"Contact Ref": "K1", "Full Name": "Alice", "Client Ref": "C1"},
                        {"Contact Ref": "K2", "Full Name": "Bob", "Client Ref": "C2"},
                    ]
                )

        async def write_batch(self, *args: Any, **kwargs: Any) -> list[WriteOperationResult]:
            return []

        async def compensate(self, *args: Any, **kwargs: Any) -> None:
            return None

    target_spec = YAMLProfileSpec(
        system_name="cloud_api",
        base_url="https://api.example.com",
        supports_idempotency_key=False,
        metadata_discovery={
            "list_path": "/sobjects",
            "objects_jmespath": "sobjects",
            "object_name_field": "name",
            "describe_path_template": "/sobjects/{object}/describe",
            "fields_jmespath": "fields",
            "field_name_field": "name",
            "field_type_field": "type",
            "lazy_describe": False,
        },
        default_entity={
            "primary_key": "Id",
            "insert": {"method": "POST", "path": "/sobjects/{entity}", "id_jmespath": "id"},
            "delete": {"method": "DELETE", "path": "/sobjects/{entity}/{id}", "id_jmespath": "id"},
        },
        entities={},
    )
    with use_ssrf_resolver(_public_dns):
        target = YAMLSpecConnector(
            target_spec,
            inner_transport=httpx.MockTransport(api_handler),
            resolver=_public_dns,
        )
        source = _MemSource()

        mapping = MappingSpec(
            entities=[
                EntityMapping(
                    source_entity="Client_Accounts",
                    target_entity="Account",
                    field_mappings=[
                        FieldMapping(source_field="Client Name", target_field="Name"),
                        FieldMapping(source_field="Revenue", target_field="AnnualRevenue"),
                    ],
                ),
                EntityMapping(
                    source_entity="Key_Contacts",
                    target_entity="Contact",
                    field_mappings=[
                        FieldMapping(source_field="Full Name", target_field="LastName"),
                        FieldMapping(source_field="Client Ref", target_field="AccountId"),
                    ],
                ),
            ]
        )

        state = StateStore(tmp_path / "run.db")
        runner = MigrationRunner(state_store=state)
        ledger = runner.ledger
        run_id = "run_m72_e2e"
        res_exec = await runner.run(
            run_id=run_id,
            source=source,
            target=target,
            mapping=mapping,
            auto_approve=True,
        )
        assert res_exec.succeeded_count >= 2
        assert res_exec.quarantined_count == 1
        assert all("idempotency-key" not in hdr for hdr in seen_post_headers)
        assert all("Id" not in body and "CreatedDate" not in body for body in seen_post_bodies)

        class _FixedHealCompiler:
            async def propose_repair_rule(self, **kwargs: Any) -> dict[str, Any]:
                return {
                    "target_field": "AnnualRevenue",
                    "repair_sql": 'ABS("AnnualRevenue")',
                    "confidence": 0.99,
                    "rationale": "Make revenue non-negative",
                }

        tgt_cat = await target.discover_schema()
        healer = QuarantineSelfHealer(compiler=_FixedHealCompiler())  # type: ignore[arg-type]
        plan = await healer.propose_repairs(
            run_id=run_id,
            mapping=mapping,
            target_catalog=tgt_cat,
            state_store=state,
            ledger=ledger,
        )
        assert len(plan.proposals) == 1
        heal_out = await healer.apply_repairs(
            run_id=run_id,
            target=target,
            target_catalog=tgt_cat,
            mapping=mapping,
            state_store=state,
            ledger=ledger,
            auto_approve=True,
        )
        assert heal_out["repaired_succeeded"] == 1
        assert len(store_db["Account"]) == 2

        assert len(store_db["Contact"]) == 2
        rb = await runner.rollback(run_id=run_id, target=target, mapping=mapping)
        if ambiguous:
            assert not deletes and rb.error_message
            assert len(store_db["Account"]) == len(store_db["Contact"]) == 2
        else:
            assert len(deletes) == 4
            assert len(store_db["Account"]) == 0
            assert len(store_db["Contact"]) == 0
