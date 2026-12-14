"""Milestone 7.4 tests: defensive LLM coercion, plain-English skipped errors, Bulk CSV & Undo."""

from __future__ import annotations

import csv
import io
import math
from datetime import UTC, datetime
from typing import Any

import httpx
import pyarrow as pa
import pytest
from pydantic import ValidationError

from gtadx.api.manager import ControlPlaneManager
from gtadx.auth.vault import AuthType, CredentialRecord, EncryptedEnvelopeVault
from gtadx.connectors.yaml_spec import YAMLSpecConnector, _format_csv_cell
from gtadx.engine.runner import MigrationRunner
from gtadx.engine.self_heal import (
    QuarantineSelfHealer,
    SelfHealPlan,
    SelfHealProposal,
)
from gtadx.engine.state import RecordStatus, StateStore
from gtadx.hitl.gates import RunState
from gtadx.hygiene.rule_compiler import BusinessRuleCompiler, BusinessRuleSpec
from gtadx.profiles.loader import load_yaml_profile_spec
from gtadx.schema.ai_mapper import (
    AIMetadataCompiler,
    FieldMappingProposal,
    PicklistValueMapping,
    coerce_picklist_mappings,
)
from gtadx.schema.ir import (
    EntityMapping,
    EntitySchema,
    FieldMapping,
    FieldSchema,
    FieldType,
    SchemaCatalog,
    normalize_confidence,
)
from gtadx.schema.llm_provider import LLMConfig, UniversalLLMClient
from gtadx.security.ssrf import use_ssrf_resolver


def _public_dns(host: str, port: int, **kwargs: Any) -> list[Any]:
    return [(2, 1, 6, "", ("93.184.216.34", port))]


def test_defensive_model_defaults_and_coerce_picklist_mappings() -> None:
    """Exercise 10+ dirty LLM shapes without ValidationError crashes."""
    # 1. Reproducer: missing confidence & rationale
    p1 = PicklistValueMapping.model_validate(
        {"source_value": "Agriculture", "target_value": "Agriculture"}
    )
    assert p1.confidence == 0.85
    assert p1.rationale == ""

    # 2. Aliases, string percentages, and extra unknown keys
    p2 = PicklistValueMapping.model_validate(
        {
            "from": "Fin",
            "to": "Financials",
            "confidence": 95,
            "rationale": None,
            "llm_note": "extra ignored",
        }
    )
    assert p2.source_value == "Fin"
    assert p2.target_value == "Financials"
    assert p2.confidence == 0.95
    assert p2.rationale == ""

    # 3. Confidence normalization variants
    assert normalize_confidence("0.9") == 0.9
    assert normalize_confidence("92%") == 0.92
    assert normalize_confidence(150) == 1.0
    assert normalize_confidence(float("nan")) == 0.85
    assert normalize_confidence(None) == 0.85
    assert normalize_confidence("bad-float") == 0.85

    # 4. Shorthand dict picklist expansion
    shorthand = coerce_picklist_mappings({"Tech": "Technology", "Ed": "Education"})
    assert [(pm.source_value, pm.target_value) for pm in shorthand] == [
        ("Tech", "Technology"),
        ("Ed", "Education"),
    ]

    # 5. List mixing valid, tuple, alias, and malformed junk -> keeps valid, skips junk
    mixed = coerce_picklist_mappings(
        [
            None,
            123,
            {"source_value": None, "target_value": "Bad"},
            {"src": "Ret", "dst": "Retail"},
            ("Health", "Healthcare"),
        ]
    )
    assert [(pm.source_value, pm.target_value) for pm in mixed] == [
        ("Ret", "Retail"),
        ("Health", "Healthcare"),
    ]

    # 6. FieldMapping & FieldMappingProposal defensive coercions
    fm = FieldMapping.model_validate(
        {
            "source_fields": "ColA",
            "target_field": "ColTarget",
            "mapping_kind": "constant",
            "constant_value": 123,
            "extra_key": "ignored",
        }
    )
    assert fm.source_fields == ["ColA"]
    assert fm.constant_value == "123"

    fm_bool = FieldMapping.model_validate(
        {
            "target_field": "Flag",
            "mapping_kind": "constant",
            "constant_value": True,
        }
    )
    assert fm_bool.constant_value == "True"

    fmp = FieldMappingProposal.model_validate(
        {
            "source_field": "Name",
            "target_field": "Name",
            "confidence": "88",
            "rationale": None,
            "unknown_key": 999,
        }
    )
    assert fmp.confidence == 0.88
    assert fmp.rationale == ""
    em = EntityMapping.model_validate(
        {
            "source_entity": "Src",
            "target_entity": "Tgt",
            "field_mappings": [fm],
            "unused_extra": "ignored",
        }
    )
    assert em.source_entity == "Src"

    # 7. BusinessRuleSpec & SelfHealProposal extra keys + null rationale + pct confidence
    rule = BusinessRuleSpec.model_validate(
        {
            "rule_id": "r1",
            "entity": "Account",
            "rule_text": "Skip inactive",
            "exclude_where_sql": '"Status" = \'Inactive\'',
            "rationale": None,
            "model_trace": "ignored",
        }
    )
    assert rule.rationale == ""

    sh = SelfHealProposal.model_validate(
        {
            "source_entity": "Account",
            "target_entity": "Account",
            "error_signature": "SIG",
            "affected_source_ids": ["A1"],
            "target_field": "Name",
            "repair_sql": 'TRIM("Name")',
            "confidence": 95,
            "rationale": None,
            "extra_meta": {"a": 1},
        }
    )
    assert sh.confidence == 0.95
    assert sh.rationale == ""
    plan = SelfHealPlan.model_validate({"run_id": "r1", "proposals": [sh], "foo": "bar"})
    assert len(plan.proposals) == 1


@pytest.mark.asyncio
async def test_llm_chaos_fuzz_matrix_compiles_without_validation_error() -> None:
    """Fuzz AIMetadataCompiler, BusinessRuleCompiler, and QuarantineSelfHealer."""

    class _ChaosMappingLLM:
        async def propose_mappings(self, **kwargs: Any) -> dict[str, Any]:
            return {
                "extra_top_level": "ignored",
                "entities": [
                    {
                        "source_entity": "Client_Accounts",
                        "target_entity": "Account",
                        "extra_ent_key": True,
                        "fields": [
                            None,
                            "garbage-string",
                            {"missing_target": "ignored"},
                            {
                                "source_field": "Industry",
                                "target_field": "Industry",
                                "mapping_kind": "ENUM",
                                "confidence": "94%",
                                "rationale": None,
                                "picklist_maps": [
                                    {"source_value": "Agriculture", "target_value": "Agriculture"},
                                    None,
                                    {"from": "Fin", "to": "Financials", "confidence": 90},
                                ],
                                "bogus_key": {"nested": 1},
                            },
                            {
                                "source_fields": "Client Name",
                                "target_field": "Name",
                                "confidence": 98,
                                "rationale": None,
                            },
                            {
                                "source_field": "Stage",
                                "target_field": "Rating",
                                "picklist_map": {"Warm": "Warm", "Hot": "Hot"},
                            },
                            {
                                "target_field": "Code__c",
                                "mapping_kind": "constant",
                                "constant_value": 123,
                            },
                            {
                                "source_field": "NonExistentSrc",
                                "target_field": "Website",
                            },
                        ],
                    }
                ],
            }

    src_cat = SchemaCatalog(
        system_name="excel",
        protocol="file_upload",
        entities={
            "Client_Accounts": EntitySchema(
                name="Client_Accounts",
                primary_key="Id",
                fields=[
                    FieldSchema(name="Id", field_type=FieldType.STRING, is_primary_key=True),
                    FieldSchema(name="Client Name", field_type=FieldType.STRING),
                    FieldSchema(name="Industry", field_type=FieldType.STRING),
                    FieldSchema(name="Stage", field_type=FieldType.STRING),
                ],
            )
        },
    )
    tgt_cat = SchemaCatalog(
        system_name="crm",
        protocol="yaml_spec",
        entities={
            "Account": EntitySchema(
                name="Account",
                primary_key="Id",
                fields=[
                    FieldSchema(
                        name="Id",
                        field_type=FieldType.STRING,
                        is_primary_key=True,
                        writable=False,
                    ),
                    FieldSchema(name="Name", field_type=FieldType.STRING, writable=True),
                    FieldSchema(name="Industry", field_type=FieldType.STRING, writable=True),
                    FieldSchema(name="Rating", field_type=FieldType.STRING, writable=True),
                    FieldSchema(name="Code__c", field_type=FieldType.STRING, writable=True),
                    FieldSchema(name="Website", field_type=FieldType.STRING, writable=True),
                ],
            )
        },
    )

    compiler = AIMetadataCompiler(_ChaosMappingLLM())
    prop = await compiler.compile_mapping(
        source_catalog=src_cat,
        target_catalog=tgt_cat,
        paired_targets_by_source={"Client_Accounts": "Account"},
    )
    by_target = {fm.target_field: fm for fm in prop.mapping_spec.entities[0].field_mappings}
    assert by_target["Industry"].picklist_map == {"Agriculture": "Agriculture", "Fin": "Financials"}
    assert by_target["Name"].source_field == "Client Name"
    assert by_target["Rating"].picklist_map == {"Warm": "Warm", "Hot": "Hot"}
    assert by_target["Code__c"].constant_value == "123"
    assert "Website" not in by_target

    # Chaos BusinessRuleCompiler (extra keys, null rationale, list updates, alias exclude_where)
    class _ChaosRuleLLM(UniversalLLMClient):
        def is_explicit_deterministic(self) -> bool:
            return False

        def is_ai_enabled(self) -> bool:
            return True

        async def compile_business_rule(self, **kwargs: Any) -> dict[str, Any]:
            return {
                "exclude_where": '"Industry" = \'Other\'',
                "column_updates": [{"column": "Name", "value": 'TRIM("Name")'}],
                "rationale": None,
                "extra_llm_field": "ignored",
            }

    rule_compiler = BusinessRuleCompiler(
        _ChaosRuleLLM(config=LLMConfig(provider="openrouter", api_key="env://DUMMY"))
    )
    compiled_rule = await rule_compiler.compile(
        schema=tgt_cat.entities["Account"],
        rule_text="Trim name and exclude Other",
    )
    assert compiled_rule.exclude_where_sql == '"Industry" = \'Other\''
    assert compiled_rule.column_updates == {"Name": 'TRIM("Name")'}
    assert isinstance(compiled_rule.rationale, str)

    # Chaos QuarantineSelfHealer (confidence=95, rationale=None, extra keys)
    class _ChaosHealCompiler(AIMetadataCompiler):
        async def propose_repair_rule(self, **kwargs: Any) -> dict[str, Any]:
            return {
                "target_field": "Name",
                "repair_sql": 'TRIM("Name")',
                "confidence": 95,
                "rationale": None,
                "extra_debug": "ignored",
            }

    state = StateStore(":memory:")
    ledger = MigrationRunner(state).ledger
    state.upsert_run(
        run_id="run-chaos-heal",
        state=RunState.QUARANTINE_REVIEW,
        source_name="excel",
        target_name="crm",
    )
    state.set_record_state(
        run_id="run-chaos-heal",
        entity="Client_Accounts",
        source_id="C1",
        status=RecordStatus.QUARANTINED,
        error_message="Name is invalid",
        payload={"Name": "  Acme  "},
    )
    healer = QuarantineSelfHealer(compiler=_ChaosHealCompiler())
    heal_plan = await healer.propose_repairs(
        run_id="run-chaos-heal",
        target_catalog=tgt_cat,
        mapping=prop.mapping_spec,
        state_store=state,
        ledger=ledger,
    )
    assert len(heal_plan.proposals) == 1
    assert heal_plan.proposals[0].confidence == 0.95
    assert heal_plan.proposals[0].rationale == ""


@pytest.mark.asyncio
async def test_compile_batch_sanitizes_validation_errors_from_skipped_reason(tmp_path: Any) -> None:
    """SkippedEntityInfo.reason never exposes ValidationError or pydantic URLs."""
    vault = EncryptedEnvelopeVault(tmp_path / "v.enc", master_key="test-key-1234567890")
    manager = ControlPlaneManager(state_db_path=tmp_path / "ctrl.sqlite", vault=vault)

    manager.register_file_upload(
        conn_id="good_src",
        filename="good.csv",
        payload=b"Id,Name\n1,Acme\n",
    )
    manager.register_file_upload(
        conn_id="good_tgt",
        filename="good_tgt.csv",
        payload=b"Id,Name\n1,Acme\n",
    )

    async def _explode_on_bad(**kwargs: Any):
        try:
            PicklistValueMapping.model_validate({})
        except ValidationError as exc:
            raise exc

    manager.compiler.compile_mapping = _explode_on_bad  # type: ignore[method-assign]
    # Add a second entity to test partial-skip path or inspect skipped_entities directly
    src_cat = await manager.get_catalog("good_src")
    bad_ent = EntitySchema(
        name="BadTable",
        primary_key="Id",
        fields=[FieldSchema(name="Id", field_type=FieldType.STRING, is_primary_key=True)],
    )
    src_cat.entities["BadTable"] = bad_ent
    tgt_cat = await manager.get_catalog("good_tgt")
    tgt_cat.entities["BadTable"] = bad_ent

    orig_compile = AIMetadataCompiler().compile_mapping

    async def _mixed_compile(**kwargs: Any):
        sc: SchemaCatalog = kwargs["source_catalog"]
        if "BadTable" in sc.entities:
            PicklistValueMapping.model_validate({})
        return await orig_compile(**kwargs)

    manager.compiler.compile_mapping = _mixed_compile  # type: ignore[method-assign]
    from gtadx.api.models import BatchCompilePair, CompileBatchRequest

    res = await manager.compile_mapping_batch(
        CompileBatchRequest(
            source_conn_id="good_src",
            target_conn_id="good_tgt",
            pairs=[
                BatchCompilePair(source_entity="good", target_entity="good_tgt"),
                BatchCompilePair(source_entity="BadTable", target_entity="BadTable"),
            ],
        )
    )
    assert len(res.skipped_entities) == 1
    skip = res.skipped_entities[0]
    assert skip.entity == "BadTable"
    assert "validationerror" not in skip.reason.lower()
    assert "errors.pydantic.dev" not in skip.reason.lower()
    assert "traceback" not in skip.reason.lower()
    assert "{" not in skip.reason
    assert "unexpected format" in skip.reason.lower()
    assert skip.technical_detail is not None
    assert (
        "errors.pydantic.dev" in skip.technical_detail
        or "validation error" in skip.technical_detail.lower()
    )


@pytest.mark.asyncio
async def test_yaml_spec_mixed_bulk_correlation_date_csv_and_compensate(tmp_path: Any) -> None:
    """Verify createable mapping, DATE CSV formatting, mixed FIFO correlation, and Undo DELETE."""
    uploaded_csvs: list[str] = []
    delete_calls: list[tuple[str, str]] = []
    auth_refreshes = {"done": False}

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path.endswith("/sobjects"):
            return httpx.Response(200, json={"sobjects": [{"name": "Account"}]})
        if "/sobjects/Account/describe" in path:
            return httpx.Response(
                200,
                json={
                    "fields": [
                        {"name": "Id", "type": "id", "createable": False, "autoNumber": True},
                        {
                            "name": "Formula_Score__c",
                            "type": "double",
                            "createable": False,
                            "calculated": True,
                        },
                        {"name": "Name", "type": "string", "createable": True, "updateable": True},
                        {"name": "Email__c", "type": "email", "createable": True},
                        {"name": "Close_Date__c", "type": "date", "createable": True},
                    ]
                },
            )
        if request.method == "POST" and path.endswith("/jobs/ingest"):
            return httpx.Response(200, json={"id": "job-mix-1"})
        if request.method == "PUT" and "/batches" in path:
            uploaded_csvs.append(request.read().decode("utf-8"))
            return httpx.Response(201)
        if request.method == "PATCH" and "/jobs/ingest/job-mix-1" in path:
            return httpx.Response(200, json={"state": "UploadComplete"})
        if request.method == "GET" and "/jobs/ingest/job-mix-1" in path:
            if "successfulResults" in path:
                # 3 rows returned OUT OF ORDER (including 2nd duplicate Acme row)
                return httpx.Response(
                    200,
                    text=(
                        "sf__Id,sf__Created,Name,Email__c,Close_Date__c\n"
                        "001000000000003,true,Zeta Labs,zeta@example.com,2026-04-01\n"
                        "001000000000002,true,Acme,acme2@example.com,2026-03-16\n"
                        "001000000000001,true,Beta Co,beta@example.com,2026-03-15\n"
                    ),
                )
            if "failedResults" in path:
                r1 = (
                    ",REQUIRED_FIELD_MISSING:Required fields missing: [Name]"
                    ",,missing@example.com,2026-05-01\n"
                )
                r2 = (
                    ",STRING_TOO_LONG:Name: data value too large"
                    ",VeryLongFirmName,long@example.com,2026-05-02\n"
                )
                r3 = (
                    ",INVALID_EMAIL_ADDRESS:Email__c: invalid email"
                    ",Acme,not-an-email,2026-05-03\n"
                )
                return httpx.Response(
                    200,
                    text=f"sf__Id,sf__Error,Name,Email__c,Close_Date__c\n{r1}{r2}{r3}",
                )
            return httpx.Response(200, json={"state": "JobComplete"})
        if request.method == "DELETE" and "/sobjects/Account/" in path:
            # First DELETE triggers 401 token refresh, next deletes succeed (204 / 404)
            oid = path.rsplit("/", 1)[-1]
            if not auth_refreshes["done"]:
                auth_refreshes["done"] = True
                return httpx.Response(401, json=[{"errorCode": "INVALID_SESSION_ID"}])
            delete_calls.append((request.headers.get("authorization", ""), oid))
            if oid == "001000000000003":
                return httpx.Response(404)
            return httpx.Response(204)
        if path == "/oauth/token":
            return httpx.Response(
                200,
                json={"access_token": "fresh-tok-99", "expires_in": 3600},
            )
        return httpx.Response(200, json={})

    spec = load_yaml_profile_spec("salesforce_bulk_v2", base_url="https://api.example.com")
    assert spec.default_entity is not None and spec.default_entity.async_bulk_job is not None
    spec.default_entity.async_bulk_job.poll_interval_seconds = 0.0
    spec.auth_profile = "prof_bulk_74"

    vault = EncryptedEnvelopeVault(tmp_path / "b74_vault.enc", master_key="test-key-1234567890")
    from gtadx.auth.broker import ConnectionBroker

    broker = ConnectionBroker(vault, session_db_path=tmp_path / "b74_vault.db")
    broker.vault.set(
        CredentialRecord(
            profile_name="prof_bulk_74",
            auth_type=AuthType.OAUTH2,
            access_token="stale-tok",
            refresh_token="ref-tok",
            token_url="https://api.example.com/oauth/token",
            client_id="cid",
            client_secret="sec",
        )
    )

    with use_ssrf_resolver(_public_dns):
        conn = YAMLSpecConnector(
            spec,
            broker=broker,
            inner_transport=httpx.MockTransport(handler),
            resolver=_public_dns,
        )
        cat = await conn.discover_schema()
        await conn.describe_entities(["Account"])
        acc_ent = cat.entities["Account"]
        assert acc_ent.get_field("Formula_Score__c") is not None
        assert acc_ent.get_field("Formula_Score__c").writable is False
        assert acc_ent.get_field("Name").updateable is True

        assert (
            _format_csv_cell(datetime(2026, 3, 15, 0, 0, tzinfo=UTC), FieldType.DATE)
            == "2026-03-15"
        )
        assert _format_csv_cell(True, FieldType.BOOLEAN) == "true"

        # Build 6-row Arrow batch WITH source PK omitted from CSV target + formula/NaN/dates
        batch = pa.Table.from_pylist(
            [
                {
                    "__source_id": "SRC-1",
                    "Id": "ignore-id",
                    "Formula_Score__c": 99.9,
                    "Name": "Beta Co",
                    "Email__c": "beta@example.com",
                    "Close_Date__c": "2026-03-15T00:00:00+00:00",
                },
                {
                    "__source_id": "SRC-2",
                    "Id": "ignore-id",
                    "Formula_Score__c": 99.9,
                    "Name": "Acme",
                    "Email__c": "not-an-email",
                    "Close_Date__c": "2026-05-03T00:00:00+00:00",
                },
                {
                    "__source_id": "SRC-3",
                    "Id": "ignore-id",
                    "Formula_Score__c": 99.9,
                    "Name": "Acme",
                    "Email__c": "acme2@example.com",
                    "Close_Date__c": "2026-03-16T00:00:00Z",
                },
                {
                    "__source_id": "SRC-4",
                    "Id": "ignore-id",
                    "Formula_Score__c": math.nan,
                    "Name": None,
                    "Email__c": "missing@example.com",
                    "Close_Date__c": "2026-05-01",
                },
                {
                    "__source_id": "SRC-5",
                    "Id": "ignore-id",
                    "Formula_Score__c": 1.0,
                    "Name": "Zeta Labs",
                    "Email__c": "zeta@example.com",
                    "Close_Date__c": "2026-04-01T00:00:00+00:00",
                },
                {
                    "__source_id": "SRC-6",
                    "Id": "ignore-id",
                    "Formula_Score__c": 1.0,
                    "Name": "VeryLongFirmName",
                    "Email__c": "long@example.com",
                    "Close_Date__c": "2026-05-02",
                },
            ]
        )
        results = await conn.upsert_batch("Account", batch, external_id_field="Id")

        # Assert CSV headers omitted Id & Formula_Score__c, and serialized DATE as YYYY-MM-DD
        parsed_csv = list(csv.DictReader(io.StringIO(uploaded_csvs[0])))
        assert list(parsed_csv[0].keys()) == ["Name", "Email__c", "Close_Date__c"]
        assert parsed_csv[0]["Close_Date__c"] == "2026-03-15"
        assert parsed_csv[1]["Close_Date__c"] == "2026-05-03"
        assert parsed_csv[2]["Close_Date__c"] == "2026-03-16"
        assert parsed_csv[3]["Name"] == ""
        assert parsed_csv[4]["Close_Date__c"] == "2026-04-01"

        by_src = {r.source_id: r for r in results}
        assert by_src["SRC-1"].status == "SUCCEEDED"
        assert by_src["SRC-1"].target_id == "001000000000001"
        assert by_src["SRC-3"].status == "SUCCEEDED"
        assert by_src["SRC-3"].target_id == "001000000000002"
        assert by_src["SRC-5"].status == "SUCCEEDED"
        assert by_src["SRC-5"].target_id == "001000000000003"

        assert by_src["SRC-2"].status == "REJECTED"
        assert "INVALID_EMAIL_ADDRESS" in (by_src["SRC-2"].error or "")
        assert by_src["SRC-4"].status == "REJECTED"
        assert "REQUIRED_FIELD_MISSING" in (by_src["SRC-4"].error or "")
        assert by_src["SRC-6"].status == "REJECTED"
        assert "STRING_TOO_LONG" in (by_src["SRC-6"].error or "")

        # Compensate / Undo Transfer across all 3 minted IDs (with 401 refresh + 404 safe skip)
        for oid in ("001000000000001", "001000000000002", "001000000000003"):
            await conn.compensate("Account", action="delete", target_id=oid)
        assert [oid for _, oid in delete_calls] == [
            "001000000000001",
            "001000000000002",
            "001000000000003",
        ]
        assert all(auth == "Bearer fresh-tok-99" for auth, _ in delete_calls)
