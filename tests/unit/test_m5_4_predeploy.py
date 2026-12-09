"""Milestone 5.4 pre-deployment tests: Honest AI gating, LLM repair retry & /health flags."""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path
from typing import Any

import httpx
import pytest
from fastapi.testclient import TestClient

from gtadx.api.app import create_control_plane_app
from gtadx.api.manager import ControlPlaneManager
from gtadx.hygiene.rule_compiler import BusinessRuleCompiler
from gtadx.schema.ai_mapper import AIMetadataCompiler
from gtadx.schema.ir import (
    EntityMapping,
    EntitySchema,
    FieldMapping,
    FieldSchema,
    FieldType,
    MappingSpec,
)
from gtadx.schema.llm_provider import LLMConfig, UniversalLLMClient


def _sample_schema() -> EntitySchema:
    return EntitySchema(
        name="Clients",
        primary_key="id",
        fields=[
            FieldSchema(name="id", field_type=FieldType.STRING, is_primary_key=True),
            FieldSchema(name="Status", field_type=FieldType.STRING),
            FieldSchema(name="Budget", field_type=FieldType.FLOAT64),
            FieldSchema(name="Tier", field_type=FieldType.STRING),
        ],
    )


def _public_dns(host: str, port: int, type: int = 0) -> list[tuple[Any, ...]]:
    return [(2, 1, 6, "", ("93.184.216.34", port))]


def test_health_ai_enabled_flags(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    for var in (
        "OPENROUTER_API_KEY",
        "GTADX_LLM_API_KEY",
        "OPENAI_API_KEY",
        "ANTHROPIC_API_KEY",
        "GEMINI_API_KEY",
        "GTADX_LLM_PROVIDER",
    ):
        monkeypatch.delenv(var, raising=False)

    # 1. Default unconfigured server -> ai_enabled=False
    mgr_off = ControlPlaneManager(state_db_path=tmp_path / "h_off.sqlite")
    with TestClient(create_control_plane_app(mgr_off)) as client:
        h = client.get("/health").json()
        assert h["ai_enabled"] is False
        assert h["ai_mode"] == "deterministic"
    mgr_off.close()

    # 2. Universal GTADX_LLM_API_KEY -> ai_enabled=True
    monkeypatch.setenv("GTADX_LLM_API_KEY", "sk-universal-test-key")
    mgr_uni = ControlPlaneManager(state_db_path=tmp_path / "h_uni.sqlite")
    with TestClient(create_control_plane_app(mgr_uni)) as client:
        h = client.get("/health").json()
        assert h["ai_enabled"] is True
        assert h["ai_mode"] == "metadata_ai"
    mgr_uni.close()
    monkeypatch.delenv("GTADX_LLM_API_KEY", raising=False)

    # 3. Local Ollama endpoint -> ai_enabled=True without remote API key
    monkeypatch.setenv("GTADX_LLM_PROVIDER", "ollama")
    mgr_oll = ControlPlaneManager(state_db_path=tmp_path / "h_oll.sqlite")
    with TestClient(create_control_plane_app(mgr_oll)) as client:
        h = client.get("/health").json()
        assert h["ai_enabled"] is True
        assert h["ai_mode"] == "metadata_ai"
    mgr_oll.close()

    # 4. Explicit deterministic test mode -> ai_enabled=False
    monkeypatch.setenv("GTADX_LLM_PROVIDER", "deterministic")
    mgr_det = ControlPlaneManager(state_db_path=tmp_path / "h_det.sqlite")
    with TestClient(create_control_plane_app(mgr_det)) as client:
        h = client.get("/health").json()
        assert h["ai_enabled"] is False
        assert h["ai_mode"] == "deterministic"
    mgr_det.close()


def test_unconfigured_ai_returns_503_instead_of_fake_regex(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """When ai_enabled=False and provider!=deterministic, rules & self-heal return 503 honestly."""
    for var in (
        "OPENROUTER_API_KEY",
        "GTADX_LLM_API_KEY",
        "OPENAI_API_KEY",
        "ANTHROPIC_API_KEY",
        "GEMINI_API_KEY",
        "GTADX_LLM_PROVIDER",
    ):
        monkeypatch.delenv(var, raising=False)

    src_db = tmp_path / "src_honest.sqlite"
    tgt_db = tmp_path / "tgt_honest.sqlite"
    sc = sqlite3.connect(str(src_db))
    sc.execute("CREATE TABLE Accounts (id INTEGER PRIMARY KEY, name TEXT, budget REAL)")
    sc.execute("INSERT INTO Accounts VALUES (1, 'Alpha', 100.0), (2, 'NegCo', -25.0)")
    sc.commit()
    sc.close()

    tc = sqlite3.connect(str(tgt_db))
    tc.execute(
        "CREATE TABLE Accounts ("
        "id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT, budget REAL CHECK (budget >= 0))"
    )
    tc.commit()
    tc.close()

    mgr = ControlPlaneManager(state_db_path=tmp_path / "state.sqlite")
    try:
        with TestClient(create_control_plane_app(mgr)) as client:
            h = client.get("/health").json()
            assert h["ai_enabled"] is False

            assert (
                client.post(
                    "/connections",
                    json={
                        "conn_id": "s",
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
                        "conn_id": "t",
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
                        source_entity="Accounts",
                        target_entity="Accounts",
                        field_mappings=[
                            FieldMapping(source_field="name", target_field="name"),
                            FieldMapping(source_field="budget", target_field="budget"),
                        ],
                    )
                ]
            )
            run_resp = client.post(
                "/runs",
                json={
                    "run_id": "run-no-ai",
                    "source_conn_id": "s",
                    "target_conn_id": "t",
                    "mapping": mapping.model_dump(mode="json"),
                    "auto_approve": False,
                },
            )
            assert run_resp.status_code == 200

            g1 = client.get("/runs/run-no-ai/gates/schema_approval").json()
            client.post(
                "/runs/run-no-ai/approve",
                json={
                    "gate": "schema_approval",
                    "approver": "op",
                    "expected_artifact_hash": g1["artifact_hash"],
                },
            )
            client.post("/runs/run-no-ai/resume", json={"auto_approve": False})

            # Plain-English rule compile-preview -> HTTP 503 AI_NOT_CONFIGURED (never regex!)
            r_prev = client.post(
                "/rules/compile-preview",
                json={
                    "source_conn_id": "s",
                    "entity": "Accounts",
                    "rule_text": "Exclude records where name = 'NegCo'",
                },
            )
            assert r_prev.status_code == 503
            assert r_prev.json()["code"] == "AI_NOT_CONFIGURED"
            assert "not enabled" in r_prev.json()["plain_english_reason"].lower()

            # Direct rule apply -> HTTP 503 AI_NOT_CONFIGURED
            r_apply = client.post(
                "/rules/apply",
                json={
                    "run_id": "run-no-ai",
                    "source_conn_id": "s",
                    "entity": "Accounts",
                    "rule_text": "Exclude records where name = 'NegCo'",
                },
            )
            assert r_apply.status_code == 503
            assert r_apply.json()["code"] == "AI_NOT_CONFIGURED"

            # Advance through Gate 2 & Gate 3 into QUARANTINE_REVIEW
            for gate in ("hygiene_approval", "execution_approval"):
                gi = client.get(f"/runs/run-no-ai/gates/{gate}").json()
                client.post(
                    "/runs/run-no-ai/approve",
                    json={
                        "gate": gate,
                        "approver": "op",
                        "expected_artifact_hash": gi["artifact_hash"],
                    },
                )
                client.post("/runs/run-no-ai/resume", json={"auto_approve": False})

            # Self-heal proposal -> HTTP 503 AI_NOT_CONFIGURED (never regex ABS!)
            r_heal = client.post("/runs/run-no-ai/self-heal/propose")
            assert r_heal.status_code == 503
            assert r_heal.json()["code"] == "AI_NOT_CONFIGURED"
    finally:
        mgr.close()


@pytest.mark.asyncio
async def test_llm_rule_compiler_hardened_prompt_repair_retry_and_honest_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("OPENROUTER_API_KEY", "sk-or-m54-retry-test")
    schema = _sample_schema()
    seen_bodies: list[dict[str, Any]] = []

    def handler_retry_succeeds(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content.decode("utf-8"))
        user_payload = json.loads(body["messages"][1]["content"])
        seen_bodies.append(user_payload)
        if len(seen_bodies) == 1:
            # First response hallucinates nonexistent column "MissingCol"
            content = json.dumps(
                {
                    "exclude_where_sql": '"MissingCol" = \'Archived\'',
                    "column_updates": {},
                    "rationale": "Bad column",
                }
            )
        else:
            # Second response uses exact allowed column cleanly
            content = json.dumps(
                {
                    "exclude_where_sql": '"Status" = \'Archived\'',
                    "column_updates": {"Tier": "'Enterprise'"},
                    "rationale": "Corrected after validation feedback",
                }
            )
        return httpx.Response(200, json={"choices": [{"message": {"content": content}}]})

    client = UniversalLLMClient(
        config=LLMConfig.from_env(),
        inner_transport=httpx.MockTransport(handler_retry_succeeds),
        dns_resolver=_public_dns,
    )
    compiler = BusinessRuleCompiler(llm_client=client)
    compiled = await compiler.compile(schema=schema, rule_text="Drop Archived, set Tier Enterprise")
    assert compiled.exclude_where_sql == '"Status" = \'Archived\''
    assert compiled.column_updates["Tier"] == "'Enterprise'"
    assert compiled.used_fallback is False
    assert len(seen_bodies) == 2
    assert "allowed_columns" in seen_bodies[0]
    assert "previous_validation_error" in seen_bodies[1]

    # When both attempts emit unsafe SQL -> raises honestly (no silent regex fallback!)
    def handler_always_unsafe(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "choices": [
                    {
                        "message": {
                            "content": json.dumps(
                                {
                                    "exclude_where_sql": "getenv('SECRET') IS NOT NULL",
                                    "column_updates": {},
                                }
                            )
                        }
                    }
                ]
            },
        )

    bad_client = UniversalLLMClient(
        config=LLMConfig.from_env(),
        inner_transport=httpx.MockTransport(handler_always_unsafe),
        dns_resolver=_public_dns,
    )
    bad_compiler = BusinessRuleCompiler(llm_client=bad_client)
    with pytest.raises(ValueError, match="failed after repair retry"):
        await bad_compiler.compile(
            schema=schema, rule_text="Exclude records where Status = 'Archived'"
        )


@pytest.mark.asyncio
async def test_llm_self_heal_repair_retry_and_manager_compiler_wiring(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setenv("OPENROUTER_API_KEY", "sk-or-m54-heal-test")
    mgr = ControlPlaneManager(state_db_path=tmp_path / "wired.sqlite")
    try:
        assert mgr.runner.self_healer.compiler is mgr.compiler
        assert mgr.runner.self_healer.compiler.llm is mgr.llm_client
    finally:
        mgr.close()

    schema = _sample_schema()
    seen_payloads: list[dict[str, Any]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content.decode("utf-8"))
        user_payload = json.loads(body["messages"][1]["content"])
        seen_payloads.append(user_payload)
        if len(seen_payloads) == 1:
            # Malformed non-JSON on attempt 1
            return httpx.Response(
                200,
                json={"choices": [{"message": {"content": "Not valid JSON at all"}}]},
            )
        return httpx.Response(
            200,
            json={
                "choices": [
                    {
                        "message": {
                            "content": json.dumps(
                                {
                                    "target_field": "Budget",
                                    "repair_sql": 'ABS("Budget")',
                                    "confidence": 0.94,
                                    "rationale": "Convert negative Budget to positive",
                                }
                            )
                        }
                    }
                ]
            },
        )

    llm = UniversalLLMClient(
        config=LLMConfig.from_env(),
        inner_transport=httpx.MockTransport(handler),
        dns_resolver=_public_dns,
    )
    compiler = AIMetadataCompiler(llm_client=llm)
    proposal = await compiler.propose_repair_rule(
        entity_schema=schema,
        error_signature="CHECK constraint failed: Budget >= 0",
        redacted_samples=[{"id": "1", "Budget": -100.0}],
    )
    assert proposal is not None
    assert proposal["target_field"] == "Budget"
    assert proposal["repair_sql"] == 'ABS("Budget")'
    assert len(seen_payloads) == 2
    assert "allowed_columns" in seen_payloads[0]
    assert "previous_validation_error" in seen_payloads[1]
