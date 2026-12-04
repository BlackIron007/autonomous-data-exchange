"""Unit tests for UniversalLLMClient, SecretReferenceResolver & scalar SQL safety."""

from __future__ import annotations

import os

import httpx
import pytest

from gtadx.auth.vault import (
    AuthType,
    CredentialRecord,
    EncryptedEnvelopeVault,
    SecretReferenceResolver,
    SecretResolutionError,
)
from gtadx.schema.ai_mapper import validate_safe_scalar_sql
from gtadx.schema.ir import EntitySchema, FieldSchema, FieldType, SchemaCatalog
from gtadx.schema.llm_provider import (
    LLMConfig,
    UniversalLLMClient,
    extract_json_object,
    is_ui_raw_secret_allowed,
)
from gtadx.security.ssrf import SSRFBlockedError


def _catalogs() -> tuple[SchemaCatalog, SchemaCatalog]:
    src = SchemaCatalog(
        system_name="src",
        protocol="sql",
        entities={
            "Departments": EntitySchema(
                name="Departments",
                primary_key="DEPT_PK",
                fields=[
                    FieldSchema(
                        name="DEPT_PK",
                        field_type=FieldType.INT64,
                        is_primary_key=True,
                        read_only=True,
                    ),
                    FieldSchema(name="DEPT_TITLE", field_type=FieldType.STRING),
                ],
            )
        },
    )
    tgt = SchemaCatalog(
        system_name="tgt",
        protocol="openapi3",
        entities={
            "Department__c": EntitySchema(
                name="Department__c",
                primary_key="Id",
                fields=[
                    FieldSchema(
                        name="Id", field_type=FieldType.STRING, is_primary_key=True, read_only=True
                    ),
                    FieldSchema(name="Name", field_type=FieldType.STRING),
                ],
            )
        },
    )
    return src, tgt


def test_llm_config_defaults_and_production_ui_secret_guard(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("GTADX_LLM_PROVIDER", raising=False)
    monkeypatch.delenv("GTADX_LLM_BASE_URL", raising=False)
    monkeypatch.delenv("GTADX_LLM_MODEL", raising=False)
    monkeypatch.delenv("GTADX_LLM_SECRET_REF", raising=False)
    monkeypatch.delenv("GTADX_ALLOW_UI_SECRET_INPUT", raising=False)
    monkeypatch.delenv("GTADX_ENV", raising=False)

    cfg = LLMConfig.from_env()
    assert cfg.provider == "openrouter"
    assert cfg.base_url == "https://openrouter.ai/api/v1"
    assert cfg.model == "meta-llama/llama-3-8b-instruct"
    assert cfg.secret_ref == "env://OPENROUTER_API_KEY"
    assert is_ui_raw_secret_allowed() is True

    monkeypatch.setenv("GTADX_ENV", "production")
    assert is_ui_raw_secret_allowed() is False

    monkeypatch.setenv("GTADX_ALLOW_UI_SECRET_INPUT", "true")
    assert is_ui_raw_secret_allowed() is True


def test_secret_reference_resolver_env_vault_and_cloud_hooks(
    tmp_path, monkeypatch: pytest.MonkeyPatch
) -> None:
    vault = EncryptedEnvelopeVault(tmp_path / "vault.enc", master_key="test-master-key")
    vault.set(
        CredentialRecord(
            profile_name="llm_or",
            auth_type=AuthType.API_KEY,
            api_key="or-vault-secret-123",
        )
    )
    resolver = SecretReferenceResolver(vault)

    monkeypatch.setenv("MY_CUSTOM_OR_KEY", "sk-or-env-999")
    assert resolver.resolve("env://MY_CUSTOM_OR_KEY") == "sk-or-env-999"
    assert resolver.resolve("vault://llm_or") == "or-vault-secret-123"

    with pytest.raises(SecretResolutionError):
        resolver.resolve("aws-sm://prod/openrouter")

    resolver.register_provider("aws-sm", lambda path: f"resolved:{path}")
    assert resolver.resolve("aws-sm://prod/openrouter") == "resolved:prod/openrouter"


def test_extract_json_strips_fences_and_prose() -> None:
    raw = 'Here is your mapping:\n```json\n{"entities": [{"source_entity": "A"}]}\n```\nDone.'
    assert extract_json_object(raw) == {"entities": [{"source_entity": "A"}]}


@pytest.mark.asyncio
async def test_universal_llm_openrouter_anthropic_ssrf_and_offline_fallback(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("OPENROUTER_API_KEY", "sk-or-test-key")
    src, tgt = _catalogs()
    seen_headers: dict[str, str] = {}

    def openrouter_handler(request: httpx.Request) -> httpx.Response:
        seen_headers.update({k.lower(): v for k, v in request.headers.items()})
        fenced = (
            'Sure! ```json\n{"entities": [{"source_entity": "Departments", '
            '"target_entity": "Department__c", "fields": [{"source_field": "DEPT_TITLE", '
            '"target_field": "Name", "confidence": 0.97, "rationale": "Exact title"}]}]}\n```'
        )
        return httpx.Response(
            200,
            json={"choices": [{"message": {"content": fenced}}]},
        )

    client = UniversalLLMClient(
        config=LLMConfig.from_env(),
        inner_transport=httpx.MockTransport(openrouter_handler),
        dns_resolver=lambda host, port, **kw: [(2, 1, 6, "", ("93.184.216.34", port))],
    )
    out = await client.propose_mappings(
        source_catalog=src, target_catalog=tgt, redacted_samples={}
    )
    assert out["entities"][0]["fields"][0]["target_field"] == "Name"
    assert seen_headers.get("authorization") == "Bearer sk-or-test-key"
    assert seen_headers.get("x-title") == "GT-ADX Studio"
    assert client.last_fallback_used is False

    # Anthropic dialect
    monkeypatch.setenv("ANTHROPIC_API_KEY", "sk-ant-test")

    def anthropic_handler(request: httpx.Request) -> httpx.Response:
        assert request.url.path.endswith("/messages")
        assert request.headers["x-api-key"] == "sk-ant-test"
        return httpx.Response(200, json={"content": [{"type": "text", "text": '{"status": "ok"}'}]})

    ant_client = UniversalLLMClient(
        config=LLMConfig(
            provider="anthropic",
            base_url="https://api.anthropic.com/v1",
            model="claude-3-5-haiku-latest",
            secret_ref="env://ANTHROPIC_API_KEY",
        ),
        inner_transport=httpx.MockTransport(anthropic_handler),
        dns_resolver=lambda host, port, **kw: [(2, 1, 6, "", ("93.184.216.34", port))],
    )
    probe = await ant_client.test_connection()
    assert probe["ok"] is True

    # SSRF private URL blocked immediately (even with fallback_to_deterministic=True)
    ssrf_client = UniversalLLMClient(
        config=LLMConfig(
            provider="openrouter",
            base_url="http://169.254.169.254/latest/meta-data",
            secret_ref="env://OPENROUTER_API_KEY",
            allow_private_network=False,
        )
    )
    with pytest.raises(SSRFBlockedError):
        await ssrf_client.test_connection()

    # Offline fallback when API key env var is unset
    os.environ.pop("MISSING_KEY", None)
    offline_client = UniversalLLMClient(
        config=LLMConfig(
            provider="openrouter",
            base_url="https://openrouter.ai/api/v1",
            secret_ref="env://MISSING_KEY",
        )
    )
    fallback_res = await offline_client.propose_mappings(
        source_catalog=src, target_catalog=tgt, redacted_samples={}
    )
    assert fallback_res["entities"][0]["target_entity"] == "Department__c"
    assert offline_client.last_fallback_used is True


def test_validate_safe_scalar_sql_blocks_duckdb_system_and_quote_escapes() -> None:
    validate_safe_scalar_sql("UPPER(TRIM(\"DEPT_TITLE\"))")
    validate_safe_scalar_sql("CONCAT_WS(' ', \"FIRST\", \"LAST\")")

    for bad in [
        "getenv('OPENROUTER_API_KEY')",
        "duckdb_secrets()",
        "read_text('/etc/passwd')",
        "1) AS \"x\", (SELECT 1",
        "TRIM('abc')",  # valid below check -> wait let's ensure unbalanced fails:
        "TRIM('abc",
        "DROP TABLE Departments",
    ]:
        if bad == "TRIM('abc')":
            validate_safe_scalar_sql(bad)
            continue
        with pytest.raises(ValueError):
            validate_safe_scalar_sql(bad)
