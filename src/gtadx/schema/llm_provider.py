"""Universal swappable MetadataLLMClient for OpenRouter, OpenAI, Anthropic, Gemini & Ollama."""

from __future__ import annotations

import json
import os
import socket
import time
from typing import Any, Literal
from urllib.parse import urlparse

import httpx
from dotenv import load_dotenv
from pydantic import BaseModel

from gtadx.auth.vault import SecretReferenceResolver, SecretResolutionError
from gtadx.schema.ai_mapper import DeterministicMetadataMapper
from gtadx.schema.ir import EntitySchema, SchemaCatalog
from gtadx.security.redactor import redact_text
from gtadx.security.ssrf import (
    ResolverFn,
    SSRFBlockedError,
    create_guarded_async_client,
    validate_url,
)

LLMProviderType = Literal[
    "openrouter",
    "openai",
    "anthropic",
    "gemini",
    "ollama",
    "vllm",
    "deterministic",
]

PROVIDER_DEFAULTS: dict[LLMProviderType, dict[str, str]] = {
    "openrouter": {
        "base_url": "https://openrouter.ai/api/v1",
        "model": "openai/gpt-4o-mini",
        "secret_ref": "env://OPENROUTER_API_KEY",
    },
    "openai": {
        "base_url": "https://api.openai.com/v1",
        "model": "gpt-4o-mini",
        "secret_ref": "env://OPENAI_API_KEY",
    },
    "anthropic": {
        "base_url": "https://api.anthropic.com/v1",
        "model": "claude-3-5-haiku-latest",
        "secret_ref": "env://ANTHROPIC_API_KEY",
    },
    "gemini": {
        "base_url": "https://generativelanguage.googleapis.com/v1beta",
        "model": "gemini-2.5-flash",
        "secret_ref": "env://GEMINI_API_KEY",
    },
    "ollama": {
        "base_url": "http://127.0.0.1:11434/v1",
        "model": "llama3.1:8b",
        "secret_ref": "env://OLLAMA_API_KEY",
    },
    "vllm": {
        "base_url": "http://127.0.0.1:8001/v1",
        "model": "meta-llama/Meta-Llama-3-8B-Instruct",
        "secret_ref": "env://VLLM_API_KEY",
    },
    "deterministic": {
        "base_url": "internal://deterministic",
        "model": "gtadx-heuristic-v1",
        "secret_ref": "",
    },
}


_DOTENV_LOADED = False


def load_local_env() -> None:
    """Load local .env file once on runtime startup (skipped during isolated pytest runs)."""
    global _DOTENV_LOADED
    if _DOTENV_LOADED:
        return
    if os.environ.get("PYTEST_CURRENT_TEST") or os.environ.get("GTADX_SKIP_DOTENV", "").lower() in {
        "1",
        "true",
        "yes",
    }:
        return
    _DOTENV_LOADED = True
    load_dotenv(override=False)


def is_ui_raw_secret_allowed() -> bool:
    """Return True if raw API key submission via HTTP UI is permitted by server policy."""
    explicit = os.environ.get("GTADX_ALLOW_UI_SECRET_INPUT")
    if explicit is not None:
        return explicit.strip().lower() in {"1", "true", "yes", "on"}
    env_mode = os.environ.get("GTADX_ENV", "development").strip().lower()
    return env_mode != "production"


class LLMConfig(BaseModel):
    """Non-secret configuration for GT-ADX metadata-only LLM execution."""

    provider: LLMProviderType = "openrouter"
    base_url: str = "https://openrouter.ai/api/v1"
    model: str = "openai/gpt-4o-mini"
    secret_ref: str = "env://OPENROUTER_API_KEY"
    allow_private_network: bool = False
    fallback_to_deterministic: bool = True
    timeout_seconds: float = 25.0

    @classmethod
    def from_env(cls) -> LLMConfig:
        """Build default LLMConfig from local .env / environment variables."""
        load_local_env()
        raw_provider = os.environ.get("GTADX_LLM_PROVIDER", "openrouter").strip().lower()
        provider: LLMProviderType = (
            raw_provider if raw_provider in PROVIDER_DEFAULTS else "openrouter"  # type: ignore[assignment]
        )
        defaults = PROVIDER_DEFAULTS[provider]
        base_url = os.environ.get("GTADX_LLM_BASE_URL", defaults["base_url"]).strip()
        model = os.environ.get("GTADX_LLM_MODEL", defaults["model"]).strip()
        secret_ref = os.environ.get("GTADX_LLM_SECRET_REF", defaults["secret_ref"]).strip()
        allow_priv = os.environ.get("GTADX_LLM_ALLOW_PRIVATE_NETWORK", "false").lower() in {
            "1",
            "true",
            "yes",
        }
        return cls(
            provider=provider,
            base_url=base_url,
            model=model,
            secret_ref=secret_ref,
            allow_private_network=allow_priv,
        )


def extract_json_object(raw_text: str) -> dict[str, Any]:
    """Strip markdown fences / leading commentary and extract the outermost JSON object."""
    text = raw_text.strip()
    if text.startswith("```"):
        lines = text.splitlines()
        if lines and lines[0].startswith("```"):
            lines = lines[1:]
        if lines and lines[-1].strip() == "```":
            lines = lines[:-1]
        text = "\n".join(lines).strip()

    try:
        parsed = json.loads(text)
        if isinstance(parsed, dict):
            return parsed
    except json.JSONDecodeError:
        pass

    start = text.find("{")
    if start < 0:
        raise ValueError("LLM response did not contain a JSON object")

    depth = 0
    in_string = False
    escape = False
    for idx in range(start, len(text)):
        ch = text[idx]
        if escape:
            escape = False
            continue
        if ch == "\\" and in_string:
            escape = True
            continue
        if ch == '"':
            in_string = not in_string
            continue
        if not in_string:
            if ch == "{":
                depth += 1
            elif ch == "}":
                depth -= 1
                if depth == 0:
                    candidate = text[start : idx + 1]
                    parsed = json.loads(candidate)
                    if not isinstance(parsed, dict):
                        raise ValueError("Extracted JSON root is not an object")
                    return parsed
    raise ValueError("Unterminated JSON object in LLM response")


class AINotConfiguredError(RuntimeError):
    """Raised when an AI capability is requested without an LLM or deterministic opt-in."""

    def __init__(
        self,
        reason: str = "AI features are not enabled on this server yet.",
        *,
        code: str = "AI_NOT_CONFIGURED",
    ) -> None:
        self.code = code
        self.plain_english_reason = reason
        super().__init__(reason)


class AIProviderError(RuntimeError):
    """Raised when the configured upstream LLM endpoint returns an HTTP/network/format error."""

    def __init__(
        self,
        reason: str = (
            "The AI model service could not process that request right now. "
            "Check the configured AI model or try again."
        ),
        *,
        technical_detail: str = "",
        code: str = "AI_PROVIDER_ERROR",
        status_code: int = 502,
    ) -> None:
        self.code = code
        self.status_code = status_code
        self.plain_english_reason = reason
        self.technical_detail = redact_text(technical_detail)
        super().__init__(reason)


class UniversalLLMClient:
    """Swappable MetadataLLMClient with OpenAI-compat, Anthropic, Gemini & offline fallback."""

    def __init__(
        self,
        *,
        config: LLMConfig | None = None,
        secret_resolver: SecretReferenceResolver | None = None,
        inner_transport: httpx.AsyncBaseTransport | None = None,
        dns_resolver: ResolverFn = socket.getaddrinfo,
    ) -> None:
        self.config = config or LLMConfig.from_env()
        self.secret_resolver = secret_resolver or SecretReferenceResolver()
        self._inner_transport = inner_transport
        self._dns_resolver = dns_resolver
        self._fallback = DeterministicMetadataMapper()
        self.last_fallback_used: bool = False
        self.last_fallback_reason: str | None = None

    def resolve_secret(self) -> tuple[str | None, str | None]:
        """Resolve secret_ref cleanly (or GTADX_LLM_API_KEY); return (secret, warning)."""
        ref = self.config.secret_ref.strip()
        primary_err: str | None = None
        if ref:
            try:
                secret = self.secret_resolver.resolve(ref)
                if secret:
                    return secret, None
                primary_err = f"Secret reference {ref!r} is currently unset"
            except SecretResolutionError as exc:
                primary_err = str(exc)

        if self.config.provider not in {"deterministic", "ollama", "vllm"}:
            universal_key = os.environ.get("GTADX_LLM_API_KEY", "").strip()
            if universal_key:
                return universal_key, None
        return None, primary_err

    def is_explicit_deterministic(self) -> bool:
        """Return True only when deterministic offline mode was explicitly configured."""
        return self.config.provider == "deterministic"

    def is_ai_enabled(self) -> bool:
        """Return True only when a real external or local LLM provider + credentials exist."""
        if self.config.provider == "deterministic":
            return False
        if self.config.provider in {"ollama", "vllm"}:
            return bool(self.config.base_url.strip())
        secret, _ = self.resolve_secret()
        return bool(secret)

    def _validate_provider_url(self) -> str:
        if self.config.provider == "deterministic":
            return self.config.base_url
        base = self.config.base_url.rstrip("/")
        return validate_url(
            base,
            allow_private_network=self.config.allow_private_network,
            resolver=self._dns_resolver,
        )

    @staticmethod
    def host_of(url: str) -> str:
        return (urlparse(url).hostname or "").lower()

    async def _invoke_dialect(
        self,
        *,
        system_prompt: str,
        user_payload: dict[str, Any],
        max_tokens: int = 1200,
    ) -> dict[str, Any]:
        if self.config.provider == "deterministic":
            raise RuntimeError("Deterministic provider selected")

        base = self._validate_provider_url()
        secret, secret_err = self.resolve_secret()
        is_local_self_hosted = self.config.provider in {"ollama", "vllm"}
        if not secret and not is_local_self_hosted:
            raise ValueError(secret_err or "No API secret configured for remote LLM provider")

        user_json = json.dumps(user_payload, default=str)

        async with create_guarded_async_client(
            allow_private_network=self.config.allow_private_network,
            inner_transport=self._inner_transport,
            resolver=self._dns_resolver,
            timeout=self.config.timeout_seconds,
        ) as client:
            if self.config.provider in {"openrouter", "openai", "ollama", "vllm"}:
                url = f"{base}/chat/completions"
                headers: dict[str, str] = {"Content-Type": "application/json"}
                if secret:
                    headers["Authorization"] = f"Bearer {secret}"
                if self.config.provider == "openrouter":
                    headers["HTTP-Referer"] = "https://gtadx.local"
                    headers["X-Title"] = "GT-ADX Studio"
                body: dict[str, Any] = {
                    "model": self.config.model,
                    "temperature": 0.0,
                    "max_tokens": max_tokens,
                    "messages": [
                        {"role": "system", "content": system_prompt},
                        {"role": "user", "content": user_json},
                    ],
                }
                if self.config.provider in {"openrouter", "openai", "ollama", "vllm"}:
                    body["response_format"] = {"type": "json_object"}
                resp = await client.post(url, headers=headers, json=body)
                if resp.status_code == 400 and "response_format" in body:
                    err_low = resp.text.lower()
                    if any(
                        tok in err_low
                        for tok in (
                            "response_format",
                            "json_object",
                            "structured",
                            "not supported",
                            "unsupported",
                        )
                    ):
                        body.pop("response_format", None)
                        resp = await client.post(url, headers=headers, json=body)
                resp.raise_for_status()
                content = resp.json()["choices"][0]["message"]["content"]
                return extract_json_object(str(content))

            if self.config.provider == "anthropic":
                url = f"{base}/messages"
                headers = {
                    "Content-Type": "application/json",
                    "x-api-key": secret or "",
                    "anthropic-version": "2023-06-01",
                }
                body = {
                    "model": self.config.model,
                    "max_tokens": max_tokens,
                    "system": system_prompt,
                    "messages": [{"role": "user", "content": user_json}],
                }
                resp = await client.post(url, headers=headers, json=body)
                resp.raise_for_status()
                blocks = resp.json()["content"]
                text = "".join(b.get("text", "") for b in blocks if isinstance(b, dict))
                return extract_json_object(text)

            if self.config.provider == "gemini":
                url = f"{base}/models/{self.config.model}:generateContent"
                body = {
                    "contents": [{"parts": [{"text": f"{system_prompt}\n\n{user_json}"}]}],
                    "generationConfig": {"responseMimeType": "application/json"},
                }
                resp = await client.post(url, params={"key": secret or ""}, json=body)
                resp.raise_for_status()
                text = resp.json()["candidates"][0]["content"]["parts"][0]["text"]
                return extract_json_object(str(text))

        raise ValueError(f"Unsupported LLM provider: {self.config.provider!r}")

    async def propose_mappings(
        self,
        *,
        source_catalog: SchemaCatalog,
        target_catalog: SchemaCatalog,
        redacted_samples: dict[str, list[dict[str, Any]]],
    ) -> dict[str, Any]:
        """Return mapping JSON from configured LLM dialect, falling back safely if offline."""
        self.last_fallback_used = False
        self.last_fallback_reason = None

        if self.config.provider == "deterministic":
            return await self._fallback.propose_mappings(
                source_catalog=source_catalog,
                target_catalog=target_catalog,
                redacted_samples=redacted_samples,
            )

        bounded_samples = {k: v[:3] for k, v in redacted_samples.items()}
        sanitized_src = {
            name: {
                **ent.model_dump(mode="json"),
                "fields": [
                    f.model_dump(mode="json")
                    for f in ent.fields
                    if f.name != "__row_id"
                ],
            }
            for name, ent in source_catalog.entities.items()
        }
        from gtadx.schema.ai_mapper import select_prompt_target_fields

        all_src_entities = list(source_catalog.entities.values())
        sanitized_tgt: dict[str, Any] = {}
        for name, ent in target_catalog.entities.items():
            matched_src = source_catalog.entities.get(name)
            if matched_src is None and len(all_src_entities) == 1:
                matched_src = all_src_entities[0]
            selected_fields = select_prompt_target_fields(
                matched_src,
                ent,
                max_fields=60,
                all_source_entities=all_src_entities,
            )
            sanitized_tgt[name] = {
                **ent.model_dump(mode="json"),
                "fields": [f.model_dump(mode="json") for f in selected_fields],
            }
        system_prompt = (
            "You are GT-ADX schema mapper. Map source_catalog entities/fields to writable "
            "target_catalog columns using metadata + up to 3 redacted samples. Only emit "
            "writable target_field names that exist in target_catalog (never emit __row_id, "
            "read-only primary keys like Id, or audit fields like CreatedDate/SystemModstamp). "
            "Never map a non-FK column (such as a date, note, phone, or currency) onto an "
            "is_reference=true lookup column, never map an ID/code/ref column onto a "
            "restricted_picklist=true or human/company Name column, and never map "
            "organization/company columns onto person_extension (*__pc) or FirstName/LastName "
            "fields when Name exists. "
            "If a source column has no compatible target column, leave it unmapped. "
            "transform_sql MUST be null for direct copies; if needed, quote exact source "
            "column names from source_fields (e.g. TRIM(\"Route\")), NEVER generic "
            "placeholders like col. NEVER output SELECT ... FROM ... SQL statements. "
            "Output strict JSON: "
            "{'entities': [{'source_entity': str, 'target_entity': str, 'fields': "
            "[{'source_field': str, 'target_field': str, 'confidence': float, "
            "'rationale': str, 'transform_sql': str|null, 'picklist_maps': []}]}]}."
        )
        payload = {
            "source_catalog": {
                "system_name": source_catalog.system_name,
                "entities": sanitized_src,
            },
            "target_catalog": {
                "system_name": target_catalog.system_name,
                "entities": sanitized_tgt,
            },
            "redacted_samples": bounded_samples,
        }
        try:
            return await self._invoke_dialect(
                system_prompt=system_prompt, user_payload=payload, max_tokens=2048
            )
        except SSRFBlockedError:
            raise
        except Exception as exc:
            if not self.config.fallback_to_deterministic:
                raise RuntimeError(redact_text(str(exc))) from exc
            self.last_fallback_used = True
            self.last_fallback_reason = redact_text(str(exc))
            return await self._fallback.propose_mappings(
                source_catalog=source_catalog,
                target_catalog=target_catalog,
                redacted_samples=bounded_samples,
            )

    @staticmethod
    def _compact_columns_spec(entity_schema: EntitySchema) -> list[dict[str, Any]]:
        from gtadx.schema.ai_mapper import (
            is_writable_business_target_field,
            select_prompt_target_fields,
        )

        selected = select_prompt_target_fields(None, entity_schema, max_fields=80)
        if not selected:
            selected = [f for f in entity_schema.fields if is_writable_business_target_field(f)]
        return [
            {
                "name": f.name,
                "type": f.field_type.value,
                "nullable": f.nullable,
                "is_primary_key": f.is_primary_key,
                "max_length": f.max_length,
                "picklist_values": f.picklist_values[:50],
            }
            for f in (selected or entity_schema.fields[:80])
        ]

    async def propose_repair_rule(
        self,
        *,
        entity_schema: EntitySchema,
        error_signature: str,
        redacted_samples: list[dict[str, Any]],
        repair_feedback: str | None = None,
    ) -> dict[str, Any] | None:
        """Synthesize scalar repair SQL via configured LLM (or explicit deterministic mode)."""
        self.last_fallback_used = False
        self.last_fallback_reason = None

        if self.is_explicit_deterministic():
            return await self._fallback.propose_repair_rule(
                entity_schema=entity_schema,
                error_signature=error_signature,
                redacted_samples=redacted_samples[:3],
            )
        if not self.is_ai_enabled():
            raise AINotConfiguredError("AI features are not enabled on this server yet.")

        allowed_cols = self._compact_columns_spec(entity_schema)
        system_prompt = (
            "You are GT-ADX Data Quality Repair Engine. Synthesize ONE safe DuckDB scalar SQL "
            "repair expression to fix the failing records described in error_signature.\n"
            "STRICT RULES:\n"
            "1. Output ONLY one valid JSON object matching this exact schema: "
            '{"target_field": string, "repair_sql": string, '
            '"confidence": float, "rationale": string}.\n'
            "2. target_field MUST be an exact column name from allowed_columns and MUST NOT be "
            "a primary key column.\n"
            "3. Every column reference inside repair_sql MUST be double-quoted using an exact name "
            'from allowed_columns (e.g. ABS("Budget"), UPPER(TRIM("Country"))).\n'
            "4. Use ONLY safe DuckDB scalar SQL functions (ABS, CASE WHEN, COALESCE, TRIM, UPPER, "
            "LOWER, SUBSTR, TRY_CAST, REGEXP_REPLACE). NEVER emit SELECT, FROM, JOIN, DML, DDL, "
            "subqueries, semicolons, comments, or file/system functions."
        )
        payload: dict[str, Any] = {
            "entity": entity_schema.name,
            "allowed_columns": allowed_cols,
            "entity_schema": entity_schema.model_dump(mode="json"),
            "error_signature": error_signature,
            "redacted_samples": redacted_samples[:3],
        }
        if repair_feedback:
            payload["previous_validation_error"] = (
                f"{repair_feedback}. Fix the JSON structure, column names, or SQL expression."
            )
        try:
            return await self._invoke_dialect(
                system_prompt=system_prompt, user_payload=payload, max_tokens=1200
            )
        except (SSRFBlockedError, AINotConfiguredError, AIProviderError):
            raise
        except ValueError:
            raise
        except (httpx.HTTPError, SecretResolutionError, KeyError, TypeError) as exc:
            raise AIProviderError(
                "The AI model service could not suggest a repair right now. "
                "Verify the configured model and provider credentials, then try again.",
                technical_detail=str(exc),
            ) from exc
        except Exception as exc:
            raise AIProviderError(
                "The AI model service encountered an error generating a repair.",
                technical_detail=str(exc),
            ) from exc

    async def compile_business_rule(
        self,
        *,
        entity_schema: EntitySchema,
        rule_text: str,
        repair_feedback: str | None = None,
    ) -> dict[str, Any] | None:
        """Compile plain-English rule into DuckDB SQL from schema metadata only (zero rows)."""
        self.last_fallback_used = False
        self.last_fallback_reason = None

        if self.is_explicit_deterministic():
            return None
        if not self.is_ai_enabled():
            raise AINotConfiguredError("AI features are not enabled on this server yet.")

        allowed_cols = self._compact_columns_spec(entity_schema)
        system_prompt = (
            "You are GT-ADX Business Rule Compiler. Convert rule_text into a structured filter "
            "or update specification using ONLY exact column names from allowed_columns "
            "(zero customer rows sent).\n"
            "STRICT RULES:\n"
            "1. Output ONLY one valid JSON object matching this preferred structured schema:\n"
            '{"action": "exclude" | "update", "logic": "AND" | "OR", '
            '"conditions": [{"column": "<exact col>", '
            '"op": "eq"|"neq"|"in"|"not_in"|"contains"|"starts_with"|"gt"|"gte"|"lt"|"lte"|'
            '"is_blank"|"not_blank", "value": <string|number|boolean|array|null>}], '
            '"column_updates": {<unquoted col>: <literal value or scalar SQL>}, '
            '"rationale": "<brief plain-English explanation>"}.\n'
            "2. ALWAYS prefer structured `conditions` instead of raw SQL! GT-ADX compiles "
            "case-insensitive string matching, safe TRY_CAST numeric/date comparisons, and "
            "NULL handling deterministically. Do NOT wrap operands in COALESCE(..., FALSE).\n"
            "3. Only provide optional `where_sql` (double-quoting exact column names) as a "
            "fallback when structured `conditions` cannot express the rule.\n"
            "4. For `column_updates`, use UNQUOTED exact column names as keys and NEVER "
            "overwrite a column marked is_primary_key=true. Note that GT-ADX auto-cleans "
            "currencies into numbers and country names into 2-letter ISO codes (e.g. 'DE', 'IN').\n"
            "5. NEVER emit SELECT, FROM, JOIN, DML, DDL, semicolons, comments, or file/system "
            "functions."
        )
        payload: dict[str, Any] = {
            "entity": entity_schema.name,
            "allowed_columns": allowed_cols,
            "entity_schema": entity_schema.model_dump(mode="json"),
            "rule_text": rule_text,
        }
        if repair_feedback:
            payload["previous_validation_error"] = (
                f"{repair_feedback}. Fix the JSON shape, nonexistent columns, or DuckDB SQL error."
            )
        try:
            return await self._invoke_dialect(
                system_prompt=system_prompt, user_payload=payload, max_tokens=1200
            )
        except (SSRFBlockedError, AINotConfiguredError, AIProviderError):
            raise
        except ValueError:
            raise
        except (httpx.HTTPError, SecretResolutionError, KeyError, TypeError) as exc:
            raise AIProviderError(
                "The AI model service could not compile that rule right now. "
                "Verify the configured model and provider credentials, then try again.",
                technical_detail=str(exc),
            ) from exc
        except Exception as exc:
            raise AIProviderError(
                "The AI model service encountered an error compiling that rule.",
                technical_detail=str(exc),
            ) from exc

    async def test_connection(self) -> dict[str, Any]:
        """Run a 1-token metadata-only connectivity probe against the active LLM provider."""
        t0 = time.perf_counter()
        if self.config.provider == "deterministic":
            return {
                "ok": True,
                "provider": self.config.provider,
                "model": self.config.model,
                "base_url": self.config.base_url,
                "secret_ref": self.config.secret_ref,
                "has_resolved_secret": False,
                "fallback_active": False,
                "latency_ms": round((time.perf_counter() - t0) * 1000, 2),
                "message": "Deterministic offline heuristic mapper active ($0.00 cost).",
            }

        self._validate_provider_url()
        secret, secret_err = self.resolve_secret()
        has_secret = bool(secret)
        if not has_secret and self.config.provider not in {"ollama", "vllm"}:
            return {
                "ok": False,
                "provider": self.config.provider,
                "model": self.config.model,
                "base_url": self.config.base_url,
                "secret_ref": self.config.secret_ref,
                "has_resolved_secret": False,
                "fallback_active": True,
                "latency_ms": round((time.perf_counter() - t0) * 1000, 2),
                "message": (
                    f"{secret_err or 'No secret resolved'} — offline DeterministicMetadataMapper "
                    "will be used automatically."
                ),
            }

        try:
            parsed = await self._invoke_dialect(
                system_prompt='Reply ONLY with strict JSON {"status": "ok"}.',
                user_payload={"probe": "gtadx_metadata_ping"},
                max_tokens=32,
            )
            ok = isinstance(parsed, dict) and bool(parsed)
            return {
                "ok": ok,
                "provider": self.config.provider,
                "model": self.config.model,
                "base_url": self.config.base_url,
                "secret_ref": self.config.secret_ref,
                "has_resolved_secret": has_secret,
                "fallback_active": False,
                "latency_ms": round((time.perf_counter() - t0) * 1000, 2),
                "message": f"Connected to {self.config.provider} ({self.config.model}).",
            }
        except SSRFBlockedError:
            raise
        except Exception as exc:
            return {
                "ok": False,
                "provider": self.config.provider,
                "model": self.config.model,
                "base_url": self.config.base_url,
                "secret_ref": self.config.secret_ref,
                "has_resolved_secret": has_secret,
                "fallback_active": True,
                "latency_ms": round((time.perf_counter() - t0) * 1000, 2),
                "message": f"Probe failed ({redact_text(str(exc))}); deterministic fallback ready.",
            }
