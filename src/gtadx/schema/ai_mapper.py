"""Compile-once, metadata-only AI Schema & YAML Adapter Mapper."""

from __future__ import annotations

import json
import os
import re
from difflib import SequenceMatcher
from typing import Any, Protocol

import httpx
from pydantic import BaseModel, Field

from gtadx.connectors.yaml_spec import YAMLConnectorSpec
from gtadx.schema.ir import (
    EntityMapping,
    EntitySchema,
    FieldMapping,
    FieldType,
    MappingSpec,
    SchemaCatalog,
)
from gtadx.security.redactor import redact_dict

_UNSAFE_SQL_RE = re.compile(
    r"\b(select|insert|update|delete|drop|alter|create|attach|detach|copy|pragma|"
    r"install|load|export|import|getenv|current_setting|set_setting|glob|list_files|"
    r"query_table|duckdb_[a-z0-9_]*|sqlite_[a-z0-9_]*|postgres_[a-z0-9_]*|"
    r"mysql_[a-z0-9_]*|iceberg_[a-z0-9_]*|delta_[a-z0-9_]*|parquet_[a-z0-9_]*|"
    r"read_[a-z0-9_]*|write_[a-z0-9_]*|http_[a-z0-9_]*)\b|;|--|/\*",
    re.IGNORECASE,
)


class PicklistValueMapping(BaseModel):
    """Proposed source-to-target picklist/enum value translation."""

    source_value: str
    target_value: str
    confidence: float = Field(ge=0.0, le=1.0)
    rationale: str


class FieldMappingProposal(BaseModel):
    """AI/heuristic field mapping proposal with confidence and HITL review flag."""

    source_field: str
    target_field: str
    confidence: float = Field(ge=0.0, le=1.0)
    rationale: str
    needs_review: bool = False
    transform_sql: str | None = None
    picklist_maps: list[PicklistValueMapping] = Field(default_factory=list)


class CompiledMappingProposal(BaseModel):
    """Compile-once output validated against SchemaCatalogs (zero runtime LLM calls)."""

    mapping_spec: MappingSpec
    field_proposals: dict[str, list[FieldMappingProposal]] = Field(default_factory=dict)
    yaml_connector_spec: YAMLConnectorSpec | None = None
    requires_hitl_review: bool = False
    llm_tokens_at_runtime: int = 0


class MetadataLLMClient(Protocol):
    """Narrow metadata-only LLM provider protocol (never receives bulk rows)."""

    async def propose_mappings(
        self,
        *,
        source_catalog: SchemaCatalog,
        target_catalog: SchemaCatalog,
        redacted_samples: dict[str, list[dict[str, Any]]],
    ) -> dict[str, Any]:
        """Return structured mapping proposals JSON from metadata + <=3 redacted samples."""

    async def propose_repair_rule(
        self,
        *,
        entity_schema: EntitySchema,
        error_signature: str,
        redacted_samples: list[dict[str, Any]],
    ) -> dict[str, Any] | None:
        """Synthesize a scalar DuckDB repair rule from error signature + <=3 redacted rows."""


def _tokenize_name(name: str) -> list[str]:
    cleaned = re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", name).lower()
    return [tok for tok in re.split(r"[^a-z0-9]+", cleaned) if tok]


_SYNONYMS: dict[str, set[str]] = {
    "title": {"name", "label", "dept"},
    "name": {"title", "full", "label"},
    "mail": {"email"},
    "email": {"mail"},
    "tel": {"phone", "mobile"},
    "phone": {"tel", "mobile"},
    "mgr": {"manager"},
    "manager": {"mgr"},
    "dept": {"department"},
    "department": {"dept"},
    "rev": {"revenue"},
    "revenue": {"rev"},
    "pk": {"id"},
    "id": {"pk"},
}


class DeterministicMetadataMapper:
    """Zero-cost deterministic heuristic MetadataLLMClient for offline tests and airgapped runs."""

    async def propose_mappings(
        self,
        *,
        source_catalog: SchemaCatalog,
        target_catalog: SchemaCatalog,
        redacted_samples: dict[str, list[dict[str, Any]]],
    ) -> dict[str, Any]:
        entity_proposals: list[dict[str, Any]] = []
        target_names = list(target_catalog.entities.keys())

        for src_name, src_ent in source_catalog.entities.items():
            best_tgt = max(
                target_names,
                key=lambda tn: SequenceMatcher(
                    None,
                    "_".join(_tokenize_name(src_name)),
                    "_".join(_tokenize_name(tn)),
                ).ratio(),
            )
            tgt_ent = target_catalog.entities[best_tgt]
            proposals: list[dict[str, Any]] = []
            used_targets: set[str] = set()

            for sf in src_ent.fields:
                if sf.is_primary_key:
                    continue
                s_tokens = set(_tokenize_name(sf.name))
                best_score = 0.0
                best_tf = None
                for tf in tgt_ent.fields:
                    if tf.read_only or tf.name in used_targets:
                        continue
                    t_tokens = set(_tokenize_name(tf.name))
                    expanded_s = set(s_tokens)
                    for tok in s_tokens:
                        expanded_s |= _SYNONYMS.get(tok, set())
                    target_cov = len(expanded_s & t_tokens) / max(1, len(t_tokens))
                    seq_ratio = SequenceMatcher(None, sf.name.lower(), tf.name.lower()).ratio()
                    score = round(min(0.99, 0.70 * target_cov + 0.30 * seq_ratio), 3)
                    if sf.semantic_hint and sf.semantic_hint == tf.semantic_hint:
                        score = round(min(0.99, score + 0.25), 3)
                    if score > best_score:
                        best_score = score
                        best_tf = tf

                if best_tf is not None and best_score >= 0.45:
                    used_targets.add(best_tf.name)
                    proposals.append(
                        {
                            "source_field": sf.name,
                            "target_field": best_tf.name,
                            "confidence": best_score,
                            "rationale": (
                                f"Token/semantic match between {sf.name!r} and {best_tf.name!r}"
                            ),
                        }
                    )

            entity_proposals.append(
                {
                    "source_entity": src_name,
                    "target_entity": best_tgt,
                    "fields": proposals,
                }
            )
        return {"entities": entity_proposals}

    async def propose_repair_rule(
        self,
        *,
        entity_schema: EntitySchema,
        error_signature: str,
        redacted_samples: list[dict[str, Any]],
    ) -> dict[str, Any] | None:
        """Heuristically synthesize deterministic DuckDB repair SQL from error signature."""
        sig_lower = error_signature.lower()
        sample = redacted_samples[0] if redacted_samples else {}

        # Match negative numeric/budget rule (by keyword or negative value in failing sample)
        if "negative" in sig_lower or "budget" in sig_lower or "validationrule" in sig_lower:
            for fld in entity_schema.fields:
                if fld.name in sample and fld.field_type.value in {"int64", "float64"}:
                    val = sample[fld.name]
                    if isinstance(val, (int, float)) and val < 0:
                        return {
                            "target_field": fld.name,
                            "repair_sql": f'ABS("{fld.name}")',
                            "confidence": 0.90,
                            "rationale": f"Coerce negative {fld.name} to ABS({fld.name})",
                        }

        # Match picklist/enum or forbidden string prefix rule
        if "picklist" in sig_lower or "status" in sig_lower or "country" in sig_lower:
            for fld in entity_schema.fields:
                if fld.name in sample and fld.field_type.value == "string":
                    return {
                        "target_field": fld.name,
                        "repair_sql": f'UPPER(TRIM("{fld.name}"))',
                        "confidence": 0.88,
                        "rationale": f"Normalize picklist/string casing on {fld.name}",
                    }

        # Fallback: strip offending marker or trim whitespace on first string field in sample
        if "forbidden" in sig_lower or "invalid" in sig_lower:
            for fld in entity_schema.fields:
                val = sample.get(fld.name)
                if isinstance(val, str) and (
                    "FORBIDDEN" in val.upper() or "INVALID" in val.upper()
                ):
                    return {
                        "target_field": fld.name,
                        "repair_sql": (
                            f"TRIM(REGEXP_REPLACE(\"{fld.name}\", '(?i)(FORBIDDEN|INVALID)', ''))"
                        ),
                        "confidence": 0.86,
                        "rationale": f"Strip blocked keyword from {fld.name}",
                    }
        return None


class GeminiMetadataLLMClient:
    """Optional lightweight httpx Gemini REST client strictly bounded to metadata + <=3 samples."""

    def __init__(
        self,
        *,
        api_key: str | None = None,
        model: str = "gemini-2.5-flash",
        http_client: httpx.AsyncClient | None = None,
    ) -> None:
        self.api_key = api_key or os.environ.get("GEMINI_API_KEY", "")
        self.model = model
        self._http_client = http_client

    async def propose_mappings(
        self,
        *,
        source_catalog: SchemaCatalog,
        target_catalog: SchemaCatalog,
        redacted_samples: dict[str, list[dict[str, Any]]],
    ) -> dict[str, Any]:
        if not self.api_key:
            raise ValueError("GEMINI_API_KEY must be set to invoke GeminiMetadataLLMClient")
        prompt = json.dumps(
            {
                "instruction": (
                    "Map source_catalog entities/fields to target_catalog with confidence (0-1) "
                    "and concise rationales. Output JSON matching {'entities': [...]}."
                ),
                "source_catalog": source_catalog.model_dump(mode="json"),
                "target_catalog": target_catalog.model_dump(mode="json"),
                "redacted_samples": redacted_samples,
            },
            default=str,
        )
        url = (
            f"https://generativelanguage.googleapis.com/v1beta/models/"
            f"{self.model}:generateContent"
        )
        body = {
            "contents": [{"parts": [{"text": prompt}]}],
            "generationConfig": {"responseMimeType": "application/json"},
        }
        if self._http_client is not None:
            resp = await self._http_client.post(
                url, params={"key": self.api_key}, json=body, timeout=30.0
            )
        else:
            async with httpx.AsyncClient(timeout=30.0) as client:
                resp = await client.post(url, params={"key": self.api_key}, json=body)
        resp.raise_for_status()
        text = resp.json()["candidates"][0]["content"]["parts"][0]["text"]
        return dict(json.loads(text))

    async def propose_repair_rule(
        self,
        *,
        entity_schema: EntitySchema,
        error_signature: str,
        redacted_samples: list[dict[str, Any]],
    ) -> dict[str, Any] | None:
        if not self.api_key:
            raise ValueError("GEMINI_API_KEY must be set to invoke GeminiMetadataLLMClient")
        prompt = json.dumps(
            {
                "instruction": (
                    "Synthesize ONE safe DuckDB scalar SQL repair expression for the failing "
                    "target_field. Return JSON {'target_field': ..., 'repair_sql': ..., "
                    "'confidence': ..., 'rationale': ...}."
                ),
                "entity_schema": entity_schema.model_dump(mode="json"),
                "error_signature": error_signature,
                "redacted_samples": redacted_samples[:3],
            },
            default=str,
        )
        url = (
            f"https://generativelanguage.googleapis.com/v1beta/models/"
            f"{self.model}:generateContent"
        )
        body = {
            "contents": [{"parts": [{"text": prompt}]}],
            "generationConfig": {"responseMimeType": "application/json"},
        }
        if self._http_client is not None:
            resp = await self._http_client.post(
                url, params={"key": self.api_key}, json=body, timeout=30.0
            )
        else:
            async with httpx.AsyncClient(timeout=30.0) as client:
                resp = await client.post(url, params={"key": self.api_key}, json=body)
        resp.raise_for_status()
        text = resp.json()["candidates"][0]["content"]["parts"][0]["text"]
        return dict(json.loads(text))


def validate_safe_scalar_sql(expr: str) -> None:
    """Ensure AI-generated transform_sql contains only safe scalar expressions (no I/O/DDL)."""
    if not expr or not expr.strip():
        raise ValueError("Empty SQL expression rejected")
    if _UNSAFE_SQL_RE.search(expr):
        raise ValueError(f"Unsafe or non-scalar SQL expression rejected: {expr!r}")

    # Verify balanced string quotes and parentheses to prevent alias-escape injections
    depth = 0
    in_single = False
    in_double = False
    i = 0
    while i < len(expr):
        ch = expr[i]
        nxt = expr[i + 1] if i + 1 < len(expr) else ""
        if in_single:
            if ch == "'" and nxt == "'":
                i += 2
                continue
            if ch == "'":
                in_single = False
        elif in_double:
            if ch == '"' and nxt == '"':
                i += 2
                continue
            if ch == '"':
                in_double = False
        else:
            if ch == "'":
                in_single = True
            elif ch == '"':
                in_double = True
            elif ch == "(":
                depth += 1
            elif ch == ")":
                depth -= 1
                if depth < 0:
                    raise ValueError(f"Unbalanced parentheses in SQL expression: {expr!r}")
        i += 1
    if in_single or in_double or depth != 0:
        raise ValueError(f"Unterminated quote or parentheses in SQL expression: {expr!r}")


_ID_COLUMN_TOKENS = frozenset({"id", "pk", "key", "uuid", "guid", "row_id", "__row_id"})


def infer_identity_fields(entity: EntitySchema) -> dict[str, Any]:
    """Infer business-identity columns (name/company/email/phone) excluding surrogate IDs."""
    name_cols: list[str] = []
    email_cols: list[str] = []
    phone_cols: list[str] = []

    for fld in entity.fields:
        low = fld.name.lower()
        if (
            fld.is_primary_key
            or fld.is_auto_number
            or fld.name == "__row_id"
            or low in _ID_COLUMN_TOKENS
            or low.endswith(("_id", "_pk", "_key", "_uuid", "_guid", "__c_id"))
        ):
            continue
        if fld.field_type not in {FieldType.STRING}:
            continue
        if fld.semantic_hint == "email" or any(
            tok in low for tok in ("email", "e_mail", "mail")
        ):
            email_cols.append(fld.name)
        elif fld.semantic_hint == "phone" or any(
            tok in low for tok in ("phone", "mobile", "tel")
        ):
            phone_cols.append(fld.name)
        elif any(
            tok in low
            for tok in (
                "full_name",
                "account_name",
                "company_name",
                "client_name",
                "customer_name",
                "org_name",
                "organization",
                "company",
                "account",
                "client",
                "first_name",
                "last_name",
                "name",
            )
        ):
            name_cols.append(fld.name)

    ordered: list[str] = []
    for col in [*name_cols, *email_cols, *phone_cols]:
        if col not in ordered:
            ordered.append(col)
    blocking_key = email_cols[0] if email_cols else (phone_cols[0] if phone_cols else None)
    return {"fuzzy_match_fields": ordered, "blocking_key": blocking_key}


class AIMetadataCompiler:
    """Compile-once metadata-only AI mapper enforcing <=3 redacted samples and safety checks."""

    def __init__(
        self,
        llm_client: MetadataLLMClient | None = None,
        *,
        confidence_threshold: float = 0.85,
    ) -> None:
        self.llm = llm_client or DeterministicMetadataMapper()
        self.confidence_threshold = confidence_threshold

    async def compile_mapping(
        self,
        *,
        source_catalog: SchemaCatalog,
        target_catalog: SchemaCatalog,
        sample_rows_by_entity: dict[str, list[dict[str, Any]]] | None = None,
        yaml_connector_spec: YAMLConnectorSpec | None = None,
    ) -> CompiledMappingProposal:
        """Compile validated MappingSpec (+ optional YAML spec) from metadata & <=3 samples."""
        redacted_samples: dict[str, list[dict[str, Any]]] = {}
        for ent_name, rows in (sample_rows_by_entity or {}).items():
            if len(rows) > 3:
                raise ValueError(
                    f"Metadata-only AI rule violated: {ent_name!r} supplied {len(rows)} samples "
                    "(maximum 3 anonymized/redacted sample rows allowed)"
                )
            redacted_samples[ent_name] = [redact_dict(r) for r in rows]

        raw = await self.llm.propose_mappings(
            source_catalog=source_catalog,
            target_catalog=target_catalog,
            redacted_samples=redacted_samples,
        )

        entity_mappings: list[EntityMapping] = []
        field_proposals_by_entity: dict[str, list[FieldMappingProposal]] = {}
        any_review_needed = False

        for ent_item in raw.get("entities", []):
            src_name = str(ent_item["source_entity"])
            tgt_name = str(ent_item["target_entity"])
            src_ent = source_catalog.entities.get(src_name)
            tgt_ent = target_catalog.entities.get(tgt_name)
            if src_ent is None or tgt_ent is None:
                raise ValueError(
                    f"Hallucinated entity mapping rejected: {src_name!r} -> {tgt_name!r}"
                )
            src_fields = {f.name for f in src_ent.fields}
            tgt_fields = {f.name for f in tgt_ent.fields}

            fms: list[FieldMapping] = []
            proposals: list[FieldMappingProposal] = []
            for f_item in ent_item.get("fields", []):
                mapping_kind = str(f_item.get("mapping_kind", "direct"))
                sf_name = str(f_item.get("source_field", ""))
                sf_list = [str(s) for s in f_item.get("source_fields", [])]
                tf_name = str(f_item["target_field"])
                referenced_sources = sf_list or ([sf_name] if sf_name else [])

                if tf_name not in tgt_fields:
                    raise ValueError(
                        f"Hallucinated target field rejected: {tgt_name}.{tf_name}"
                    )
                if mapping_kind != "constant" and (
                    not referenced_sources or any(s not in src_fields for s in referenced_sources)
                ):
                    raise ValueError(
                        f"Hallucinated field mapping rejected: "
                        f"{src_name}.{referenced_sources} -> {tgt_name}.{tf_name}"
                    )
                t_sql = f_item.get("transform_sql")
                if t_sql:
                    validate_safe_scalar_sql(str(t_sql))

                conf = float(f_item.get("confidence", 0.0))
                needs_review = conf < self.confidence_threshold
                if needs_review:
                    any_review_needed = True

                picklists = [
                    PicklistValueMapping.model_validate(pm)
                    for pm in f_item.get("picklist_maps", [])
                ]
                if any(pm.confidence < self.confidence_threshold for pm in picklists):
                    needs_review = True
                    any_review_needed = True

                fms.append(
                    FieldMapping(
                        source_field=sf_name,
                        source_fields=sf_list,
                        target_field=tf_name,
                        transform_sql=t_sql,
                        mapping_kind=mapping_kind,  # type: ignore[arg-type]
                        constant_value=f_item.get("constant_value"),
                        picklist_map={pm.source_value: pm.target_value for pm in picklists},
                        picklist_default=f_item.get("picklist_default"),
                    )
                )
                proposals.append(
                    FieldMappingProposal(
                        source_field=sf_name,
                        target_field=tf_name,
                        confidence=conf,
                        rationale=str(f_item.get("rationale", "")),
                        needs_review=needs_review,
                        transform_sql=t_sql,
                        picklist_maps=picklists,
                    )
                )

            inferred_identity = infer_identity_fields(tgt_ent)
            entity_mappings.append(
                EntityMapping(
                    source_entity=src_name,
                    target_entity=tgt_name,
                    field_mappings=fms,
                    match_keys=list(tgt_ent.natural_keys),
                    fuzzy_match_fields=inferred_identity["fuzzy_match_fields"],
                    fuzzy_blocking_key=inferred_identity["blocking_key"],
                )
            )
            field_proposals_by_entity[src_name] = proposals

        if yaml_connector_spec is not None:
            yaml_connector_spec.compile_expressions()

        return CompiledMappingProposal(
            mapping_spec=MappingSpec(entities=entity_mappings),
            field_proposals=field_proposals_by_entity,
            yaml_connector_spec=yaml_connector_spec,
            requires_hitl_review=any_review_needed,
            llm_tokens_at_runtime=0,
        )

    async def propose_repair_rule(
        self,
        *,
        entity_schema: EntitySchema,
        error_signature: str,
        redacted_samples: list[dict[str, Any]],
    ) -> dict[str, Any] | None:
        """Propose a validated scalar DuckDB repair rule from <=3 redacted failing samples."""
        if len(redacted_samples) > 3:
            raise ValueError("Metadata-only AI rule violated: maximum 3 failing samples allowed")
        scrubbed = [redact_dict(r) for r in redacted_samples]
        proposal = await self.llm.propose_repair_rule(
            entity_schema=entity_schema,
            error_signature=error_signature,
            redacted_samples=scrubbed,
        )
        if proposal is None:
            return None
        validate_safe_scalar_sql(str(proposal["repair_sql"]))
        return proposal
