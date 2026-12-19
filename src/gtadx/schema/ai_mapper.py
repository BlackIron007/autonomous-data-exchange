"""Compile-once, metadata-only AI Schema & YAML Adapter Mapper."""

from __future__ import annotations

import json
import logging
import os
import re
from difflib import SequenceMatcher
from typing import Any, Protocol

import httpx
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from gtadx.connectors.base import READ_ONLY_SYSTEM_AUDIT_FIELDS
from gtadx.connectors.yaml_spec import YAMLConnectorSpec
from gtadx.engine.sql_probe import validate_expression_against_schema
from gtadx.schema.ir import (
    EntityMapping,
    EntitySchema,
    FieldMapping,
    FieldSchema,
    FieldType,
    MappingSpec,
    SchemaCatalog,
    normalize_confidence,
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
logger = logging.getLogger(__name__)


def _normalize_col_key(name: str) -> str:
    return re.sub(r"[^a-z0-9]+", "", name.lower())


_NON_WRITABLE_AUDIT_LOWER: frozenset[str] = READ_ONLY_SYSTEM_AUDIT_FIELDS | frozenset(
    {
        "isdeleted",
        "islocked",
        "mayedit",
        "created_by",
        "updated_by",
        "modified_by",
        "created_by_id",
        "last_modified_by_id",
    }
)

_CORE_BUSINESS_FIELD_TOKENS: frozenset[str] = frozenset(
    {
        "name",
        "firstname",
        "lastname",
        "email",
        "phone",
        "mobilephone",
        "title",
        "industry",
        "annualrevenue",
        "website",
        "description",
        "accountid",
        "parentid",
        "type",
        "status",
        "stagename",
        "amount",
        "closedate",
        "billingstreet",
        "billingcity",
        "billingstate",
        "billingpostalcode",
        "billingcountry",
        "shippingstreet",
        "shippingcity",
        "shippingstate",
        "shippingpostalcode",
        "shippingcountry",
        "mailingstreet",
        "mailingcity",
        "mailingstate",
        "mailingpostalcode",
        "mailingcountry",
        "department",
        "country",
        "city",
        "state",
        "postalcode",
        "currency",
        "code",
    }
)


def is_writable_business_target_field(fld: FieldSchema) -> bool:
    """Return True when target column is writable (excluding read-only & system audit fields)."""
    if fld.name == "__row_id":
        return False
    if fld.is_external_id:
        return True
    if not fld.writable or fld.read_only or fld.is_auto_number:
        return False
    low = fld.name.lower()
    norm = _normalize_col_key(fld.name)
    return not (low in _NON_WRITABLE_AUDIT_LOWER or norm in _NON_WRITABLE_AUDIT_LOWER)


_PERSON_ONLY_TARGET_NAMES: frozenset[str] = frozenset(
    {"FirstName", "LastName", "Salutation", "MiddleName", "Suffix"}
)
_ORG_ENTITY_TOKENS: frozenset[str] = frozenset(
    {
        "organization",
        "organisation",
        "company",
        "account",
        "accounts",
        "client",
        "clients",
        "vendor",
        "vendors",
        "firm",
        "firms",
        "enterprise",
        "business",
    }
)
_PERSON_SOURCE_TOKENS: frozenset[str] = frozenset(
    {"firstname", "lastname", "givenname", "surname", "salutation", "fullname"}
)
_ID_SUFFIX_RE = re.compile(
    r"(?:^|_)(?:id|pk|code|key|ref|uuid|guid|num|number|no)$", re.IGNORECASE
)


def _source_is_organization_entity(src_ent: EntitySchema | None) -> bool:
    """Detect business/organization source tables without personal name columns."""
    if src_ent is None:
        return False
    tokens: set[str] = set(_tokenize_field_name(src_ent.name))
    compact_cols: set[str] = set()
    for fld in src_ent.fields:
        if fld.name == "__row_id":
            continue
        tokens.update(_tokenize_field_name(fld.name))
        compact_cols.add(_normalize_col_key(fld.name))
    has_person_cols = bool(compact_cols & _PERSON_SOURCE_TOKENS) or (
        "first" in tokens and "last" in tokens
    )
    if has_person_cols:
        return False
    return bool(tokens & _ORG_ENTITY_TOKENS)


def _target_has_writable_name(tgt_ent: EntitySchema | None) -> bool:
    if tgt_ent is None:
        return False
    return any(
        f.name.lower() == "name" and is_writable_business_target_field(f) for f in tgt_ent.fields
    )


_HONORIFIC_TARGET_KEYS = {"salutation", "honorific", "nameprefix", "honorifictitle"}


def _is_id_or_code_field_name(name: str) -> bool:
    norm = re.sub(r"[^a-z0-9]+", "_", name.lower()).strip("_")
    return bool(norm and _ID_SUFFIX_RE.search(norm))


def _is_identifier_or_badge_source(src_field: FieldSchema) -> bool:
    """Detect ID, code, ref, SKU, or badge source columns."""
    if src_field.is_primary_key or _is_id_or_code_field_name(src_field.name):
        return True
    spaced = re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", src_field.name).lower()
    tokens = [t for t in re.split(r"[^a-z0-9]+", spaced) if t]
    return any(tok == "sku" or tok.startswith("badge") for tok in tokens)


def _is_honorific_target_field(name: str) -> bool:
    """Detect personal honorific/salutation/name-prefix target fields."""
    norm = _normalize_col_key(name)
    tokens = _tokenize_field_name(name)
    return (
        norm in _HONORIFIC_TARGET_KEYS
        or "salutation" in tokens
        or "honorific" in tokens
        or {"name", "prefix"}.issubset(tokens)
    )


def _tokenize_field_name(name: str) -> set[str]:
    cleaned = re.sub(r"__(?:c|r|pc|pr)$", "", name, flags=re.IGNORECASE)
    spaced = re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", cleaned)
    parts = [p.lower() for p in re.split(r"[^a-zA-Z0-9]+", spaced) if p]
    return {p for p in parts if len(p) >= 2} or set(parts)


def select_prompt_target_fields(
    src_ent: EntitySchema | None,
    tgt_ent: EntitySchema,
    *,
    max_fields: int = 60,
    all_source_entities: list[EntitySchema] | None = None,
) -> list[FieldSchema]:
    """Exclude non-writable/audit target fields and cap >60 targets to highest-value fields."""
    writable = [f for f in tgt_ent.fields if is_writable_business_target_field(f)]
    if src_ent is not None:
        if _source_is_organization_entity(src_ent) and _target_has_writable_name(tgt_ent):
            writable = [
                f
                for f in writable
                if f.field_group != "person_extension" and f.name not in _PERSON_ONLY_TARGET_NAMES
            ]
        has_src_fks = bool(src_ent.foreign_keys)
        if not has_src_fks:
            src_norm_names = {_normalize_col_key(f.name) for f in src_ent.fields}
            writable = [
                f
                for f in writable
                if not f.is_reference or _normalize_col_key(f.name) in src_norm_names
            ]
    if not writable:
        writable = [f for f in tgt_ent.fields if f.name != "__row_id"]
    if len(writable) <= max_fields:
        return writable

    src_fields: list[FieldSchema] = []
    if src_ent is not None:
        src_fields.extend(f for f in src_ent.fields if f.name != "__row_id")
    if all_source_entities:
        seen_src = {f.name for f in src_fields}
        for ent in all_source_entities:
            for f in ent.fields:
                if f.name != "__row_id" and f.name not in seen_src:
                    src_fields.append(f)
                    seen_src.add(f.name)

    src_norms = [(_normalize_col_key(f.name), _tokenize_field_name(f.name)) for f in src_fields]
    src_hints = {f.semantic_hint for f in src_fields if f.semantic_hint}

    scored: list[tuple[float, int, FieldSchema]] = []
    for idx, tf in enumerate(writable):
        t_norm = _normalize_col_key(tf.name)
        t_tokens = _tokenize_field_name(tf.name)
        score = 0.0
        if not tf.nullable:
            score += 5.0
        if tf.is_external_id or tf.is_natural_key:
            score += 4.0
        if t_norm in _CORE_BUSINESS_FIELD_TOKENS:
            score += 3.5
        if tf.semantic_hint and tf.semantic_hint in src_hints:
            score += 2.5

        best_lex = 0.0
        for s_norm, s_tokens in src_norms:
            if not s_norm or not t_norm:
                continue
            if s_norm == t_norm:
                best_lex = max(best_lex, 8.0)
                continue
            inter = len(s_tokens & t_tokens)
            union = max(1, len(s_tokens | t_tokens))
            jaccard = inter / union
            ratio = SequenceMatcher(None, s_norm, t_norm).ratio()
            cand_score = jaccard * 4.5 + ratio * 2.5
            if inter > 0 and (s_norm in t_norm or t_norm in s_norm):
                cand_score += 1.5
            if cand_score > best_lex:
                best_lex = cand_score
        score += best_lex

        # Deprioritize managed-package double-underscore fields unless lexically strong
        if tf.name.count("__") >= 2 and best_lex < 2.0:
            score -= 1.5
        scored.append((score, idx, tf))

    scored.sort(key=lambda item: (-item[0], item[1]))
    return [item[2] for item in scored[:max_fields]]


def _compute_exact_normalized_matches(
    src_ent: EntitySchema, tgt_ent: EntitySchema
) -> tuple[list[dict[str, Any]], set[str], float]:
    """Deterministically match exact, case-insensitive, and normalized source->target columns."""
    src_non_row = [f for f in src_ent.fields if f.name != "__row_id"]
    src_exact = {f.name: f.name for f in src_non_row}
    src_lower: dict[str, str] = {}
    src_norm: dict[str, str] = {}
    for f in src_non_row:
        src_lower.setdefault(f.name.lower(), f.name)
        norm_k = _normalize_col_key(f.name)
        if norm_k:
            src_norm.setdefault(norm_k, f.name)

    writable_targets = [
        f
        for f in tgt_ent.fields
        if f.name != "__row_id" and not f.read_only and not f.is_auto_number
    ]
    eval_targets = writable_targets or [f for f in tgt_ent.fields if f.name != "__row_id"]
    if not eval_targets:
        return [], set(), 1.0 if src_non_row else 0.0

    matched_items: list[dict[str, Any]] = []
    matched_targets: set[str] = set()
    used_sources: set[str] = set()
    for tf in eval_targets:
        matched_src: str | None = None
        conf = 0.0
        rationale = ""
        cand_exact = src_exact.get(tf.name)
        if cand_exact and cand_exact not in used_sources:
            matched_src, conf, rationale = cand_exact, 1.0, f"Exact match for {tf.name!r}"
        else:
            cand_lower = src_lower.get(tf.name.lower())
            if cand_lower and cand_lower not in used_sources:
                matched_src = cand_lower
                conf = 0.99
                rationale = f"Case-insensitive match between {cand_lower!r} and {tf.name!r}"
            else:
                cand_norm = src_norm.get(_normalize_col_key(tf.name))
                if cand_norm and cand_norm not in used_sources:
                    matched_src = cand_norm
                    conf = 0.97
                    rationale = (
                        f"Normalized column match between {cand_norm!r} and {tf.name!r}"
                    )
        if matched_src is not None:
            used_sources.add(matched_src)
            matched_targets.add(tf.name)
            matched_items.append(
                {
                    "source_field": matched_src,
                    "target_field": tf.name,
                    "mapping_kind": "direct",
                    "confidence": conf,
                    "rationale": rationale,
                }
            )

    coverage = len(matched_targets) / max(1, len(eval_targets))
    return matched_items, matched_targets, coverage


class PicklistValueMapping(BaseModel):
    """Proposed source-to-target picklist/enum value translation."""

    model_config = ConfigDict(extra="ignore")

    source_value: str
    target_value: str
    confidence: float = Field(default=0.85, ge=0.0, le=1.0)
    rationale: str = ""

    @model_validator(mode="before")
    @classmethod
    def _coerce_picklist_entry(cls, data: Any) -> Any:
        if not isinstance(data, dict):
            return data
        out = dict(data)
        if "source_value" not in out:
            for alias in ("source", "from", "src", "source_label"):
                if alias in out and out[alias] is not None:
                    out["source_value"] = out[alias]
                    break
        if "target_value" not in out:
            for alias in ("target", "to", "dst", "target_label"):
                if alias in out and out[alias] is not None:
                    out["target_value"] = out[alias]
                    break
        if out.get("source_value") is not None:
            out["source_value"] = str(out["source_value"])
        if out.get("target_value") is not None:
            out["target_value"] = str(out["target_value"])
        if out.get("rationale") is None:
            out["rationale"] = ""
        elif not isinstance(out["rationale"], str):
            out["rationale"] = str(out["rationale"])
        return out

    @field_validator("confidence", mode="before")
    @classmethod
    def _norm_conf(cls, value: Any) -> float:
        return normalize_confidence(value, default=0.85)


def coerce_picklist_mappings(raw: Any) -> list[PicklistValueMapping]:
    """Coerce arbitrary LLM picklist outputs (lists, alias keys, shorthand dicts) safely."""
    if raw is None:
        return []
    out: list[PicklistValueMapping] = []
    if isinstance(raw, dict):
        for k, v in raw.items():
            if k is None or v is None or str(k) == "":
                logger.warning("Skipping malformed shorthand picklist entry: %r -> %r", k, v)
                continue
            try:
                out.append(
                    PicklistValueMapping(
                        source_value=str(k),
                        target_value=str(v),
                    )
                )
            except Exception as exc:
                logger.warning("Skipping invalid shorthand picklist entry %r: %s", k, exc)
        return out
    if not isinstance(raw, (list, tuple)):
        logger.warning("Ignoring non-list/dict picklist_maps payload: %r", type(raw).__name__)
        return []
    for item in raw:
        if item is None:
            continue
        if isinstance(item, PicklistValueMapping):
            out.append(item)
            continue
        if isinstance(item, (list, tuple)) and len(item) == 2:
            src, tgt = item[0], item[1]
            if src is None or tgt is None or str(src) == "":
                logger.warning("Skipping incomplete tuple picklist entry: %r", item)
                continue
            try:
                out.append(PicklistValueMapping(source_value=str(src), target_value=str(tgt)))
            except Exception as exc:
                logger.warning("Skipping invalid tuple picklist entry %r: %s", item, exc)
            continue
        if not isinstance(item, dict):
            logger.warning("Skipping non-object picklist entry: %r", item)
            continue
        src = (
            item.get("source_value")
            if item.get("source_value") is not None
            else item.get("source")
            if item.get("source") is not None
            else item.get("from")
            if item.get("from") is not None
            else item.get("src")
        )
        tgt = (
            item.get("target_value")
            if item.get("target_value") is not None
            else item.get("target")
            if item.get("target") is not None
            else item.get("to")
            if item.get("to") is not None
            else item.get("dst")
        )
        if src is None or tgt is None or str(src) == "":
            logger.warning("Skipping incomplete picklist mapping entry: %r", item)
            continue
        try:
            out.append(PicklistValueMapping.model_validate(item))
        except Exception as exc:
            logger.warning("Skipping invalid picklist mapping entry %r: %s", item, exc)
    return out


_VALID_MAPPING_KINDS: frozenset[str] = frozenset(
    {"direct", "merge", "split", "constant", "sql_expr", "picklist"}
)
_MAPPING_KIND_ALIASES: dict[str, str] = {
    "1:1": "direct",
    "copy": "direct",
    "direct_copy": "direct",
    "concat": "merge",
    "combine": "merge",
    "fixed": "constant",
    "literal": "constant",
    "enum": "picklist",
    "lookup": "picklist",
    "sql": "sql_expr",
}


def coerce_field_proposal_item(raw: Any) -> dict[str, Any] | None:
    """Normalize untrusted LLM field proposal dicts cleanly before Schema IR validation."""
    if not isinstance(raw, dict):
        logger.warning("Skipping non-dict LLM field proposal: %r", raw)
        return None
    tf_raw = raw.get("target_field")
    if tf_raw is None or not str(tf_raw).strip():
        logger.warning("Skipping LLM field proposal without target_field: %r", raw)
        return None
    tf_name = str(tf_raw).strip()

    raw_kind = str(raw.get("mapping_kind") or "direct").strip().lower()
    mapping_kind = _MAPPING_KIND_ALIASES.get(raw_kind, raw_kind)
    if mapping_kind not in _VALID_MAPPING_KINDS:
        mapping_kind = "direct"

    raw_sf_list = raw.get("source_fields")
    if isinstance(raw_sf_list, str):
        sf_list = [raw_sf_list] if raw_sf_list.strip() else []
    elif isinstance(raw_sf_list, (list, tuple, set)):
        sf_list = [str(s) for s in raw_sf_list if s is not None and str(s)]
    else:
        sf_list = []

    raw_sf = raw.get("source_field")
    sf_name = "" if raw_sf is None else str(raw_sf)
    if not sf_name and sf_list:
        sf_name = sf_list[0]

    const_val = raw.get("constant_value")
    if const_val is not None and not isinstance(const_val, str):
        const_val = str(const_val)

    raw_picklist_src = (
        raw.get("picklist_maps")
        if raw.get("picklist_maps") is not None
        else raw.get("picklist_map")
    )
    picklists = coerce_picklist_mappings(raw_picklist_src)
    if mapping_kind == "direct" and picklists and raw.get("mapping_kind") is None:
        mapping_kind = "picklist"

    picklist_map: dict[str, str] = {pm.source_value: pm.target_value for pm in picklists}
    raw_pmap = raw.get("picklist_map")
    if isinstance(raw_pmap, dict):
        for pm in coerce_picklist_mappings(raw_pmap):
            picklist_map.setdefault(pm.source_value, pm.target_value)

    rationale_raw = raw.get("rationale")
    rationale = "" if rationale_raw is None else str(rationale_raw)

    return {
        "source_field": sf_name,
        "source_fields": sf_list,
        "target_field": tf_name,
        "mapping_kind": mapping_kind,
        "transform_sql": raw.get("transform_sql"),
        "constant_value": const_val,
        "confidence": normalize_confidence(raw.get("confidence"), default=0.85),
        "rationale": rationale,
        "picklist_maps": picklists,
        "picklist_map": picklist_map,
        "picklist_default": (
            None if raw.get("picklist_default") is None else str(raw.get("picklist_default"))
        ),
        "split_delimiter": (
            " " if raw.get("split_delimiter") is None else str(raw.get("split_delimiter"))
        ),
        "split_index": int(raw["split_index"]) if isinstance(raw.get("split_index"), int) else 1,
        "default_if_empty": (
            None if raw.get("default_if_empty") is None else str(raw.get("default_if_empty"))
        ),
    }


class FieldMappingProposal(BaseModel):
    """AI/heuristic field mapping proposal with confidence and HITL review flag."""

    model_config = ConfigDict(extra="ignore")

    source_field: str
    target_field: str
    confidence: float = Field(default=0.85, ge=0.0, le=1.0)
    rationale: str = ""
    needs_review: bool = False
    transform_sql: str | None = None
    picklist_maps: list[PicklistValueMapping] = Field(default_factory=list)

    @field_validator("confidence", mode="before")
    @classmethod
    def _norm_conf(cls, value: Any) -> float:
        return normalize_confidence(value, default=0.85)

    @field_validator("rationale", mode="before")
    @classmethod
    def _norm_rationale(cls, value: Any) -> str:
        return "" if value is None else str(value)


class CompiledMappingProposal(BaseModel):
    """Compile-once output validated against SchemaCatalogs (zero runtime LLM calls)."""

    model_config = ConfigDict(extra="ignore")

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
    "name": {"title", "full", "label", "company", "organization", "client", "account"},
    "mail": {"email", "emailaddress"},
    "email": {"mail", "emailaddress"},
    "tel": {"phone", "mobile", "telephone"},
    "phone": {"tel", "mobile", "telephone"},
    "mobile": {"phone", "tel"},
    "mgr": {"manager"},
    "manager": {"mgr"},
    "dept": {"department"},
    "department": {"dept"},
    "rev": {"revenue", "annualrevenue"},
    "revenue": {"rev", "annualrevenue", "budget", "amount"},
    "budget": {"revenue", "amount", "annualrevenue"},
    "client": {"account", "company", "customer"},
    "account": {"client", "company", "customer"},
    "company": {"account", "client", "organization", "name"},
    "organization": {"company", "account", "name"},
    "sector": {"industry"},
    "industry": {"sector"},
    "notes": {"description", "remarks", "comment"},
    "remarks": {"description", "notes", "comment"},
    "first": {"given", "firstname"},
    "given": {"first", "firstname"},
    "last": {"surname", "family", "lastname"},
    "surname": {"last", "lastname"},
    "family": {"last", "lastname"},
    "pk": {"id"},
    "id": {"pk"},
}


def is_compatible_target_field(
    src_ent: EntitySchema,
    src_field: FieldSchema,
    tgt_field: FieldSchema,
    *,
    tgt_ent: EntitySchema | None = None,
    allowed_fk_pairs: set[tuple[str, str]] | None = None,
    paired_targets_by_source: dict[str, str] | None = None,
    sample_values: list[Any] | None = None,
) -> bool:
    """Enforce hard type, lookup, restricted-picklist, and org/person compatibility checks."""
    if not is_writable_business_target_field(tgt_field):
        return False

    # 1. Prevent business/person field mixing on dual entities that expose Name
    if (
        _source_is_organization_entity(src_ent)
        and _target_has_writable_name(tgt_ent)
        and (
            tgt_field.field_group == "person_extension"
            or tgt_field.name in _PERSON_ONLY_TARGET_NAMES
        )
    ):
        return False

    # 2. Reference/lookup fields require a valid FK pairing or exact schema FK alignment
    if tgt_field.is_reference:
        if allowed_fk_pairs and (src_field.name, tgt_field.name) in allowed_fk_pairs:
            return True
        src_fk = next(
            (fk for fk in src_ent.foreign_keys if fk.source_field == src_field.name),
            None,
        )
        if src_fk is not None:
            parent_tgt = (paired_targets_by_source or {}).get(src_fk.target_entity)
            if not tgt_field.reference_to or (parent_tgt and parent_tgt in tgt_field.reference_to):
                return True
        return bool(
            _normalize_col_key(src_field.name) == _normalize_col_key(tgt_field.name)
            and _is_id_or_code_field_name(src_field.name)
        )

    # 3. Restricted picklists never accept surrogate IDs/codes or incompatible scalar types
    if tgt_field.restricted_picklist:
        if src_field.is_primary_key or _is_id_or_code_field_name(src_field.name):
            return False
        if src_field.field_type in {
            FieldType.DATE,
            FieldType.TIMESTAMP_UTC,
            FieldType.FLOAT64,
            FieldType.INT64,
        } and src_field.name.lower() != tgt_field.name.lower():
            return False
        s_tokens = set(_tokenize_name(src_field.name))
        expanded_s = set(s_tokens)
        for tok in s_tokens:
            expanded_s |= _SYNONYMS.get(tok, set())
        t_tokens = set(_tokenize_name(tgt_field.name))
        target_cov = len(expanded_s & t_tokens) / max(1, len(t_tokens))
        seq_ratio = SequenceMatcher(
            None, _normalize_col_key(src_field.name), _normalize_col_key(tgt_field.name)
        ).ratio()
        has_hint = bool(
            src_field.semantic_hint and src_field.semantic_hint == tgt_field.semantic_hint
        )
        has_value_overlap = False
        if sample_values and tgt_field.picklist_values:
            allowed_low = {v.strip().lower() for v in tgt_field.picklist_values if v.strip()}
            has_value_overlap = any(
                str(sv).strip().lower() in allowed_low
                for sv in sample_values
                if sv is not None and str(sv).strip() != ""
            )
        if target_cov < 0.4 and seq_ratio < 0.55 and not has_hint and not has_value_overlap:
            return False

    # 4. Never map surrogate ID/code columns to human/company Name targets
    if (src_field.is_primary_key or _is_id_or_code_field_name(src_field.name)) and (
        tgt_field.name.lower() in {"name", "firstname", "lastname", "fullname"}
    ):
        return False

    # 4b. Never auto-map ID/code/badge/SKU columns to personal honorific/salutation fields
    if _is_identifier_or_badge_source(src_field) and _is_honorific_target_field(tgt_field.name):
        return False

    # 5. Reject date/timestamp source mapped into numeric or boolean targets
    return not (
        src_field.field_type in {FieldType.DATE, FieldType.TIMESTAMP_UTC}
        and tgt_field.field_type in {FieldType.INT64, FieldType.FLOAT64, FieldType.BOOLEAN}
    )


def _find_fk_preferred_matches(
    src_ent: EntitySchema,
    tgt_ent: EntitySchema,
    paired_targets_by_source: dict[str, str] | None,
    existing_items: list[dict[str, Any]],
    matched_targets: set[str],
) -> set[tuple[str, str]]:
    """Deterministically bind confirmed source FK columns to matching target FK columns."""
    bound_pairs: set[tuple[str, str]] = set()
    if not src_ent.foreign_keys:
        return bound_pairs
    used_sources = {str(m.get("source_field", "")) for m in existing_items}
    writable_by_name = {
        f.name: f
        for f in tgt_ent.fields
        if is_writable_business_target_field(f) and f.name not in matched_targets
    }
    if not writable_by_name:
        return bound_pairs
    writable_by_norm = {_normalize_col_key(k): k for k in writable_by_name}

    for fk in src_ent.foreign_keys:
        if fk.source_field in used_sources:
            continue
        if fk.source_entity and fk.source_entity != src_ent.name:
            continue
        parent_tgt = (paired_targets_by_source or {}).get(fk.target_entity)
        if not parent_tgt:
            # Also match directly if target FK references a sibling matching fk.target_entity stem
            parent_tgt = next(
                (
                    tfk.target_entity
                    for tfk in tgt_ent.foreign_keys
                    if _normalize_col_key(tfk.target_entity) in _normalize_col_key(fk.target_entity)
                    or _normalize_col_key(fk.target_entity) in _normalize_col_key(tfk.target_entity)
                ),
                None,
            )
        if not parent_tgt:
            continue

        chosen_tf: str | None = None
        for tfk in tgt_ent.foreign_keys:
            if (
                tfk.target_entity.lower() == parent_tgt.lower()
                and tfk.source_field in writable_by_name
            ):
                chosen_tf = tfk.source_field
                break
        if chosen_tf is None:
            p_norm = _normalize_col_key(parent_tgt)
            for cand_norm in (f"{p_norm}id", f"{p_norm}ref", f"{p_norm}key"):
                if cand_norm in writable_by_norm:
                    chosen_tf = writable_by_norm[cand_norm]
                    break
        if chosen_tf is not None and chosen_tf not in matched_targets:
            used_sources.add(fk.source_field)
            matched_targets.add(chosen_tf)
            writable_by_name.pop(chosen_tf, None)
            writable_by_norm = {_normalize_col_key(k): k for k in writable_by_name}
            bound_pairs.add((fk.source_field, chosen_tf))
            existing_items.append(
                {
                    "source_field": fk.source_field,
                    "target_field": chosen_tf,
                    "mapping_kind": "direct",
                    "confidence": 0.96,
                    "rationale": f"Foreign-key relationship to parent {parent_tgt}",
                }
            )
    return bound_pairs


def _deterministic_backfill_fields(
    src_ent: EntitySchema,
    tgt_ent: EntitySchema,
    *,
    used_sources: set[str],
    used_targets: set[str],
    min_score: float = 0.55,
    allowed_fk_pairs: set[tuple[str, str]] | None = None,
    paired_targets_by_source: dict[str, str] | None = None,
    sample_rows: list[dict[str, Any]] | None = None,
) -> list[dict[str, Any]]:
    """Backfill unmapped writable source->target fields deterministically via synonyms/lexicals."""
    out: list[dict[str, Any]] = []
    avail_targets = [
        tf
        for tf in tgt_ent.fields
        if is_writable_business_target_field(tf) and tf.name not in used_targets
    ]
    if not avail_targets:
        return out
    for sf in src_ent.fields:
        if sf.name == "__row_id" or sf.is_primary_key or sf.name in used_sources:
            continue
        col_samples = [r.get(sf.name) for r in (sample_rows or []) if sf.name in r]
        s_tokens = set(_tokenize_name(sf.name))
        expanded_s = set(s_tokens)
        for tok in s_tokens:
            expanded_s |= _SYNONYMS.get(tok, set())
        best_score = 0.0
        best_tf: FieldSchema | None = None
        for tf in avail_targets:
            if tf.name in used_targets:
                continue
            if not is_compatible_target_field(
                src_ent,
                sf,
                tf,
                tgt_ent=tgt_ent,
                allowed_fk_pairs=allowed_fk_pairs,
                paired_targets_by_source=paired_targets_by_source,
                sample_values=col_samples,
            ):
                continue
            t_tokens = set(_tokenize_name(tf.name))
            target_cov = len(expanded_s & t_tokens) / max(1, len(t_tokens))
            seq_ratio = SequenceMatcher(None, sf.name.lower(), tf.name.lower()).ratio()
            score = round(min(0.99, 0.70 * target_cov + 0.30 * seq_ratio), 3)
            if sf.semantic_hint and sf.semantic_hint == tf.semantic_hint:
                score = round(min(0.99, score + 0.25), 3)
            if score > best_score:
                best_score = score
                best_tf = tf
        if best_tf is not None and best_score >= min_score:
            used_sources.add(sf.name)
            used_targets.add(best_tf.name)
            out.append(
                {
                    "source_field": sf.name,
                    "target_field": best_tf.name,
                    "mapping_kind": "direct",
                    "confidence": best_score,
                    "rationale": (
                        f"Deterministic column match between {sf.name!r} and {best_tf.name!r}"
                    ),
                }
            )
    return out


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
            ent_samples = redacted_samples.get(src_name, [])

            for sf in src_ent.fields:
                if sf.is_primary_key:
                    continue
                col_samples = [r.get(sf.name) for r in ent_samples if sf.name in r]
                s_tokens = set(_tokenize_name(sf.name))
                best_score = 0.0
                best_tf = None
                for tf in tgt_ent.fields:
                    if tf.name in used_targets:
                        continue
                    if not is_compatible_target_field(
                        src_ent,
                        sf,
                        tf,
                        tgt_ent=tgt_ent,
                        sample_values=col_samples,
                    ):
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

                if best_tf is not None and best_score >= 0.55:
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
        """Heuristically synthesize deterministic DuckDB repair SQL across common failures."""
        sig_lower = error_signature.lower()
        sample = redacted_samples[0] if redacted_samples else {}

        # 1. Negative numeric / CHECK constraint (>= 0) -> ABS("col")
        if any(
            k in sig_lower
            for k in ("negative", "budget", "validationrule", "check constraint", ">= 0")
        ):
            for fld in entity_schema.fields:
                if fld.name in sample and fld.field_type.value in {"int64", "float64"}:
                    val = sample[fld.name]
                    if isinstance(val, (int, float)) and val < 0:
                        return {
                            "target_field": fld.name,
                            "repair_sql": f'ABS("{fld.name}")',
                            "confidence": 0.92,
                            "rationale": f"Convert negative {fld.name} values to positive numbers",
                        }

        # 2. Restricted picklist / enum mismatch -> fuzzy match picklist_values or normalize case
        if any(
            k in sig_lower
            for k in (
                "picklist",
                "restricted",
                "enum",
                "allowed value",
                "invalid choice",
                "status",
                "country",
            )
        ):
            for fld in entity_schema.fields:
                val = sample.get(fld.name)
                if fld.field_type.value != "string" or val is None:
                    continue
                if fld.picklist_values and str(val) not in fld.picklist_values:
                    raw_s = str(val).strip()
                    low_s = raw_s.lower()
                    best = max(
                        fld.picklist_values,
                        key=lambda opt: (
                            1.0 if opt.lower().startswith(low_s) else 0.0,
                            SequenceMatcher(None, low_s, opt.lower()).ratio(),
                        ),
                    )
                    esc_src = raw_s.replace("'", "''")
                    esc_dst = best.replace("'", "''")
                    return {
                        "target_field": fld.name,
                        "repair_sql": (
                            f"CASE WHEN TRIM(CAST(\"{fld.name}\" AS VARCHAR)) = '{esc_src}' "
                            f"THEN '{esc_dst}' ELSE TRIM(CAST(\"{fld.name}\" AS VARCHAR)) END"
                        ),
                        "confidence": 0.89,
                        "rationale": f"Map '{raw_s}' to '{best}' on {fld.name}",
                    }
            for fld in entity_schema.fields:
                if fld.name in sample and fld.field_type.value == "string":
                    return {
                        "target_field": fld.name,
                        "repair_sql": f'UPPER(TRIM("{fld.name}"))',
                        "confidence": 0.88,
                        "rationale": f"Normalize picklist/string spacing and casing on {fld.name}",
                    }

        # 3. String length overflow / STRING_DATA_RIGHT_TRUNCATION -> SUBSTR(TRIM(col), 1, max_len)
        if any(
            k in sig_lower
            for k in (
                "too long",
                "max length",
                "maximum length",
                "right_truncation",
                "exceeds",
                "characters",
            )
        ):
            len_match = re.search(
                r"(?:max(?:imum)?\s*length|limit|exceeds|length(?:\s*of)?|truncate(?:d)?\s*(?:to|at))\D*(\d+)",
                sig_lower,
            )
            parsed_limit = int(len_match.group(1)) if len_match else None
            string_fields = [
                fld
                for fld in entity_schema.fields
                if fld.field_type.value == "string" and isinstance(sample.get(fld.name), str)
            ]
            # Prefer named field in error signature or one with max_length exceeded
            chosen: FieldSchema | None = None
            limit_val: int | None = None
            for fld in string_fields:
                sval = str(sample[fld.name])
                if fld.max_length is not None and len(sval) > fld.max_length:
                    chosen, limit_val = fld, fld.max_length
                    break
                if fld.name.lower() in sig_lower:
                    chosen = fld
                    limit_val = fld.max_length or parsed_limit
                    break
            if chosen is None and string_fields and parsed_limit:
                chosen = max(string_fields, key=lambda f: len(str(sample.get(f.name) or "")))
                limit_val = chosen.max_length or parsed_limit
            if chosen is not None and limit_val and limit_val > 0:
                return {
                    "target_field": chosen.name,
                    "repair_sql": f'SUBSTR(TRIM(CAST("{chosen.name}" AS VARCHAR)), 1, {limit_val})',
                    "confidence": 0.87,
                    "rationale": f"Shorten {chosen.name} to fit the {limit_val}-character limit",
                }

        # 4. Dirty numeric / currency string rejected by numeric column -> strip currency & commas
        if any(
            k in sig_lower
            for k in (
                "invalid input syntax for type",
                "could not convert",
                "numeric",
                "integer",
                "float",
                "decimal",
            )
        ):
            for fld in entity_schema.fields:
                val = sample.get(fld.name)
                if fld.field_type.value in {"int64", "float64"} and isinstance(val, str):
                    cast_type = "BIGINT" if fld.field_type.value == "int64" else "DOUBLE"
                    return {
                        "target_field": fld.name,
                        "repair_sql": (
                            f"CAST(NULLIF(REGEXP_REPLACE(TRIM(CAST(\"{fld.name}\" AS VARCHAR)), "
                            f"'[^0-9.-]', '', 'g'), '') AS {cast_type})"
                        ),
                        "confidence": 0.88,
                        "rationale": f"Remove currency symbols and formatting from {fld.name}",
                    }

        # 5. Missing required (NOT NULL / REQUIRED_FIELD_MISSING) -> safe non-null fallback
        if any(
            k in sig_lower
            for k in (
                "not null constraint",
                "required_field_missing",
                "cannot be null",
                "required field",
            )
        ):
            for fld in entity_schema.fields:
                val = sample.get(fld.name)
                is_empty = val is None or (isinstance(val, str) and not val.strip())
                if is_empty and (not fld.nullable or fld.name.lower() in sig_lower):
                    if fld.field_type.value in {"int64", "float64"}:
                        default_num = fld.default if isinstance(fld.default, (int, float)) else 0
                        return {
                            "target_field": fld.name,
                            "repair_sql": f'COALESCE("{fld.name}", {default_num})',
                            "confidence": 0.85,
                            "rationale": (
                                f"Fill missing required numeric value on {fld.name}"
                                f" with {default_num}"
                            ),
                        }
                    default_str = str(fld.default) if fld.default not in (None, "") else "Unknown"
                    esc_def = default_str.replace("'", "''")
                    return {
                        "target_field": fld.name,
                        "repair_sql": (
                            f"COALESCE(NULLIF(TRIM(CAST(\"{fld.name}\" AS VARCHAR)), ''), "
                            f"'{esc_def}')"
                        ),
                        "confidence": 0.85,
                        "rationale": f"Fill missing required {fld.name} with '{default_str}'",
                    }

        # 6. Strip offending keyword marker if explicitly flagged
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

    # Verify balanced string quotes and parentheses first so literals cannot smuggle SQL out.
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

    # Strip balanced single-quoted literals before checking comment/statement separators,
    # then also strip balanced double-quoted identifiers before keyword allow-list check.
    no_single = re.sub(r"'(?:''|[^'])*'", "''", expr)
    if re.search(r";|--|/\*", no_single):
        raise ValueError(f"Unsafe or non-scalar SQL expression rejected: {expr!r}")
    unquoted = re.sub(r'"(?:""|[^"])*"', '""', no_single)
    if _UNSAFE_SQL_RE.search(unquoted):
        raise ValueError(f"Unsafe or non-scalar SQL expression rejected: {expr!r}")


_ID_COLUMN_TOKENS = frozenset({"id", "pk", "key", "uuid", "guid", "row_id", "__row_id"})


_AUDIT_COLUMN_TOKENS = frozenset({
    "createdbyid",
    "lastmodifiedbyid",
    "ownerid",
    "recordtypeid",
    "createddate",
    "lastmodifieddate",
    "systemmodstamp",
    "isdeleted",
    "created_by_id",
    "last_modified_by_id",
    "owner_id",
    "record_type_id",
    "created_at",
    "updated_at",
    "created_by",
    "updated_by",
    "modified_by",
})


def infer_identity_fields(entity: EntitySchema) -> dict[str, Any]:
    """Infer business-identity & parent FK scope fields, excluding surrogate/audit IDs."""
    name_cols: list[str] = []
    email_cols: list[str] = []
    phone_cols: list[str] = []

    for fld in entity.fields:
        low = fld.name.lower()
        norm_low = re.sub(r"[^a-z0-9]+", "_", low).strip("_")
        if (
            fld.is_primary_key
            or fld.is_auto_number
            or fld.name == "__row_id"
            or norm_low in _ID_COLUMN_TOKENS
            or norm_low.endswith(
                (
                    "_id",
                    "_pk",
                    "_key",
                    "_uuid",
                    "_guid",
                    "_code",
                    "_num",
                    "_number",
                    "_no",
                    "_ref",
                    "__c_id",
                )
            )
        ):
            continue
        if fld.field_type not in {FieldType.STRING}:
            continue
        if fld.semantic_hint == "email" or any(
            tok in norm_low for tok in ("email", "e_mail", "mail")
        ):
            email_cols.append(fld.name)
        elif fld.semantic_hint == "phone" or any(
            tok in norm_low for tok in ("phone", "mobile", "tel")
        ):
            phone_cols.append(fld.name)
        elif any(
            tok in norm_low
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

    scope_fields: list[str] = []
    field_by_name = {f.name: f for f in entity.fields}
    for fk in entity.foreign_keys:
        col = fk.source_field
        fld_meta = field_by_name.get(col)
        if fld_meta is None or fld_meta.is_primary_key or col == "__row_id" or col in ordered:
            continue
        compact = re.sub(r"[^a-z0-9]+", "", col.lower())
        norm = re.sub(r"[^a-z0-9]+", "_", col.lower()).strip("_")
        if compact in _AUDIT_COLUMN_TOKENS or norm in _AUDIT_COLUMN_TOKENS:
            continue
        if col not in scope_fields:
            scope_fields.append(col)

    blocking_key = email_cols[0] if email_cols else (phone_cols[0] if phone_cols else None)
    return {
        "fuzzy_match_fields": ordered,
        "blocking_key": blocking_key,
        "exact_scope_fields": scope_fields,
    }


def resolve_dedup_config(
    entity_map: EntityMapping,
    src_schema: EntitySchema,
    column_names: list[str],
) -> tuple[list[str], str | None, list[str]]:
    """Resolve source fuzzy, blocking, and FK scoping columns consistently across runner & API."""
    col_set = set(column_names)
    target_to_source = {fm.target_field: fm.source_field for fm in entity_map.field_mappings}
    inferred = infer_identity_fields(src_schema)

    if entity_map.fuzzy_match_fields:
        fuzzy_fields = [
            target_to_source.get(f, f)
            for f in entity_map.fuzzy_match_fields
            if target_to_source.get(f, f) in col_set
        ]
        blocking = (
            target_to_source.get(entity_map.fuzzy_blocking_key, entity_map.fuzzy_blocking_key)
            if entity_map.fuzzy_blocking_key
            and target_to_source.get(entity_map.fuzzy_blocking_key, entity_map.fuzzy_blocking_key)
            in col_set
            else None
        )
    else:
        fuzzy_fields = [f for f in inferred["fuzzy_match_fields"] if f in col_set]
        blk = inferred["blocking_key"]
        blocking = blk if blk and blk in col_set else None

    existing_scope = entity_map.exact_scope_fields or []
    scope_candidates = list(existing_scope) + [
        sf for sf in inferred["exact_scope_fields"] if sf not in existing_scope
    ]
    resolved_scope: list[str] = []
    for raw_sf in scope_candidates:
        mapped_sf = target_to_source.get(raw_sf, raw_sf)
        if mapped_sf in col_set and mapped_sf not in resolved_scope:
            resolved_scope.append(mapped_sf)
    return fuzzy_fields, blocking, resolved_scope


def validate_entity_scalar_sql(expressions: list[str], schema: EntitySchema) -> None:
    """Validate scalar SQL expressions against a zero-row DuckDB table matching schema columns."""
    if not expressions or not schema.fields:
        return
    from gtadx.engine.duckdb_config import open_duckdb

    duck_types = {
        FieldType.INT64: "BIGINT",
        FieldType.FLOAT64: "DOUBLE",
        FieldType.BOOLEAN: "BOOLEAN",
        FieldType.DATE: "DATE",
        FieldType.TIMESTAMP_UTC: "TIMESTAMP",
    }
    cols_def = ", ".join(
        f"CAST(NULL AS {duck_types.get(f.field_type, 'VARCHAR')}) AS "
        f'"{f.name.replace(chr(34), chr(34) * 2)}"'
        for f in schema.fields
    )
    con = open_duckdb(":memory:")
    try:
        con.execute(f"CREATE TABLE _schema_probe AS SELECT {cols_def} WHERE FALSE")
        for expr in expressions:
            con.execute(f'SELECT ({expr}) AS "__probe_out" FROM _schema_probe')
    except Exception as exc:
        raise ValueError(f"Invalid DuckDB SQL expression against {schema.name!r}: {exc}") from exc
    finally:
        con.close()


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
        paired_targets_by_source: dict[str, str] | None = None,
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

        prematched_by_pair: dict[tuple[str, str], list[dict[str, Any]]] = {}
        allowed_fk_by_pair: dict[tuple[str, str], set[tuple[str, str]]] = {}
        short_circuit_entities: list[dict[str, Any]] = []
        llm_src_entities: dict[str, EntitySchema] = {}
        llm_tgt_entities: dict[str, EntitySchema] = {}

        single_pair = (
            len(source_catalog.entities) == 1 and len(target_catalog.entities) == 1
        )
        single_tgt_name = next(iter(target_catalog.entities), None) if single_pair else None

        for src_name, src_ent in source_catalog.entities.items():
            cand_tgt_name = (
                (paired_targets_by_source or {}).get(src_name)
                or single_tgt_name
                or (src_name if src_name in target_catalog.entities else None)
            )
            tgt_ent = (
                target_catalog.entities.get(cand_tgt_name) if cand_tgt_name else None
            )
            if tgt_ent is not None:
                matched_items, matched_targets, coverage = _compute_exact_normalized_matches(
                    src_ent, tgt_ent
                )
                fk_bound = _find_fk_preferred_matches(
                    src_ent,
                    tgt_ent,
                    paired_targets_by_source,
                    matched_items,
                    matched_targets,
                )
                allowed_fk_by_pair[(src_name, tgt_ent.name)] = fk_bound
                prematched_by_pair[(src_name, tgt_ent.name)] = matched_items
                if coverage >= 0.95 and len(matched_items) >= len(
                    [f for f in src_ent.fields if f.name != "__row_id" and not f.is_primary_key]
                ):
                    short_circuit_entities.append(
                        {
                            "source_entity": src_name,
                            "target_entity": tgt_ent.name,
                            "fields": matched_items,
                        }
                    )
                    continue
                unmatched_src_fields = [
                    f
                    for f in src_ent.fields
                    if f.name != "__row_id"
                    and f.name not in {str(m["source_field"]) for m in matched_items}
                ]
                unmatched_tgt_fields = [
                    f
                    for f in tgt_ent.fields
                    if f.name != "__row_id" and f.name not in matched_targets
                ]
                filtered_tgt = tgt_ent.model_copy(
                    update={"fields": unmatched_tgt_fields or tgt_ent.fields}
                )
                prioritized_tgt = select_prompt_target_fields(
                    src_ent, filtered_tgt, max_fields=60
                )
                llm_src_entities[src_name] = src_ent.model_copy(
                    update={"fields": unmatched_src_fields or src_ent.fields}
                )
                llm_tgt_entities[tgt_ent.name] = filtered_tgt.model_copy(
                    update={"fields": prioritized_tgt}
                )
            else:
                llm_src_entities[src_name] = src_ent

        if llm_src_entities:
            if not llm_tgt_entities:
                combined_src = (
                    next(iter(llm_src_entities.values()))
                    if len(llm_src_entities) == 1
                    else None
                )
                all_srcs = list(llm_src_entities.values())
                llm_tgt_entities = {
                    t_name: t_ent.model_copy(
                        update={
                            "fields": select_prompt_target_fields(
                                combined_src,
                                t_ent,
                                max_fields=60,
                                all_source_entities=all_srcs,
                            )
                        }
                    )
                    for t_name, t_ent in target_catalog.entities.items()
                }
            llm_src_cat = SchemaCatalog(
                system_name=source_catalog.system_name,
                protocol=source_catalog.protocol,
                entities=llm_src_entities,
            )
            llm_tgt_cat = SchemaCatalog(
                system_name=target_catalog.system_name,
                protocol=target_catalog.protocol,
                entities=llm_tgt_entities,
            )
            llm_samples = {
                k: v for k, v in redacted_samples.items() if k in llm_src_entities
            }
            try:
                raw_llm = await self.llm.propose_mappings(
                    source_catalog=llm_src_cat,
                    target_catalog=llm_tgt_cat,
                    redacted_samples=llm_samples,
                )
            except Exception as exc:
                if type(exc).__name__ == "SSRFBlockedError":
                    raise
                logger.warning(
                    "LLM propose_mappings failed (%s); falling back deterministically "
                    "so no selected table is dropped.",
                    exc,
                )
                raw_llm = await DeterministicMetadataMapper().propose_mappings(
                    source_catalog=llm_src_cat,
                    target_catalog=llm_tgt_cat,
                    redacted_samples=llm_samples,
                )

            src_norm_lookup = {_normalize_col_key(k): k for k in source_catalog.entities}
            tgt_norm_lookup = {_normalize_col_key(k): k for k in target_catalog.entities}
            merged_entities: list[dict[str, Any]] = list(short_circuit_entities)
            handled_sources: set[str] = {
                str(item["source_entity"]) for item in short_circuit_entities
            }

            for ent_item in raw_llm.get("entities", []) if isinstance(raw_llm, dict) else []:
                raw_s = str(ent_item.get("source_entity", ""))
                raw_t = str(ent_item.get("target_entity", ""))
                s_name = (
                    raw_s
                    if raw_s in source_catalog.entities
                    else src_norm_lookup.get(
                        _normalize_col_key(raw_s),
                        next(iter(llm_src_entities)) if len(llm_src_entities) == 1 else "",
                    )
                )
                if not s_name or s_name not in source_catalog.entities or s_name in handled_sources:
                    continue
                expected_t = (paired_targets_by_source or {}).get(s_name) or single_tgt_name
                t_name = (
                    raw_t
                    if raw_t in target_catalog.entities
                    else expected_t
                    or tgt_norm_lookup.get(_normalize_col_key(raw_t), "")
                )
                if not t_name or t_name not in target_catalog.entities:
                    continue

                handled_sources.add(s_name)
                pre = [dict(m) for m in prematched_by_pair.get((s_name, t_name), [])]
                pre_by_pair = {
                    (str(m.get("source_field", "")), str(m.get("target_field", ""))): m
                    for m in pre
                }
                pre_targets = {str(m["target_field"]) for m in pre}
                pre_sources = {str(m["source_field"]) for m in pre}
                raw_ent_fields = ent_item.get("fields", [])
                if not isinstance(raw_ent_fields, (list, tuple)):
                    raw_ent_fields = []
                filtered_llm: list[Any] = []
                for f in raw_ent_fields:
                    if not isinstance(f, dict):
                        filtered_llm.append(f)
                        continue
                    coerced_f = coerce_field_proposal_item(f)
                    if coerced_f is None:
                        continue
                    f_src = coerced_f["source_field"]
                    f_tgt = coerced_f["target_field"]
                    if (f_src, f_tgt) in pre_by_pair and (
                        coerced_f["picklist_maps"] or coerced_f["picklist_map"]
                    ):
                        existing_m = pre_by_pair[(f_src, f_tgt)]
                        existing_m["picklist_maps"] = coerced_f["picklist_maps"]
                        existing_m["picklist_map"] = coerced_f["picklist_map"]
                        existing_m["mapping_kind"] = coerced_f["mapping_kind"]
                        if coerced_f["confidence"]:
                            existing_m["confidence"] = coerced_f["confidence"]
                        if coerced_f["rationale"]:
                            existing_m["rationale"] = coerced_f["rationale"]
                    elif f_tgt not in pre_targets and f_src not in pre_sources:
                        filtered_llm.append(f)
                merged_entities.append(
                    {
                        "source_entity": s_name,
                        "target_entity": t_name,
                        "fields": [*pre, *filtered_llm],
                    }
                )

            # Never silently drop any remaining source entity that LLM omitted or hallucinated
            for rem_src_name, rem_src_ent in llm_src_entities.items():
                if rem_src_name in handled_sources:
                    continue
                rem_tgt_name = (
                    (paired_targets_by_source or {}).get(rem_src_name)
                    or single_tgt_name
                    or (
                        rem_src_name
                        if rem_src_name in target_catalog.entities
                        else next(iter(target_catalog.entities))
                    )
                )
                rem_tgt_ent = target_catalog.entities[rem_tgt_name]
                pre = prematched_by_pair.get((rem_src_name, rem_tgt_name), [])
                det_res = await DeterministicMetadataMapper().propose_mappings(
                    source_catalog=SchemaCatalog(
                        system_name=source_catalog.system_name,
                        protocol=source_catalog.protocol,
                        entities={rem_src_name: rem_src_ent},
                    ),
                    target_catalog=SchemaCatalog(
                        system_name=target_catalog.system_name,
                        protocol=target_catalog.protocol,
                        entities={rem_tgt_name: rem_tgt_ent},
                    ),
                    redacted_samples={rem_src_name: redacted_samples.get(rem_src_name, [])},
                )
                det_fields = (
                    det_res["entities"][0].get("fields", [])
                    if det_res.get("entities")
                    else []
                )
                pre_targets = {str(m["target_field"]) for m in pre}
                pre_sources = {str(m["source_field"]) for m in pre}
                merged_entities.append(
                    {
                        "source_entity": rem_src_name,
                        "target_entity": rem_tgt_name,
                        "fields": [
                            *pre,
                            *[
                                f
                                for f in det_fields
                                if str(f.get("target_field", "")) not in pre_targets
                                and str(f.get("source_field", "")) not in pre_sources
                            ],
                        ],
                    }
                )
            raw = {"entities": merged_entities}
        else:
            raw = {"entities": short_circuit_entities}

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
            used_tgt: set[str] = set()
            raw_fields_iter = ent_item.get("fields", [])
            if not isinstance(raw_fields_iter, (list, tuple)):
                raw_fields_iter = []
            for raw_f_item in raw_fields_iter:
                f_item = coerce_field_proposal_item(raw_f_item)
                if f_item is None:
                    continue
                try:
                    mapping_kind = str(f_item["mapping_kind"])
                    sf_name = str(f_item["source_field"])
                    sf_list = list(f_item["source_fields"])
                    tf_name = str(f_item["target_field"])
                    referenced_sources = sf_list or ([sf_name] if sf_name else [])

                    # Silently omit synthetic __row_id if target has no __row_id column
                    if (
                        tf_name == "__row_id" or sf_name == "__row_id"
                    ) and tf_name not in tgt_fields:
                        continue

                    if not tf_name or tf_name not in tgt_fields or tf_name in used_tgt:
                        logger.warning(
                            "Skipping unknown or duplicate LLM target field mapping: %s -> %s.%s",
                            src_name,
                            tgt_name,
                            tf_name,
                        )
                        continue
                    tgt_field_obj = tgt_ent.get_field(tf_name)
                    if tgt_field_obj is not None and not is_writable_business_target_field(
                        tgt_field_obj
                    ):
                        logger.warning(
                            "Skipping non-writable/audit target field mapping: %s -> %s.%s",
                            src_name,
                            tgt_name,
                            tf_name,
                        )
                        continue
                    if mapping_kind != "constant" and (
                        not referenced_sources
                        or any(s not in src_fields for s in referenced_sources)
                    ):
                        logger.warning(
                            "Skipping LLM field mapping with invalid source column(s): "
                            "%s.%s -> %s.%s",
                            src_name,
                            referenced_sources,
                            tgt_name,
                            tf_name,
                        )
                        continue
                    src_field_obj = src_ent.get_field(sf_name) if sf_name else None
                    if (
                        src_field_obj is not None
                        and tgt_field_obj is not None
                        and not is_compatible_target_field(
                            src_ent,
                            src_field_obj,
                            tgt_field_obj,
                            tgt_ent=tgt_ent,
                            allowed_fk_pairs=allowed_fk_by_pair.get((src_name, tgt_name)),
                            paired_targets_by_source=paired_targets_by_source,
                            sample_values=[
                                r.get(sf_name)
                                for r in redacted_samples.get(src_name, [])
                                if sf_name in r
                            ],
                        )
                    ):
                        logger.warning(
                            "Compatibility gate rejected mapping: %s.%s -> %s.%s",
                            src_name,
                            sf_name,
                            tgt_name,
                            tf_name,
                        )
                        continue
                    t_sql = f_item.get("transform_sql")
                    if t_sql is not None and str(t_sql).strip():
                        try:
                            validate_expression_against_schema(
                                str(t_sql), src_ent, expect_boolean=False
                            )
                        except ValueError as exc:
                            logger.warning(
                                "Cleared invalid/unbound LLM transform_sql on "
                                "%s.%s -> %s.%s: %s",
                                src_name,
                                sf_name,
                                tgt_name,
                                tf_name,
                                exc,
                            )
                            t_sql = None
                            if mapping_kind == "sql_expr":
                                if sf_name in src_fields:
                                    mapping_kind = "direct"
                                else:
                                    continue
                    else:
                        t_sql = None

                    conf = float(f_item["confidence"])
                    needs_review = conf < self.confidence_threshold
                    if needs_review:
                        any_review_needed = True

                    picklists: list[PicklistValueMapping] = list(f_item["picklist_maps"])
                    if any(pm.confidence < self.confidence_threshold for pm in picklists):
                        needs_review = True
                        any_review_needed = True

                    fm_obj = FieldMapping(
                        source_field=sf_name,
                        source_fields=sf_list,
                        target_field=tf_name,
                        transform_sql=t_sql,
                        mapping_kind=mapping_kind,  # type: ignore[arg-type]
                        constant_value=f_item.get("constant_value"),
                        picklist_map=dict(f_item.get("picklist_map") or {}),
                        picklist_default=f_item.get("picklist_default"),
                        split_delimiter=str(f_item.get("split_delimiter") or " "),
                        split_index=int(f_item.get("split_index") or 1),
                        default_if_empty=f_item.get("default_if_empty"),
                    )
                    prop_obj = FieldMappingProposal(
                        source_field=sf_name,
                        target_field=tf_name,
                        confidence=conf,
                        rationale=str(f_item.get("rationale") or ""),
                        needs_review=needs_review,
                        transform_sql=t_sql,
                        picklist_maps=picklists,
                    )
                except Exception as exc:
                    logger.warning(
                        "Dropping malformed LLM field proposal for %s -> %s: %s",
                        src_name,
                        tgt_name,
                        exc,
                    )
                    continue
                used_tgt.add(tf_name)
                fms.append(fm_obj)
                proposals.append(prop_obj)

            used_src: set[str] = {
                s
                for fm in fms
                for s in fm.effective_source_fields()
            }
            for bf in _deterministic_backfill_fields(
                src_ent,
                tgt_ent,
                used_sources=used_src,
                used_targets=used_tgt,
                allowed_fk_pairs=allowed_fk_by_pair.get((src_name, tgt_name)),
                paired_targets_by_source=paired_targets_by_source,
                sample_rows=redacted_samples.get(src_name, []),
            ):
                conf = float(bf["confidence"])
                needs_review = conf < self.confidence_threshold
                if needs_review:
                    any_review_needed = True
                fms.append(
                    FieldMapping(
                        source_field=str(bf["source_field"]),
                        target_field=str(bf["target_field"]),
                        mapping_kind="direct",
                    )
                )
                proposals.append(
                    FieldMappingProposal(
                        source_field=str(bf["source_field"]),
                        target_field=str(bf["target_field"]),
                        confidence=conf,
                        rationale=str(bf["rationale"]),
                        needs_review=needs_review,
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
                    exact_scope_fields=inferred_identity["exact_scope_fields"],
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

        is_ai_retry_capable = bool(
            hasattr(self.llm, "is_ai_enabled")
            and callable(self.llm.is_ai_enabled)
            and self.llm.is_ai_enabled()
        )
        max_attempts = 2 if is_ai_retry_capable else 1
        feedback: str | None = None
        last_err: Exception | None = None

        for attempt in range(max_attempts):
            try:
                if is_ai_retry_capable:
                    proposal = await self.llm.propose_repair_rule(  # type: ignore[call-arg]
                        entity_schema=entity_schema,
                        error_signature=error_signature,
                        redacted_samples=scrubbed,
                        repair_feedback=feedback,
                    )
                else:
                    proposal = await self.llm.propose_repair_rule(
                        entity_schema=entity_schema,
                        error_signature=error_signature,
                        redacted_samples=scrubbed,
                    )
                if proposal is None:
                    return None
                if not isinstance(proposal, dict):
                    raise ValueError("Repair rule response was not a JSON object")
                target_field = str(proposal.get("target_field") or "").strip()
                repair_sql = str(proposal.get("repair_sql") or "").strip()
                if not target_field or not repair_sql:
                    raise ValueError(
                        "Repair response must include non-empty target_field and repair_sql"
                    )
                fld = entity_schema.get_field(target_field)
                if fld is None:
                    raise ValueError(
                        f"Repair target_field {target_field!r} not in {entity_schema.name!r}"
                    )
                if fld.is_primary_key:
                    raise ValueError(
                        f"Cannot repair PK column {target_field!r} on {entity_schema.name!r}"
                    )
                validate_safe_scalar_sql(repair_sql)
                validate_entity_scalar_sql([repair_sql], entity_schema)
                return {
                    **proposal,
                    "target_field": target_field,
                    "repair_sql": repair_sql,
                    "confidence": normalize_confidence(proposal.get("confidence"), default=0.85),
                    "rationale": (
                        "" if proposal.get("rationale") is None else str(proposal.get("rationale"))
                    ),
                }
            except (ValueError, TypeError, KeyError) as exc:
                last_err = exc
                feedback = str(exc)
                if attempt + 1 < max_attempts:
                    continue
                raise ValueError(
                    f"AI repair synthesis failed after retry: {last_err}"
                ) from exc

        raise ValueError(f"AI repair synthesis failed: {last_err}")
