"""Metadata-only Quarantine Self-Healer: redacts, clusters errors, synthesizes DuckDB repairs."""

from __future__ import annotations

import json
import re
from difflib import SequenceMatcher
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator

from gtadx.connectors.base import ProtocolConnector
from gtadx.engine.bulk_resilience import BulkDispatcher
from gtadx.engine.financial import canonicalize, validate_repair
from gtadx.engine.repair import RepairContext, transform_repair
from gtadx.engine.state import StateStore
from gtadx.hitl.gates import GateName, compute_artifact_hash
from gtadx.hitl.ledger import HITLLedger
from gtadx.schema.ai_mapper import AIMetadataCompiler, validate_safe_scalar_sql
from gtadx.schema.ir import MappingSpec, SchemaCatalog, normalize_confidence
from gtadx.security.redactor import redact_dict, redact_text

_EMAIL_RE = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}")
_SINGLE_QUOTED_RE = re.compile(r"'[^']*'")
_DIGITS_RE = re.compile(r"\b\d+\b")
_SA_NOISE_RE = re.compile(
    r"\s*(?:\[(?:SQL|parameters):.*?\]|\(Background on this error at:.*?\))\s*",
    re.DOTALL | re.IGNORECASE,
)
_SA_EXC_PREFIX_RE = re.compile(r"^\([a-z0-9_.]+\)\s*", re.IGNORECASE)
_UUID_RE = re.compile(
    r"\b[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\b", re.IGNORECASE
)
_SF_ID_RE = re.compile(r"\b(?:00|01|a0)[a-zA-Z0-9]{13,16}\b")

ErrorCategory = Literal["data_validation", "system_protocol"]

_SYSTEM_PROTOCOL_TOKENS: tuple[str, ...] = (
    "financial protocol refusal",
    "idempotency_not_supported",
    "insufficient_access",
    "insufficient access",
    "storage_limit_exceeded",
    "request_limit_exceeded",
    "api_disabled_for_org",
    "invalid_session_id",
    "invalid_grant",
    "permission denied",
    "forbidden",
    "unauthorized",
    "http 401",
    "http 403",
    "http 413",
    "http 415",
    "http 429",
    "http 500",
    "http 502",
    "http 503",
    "http 504",
)


def classify_quarantine_error(error_message: str | None) -> ErrorCategory:
    """Distinguish record-level data validation errors from protocol/auth/permission errors."""
    if not error_message:
        return "data_validation"
    low = str(error_message).lower()
    if "idempotency" in low and any(
        tok in low for tok in ("not_supported", "not supported", "unsupported", "header", "invalid")
    ):
        return "system_protocol"
    if any(tok in low for tok in _SYSTEM_PROTOCOL_TOKENS):
        return "system_protocol"
    return "data_validation"


def humanize_quarantine_error(error_message: str | None) -> str:
    """Translate raw DB/API validation exceptions into concise plain-English messages."""
    if not error_message:
        return "Destination validation rule paused this record."
    raw = str(error_message)
    low = raw.lower()

    if "idempotency" in low and any(
        tok in low for tok in ("not_supported", "not supported", "unsupported", "header")
    ):
        return (
            "Destination rejected the request because it does not support "
            "the Idempotency-Key header."
        )
    if any(
        tok in low
        for tok in (
            "insufficient_access",
            "insufficient access",
            "permission denied",
            "forbidden",
            "http 403",
        )
    ):
        return "Destination account lacks permission to create or update this record."
    if "storage_limit_exceeded" in low:
        return "Destination storage limit reached."
    if "request_limit_exceeded" in low or "http 429" in low:
        return "Destination API rate limit reached; retry shortly."
    if "invalid_session_id" in low or "unauthorized" in low or "http 401" in low:
        return "Destination sign-in session expired; reconnect and retry."

    neg_num_match = re.search(r"(-\d+(?:\.\d+)?)", raw)
    neg_val = neg_num_match.group(1) if neg_num_match else None

    if "check constraint failed" in low:
        col_match = re.search(
            r"check constraint failed:\s*([a-zA-Z0-9_\" ]+?)(?:\s*(?:>=|>|<=|<|=|!=|is|in)|\[|$)",
            raw,
            re.IGNORECASE,
        )
        col_raw = col_match.group(1).replace('"', "").strip() if col_match else ""
        label = col_raw.replace("_", " ").capitalize() if col_raw else "Record value"
        if ">=" in raw and "0" in raw:
            val_part = f" ({neg_val})" if neg_val else ""
            return f"{label} value{val_part} violates destination rule (must be 0 or higher)"
        return f"{label} fails a destination validation rule"

    if "not null constraint" in low or "required_field_missing" in low or "cannot be null" in low:
        col_match = re.search(
            r"(?:not null constraint failed:|cannot be null:|"
            r"missing required field:?)\s*([^\s\[]+)",
            raw,
            re.IGNORECASE,
        )
        col_name = col_match.group(1).split(".")[-1] if col_match else "required field"
        return f"Missing required value for {col_name.replace('_', ' ')}."

    if any(k in low for k in ("too long", "max length", "maximum length", "right_truncation")):
        return "Text exceeds the destination column character limit."

    if any(k in low for k in ("picklist", "restricted", "invalid choice", "enum")):
        return "Value is not in the destination list of allowed choices."

    if any(k in low for k in ("invalid input syntax for type", "could not convert")) and any(
        k in low for k in ("numeric", "integer", "float", "decimal")
    ):
        return "Numeric column received currency symbols or extra text formatting."

    if "unique constraint failed" in low:
        return "A record with this unique identifier already exists in the destination."

    cleaned = _SA_NOISE_RE.sub(" ", raw)
    cleaned = _SA_EXC_PREFIX_RE.sub("", cleaned).strip()
    cleaned = re.sub(r"\s+", " ", cleaned)
    return redact_text(cleaned) or "Destination validation rule paused this record."


def humanize_repair_summary(target_field: str, repair_sql: str, raw_rationale: str = "") -> str:
    """Translate a DuckDB scalar repair expression into plain English for Step 4 UI."""
    field_label = target_field.replace("_", " ")
    upper_sql = repair_sql.upper()
    if upper_sql.startswith("ABS("):
        return f"Convert negative {field_label} values to positive numbers"
    if upper_sql.startswith("CASE WHEN") and " THEN '" in upper_sql:
        m = re.search(r"=\s*'([^']*)'.*?THEN\s*'([^']*)'", repair_sql, re.IGNORECASE)
        if m:
            return f"Map '{m.group(1)}' to '{m.group(2)}' on {field_label}"
    if upper_sql.startswith("SUBSTR(") or upper_sql.startswith("LEFT("):
        return f"Shorten {field_label} to fit the destination character limit"
    if "REGEXP_REPLACE" in upper_sql and "[^0-9.-]" in repair_sql:
        return f"Remove currency symbols and formatting from {field_label}"
    if upper_sql.startswith("CAST(NULL AS"):
        return f"Clear invalid {field_label} values before retrying"
    if upper_sql.startswith("COALESCE("):
        return f"Fill missing required values on {field_label}"
    if "UPPER(" in upper_sql and "TRIM(" in upper_sql:
        return f"Standardize {field_label} spacing and capitalization"
    if "REGEXP_REPLACE" in upper_sql:
        return f"Remove disallowed keywords from {field_label}"
    return raw_rationale or f"Automatically clean {field_label} values before retrying"


def normalize_error_signature(error_message: str | None) -> str:
    """Scrub PII/IDs from target error messages while preserving JSON error details."""
    if not error_message:
        return "UNKNOWN_ERROR"
    msg = error_message
    list_start = msg.find("[{")
    obj_start = msg.find("{")
    if list_start != -1 and (obj_start == -1 or list_start < obj_start):
        try:
            parsed_list = json.loads(msg[list_start:])
            if isinstance(parsed_list, list) and parsed_list and isinstance(parsed_list[0], dict):
                first = parsed_list[0]
                code = first.get("errorCode") or ""
                detail = first.get("message") or first.get("detail") or first.get("error") or ""
                fields = first.get("fields")
                if isinstance(fields, list) and fields:
                    field_part = f" [{','.join(str(f) for f in fields)}]"
                else:
                    field_part = ""
                if code or detail:
                    msg = f"{msg[:list_start].strip()} {code}{field_part} {detail}".strip()
        except json.JSONDecodeError:
            pass
    elif obj_start != -1:
        try:
            parsed = json.loads(msg[obj_start:])
            if isinstance(parsed, dict):
                code = parsed.get("errorCode") or parsed.get("code") or ""
                detail = parsed.get("detail") or parsed.get("message") or parsed.get("error") or ""
                if code or detail:
                    msg = f"{msg[:obj_start].strip()} {code} {detail}".strip()
        except json.JSONDecodeError:
            pass
    cleaned = redact_text(msg)
    cleaned = _EMAIL_RE.sub("<EMAIL>", cleaned)
    cleaned = _UUID_RE.sub("<UUID>", cleaned)
    cleaned = _SF_ID_RE.sub("<ID>", cleaned)
    cleaned = _SINGLE_QUOTED_RE.sub("'<VAL>'", cleaned)
    cleaned = _DIGITS_RE.sub("<NUM>", cleaned)
    return re.sub(r"\s+", " ", cleaned).strip()


class SelfHealProposal(BaseModel):
    """Proposed deterministic DuckDB repair rule for a grouped error signature."""

    model_config = ConfigDict(extra="ignore")

    source_entity: str
    target_entity: str
    error_signature: str
    affected_source_ids: list[str]
    output_digests: dict[str, str] = Field(default_factory=dict)
    target_field: str
    repair_sql: str
    confidence: float = Field(default=0.85, ge=0.0, le=1.0)
    rationale: str = ""
    human_summary: str = ""
    human_fix_summary: str = ""

    @field_validator("confidence", mode="before")
    @classmethod
    def _coerce_confidence(cls, value: Any) -> float:
        return normalize_confidence(value, default=0.85)

    @field_validator("rationale", mode="before")
    @classmethod
    def _coerce_rationale(cls, value: Any) -> str:
        return "" if value is None else str(value)


class SelfHealPlan(BaseModel):
    """Gate 4 artifact locking all proposed quarantine repairs by SHA-256 hash."""

    model_config = ConfigDict(extra="ignore")

    run_id: str
    proposals: list[SelfHealProposal] = Field(default_factory=list)
    unrepairable_reasons: list[str] = Field(default_factory=list)
    context_digest: str = ""
    artifact_hash: str = ""


def _extract_field_hint(raw_err: str) -> str | None:
    m_bracket = re.search(r"\[([A-Za-z0-9_]+)\]", raw_err)
    if m_bracket:
        return m_bracket.group(1)
    m_colon = re.search(
        r"(?:not null constraint failed:|missing required field:?)\s*([^\s\[]+)",
        raw_err,
        re.IGNORECASE,
    )
    if m_colon:
        return m_colon.group(1).split(".")[-1].strip("\"'")
    return None


def _synthesize_deterministic_repair(
    *,
    tgt_schema: Any,
    sig: str,
    recs: list[dict[str, Any]],
) -> dict[str, Any] | None:
    """Synthesize guaranteed-valid DuckDB SQL fixes for standard deterministic errors."""
    raw_err = str(recs[0].get("error_message") or sig)
    low = f"{raw_err} {sig}".lower()
    sample = dict(recs[0].get("payload") or {}) if recs else {}
    hint_name = _extract_field_hint(raw_err) or _extract_field_hint(sig)
    hint_field = None
    if hint_name:
        hint_field = tgt_schema.get_field(hint_name) or next(
            (f for f in tgt_schema.fields if f.name.lower() == hint_name.lower()),
            None,
        )

    # 1. STRING_TOO_LONG -> LEFT(CAST("col" AS VARCHAR), N)
    if any(
        tok in low
        for tok in (
            "string_too_long",
            "max length",
            "maximum length",
            "too long",
            "right_truncation",
        )
    ):
        len_m = re.search(
            r"(?:max(?:imum)?\s*length[=:\s]+|limit\s*(?:of\s*)?)(\d+)", raw_err, re.IGNORECASE
        )
        target_fld = hint_field
        if target_fld is None:
            cand_len = int(len_m.group(1)) if len_m else None
            target_fld = next(
                (
                    f
                    for f in tgt_schema.fields
                    if f.name in sample
                    and sample[f.name] is not None
                    and (
                        (f.max_length is not None and len(str(sample[f.name])) > f.max_length)
                        or (cand_len is not None and len(str(sample[f.name])) > cand_len)
                    )
                ),
                None,
            )
        if target_fld is not None:
            limit_n = (
                target_fld.max_length
                if target_fld.max_length and target_fld.max_length > 0
                else (int(len_m.group(1)) if len_m else 255)
            )
            q_col = target_fld.name.replace('"', '""')
            return {
                "target_field": target_fld.name,
                "repair_sql": f'LEFT(CAST("{q_col}" AS VARCHAR), {int(limit_n)})',
                "confidence": 0.96,
                "rationale": f"Trim {target_fld.name} to {int(limit_n)} characters",
            }

    # 2. REQUIRED_FIELD_MISSING -> COALESCE(NULLIF(TRIM(...), ''), 'Unknown')
    if any(
        tok in low
        for tok in (
            "required_field_missing",
            "required fields are missing",
            "not null constraint",
            "cannot be null",
        )
    ):
        target_fld = hint_field
        if target_fld is None:
            target_fld = next(
                (
                    f
                    for f in tgt_schema.fields
                    if not f.nullable
                    and f.writable
                    and not f.read_only
                    and (sample.get(f.name) is None or str(sample.get(f.name)).strip() == "")
                ),
                None,
            )
        if target_fld is not None and target_fld.field_type.value == "string":
            q_col = target_fld.name.replace('"', '""')
            return {
                "target_field": target_fld.name,
                "repair_sql": (
                    f"COALESCE(NULLIF(TRIM(CAST(\"{q_col}\" AS VARCHAR)), ''), 'Unknown')"
                ),
                "confidence": 0.92,
                "rationale": f"Fill missing required values on {target_fld.name} with 'Unknown'",
            }

    # 3. INVALID_EMAIL_ADDRESS -> CAST(NULL AS VARCHAR) when nullable
    if any(tok in low for tok in ("invalid_email", "invalid email")):
        target_fld = hint_field
        if target_fld is None:
            target_fld = next(
                (
                    f
                    for f in tgt_schema.fields
                    if f.name in sample
                    and (f.semantic_hint == "email" or "email" in f.name.lower())
                ),
                None,
            )
        if target_fld is not None and target_fld.nullable:
            return {
                "target_field": target_fld.name,
                "repair_sql": "CAST(NULL AS VARCHAR)",
                "confidence": 0.92,
                "rationale": f"Clear invalid email value on nullable field {target_fld.name}",
            }

    # 4. NUMBER_OUTSIDE_VALID_RANGE / xsd:double parse errors -> CAST(NULL AS DOUBLE) when nullable
    if any(
        tok in low
        for tok in (
            "number_outside_valid_range",
            "xsd:double",
            "invalid_number",
            "invalid input syntax for type",
            "could not convert",
        )
    ):
        target_fld = hint_field
        if target_fld is None:
            target_fld = next(
                (
                    f
                    for f in tgt_schema.fields
                    if f.name in sample
                    and f.field_type.value in {"int64", "float64"}
                    and sample[f.name] is not None
                ),
                None,
            )
        if target_fld is not None and target_fld.nullable:
            return {
                "target_field": target_fld.name,
                "repair_sql": "CAST(NULL AS DOUBLE)",
                "confidence": 0.90,
                "rationale": f"Clear invalid or overflowing numeric value on {target_fld.name}",
            }

    # 5. INVALID_OR_NULL_FOR_RESTRICTED_PICKLIST -> best picklist option or NULL if nullable
    if any(
        tok in low for tok in ("restricted_picklist", "invalid_or_null_for_restricted_picklist")
    ):
        target_fld = hint_field
        if target_fld is None:
            target_fld = next(
                (
                    f
                    for f in tgt_schema.fields
                    if f.name in sample
                    and (f.restricted_picklist or f.picklist_values)
                    and sample[f.name] is not None
                ),
                None,
            )
        if target_fld is not None:
            raw_val = str(sample.get(target_fld.name) or "").strip()
            q_col = target_fld.name.replace('"', '""')
            if raw_val and target_fld.picklist_values:
                best = max(
                    target_fld.picklist_values,
                    key=lambda opt: SequenceMatcher(None, raw_val.lower(), opt.lower()).ratio(),
                )
                ratio = SequenceMatcher(None, raw_val.lower(), best.lower()).ratio()
                if ratio >= 0.65:
                    esc_src = raw_val.replace("'", "''")
                    esc_dst = best.replace("'", "''")
                    return {
                        "target_field": target_fld.name,
                        "repair_sql": (
                            f"CASE WHEN TRIM(CAST(\"{q_col}\" AS VARCHAR)) = '{esc_src}' "
                            f"THEN '{esc_dst}' ELSE NULL END"
                        ),
                        "confidence": round(ratio, 3),
                        "rationale": f"Map {raw_val!r} to allowed picklist choice {best!r}",
                    }
            if target_fld.nullable:
                return {
                    "target_field": target_fld.name,
                    "repair_sql": "CAST(NULL AS VARCHAR)",
                    "confidence": 0.88,
                    "rationale": f"Clear disallowed picklist value on {target_fld.name}",
                }

    return None


class QuarantineSelfHealer:
    """Clusters QUARANTINED rows by error signature, synthesizes SQL fixes, and replays once."""

    def __init__(
        self,
        compiler: AIMetadataCompiler | None = None,
        dispatcher: BulkDispatcher | None = None,
    ) -> None:
        self.compiler = compiler or AIMetadataCompiler()
        self.dispatcher = dispatcher or BulkDispatcher()

    async def propose_repairs(
        self,
        *,
        run_id: str,
        target_catalog: SchemaCatalog,
        mapping: MappingSpec,
        state_store: StateStore,
        ledger: HITLLedger,
    ) -> SelfHealPlan:
        """Group eligible quarantined rows (heal_attempt == 0) and synthesize repair SQL."""
        if state_store.has_repairs(run_id):
            if state_store.pending_sources(run_id):
                raise PermissionError("Revalidate source evidence before Gate 4 recovery.")
            artifact = ledger.get_gate_artifact(run_id, GateName.QUARANTINE_RESOLUTION)
            if not artifact:
                raise PermissionError("Restore the approved Gate 4 plan.")
            return SelfHealPlan.model_validate(artifact["payload"])
        context = RepairContext(run_id, state_store, ledger, mapping, target_catalog)
        quarantined = [
            r for r in state_store.list_quarantined_records(run_id) if int(r["heal_attempt"]) < 1
        ]
        groups: dict[tuple[str, str], list[dict[str, Any]]] = {}
        for rec in quarantined:
            mapped = mapping.by_source(rec["entity"])
            if mapped and rec["source_id"] in context.excluded[rec["entity"]]:
                continue
            raw_err = rec.get("error_message")
            if classify_quarantine_error(raw_err) == "system_protocol":
                continue
            sig = normalize_error_signature(raw_err)
            groups.setdefault((rec["entity"], sig), []).append(rec)

        proposals: list[SelfHealProposal] = []
        unrepairable_reasons: list[str] = []
        repair_cache: dict[tuple[str, str], dict[str, Any] | None] = {}
        for (src_entity, sig), recs in groups.items():
            emap = mapping.by_source(src_entity)
            if emap is None:
                continue
            tgt_schema = target_catalog.entities.get(emap.target_entity)
            if tgt_schema is None:
                continue
            cache_key = (src_entity, sig)
            if cache_key in repair_cache:
                raw_fix = repair_cache[cache_key]
            else:
                raw_fix = _synthesize_deterministic_repair(
                    tgt_schema=tgt_schema, sig=sig, recs=recs
                )
                if raw_fix is None:
                    samples = [] if emap.financial_controls else [
                        redact_dict(r["payload"]) for r in recs[:3]
                    ]
                    try:
                        raw_fix = await self.compiler.propose_repair_rule(
                            entity_schema=tgt_schema,
                            error_signature=sig,
                            redacted_samples=samples,
                        )
                    except Exception as exc:
                        unrepairable_reasons.append(
                            f"{emap.target_entity} ({sig}): {redact_text(str(exc))}"
                        )
                        repair_cache[cache_key] = None
                        continue
                repair_cache[cache_key] = raw_fix
            if raw_fix is None:
                unrepairable_reasons.append(f"{emap.target_entity}: no automatic fix for {sig}")
                continue
            target_field = str(raw_fix["target_field"])
            repair_sql = str(raw_fix["repair_sql"])
            if tgt_schema.get_field(target_field) is None:
                unrepairable_reasons.append(
                    f"{emap.target_entity}: unknown target field {target_field!r}"
                )
                continue
            try:
                validate_safe_scalar_sql(repair_sql)
            except ValueError as exc:
                unrepairable_reasons.append(f"{emap.target_entity}.{target_field}: {exc}")
                continue
            proposal = SelfHealProposal(
                source_entity=src_entity,
                target_entity=emap.target_entity,
                error_signature=sig,
                affected_source_ids=[str(r["source_id"]) for r in recs],
                target_field=target_field,
                repair_sql=repair_sql,
                confidence=normalize_confidence(raw_fix.get("confidence"), default=0.85),
                rationale=str(raw_fix.get("rationale") or ""),
                human_summary=humanize_quarantine_error(
                    str(recs[0].get("error_message") or "")
                ),
                human_fix_summary=humanize_repair_summary(
                    target_field, repair_sql, str(raw_fix.get("rationale") or "")
                ),
            )
            preview = [{**r["payload"], "__source_id": str(r["source_id"])} for r in recs]
            try:
                if target_field in emap.financial_fields:
                    validate_repair(repair_sql)
                transform_repair(proposal, preview)
                if emap.financial_controls and not all(
                    canonicalize(dict(row), emap, tgt_schema) for row in preview
                ):
                    raise ValueError("Invalid financial replacement")
            except Exception:
                unrepairable_reasons.append(
                    f"{emap.target_entity}.{target_field}: verify scalar repair expression"
                )
                continue
            proposal.output_digests = {
                row["__source_id"]: compute_artifact_hash(row) for row in preview
            }

            proposals.append(proposal)

        plan = SelfHealPlan(
            run_id=run_id,
            proposals=proposals,
            context_digest=context.digest,
            unrepairable_reasons=unrepairable_reasons,
        )
        artifact_hash = compute_artifact_hash(plan)
        plan.artifact_hash = artifact_hash
        ledger.save_gate_artifact(
            run_id=run_id,
            gate=GateName.QUARANTINE_RESOLUTION,
            artifact_hash=artifact_hash,
            artifact_payload=plan.model_dump(mode="json"),
        )
        return plan

    async def apply_repairs(
        self,
        *,
        run_id: str,
        target: ProtocolConnector,
        target_catalog: SchemaCatalog,
        mapping: MappingSpec,
        state_store: StateStore,
        ledger: HITLLedger,
        auto_approve: bool = False,
    ) -> dict[str, int]:
        """Apply approved DuckDB scalar repair rules and replay once (max 1 attempt/row)."""
        if state_store.dispatching_count(run_id) or state_store.incomplete_patches(run_id):
            raise PermissionError("Unsettled writes require review against destination history.")
        try:
            artifact = ledger.get_gate_artifact(run_id, GateName.QUARANTINE_RESOLUTION)
        except ValueError:
            raise PermissionError("Invalid Gate 4 artifact.") from None
        if artifact is None:
            raise KeyError(f"No pending self-heal artifact for run={run_id!r}")
        try:
            plan = SelfHealPlan.model_validate(artifact["payload"])
        except ValueError:
            raise PermissionError("Review invalid Gate 4 plan.") from None
        if not plan.context_digest:
            # Historical plans have no input binding and cannot authorize any new writes.
            return {
                "repaired_succeeded": 0,
                "still_quarantined": state_store.count_record_statuses(run_id).get(
                    "QUARANTINED", 0,
                ),
            }
        context = RepairContext(run_id, state_store, ledger, mapping, target_catalog)
        return await context.execute(plan, artifact, auto_approve, target, self.dispatcher)
