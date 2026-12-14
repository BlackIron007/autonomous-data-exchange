"""Metadata-only Quarantine Self-Healer: redacts, clusters errors, synthesizes DuckDB repairs."""

from __future__ import annotations

import json
import re
from typing import Any, Literal

import pyarrow as pa
from pydantic import BaseModel, ConfigDict, Field, field_validator

from gtadx.connectors.base import ProtocolConnector
from gtadx.engine.bulk_resilience import BulkDispatcher
from gtadx.engine.duckdb_config import open_duckdb
from gtadx.engine.planner import CycleBreakingPlanner
from gtadx.engine.state import RecordStatus, StateStore, WALAction
from gtadx.hitl.gates import GateDecisionType, GateName, compute_artifact_hash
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
    if upper_sql.startswith("SUBSTR("):
        return f"Shorten {field_label} to fit the destination character limit"
    if "REGEXP_REPLACE" in upper_sql and "[^0-9.-]" in repair_sql:
        return f"Remove currency symbols and formatting from {field_label}"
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
    artifact_hash: str = ""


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
        quarantined = [
            r for r in state_store.list_quarantined_records(run_id) if int(r["heal_attempt"]) < 1
        ]
        groups: dict[tuple[str, str], list[dict[str, Any]]] = {}
        for rec in quarantined:
            raw_err = rec.get("error_message")
            if classify_quarantine_error(raw_err) == "system_protocol":
                continue
            sig = normalize_error_signature(raw_err)
            groups.setdefault((rec["entity"], sig), []).append(rec)

        proposals: list[SelfHealProposal] = []
        repair_cache: dict[tuple[str, str], dict[str, Any] | None] = {}
        for (src_entity, sig), recs in groups.items():
            emap = mapping.by_source(src_entity)
            if emap is None:
                continue
            tgt_schema = target_catalog.entities.get(emap.target_entity)
            if tgt_schema is None:
                continue
            cache_key = (emap.target_entity, sig)
            if cache_key in repair_cache:
                raw_fix = repair_cache[cache_key]
            else:
                samples = [redact_dict(r["payload"]) for r in recs[:3]]
                raw_fix = await self.compiler.propose_repair_rule(
                    entity_schema=tgt_schema,
                    error_signature=sig,
                    redacted_samples=samples,
                )
                repair_cache[cache_key] = raw_fix
            if raw_fix is None:
                continue
            target_field = str(raw_fix["target_field"])
            repair_sql = str(raw_fix["repair_sql"])
            if tgt_schema.get_field(target_field) is None:
                continue
            validate_safe_scalar_sql(repair_sql)
            proposals.append(
                SelfHealProposal(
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
            )

        plan = SelfHealPlan(run_id=run_id, proposals=proposals)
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
        artifact = ledger.get_gate_artifact(run_id, GateName.QUARANTINE_RESOLUTION)
        if artifact is None:
            raise KeyError(f"No pending self-heal artifact for run={run_id!r}")
        plan = SelfHealPlan.model_validate(artifact["payload"])
        expected_hash = artifact["artifact_hash"]

        approval = ledger.has_valid_approval(
            run_id=run_id,
            gate=GateName.QUARANTINE_RESOLUTION,
            expected_hash=expected_hash,
        )
        if approval is None:
            if not auto_approve:
                raise PermissionError(
                    f"Gate {GateName.QUARANTINE_RESOLUTION.value} requires HITL approval"
                )
            ledger.record_decision(
                run_id=run_id,
                gate=GateName.QUARANTINE_RESOLUTION,
                decision=GateDecisionType.APPROVED,
                approver="auto-approve-policy",
                artifact_hash=expected_hash,
                notes="Self-heal approved via --auto-approve policy",
            )

        q_rows = {
            (r["entity"], str(r["source_id"])): r
            for r in state_store.list_quarantined_records(run_id)
        }
        repaired_ok = 0
        still_quarantined = 0

        for prop in plan.proposals:
            tgt_schema = target_catalog.entities[prop.target_entity]
            rows_to_fix: list[dict[str, Any]] = []
            for sid in prop.affected_source_ids:
                rec = q_rows.get((prop.source_entity, sid))
                if rec is None or int(rec["heal_attempt"]) >= 1:
                    continue
                payload = dict(rec["payload"])
                payload["__source_id"] = sid
                rows_to_fix.append(payload)

            if not rows_to_fix:
                continue

            validate_safe_scalar_sql(prop.repair_sql)
            repaired_tbl = _apply_duckdb_repair_sql(
                rows=rows_to_fix,
                target_field=prop.target_field,
                repair_sql=prop.repair_sql,
            )

            results = await self.dispatcher.dispatch_batch(
                run_id=f"{run_id}-heal",
                connector=target,
                entity=prop.target_entity,
                batch=repaired_tbl,
                mode="insert",
                id_field=tgt_schema.primary_key,
                external_id_field=tgt_schema.external_id_field,
            )
            repaired_lookup = {str(r["__source_id"]): r for r in repaired_tbl.to_pylist()}
            for res in results:
                if res.status == "SUCCEEDED" and res.target_id is not None:
                    merged_ids = state_store.get_merged_source_ids(
                        run_id, prop.source_entity, res.source_id
                    )
                    state_store.put_key_mapping(
                        run_id=run_id,
                        source_entity=prop.source_entity,
                        source_ids=merged_ids,
                        golden_source_id=res.source_id,
                        target_entity=prop.target_entity,
                        target_id=res.target_id,
                    )
                    state_store.set_record_state(
                        run_id=run_id,
                        entity=prop.source_entity,
                        source_id=res.source_id,
                        status=RecordStatus.SUCCEEDED,
                        target_id=res.target_id,
                        payload=repaired_lookup.get(res.source_id),
                        heal_attempt=1,
                    )
                    state_store.append_wal(
                        run_id=run_id,
                        action=WALAction.INSERT,
                        target_entity=prop.target_entity,
                        target_id=res.target_id,
                        source_id=res.source_id,
                    )
                    repaired_ok += 1
                else:
                    state_store.set_record_state(
                        run_id=run_id,
                        entity=prop.source_entity,
                        source_id=res.source_id,
                        status=RecordStatus.QUARANTINED,
                        error_message=res.error,
                        payload=repaired_lookup.get(res.source_id),
                        heal_attempt=1,
                    )
                    still_quarantined += 1

        unblocked_ok = 0
        all_states = state_store.list_record_states(run_id)
        blocked_by_entity: dict[str, list[dict[str, Any]]] = {}
        for rec in all_states:
            if rec.get("status") == RecordStatus.BLOCKED_ON_PARENT.value:
                blocked_by_entity.setdefault(str(rec["entity"]), []).append(rec)

        if blocked_by_entity and mapping.entities:
            topo_plan = CycleBreakingPlanner().build_plan(
                target_catalog,
                [em.target_entity for em in mapping.entities],
                supports_atomic_graph=bool(getattr(target, "supports_atomic_graph", False)),
            )
            orig_deferred_by_target: dict[str, dict[str, dict[str, Any]]] = {}
            unblocked_payloads: dict[str, dict[str, dict[str, Any]]] = {}

            for phase in topo_plan.phases:
                if phase.mode in {"insert", "atomic_graph"}:
                    target_ents = (
                        list(phase.cluster_entities)
                        if phase.mode == "atomic_graph"
                        else [phase.entity]
                    )
                    deferred_set = set(phase.deferred_fk_fields)
                    for tgt_ent in target_ents:
                        emap = mapping.by_target(tgt_ent)
                        if emap is None:
                            continue
                        tgt_schema = target_catalog.entities.get(tgt_ent)
                        if tgt_schema is None:
                            continue
                        blocked_recs = blocked_by_entity.get(emap.source_entity, [])
                        if not blocked_recs:
                            continue

                        ready_rows: list[dict[str, Any]] = []
                        for rec in blocked_recs:
                            sid = str(rec["source_id"])
                            raw_payload = rec.get("payload_json")
                            if isinstance(raw_payload, str):
                                row_data = json.loads(raw_payload or "{}")
                            elif isinstance(raw_payload, dict):
                                row_data = dict(raw_payload)
                            else:
                                row_data = {}
                            if not row_data:
                                continue
                            row_data["__source_id"] = sid

                            still_blocked = False
                            for fk in tgt_schema.foreign_keys:
                                if fk.source_field in deferred_set:
                                    continue
                                raw_parent_ref = row_data.get(fk.source_field)
                                if raw_parent_ref is None:
                                    continue
                                parent_map = mapping.by_target(fk.target_entity)
                                if parent_map is None:
                                    continue
                                parent_src_entity = parent_map.source_entity
                                resolved_parent_golden = state_store.resolve_golden_source_id(
                                    run_id, parent_src_entity, str(raw_parent_ref)
                                )
                                parent_status = state_store.get_record_status(
                                    run_id, parent_src_entity, resolved_parent_golden
                                )
                                target_parent_id = state_store.lookup_target_id(
                                    run_id, parent_src_entity, str(raw_parent_ref)
                                )
                                if (
                                    parent_status != RecordStatus.SUCCEEDED
                                    or target_parent_id is None
                                ):
                                    still_blocked = True
                                    break
                                row_data[fk.source_field] = _coerce_fk_value(
                                    target_parent_id, tgt_schema, fk.source_field
                                )

                            if still_blocked:
                                continue
                            if phase.deferred_fk_fields:
                                orig_deferred_by_target.setdefault(tgt_ent, {})[sid] = dict(
                                    row_data
                                )
                            for df in phase.deferred_fk_fields:
                                if df in row_data:
                                    row_data[df] = None
                            ready_rows.append(row_data)

                        if not ready_rows:
                            continue

                        unblock_tbl = pa.Table.from_pylist(ready_rows)
                        write_mode = (
                            "upsert"
                            if tgt_schema.supports_upsert and tgt_schema.external_id_field
                            else "insert"
                        )
                        unblock_results = await self.dispatcher.dispatch_batch(
                            run_id=f"{run_id}-unblock",
                            connector=target,
                            entity=tgt_ent,
                            batch=unblock_tbl,
                            mode=write_mode,
                            id_field=tgt_schema.primary_key,
                            external_id_field=tgt_schema.external_id_field,
                        )
                        replayed_lookup = {str(r["__source_id"]): r for r in ready_rows}
                        for res in unblock_results:
                            replayed_row = replayed_lookup.get(res.source_id)
                            if res.status == "SUCCEEDED" and res.target_id is not None:
                                merged_ids = state_store.get_merged_source_ids(
                                    run_id, emap.source_entity, res.source_id
                                )
                                state_store.put_key_mapping(
                                    run_id=run_id,
                                    source_entity=emap.source_entity,
                                    source_ids=merged_ids,
                                    golden_source_id=res.source_id,
                                    target_entity=tgt_ent,
                                    target_id=res.target_id,
                                )
                                state_store.set_record_state(
                                    run_id=run_id,
                                    entity=emap.source_entity,
                                    source_id=res.source_id,
                                    status=RecordStatus.SUCCEEDED,
                                    target_id=res.target_id,
                                    payload=replayed_row,
                                )
                                if replayed_row is not None:
                                    unblocked_payloads.setdefault(emap.source_entity, {})[
                                        res.source_id
                                    ] = dict(replayed_row)
                                state_store.append_wal(
                                    run_id=run_id,
                                    action=WALAction.INSERT,
                                    target_entity=tgt_ent,
                                    target_id=res.target_id,
                                    source_id=res.source_id,
                                )
                                unblocked_ok += 1
                            else:
                                state_store.set_record_state(
                                    run_id=run_id,
                                    entity=emap.source_entity,
                                    source_id=res.source_id,
                                    status=RecordStatus.QUARANTINED,
                                    error_message=res.error,
                                    payload=replayed_row,
                                    heal_attempt=1,
                                )
                                still_quarantined += 1

                elif phase.mode == "patch":
                    tgt_ent = phase.entity
                    emap = mapping.by_target(tgt_ent)
                    if emap is None:
                        continue
                    tgt_schema = target_catalog.entities.get(tgt_ent)
                    if tgt_schema is None:
                        continue
                    orig_rows = orig_deferred_by_target.get(tgt_ent, {})
                    if not orig_rows:
                        continue

                    patch_rows: list[dict[str, Any]] = []
                    for sid, orig_row in orig_rows.items():
                        if (
                            state_store.get_record_status(run_id, emap.source_entity, sid)
                            != RecordStatus.SUCCEEDED
                        ):
                            continue
                        target_id = state_store.lookup_target_id(run_id, emap.source_entity, sid)
                        if target_id is None:
                            continue
                        patch_payload: dict[str, Any] = {
                            "__source_id": sid,
                            tgt_schema.primary_key: _coerce_fk_value(
                                target_id, tgt_schema, tgt_schema.primary_key
                            ),
                        }
                        has_any_patch = False
                        for df in phase.deferred_fk_fields:
                            raw_ref = orig_row.get(df)
                            if raw_ref is None:
                                continue
                            fk_edge = next(
                                (fk for fk in tgt_schema.foreign_keys if fk.source_field == df),
                                None,
                            )
                            if fk_edge is None:
                                continue
                            ref_map = mapping.by_target(fk_edge.target_entity)
                            if ref_map is None:
                                continue
                            resolved_target_id = state_store.lookup_target_id(
                                run_id, ref_map.source_entity, str(raw_ref)
                            )
                            if resolved_target_id is not None:
                                patch_payload[df] = _coerce_fk_value(
                                    resolved_target_id, tgt_schema, df
                                )
                                has_any_patch = True
                        if has_any_patch:
                            patch_rows.append(patch_payload)

                    if patch_rows:
                        patch_table = pa.Table.from_pylist(patch_rows)
                        patch_results = await self.dispatcher.dispatch_batch(
                            run_id=f"{run_id}-unblock-patch",
                            connector=target,
                            entity=tgt_ent,
                            batch=patch_table,
                            mode="patch",
                            id_field=tgt_schema.primary_key,
                        )
                        patch_lookup = {str(r["__source_id"]): r for r in patch_rows}
                        for res in patch_results:
                            if res.status == "SUCCEEDED" and res.target_id is not None:
                                patched_cols = {
                                    k: v
                                    for k, v in patch_lookup[res.source_id].items()
                                    if k not in {"__source_id", tgt_schema.primary_key}
                                }
                                base_payload = unblocked_payloads.get(
                                    emap.source_entity, {}
                                ).get(res.source_id)
                                updated_payload = (
                                    {**base_payload, **patched_cols}
                                    if base_payload is not None
                                    else None
                                )
                                if updated_payload is not None:
                                    state_store.set_record_state(
                                        run_id=run_id,
                                        entity=emap.source_entity,
                                        source_id=res.source_id,
                                        status=RecordStatus.SUCCEEDED,
                                        target_id=res.target_id,
                                        payload=updated_payload,
                                    )
                                state_store.append_wal(
                                    run_id=run_id,
                                    action=WALAction.PATCH_CYCLE_FK,
                                    target_entity=tgt_ent,
                                    target_id=res.target_id,
                                    source_id=res.source_id,
                                    patch_fields=patched_cols,
                                )

        summary: dict[str, int] = {
            "repaired_succeeded": repaired_ok,
            "still_quarantined": still_quarantined,
        }
        if unblocked_ok > 0:
            summary["unblocked_succeeded"] = unblocked_ok
        return summary


def _coerce_fk_value(raw_val: str, schema: Any, field_name: str) -> Any:
    fld = schema.get_field(field_name)
    if fld is not None and fld.field_type.value == "int64":
        try:
            return int(raw_val)
        except ValueError:
            return raw_val
    return raw_val


def _apply_duckdb_repair_sql(
    *,
    rows: list[dict[str, Any]],
    target_field: str,
    repair_sql: str,
) -> pa.Table:
    tbl = pa.Table.from_pylist(rows)
    other_cols = [f'"{c}"' for c in tbl.column_names if c != target_field]
    select_parts = [*other_cols, f'({repair_sql}) AS "{target_field}"']
    con = open_duckdb(":memory:")
    try:
        con.register("q_rows", tbl)
        return con.sql(f"SELECT {', '.join(select_parts)} FROM q_rows").to_arrow_table()
    finally:
        con.close()
