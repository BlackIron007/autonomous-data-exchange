"""Metadata-only Quarantine Self-Healer: redacts, clusters errors, synthesizes DuckDB repairs."""

from __future__ import annotations

import json
import re
from typing import Any

import duckdb
import pyarrow as pa
from pydantic import BaseModel, Field

from gtadx.connectors.base import ProtocolConnector
from gtadx.engine.bulk_resilience import BulkDispatcher
from gtadx.engine.state import RecordStatus, StateStore, WALAction
from gtadx.hitl.gates import GateDecisionType, GateName, compute_artifact_hash
from gtadx.hitl.ledger import HITLLedger
from gtadx.schema.ai_mapper import AIMetadataCompiler, validate_safe_scalar_sql
from gtadx.schema.ir import MappingSpec, SchemaCatalog
from gtadx.security.redactor import redact_dict, redact_text

_EMAIL_RE = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}")
_SINGLE_QUOTED_RE = re.compile(r"'[^']*'")
_DIGITS_RE = re.compile(r"\b\d+\b")


def normalize_error_signature(error_message: str | None) -> str:
    """Scrub PII/IDs from target error messages while preserving JSON error details."""
    if not error_message:
        return "UNKNOWN_ERROR"
    msg = error_message
    json_start = msg.find("{")
    if json_start != -1:
        try:
            parsed = json.loads(msg[json_start:])
            if isinstance(parsed, dict):
                detail = parsed.get("detail") or parsed.get("message") or parsed.get("error")
                if detail:
                    msg = f"{msg[:json_start].strip()} {detail}".strip()
        except json.JSONDecodeError:
            pass
    cleaned = redact_text(msg)
    cleaned = _EMAIL_RE.sub("<EMAIL>", cleaned)
    cleaned = _SINGLE_QUOTED_RE.sub("'<VAL>'", cleaned)
    cleaned = _DIGITS_RE.sub("<NUM>", cleaned)
    return re.sub(r"\s+", " ", cleaned).strip()


class SelfHealProposal(BaseModel):
    """Proposed deterministic DuckDB repair rule for a grouped error signature."""

    source_entity: str
    target_entity: str
    error_signature: str
    affected_source_ids: list[str]
    target_field: str
    repair_sql: str
    confidence: float = Field(ge=0.0, le=1.0)
    rationale: str


class SelfHealPlan(BaseModel):
    """Gate 4 artifact locking all proposed quarantine repairs by SHA-256 hash."""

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
            sig = normalize_error_signature(rec.get("error_message"))
            groups.setdefault((rec["entity"], sig), []).append(rec)

        proposals: list[SelfHealProposal] = []
        for (src_entity, sig), recs in groups.items():
            emap = mapping.by_source(src_entity)
            if emap is None:
                continue
            tgt_schema = target_catalog.entities.get(emap.target_entity)
            if tgt_schema is None:
                continue
            samples = [redact_dict(r["payload"]) for r in recs[:3]]
            raw_fix = await self.compiler.propose_repair_rule(
                entity_schema=tgt_schema,
                error_signature=sig,
                redacted_samples=samples,
            )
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
                    confidence=float(raw_fix.get("confidence", 0.85)),
                    rationale=str(raw_fix.get("rationale", "")),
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
                    state_store.put_key_mapping(
                        run_id=run_id,
                        source_entity=prop.source_entity,
                        source_ids=[res.source_id],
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

        return {"repaired_succeeded": repaired_ok, "still_quarantined": still_quarantined}


def _apply_duckdb_repair_sql(
    *,
    rows: list[dict[str, Any]],
    target_field: str,
    repair_sql: str,
) -> pa.Table:
    tbl = pa.Table.from_pylist(rows)
    other_cols = [f'"{c}"' for c in tbl.column_names if c != target_field]
    select_parts = [*other_cols, f'({repair_sql}) AS "{target_field}"']
    con = duckdb.connect(":memory:")
    try:
        con.register("q_rows", tbl)
        return con.sql(f"SELECT {', '.join(select_parts)} FROM q_rows").to_arrow_table()
    finally:
        con.close()
