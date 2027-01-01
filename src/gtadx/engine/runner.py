"""Resumable MigrationRunner orchestrating HITL gates, hygiene, cycle-breaking, and WAL."""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import json
import logging
import re
import uuid
from collections.abc import AsyncIterator, Callable, Iterable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import httpx
import pyarrow as pa
from pydantic import BaseModel, Field

from gtadx.config import RuntimeSettings
from gtadx.connectors.base import (
    BatchAtomicFailureError,
    BulkJobFailedError,
    CompensationReceipt,
    CredentialExpiredError,
    LazyDescribingConnector,
    ProtocolConnector,
    WriteDispatchError,
    WriteEvidence,
    WriteOperationResult,
    call_compensate_batch,
    call_inspect_side_effects,
    graph_relationships,
    uncertain_write,
)
from gtadx.connectors.http_resilience import UpstreamNetworkError
from gtadx.connectors.identity import (
    compensation_scope,
    destination_identities,
    live_catalog,
    live_destinations,
)
from gtadx.engine import execution, financial, numeric
from gtadx.engine.bulk_resilience import BulkDispatcher
from gtadx.engine.cycle_patch import execute_patches
from gtadx.engine.duckdb_config import open_duckdb
from gtadx.engine.events import EventBus, RunEvent, RunEventType
from gtadx.engine.field_binding import bind_catalog, bind_mapping
from gtadx.engine.planner import CycleBreakingPlanner, ExecutionPhase, MigrationPlan, WritePhase
from gtadx.engine.reconcile import ParityReconciler, ReconciliationReport
from gtadx.engine.relationships import (
    ParentIndexes,
    alternate_index,
    ambiguous_deferred_fields,
    checked_insert_results,
    homogeneous_batches,
    parent_mapping,
    relationship_bindings,
    resolve_insert,
    source_keys,
)
from gtadx.engine.self_heal import QuarantineSelfHealer, SelfHealPlan
from gtadx.engine.source_identity import (
    ISSUE,
    STAGE_VERSION,
    compile_identities,
    hold_invalid_rows,
    mark_repeated_identities,
)
from gtadx.engine.state import (
    RecordStatus,
    StateStore,
    WALAction,
    WALEntry,
    WriteBatch,
    WriteGroup,
    WriteIntent,
)
from gtadx.engine.transform import (
    DuckDBTransformer,
    _mask_pii_fields,
    pad_missing_source_fields,
    presence_columns,
    validate_field_mapping_sql,
)
from gtadx.hitl.gates import (
    GateDecisionType,
    GateName,
    RunState,
    compute_artifact_hash,
)
from gtadx.hygiene.dedup import (
    GoldenRecordDeduplicator,
    HygieneOutput,
    MergeProposal,
    build_proposal_display_label,
)
from gtadx.hygiene.normalize import (
    cleanse_table,
    format_auto_clean_summary,
    standardize_table_for_mapping,
)
from gtadx.hygiene.readiness import SchemaReadinessValidator
from gtadx.hygiene.rule_compiler import BusinessRuleEngine, BusinessRuleSpec
from gtadx.preflight.blast_radius import BlastRadiusAnalyzer, BlastRadiusReport
from gtadx.preflight.sequence_guard import SequenceGuard
from gtadx.schema.ai_mapper import resolve_dedup_config
from gtadx.schema.arrow_codec import entity_to_arrow_schema, identity_scope, source_presence
from gtadx.schema.ir import (
    EntityMapping,
    EntitySchema,
    MappingSpec,
    SchemaCatalog,
    identity_converter,
)
from gtadx.security.redactor import redact_text
from gtadx.strict_json import SourceEvidenceError, exact_scope


class MigrationResult(BaseModel):
    """Structured outcome returned by MigrationRunner.run() or rollback()."""

    run_id: str
    state: RunState
    paused_gate: GateName | None = None
    paused_artifact_hash: str | None = None
    plan: MigrationPlan | None = None
    merge_proposals: list[MergeProposal] = Field(default_factory=list)
    blast_radius: BlastRadiusReport | None = None
    reconciliation: ReconciliationReport | None = None
    quarantined_count: int = 0
    blocked_count: int = 0
    succeeded_count: int = 0
    compensated_count: int = 0
    total_wal_count: int = 0
    failed_count: int = 0
    error_message: str | None = None
    sequence_gap_warnings: list[str] = Field(default_factory=list)


def _preflight_validate_mappings(source_catalog: SchemaCatalog, mapping: MappingSpec) -> None:
    """Bind-validate every transform_sql and default_if_empty before profiling or writes."""
    for em in mapping.entities:
        src_ent = source_catalog.entities.get(em.source_entity)
        if src_ent is None:
            continue
        for fm in em.field_mappings:
            if (fm.transform_sql and fm.transform_sql.strip()) or (
                fm.default_if_empty is not None and fm.default_if_empty != ""
            ):
                validate_field_mapping_sql(fm, src_ent)


def get_run_stage_db_path(run_id: str, settings: RuntimeSettings | None = None) -> Path:
    """Return canonical per-run disk DuckDB staging path inside configured temp_dir."""
    cfg = settings or RuntimeSettings.from_env()
    safe_id = re.sub(r"[^A-Za-z0-9_.-]+", "_", run_id).strip("._") or "run"
    return cfg.temp_dir / f"run_{safe_id}_stage.duckdb"


async def _gather_or_cancel_all(coros: Iterable[Any]) -> list[Any]:
    """Run coroutines concurrently; cancel & await all siblings before propagating errors."""
    tasks = [asyncio.create_task(c) for c in coros]
    if not tasks:
        return []
    try:
        while True:
            pending_set = [t for t in tasks if not t.done()]
            if not pending_set:
                break
            done, pending = await asyncio.wait(
                pending_set, return_when=asyncio.FIRST_EXCEPTION
            )
            for t in done:
                if not t.cancelled():
                    exc = t.exception()
                    if exc is not None:
                        for p in pending:
                            p.cancel()
                        await asyncio.gather(*tasks, return_exceptions=True)
                        raise exc
        return [t.result() for t in tasks]
    except asyncio.CancelledError:
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        raise


def cleanup_run_stage_db(run_id: str, settings: RuntimeSettings | None = None) -> None:
    """Remove per-run DuckDB staging file and any WAL/temp sidecars safely."""
    db_path = get_run_stage_db_path(run_id, settings=settings)
    for suffix_path in (
        db_path,
        Path(f"{db_path}.wal"),
        Path(f"{db_path}.tmp"),
        db_path.with_suffix(".duckdb.wal"),
    ):
        with contextlib.suppress(OSError):
            suffix_path.unlink(missing_ok=True)


def _cast_null_columns(tbl: pa.Table, schema_hint: EntitySchema | None = None) -> pa.Table:
    """Promote Arrow null-typed columns to concrete types so multi-chunk DuckDB inserts align."""
    has_null_type = any(pa.types.is_null(f.type) for f in tbl.schema)
    if not has_null_type:
        return tbl
    hint_arrow = entity_to_arrow_schema(schema_hint) if schema_hint is not None else None
    new_fields: list[pa.Field] = []
    new_cols: list[pa.Array] = []
    for idx, field in enumerate(tbl.schema):
        col = tbl.column(idx)
        if pa.types.is_null(field.type):
            tgt_type: pa.DataType = pa.string()
            if hint_arrow is not None and field.name in hint_arrow.names:
                tgt_type = hint_arrow.field(field.name).type
            new_fields.append(pa.field(field.name, tgt_type, nullable=True))
            new_cols.append(col.cast(tgt_type))
        else:
            new_fields.append(field)
            new_cols.append(col)
    return pa.Table.from_arrays(new_cols, schema=pa.schema(new_fields))


def _empty_arrow_table_for_schema(src_schema: EntitySchema) -> pa.Table:
    """Build a zero-row typed PyArrow table preserving schema columns (min 1 column)."""
    arrow_schema = entity_to_arrow_schema(src_schema)
    if len(arrow_schema.names) == 0:
        pk_name = src_schema.primary_key or "__row_id"
        arrow_schema = pa.schema([pa.field(pk_name, pa.string(), nullable=True)])
    return pa.Table.from_pylist([], schema=arrow_schema)


def _compute_in_scope_links(
    source_catalog: SchemaCatalog,
    target_catalog: SchemaCatalog,
    mapping: MappingSpec,
) -> list[dict[str, str]]:
    """Compute complete deduplicated FK links across all selected entities in mapping."""
    in_scope_sources = {em.source_entity for em in mapping.entities}

    seen: set[tuple[str, str, str, str]] = set()
    for em in mapping.entities:
        src_ent = source_catalog.entities.get(em.source_entity)
        if src_ent is not None:
            for fk in src_ent.foreign_keys:
                if fk.target_entity in in_scope_sources:
                    seen.add(
                        (
                            em.source_entity,
                            fk.source_field,
                            fk.target_entity,
                            fk.target_field,
                        )
                    )
        tgt_ent = target_catalog.entities.get(em.target_entity)
        if tgt_ent is not None:
            tgt_to_src_field = {
                fm.target_field: fm.source_field for fm in em.field_mappings if fm.source_field
            }
            for fk in tgt_ent.foreign_keys:
                parent_em = parent_mapping(mapping, src_ent, em, fk) if src_ent else None
                if parent_em is None:
                    continue
                parent_src = parent_em.source_entity
                child_field = tgt_to_src_field.get(fk.source_field, fk.source_field)
                p_rev = {
                    fm.target_field: fm.source_field
                    for fm in parent_em.field_mappings
                    if fm.source_field
                }
                parent_fld = p_rev.get(fk.target_field, fk.target_field)
                seen.add((em.source_entity, child_field, parent_src, parent_fld))

    return [
        {
            "child_entity": c_ent,
            "child_field": c_fld,
            "parent_entity": p_ent,
            "parent_field": p_fld,
        }
        for c_ent, c_fld, p_ent, p_fld in sorted(seen)
    ]


def _split_phases_into_waves(phases: list[ExecutionPhase]) -> list[list[ExecutionPhase]]:
    """Group independent insert phases into parallel waves while keeping topological/patch order."""
    waves: list[list[ExecutionPhase]] = []
    cur_wave: list[ExecutionPhase] = []
    cur_wave_entities: set[str] = set()
    completed_insert_entities: set[str] = set()

    for phase in phases:
        if phase.mode != "insert":
            if cur_wave:
                waves.append(cur_wave)
                completed_insert_entities.update(cur_wave_entities)
                cur_wave = []
                cur_wave_entities = set()
            waves.append([phase])
            if phase.mode == "atomic_graph":
                completed_insert_entities.update(phase.cluster_entities)
            continue

        deps = set(phase.depends_on_entities)
        deps_in_cur = bool(deps & cur_wave_entities)
        unmet_deps = not deps.issubset(completed_insert_entities | {phase.entity})
        if ((phase.entity in cur_wave_entities) or deps_in_cur or unmet_deps) and cur_wave:
            waves.append(cur_wave)
            completed_insert_entities.update(cur_wave_entities)
            cur_wave = []
            cur_wave_entities = set()
        cur_wave.append(phase)
        cur_wave_entities.add(phase.entity)

    if cur_wave:
        waves.append(cur_wave)
    return waves


def build_run_failure_detail(exc: Exception) -> dict[str, str]:
    """Classify an execution exception into a user-actionable failure detail payload."""
    if isinstance(exc, CredentialExpiredError):
        return {
            "code": "CREDENTIAL_EXPIRED",
            "title": "Connection credentials expired",
            "plain_english_reason": (
                "Your destination or source sign-in session expired during the transfer."
            ),
            "suggested_fix": "Reconnect your account on Step 1, then click Retry Transfer.",
            "technical_detail": redact_text(str(exc)),
        }
    if isinstance(exc, BulkJobFailedError):
        raw_err = redact_text(exc.error_message or str(exc))
        low = raw_err.lower()
        ent_label = exc.entity or "destination table"
        if "externalid" in low or "external id" in low:
            title = f"Bulk load configuration rejected for {ent_label}"
            reason = (
                "The destination rejected the bulk upload because no External ID field "
                "was valid for updates, or the job parameters were not accepted."
            )
            fix = "Review your field matches in Step 2 or retry as an insert load."
        elif any(tok in low for tok in ("invalidbatch", "unable to find", "field", "column")):
            title = f"Destination rejected columns for {ent_label}"
            reason = f"The destination bulk API rejected the upload: {raw_err}"
            fix = (
                "Open Step 2 Field Matches, unmap any read-only or unknown columns, "
                "then click Retry Transfer."
            )
        else:
            title = f"Bulk job {exc.state.lower()} for {ent_label}"
            reason = f"The destination bulk job could not finish: {raw_err}"
            fix = (
                "Inspect the error details below, adjust Step 2 field matches if needed, "
                "or click Retry Transfer."
            )
        return {
            "code": "BULK_JOB_FAILED",
            "title": title,
            "plain_english_reason": reason,
            "suggested_fix": fix,
            "technical_detail": (
                f"job_id={exc.job_id or 'unknown'} state={exc.state} "
                f"entity={exc.entity or 'unknown'}: {raw_err}"
            ),
        }
    if isinstance(exc, (UpstreamNetworkError, httpx.HTTPError)):
        raw_err = redact_text(str(exc))
        return {
            "code": "UPSTREAM_NETWORK_ERROR",
            "title": "Destination connection interrupted",
            "plain_english_reason": (
                "A network or upstream server error interrupted the transfer."
            ),
            "suggested_fix": (
                "Wait a moment and click Retry Transfer to resume from the last checkpoint."
            ),
            "technical_detail": raw_err,
        }
    raw_err = redact_text(str(exc))
    return {
        "code": "TRANSFER_FAILED",
        "title": "Transfer stopped unexpectedly",
        "plain_english_reason": (
            f"The transfer stopped before completing: {raw_err[:240]}"
            if raw_err
            else "The transfer stopped unexpectedly before completing."
        ),
        "suggested_fix": (
            "Review the details below, adjust your field matches in Step 2 if needed, "
            "or click Retry Transfer."
        ),
        "technical_detail": raw_err,
    }


def redact_proposals_for_ui(
    proposals: list[MergeProposal], financial_sources: frozenset[str] = frozenset(),
) -> list[dict[str, Any]]:
    """Serialize MergeProposals with capped redacted samples and cluster totals."""
    out: list[dict[str, Any]] = []
    for p in proposals:
        d = p.model_dump(mode="json")
        if p.entity in financial_sources:
            # Keep the decision bound to its samples without publishing the
            # discarded rows or a label derived from a protected field.
            d.update(
                sample_digest=compute_artifact_hash(d),
                before_records=None, golden_record=None, blocking_key="",
                display_label=f"Record {p.golden_source_id}",
                reason=f"{p.reason}. Review amounts and currencies at the source.",
            )
        if d.get("before_records"):
            d["before_records"] = [_mask_pii_fields(r) for r in d["before_records"][:5]]
        if d.get("golden_record"):
            d["golden_record"] = _mask_pii_fields(d["golden_record"])
            masked_label = build_proposal_display_label(
                d["golden_record"], [], str(d.get("golden_source_id") or "")
            )
            if masked_label:
                d["display_label"] = masked_label
        if not d.get("display_label"):
            d["display_label"] = str(d.get("golden_source_id") or "")
        if d.get("total_records_in_cluster") is None:
            d["total_records_in_cluster"] = len(d.get("merged_source_ids") or []) or len(
                d.get("before_records") or []
            )
        out.append(d)
    return out


async def _read_all_batches(connector: ProtocolConnector, entity: str) -> pa.Table | None:
    batches: list[pa.Table] = []
    async for batch in connector.read_batches(entity, batch_size=2000):
        if batch.num_rows > 0:
            batches.append(batch)
    if not batches:
        return None
    return pa.concat_tables(batches)


def build_schema_gate_artifact(
    source_catalog: SchemaCatalog,
    target_catalog: SchemaCatalog,
    mapping: MappingSpec,
    plan: MigrationPlan,
) -> dict[str, Any]:
    """Build Gate 1 SCHEMA_APPROVAL payload isolated from Gate 2 rules and merge vetoes."""
    return {
        "source_catalog": source_catalog.model_dump(mode="json"),
        "target_catalog": target_catalog.model_dump(mode="json"),
        "mapping": execution.schema_mapping(mapping),
        "plan": plan.model_dump(mode="json"),
        "in_scope_links": _compute_in_scope_links(source_catalog, target_catalog, mapping),
    }


def build_hygiene_gate_artifact(
    *,
    raw_counts: dict[str, int],
    excluded_by_rule: dict[str, int],
    merged_duplicates: dict[str, int],
    mapping: MappingSpec,
    auto_clean_counts: dict[str, int],
    proposals: list[MergeProposal],
    entity_warnings: list[dict[str, str]] | None = None,
) -> dict[str, Any]:
    """Build Gate 2 HYGIENE_APPROVAL payload identically across runner and live rehash."""
    active_proposal_count = sum(1 for p in proposals if not p.excluded)
    return {
        "raw_counts": raw_counts,
        "excluded_by_rule": excluded_by_rule,
        "merged_duplicates": merged_duplicates,
        "excluded_cluster_ids": sorted(
            {p.cluster_id for p in proposals if p.excluded}
            | {cid for em in mapping.entities for cid in em.excluded_cluster_ids}
            - {cid for em in mapping.entities for cid in em.included_cluster_ids}
        ),
        "auto_clean_counts": auto_clean_counts,
        "auto_clean_summary": format_auto_clean_summary(
            auto_clean_counts, duplicate_groups=active_proposal_count
        ),
        "applied_rules": {
            em.source_entity: em.business_rules for em in mapping.entities if em.business_rules
        },
        "entity_warnings": list(entity_warnings or []),
        "proposals": redact_proposals_for_ui(
            proposals,
            frozenset(em.source_entity for em in mapping.entities if em.financial_controls),
        ),
    }


def profile_clean_table_readiness(
    con: Any,
    *,
    clean_table: str,
    entity_mapping: Any,
    target_schema: EntitySchema,
    target_entities_in_scope: set[str] | None = None,
) -> list[dict[str, Any]]:
    """Run full-dataset DuckDB SQL data-readiness checks via unified SchemaReadinessValidator."""
    return SchemaReadinessValidator.profile_staged_table(
        con,
        clean_table=clean_table,
        entity_mapping=entity_mapping,
        target_schema=target_schema,
        target_entities_in_scope=target_entities_in_scope,
    )


class MigrationRunner:
    """Orchestrates end-to-end relational migrations with resumable HITL gates and WAL."""

    def __init__(
        self,
        state_store: StateStore,
        *,
        dispatcher: BulkDispatcher | None = None,
        event_bus: EventBus | None = None,
        self_healer: QuarantineSelfHealer | None = None,
        on_progress: Callable[[RunEvent], None] | None = None,
    ) -> None:
        self.state = state_store
        self.ledger = state_store.ledger
        self.planner = CycleBreakingPlanner()
        self.deduplicator = GoldenRecordDeduplicator()
        self.transformer = DuckDBTransformer()
        self.blast_analyzer = BlastRadiusAnalyzer()
        self.reconciler = ParityReconciler()
        self.dispatcher = dispatcher or BulkDispatcher()
        self.event_bus = event_bus or EventBus()
        self.self_healer = self_healer or QuarantineSelfHealer(dispatcher=self.dispatcher)
        self._on_progress = on_progress
        self._live_progress: dict[str, dict[str, Any]] = {}
        self._stage_paths: dict[str, Path] = {}
        self._hygiene_cache: dict[str, dict[str, Any]] = {}
        self._readiness_cache: dict[str, list[dict[str, Any]]] = {}
        self._dirty_veto_runs: set[str] = set()
        self._readiness_dirty_runs: set[str] = set()

    def cleanup_stage(self, run_id: str) -> None:
        """Delete the per-run DuckDB staging database for a finished or evicted run."""
        self._stage_paths.pop(run_id, None)
        self._live_progress.pop(run_id, None)
        self._hygiene_cache.pop(run_id, None)
        self._readiness_cache.pop(run_id, None)
        self._dirty_veto_runs.discard(run_id)
        self._readiness_dirty_runs.discard(run_id)
        cleanup_run_stage_db(run_id)

    def close(self) -> None:
        """Clean up any run-scoped DuckDB staging databases tracked by this runner."""
        for run_id in list(self._stage_paths.keys()):
            self.cleanup_stage(run_id)

    def _emit(
        self,
        run_id: str,
        event_type: RunEventType,
        payload: dict[str, Any] | None = None,
    ) -> RunEvent:
        if event_type == RunEventType.PROGRESS_UPDATED:
            event = RunEvent(
                run_id=run_id,
                seq_no=0,
                event_type=RunEventType.PROGRESS_UPDATED,
                payload=dict(payload or {}),
                timestamp_utc=datetime.now(UTC).isoformat(),
            )
            self._live_progress[run_id] = dict(event.payload)
            self.event_bus.publish(event)
            if self._on_progress is not None:
                self._on_progress(event)
            return event
        event = self.state.append_event(run_id=run_id, event_type=event_type, payload=payload)
        self.event_bus.publish(event)
        return event

    def _emit_once(
        self,
        run_id: str,
        event_type: RunEventType,
        payload: dict[str, Any] | None = None,
        *,
        match_keys: tuple[str, ...] = (),
    ) -> RunEvent | None:
        target_payload = payload or {}
        for existing in self.state.list_events(run_id):
            if existing.event_type != event_type:
                continue
            if not match_keys:
                return None
            if all(existing.payload.get(k) == target_payload.get(k) for k in match_keys):
                return None
        return self._emit(run_id, event_type, target_payload)

    def approve_gate(
        self,
        *,
        run_id: str,
        gate: GateName,
        approver: str,
        policy_overrides: dict[str, Any] | None = None,
        notes: str = "",
    ) -> None:
        """Record an explicit operator approval bound to the latest paused artifact hash."""
        artifact = self.ledger.get_gate_artifact(run_id, gate)
        if artifact is None:
            raise KeyError(f"No pending artifact found for run={run_id!r}, gate={gate.value!r}")
        self.ledger.record_decision(
            run_id=run_id,
            gate=gate,
            decision=(
                GateDecisionType.APPROVED_WITH_OVERRIDES
                if policy_overrides
                else GateDecisionType.APPROVED
            ),
            approver=approver,
            artifact_hash=artifact["artifact_hash"],
            policy_overrides=policy_overrides,
            notes=notes,
        )

    def _check_or_auto_approve(
        self,
        *,
        run_id: str,
        gate: GateName,
        paused_state: RunState,
        artifact_payload: dict[str, Any],
        auto_approve: bool,
    ) -> MigrationResult | None:
        """Return a paused MigrationResult if gate lacks valid approval; else None."""
        artifact_hash = compute_artifact_hash(artifact_payload)
        self.ledger.save_gate_artifact(
            run_id=run_id,
            gate=gate,
            artifact_hash=artifact_hash,
            artifact_payload=artifact_payload,
        )
        existing = self.ledger.has_valid_approval(
            run_id=run_id,
            gate=gate,
            expected_hash=artifact_hash,
        )
        if existing is not None:
            return None

        if auto_approve:
            self.ledger.record_decision(
                run_id=run_id,
                gate=gate,
                decision=GateDecisionType.APPROVED,
                approver="auto-approve-policy",
                artifact_hash=artifact_hash,
                notes="Approved automatically via --auto-approve flag",
            )
            return None

        run_info = self.state.get_run_info(run_id)
        self.state.upsert_run(
            run_id=run_id,
            state=paused_state,
            source_name=str(run_info["source_name"]) if run_info else "source",
            target_name=str(run_info["target_name"]) if run_info else "target",
        )
        self._emit_once(
            run_id,
            RunEventType.GATE_PAUSED,
            {
                "state": paused_state.value,
                "gate": gate.value,
                "artifact_hash": artifact_hash,
            },
            match_keys=("gate", "artifact_hash"),
        )
        return MigrationResult(
            run_id=run_id,
            state=paused_state,
            paused_gate=gate,
            paused_artifact_hash=artifact_hash,
        )

    def requires_numeric_recheck(self, run_id: str, mapping: MappingSpec) -> bool:
        """Route settled amount checks before discovery, even for a changed request."""
        with self.state._lock:
            prior = self.state.get_run_info(run_id) or {}
            code = (prior.get("error_detail") or {}).get("code")
            report = self.ledger.get_reconciliation_report(run_id) or {}
            financial_run = self.state.conn.execute(
                "SELECT 1 FROM financial_snapshots WHERE run_id=? LIMIT 1", (run_id,),
            ).fetchone()
            reconciled = (
                report or financial_run or prior.get("state") == RunState.COMPLETED
                or code in ("PARITY_CHECK_FAILED", "EXECUTION_INCOMPLETE")
            )
            if not reconciled and not self.state.conn.execute(
                """SELECT 1 FROM reconciliation_reports WHERE run_id=?
                   UNION ALL SELECT 1 FROM run_events
                   WHERE run_id=? AND event_type='PARITY_VERIFIED'
                   UNION ALL SELECT 1 FROM reconciliation_history WHERE run_id=? LIMIT 1""",
                (run_id, run_id, run_id),
            ).fetchone():
                return False
            try:
                gate = self.ledger.get_gate_artifact(run_id, GateName.SCHEMA_APPROVAL)
                approved = gate["payload"]["mapping"]["entities"] if gate else []
                if (
                    any(em.numeric_reconcile_fields for em in mapping.entities)
                    or any(em.get("numeric_reconcile_fields") for em in approved)
                    or any(numeric.has_sums(e) for e in report.get("entities", []))
                    or report.get("numeric_evidence_version")
                ):
                    return True
                # A held subset can still have a confirmed refusal awaiting retry.
                if (
                    report.get("execution_status") == "HELD"
                    and prior.get("state") == RunState.QUARANTINE_REVIEW
                    and not self.state.execution_gap(run_id)
                ):
                    return False
                return bool(
                    financial_run or any(em.financial_controls for em in mapping.entities)
                    or any(em.get("financial_controls") for em in approved)
                    or any(e.get("financial_checks") for e in report.get("entities", []))
                )
            except (AttributeError, KeyError, TypeError, ValueError):
                # An unreadable policy cannot authorize a repeat dispatch.
                return True

    async def reverify_numeric(
        self, run_id: str, mapping: MappingSpec, target: ProtocolConnector,
    ) -> MigrationResult:
        """Read-only with respect to both endpoints and all approved execution evidence."""
        state = self.state
        counts = state.count_record_statuses(run_id)
        info = state.get_run_info(run_id)
        if not info:
            return MigrationResult(
                run_id=run_id, state=RunState.FAILED,
                error_message="Missing execution history. Review the original run.",
            )
        mapping = mapping.model_copy(deep=True)
        result = MigrationResult(
            run_id=run_id, state=info["state"],
            succeeded_count=counts.get(RecordStatus.SUCCEEDED, 0),
            quarantined_count=counts.get(RecordStatus.QUARANTINED, 0),
            blocked_count=counts.get(RecordStatus.BLOCKED_ON_PARENT, 0),
        )
        with state._lock, state.conn:
            # Freeze approved keys and settlement seals from one local snapshot.
            # End the read transaction before contacting the destination.
            state.conn.execute("BEGIN")
            version = state.data_version()
            retained = numeric.expectations(state, run_id, mapping)
        bound = False
        if retained:
            catalog = retained.catalog.model_copy(deep=True)
            entities = retained.entities
            addresses = retained.addresses
            live = await live_catalog(target, set(addresses))
            selector = getattr(target, "verification_key", None)
            bound = destination_identities(target, live, set(addresses)) == addresses and (
                not selector or all(
                    len(identity.keys) == 1 and identity.keys[0][0] == selector
                    for identity in addresses.values()
                )
            )
            if bound:
                proposals = [MergeProposal.model_validate(p) for p in retained.proposals]
                # A fresh catalog can withdraw readability. It cannot expand the
                # fields or relationships covered by the original approval.
                for name in addresses:
                    readable = {f.name for f in live.entities[name].fields if f.readable}
                    for field in catalog.entities[name].fields:
                        if field.name not in readable:
                            field.readable = False
                report = await self.reconciler.reconcile(
                    retained=retained, persist=False,
                    run_id=run_id, mapping=mapping, target_catalog=catalog, target_connector=target,
                    expected_source_tables={}, state_store=state, ledger=self.ledger,
                    raw_source_counts={s: e["source_total_rows"] for s, e in entities.items()},
                    merged_duplicate_counts={
                        s: e["merged_duplicates_count"] for s, e in entities.items()
                    },
                    excluded_by_rule_counts={
                        s: e["excluded_by_rule_count"] for s, e in entities.items()
                    },
                    quarantined_or_blocked_counts={}, execution=dict.fromkeys(entities, "COMPLETE"),
                )
                # No database lock spans a destination read. If any writer committed
                # meanwhile, compare the evidence again before publishing the revision.
                with state._lock, state.conn:
                    state.conn.execute("BEGIN IMMEDIATE")
                    if version == state.data_version() or retained == numeric.expectations(
                        state, run_id, mapping,
                    ):
                        report.save(self.ledger)
                        result.reconciliation = report
                        result.merge_proposals = proposals
                        result.state = self._finish_execution(
                            run_id, report, counts, info["source_name"], info["target_name"],
                        )
                        return result
        result.error_message = "Review retained evidence and destination identity."
        if not bound:
            with state._lock:
                if financial.latest_snapshot(state.conn, run_id):
                    result.state = RunState.QUARANTINE_REVIEW
                    return result
        result.state = state.get_run_state(run_id) or RunState.FAILED
        current = self.ledger.current_verification(run_id)
        if current:
            result.reconciliation = ReconciliationReport.model_validate(current)
        return result

    async def run(
        self,
        *,
        source: ProtocolConnector,
        target: ProtocolConnector,
        mapping: MappingSpec,
        run_id: str | None = None,
        auto_approve: bool = False,
        session_id: str | None = None,
    ) -> MigrationResult:
        """Execute or resume a migration pipeline through all HITL gates and parity checks."""
        active_run_id = run_id or f"run-{uuid.uuid4().hex[:10]}"
        prior = self.state.get_run_state(active_run_id)
        if prior in (RunState.ROLLING_BACK, RunState.ROLLED_BACK) or self.state.has_undo_attempt(
            active_run_id,
        ):
            return MigrationResult(
                run_id=active_run_id, state=prior,
                error_message="Undo has started. Review its history before another migration.",
            )
        if self.state.has_repairs(active_run_id):
            return MigrationResult(
                run_id=active_run_id,
                state=self.state.get_run_state(active_run_id) or RunState.QUARANTINE_REVIEW,
                error_message="Use the approved Gate 4 plan to resume repair work.",
            )
        if self.state.unresolved_writes(active_run_id) or (
            prior and self.state.disputed_publication(active_run_id)
        ):
            counts = self.state.count_record_statuses(active_run_id)
            return MigrationResult(
                run_id=active_run_id,
                state=RunState.QUARANTINE_REVIEW,
                quarantined_count=counts.get(RecordStatus.QUARANTINED.value, 0),
                blocked_count=counts.get(RecordStatus.BLOCKED_ON_PARENT.value, 0),
                succeeded_count=counts.get(RecordStatus.SUCCEEDED.value, 0),
                error_message="Unresolved writes require review against destination history.",
            )
        # An interrupted read is an error for the caller. It cannot fail the
        # original transfer or publish a terminal event without a new report.
        if self.requires_numeric_recheck(active_run_id, mapping):
            return await self.reverify_numeric(active_run_id, mapping, target)
        source_label = "source"
        target_label = "target"
        try:
            return await self._run_pipeline(
                active_run_id=active_run_id,
                source=source,
                target=target,
                mapping=mapping,
                auto_approve=auto_approve,
                session_id=session_id,
            )
        except execution.ExecutionReviewError as exc:
            previous = self.state.get_run_info(active_run_id) or {}
            detail = {**execution.failure_detail(), "technical_detail": str(exc)}
            self.state.upsert_run(
                run_id=active_run_id, state=RunState.QUARANTINE_REVIEW,
                source_name=previous.get("source_name", source_label),
                target_name=previous.get("target_name", target_label), error_detail=detail,
            )
            self._emit(active_run_id, RunEventType.RUN_FAILED, detail)
            counts = self.state.count_record_statuses(active_run_id)
            return MigrationResult(
                run_id=active_run_id, state=RunState.QUARANTINE_REVIEW, error_message=str(exc),
                succeeded_count=counts.get(RecordStatus.SUCCEEDED, 0),
                blocked_count=counts.get(RecordStatus.BLOCKED_ON_PARENT, 0),
                quarantined_count=counts.get(RecordStatus.QUARANTINED, 0),
            )
        except CredentialExpiredError as exc:
            run_info = self.state.get_run_info(active_run_id)
            if run_info:
                source_label = str(run_info.get("source_name") or source_label)
                target_label = str(run_info.get("target_name") or target_label)
            detail = build_run_failure_detail(exc)
            if self.state.dispatching_count(active_run_id):
                detail["suggested_fix"] = (
                    "Review unsettled writes against destination history before continuing."
                )
            self.state.upsert_run(
                run_id=active_run_id,
                state=RunState.FAILED,
                source_name=source_label,
                target_name=target_label,
                session_id=session_id,
                error_detail=detail,
            )
            self._emit(
                active_run_id,
                RunEventType.CREDENTIAL_EXPIRED,
                {
                    "error": str(exc),
                    "plain_english_reason": detail["plain_english_reason"],
                    "profile_name": exc.profile_name,
                    "reauth_required": True,
                },
            )
            self._emit(active_run_id, RunEventType.RUN_FAILED, detail)
            self.state.checkpoint_wal()
            raise
        except Exception as exc:
            run_info = self.state.get_run_info(active_run_id)
            if run_info:
                source_label = str(run_info.get("source_name") or source_label)
                target_label = str(run_info.get("target_name") or target_label)
            detail = build_run_failure_detail(exc)
            if self.state.dispatching_count(active_run_id):
                detail["suggested_fix"] = (
                    "Review unsettled writes against destination history before continuing."
                )
            self.state.upsert_run(
                run_id=active_run_id,
                state=RunState.FAILED,
                source_name=source_label,
                target_name=target_label,
                session_id=session_id,
                error_detail=detail,
            )
            self._emit(active_run_id, RunEventType.RUN_FAILED, detail)
            self.state.checkpoint_wal()
            raise

    async def _run_pipeline(
        self,
        *,
        active_run_id: str,
        source: ProtocolConnector,
        target: ProtocolConnector,
        mapping: MappingSpec,
        auto_approve: bool,
        session_id: str | None,
    ) -> MigrationResult:
        resuming_shared = execution.shared_resume(self.state, self.ledger, active_run_id, mapping)
        # --- Stage 1: DISCOVERING -> Gate 1 (SCHEMA_APPROVAL) ---
        self.state.upsert_run(
            run_id=active_run_id,
            state=RunState.DISCOVERING,
            source_name="source",
            target_name="target",
            session_id=session_id,
            clear_error_detail=True,
        )
        self._emit_once(
            active_run_id,
            RunEventType.PHASE_STARTED,
            {"stage": "DISCOVERING"},
            match_keys=("stage",),
        )
        source_catalog = await source.discover_schema()
        target_catalog = await target.discover_schema()
        if isinstance(source, LazyDescribingConnector):
            src_needed = [
                em.source_entity
                for em in mapping.entities
                if em.source_entity in source_catalog.entities
                and not source_catalog.entities[em.source_entity].is_described
            ]
            if src_needed:
                await source.describe_entities(src_needed)
                source_catalog = await source.discover_schema()
        target_entities = list(dict.fromkeys(em.target_entity for em in mapping.entities))
        if isinstance(target, LazyDescribingConnector):
            tgt_needed = [
                name for name in target_entities if name in target_catalog.entities
                and not target_catalog.entities[name].is_described
            ]
            if tgt_needed:
                await target.describe_entities(tgt_needed)
                target_catalog = await target.discover_schema()
        source_catalog = bind_catalog(source_catalog, {em.source_entity for em in mapping.entities})
        target_catalog = bind_catalog(target_catalog, set(target_entities))
        side_effects = await call_inspect_side_effects(target, entities=target_entities)
        plan = self.planner.build_plan(
            target_catalog,
            target_entities,
            supports_atomic_graph=bool(getattr(target, "supports_atomic_graph", False)),
        )
        self._emit_once(
            active_run_id,
            RunEventType.SCHEMA_DISCOVERED,
            {
                "source_entities": list(source_catalog.entities.keys()),
                "target_entities": list(target_catalog.entities.keys()),
                "sccs": plan.sccs,
                "blocking_warnings": plan.blocking_warnings,
            },
            match_keys=("source_entities", "target_entities"),
        )

        configured = any(em.financial_controls for em in mapping.entities)
        if configured:
            bind_mapping(mapping, source_catalog, target_catalog)
        schema_artifact = build_schema_gate_artifact(source_catalog, target_catalog, mapping, plan)
        # Before the first dispatch the approved input mapping is already frozen.
        # Retain the full gate binding, including source columns and picklist rules.
        if resuming_shared or (
            configured and self.ledger.get_latest_decision(active_run_id, GateName.SCHEMA_APPROVAL)
        ):
            prior_schema = self.ledger.get_gate_artifact(active_run_id, GateName.SCHEMA_APPROVAL)
            if not prior_schema or prior_schema["artifact_hash"] != compute_artifact_hash(
                schema_artifact
            ):
                raise execution.ExecutionReviewError("Review changed approved mappings.")
        paused = self._check_or_auto_approve(
            run_id=active_run_id,
            gate=GateName.SCHEMA_APPROVAL,
            paused_state=RunState.AWAITING_SCHEMA_APPROVAL,
            artifact_payload=schema_artifact,
            auto_approve=auto_approve,
        )
        if paused is not None:
            paused.plan = plan
            return paused

        if plan.blocking_warnings:
            raise ValueError("; ".join(plan.blocking_warnings))

        mapping = bind_mapping(mapping, source_catalog, target_catalog)
        phases = plan.bind(mapping)
        if [(m.source_entity, m.target_entity) for m in mapping.entities] != [
            (m["source_entity"], m["target_entity"]) for m in schema_artifact["mapping"]["entities"]
        ]:
            raise execution.ExecutionReviewError("Review incomplete source bindings.")
        _preflight_validate_mappings(source_catalog, mapping)

        # --- Stage 2: PROFILING (Single-Pass Disk-Staged DuckDB) -> Gate 2 ---
        cfg = RuntimeSettings.from_env()
        cfg.temp_dir.mkdir(parents=True, exist_ok=True)
        stage_db_path = get_run_stage_db_path(active_run_id, cfg)
        if resuming_shared and not stage_db_path.is_file():
            raise execution.ExecutionReviewError("Review missing shared source staging.")
        self._stage_paths[active_run_id] = stage_db_path

        chunk_size = 10_000
        identities = compile_identities(mapping, source_catalog, target_catalog)
        exact_inputs = {m.source_entity: m.financial_inputs for m in mapping.entities}
        if any(fields & identities[src].names for src, fields in exact_inputs.items()):
            raise ValueError("Financial inputs cannot also supply identity or relationship keys")
        standard = {p.entity for p in plan.phases if p.mode == "insert"}
        presence = {
            em.source_entity: presence_columns(em, target_catalog.entities[em.target_entity])
            for em in mapping.entities if em.target_entity in standard
        }
        idx_by_source: dict[str, int] = {
            em.source_entity: idx for idx, em in enumerate(mapping.entities, start=1)
        }
        hygiene_by_source: dict[str, HygieneOutput] = {}
        fuzzy_cfg_by_source: dict[
            str, tuple[list[str], str | None, list[str], float, str, EntitySchema]
        ] = {}
        raw_source_counts: dict[str, int] = {}
        excluded_by_rule_counts: dict[str, int] = {}
        merged_duplicate_counts: dict[str, int] = {}
        clean_row_counts: dict[str, int] = {}
        total_clean_counts = {
            "country_standardized": 0,
            "numeric_cleaned": 0,
            "dates_standardized": 0,
        }
        all_proposals: list[MergeProposal] = []
        entity_warnings: list[dict[str, str]] = []
        rule_engine = BusinessRuleEngine()
        duck_write_lock = asyncio.Lock()

        stage_con = open_duckdb(stage_db_path, settings=cfg)
        try:
            stage_con.execute(
                """
                CREATE TABLE IF NOT EXISTS _stage_meta (
                    idx INTEGER PRIMARY KEY,
                    source_entity VARCHAR,
                    raw_table VARCHAR,
                    clean_table VARCHAR,
                    raw_rows BIGINT,
                    excluded_rows BIGINT,
                    merged_rows BIGINT,
                    clean_rows BIGINT,
                    country_cnt BIGINT,
                    numeric_cnt BIGINT,
                    dates_cnt BIGINT,
                    rules_hash VARCHAR,
                    vetoes_hash VARCHAR,
                    proposals_json VARCHAR,
                    entity_warning VARCHAR,
                    extracted TINYINT,
                    cleaned TINYINT
                )
                """
            )
            stage_con.execute(
                """
                CREATE TABLE IF NOT EXISTS _stage_readiness (
                    run_id VARCHAR PRIMARY KEY,
                    issues_json VARCHAR
                )
                """
            )
            existing_tables = {
                str(r[0])
                for r in stage_con.execute(
                    "SELECT table_name FROM information_schema.tables WHERE table_schema = 'main'"
                ).fetchall()
            }
            meta_rows = stage_con.execute("SELECT * FROM _stage_meta").fetchall()
            meta_cols = [d[0] for d in stage_con.description]
            meta_by_source: dict[str, dict[str, Any]] = {}
            for mr in meta_rows:
                rec = dict(zip(meta_cols, mr, strict=True))
                meta_by_source[str(rec["source_entity"])] = rec

            def _compute_hashes(em: Any) -> tuple[str, str]:
                keys = identities[em.source_entity]
                r_json = json.dumps(
                    [keys.primary, keys.types, sorted(keys.required_text), sorted(keys.alternates),
                     source_catalog.entities[em.source_entity].model_dump(mode="json"),
                     [fm.model_dump(mode="json") for fm in em.field_mappings],
                     presence.get(em.source_entity)],
                    sort_keys=True, default=str,
                )
                if em.financial_controls:
                    r_json += financial.policy_digest(em)
                v_json = json.dumps(
                    {
                        "rules": em.business_rules,
                        "excluded": sorted(em.excluded_cluster_ids),
                        "included": sorted(em.included_cluster_ids),
                        "threshold": em.fuzzy_threshold,
                        "fuzzy_fields": em.fuzzy_match_fields,
                        "exact_scope": em.exact_scope_fields,
                        "blocking": em.fuzzy_blocking_key,
                    },
                    sort_keys=True,
                )
                return (
                    STAGE_VERSION + hashlib.sha256(r_json.encode("utf-8")).hexdigest()[:16],
                    hashlib.sha256(v_json.encode("utf-8")).hexdigest()[:16],
                )

            def _raw_available(name: str, idx: int) -> bool:
                return f"raw_{idx}" in existing_tables and (
                    not identities[name].alternates or f"competing_{idx}" in existing_tables
                )

            def _can_reuse_clean_entry(em: Any) -> tuple[bool, str, str]:
                s_name = em.source_entity
                idx_val = idx_by_source[s_name]
                prev_rec = meta_by_source.get(s_name)
                r_h, v_h = _compute_hashes(em)
                if (
                    prev_rec is None or prev_rec["idx"] != idx_val
                    or int(prev_rec.get("extracted") or 0) != 1
                ):
                    return False, r_h, v_h
                ok = (
                    int(prev_rec.get("cleaned") or 0) == 1
                    and prev_rec.get("rules_hash") == r_h
                    and prev_rec.get("vetoes_hash") == v_h
                    and f"clean_{idx_val}" in existing_tables
                    and _raw_available(s_name, idx_val)
                )
                return ok, r_h, v_h

            def _restore_entity_from_meta(em: Any, prev_rec: dict[str, Any]) -> None:
                s_name = em.source_entity
                idx_val = idx_by_source[s_name]
                clean_tbl_name = f"clean_{idx_val}"
                warn_text = prev_rec.get("entity_warning")
                if warn_text:
                    entity_warnings.append({"entity": s_name, "reason": str(warn_text)})
                src_schema = source_catalog.entities[s_name]
                raw_cnt = int(prev_rec.get("raw_rows") or 0)
                excluded_cnt = int(prev_rec.get("excluded_rows") or 0)
                merged_cnt = int(prev_rec.get("merged_rows") or 0)
                clean_cnt = int(prev_rec.get("clean_rows") or 0)
                raw_source_counts[s_name] = raw_cnt
                excluded_by_rule_counts[s_name] = excluded_cnt
                merged_duplicate_counts[s_name] = merged_cnt
                clean_row_counts[s_name] = clean_cnt
                total_clean_counts["country_standardized"] += int(prev_rec.get("country_cnt") or 0)
                total_clean_counts["numeric_cleaned"] += int(prev_rec.get("numeric_cnt") or 0)
                total_clean_counts["dates_standardized"] += int(prev_rec.get("dates_cnt") or 0)
                raw_props = json.loads(str(prev_rec.get("proposals_json") or "[]"))
                restored_props = [MergeProposal.model_validate(p) for p in raw_props]
                all_proposals.extend(restored_props)
                resolved_cfg = resolve_dedup_config(
                    em, src_schema, [f.name for f in src_schema.fields]
                )
                fuzzy_cfg_by_source[s_name] = (
                    resolved_cfg[0],
                    resolved_cfg[1],
                    resolved_cfg[2],
                    em.fuzzy_threshold,
                    src_schema.primary_key,
                    src_schema,
                )
                g_to_m: dict[str, list[str]] = {}
                for prop in restored_props:
                    if not prop.excluded:
                        g_to_m[prop.golden_source_id] = list(prop.merged_source_ids)
                # A cached profile may predate this ledger. Rehydrate its proposals
                # as on a fresh profile, without replacing any execution history.
                if g_to_m and not self.state.destinations(active_run_id):
                    self.state.record_hygiene_lineage(
                        run_id=active_run_id, entity=s_name, golden_to_merged=g_to_m,
                    )
                hygiene_by_source[s_name] = HygieneOutput(
                    cleaned_table=None,
                    staged_table=clean_tbl_name,
                    proposals=restored_props,
                    source_to_golden={},
                    golden_to_merged=g_to_m,
                    input_row_count=max(0, raw_cnt - excluded_cnt),
                    output_row_count=clean_cnt,
                )

            all_pre_staged_and_clean = bool(mapping.entities) and all(
                _can_reuse_clean_entry(em)[0] for em in mapping.entities
            )
            if resuming_shared and not all_pre_staged_and_clean:
                raise execution.ExecutionReviewError("Review changed shared staging.")
            skip_stage2_profiling = False
            if all_pre_staged_and_clean:
                for em in mapping.entities:
                    _restore_entity_from_meta(em, meta_by_source[em.source_entity])
                cached_hygiene_art = build_hygiene_gate_artifact(
                    raw_counts=raw_source_counts,
                    excluded_by_rule=excluded_by_rule_counts,
                    merged_duplicates=merged_duplicate_counts,
                    mapping=mapping,
                    auto_clean_counts=total_clean_counts,
                    proposals=all_proposals,
                    entity_warnings=entity_warnings,
                )
                cached_g2_hash = compute_artifact_hash(cached_hygiene_art)
                if resuming_shared and not self.ledger.has_valid_approval(
                    run_id=active_run_id, gate=GateName.HYGIENE_APPROVAL,
                    expected_hash=cached_g2_hash,
                ):
                    raise execution.ExecutionReviewError("Review changed shared hygiene evidence.")
                if (
                    auto_approve
                    or self.ledger.has_valid_approval(
                        run_id=active_run_id,
                        gate=GateName.HYGIENE_APPROVAL,
                        expected_hash=cached_g2_hash,
                    )
                    is not None
                ):
                    skip_stage2_profiling = True
                    hygiene_artifact = cached_hygiene_art
                else:
                    # Reset accumulators before pausing or running remaining Stage 2 path
                    hygiene_by_source.clear()
                    fuzzy_cfg_by_source.clear()
                    raw_source_counts.clear()
                    excluded_by_rule_counts.clear()
                    merged_duplicate_counts.clear()
                    clean_row_counts.clear()
                    total_clean_counts = {
                        "country_standardized": 0,
                        "numeric_cleaned": 0,
                        "dates_standardized": 0,
                    }
                    all_proposals.clear()
                    entity_warnings.clear()

            if not skip_stage2_profiling:
                self.state.upsert_run(
                    run_id=active_run_id,
                    state=RunState.PROFILING,
                    source_name=source_catalog.system_name,
                    target_name=target_catalog.system_name,
                )

            # Single-pass bounded concurrent extraction into raw_{idx} tables on disk
            extract_sem = asyncio.Semaphore(cfg.stage_concurrency)

            async def _stage_io(fn: Callable, *args: Any, **kwargs: Any) -> None:
                # Cancelling a sibling does not stop its native DuckDB thread.
                # Keep the write lock until that thread has released the connection.
                task = asyncio.create_task(asyncio.to_thread(fn, *args, **kwargs))
                try:
                    await asyncio.shield(task)
                except asyncio.CancelledError:
                    await task
                    raise

            async def _extract_entity_to_stage(
                idx: int, src_name: str
            ) -> tuple[int, str, str, int, str | None]:
                prev = meta_by_source.get(src_name)
                raw_tbl_name = f"raw_{idx}"
                if (
                    prev is not None and prev["idx"] == idx
                    and int(prev.get("extracted") or 0) == 1
                    and prev.get("rules_hash") == _compute_hashes(mapping.by_source(src_name))[0]
                    and _raw_available(src_name, idx)
                ):
                    return (
                        idx,
                        src_name,
                        str(prev.get("raw_table") or raw_tbl_name),
                        int(prev.get("raw_rows") or 0),
                        None,
                    )

                self.state.require_source_check(active_run_id, src_name)
                src_schema = source_catalog.entities[src_name]
                keys = identities[src_name]
                # Invalidate before replacing the raw table, including interrupted
                # upgrades where the next run could otherwise reuse a partial stage.
                if prev is not None:
                    async with duck_write_lock:
                        stage_con.execute(
                            "DELETE FROM _stage_meta WHERE source_entity = ?", [src_name]
                        )
                    meta_by_source.pop(src_name)
                existing_tables.discard(f"clean_{idx}")
                async with extract_sem:
                    raw_rows_total = 0
                    created = False
                    integer_columns: set[str] = set()

                    def _stage_write_chunk(
                        tbl_to_write: pa.Table, original: pa.Table, *, create_new: bool
                    ) -> None:
                        keys.stage_competing(stage_con, idx, original, create=create_new)
                        reg_name = "_m7_ext_chunk"
                        stage_con.register(reg_name, tbl_to_write)
                        try:
                            if create_new:
                                integer_columns.update(
                                    f.name for f in tbl_to_write.schema
                                    if f.name not in keys.types and pa.types.is_integer(f.type)
                                )
                                stage_con.execute(
                                    f'CREATE OR REPLACE TABLE "{raw_tbl_name}" '
                                    f"AS SELECT * FROM {reg_name}"
                                )
                            else:
                                # Retain legacy widening only for ordinary business columns.
                                for field in tbl_to_write.schema:
                                    if field.name in integer_columns and (
                                        pa.types.is_string(field.type)
                                        or pa.types.is_large_string(field.type)
                                    ):
                                        quoted = field.name.replace('"', '""')
                                        stage_con.execute(
                                            f'ALTER TABLE "{raw_tbl_name}" ALTER COLUMN '
                                            f'"{quoted}" TYPE VARCHAR'
                                        )
                                        integer_columns.remove(field.name)
                                stage_con.execute(
                                    f'INSERT INTO "{raw_tbl_name}" BY NAME '
                                    f"SELECT * FROM {reg_name}"
                                )
                        finally:
                            stage_con.unregister(reg_name)

                    try:
                        exact = exact_inputs[src_name]
                        with identity_scope(keys.names), exact_scope(exact):
                            async for raw_chunk in source.read_batches(
                                src_name, batch_size=chunk_size
                            ):
                                if raw_chunk.num_rows == 0 or raw_chunk.num_columns == 0:
                                    continue
                                padded = _cast_null_columns(
                                    pad_missing_source_fields(
                                        financial.prepare_columns(keys.prepare(raw_chunk), exact),
                                        src_schema,
                                    ),
                                    src_schema,
                                )
                                for marker, (column, _) in presence.get(src_name, {}).items():
                                    if marker in padded.column_names:
                                        raise ValueError("Reserved relationship metadata column")
                                    padded = padded.append_column(
                                        marker,
                                        source_presence(raw_chunk, column),
                                    )
                                async with duck_write_lock:
                                    await _stage_io(
                                        _stage_write_chunk, padded, raw_chunk,
                                        create_new=not created,
                                    )
                                    created = True
                                raw_rows_total += padded.num_rows

                        if not created:
                            empty_tbl = _cast_null_columns(
                                keys.prepare(_empty_arrow_table_for_schema(src_schema)),
                                src_schema,
                            )
                            async with duck_write_lock:
                                await _stage_io(
                                    _stage_write_chunk, empty_tbl, empty_tbl, create_new=True
                                )
                        existing_tables.add(raw_tbl_name)
                        return idx, src_name, raw_tbl_name, raw_rows_total, None
                    except SourceEvidenceError as exc:
                        raise SourceEvidenceError(
                            f"Invalid source evidence for {src_name}"
                        ) from exc
                    except CredentialExpiredError:
                        raise
                    except (httpx.HTTPStatusError, UpstreamNetworkError) as exc:
                        msg = f"Could not read source table {src_name!r}: {type(exc).__name__}"
                        logging.getLogger(__name__).warning(msg)
                        async with duck_write_lock:
                            await _stage_io(
                                stage_con.execute, f'DROP TABLE IF EXISTS "{raw_tbl_name}"'
                            )
                        return idx, src_name, "", 0, msg
                    except Exception as exc:
                        msg = f"Unreadable source table {src_name!r}: {type(exc).__name__}"
                        logging.getLogger(__name__).warning(msg)
                        async with duck_write_lock:
                            await _stage_io(
                                stage_con.execute, f'DROP TABLE IF EXISTS "{raw_tbl_name}"'
                            )
                        return idx, src_name, "", 0, msg

            if not skip_stage2_profiling:
                extract_results = await _gather_or_cancel_all(
                    _extract_entity_to_stage(idx_by_source[em.source_entity], em.source_entity)
                    for em in mapping.entities
                )
                extracted_by_source: dict[str, tuple[int, str, int, str | None]] = {
                    s_name: (e_idx, r_tbl, r_cnt, warn_m)
                    for e_idx, s_name, r_tbl, r_cnt, warn_m in extract_results
                }
            else:
                extracted_by_source = {}

            def _materialize_clean_from_raw(
                *,
                idx: int,
                entity_map: Any,
                override_excl: set[str] | None = None,
                override_incl: set[str] | None = None,
            ) -> tuple[HygieneOutput, int, dict[str, int]]:
                src_name = entity_map.source_entity
                src_schema = source_catalog.entities[src_name]
                tgt_schema = target_catalog.entities.get(entity_map.target_entity)
                raw_tbl_name = f"raw_{idx}"
                norm_tbl_name = f"norm_{idx}"
                clean_tbl_name = f"clean_{idx}"

                rules = (
                    [BusinessRuleSpec.model_validate(r) for r in entity_map.business_rules]
                    if entity_map.business_rules
                    else []
                )
                ent_clean_totals = {
                    "country_standardized": 0,
                    "numeric_cleaned": 0,
                    "dates_standardized": 0,
                }
                excluded_cnt = 0
                resolved_cfg: tuple[list[str], str | None, list[str]] | None = None
                hints = {
                    f.name: f.semantic_hint
                    for f in src_schema.fields
                    if f.semantic_hint is not None
                }

                protected = set(identities[src_name].names) | exact_inputs[src_name]
                norm_created = False
                read_cur = stage_con.cursor()
                rel = read_cur.sql(
                    f'SELECT * EXCLUDE ({ISSUE}) FROM "{raw_tbl_name}" WHERE {ISSUE} IS NULL'
                )
                reader = (
                    rel.to_arrow_reader(batch_size=chunk_size)
                    if hasattr(rel, "to_arrow_reader")
                    else rel.fetch_record_batch(chunk_size)
                )
                try:
                    for batch in reader:
                        if batch.num_rows == 0:
                            continue
                        chunk_tbl = pa.Table.from_batches([batch])
                        if tgt_schema is not None:
                            chunk_tbl, c_counts = standardize_table_for_mapping(
                                chunk_tbl,
                                mapping=entity_map,
                                target_schema=tgt_schema,
                                source_schema=src_schema,
                                preserve=protected,
                            )
                            for k, v in c_counts.items():
                                ent_clean_totals[k] = ent_clean_totals.get(k, 0) + v
                        if rules:
                            chunk_tbl, chunk_excl = rule_engine.apply_rules(
                                table=chunk_tbl, rules=rules
                            )
                            excluded_cnt += chunk_excl
                        if resolved_cfg is None:
                            resolved_cfg = resolve_dedup_config(
                                entity_map, src_schema, list(chunk_tbl.column_names)
                            )
                        cleansed_chunk = cleanse_table(
                            chunk_tbl,
                            semantic_hints=hints,
                            match_columns=resolved_cfg[0] or None,
                            preserve=protected,
                        )
                        cleansed_chunk = _cast_null_columns(cleansed_chunk, src_schema)
                        stage_con.register("_m7_norm_chunk", cleansed_chunk)
                        try:
                            if not norm_created:
                                stage_con.execute(
                                    f'CREATE OR REPLACE TABLE "{norm_tbl_name}" '
                                    "AS SELECT * FROM _m7_norm_chunk"
                                )
                                norm_created = True
                            else:
                                stage_con.execute(
                                    f'INSERT INTO "{norm_tbl_name}" BY NAME '
                                    "SELECT * FROM _m7_norm_chunk"
                                )
                        finally:
                            stage_con.unregister("_m7_norm_chunk")
                finally:
                    read_cur.close()

                if resolved_cfg is None:
                    resolved_cfg = resolve_dedup_config(
                        entity_map, src_schema, [f.name for f in src_schema.fields]
                    )
                resolved_fuzzy, resolved_blocking, resolved_scope = resolved_cfg
                fuzzy_cfg_by_source[src_name] = (
                    resolved_fuzzy,
                    resolved_blocking,
                    resolved_scope,
                    entity_map.fuzzy_threshold,
                    src_schema.primary_key,
                    src_schema,
                )

                if not norm_created:
                    stage_con.execute(
                        f'CREATE OR REPLACE TABLE "{clean_tbl_name}" '
                        f'AS SELECT * EXCLUDE ({ISSUE}) FROM "{raw_tbl_name}" WHERE FALSE'
                    )
                    out = HygieneOutput(
                        cleaned_table=None,
                        staged_table=clean_tbl_name,
                        proposals=[],
                        source_to_golden={},
                        golden_to_merged={},
                        input_row_count=0,
                        output_row_count=0,
                    )
                    return out, excluded_cnt, ent_clean_totals

                excl_set = set(entity_map.excluded_cluster_ids) | (override_excl or set())
                incl_set = set(entity_map.included_cluster_ids)
                if override_incl is not None:
                    incl_set = override_incl
                elif override_excl:
                    incl_set -= override_excl

                dedup_out = self.deduplicator.deduplicate_duckdb(
                    con=stage_con,
                    entity=src_name,
                    source_table=norm_tbl_name,
                    dest_table=clean_tbl_name,
                    primary_key=src_schema.primary_key,
                    fuzzy_fields=resolved_fuzzy,
                    blocking_field=resolved_blocking,
                    threshold=entity_map.fuzzy_threshold,
                    excluded_cluster_ids=excl_set or None,
                    included_cluster_ids=incl_set or None,
                    exact_scope_fields=resolved_scope or None,
                    entity_schema=src_schema,
                    chunk_size=chunk_size,
                )
                stage_con.execute(f'DROP TABLE IF EXISTS "{norm_tbl_name}"')
                return dedup_out, excluded_cnt, ent_clean_totals

            if not skip_stage2_profiling:
                total_tables = len(mapping.entities)
                profiled_rows_total = 0
                for prof_idx, entity_map in enumerate(mapping.entities, start=1):
                    src_name = entity_map.source_entity
                    idx, r_tbl_name, raw_cnt, warn_msg = extracted_by_source[src_name]
                    clean_tbl_name = f"clean_{idx}"

                    if warn_msg:
                        entity_warnings.append({"entity": src_name, "reason": warn_msg})
                        raw_source_counts[src_name] = 0
                        excluded_by_rule_counts[src_name] = 0
                        merged_duplicate_counts[src_name] = 0
                        clean_row_counts[src_name] = 0
                        stage_con.execute(
                            """
                            INSERT OR REPLACE INTO _stage_meta VALUES
                            (?, ?, ?, ?, 0, 0, 0, 0, 0, 0, 0, '', '', '[]', ?, 1, 1)
                            """,
                            [idx, src_name, r_tbl_name, clean_tbl_name, warn_msg],
                        )
                        self._emit(
                            active_run_id,
                            RunEventType.PROGRESS_UPDATED,
                            {
                                "phase": "profiling",
                                "completed_tables": prof_idx,
                                "total_tables": total_tables,
                                "current_entity": src_name,
                                "rows_processed": profiled_rows_total,
                            },
                        )
                        continue

                    profiled_rows_total += raw_cnt
                    can_reuse_clean, r_hash, v_hash = _can_reuse_clean_entry(entity_map)
                    if can_reuse_clean:
                        _restore_entity_from_meta(entity_map, meta_by_source[src_name])
                    else:
                        raw_source_counts[src_name] = raw_cnt
                        async with duck_write_lock:
                            if raw_cnt > 1:
                                await _stage_io(
                                    mark_repeated_identities, stage_con, r_tbl_name,
                                    identities[src_name].primary,
                                )
                            dedup_out, excluded_cnt, ent_clean_cnts = await asyncio.to_thread(
                                _materialize_clean_from_raw, idx=idx, entity_map=entity_map
                            )
                        for k, v in ent_clean_cnts.items():
                            total_clean_counts[k] = total_clean_counts.get(k, 0) + v
                        merged_cnt = dedup_out.input_row_count - dedup_out.output_row_count
                        excluded_by_rule_counts[src_name] = excluded_cnt
                        merged_duplicate_counts[src_name] = merged_cnt
                        clean_row_counts[src_name] = dedup_out.output_row_count
                        invalid_count = raw_cnt - excluded_cnt - dedup_out.input_row_count
                        warning = None
                        if invalid_count:
                            pk = identities[src_name].primary
                            warning = (
                                f"{invalid_count} rows held for invalid source identities. "
                                f"Check {src_name}.{pk}, referenced keys and relationship inputs."
                            )
                            entity_warnings.append({"entity": src_name, "reason": warning})
                        hygiene_by_source[src_name] = dedup_out
                        all_proposals.extend(dedup_out.proposals)
                        self.state.record_hygiene_lineage(
                            run_id=active_run_id,
                            entity=src_name,
                            golden_to_merged=dedup_out.golden_to_merged,
                        )
                        props_serialized = json.dumps(
                            [p.model_dump(mode="json") for p in dedup_out.proposals], default=str
                        )
                        async with duck_write_lock:
                            await asyncio.to_thread(
                                stage_con.execute,
                                """
                                INSERT OR REPLACE INTO _stage_meta VALUES
                                (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1, 1)
                                """,
                                [
                                    idx,
                                    src_name,
                                    r_tbl_name,
                                    clean_tbl_name,
                                    raw_cnt,
                                    excluded_cnt,
                                    merged_cnt,
                                    dedup_out.output_row_count,
                                    ent_clean_cnts.get("country_standardized", 0),
                                    ent_clean_cnts.get("numeric_cleaned", 0),
                                    ent_clean_cnts.get("dates_standardized", 0),
                                    r_hash,
                                    v_hash,
                                    props_serialized,
                                    warning,
                                ],
                            )
                        existing_tables.add(clean_tbl_name)

                    self._emit(
                        active_run_id,
                        RunEventType.PROGRESS_UPDATED,
                        {
                            "phase": "profiling",
                            "completed_tables": prof_idx,
                            "total_tables": total_tables,
                            "current_entity": src_name,
                            "rows_processed": profiled_rows_total,
                        },
                    )

                hygiene_artifact = build_hygiene_gate_artifact(
                    raw_counts=raw_source_counts,
                    excluded_by_rule=excluded_by_rule_counts,
                    merged_duplicates=merged_duplicate_counts,
                    mapping=mapping,
                    auto_clean_counts=total_clean_counts,
                    proposals=all_proposals,
                    entity_warnings=entity_warnings,
                )

                def _compute_and_store_readiness() -> list[dict[str, Any]]:
                    found: list[dict[str, Any]] = []
                    in_scope_targets = {em_item.target_entity for em_item in mapping.entities}
                    for r_em in mapping.entities:
                        r_idx = idx_by_source[r_em.source_entity]
                        r_clean_tbl = f"clean_{r_idx}"
                        tgt_sch = target_catalog.entities.get(r_em.target_entity)
                        if (
                            tgt_sch is None
                            or r_clean_tbl not in existing_tables
                            or clean_row_counts.get(r_em.source_entity, 0) <= 0
                        ):
                            continue
                        found.extend(
                            profile_clean_table_readiness(
                                stage_con,
                                clean_table=r_clean_tbl,
                                entity_mapping=r_em,
                                target_schema=tgt_sch,
                                target_entities_in_scope=in_scope_targets,
                            )
                        )
                    stage_con.execute(
                        "INSERT OR REPLACE INTO _stage_readiness "
                        "(run_id, issues_json) VALUES (?, ?)",
                        [active_run_id, json.dumps(found)],
                    )
                    return found

                async with duck_write_lock:
                    readiness_issues = await asyncio.to_thread(_compute_and_store_readiness)
                self._readiness_cache[active_run_id] = list(readiness_issues)
            else:
                if (
                    active_run_id not in self._readiness_cache
                    or active_run_id in self._readiness_dirty_runs
                ):
                    force_reprofile = active_run_id in self._readiness_dirty_runs

                    def _load_or_compute_readiness() -> list[dict[str, Any]]:
                        if not force_reprofile:
                            row = stage_con.execute(
                                "SELECT issues_json FROM _stage_readiness WHERE run_id = ?",
                                [active_run_id],
                            ).fetchone()
                            if row and row[0]:
                                return list(json.loads(str(row[0])))
                        found: list[dict[str, Any]] = []
                        in_scope_targets = {em_item.target_entity for em_item in mapping.entities}
                        for r_em in mapping.entities:
                            r_idx = idx_by_source[r_em.source_entity]
                            r_clean_tbl = f"clean_{r_idx}"
                            tgt_sch = target_catalog.entities.get(r_em.target_entity)
                            if (
                                tgt_sch is None
                                or r_clean_tbl not in existing_tables
                                or clean_row_counts.get(r_em.source_entity, 0) <= 0
                            ):
                                continue
                            found.extend(
                                profile_clean_table_readiness(
                                    stage_con,
                                    clean_table=r_clean_tbl,
                                    entity_mapping=r_em,
                                    target_schema=tgt_sch,
                                    target_entities_in_scope=in_scope_targets,
                                )
                            )
                        stage_con.execute(
                            "INSERT OR REPLACE INTO _stage_readiness "
                            "(run_id, issues_json) VALUES (?, ?)",
                            [active_run_id, json.dumps(found)],
                        )
                        return found

                    async with duck_write_lock:
                        self._readiness_cache[active_run_id] = await asyncio.to_thread(
                            _load_or_compute_readiness
                        )
                    self._readiness_dirty_runs.discard(active_run_id)

            self._dirty_veto_runs.discard(active_run_id)
            self._hygiene_cache[active_run_id] = {
                "raw_counts": dict(raw_source_counts),
                "excluded_by_rule": dict(excluded_by_rule_counts),
                "merged_duplicates": dict(merged_duplicate_counts),
                "auto_clean_counts": dict(total_clean_counts),
                "entity_warnings": list(entity_warnings),
                "clean_row_counts": dict(clean_row_counts),
                "proposals": [p.model_copy(deep=True) for p in all_proposals],
            }
            if configured:
                all_proposals = [
                    MergeProposal.model_validate(p) for p in hygiene_artifact["proposals"]
                ]
            paused = self._check_or_auto_approve(
                run_id=active_run_id,
                gate=GateName.HYGIENE_APPROVAL,
                paused_state=RunState.AWAITING_HYGIENE_APPROVAL,
                artifact_payload=hygiene_artifact,
                auto_approve=auto_approve,
            )
            if paused is not None:
                paused.plan = plan
                paused.merge_proposals = all_proposals
                return paused

            # Honor any excluded_cluster_ids passed via Gate 2 approve policy_overrides
            g2_hash = compute_artifact_hash(hygiene_artifact)
            g2_decision = self.ledger.has_valid_approval(
                run_id=active_run_id,
                gate=GateName.HYGIENE_APPROVAL,
                expected_hash=g2_hash,
            )
            override_excluded = set(
                (g2_decision.policy_overrides or {}).get("excluded_cluster_ids", [])
                if g2_decision is not None
                else []
            )
            if override_excluded:
                for em in mapping.entities:
                    src_name = em.source_entity
                    if raw_source_counts.get(src_name, 0) == 0:
                        continue
                    idx = idx_by_source[src_name]
                    re_dedup, _, _ = _materialize_clean_from_raw(
                        idx=idx,
                        entity_map=em,
                        override_excl=override_excluded,
                    )
                    hygiene_by_source[src_name] = re_dedup
                    clean_row_counts[src_name] = re_dedup.output_row_count
                    merged_duplicate_counts[src_name] = (
                        re_dedup.input_row_count - re_dedup.output_row_count
                    )
                    self.state.record_hygiene_lineage(
                        run_id=active_run_id,
                        entity=src_name,
                        golden_to_merged=re_dedup.golden_to_merged,
                    )

            # --- Stage 3: SIMULATING (Pre-Flight Blast Radius & Sequence Guard) -> Gate 3 ---
            self.state.upsert_run(
                run_id=active_run_id,
                state=RunState.SIMULATING,
                source_name=source_catalog.system_name,
                target_name=target_catalog.system_name,
            )
            estimated_counts = {
                src_name: clean_row_counts.get(src_name, 0) for src_name in raw_source_counts
            }
            blast_report = self.blast_analyzer.analyze(
                target_catalog=target_catalog,
                mapping=mapping,
                estimated_row_counts=estimated_counts,
                extra_side_effects=side_effects,
            )

            execution_artifact = blast_report.model_dump(mode="json")
            if resuming_shared:
                execution.check_execution_approval(
                    self.ledger, active_run_id, mapping, estimated_counts, execution_artifact,
                )
            paused = self._check_or_auto_approve(
                run_id=active_run_id,
                gate=GateName.EXECUTION_APPROVAL,
                paused_state=RunState.AWAITING_EXECUTION_APPROVAL,
                artifact_payload=execution_artifact,
                auto_approve=auto_approve,
            )
            if paused is not None:
                paused.plan = plan
                paused.merge_proposals = all_proposals
                paused.blast_radius = blast_report
                return paused

            # --- Stage 4: EXECUTING (Parallel DAG Waves + Clean-Staged Streaming) ---
            self.state.upsert_run(
                run_id=active_run_id,
                state=RunState.EXECUTING,
                source_name=source_catalog.system_name,
                target_name=target_catalog.system_name,
            )

            patch_targets = {p.entity for p in plan.phases if p.mode == "patch"}
            cached_rows_by_source: dict[str, dict[str, dict[str, Any]]] = {}
            quarantined_or_blocked_counts: dict[str, int] = {
                em.source_entity: 0 for em in mapping.entities
            }
            for src_name, idx in idx_by_source.items():
                if f"clean_{idx}" not in existing_tables:
                    raise RuntimeError("Source stage unavailable. Review extraction.")
                quarantined_or_blocked_counts[src_name] = await asyncio.to_thread(
                    hold_invalid_rows, stage_con, f"raw_{idx}", identities[src_name], self.state,
                    active_run_id, src_name,
                )
            deferred_targets = {
                p.entity for p in plan.phases if p.mode == "insert" and p.deferred_fk_fields
            }
            obligations = [
                await asyncio.to_thread(
                    execution.staged_obligation, stage_con, idx_by_source[em.source_entity],
                    identities[em.source_entity], em.source_entity, em.target_entity,
                    raw=raw_source_counts[em.source_entity],
                    excluded=excluded_by_rule_counts[em.source_entity],
                    merged=merged_duplicate_counts[em.source_entity],
                    invalid=quarantined_or_blocked_counts[em.source_entity],
                    shared=configured or len(target_entities) < len(mapping.entities),
                    deferred=em.target_entity in deferred_targets,
                )
                for em in mapping.entities
            ]
            execution.register(self.state, active_run_id, obligations)
            async def _iter_clean_chunks(
                src_name: str,
                tgt_schema: EntitySchema,
            ) -> AsyncIterator[pa.Table]:
                idx = idx_by_source.get(src_name)
                clean_tbl_name = f"clean_{idx}" if idx is not None else ""
                if idx is not None and clean_tbl_name in existing_tables:
                    def _open_and_read_first() -> tuple[Any, Any, pa.Table | None]:
                        clean_cols = [
                            str(r[1])
                            for r in stage_con.execute(
                                f'PRAGMA table_info("{clean_tbl_name}")'
                            ).fetchall()
                        ]
                        parent_fk = (
                            tgt_schema.foreign_keys[0].source_field
                            if tgt_schema.foreign_keys
                            else None
                        )
                        order_clause = (
                            f' ORDER BY "{parent_fk}" ASC NULLS FIRST'
                            if parent_fk and parent_fk in clean_cols
                            else ""
                        )
                        cur = stage_con.cursor()
                        rel = cur.sql(f'SELECT * FROM "{clean_tbl_name}"{order_clause}')
                        reader = (
                            rel.to_arrow_reader(batch_size=chunk_size)
                            if hasattr(rel, "to_arrow_reader")
                            else rel.fetch_record_batch(chunk_size)
                        )
                        first_tbl: pa.Table | None = None
                        try:
                            while True:
                                try:
                                    batch = reader.read_next_batch()
                                except StopIteration:
                                    break
                                if batch.num_rows > 0:
                                    first_tbl = pa.Table.from_batches([batch])
                                    break
                        except Exception:
                            cur.close()
                            raise
                        if first_tbl is None:
                            cur.close()
                        return cur, reader, first_tbl

                    async with duck_write_lock:
                        cur, reader, first_tbl = await asyncio.to_thread(_open_and_read_first)

                    def _read_next() -> pa.Table | None:
                        try:
                            batch = reader.read_next_batch()
                            while batch.num_rows == 0:
                                batch = reader.read_next_batch()
                            return pa.Table.from_batches([batch])
                        except StopIteration:
                            return None

                    if first_tbl is not None:
                        try:
                            yield first_tbl
                            while True:
                                async with duck_write_lock:
                                    next_tbl = await asyncio.to_thread(_read_next)
                                if next_tbl is None:
                                    break
                                yield next_tbl
                        finally:
                            async with duck_write_lock:
                                await asyncio.to_thread(cur.close)
                    return

                raise RuntimeError("Source stage unavailable. Review extraction.")

            total_exec_tables = len(mapping.entities)
            exec_done_lock = asyncio.Lock()
            exec_progress_state = {"done": 0, "rows": 0}
            wave_sem = asyncio.Semaphore(4)
            held_graph_entities: set[str] = set()
            self.state.check_patch_plan(active_run_id, {
                (em.source_entity, em.target_entity) for em in mapping.entities
                if em.target_entity in patch_targets
            })
            self.state.check_write_groups(active_run_id, {
                WriteGroup.identity(p.cluster_entities) for p in plan.phases
                if p.mode == "atomic_graph"
            })

            self.state.check_migration_scopes(active_run_id, {
                (em.source_entity, em.target_entity) for em in mapping.entities
                if em.target_entity in standard
            })
            self.state.pin_destinations(
                active_run_id, destination_identities(target, target_catalog, set(target_entities)),
            )
            indexes = ParentIndexes(
                approved_merges={
                    src: output.golden_to_merged for src, output in hygiene_by_source.items()
                },
            )
            pair_cache: dict[tuple[str, str], list[tuple[Any, Any]]] = {}

            async def _parent_alt_pairs(
                *,
                child_src_schema: EntitySchema,
                child_entity_map: Any,
                tgt_fk_field: str,
                parent_src_name: str,
            ) -> list[tuple[Any, Any]] | None:
                """None denotes a primary-key edge. An unavailable alternate has no matches."""
                parent_src_schema = source_catalog.entities.get(parent_src_name)
                if parent_src_schema is None:
                    return []
                columns = source_keys(
                    child_src_schema, child_entity_map, tgt_fk_field, parent_src_name,
                )
                if len(set(columns)) > 1:
                    return []
                alt_col = columns[0] if columns else None
                if not columns or alt_col == parent_src_schema.primary_key:
                    return None
                if not alt_col:
                    return []
                p_idx = idx_by_source.get(parent_src_name)
                if p_idx is None:
                    return []
                # Only raw rows retain the exact approved alternate spellings and aliases.
                src_tbl = f"raw_{p_idx}"
                if not raw_source_counts.get(parent_src_name) or src_tbl not in existing_tables:
                    return []
                namespace = (parent_src_name, alt_col)
                pk_q = '"' + parent_src_schema.primary_key.replace('"', '""') + '"'
                alt_q = '"' + alt_col.replace('"', '""') + '"'

                def _fetch_pairs() -> list[tuple[Any, Any]]:
                    cols = {
                        str(r[1])
                        for r in stage_con.execute(f'PRAGMA table_info("{src_tbl}")').fetchall()
                    }
                    if (
                        parent_src_schema.primary_key not in cols or alt_col not in cols
                        or alt_col not in identities[parent_src_name].alternates
                    ):
                        return []
                    # Ownerless evidence vetoes even a matching valid alternate.
                    # Keep eligible raw aliases, including approved merged IDs.
                    pairs = stage_con.execute(
                        f'SELECT CASE WHEN {ISSUE} IS NULL THEN CAST({pk_q} AS VARCHAR) END, '
                        f'CAST({alt_q} AS VARCHAR) '
                        f'FROM "{src_tbl}" WHERE {alt_q} IS NOT NULL '
                        f'UNION ALL SELECT NULL, spelling FROM competing_{p_idx} '
                        'WHERE field_name = ?', [alt_col],
                    ).fetchall()
                    return [] if (None, None) in pairs else pairs

                async with duck_write_lock:
                    if namespace not in pair_cache:
                        pair_cache[namespace] = await asyncio.to_thread(_fetch_pairs)
                    return pair_cache[namespace]

            async def _run_insert_phase(phase: WritePhase, entity_map: EntityMapping) -> None:
                tgt_schema = target_catalog.entities[phase.entity]
                src_name = entity_map.source_entity
                src_schema = source_catalog.entities[src_name]
                h_out = hygiene_by_source.get(src_name)
                g_to_m = h_out.golden_to_merged if h_out is not None else {}
                num_fields = entity_map.numeric_reconcile_fields
                compact = [*num_fields, *sorted(entity_map.financial_fields)]
                policy = financial.policy_digest(entity_map)
                needs_patch_cache = phase.entity in patch_targets
                parent_fk_field = (
                    tgt_schema.foreign_keys[0].source_field if tgt_schema.foreign_keys else None
                )

                # Load immutable parent lookup dicts once (parent waves have completed!)
                deferred_set = set(phase.deferred_fk_fields)
                active_fks = [
                    fk for fk in tgt_schema.foreign_keys if fk.source_field not in deferred_set
                ]
                ambiguous_deferred = ambiguous_deferred_fields(
                    mapping, source_catalog, entity_map, tgt_schema, deferred_set,
                )
                bindings, relationship_plan = await relationship_bindings(
                    state=self.state, run_id=active_run_id, em=entity_map,
                    fields=[fk.source_field for fk in active_fks],
                    mapping=mapping, source=source_catalog, destination=target_catalog,
                    parent_pairs=_parent_alt_pairs, held=held_graph_entities,
                    indexes=indexes, patch=False, repair=False,
                )
                markers = presence[src_name]
                history = self.state.migration_history(active_run_id, src_name)
                existing_statuses = self.state.get_record_statuses_map(active_run_id, src_name)
                write_mode = (
                    "upsert"
                    if tgt_schema.supports_upsert and tgt_schema.external_id_field
                    else "insert"
                )
                if any(
                    sid not in history and status in {
                        RecordStatus.QUARANTINED, RecordStatus.COMPENSATED, RecordStatus.REJECTED,
                    }
                    for sid, status in existing_statuses.items()
                ):
                    raise RuntimeError("Missing migration intent. Review destination history.")
                contract = execution.submission_contract(
                    active_run_id, src_name, tgt_schema, write_mode,
                    relationship_plan, deferred_set, policy,
                )
                entity_rows_processed = 0
                patch_cache: dict[str, dict[str, Any]] = {}

                async for clean_chunk in _iter_clean_chunks(src_name, tgt_schema):
                    transformed = self.transformer.transform_and_dedup(
                        source_table=clean_chunk,
                        source_pk=src_schema.primary_key,
                        mapping=entity_map,
                        target_schema=tgt_schema,
                        parent_sort_field=parent_fk_field,
                        presence=markers,
                        preserve=identities[src_name].names,
                    )
                    if transformed.num_rows == 0:
                        continue

                    rows = transformed.to_pylist()
                    sendable_rows: list[dict[str, Any]] = []
                    original_rows: dict[str, dict[str, Any]] = {}
                    blocked_entries: list[dict[str, Any]] = []

                    digests = {}
                    disputed = []
                    for row in rows:
                        for marker, (_, field) in markers.items():
                            if row.pop(marker, True) is False and row.get(field) is None:
                                row.pop(field, None)
                        golden_sid = str(row["__source_id"])
                        if policy and not financial.canonicalize(row, entity_map, tgt_schema):
                            if golden_sid in history:
                                raise execution.ExecutionReviewError("Financial input changed.")
                            blocked_entries.append(dict(
                                run_id=active_run_id, entity=src_name, source_id=golden_sid,
                                status=RecordStatus.BLOCKED_ON_PARENT, payload={},
                                error_message=financial.INVALID,
                            ))
                            quarantined_or_blocked_counts[src_name] += 1
                            continue
                        raw_row = dict(row)
                        if needs_patch_cache:
                            supplied = {
                                f: raw_row[f] for f in deferred_set if raw_row.get(f) is not None
                            }
                            if supplied:
                                patch_cache[golden_sid] = supplied

                        blocked_reason, evidence = resolve_insert(
                            row, tgt_schema, active_fks, bindings, ambiguous_deferred,
                        )
                        for df in deferred_set.intersection(row):
                            row[df] = None
                        digest = compute_artifact_hash([
                            contract, row, evidence, sorted(g_to_m.get(golden_sid, [])),
                        ])
                        prior = history.pop(golden_sid, None)
                        succeeded = existing_statuses.get(golden_sid) == RecordStatus.SUCCEEDED
                        if prior and (
                            prior[0] != phase.entity or prior[2] != digest or blocked_reason
                            or (prior[1] == "SUCCEEDED") != succeeded
                        ):
                            disputed.append(golden_sid)
                            blocked_entries.append(dict(
                                run_id=active_run_id, entity=src_name, source_id=golden_sid,
                                status=RecordStatus.BLOCKED_ON_PARENT, payload={},
                                error_message="Submission changed. Review destination history.",
                            ))
                            quarantined_or_blocked_counts[src_name] += 1
                            continue
                        if succeeded:
                            continue

                        if blocked_reason is not None:
                            blocked_entries.append(
                                {
                                    "run_id": active_run_id,
                                    "entity": src_name,
                                    "source_id": golden_sid,
                                    "status": RecordStatus.BLOCKED_ON_PARENT,
                                    "error_message": blocked_reason,
                                    "payload": raw_row,
                                }
                            )
                            quarantined_or_blocked_counts[src_name] += 1
                            continue

                        digests[golden_sid] = digest
                        original_rows[golden_sid] = raw_row
                        sendable_rows.append(row)

                    if disputed:
                        self.state.dispute_migrations(active_run_id, src_name, disputed)
                    if blocked_entries:
                        self.state.set_record_states_bulk(blocked_entries)

                    for chunk in homogeneous_batches(sendable_rows, chunk_size):
                        send_table = pa.Table.from_pylist(list(chunk))
                        intent = WriteIntent(
                            run_id=active_run_id,
                            source_entity=src_name,
                            target_entity=phase.entity,
                            operation="migration",
                            source_ids=tuple(str(r["__source_id"]) for r in chunk),
                            migration_digests=digests, financial_policy=policy,
                            numeric_policy=numeric.policy_digest(entity_map),
                        )
                        self.state.begin_write(intent)
                        try:
                            with financial.protected_dispatch(policy is not None):
                                results = await self.dispatcher.dispatch_batch(
                                    run_id=active_run_id,
                                    connector=target,
                                    source_entity=src_name,
                                    entity=phase.entity,
                                    batch=send_table,
                                    mode=write_mode,
                                    id_field=tgt_schema.primary_key,
                                    external_id_field=tgt_schema.external_id_field,
                                )
                        except (
                            WriteDispatchError, TimeoutError, ConnectionError, UpstreamNetworkError,
                        ) as exc:
                            refused = (
                                isinstance(exc, WriteDispatchError)
                                and exc.confirmed_rejected_ids == intent.source_ids
                            )
                            # A credential failure pauses the entire destination session.
                            if isinstance(exc, CredentialExpiredError) or len(
                                mapping.for_target(phase.entity)
                            ) == 1:
                                if refused:
                                    self.state.reject_write(intent)
                                raise
                            # Settle the affected slice before trying independent siblings.
                            results = [
                                WriteOperationResult(
                                    source_id=sid, status="REJECTED",
                                    evidence=WriteEvidence.NOT_APPLIED, error="Write refused.",
                                ) if refused else uncertain_write(sid)
                                for sid in intent.source_ids
                            ]
                        results = checked_insert_results(
                            send_table, results, tgt_schema, list(chunk),
                        )
                        row_lookup = {str(r["__source_id"]): r for r in chunk}
                        results = self.state.settle_write(
                            intent,
                            results,
                            payloads={
                                r.source_id: row_lookup[r.source_id] if r.status == "SUCCEEDED"
                                else original_rows[r.source_id] for r in results
                            },
                            aliases=g_to_m,
                            compact_fields=compact if len(rows) > 5_000 else None,
                        )
                        q_events: list[dict[str, Any]] = []
                        chunk_succeeded = 0
                        for res in results:
                            if res.status == "SUCCEEDED" and res.target_id is not None:
                                chunk_succeeded += 1
                            else:
                                quarantined_or_blocked_counts[src_name] += 1
                                q_events.append(
                                    {
                                        "entity": src_name,
                                        "source_id": res.source_id,
                                        "error": "Financial write held." if policy else res.error,
                                    }
                                )

                        self.state.checkpoint_wal()
                        for qe in q_events:
                            self._emit(active_run_id, RunEventType.ROW_QUARANTINED, qe)
                        self._emit(
                            active_run_id,
                            RunEventType.BATCH_PROGRESS,
                            {
                                "entity": phase.entity,
                                "source_entity": src_name,
                                "mode": write_mode,
                                "succeeded": chunk_succeeded,
                                "total": len(chunk),
                            },
                        )
                    entity_rows_processed += len(rows)

                if history:
                    self.state.dispute_migrations(active_run_id, src_name, history)
                if quarantined_or_blocked_counts[src_name]:
                    for fk in tgt_schema.foreign_keys:
                        parent = parent_mapping(mapping, src_schema, entity_map, fk)
                        if parent is None:
                            continue
                        pairs = await _parent_alt_pairs(
                            child_src_schema=src_schema, child_entity_map=entity_map,
                            tgt_fk_field=fk.source_field, parent_src_name=parent.source_entity,
                        )
                        if pairs is not None:
                            self.state.save_repair_alternates(
                                active_run_id, src_name, fk.source_field, pairs,
                            )
                self.state.finish_source_check(active_run_id, src_name)
                execution.visited(self.state, active_run_id, src_name)
                if needs_patch_cache and patch_cache:
                    cached_rows_by_source[src_name] = patch_cache
                async with exec_done_lock:
                    exec_progress_state["done"] += 1
                    exec_progress_state["rows"] += entity_rows_processed
                    self._emit(
                        active_run_id,
                        RunEventType.PROGRESS_UPDATED,
                        {
                            "phase": "transferring",
                            "completed_tables": exec_progress_state["done"],
                            "total_tables": total_exec_tables,
                            "current_entity": src_name,
                            "rows_processed": exec_progress_state["rows"],
                        },
                    )

            async def _resolve_graph(
                members: list[WriteBatch], tables: dict[str, pa.Table],
                bindings: list[tuple[str, ...]],
            ) -> str | None:
                internal = {b.intent.source_entity: b.payloads for b in members}
                parents: dict[str, dict[str, str]] = {}
                lineage: dict[str, dict[str, str]] = {}
                for batch in members:
                    ent = batch.intent.target_entity
                    if not batch.payloads:
                        continue
                    schema = target_catalog.entities[ent]
                    child = batch.intent.source_entity
                    em = mapping.by_source(child)
                    assert em is not None
                    for fk in graph_relationships(schema, mapping, em):
                        field, parent = fk.source_field, fk.target_entity
                        parent_map = parent_mapping(mapping, source_catalog.entities[child], em, fk)
                        edge = f"Atomic graph blocked on parent {ent}.{field} -> {parent}"
                        if field not in tables[child].column_names:
                            if fk.nullable:
                                continue
                            return f"{edge}. Map the required relationship."
                        if parent_map is None:
                            if fk.nullable and all(
                                r[field] is None for r in batch.payloads.values()
                            ):
                                continue
                            return f"{edge}. Verify the source parent namespace."
                        src = parent_map.source_entity
                        if src not in lineage:
                            lineage[src] = self.state.get_hygiene_lineage_map(active_run_id, src)
                        parent_schema = target_catalog.entities[parent]
                        convert = None
                        if src not in internal and parent_schema.scalar_id_represents(
                            fk.target_field
                        ):
                            convert = identity_converter(
                                parent_schema.get_field(fk.target_field), schema.get_field(field),
                            )
                        if convert is not None and src not in parents:
                            parents[src] = self.state.verified_parent_keys(
                                active_run_id, src, parent,
                            )
                        aliases = lineage[src]
                        pairs = await _parent_alt_pairs(
                            child_src_schema=source_catalog.entities[batch.intent.source_entity],
                            child_entity_map=em, tgt_fk_field=field,
                            parent_src_name=src,
                        )
                        # An alternate lives in its own namespace, even if it equals a primary ID.
                        alternate = alternate_index(pairs, aliases)
                        values = []
                        for sid, row in batch.payloads.items():
                            raw = row[field]
                            if raw is None and fk.nullable:
                                values.append(None)
                                continue
                            if raw is None or not str(raw).strip():
                                return f"{edge}. Supply a valid parent reference."
                            ref = str(raw)
                            golden = (
                                alternate.get(ref) if alternate is not None
                                else aliases.get(ref, ref)
                            )
                            if src in internal:
                                value = WriteGroup.reference(
                                    src, golden, len(mapping.for_target(parent)) > 1,
                                ) if golden in internal[src] else None
                            elif convert is None:
                                return (
                                    f"{edge}.{fk.target_field}. The published parent ID cannot "
                                    "verify this destination field."
                                )
                            else:
                                value = parents[src].get(golden)
                            if not value or parent in held_graph_entities:
                                return (
                                    f"{edge}. Check the parent key, merged aliases and successful "
                                    "crosswalk before retrying the group."
                                )
                            bindings.append((
                                ent, sid, field, src, parent, fk.target_field, ref, golden, value,
                            ))
                            if convert is not None:
                                value = convert(value)
                                if value is None:
                                    return (
                                        f"{edge}.{fk.target_field}. The relationship field "
                                        "cannot preserve the published parent identity."
                                    )
                            row[field] = value
                            values.append(row[field])
                        table = tables[child]
                        tables[child] = table.set_column(
                            table.schema.get_field_index(field), field, pa.array(values),
                        )
                return None

            async def _run_atomic_phase(phase: ExecutionPhase) -> None:
                expected_sources = {
                    m.source_entity for m in mapping.entities
                    if m.target_entity in phase.cluster_entities
                }
                if {m.source_entity for m in phase.mappings} != expected_sources:
                    held_graph_entities.update(phase.cluster_entities)
                    return
                cluster_fn = getattr(target, "write_atomic_graph_cluster", None)
                if not callable(cluster_fn):
                    raise RuntimeError(
                        f"Target lacks write_atomic_graph_cluster for {phase.cluster_entities}"
                    )
                tables: dict[str, pa.Table] = {}
                members = []
                invalid_finances = False
                for emap in phase.mappings:
                    ent = emap.target_entity
                    t_schema = target_catalog.entities[ent]
                    s_schema = source_catalog.entities[emap.source_entity]
                    p_fk = t_schema.foreign_keys[0].source_field if t_schema.foreign_keys else None
                    chunks = [
                        self.transformer.transform_and_dedup(
                            source_table=c,
                            source_pk=s_schema.primary_key,
                            mapping=emap,
                            target_schema=t_schema,
                            parent_sort_field=p_fk,
                            preserve=identities[emap.source_entity].names,
                        )
                        async for c in _iter_clean_chunks(emap.source_entity, t_schema)
                    ]
                    non_empty = [c for c in chunks if c.num_rows > 0]
                    src = emap.source_entity
                    if non_empty:
                        tables[src] = pa.concat_tables(non_empty)
                    hygiene = hygiene_by_source.get(src)
                    rows = tables[src].to_pylist() if non_empty else []
                    if emap.financial_controls and rows:
                        for row in rows:
                            if not financial.canonicalize(row, emap, t_schema):
                                invalid_finances = True
                        tables[src] = pa.Table.from_pylist(rows, schema=tables[src].schema)
                    ids = tuple(row["__source_id"] for row in rows)
                    if any(not isinstance(sid, str) for sid in ids):
                        raise ValueError("Missing atomic source ID")
                    members.append(WriteBatch(
                        WriteIntent(
                            active_run_id, src, ent, "migration", ids,
                            financial_policy=financial.policy_digest(emap),
                            numeric_policy=numeric.policy_digest(emap),
                        ),
                        dict(zip(ids, rows, strict=True)),
                        hygiene.golden_to_merged if hygiene else {},
                    ))

                bindings: list[tuple[str, ...]] = []
                if invalid_finances:
                    reason = financial.INVALID
                elif any(quarantined_or_blocked_counts[b.intent.source_entity] for b in members):
                    reason = "Correct unsupported source identities before atomic dispatch."
                else:
                    reason = await _resolve_graph(members, tables, bindings)
                group = WriteGroup(tuple(members), tuple(bindings))
                cluster_batches: dict[str, pa.Table] = {}
                if not reason:
                    for entity, references in group.expected().items():
                        parts = [
                            tables[b.intent.source_entity] for b in members
                            if b.intent.target_entity == entity and b.intent.source_entity in tables
                        ]
                        if not parts:
                            continue
                        columns = parts[0].column_names
                        if any(set(t.column_names) != set(columns) for t in parts):
                            reason = "Atomic resource batches require the same supplied fields."
                            break
                        try:
                            table = pa.concat_tables(
                                [t.select(columns) for t in parts], promote_options="default",
                            )
                        except (pa.ArrowInvalid, pa.ArrowTypeError):
                            reason = "Verify compatible field types in the atomic resource batch."
                            break
                        cluster_batches[entity] = table.set_column(
                            table.schema.get_field_index("__source_id"), "__source_id",
                            pa.array(references, type=pa.string()),
                        )
                if reason:
                    self.state.block_group(group, reason)
                    held_graph_entities.update(phase.cluster_entities)
                elif self.state.begin_group(group):
                    try:
                        with financial.protected_dispatch(any(
                            m.financial_controls for m in phase.mappings
                        )):
                            response = await cluster_fn(
                                phase.cluster_entities, cluster_batches,
                                target_catalog=target_catalog, mapping=mapping,
                            )
                    except BatchAtomicFailureError as exc:
                        if exc.evidence is not WriteEvidence.NOT_APPLIED:
                            raise
                        response = {
                            entity: [
                                WriteOperationResult(
                                    source_id=sid, status="REJECTED", evidence=exc.evidence,
                                    status_code=exc.status_code, error="Atomic write refused.",
                                )
                                for sid in references
                            ]
                            for entity, references in group.expected().items()
                        }
                    settled = self.state.settle_group(group, response)
                    self.state.checkpoint_wal()
                    if any(r.status != "SUCCEEDED" for rs in settled.values() for r in rs):
                        held_graph_entities.update(phase.cluster_entities)

                for batch in members:
                    src = batch.intent.source_entity
                    self.state.finish_source_check(active_run_id, src)
                    execution.visited(self.state, active_run_id, src)
                    entity = batch.intent.target_entity
                    if entity in held_graph_entities:
                        quarantined_or_blocked_counts[src] += len(batch.payloads)
                        continue
                async with exec_done_lock:
                    exec_progress_state["done"] += len(members)
                    exec_progress_state["rows"] += sum(len(b.payloads) for b in members)
                    self._emit(
                        active_run_id,
                        RunEventType.PROGRESS_UPDATED,
                        {
                            "phase": "transferring",
                            "completed_tables": exec_progress_state["done"],
                            "total_tables": total_exec_tables,
                            "current_entity": phase.entity,
                            "rows_processed": exec_progress_state["rows"],
                        },
                    )

            async def _patch_mapping(phase: WritePhase, src: str) -> int:
                deferred = cached_rows_by_source.pop(src, {})
                patched_count = await execute_patches(
                    state=self.state, run_id=active_run_id, src=src,
                    deferred=phase.deferred_fk_fields, rows=deferred,
                    mapping=mapping, source=source_catalog, destination=target_catalog,
                    parent_pairs=_parent_alt_pairs, held=held_graph_entities,
                    dispatcher=self.dispatcher, target=target, chunk_size=chunk_size,
                    approved_merges=indexes.approved_merges,
                )
                execution.visited(self.state, active_run_id, src, deferred=deferred)
                return patched_count

            async def _guarded_wave_phase(phase: ExecutionPhase) -> None:
                async with wave_sem:
                    if phase.mode == "atomic_graph":
                        await _run_atomic_phase(phase)
                    elif phase.mode == "insert":
                        for em in phase.mappings:
                            await _run_insert_phase(phase, em)
                    else:
                        patched = {
                            em.source_entity: await _patch_mapping(phase, em.source_entity)
                            for em in phase.mappings
                        }
                        if count := sum(patched.values()):
                            summary: dict[str, Any] = {
                                "entity": phase.entity, "records_patched": count,
                            }
                            if len(patched) > 1:
                                summary["by_source"] = patched
                            self._emit(active_run_id, RunEventType.PASS2_PATCHED, summary)

            for wave in _split_phases_into_waves(phases):
                if len(wave) == 1:
                    await _guarded_wave_phase(wave[0])
                    if wave[0].mode == "patch" and self.state.incomplete_patches(
                        active_run_id, wave[0].entity,
                    ):
                        break
                else:
                    await _gather_or_cancel_all(_guarded_wave_phase(p) for p in wave)
        finally:
            async with duck_write_lock:
                await asyncio.to_thread(stage_con.close)

        # --- Stage 5: Post-Migration Parity Reconciliation & Final State ---
        reconcile_report = await self.reconciler.reconcile(
            run_id=active_run_id,
            mapping=mapping,
            target_catalog=target_catalog,
            target_connector=target,
            expected_source_tables={},
            execution=execution.execution_status(self.state, active_run_id, mapping),
            raw_source_counts=raw_source_counts,
            merged_duplicate_counts=merged_duplicate_counts,
            quarantined_or_blocked_counts=quarantined_or_blocked_counts,
            identity_issues={w["entity"]: w["reason"] for w in entity_warnings},
            excluded_by_rule_counts=excluded_by_rule_counts,
            ledger=self.ledger,
            state_store=self.state,
        )

        counts = self.state.count_record_statuses(active_run_id)
        quarantined_cnt = counts.get(RecordStatus.QUARANTINED.value, 0)
        blocked_cnt = counts.get(RecordStatus.BLOCKED_ON_PARENT.value, 0)
        succeeded_cnt = counts.get(RecordStatus.SUCCEEDED.value, 0)

        final_state = self._finish_execution(
            active_run_id, reconcile_report, counts,
            source_catalog.system_name, target_catalog.system_name,
        )

        return MigrationResult(
            run_id=active_run_id,
            state=final_state,
            plan=plan,
            merge_proposals=all_proposals,
            blast_radius=blast_report,
            reconciliation=reconcile_report,
            quarantined_count=quarantined_cnt,
            blocked_count=blocked_cnt,
            succeeded_count=succeeded_cnt,
            sequence_gap_warnings=SequenceGuard.rollback_sequence_warnings(
                blast_report.sequence_findings
            ),
        )

    def _finish_execution(
        self, active_run_id: str, reconcile_report: ReconciliationReport, counts: dict[str, int],
        source_name: str, target_name: str,
    ) -> RunState:
        """One completion decision and event contract for migration, resume and Gate 4."""
        quarantined_cnt = counts.get(RecordStatus.QUARANTINED.value, 0)
        blocked_cnt = counts.get(RecordStatus.BLOCKED_ON_PARENT.value, 0)
        if (
            quarantined_cnt > 0 or blocked_cnt > 0 or self.state.unresolved_writes(active_run_id)
            or self.state.incomplete_patches(active_run_id)
            or self.state.incomplete_repairs(active_run_id)
        ):
            final_state = RunState.QUARANTINE_REVIEW
        elif reconcile_report.can_complete:
            final_state = RunState.COMPLETED
        else:
            final_state = RunState.FAILED

        parity_error_detail: dict[str, str] | None = (
            _build_parity_error_detail(reconcile_report)
            if final_state == RunState.FAILED
            else None
        )

        self.state.upsert_run(
            run_id=active_run_id,
            state=final_state,
            source_name=source_name,
            target_name=target_name,
            error_detail=parity_error_detail,
            clear_error_detail=final_state == RunState.COMPLETED,
        )
        checks = {
            e.source_entity: [c.model_dump(mode="json") for c in e.financial_checks]
            for e in reconcile_report.entities if e.financial_checks
        }
        snapshot: dict[str, Any] = {"report_revision": reconcile_report.report_revision}
        if checks:
            snapshot["financial_snapshot"] = compute_artifact_hash(reconcile_report)
        if reconcile_report.numeric_evidence_version:
            snapshot["numeric_evidence_version"] = reconcile_report.numeric_evidence_version
        issues = {
            e.source_entity: [issue.model_dump(mode="json") for issue in e.check_issues]
            for e in reconcile_report.entities if e.check_issues
        }
        self._emit(
            active_run_id,
            RunEventType.PARITY_VERIFIED,
            {
                "verification_status": reconcile_report.verification_status,
                **snapshot,
                **({"check_issues": issues} if issues else {}),
                **({"financial_checks": checks} if checks else {}),
                "execution_status": reconcile_report.execution_status,
                "passed": bool(reconcile_report.passed and final_state == RunState.COMPLETED),
                "state": final_state.value,
            },
        )
        if final_state == RunState.COMPLETED:
            self._emit(
                active_run_id,
                RunEventType.RUN_COMPLETED,
                {"state": RunState.COMPLETED.value, "execution_status": "COMPLETE", **snapshot},
            )
        elif parity_error_detail is not None:
            self._emit(active_run_id, RunEventType.RUN_FAILED, {**parity_error_detail, **snapshot})

        return final_state

    def record_blocked_rollback(
        self, run_id: str, detail: dict[str, str], pending: int, warnings: list[str]
    ) -> MigrationResult:
        """Persist a non-retryable refusal without starting compensation."""
        info = self.state.get_run_info(run_id)
        state = self.state.get_run_state(run_id) or RunState.COMPLETED
        if state in {RunState.ROLLING_BACK, RunState.ROLLED_BACK}:
            state = RunState.FAILED
        self.state.upsert_run(
            run_id=run_id,
            state=state,
            source_name=info["source_name"] if info else "source",
            target_name=info["target_name"] if info else "target",
            error_detail=detail,
        )
        return MigrationResult(
            run_id=run_id,
            state=state,
            total_wal_count=pending,
            failed_count=pending + self.state.dispatching_count(run_id),
            error_message=detail["plain_english_reason"],
            sequence_gap_warnings=warnings,
        )

    async def rollback(
        self,
        *,
        run_id: str,
        target: ProtocolConnector,
        mapping: MappingSpec,
        confirm_sequence_gaps: bool = True,
    ) -> MigrationResult:
        """Execute fast reverse-wave, idempotent, chunk-checkpointed WAL compensation."""
        blast_artifact = self.ledger.get_gate_artifact(run_id, GateName.EXECUTION_APPROVAL)
        seq_warnings: list[str] = []
        if blast_artifact is not None:
            blast_report = BlastRadiusReport.model_validate(blast_artifact["payload"])
            seq_warnings = SequenceGuard.rollback_sequence_warnings(blast_report.sequence_findings)

        prev_state = self.state.get_run_state(run_id) or RunState.COMPLETED
        entries, blocker = self.state.rollback_preflight(run_id)
        total_pending = len(entries)
        if blocker:
            return self.record_blocked_rollback(run_id, blocker, total_pending, seq_warnings)
        if seq_warnings and not confirm_sequence_gaps:
            return MigrationResult(
                run_id=run_id,
                state=prev_state,
                sequence_gap_warnings=seq_warnings,
            )

        if entries:
            entities = {entry.target_entity for entry in entries}
            original = self.state.destinations(run_id)
            try:
                live = await live_destinations(target, entities)
            except Exception:
                live = {}
            if any(name not in live or original.get(name) != live[name] for name in entities):
                return self.record_blocked_rollback(
                    run_id, self.state.identity_blocker(), total_pending, seq_warnings,
                )

        run_info = self.state.get_run_info(run_id)
        src_name_label = str(run_info["source_name"]) if run_info else "source"
        tgt_name_label = str(run_info["target_name"]) if run_info else "target"
        restore_state = (
            prev_state if prev_state != RunState.ROLLING_BACK else RunState.COMPLETED
        )
        self.state.upsert_run(
            run_id=run_id,
            state=RunState.ROLLING_BACK,
            source_name=src_name_label,
            target_name=tgt_name_label,
            clear_error_detail=True,
        )

        if total_pending == 0:
            self.state.upsert_run(
                run_id=run_id,
                state=RunState.ROLLED_BACK,
                source_name=src_name_label,
                target_name=tgt_name_label,
                clear_error_detail=True,
            )
            self._emit(
                run_id,
                RunEventType.ROLLBACK_COMPLETED,
                {"compensated_count": 0, "total_count": 0},
            )
            return MigrationResult(
                run_id=run_id,
                state=RunState.ROLLED_BACK,
                compensated_count=0,
                total_wal_count=0,
                sequence_gap_warnings=seq_warnings,
            )

        # Resolve reverse dependency wave order (children before parents)
        rollback_order: list[str] = []
        schema_artifact = self.ledger.get_gate_artifact(run_id, GateName.SCHEMA_APPROVAL)
        if schema_artifact is not None:
            plan_payload = schema_artifact["payload"].get("plan") or {}
            rollback_order = [str(e) for e in plan_payload.get("rollback_order", []) if e]

        patch_by_entity: dict[str, list[WALEntry]] = {}
        insert_by_entity: dict[str, list[WALEntry]] = {}
        entity_fallback_order: list[str] = []
        for entry in entries:
            if entry.action == WALAction.PATCH_CYCLE_FK:
                patch_by_entity.setdefault(entry.target_entity, []).append(entry)
            elif entry.action == WALAction.CREATED:
                insert_by_entity.setdefault(entry.target_entity, []).append(entry)
                if entry.target_entity not in entity_fallback_order:
                    entity_fallback_order.append(entry.target_entity)

        ordered_delete_entities = list(dict.fromkeys(
            e for e in rollback_order if e in insert_by_entity
        ))
        for e in entity_fallback_order:
            if e not in ordered_delete_entities:
                ordered_delete_entities.append(e)

        ordered_patch_entities = list(patch_by_entity.keys())
        total_tables = max(1, len(ordered_patch_entities) + len(ordered_delete_entities))
        compensated = 0
        failed_errors: dict[str, str] = {}
        completed_tables = 0

        def _emit_rollback_progress(current_entity: str) -> None:
            self._emit(
                run_id,
                RunEventType.PROGRESS_UPDATED,
                {
                    "phase": "rolling_back",
                    "completed_tables": completed_tables,
                    "total_tables": total_tables,
                    "current_entity": current_entity,
                    "rows_processed": compensated,
                    "total_rows": total_pending,
                },
            )

        async def reverse_entity(ent: str, entries: list[WALEntry], *, patch: bool) -> bool:
            by_id: dict[str, list[WALEntry]] = {}
            fields: dict[str, dict[str, Any]] = {}
            for entry in entries:
                by_id.setdefault(entry.target_id, []).append(entry)
                if patch:
                    fields.setdefault(entry.target_id, {}).update(dict.fromkeys(entry.patch_fields))
            mapped = mapping.by_target(ent)

            def register(ids: list[str]) -> None:
                self.state.begin_compensation([e for tid in ids for e in by_id[tid]])

            def settle(receipts: list[CompensationReceipt]) -> None:
                nonlocal compensated
                compensated += self.state.settle_compensation(
                    [e for r in receipts for e in by_id[r.target_id]], receipts,
                    mapped.source_entity if mapped else None,
                )
                _emit_rollback_progress(ent)

            before = compensated
            with compensation_scope(original[ent]):
                result = await call_compensate_batch(
                    target, ent, action="patch_null" if patch else "delete",
                    target_ids=list(by_id), patch_fields_by_id=fields if patch else None,
                    before_dispatch=register, settle=settle,
                )
            failed_errors.update(result.failed_errors)
            return not failed_errors and compensated - before == len(entries)

        try:
            # Every reference clear gates every delete. Children gate their parents.
            for ent in ordered_patch_entities:
                if not await reverse_entity(ent, patch_by_entity[ent], patch=True):
                    break
                completed_tables += 1
                _emit_rollback_progress(ent)
            else:
                for ent in ordered_delete_entities:
                    if not await reverse_entity(ent, insert_by_entity[ent], patch=False):
                        break
                    completed_tables += 1
                    _emit_rollback_progress(ent)
        except Exception:
            # Ledger failures leave the registered dispatch in place for review.
            failed_errors[""] = "Undo interrupted. Check the destination and local storage."

        self.state.checkpoint_wal()
        remaining, blocker = self.state.rollback_preflight(run_id)
        if remaining or failed_errors or blocker or compensated != total_pending:
            if blocker:
                detail = blocker
            else:
                detail = {
                    "code": "ROLLBACK_PARTIAL",
                    "title": "Undo paused before finishing",
                    "plain_english_reason": (
                        f"Reversed {compensated} of {total_pending} records. "
                        "Check destination operation support and permissions before retrying Undo."
                    ),
                    "suggested_fix": "Resolve the refusal or missing operation before retrying.",
                    "technical_detail": next(iter(failed_errors.values()), "Incomplete Undo"),
                }
            self.state.upsert_run(
                run_id=run_id,
                state=restore_state,
                source_name=src_name_label,
                target_name=tgt_name_label,
                error_detail=detail,
            )
            return MigrationResult(
                run_id=run_id,
                state=restore_state,
                compensated_count=compensated,
                total_wal_count=total_pending,
                failed_count=len(remaining),
                error_message=detail["plain_english_reason"],
                sequence_gap_warnings=seq_warnings,
            )

        self.state.upsert_run(
            run_id=run_id,
            state=RunState.ROLLED_BACK,
            source_name=src_name_label,
            target_name=tgt_name_label,
            clear_error_detail=True,
        )
        self._emit(
            run_id,
            RunEventType.ROLLBACK_COMPLETED,
            {"compensated_count": compensated, "total_count": total_pending},
        )
        return MigrationResult(
            run_id=run_id,
            state=RunState.ROLLED_BACK,
            compensated_count=compensated,
            total_wal_count=total_pending,
            failed_count=0,
            sequence_gap_warnings=seq_warnings,
        )

    async def propose_self_heal(
        self,
        *,
        run_id: str,
        target_catalog: SchemaCatalog,
        mapping: MappingSpec,
    ) -> SelfHealPlan:
        """Synthesize metadata-only quarantine repair proposals and emit SELF_HEAL_PROPOSED."""
        plan = await self.self_healer.propose_repairs(
            run_id=run_id,
            target_catalog=target_catalog,
            mapping=mapping,
            state_store=self.state,
            ledger=self.ledger,
        )
        self._emit_once(
            run_id,
            RunEventType.SELF_HEAL_PROPOSED,
            {
                "proposal_count": len(plan.proposals),
                "artifact_hash": plan.artifact_hash,
            },
            match_keys=("artifact_hash",),
        )
        return plan

    async def apply_self_heal(
        self,
        *,
        run_id: str,
        target: ProtocolConnector,
        target_catalog: SchemaCatalog,
        mapping: MappingSpec,
        auto_approve: bool = False,
    ) -> dict[str, int]:
        """Replay Gate-4-approved repaired rows (max 1 repair attempt per record)."""
        if self.state.has_undo_attempt(run_id) or self.state.get_run_state(run_id) in (
            RunState.ROLLING_BACK, RunState.ROLLED_BACK,
        ):
            raise PermissionError("Review Undo history before repair.")
        original = self.state.destinations(run_id)
        if self.state.disputed_publication(run_id, original):
            raise PermissionError("Review disputed destination identities before repair.")
        if original and (
            await live_destinations(target, set(original)) != original
            or destination_identities(target, target_catalog, set(original)) != original
        ):
            raise PermissionError("Review changed destination identity before repair.")
        summary = await self.self_healer.apply_repairs(
            run_id=run_id,
            target=target,
            target_catalog=target_catalog,
            mapping=mapping,
            state_store=self.state,
            ledger=self.ledger,
            auto_approve=auto_approve,
        )

        if (
            self.state.unresolved_writes(run_id) or self.state.incomplete_repairs(run_id)
            or self.state.incomplete_patches(run_id) or self.state.repair_conflicts(run_id)
            or self.state.count_record_statuses(run_id).keys() - {RecordStatus.SUCCEEDED}
        ):
            return summary

        # Use the actual post-approval exclusions and merge vetoes, including Gate 2
        # overrides. A subset of published records cannot define the expected population.
        hygiene = self.ledger.get_gate_artifact(run_id, GateName.HYGIENE_APPROVAL)
        if not hygiene or hygiene["payload"].get("entity_warnings"):
            return summary
        if (
            compute_artifact_hash(hygiene["payload"]) != hygiene["artifact_hash"]
            or not self.ledger.has_valid_approval(
                run_id=run_id, gate=GateName.HYGIENE_APPROVAL,
                expected_hash=hygiene["artifact_hash"],
            )
        ):
            raise PermissionError("Review changed hygiene evidence before final verification.")
        raw_source_counts = hygiene["payload"]["raw_counts"]
        excluded_by_rule_counts = hygiene["payload"]["excluded_by_rule"]
        merged_duplicate_counts = hygiene["payload"]["merged_duplicates"].copy()
        with self.state._lock:
            merged_duplicate_counts.update(self.state.conn.execute(
                "SELECT source,merged FROM execution_scopes WHERE run_id=?", (run_id,),
            ))
        reconcile_report = await self.reconciler.reconcile(
            run_id=run_id,
            mapping=mapping,
            target_catalog=target_catalog,
            target_connector=target,
            expected_source_tables={},
            execution=execution.execution_status(self.state, run_id, mapping),
            raw_source_counts=raw_source_counts,
            merged_duplicate_counts=merged_duplicate_counts,
            quarantined_or_blocked_counts={},
            excluded_by_rule_counts=excluded_by_rule_counts,
            ledger=self.ledger,
            state_store=self.state,
        )

        counts = self.state.count_record_statuses(run_id)
        info = self.state.get_run_info(run_id) or {}
        self._finish_execution(
            run_id, reconcile_report, counts, info.get("source_name", "source"),
            info.get("target_name", target_catalog.system_name),
        )
        return summary


def _build_parity_error_detail(reconcile_report: Any) -> dict[str, str]:
    if reconcile_report.execution_status == "INCOMPLETE":
        return execution.failure_detail()
    failures = [
        f"{entity.source_entity} to {entity.target_entity} / {issue.message}"
        for entity in reconcile_report.entities for issue in entity.check_issues
        if issue.observation == "FAILED" or issue.retained_from
    ]
    if failures:
        return {
            "code": "PARITY_CHECK_FAILED",
            "title": "Destination verification requires review",
            "plain_english_reason": " ".join(failures),
            "suggested_fix": (
                "Review the affected destination values and read access, then recheck the run."
            ),
            "technical_detail": " ".join(failures),
        }
    mismatched = [
        f"{er.target_entity} (expected {er.expected_target_rows}, found {er.actual_target_rows}"
        + (", repeated destination IDs)" if er.repeated_destination_ids else ")")
        for er in getattr(reconcile_report, "entities", [])
        if not er.passed and er.actual_target_rows is not None
    ]
    return {
        "code": "PARITY_CHECK_FAILED",
        "title": "Destination verification did not match",
        "plain_english_reason": (
            "Post-transfer verification found inconsistent destination evidence on "
            + (", ".join(mismatched) if mismatched else "one or more tables")
            + "."
        ),
        "suggested_fix": (
            "Review your destination records or Step 2 field matches, then click Retry Transfer."
        ),
        "technical_detail": "; ".join(mismatched) or "reconcile_report.passed=False",
    }
