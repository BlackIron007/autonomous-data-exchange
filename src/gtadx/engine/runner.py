"""Resumable MigrationRunner orchestrating HITL gates, hygiene, cycle-breaking, and WAL."""

from __future__ import annotations

import asyncio
import json
import logging
import uuid
from typing import Any

import httpx
import pyarrow as pa
from pydantic import BaseModel, Field

from gtadx.connectors.base import (
    CredentialExpiredError,
    LazyDescribingConnector,
    ProtocolConnector,
)
from gtadx.connectors.http_resilience import UpstreamNetworkError
from gtadx.engine.bulk_resilience import BulkDispatcher
from gtadx.engine.events import EventBus, RunEvent, RunEventType
from gtadx.engine.planner import CycleBreakingPlanner, MigrationPlan
from gtadx.engine.reconcile import ParityReconciler, ReconciliationReport
from gtadx.engine.self_heal import QuarantineSelfHealer, SelfHealPlan
from gtadx.engine.state import RecordStatus, StateStore, WALAction
from gtadx.engine.transform import (
    DuckDBTransformer,
    _mask_pii_fields,
    pad_missing_source_fields,
)
from gtadx.hitl.gates import (
    GateDecisionType,
    GateName,
    RunState,
    compute_artifact_hash,
)
from gtadx.hitl.ledger import HITLLedger
from gtadx.hygiene.dedup import GoldenRecordDeduplicator, HygieneOutput, MergeProposal
from gtadx.hygiene.normalize import (
    cleanse_table,
    format_auto_clean_summary,
    standardize_table_for_mapping,
)
from gtadx.hygiene.rule_compiler import BusinessRuleEngine, BusinessRuleSpec
from gtadx.preflight.blast_radius import BlastRadiusAnalyzer, BlastRadiusReport
from gtadx.preflight.sequence_guard import SequenceGuard
from gtadx.schema.ai_mapper import infer_identity_fields
from gtadx.schema.ir import MappingSpec, SchemaCatalog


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
    sequence_gap_warnings: list[str] = Field(default_factory=list)


def redact_proposals_for_ui(proposals: list[MergeProposal]) -> list[dict[str, Any]]:
    """Serialize MergeProposals with sensitive PII masked in before_records and golden_record."""
    out: list[dict[str, Any]] = []
    for p in proposals:
        d = p.model_dump(mode="json")
        if d.get("before_records"):
            d["before_records"] = [_mask_pii_fields(r) for r in d["before_records"]]
        if d.get("golden_record"):
            d["golden_record"] = _mask_pii_fields(d["golden_record"])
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
    mapping_payload = mapping.model_dump(mode="json")
    for entity_mapping in mapping_payload.get("entities", []):
        if isinstance(entity_mapping, dict):
            entity_mapping.pop("business_rules", None)
            entity_mapping.pop("excluded_cluster_ids", None)
    return {
        "source_catalog": source_catalog.model_dump(mode="json"),
        "target_catalog": target_catalog.model_dump(mode="json"),
        "mapping": mapping_payload,
        "plan": plan.model_dump(mode="json"),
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
            {cid for em in mapping.entities for cid in em.excluded_cluster_ids}
        ),
        "auto_clean_counts": auto_clean_counts,
        "auto_clean_summary": format_auto_clean_summary(
            auto_clean_counts, duplicate_groups=active_proposal_count
        ),
        "applied_rules": {
            em.source_entity: em.business_rules for em in mapping.entities if em.business_rules
        },
        "entity_warnings": list(entity_warnings or []),
        "proposals": redact_proposals_for_ui(proposals),
    }


class MigrationRunner:
    """Orchestrates end-to-end relational migrations with resumable HITL gates and WAL."""

    def __init__(
        self,
        state_store: StateStore,
        *,
        dispatcher: BulkDispatcher | None = None,
        event_bus: EventBus | None = None,
        self_healer: QuarantineSelfHealer | None = None,
    ) -> None:
        self.state = state_store
        self.ledger = HITLLedger(state_store.conn, lock=state_store._lock)
        self.planner = CycleBreakingPlanner()
        self.deduplicator = GoldenRecordDeduplicator()
        self.transformer = DuckDBTransformer()
        self.blast_analyzer = BlastRadiusAnalyzer()
        self.reconciler = ParityReconciler()
        self.dispatcher = dispatcher or BulkDispatcher()
        self.event_bus = event_bus or EventBus()
        self.self_healer = self_healer or QuarantineSelfHealer(dispatcher=self.dispatcher)

    def _emit(
        self,
        run_id: str,
        event_type: RunEventType,
        payload: dict[str, Any] | None = None,
    ) -> RunEvent:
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
        except CredentialExpiredError as exc:
            run_info = self.state.get_run_info(active_run_id)
            if run_info:
                source_label = str(run_info.get("source_name") or source_label)
                target_label = str(run_info.get("target_name") or target_label)
            self.state.upsert_run(
                run_id=active_run_id,
                state=RunState.FAILED,
                source_name=source_label,
                target_name=target_label,
                session_id=session_id,
            )
            self._emit(
                active_run_id,
                RunEventType.CREDENTIAL_EXPIRED,
                {
                    "error": str(exc),
                    "plain_english_reason": (
                        "Your connection session or credentials expired during transfer. "
                        "Re-authenticate or update your connection, then resume."
                    ),
                    "profile_name": exc.profile_name,
                    "reauth_required": True,
                },
            )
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
        # --- Stage 1: DISCOVERING -> Gate 1 (SCHEMA_APPROVAL) ---
        self.state.upsert_run(
            run_id=active_run_id,
            state=RunState.DISCOVERING,
            source_name="source",
            target_name="target",
            session_id=session_id,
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
        if isinstance(target, LazyDescribingConnector):
            tgt_needed = [
                em.target_entity
                for em in mapping.entities
                if em.target_entity in target_catalog.entities
                and not target_catalog.entities[em.target_entity].is_described
            ]
            if tgt_needed:
                await target.describe_entities(tgt_needed)
                target_catalog = await target.discover_schema()
        side_effects = await target.inspect_side_effects()
        target_entities = [em.target_entity for em in mapping.entities]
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

        schema_artifact = build_schema_gate_artifact(source_catalog, target_catalog, mapping, plan)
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

        # --- Stage 2: PROFILING (Normalize & Golden-Record Dedup) -> Gate 2 ---
        self.state.upsert_run(
            run_id=active_run_id,
            state=RunState.PROFILING,
            source_name=source_catalog.system_name,
            target_name=target_catalog.system_name,
        )
        hygiene_by_source: dict[str, HygieneOutput] = {}
        cleansed_by_source: dict[str, pa.Table] = {}
        fuzzy_cfg_by_source: dict[str, tuple[list[str], str | None, float, str]] = {}
        raw_source_counts: dict[str, int] = {}
        excluded_by_rule_counts: dict[str, int] = {}
        merged_duplicate_counts: dict[str, int] = {}
        total_clean_counts = {
            "country_standardized": 0,
            "numeric_cleaned": 0,
            "dates_standardized": 0,
        }
        all_proposals: list[MergeProposal] = []
        entity_warnings: list[dict[str, str]] = []
        rule_engine = BusinessRuleEngine()
        read_sem = asyncio.Semaphore(6)

        async def _safe_read_source(src_name: str) -> tuple[str, pa.Table | None, str | None]:
            async with read_sem:
                try:
                    tbl = await _read_all_batches(source, src_name)
                    return src_name, tbl, None
                except CredentialExpiredError:
                    raise
                except (httpx.HTTPStatusError, UpstreamNetworkError) as exc:
                    msg = f"Could not read source table {src_name!r}: {exc}"
                    logging.getLogger(__name__).warning(msg)
                    return src_name, None, msg
                except Exception as exc:
                    msg = f"Skipped restricted or unreadable table {src_name!r}: {exc}"
                    logging.getLogger(__name__).warning(msg)
                    return src_name, None, msg

        source_read_results = await asyncio.gather(
            *(_safe_read_source(em.source_entity) for em in mapping.entities)
        )
        raw_by_source: dict[str, pa.Table | None] = {}
        for s_name, raw_tbl, warn_msg in source_read_results:
            raw_by_source[s_name] = raw_tbl
            if warn_msg:
                entity_warnings.append({"entity": s_name, "reason": warn_msg})

        for entity_map in mapping.entities:
            src_name = entity_map.source_entity
            src_schema = source_catalog.entities[src_name]
            tgt_schema = target_catalog.entities.get(entity_map.target_entity)
            raw_tbl = raw_by_source.get(src_name)
            if raw_tbl is None:
                raw_source_counts[src_name] = 0
                excluded_by_rule_counts[src_name] = 0
                merged_duplicate_counts[src_name] = 0
                continue

            raw_tbl = pad_missing_source_fields(raw_tbl, src_schema)
            raw_source_counts[src_name] = raw_tbl.num_rows
            if tgt_schema is not None:
                raw_tbl, ent_clean_counts = standardize_table_for_mapping(
                    raw_tbl,
                    mapping=entity_map,
                    target_schema=tgt_schema,
                    source_schema=src_schema,
                )
                for k, v in ent_clean_counts.items():
                    total_clean_counts[k] = total_clean_counts.get(k, 0) + v
            excluded_cnt = 0
            if entity_map.business_rules:
                rules = [BusinessRuleSpec.model_validate(r) for r in entity_map.business_rules]
                raw_tbl, excluded_cnt = rule_engine.apply_rules(table=raw_tbl, rules=rules)
            excluded_by_rule_counts[src_name] = excluded_cnt
            target_to_source = {
                fm.target_field: fm.source_field for fm in entity_map.field_mappings
            }
            if entity_map.fuzzy_match_fields:
                resolved_fuzzy_fields = [
                    target_to_source.get(f, f)
                    for f in entity_map.fuzzy_match_fields
                    if target_to_source.get(f, f) in raw_tbl.column_names
                ]
                resolved_blocking = (
                    target_to_source.get(
                        entity_map.fuzzy_blocking_key, entity_map.fuzzy_blocking_key
                    )
                    if entity_map.fuzzy_blocking_key
                    else None
                )
            else:
                inferred = infer_identity_fields(src_schema)
                resolved_fuzzy_fields = [
                    f for f in inferred["fuzzy_match_fields"] if f in raw_tbl.column_names
                ]
                resolved_blocking = (
                    inferred["blocking_key"]
                    if inferred["blocking_key"] in raw_tbl.column_names
                    else None
                )
            hints = {
                f.name: f.semantic_hint for f in src_schema.fields if f.semantic_hint is not None
            }
            cleansed = cleanse_table(
                raw_tbl,
                semantic_hints=hints,
                match_columns=resolved_fuzzy_fields or None,
            )
            cleansed_by_source[src_name] = cleansed
            fuzzy_cfg_by_source[src_name] = (
                resolved_fuzzy_fields,
                resolved_blocking,
                entity_map.fuzzy_threshold,
                src_schema.primary_key,
            )
            excluded_set = set(entity_map.excluded_cluster_ids)
            dedup_out = self.deduplicator.deduplicate(
                entity=src_name,
                table=cleansed,
                primary_key=src_schema.primary_key,
                fuzzy_fields=resolved_fuzzy_fields,
                blocking_field=resolved_blocking,
                threshold=entity_map.fuzzy_threshold,
                excluded_cluster_ids=excluded_set or None,
            )
            hygiene_by_source[src_name] = dedup_out
            merged_duplicate_counts[src_name] = (
                dedup_out.input_row_count - dedup_out.output_row_count
            )
            all_proposals.extend(dedup_out.proposals)
            self.state.record_hygiene_lineage(
                run_id=active_run_id,
                entity=src_name,
                golden_to_merged=dedup_out.golden_to_merged,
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

        # Also honor any excluded_cluster_ids passed via Gate 2 approve policy_overrides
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
                if src_name not in cleansed_by_source:
                    continue
                combined_excl = set(em.excluded_cluster_ids) | override_excluded
                f_fields, blk, thresh, src_pk = fuzzy_cfg_by_source[src_name]
                re_dedup = self.deduplicator.deduplicate(
                    entity=src_name,
                    table=cleansed_by_source[src_name],
                    primary_key=src_pk,
                    fuzzy_fields=f_fields,
                    blocking_field=blk,
                    threshold=thresh,
                    excluded_cluster_ids=combined_excl,
                )
                hygiene_by_source[src_name] = re_dedup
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
            src_name: h.output_row_count for src_name, h in hygiene_by_source.items()
        }
        blast_report = self.blast_analyzer.analyze(
            target_catalog=target_catalog,
            mapping=mapping,
            estimated_row_counts=estimated_counts,
            extra_side_effects=side_effects,
        )

        # Prepare transformed Arrow batches sorted by parent ID to avoid lock contention.
        prepared_batches: dict[str, pa.Table] = {}
        for entity_map in mapping.entities:
            src_name = entity_map.source_entity
            tgt_name = entity_map.target_entity
            h_out = hygiene_by_source.get(src_name)
            if h_out is None or h_out.cleaned_table.num_rows == 0:
                continue
            src_schema = source_catalog.entities[src_name]
            tgt_schema = target_catalog.entities[tgt_name]
            parent_fk_field = (
                tgt_schema.foreign_keys[0].source_field if tgt_schema.foreign_keys else None
            )
            prepared_batches[tgt_name] = self.transformer.transform_and_dedup(
                source_table=h_out.cleaned_table,
                source_pk=src_schema.primary_key,
                mapping=entity_map,
                target_schema=tgt_schema,
                parent_sort_field=parent_fk_field,
            )

        paused = self._check_or_auto_approve(
            run_id=active_run_id,
            gate=GateName.EXECUTION_APPROVAL,
            paused_state=RunState.AWAITING_EXECUTION_APPROVAL,
            artifact_payload=blast_report.model_dump(mode="json"),
            auto_approve=auto_approve,
        )
        if paused is not None:
            paused.plan = plan
            paused.merge_proposals = all_proposals
            paused.blast_radius = blast_report
            return paused

        # --- Stage 4: EXECUTING (Cycle-Broken Two-Phase Load + Quarantine Cascade) ---
        self.state.upsert_run(
            run_id=active_run_id,
            state=RunState.EXECUTING,
            source_name=source_catalog.system_name,
            target_name=target_catalog.system_name,
        )

        # Cache Phase 1 source rows keyed by (target_entity, golden_source_id) for Phase 2 PATCH.
        cached_rows_by_target: dict[str, dict[str, dict[str, Any]]] = {}
        quarantined_or_blocked_counts: dict[str, int] = {
            em.source_entity: 0 for em in mapping.entities
        }
        expected_written_for_reconcile: dict[str, pa.Table] = {}

        for phase in plan.phases:
            entity_map = mapping.by_target(phase.entity)
            if entity_map is None:
                continue
            tgt_schema = target_catalog.entities[phase.entity]
            src_name = entity_map.source_entity
            h_out = hygiene_by_source.get(src_name)

            if phase.mode == "insert":
                batch = prepared_batches.get(phase.entity)
                if batch is None or batch.num_rows == 0:
                    continue

                rows = batch.to_pylist()
                cached_rows_by_target[phase.entity] = {str(r["__source_id"]): dict(r) for r in rows}

                sendable_rows: list[dict[str, Any]] = []
                already_succeeded_rows: list[dict[str, Any]] = []
                deferred_set = set(phase.deferred_fk_fields)

                for row in rows:
                    raw_row = dict(row)
                    golden_sid = str(row["__source_id"])
                    if (
                        self.state.get_record_status(active_run_id, src_name, golden_sid)
                        == RecordStatus.SUCCEEDED
                    ):
                        already_succeeded_rows.append(raw_row)
                        continue
                    # Check non-deferred FK edges for parent quarantine/block before calling target!
                    blocked_reason: str | None = None
                    for fk in tgt_schema.foreign_keys:
                        if fk.source_field in deferred_set:
                            continue
                        raw_parent_ref = row.get(fk.source_field)
                        if raw_parent_ref is None:
                            continue
                        parent_map = mapping.by_target(fk.target_entity)
                        if parent_map is None:
                            continue
                        parent_src_entity = parent_map.source_entity
                        resolved_parent_golden = self.state.resolve_golden_source_id(
                            active_run_id, parent_src_entity, str(raw_parent_ref)
                        )
                        parent_status = self.state.get_record_status(
                            active_run_id, parent_src_entity, resolved_parent_golden
                        )
                        if parent_status in {
                            RecordStatus.QUARANTINED,
                            RecordStatus.BLOCKED_ON_PARENT,
                            RecordStatus.REJECTED,
                        }:
                            blocked_reason = (
                                f"Blocked on parent {fk.target_entity} "
                                f"(source_id={resolved_parent_golden}, "
                                f"status={parent_status.value})"
                            )
                            break

                        # Translate source FK ID -> minted target surrogate ID via key_map.
                        target_parent_id = self.state.lookup_target_id(
                            active_run_id, parent_src_entity, str(raw_parent_ref)
                        )
                        if target_parent_id is not None:
                            row[fk.source_field] = _coerce_fk_value(
                                target_parent_id, tgt_schema, fk.source_field
                            )

                    if blocked_reason is not None:
                        self.state.set_record_state(
                            run_id=active_run_id,
                            entity=src_name,
                            source_id=golden_sid,
                            status=RecordStatus.BLOCKED_ON_PARENT,
                            error_message=blocked_reason,
                            payload=raw_row,
                        )
                        quarantined_or_blocked_counts[src_name] += 1
                        continue

                    # Null out deferred cyclic FK fields for Phase 1 insert.
                    for df in phase.deferred_fk_fields:
                        if df in row:
                            row[df] = None
                    sendable_rows.append(row)

                if sendable_rows:
                    send_table = pa.Table.from_pylist(sendable_rows)
                    write_mode = (
                        "upsert"
                        if tgt_schema.supports_upsert and tgt_schema.external_id_field
                        else "insert"
                    )
                    results = await self.dispatcher.dispatch_batch(
                        run_id=active_run_id,
                        connector=target,
                        entity=phase.entity,
                        batch=send_table,
                        mode=write_mode,
                        id_field=tgt_schema.primary_key,
                        external_id_field=tgt_schema.external_id_field,
                    )
                    succeeded_rows: list[dict[str, Any]] = []
                    row_lookup = {str(r["__source_id"]): r for r in sendable_rows}
                    for res in results:
                        merged_ids = (
                            h_out.golden_to_merged.get(res.source_id, [res.source_id])
                            if h_out is not None
                            else [res.source_id]
                        )
                        if res.status == "SUCCEEDED" and res.target_id is not None:
                            self.state.put_key_mapping(
                                run_id=active_run_id,
                                source_entity=src_name,
                                source_ids=merged_ids,
                                golden_source_id=res.source_id,
                                target_entity=phase.entity,
                                target_id=res.target_id,
                            )
                            self.state.set_record_state(
                                run_id=active_run_id,
                                entity=src_name,
                                source_id=res.source_id,
                                status=RecordStatus.SUCCEEDED,
                                target_id=res.target_id,
                                payload=row_lookup.get(res.source_id),
                            )
                            self.state.append_wal(
                                run_id=active_run_id,
                                action=WALAction.INSERT,
                                target_entity=phase.entity,
                                target_id=res.target_id,
                                source_id=res.source_id,
                            )
                            succeeded_rows.append(row_lookup[res.source_id])
                        else:
                            self.state.set_record_state(
                                run_id=active_run_id,
                                entity=src_name,
                                source_id=res.source_id,
                                status=RecordStatus.QUARANTINED,
                                error_message=res.error,
                                payload=row_lookup.get(res.source_id),
                            )
                            quarantined_or_blocked_counts[src_name] += 1
                            self._emit(
                                active_run_id,
                                RunEventType.ROW_QUARANTINED,
                                {
                                    "entity": src_name,
                                    "source_id": res.source_id,
                                    "error": res.error,
                                },
                            )

                    self._emit(
                        active_run_id,
                        RunEventType.BATCH_PROGRESS,
                        {
                            "entity": phase.entity,
                            "mode": "insert",
                            "succeeded": len(succeeded_rows),
                            "total": len(sendable_rows),
                        },
                    )
                    combined_succeeded = [*already_succeeded_rows, *succeeded_rows]
                    if combined_succeeded:
                        expected_written_for_reconcile[src_name] = pa.Table.from_pylist(
                            combined_succeeded
                        )
                elif already_succeeded_rows:
                    expected_written_for_reconcile[src_name] = pa.Table.from_pylist(
                        already_succeeded_rows
                    )

            elif phase.mode == "atomic_graph":
                cluster_fn = getattr(target, "write_atomic_graph_cluster", None)
                if not callable(cluster_fn):
                    raise RuntimeError(
                        f"Target lacks write_atomic_graph_cluster for {phase.cluster_entities}"
                    )
                cluster_batches = {
                    ent: prepared_batches[ent]
                    for ent in phase.cluster_entities
                    if ent in prepared_batches and prepared_batches[ent].num_rows > 0
                }
                if cluster_batches:
                    cluster_res = await cluster_fn(
                        phase.cluster_entities,
                        cluster_batches,
                        target_catalog=target_catalog,
                        mapping=mapping,
                    )
                    for tgt_ent, res_list in cluster_res.items():
                        emap = mapping.by_target(tgt_ent)
                        if emap is None:
                            continue
                        src_e = emap.source_entity
                        h_e = hygiene_by_source.get(src_e)
                        rows_map = {
                            str(r["__source_id"]): r for r in cluster_batches[tgt_ent].to_pylist()
                        }
                        succ_rows: list[dict[str, Any]] = []
                        for res in res_list:
                            merged_ids = (
                                h_e.golden_to_merged.get(res.source_id, [res.source_id])
                                if h_e is not None
                                else [res.source_id]
                            )
                            if res.status == "SUCCEEDED" and res.target_id is not None:
                                self.state.put_key_mapping(
                                    run_id=active_run_id,
                                    source_entity=src_e,
                                    source_ids=merged_ids,
                                    golden_source_id=res.source_id,
                                    target_entity=tgt_ent,
                                    target_id=res.target_id,
                                )
                                self.state.set_record_state(
                                    run_id=active_run_id,
                                    entity=src_e,
                                    source_id=res.source_id,
                                    status=RecordStatus.SUCCEEDED,
                                    target_id=res.target_id,
                                    payload=rows_map.get(res.source_id),
                                )
                                self.state.append_wal(
                                    run_id=active_run_id,
                                    action=WALAction.INSERT,
                                    target_entity=tgt_ent,
                                    target_id=res.target_id,
                                    source_id=res.source_id,
                                )
                                succ_rows.append(rows_map[res.source_id])
                            else:
                                self.state.set_record_state(
                                    run_id=active_run_id,
                                    entity=src_e,
                                    source_id=res.source_id,
                                    status=RecordStatus.QUARANTINED,
                                    error_message=res.error,
                                    payload=rows_map.get(res.source_id),
                                )
                                quarantined_or_blocked_counts[src_e] += 1
                        if succ_rows:
                            expected_written_for_reconcile[src_e] = pa.Table.from_pylist(succ_rows)

            else:
                # Phase 2: PATCH deferred cyclic FK fields once all Phase 1 IDs are minted.
                orig_rows = cached_rows_by_target.get(phase.entity, {})
                patch_rows: list[dict[str, Any]] = []
                for golden_sid, orig_row in orig_rows.items():
                    if (
                        self.state.get_record_status(active_run_id, src_name, golden_sid)
                        != RecordStatus.SUCCEEDED
                    ):
                        continue
                    target_id = self.state.lookup_target_id(active_run_id, src_name, golden_sid)
                    if target_id is None:
                        continue
                    patch_payload: dict[str, Any] = {
                        "__source_id": golden_sid,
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
                        resolved_target_id = self.state.lookup_target_id(
                            active_run_id, ref_map.source_entity, str(raw_ref)
                        )
                        if resolved_target_id is not None:
                            patch_payload[df] = _coerce_fk_value(resolved_target_id, tgt_schema, df)
                            has_any_patch = True
                    if has_any_patch:
                        patch_rows.append(patch_payload)

                if patch_rows:
                    patch_table = pa.Table.from_pylist(patch_rows)
                    patch_results = await self.dispatcher.dispatch_batch(
                        run_id=active_run_id,
                        connector=target,
                        entity=phase.entity,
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
                            self.state.append_wal(
                                run_id=active_run_id,
                                action=WALAction.PATCH_CYCLE_FK,
                                target_entity=phase.entity,
                                target_id=res.target_id,
                                source_id=res.source_id,
                                patch_fields=patched_cols,
                            )
                            self._emit(
                                active_run_id,
                                RunEventType.CYCLE_PATCH_APPLIED,
                                {
                                    "entity": phase.entity,
                                    "target_id": res.target_id,
                                    "fields": list(patched_cols.keys()),
                                },
                            )

        # --- Stage 5: Post-Migration Parity Reconciliation & Final State ---
        reconcile_report = await self.reconciler.reconcile(
            run_id=active_run_id,
            mapping=mapping,
            target_catalog=target_catalog,
            target_connector=target,
            expected_source_tables=expected_written_for_reconcile,
            raw_source_counts=raw_source_counts,
            merged_duplicate_counts=merged_duplicate_counts,
            quarantined_or_blocked_counts=quarantined_or_blocked_counts,
            excluded_by_rule_counts=excluded_by_rule_counts,
            ledger=self.ledger,
        )

        counts = self.state.count_record_statuses(active_run_id)
        quarantined_cnt = counts.get(RecordStatus.QUARANTINED.value, 0)
        blocked_cnt = counts.get(RecordStatus.BLOCKED_ON_PARENT.value, 0)
        succeeded_cnt = counts.get(RecordStatus.SUCCEEDED.value, 0)

        if quarantined_cnt > 0 or blocked_cnt > 0:
            final_state = RunState.QUARANTINE_REVIEW
        elif reconcile_report.passed:
            final_state = RunState.COMPLETED
        else:
            final_state = RunState.FAILED

        self.state.upsert_run(
            run_id=active_run_id,
            state=final_state,
            source_name=source_catalog.system_name,
            target_name=target_catalog.system_name,
        )
        self._emit(
            active_run_id,
            RunEventType.PARITY_VERIFIED,
            {
                "passed": bool(reconcile_report.passed and final_state == RunState.COMPLETED),
                "state": final_state.value,
            },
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

    async def rollback(
        self,
        *,
        run_id: str,
        target: ProtocolConnector,
        mapping: MappingSpec,
        confirm_sequence_gaps: bool = True,
    ) -> MigrationResult:
        """Execute reverse-dependency WAL compensation and emit sequence-gap warnings."""
        blast_artifact = self.ledger.get_gate_artifact(run_id, GateName.EXECUTION_APPROVAL)
        seq_warnings: list[str] = []
        if blast_artifact is not None:
            blast_report = BlastRadiusReport.model_validate(blast_artifact["payload"])
            seq_warnings = SequenceGuard.rollback_sequence_warnings(blast_report.sequence_findings)

        if seq_warnings and not confirm_sequence_gaps:
            return MigrationResult(
                run_id=run_id,
                state=self.state.get_run_state(run_id) or RunState.COMPLETED,
                sequence_gap_warnings=seq_warnings,
            )

        run_info = self.state.get_run_info(run_id)
        src_name_label = str(run_info["source_name"]) if run_info else "source"
        tgt_name_label = str(run_info["target_name"]) if run_info else "target"
        self.state.upsert_run(
            run_id=run_id,
            state=RunState.ROLLING_BACK,
            source_name=src_name_label,
            target_name=tgt_name_label,
        )
        entries = self.state.get_applied_wal_reverse(run_id)
        compensated = 0
        for entry in entries:
            if entry.action == WALAction.PATCH_CYCLE_FK:
                await target.compensate(
                    entry.target_entity,
                    action="patch_null",
                    target_id=entry.target_id,
                    patch_fields=entry.patch_fields,
                )
            else:
                await target.compensate(
                    entry.target_entity,
                    action="delete",
                    target_id=entry.target_id,
                )
                entity_map = mapping.by_target(entry.target_entity)
                if entity_map is not None:
                    self.state.set_record_state(
                        run_id=run_id,
                        entity=entity_map.source_entity,
                        source_id=entry.source_id,
                        status=RecordStatus.COMPENSATED,
                        target_id=entry.target_id,
                    )
            self.state.mark_wal_compensated(entry.id)
            compensated += 1

        self.state.upsert_run(
            run_id=run_id,
            state=RunState.ROLLED_BACK,
            source_name=src_name_label,
            target_name=tgt_name_label,
        )
        self._emit(
            run_id,
            RunEventType.ROLLBACK_COMPLETED,
            {"compensated_count": compensated},
        )
        return MigrationResult(
            run_id=run_id,
            state=RunState.ROLLED_BACK,
            compensated_count=compensated,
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
        summary = await self.self_healer.apply_repairs(
            run_id=run_id,
            target=target,
            target_catalog=target_catalog,
            mapping=mapping,
            state_store=self.state,
            ledger=self.ledger,
            auto_approve=auto_approve,
        )

        # Refresh ParityReconciler telemetry from Gate 2 artifact + persisted record states.
        records = self.state.list_record_states(run_id)
        hygiene_art = self.ledger.get_gate_artifact(run_id, GateName.HYGIENE_APPROVAL)
        if hygiene_art is not None:
            h_payload = hygiene_art["payload"]
            raw_source_counts = {str(k): int(v) for k, v in h_payload.get("raw_counts", {}).items()}
            excluded_by_rule_counts = {
                str(k): int(v) for k, v in h_payload.get("excluded_by_rule", {}).items()
            }
            merged_duplicate_counts = {
                str(k): int(v) for k, v in h_payload.get("merged_duplicates", {}).items()
            }
        else:
            raw_source_counts = {}
            for rec in records:
                ent = str(rec["entity"])
                raw_source_counts[ent] = raw_source_counts.get(ent, 0) + 1
            excluded_by_rule_counts = {em.source_entity: 0 for em in mapping.entities}
            merged_duplicate_counts = {em.source_entity: 0 for em in mapping.entities}

        quarantined_or_blocked_counts: dict[str, int] = {
            em.source_entity: 0 for em in mapping.entities
        }
        succeeded_payloads: dict[str, list[dict[str, Any]]] = {}
        for rec in records:
            ent = str(rec["entity"])
            st = str(rec["status"])
            if st in {
                RecordStatus.QUARANTINED.value,
                RecordStatus.BLOCKED_ON_PARENT.value,
                RecordStatus.REJECTED.value,
            }:
                quarantined_or_blocked_counts[ent] = quarantined_or_blocked_counts.get(ent, 0) + 1
            elif st == RecordStatus.SUCCEEDED.value:
                raw_p = rec.get("payload_json")
                parsed_p = json.loads(raw_p) if isinstance(raw_p, str) and raw_p else {}
                if isinstance(parsed_p, dict) and parsed_p:
                    succeeded_payloads.setdefault(ent, []).append(parsed_p)

        expected_source_tables: dict[str, pa.Table] = {
            ent: pa.Table.from_pylist(rows) for ent, rows in succeeded_payloads.items() if rows
        }
        reconcile_report = await self.reconciler.reconcile(
            run_id=run_id,
            mapping=mapping,
            target_catalog=target_catalog,
            target_connector=target,
            expected_source_tables=expected_source_tables,
            raw_source_counts=raw_source_counts,
            merged_duplicate_counts=merged_duplicate_counts,
            quarantined_or_blocked_counts=quarantined_or_blocked_counts,
            excluded_by_rule_counts=excluded_by_rule_counts,
            ledger=self.ledger,
        )

        counts = self.state.count_record_statuses(run_id)
        if (
            counts.get(RecordStatus.QUARANTINED.value, 0) == 0
            and counts.get(RecordStatus.BLOCKED_ON_PARENT.value, 0) == 0
            and reconcile_report.passed
        ):
            run_info = self.state.get_run_info(run_id)
            source_name = str(run_info["source_name"]) if run_info else target_catalog.system_name
            target_name = str(run_info["target_name"]) if run_info else target_catalog.system_name
            self.state.upsert_run(
                run_id=run_id,
                state=RunState.COMPLETED,
                source_name=source_name,
                target_name=target_name,
            )
            self._emit(
                run_id,
                RunEventType.PARITY_VERIFIED,
                {"passed": reconcile_report.passed, "state": RunState.COMPLETED.value},
            )
        return summary


def _coerce_fk_value(raw_val: str, schema: Any, field_name: str) -> Any:
    fld = schema.get_field(field_name)
    if fld is not None and fld.field_type.value == "int64":
        try:
            return int(raw_val)
        except ValueError:
            return raw_val
    return raw_val
