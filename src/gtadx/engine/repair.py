"""Gate 4 execution over the same logical writes and relationship evidence as migration."""

from __future__ import annotations

import re
from collections import defaultdict
from typing import TYPE_CHECKING, Any, Literal

import pyarrow as pa

from gtadx.connectors.base import (
    ProtocolConnector,
    WriteDispatchError,
    WriteEvidence,
    WriteOperationResult,
)
from gtadx.engine import financial, numeric
from gtadx.engine.bulk_resilience import BulkDispatcher
from gtadx.engine.cycle_patch import execute_patches
from gtadx.engine.duckdb_config import open_duckdb
from gtadx.engine.field_binding import bind_catalog, bind_mapping
from gtadx.engine.planner import CycleBreakingPlanner, WritePhase
from gtadx.engine.relationships import (
    ParentIndexes,
    ambiguous_deferred_fields,
    checked_insert_results,
    homogeneous_batches,
    relationship_bindings,
    resolve_insert,
    source_keys,
)
from gtadx.engine.state import RecordStatus, RepairEvidence, StateStore, WriteIntent
from gtadx.hitl.gates import GateDecisionType, GateName, RunState, compute_artifact_hash
from gtadx.hitl.ledger import HITLLedger
from gtadx.schema.ai_mapper import validate_safe_scalar_sql
from gtadx.schema.ir import MappingSpec, SchemaCatalog
from gtadx.strict_json import strict_json

if TYPE_CHECKING:
    from gtadx.engine.self_heal import SelfHealPlan, SelfHealProposal

_GATE = GateName.QUARANTINE_RESOLUTION
_LIMIT = 1000
Row = dict[str, Any]


def transform_repair(rule: SelfHealProposal, rows: list[Row]) -> None:
    sql = rule.repair_sql
    validate_safe_scalar_sql(sql)
    if re.search(
        r"\b(random|uuid\w*|now|current_\w+|today|gen_random_uuid|nextval|setseed|"
        r"transaction_timestamp|clock_timestamp|over|unnest)\b",
        sql,
        re.I,
    ):
        raise PermissionError("Repair requires a deterministic scalar expression.")
    with open_duckdb() as con:
        for chunk in homogeneous_batches(rows, _LIMIT):
            table = pa.Table.from_pylist([{rule.target_field: None, **row} for row in chunk])
            con.register("q_rows", table)
            result = con.sql(f'SELECT "__source_id", ({sql}) AS repaired FROM q_rows').fetchall()
            values = dict(result)
            if len(result) != len(chunk) or values.keys() != {r["__source_id"] for r in chunk}:
                raise PermissionError("Repair transformation changed membership.")
            for row in chunk:
                row[rule.target_field] = values[row["__source_id"]]


class RepairContext:
    """Freeze the approved inputs, including the source key namespace for each edge."""

    def __init__(
        self,
        run_id: str,
        state: StateStore,
        ledger: HITLLedger,
        mapping: MappingSpec,
        destination: SchemaCatalog,
    ):
        if state.pending_sources(run_id):
            raise PermissionError("Revalidate source evidence before Gate 4 recovery.")
        self.run_id = run_id
        self.state = state
        self.ledger = ledger
        self.mapping = mapping
        self.destination = destination
        schema = ledger.get_gate_artifact(run_id, GateName.SCHEMA_APPROVAL)
        self.source = SchemaCatalog(system_name="source", protocol="unknown")
        with state._lock:
            if any(em.financial_controls for em in mapping.entities):
                if not schema or not financial.approved_settlements(state.conn, run_id):
                    raise PermissionError("Review approvals and settlements before repair.")
            elif not schema and financial.latest_snapshot(state.conn, run_id):
                raise PermissionError("Restore the financial mapping approval before repair.")
        if schema:
            if compute_artifact_hash(schema["payload"]) != schema["artifact_hash"]:
                raise PermissionError("Review changed schema approval.")
            self.source = SchemaCatalog.model_validate(schema["payload"]["source_catalog"])
            approved = MappingSpec.model_validate(schema["payload"]["mapping"])
            if {e.source_entity for e in approved.entities} != {
                e.source_entity for e in mapping.entities
            }:
                raise PermissionError("Repair scope differs from schema approval.")
            for em in mapping.entities:
                original = approved.by_source(em.source_entity)
                if (
                    not original or original.target_entity != em.target_entity
                    or original.field_mappings != em.field_mappings
                    or original.financial_controls != em.financial_controls
                ):
                    raise PermissionError("Repair mapping differs from schema approval.")
            self.source = bind_catalog(self.source, {em.source_entity for em in mapping.entities})
            self.destination = bind_catalog(
                destination, {em.target_entity for em in mapping.entities}
            )
            self.mapping = bind_mapping(mapping, self.source, self.destination)
        if len({em.target_entity for em in mapping.entities}) != len(mapping.entities):
            with state._lock:
                scopes = state.conn.execute(
                    """SELECT source,target FROM execution_scopes
                       WHERE run_id=? AND inputs IS NOT NULL""",
                    (run_id,),
                )
                if not schema or set(map(tuple, scopes)) != {
                    (em.source_entity, em.target_entity) for em in mapping.entities
                }:
                    raise PermissionError("Revalidate the shared source obligations before repair.")
        self.excluded = {
            em.source_entity: state.repair_exclusions(run_id, em.source_entity, em.target_entity)
            for em in mapping.entities
        }
        self.history = state.repair_history(run_id)
        self.prior = {
            (i["source_entity"], i["source_id"]): i
            for i in self.history
            if i["operation"] in ("repair", "dependent")
        }
        self.migrations = {
            (i["source_entity"], i["source_id"]): i
            for i in self.history
            if i["operation"] == "migration"
        }
        self.lineage = {
            em.source_entity: state.get_hygiene_lineage_map(run_id, em.source_entity)
            for em in mapping.entities
        }
        self.records = {}
        self.inputs = {}
        for rec in state.repair_records(run_id):
            key = rec["entity"], rec["source_id"]
            if key in self.prior:
                self.inputs[key] = self.prior[key]["repair_input"]
            elif rec["status"] in (RecordStatus.QUARANTINED, RecordStatus.BLOCKED_ON_PARENT):
                self.inputs[key] = compute_artifact_hash(
                    [
                        key,
                        rec["status"],
                        rec["error_message"],
                        rec["heal_attempt"],
                        strict_json(rec["payload_json"]),
                    ]
                )
            else:
                continue
            self.records[key] = rec
        pairs = state.repair_alternates(run_id)
        self.pairs = defaultdict(list)
        for entity, field, ref, pk in pairs:
            self.pairs[entity, field].append((pk, ref))
        self.digest = compute_artifact_hash(
            [
                run_id,
                mapping.model_dump(mode="json"),
                destination.model_dump(mode="json"),
                schema["artifact_hash"] if schema else None,
                self.lineage,
                pairs,
                sorted(self.inputs.items()),
            ]
        )

    async def parent_pairs(
        self,
        *,
        child_src_schema,
        child_entity_map,
        tgt_fk_field,
        parent_src_name,
    ):
        columns = set(
            source_keys(
                child_src_schema,
                child_entity_map,
                tgt_fk_field,
                parent_src_name,
            )
        )
        if len(columns) > 1:
            return []
        if not columns or columns == {self.source.entities[parent_src_name].primary_key}:
            return None
        return self.pairs[child_entity_map.source_entity, tgt_fk_field]

    def authorize(self, plan: SelfHealPlan, artifact: Row, auto: bool) -> str:
        payload = artifact["payload"]
        digest = compute_artifact_hash({**payload, "artifact_hash": ""})
        if (
            plan.run_id != self.run_id
            or digest != artifact["artifact_hash"]
            or plan.artifact_hash != digest
            or plan.context_digest != self.digest
            or compute_artifact_hash(plan) != compute_artifact_hash(payload)
        ):
            raise PermissionError("Gate 4 plan or inputs changed. Review the repair plan.")
        decision = self.ledger.has_valid_approval(
            run_id=self.run_id,
            gate=_GATE,
            expected_hash=digest,
        )
        if decision is None:
            if not auto or self.prior or self.ledger.get_latest_decision(self.run_id, _GATE):
                raise PermissionError("Gate 4 requires a matching approval.")
            decision = self.ledger.record_decision(
                run_id=self.run_id,
                gate=_GATE,
                artifact_hash=digest,
                decision=GateDecisionType.APPROVED,
                approver="auto-approve-policy",
                notes="Self-heal approved via --auto-approve policy",
            )
        approval = compute_artifact_hash(decision)
        if any(i["repair_approval"] != approval for i in self.prior.values()):
            raise PermissionError("Gate 4 decision changed after execution started.")
        return approval

    def _prepare(self, plan: SelfHealPlan, held: set[str]) -> dict[str, dict[str, Row]]:
        from gtadx.engine.self_heal import classify_quarantine_error, normalize_error_signature

        rows = defaultdict(dict)
        seen = set()
        for rule in plan.proposals:
            src, entity = rule.source_entity, rule.target_entity
            em = self.mapping.by_source(src)
            schema = self.destination.entities.get(entity)
            field = schema.get_field(rule.target_field) if schema else None
            if (
                not em
                or em.target_entity != entity
                or not schema
                or not schema.writable
                or not field
                or not field.writable
                or field.name == "__source_id"
                or not rule.affected_source_ids
            ):
                raise PermissionError("Invalid repair scope or field.")
            candidates = []
            for sid in rule.affected_source_ids:
                key = src, sid
                if (
                    key in seen
                    or not sid.strip()
                    or self.lineage[src].get(sid, sid) != sid
                    or key not in self.records
                ):
                    raise PermissionError("Duplicate, missing or noncanonical repair input.")
                seen.add(key)
                if key in self.prior or sid in self.excluded[src] or entity in held:
                    continue
                rec = self.records[key]
                migration = self.migrations.get(key)
                if (
                    rec["status"] != RecordStatus.QUARANTINED
                    or rec["heal_attempt"]
                    or normalize_error_signature(rec["error_message"]) != rule.error_signature
                    or classify_quarantine_error(rec["error_message"]) != "data_validation"
                    or (migration is None and self.source.entities)
                    or (
                        migration
                        and (
                            migration["status"] != "REJECTED"
                            or migration["target_entity"] != entity
                        )
                    )
                ):
                    raise PermissionError("Unverified original refusal or changed repair input.")
                row = strict_json(rec["payload_json"])
                if str(row.get("__source_id", sid)) != sid:
                    raise PermissionError("Repair source identity changed.")
                row["__source_id"] = sid
                candidates.append(row)
                rows[src][sid] = row
            if candidates:
                if rule.target_field in em.financial_fields:
                    financial.validate_repair(rule.repair_sql)
                transform_repair(rule, candidates)
                if any(
                    rule.output_digests.get(row["__source_id"]) != compute_artifact_hash(row)
                    for row in candidates
                ):
                    raise PermissionError("Transformed repair payload differs from approval.")
        for (src, sid), rec in self.records.items():
            if rec["status"] != RecordStatus.BLOCKED_ON_PARENT or (src, sid) in self.prior:
                continue
            em = self.mapping.by_source(src)
            if not em or sid in self.excluded[src] or em.target_entity in held:
                continue
            if rec["heal_attempt"] or (src, sid) in self.migrations:
                continue
            row = strict_json(rec["payload_json"])
            if (
                not row
                or str(row.get("__source_id", sid)) != sid
                or self.lineage[src].get(sid, sid) != sid
            ):
                continue
            rows[src][sid] = {**row, "__source_id": sid}
        return rows

    async def execute(
        self,
        plan: SelfHealPlan,
        artifact: Row,
        auto: bool,
        target: ProtocolConnector,
        dispatcher: BulkDispatcher,
    ) -> dict[str, int]:
        state, run_id = self.state, self.run_id
        if state.get_run_state(run_id) not in (
            None,
            RunState.QUARANTINE_REVIEW,
            RunState.FAILED,
            RunState.COMPLETED,
        ):
            raise PermissionError("Repair unavailable in the current run state.")
        if state.repair_conflicts(run_id):
            raise PermissionError("Repair evidence requires review against destination history.")
        entities = list(dict.fromkeys(em.target_entity for em in self.mapping.entities))
        phases = (
            CycleBreakingPlanner()
            .build_plan(
                self.destination,
                entities,
                supports_atomic_graph=True,
            )
            .bind(self.mapping)
        )
        pending = {src for src, _ in self.records}
        held = set()
        for phase in phases:
            if phase.mode == "atomic_graph" and any(
                em.source_entity in pending and em.target_entity in phase.cluster_entities
                for em in self.mapping.entities
            ):
                held.update(phase.cluster_entities)
        held.update(
            i["target_entity"] for i in self.history if i["group_id"] and i["status"] != "SUCCEEDED"
        )
        for phase in phases:
            if held.intersection(phase.depends_on_entities):
                held.update(phase.cluster_entities or [phase.entity])
        approval = self.authorize(plan, artifact, auto)
        rows = self._prepare(plan, held)
        issues = []
        for src, sid in self.records:
            mapped = self.mapping.by_source(src)
            if mapped and mapped.target_entity in held:
                issues.append(
                    (
                        "Review the required atomic graph and its parents together. "
                        "Individual replay is unsafe.",
                        src,
                        sid,
                    )
                )
        patches = defaultdict(dict)
        for (src, sid), prior in self.prior.items():
            if prior["patch_required"] == "yes" and prior["status"] == "SUCCEEDED":
                patches[src][sid] = strict_json(self.records[src, sid]["payload_json"])
        counts = {"repair": 0, "dependent": 0}
        for phase, em in ((p, m) for p in phases for m in p.mappings):
            entity = em.target_entity
            src = em.source_entity
            if entity in held or phase.mode == "atomic_graph":
                continue
            if phase.mode == "patch":
                if patches[src]:
                    await execute_patches(
                        state=state,
                        run_id=run_id,
                        src=src,
                        deferred=phase.deferred_fk_fields,
                        rows=patches[src],
                        mapping=self.mapping,
                        source=self.source,
                        destination=self.destination,
                        parent_pairs=self.parent_pairs,
                        held=held,
                        dispatcher=dispatcher,
                        target=target,
                        chunk_size=_LIMIT,
                        approval=approval,
                    )
                    if state.incomplete_repair_patch(run_id, entity):
                        break
                continue
            if not rows[src]:
                continue
            await self._insert_phase(
                phase, src, rows[src], held, issues, patches[src], counts,
                approval, target, dispatcher,
            )
        if issues:
            state.hold_repairs(run_id, issues)
        result = {
            "repaired_succeeded": counts["repair"],
            "still_quarantined": state.count_record_statuses(run_id).get("QUARANTINED", 0),
        }
        if counts["dependent"]:
            result["unblocked_succeeded"] = counts["dependent"]
        return result

    async def _insert_phase(
        self, phase: WritePhase, src: str, rows: dict[str, Row], held: set[str],
        issues: list[tuple[str, str, str]], patches: dict[str, Row], counts: dict[str, int],
        approval: str, target: ProtocolConnector, dispatcher: BulkDispatcher,
    ) -> None:
        state, run_id, entity = self.state, self.run_id, phase.entity
        em = self.mapping.by_source(src)
        assert em
        schema = self.destination.entities[entity]
        deferred = set(phase.deferred_fk_fields)
        active = [e for e in schema.foreign_keys if e.source_field not in deferred]
        ambiguous = ambiguous_deferred_fields(self.mapping, self.source, em, schema, deferred)
        bindings, _ = await relationship_bindings(
            state=state,
            run_id=run_id,
            em=em,
            fields=[e.source_field for e in active],
            mapping=self.mapping,
            source=self.source,
            destination=self.destination,
            parent_pairs=self.parent_pairs,
            held=held,
            indexes=ParentIndexes(),
            patch=False,
            repair=True,
        )
        ready = defaultdict(list)
        for sid, row in rows.items():
            payload = dict(row)
            if em.financial_controls and not financial.canonicalize(payload, em, schema):
                issues.append((financial.INVALID, src, sid))
                continue
            issue, _ = resolve_insert(payload, schema, active, bindings, ambiguous)
            if issue:
                issues.append((issue, src, sid))
            else:
                for field in deferred.intersection(payload):
                    payload[field] = None
                operation = (
                    "repair"
                    if self.records[src, sid]["status"] == RecordStatus.QUARANTINED
                    else "dependent"
                )
                ready[operation].append(payload)
        aliases = defaultdict(list)
        for alias, canonical in self.lineage[src].items():
            if alias != canonical:
                aliases[canonical].append(alias)
        for operation, group in ready.items():
            for chunk in homogeneous_batches(group, _LIMIT):
                saved = {
                    r["__source_id"]: {
                        **r,
                        **{f: rows[r["__source_id"]][f] for f in deferred if f in r},
                    }
                    for r in chunk
                }
                required = {
                    sid
                    for sid, row in saved.items()
                    if any(row.get(f) is not None for f in deferred)
                }
                intent = WriteIntent(
                    run_id, src, entity, operation, tuple(saved),
                    financial_policy=financial.policy_digest(em),
                    numeric_policy=numeric.policy_digest(em),
                )
                verified = await self._dispatch(
                    intent,
                    approval,
                    target,
                    dispatcher,
                    pa.Table.from_pylist(list(chunk)),
                    saved,
                    {sid: [sid, *aliases[sid]] for sid in saved},
                    required,
                )
                counts[operation] += len(verified)
                patches.update({sid: saved[sid] for sid in required & verified})

    async def _dispatch(
        self,
        intent: WriteIntent,
        approval: str,
        target: ProtocolConnector,
        dispatcher: BulkDispatcher,
        table: pa.Table,
        saved: dict[str, Row],
        aliases: dict[str, list[str]],
        required: set[str],
    ) -> set[str]:
        schema = self.destination.entities[intent.target_entity]
        mode: Literal["insert", "upsert"] = (
            "upsert"
            if intent.operation == "dependent"
            and schema.supports_upsert
            and schema.external_id_field
            else "insert"
        )
        inputs = {sid: self.inputs[intent.source_entity, sid] for sid in saved}
        dispatched = table.to_pylist()
        digests = {
            sid: compute_artifact_hash(
                [
                    intent.scope,
                    approval,
                    inputs[sid],
                    mode,
                    row,
                    saved[sid],
                    sorted(aliases[sid]),
                ]
            )
            for sid, row in zip(saved, dispatched, strict=True)
        }
        evidence = RepairEvidence(approval, inputs, digests, required)
        latest = self.ledger.get_latest_decision(self.run_id, _GATE)
        if latest is None or compute_artifact_hash(latest) != approval:
            raise PermissionError("Gate 4 decision changed during execution.")
        self.state.begin_repair(intent, evidence, self.records)
        try:
            with financial.protected_dispatch(intent.financial_policy is not None):
                results = await dispatcher.dispatch_batch(
                    run_id=f"{self.run_id}-{intent.operation}",
                    connector=target,
                    entity=intent.target_entity,
                    source_entity=intent.source_entity,
                    batch=table,
                    mode=mode,
                    id_field=schema.primary_key,
                    external_id_field=schema.external_id_field,
                )
        except WriteDispatchError as exc:
            if exc.confirmed_rejected_ids != intent.source_ids:
                raise
            results = [
                WriteOperationResult(
                    status="REJECTED",
                    source_id=sid,
                    evidence=WriteEvidence.NOT_APPLIED,
                    error="Repair dispatch refused.",
                )
                for sid in intent.source_ids
            ]
        checked = checked_insert_results(table, results, schema, dispatched)
        outcomes = self.state.settle_write(
            intent,
            checked,
            payloads=saved,
            aliases=aliases,
            repair=evidence,
        )
        return {r.source_id for r in outcomes if r.status == "SUCCEEDED" and r.target_id}
