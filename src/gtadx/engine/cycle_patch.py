"""Shared relationship binding and verified Pass 2 updates."""

from collections import Counter, defaultdict
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, replace
from itertools import batched
from typing import Any

import pyarrow as pa

from gtadx.connectors.base import (
    ProtocolConnector,
    WriteEffect,
    WriteOperationResult,
    check_write_results,
    destination_id,
)
from gtadx.engine.bulk_resilience import BulkDispatcher
from gtadx.engine.state import RecordStatus, StateStore, WriteIntent
from gtadx.hitl.gates import compute_artifact_hash
from gtadx.schema.ir import (
    EntityMapping,
    EntitySchema,
    MappingSpec,
    SchemaCatalog,
    identity_converter,
)


def alternate_index(
    pairs: list[tuple[Any, Any]] | None, lineage: dict[str, str],
) -> dict[str, str | None] | None:
    """None means primary namespace. An empty alternate index permits no fallback."""
    if pairs is None:
        return None
    index: dict[str, str | None] = {}
    for pk, alt in pairs:
        canonical = lineage.get(str(pk), str(pk))
        if index.setdefault(str(alt), canonical) != canonical:
            index[str(alt)] = None
    return index


def source_keys(
    child: EntitySchema, mapping: EntityMapping, field: str, parent: str,
) -> list[str]:
    columns = {
        name for fm in mapping.field_mappings if fm.target_field == field
        for name in fm.effective_source_fields()
    }
    return [
        edge.target_field for edge in child.foreign_keys
        if edge.target_entity == parent and (not columns or edge.source_field in columns)
    ]


@dataclass(frozen=True)
class Binding:
    convert: Callable[[str], str | int | None] | None
    lineage: dict[str, str]
    alternate: dict[str, str | None] | None
    published: dict[str, str] | None
    hashed: bool = False

    def resolve(self, raw: Any) -> tuple[str | None, str | int | None]:
        ref = destination_id(raw)
        if ref is None or self.convert is None:
            return None, None
        if self.published is None:  # destination-native constant or external relationship
            return None, self.convert(ref)
        if self.hashed and self.alternate is not None:
            ref = compute_artifact_hash([ref])
        sid = self.alternate.get(ref) if self.alternate is not None else self.lineage.get(ref, ref)
        key = self.published.get(sid) if sid else None
        return sid, self.convert(key) if key is not None else None


def _outcome(result: WriteOperationResult, selector: str) -> str:
    if not result.consistent_receipt():
        return "UNCERTAIN"
    if result.status == "REJECTED":
        return "REJECTED"
    if (
        result.effect == WriteEffect.UPDATED and result.target_id == selector
        and result.status_code in (None, 200, 204)
    ):
        return "SUCCEEDED"
    return "UNCERTAIN"


async def relationship_bindings(
    *, state: StateStore, run_id: str, entity: str, fields: list[str],
    mapping: MappingSpec, source: SchemaCatalog, destination: SchemaCatalog,
    parent_pairs: Callable[..., Awaitable[list[tuple[Any, Any]] | None]],
    held: set[str], published: dict[str, dict[str, str]], patch: bool, repair: bool,
) -> tuple[dict[str, Binding], list[Any]]:
    em = mapping.by_target(entity)
    assert em is not None
    src = em.source_entity
    schema = destination.entities[entity]
    pk = schema.primary_key
    lineage: dict[str, dict[str, str]] = {}
    bindings: dict[str, Binding] = {}
    plan = []
    for field in fields:
        edges = [fk for fk in schema.foreign_keys if fk.source_field == field]
        receiver = schema.get_field(field)
        if (
            len(edges) != 1 or field in (pk, "__source_id") or receiver is None
            or not receiver.writable or receiver.read_only or (patch and not receiver.updateable)
        ):
            continue
        edge = edges[0]
        parent = edge.target_entity
        pm = mapping.by_target(parent)
        fm = next((f for f in em.field_mappings if f.target_field == field), None)
        native = pm is None or (fm and fm.mapping_kind == "constant")
        plan.append([edge.model_dump(), fm.model_dump() if fm else None])
        if native:
            bindings[field] = Binding(identity_converter(receiver, receiver), {}, None, None)
            continue
        if parent in held or pm is None or src not in source.entities:
            continue
        ps = pm.source_entity
        parent_schema = destination.entities[parent]
        if (
            ps not in source.entities or not parent_schema.scalar_id_represents(edge.target_field)
            or not source.entities[ps].scalar_id_represents(source.entities[ps].primary_key)
        ):
            continue
        if parent not in published:
            published[parent] = state.verified_parent_keys(run_id, ps, parent)
        if ps not in lineage:
            lineage[ps] = state.published_lineage(run_id, ps, parent, published[parent])
        pairs = await parent_pairs(
            child_src_schema=source.entities[src], child_entity_map=em,
            tgt_fk_field=field, parent_src_name=ps, graph=True,
        )
        plan.append([ps, source.entities[ps].primary_key, sorted(
            (fk.source_field, fk.target_field) for fk in source.entities[src].foreign_keys
            if fk.target_entity == ps and fm and fk.source_field in fm.effective_source_fields()
        )])
        bindings[field] = Binding(
            identity_converter(parent_schema.get_field(edge.target_field), receiver),
            lineage[ps], alternate_index(pairs, lineage[ps]), published[parent], hashed=repair,
        )
    return bindings, plan


async def execute_patches(
    *, state: StateStore, run_id: str, entity: str, deferred: list[str],
    rows: dict[str, dict[str, Any]], mapping: MappingSpec, source: SchemaCatalog,
    destination: SchemaCatalog,
    parent_pairs: Callable[..., Awaitable[list[tuple[Any, Any]] | None]],
    held: set[str], dispatcher: BulkDispatcher, target: ProtocolConnector, chunk_size: int,
    approval: str | None = None,
) -> int:
    em = mapping.by_target(entity)
    assert em is not None
    src = em.source_entity
    schema = destination.entities[entity]
    pk = schema.primary_key
    key_field = schema.get_field(pk)
    selector = identity_converter(key_field, key_field) if (
        schema.writable and schema.supports_patch and schema.scalar_id_represents(pk)
        and pk != "__source_id"
        and src in source.entities
        and source.entities[src].scalar_id_represents(source.entities[src].primary_key)
    ) else None
    statuses = state.get_record_statuses_map(run_id, src)
    published = {entity: state.verified_parent_keys(run_id, src, entity)}
    selectors = Counter(published[entity].values())
    fields = sorted(set(deferred))
    bindings, plan = await relationship_bindings(
        state=state, run_id=run_id, entity=entity, fields=fields, mapping=mapping,
        source=source, destination=destination, parent_pairs=parent_pairs,
        held=held, published=published, patch=True, repair=bool(approval),
    )

    operation = "repair_patch" if approval else "cycle_patch"
    scope = WriteIntent(run_id, src, entity, operation, ())
    contract = compute_artifact_hash([scope.scope, pk, fields, plan])
    if approval:
        contract = compute_artifact_hash([contract, approval])
    issues: dict[str, str] = {}
    digests: dict[str, str] = {}
    groups: dict[tuple[str, ...], list[dict[str, Any]]] = defaultdict(list)
    for sid, row in rows.items():
        supplied = tuple(f for f in fields if row.get(f) is not None)
        if not supplied or statuses.get(sid) not in (None, RecordStatus.SUCCEEDED):
            continue
        key = published[entity].get(sid)
        value = selector(key) if selector and key is not None else None
        if value is None or selectors[key] != 1 or not sid.strip():
            issues[sid] = f"Verify the published scalar selector for {entity}.{pk}."
        payload = {"__source_id": sid, pk: value}
        evidence = []
        for field in supplied:
            binding = bindings.get(field)
            canonical, converted = binding.resolve(row[field]) if binding else (None, None)
            if converted is None:
                issues[sid] = f"Verify parent publication and identity for {entity}.{field}."
            evidence.append([field, row[field], canonical])
            payload[field] = converted
        digests[sid] = compute_artifact_hash([contract, sid, payload, evidence])
        if sid not in issues:
            groups[supplied].append(payload)

    pending = state.begin_patches(replace(scope, source_ids=tuple(digests)), digests, issues)
    count = 0
    for shape in sorted(groups):
        eligible = (r for r in groups[shape] if r["__source_id"] in pending)
        for chunk in batched(eligible, chunk_size):
            table = pa.Table.from_pylist(list(chunk))
            results = await dispatcher.dispatch_batch(
                run_id=f"{run_id}-repair-patch" if approval else run_id,
                connector=target, entity=entity, batch=table,
                mode="patch", id_field=pk,
            )
            outcomes = {}
            verified = {}
            for row, result in zip(chunk, check_write_results(table, results), strict=True):
                sid, key = row["__source_id"], str(row[pk])
                outcomes[sid] = _outcome(result, key)
                if any(
                    field in result.created_payload and (
                        type(result.created_payload[field]) is not type(row[field])
                        or result.created_payload[field] != row[field]
                    ) for field in shape
                ):
                    outcomes[sid] = "UNCERTAIN"
                if pk in result.created_payload and (
                    destination_id(result.created_payload[pk]) != key
                ):
                    outcomes[sid] = "UNCERTAIN"
                if outcomes[sid] == "SUCCEEDED":
                    verified[sid] = (key, {field: row[field] for field in shape})
            state.settle_patches(
                replace(scope, source_ids=tuple(outcomes)), digests, outcomes, verified,
            )
            count += len(verified)
    return count
