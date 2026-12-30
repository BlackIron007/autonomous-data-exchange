"""Shared source namespaces, scalar bindings and checked insert receipts."""

from collections import defaultdict
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from dataclasses import field as dataclass_field
from itertools import batched
from typing import Any

import pyarrow as pa

from gtadx.connectors.base import (
    WriteOperationResult,
    check_write_results,
    conflicting_echo,
    destination_id,
    graph_relationships,
    uncertain_write,
)
from gtadx.engine.state import StateStore
from gtadx.hitl.gates import compute_artifact_hash
from gtadx.schema.ir import (
    EntityMapping,
    EntitySchema,
    ForeignKeyEdge,
    MappingSpec,
    SchemaCatalog,
    identity_converter,
)

Row = dict[str, Any]


def alternate_index(
    pairs: list[tuple[Any, Any]] | None,
    lineage: dict[str, str],
) -> dict[str, str | None] | None:
    """None means primary namespace. An empty alternate index permits no fallback."""
    if pairs is None:
        return None
    index: dict[str, str | None] = {}
    for pk, alt in pairs:
        if alt is None:
            continue
        canonical = lineage.get(str(pk), str(pk)) if pk is not None else None
        if index.setdefault(str(alt), canonical) != canonical:
            index[str(alt)] = None
    return index


def parent_mapping(
    mapping: MappingSpec, child: EntitySchema, em: EntityMapping, edge: ForeignKeyEdge,
) -> EntityMapping | None:
    """A shared target needs a unique source edge through the mapped child fields."""
    candidates = mapping.for_target(edge.target_entity)
    if len(candidates) == 1:
        return candidates[0]
    columns = {
        column for fm in em.field_mappings if fm.target_field == edge.source_field
        for column in fm.effective_source_fields()
    }
    parents = {fk.target_entity for fk in child.foreign_keys if fk.source_field in columns}
    if len(parents) != 1:
        return None
    return next((m for m in candidates if m.source_entity in parents), None)


def ambiguous_deferred_fields(
    mapping: MappingSpec, source: SchemaCatalog, em: EntityMapping,
    schema: EntitySchema, deferred: set[str],
) -> set[str]:
    """Do not create the child on Pass 1 if Pass 2 would have to guess its parent."""
    if not deferred:
        return set()
    child = source.entities.get(em.source_entity)
    return {
        fk.source_field for fk in graph_relationships(schema, mapping, em)
        if fk.source_field in deferred
        and (not child or parent_mapping(mapping, child, em, fk) is None)
    }


def source_keys(
    child: EntitySchema,
    mapping: EntityMapping,
    field: str,
    parent: str,
) -> list[str]:
    columns = {
        name
        for fm in mapping.field_mappings
        if fm.target_field == field
        for name in fm.effective_source_fields()
    }
    # Never let an edge declared for a different parent fall back to a
    # same-spelled primary ID (including the atomic graph path).
    if any(
        edge.source_field in columns and edge.target_entity != parent
        for edge in child.foreign_keys
    ):
        return [""]
    return [
        edge.target_field
        for edge in child.foreign_keys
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


@dataclass
class ParentIndexes:
    """Share read-only lookup tables across edges after their parent wave has settled."""

    approved_merges: dict[str, dict[str, list[str]]] = dataclass_field(default_factory=dict)
    keys: dict[str, dict[str, str]] = dataclass_field(default_factory=dict)
    lineage: dict[str, dict[str, str]] = dataclass_field(default_factory=dict)
    alternates: dict[tuple[str, str], dict[str, str | None]] = dataclass_field(default_factory=dict)


async def relationship_bindings(
    *,
    state: StateStore,
    run_id: str,
    em: EntityMapping,
    fields: list[str],
    mapping: MappingSpec,
    source: SchemaCatalog,
    destination: SchemaCatalog,
    parent_pairs: Callable[..., Awaitable[list[tuple[Any, Any]] | None]],
    held: set[str],
    indexes: ParentIndexes,
    patch: bool,
    repair: bool,
) -> tuple[dict[str, Binding], list[Any]]:
    entity = em.target_entity
    src = em.source_entity
    schema = destination.entities[entity]
    pk = schema.primary_key
    lineage, published = indexes.lineage, indexes.keys
    bindings: dict[str, Binding] = {}
    plan = []
    for field in fields:
        edges = [fk for fk in schema.foreign_keys if fk.source_field == field]
        receiver = schema.get_field(field)
        if (
            len(edges) != 1
            or field in (pk, "__source_id")
            or receiver is None
            or not receiver.writable
            or receiver.read_only
            or (patch and not receiver.updateable)
        ):
            continue
        edge = edges[0]
        parent = edge.target_entity
        child = source.entities.get(src)
        pm = parent_mapping(mapping, child, em, edge) if child else None
        fm = next((f for f in em.field_mappings if f.target_field == field), None)
        native = not mapping.for_target(parent) or (fm and fm.mapping_kind == "constant")
        plan.append([edge.model_dump(), fm.model_dump() if fm else None])
        if native:
            bindings[field] = Binding(identity_converter(receiver, receiver), {}, None, None)
            continue
        if parent in held or pm is None or src not in source.entities:
            continue
        ps = pm.source_entity
        parent_schema = destination.entities[parent]
        if (
            ps not in source.entities
            or not parent_schema.scalar_id_represents(edge.target_field)
            or not source.entities[ps].scalar_id_represents(source.entities[ps].primary_key)
        ):
            continue
        if ps not in published:
            published[ps] = state.verified_parent_keys(run_id, ps, parent)
        if ps not in lineage:
            lineage[ps] = state.published_lineage(
                run_id, ps, parent, published[ps], merges=indexes.approved_merges.get(ps),
            )
        child = source.entities[src]
        columns = set(source_keys(child, em, field, ps))
        if len(columns) > 1 or "" in columns:
            continue
        column = next(iter(columns), source.entities[ps].primary_key)
        namespace = (ps, column)
        alternate = None
        if column != source.entities[ps].primary_key:
            if not column or source.entities[ps].get_field(column) is None:
                continue
            if namespace not in indexes.alternates:
                pairs = await parent_pairs(
                    child_src_schema=child,
                    child_entity_map=em,
                    tgt_fk_field=field,
                    parent_src_name=ps,
                )
                # A sibling may have finished building this namespace while we waited.
                if namespace not in indexes.alternates:
                    indexes.alternates[namespace] = alternate_index(pairs or [], lineage[ps]) or {}
            alternate = indexes.alternates[namespace]
        plan.append(
            [
                ps,
                source.entities[ps].primary_key,
                sorted(
                    (fk.source_field, fk.target_field)
                    for fk in source.entities[src].foreign_keys
                    if fk.target_entity == ps
                    and fm
                    and fk.source_field in fm.effective_source_fields()
                ),
            ]
        )
        bindings[field] = Binding(
            identity_converter(parent_schema.get_field(edge.target_field), receiver),
            lineage[ps],
            alternate,
            published[ps],
            hashed=repair,
        )
    return bindings, plan


def homogeneous_batches(rows: list[Row], limit: int):
    """Never let Arrow infer the set of fields or coerce an identity from another row."""
    groups = defaultdict(list)
    for row in rows:
        shape = tuple(sorted((key, type(value).__name__) for key, value in row.items()))
        groups[shape].append(row)
    for shape in sorted(groups):
        yield from batched(groups[shape], limit)


def resolve_insert(
    row: Row,
    schema: EntitySchema,
    active: list[ForeignKeyEdge],
    bindings: dict[str, Binding],
    ambiguous: set[str],
) -> tuple[str | None, list[tuple[str, Any, str | None]]]:
    """Translate a working copy. The original stays available for Gate 4."""
    for field in ambiguous:
        if row.get(field) is not None:
            return f"Verify the source parent namespace for {field}.", []
    evidence = []
    for edge in active:
        name = edge.source_field
        receiver = schema.get_field(name)
        raw = row.get(name)
        label = f"{schema.name}.{name} referencing {edge.target_entity}.{edge.target_field}"
        if raw is None:
            if (
                name not in row
                and receiver
                and (
                    receiver.default is not None
                    or receiver.has_server_default
                    or receiver.is_auto_number
                )
            ):
                continue
            if edge.nullable and receiver and receiver.nullable:
                continue
            return f"Supply the required parent reference for {label}.", evidence
        binding = bindings.get(name)
        if not binding:
            return f"Verify the parent mapping and scalar destination key for {label}.", evidence
        canonical, value = binding.resolve(raw)
        if value is None:
            return (
                f"Verify unique parent publication, aliases and lossless identity for {label}.",
                evidence,
            )
        row[name] = value
        evidence.append((name, raw, canonical))
    return None, evidence


def checked_insert_results(
    table: pa.Table,
    results: list[WriteOperationResult],
    schema: EntitySchema,
    dispatched: list[Row],
) -> list[WriteOperationResult]:
    """Correlate each optional resource echo with the exact typed submission."""
    checked = check_write_results(table, results)
    # Results are ordered by canonical source ID in submission order. Saved
    # records can still contain source references deliberately sent as null.
    relationships = {fk.source_field for fk in schema.foreign_keys}
    for index, result in enumerate(checked):
        if any(
            conflicting_echo(dispatched[index], result.created_payload, name)
            for name in relationships
        ):
            checked[index] = uncertain_write(result.source_id)
            continue
        if result.status == "SUCCEEDED" and result.target_id is None:
            # Preserve fulfillment without a resource key as UNKNOWN in the WAL.
            continue
        pk = schema.primary_key
        if not result.consistent_receipt() or (
            result.status == "SUCCEEDED"
            and pk in result.created_payload
            and schema.scalar_id_represents(pk)
            and destination_id(result.created_payload[pk]) != result.target_id
        ):
            checked[index] = uncertain_write(result.source_id)
    return checked
