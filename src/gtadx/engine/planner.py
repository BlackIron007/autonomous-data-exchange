"""NetworkX Tarjan SCC cycle-breaking migration planner."""

from __future__ import annotations

from typing import Literal

import networkx as nx
from pydantic import BaseModel, Field

from gtadx.schema.ir import EntityMapping, ForeignKeyEdge, MappingSpec, SchemaCatalog


class WritePhase(BaseModel):
    """Single execution step in a cycle-broken migration plan."""

    phase_index: int
    mode: Literal["insert", "patch", "atomic_graph"]
    entity: str
    cluster_entities: list[str] = Field(default_factory=list)
    deferred_fk_fields: list[str] = Field(default_factory=list)
    depends_on_entities: list[str] = Field(default_factory=list)


class ExecutionPhase(WritePhase):
    """One target barrier with ordered source obligations. Atomic members stay together."""

    mappings: list[EntityMapping]


class MigrationPlan(BaseModel):
    """Topologically ordered migration plan with cyclic SCC breaks and Gate 1 warnings."""

    sccs: list[list[str]] = Field(default_factory=list)
    phases: list[WritePhase] = Field(default_factory=list)
    rollback_order: list[str] = Field(default_factory=list)
    blocking_warnings: list[str] = Field(default_factory=list)

    def bind(self, mapping: MappingSpec) -> list[ExecutionPhase]:
        """Bind the approved graph after physical field resolution, also for Gate 4."""
        if len({m.source_entity for m in mapping.entities}) != len(mapping.entities):
            raise ValueError("Each source namespace requires one unambiguous mapping.")
        by_target: dict[str, list[EntityMapping]] = {}
        for em in mapping.entities:
            by_target.setdefault(em.target_entity, []).append(em)
        return [
            ExecutionPhase(
                **phase.model_dump(),
                mappings=[
                    em for target in phase.cluster_entities or [phase.entity]
                    for em in by_target[target]
                ],
            )
            for phase in self.phases
        ]


class CycleBreakingPlanner:
    """Uses NetworkX Tarjan SCCs + condensation DAG to plan 2-phase or atomic_graph loads."""

    def build_plan(
        self,
        target_catalog: SchemaCatalog,
        target_entities: list[str],
        *,
        supports_atomic_graph: bool = False,
    ) -> MigrationPlan:
        """Compute dependency order, cyclic SCC breaks, and leaf-first rollback order."""
        included = set(target_entities)
        # Graph edge: parent -> child (parent must exist before child).
        graph = nx.DiGraph()
        for name in sorted(included):
            graph.add_node(name)

        edges_by_child: dict[str, list[ForeignKeyEdge]] = {name: [] for name in included}
        for name in sorted(included):
            entity = target_catalog.entities.get(name)
            if entity is None:
                continue
            for fk in entity.foreign_keys:
                if fk.target_entity in included:
                    edges_by_child[name].append(fk)
                    graph.add_edge(fk.target_entity, fk.source_entity)

        condensation = nx.condensation(graph)
        topo_scc_ids = list(nx.topological_sort(condensation))

        cyclic_sccs: list[list[str]] = []
        ordered_entities: list[str] = []
        phases: list[WritePhase] = []
        deferred_by_entity: dict[str, list[str]] = {}
        blocking_warnings: list[str] = []

        for scc_id in topo_scc_ids:
            members = sorted(condensation.nodes[scc_id]["members"])
            has_self_loop = len(members) == 1 and graph.has_edge(members[0], members[0])
            is_cyclic = len(members) > 1 or has_self_loop

            if not is_cyclic:
                ent = members[0]
                ordered_entities.append(ent)
                deps = sorted(
                    {
                        fk.target_entity
                        for fk in edges_by_child[ent]
                        if fk.target_entity != ent
                    }
                )
                phases.append(
                    WritePhase(
                        phase_index=len(phases),
                        mode="insert",
                        entity=ent,
                        deferred_fk_fields=[],
                        depends_on_entities=deps,
                    )
                )
                continue

            cyclic_sccs.append(members)
            member_set = set(members)

            def _scc_sort_key(
                ent_name: str,
                allowed_targets: set[str] = member_set,
            ) -> tuple[int, int, str]:
                intra_fks = [
                    fk
                    for fk in edges_by_child[ent_name]
                    if fk.target_entity in allowed_targets and fk.target_entity != ent_name
                ]
                non_nullable = sum(1 for fk in intra_fks if not fk.nullable)
                return (non_nullable, len(intra_fks), ent_name)

            scc_ordered = sorted(members, key=_scc_sort_key)
            pos = {name: idx for idx, name in enumerate(scc_ordered)}

            # Detect whether any feedback edge in this SCC is required (nullable=False).
            required_cycle_edges: list[ForeignKeyEdge] = []
            for ent in scc_ordered:
                for fk in edges_by_child[ent]:
                    if (
                        fk.target_entity in member_set
                        and pos[fk.target_entity] >= pos[ent]
                        and not fk.nullable
                    ):
                        required_cycle_edges.append(fk)

            if required_cycle_edges:
                ordered_entities.extend(scc_ordered)
                external_deps = sorted(
                    {
                        fk.target_entity
                        for ent in scc_ordered
                        for fk in edges_by_child[ent]
                        if fk.target_entity not in member_set
                    }
                )
                if supports_atomic_graph:
                    phases.append(
                        WritePhase(
                            phase_index=len(phases),
                            mode="atomic_graph",
                            entity=scc_ordered[0],
                            cluster_entities=scc_ordered,
                            deferred_fk_fields=[fk.source_field for fk in required_cycle_edges],
                            depends_on_entities=external_deps,
                        )
                    )
                else:
                    edge_desc = ", ".join(
                        f"{e.source_entity}.{e.source_field}->{e.target_entity}"
                        for e in required_cycle_edges
                    )
                    blocking_warnings.append(
                        f"Required-cycle escalation blocked for SCC {scc_ordered}: "
                        f"non-nullable cycle ({edge_desc}) requires an atomic graph target "
                        "(e.g., OData $batch Content-ID or Salesforce Composite Graph)."
                    )
                continue

            for ent in scc_ordered:
                ordered_entities.append(ent)
                deferred_fields: list[str] = []
                satisfied_deps: list[str] = []
                for fk in edges_by_child[ent]:
                    if fk.target_entity in member_set:
                        # Defer self-loops or FKs pointing to entities inserted later in this SCC.
                        if pos[fk.target_entity] >= pos[ent]:
                            deferred_fields.append(fk.source_field)
                        else:
                            satisfied_deps.append(fk.target_entity)
                    else:
                        satisfied_deps.append(fk.target_entity)

                deferred_unique = sorted(set(deferred_fields))
                if deferred_unique:
                    deferred_by_entity[ent] = deferred_unique
                phases.append(
                    WritePhase(
                        phase_index=len(phases),
                        mode="insert",
                        entity=ent,
                        deferred_fk_fields=deferred_unique,
                        depends_on_entities=sorted(set(satisfied_deps)),
                    )
                )

            # Emit Phase 2 PATCH phases for any cyclic entities with deferred FK fields.
            for ent in scc_ordered:
                if ent in deferred_by_entity:
                    phases.append(
                        WritePhase(
                            phase_index=len(phases),
                            mode="patch",
                            entity=ent,
                            deferred_fk_fields=deferred_by_entity[ent],
                            depends_on_entities=[],
                        )
                    )

        return MigrationPlan(
            sccs=cyclic_sccs,
            phases=phases,
            rollback_order=list(reversed(ordered_entities)),
            blocking_warnings=blocking_warnings,
        )
