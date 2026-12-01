"""NetworkX Tarjan SCC cycle-breaking migration planner."""

from __future__ import annotations

from typing import Literal

import networkx as nx
from pydantic import BaseModel, Field

from gtadx.schema.ir import ForeignKeyEdge, SchemaCatalog


class WritePhase(BaseModel):
    """Single execution step in a cycle-broken migration plan."""

    phase_index: int
    mode: Literal["insert", "patch"]
    entity: str
    deferred_fk_fields: list[str] = Field(default_factory=list)
    depends_on_entities: list[str] = Field(default_factory=list)


class MigrationPlan(BaseModel):
    """Topologically ordered migration plan with cyclic SCC two-phase breaks."""

    sccs: list[list[str]] = Field(default_factory=list)
    phases: list[WritePhase] = Field(default_factory=list)
    rollback_order: list[str] = Field(default_factory=list)


class CycleBreakingPlanner:
    """Uses NetworkX Tarjan SCCs + condensation DAG to plan two-phase insert + PATCH loads."""

    def build_plan(
        self,
        target_catalog: SchemaCatalog,
        target_entities: list[str],
    ) -> MigrationPlan:
        """Compute dependency order, cyclic SCC breaks, and leaf-first rollback order."""
        included = set(target_entities)
        # Graph edge: parent -> child (parent must exist before child).
        graph = nx.DiGraph()
        for name in sorted(included):
            graph.add_node(name)

        edges_by_child: dict[str, list[ForeignKeyEdge]] = {name: [] for name in included}
        for name in included:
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
            # Order members inside cyclic SCC: entities with fewer non-nullable intra-SCC FKs first
            # so non-nullable edges are satisfied by earlier inserts wherever possible.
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

            for ent in scc_ordered:
                ordered_entities.append(ent)
                deferred_fields: list[str] = []
                satisfied_deps: list[str] = []
                for fk in edges_by_child[ent]:
                    if fk.target_entity in member_set:
                        # Defer self-loops or FKs pointing to entities inserted later in this SCC.
                        if pos[fk.target_entity] >= pos[ent]:
                            if not fk.nullable:
                                raise ValueError(
                                    f"Unbreakable non-nullable cycle on {ent}.{fk.source_field} "
                                    f"-> {fk.target_entity}.{fk.target_field}"
                                )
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
        )
