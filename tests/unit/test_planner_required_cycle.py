"""Unit tests for Required-Cycle Escalation (nullable=False cycles -> atomic_graph or Gate 1)."""

from __future__ import annotations

from gtadx.engine.planner import CycleBreakingPlanner
from gtadx.schema.ir import EntitySchema, FieldSchema, FieldType, ForeignKeyEdge, SchemaCatalog


def _required_cycle_catalog() -> SchemaCatalog:
    return SchemaCatalog(
        system_name="crm",
        protocol="yaml_spec",
        entities={
            "Account": EntitySchema(
                name="Account",
                primary_key="id",
                fields=[
                    FieldSchema(name="id", field_type=FieldType.STRING, is_primary_key=True),
                    FieldSchema(
                        name="Primary_Contact__c", field_type=FieldType.STRING, nullable=False
                    ),
                ],
                foreign_keys=[
                    ForeignKeyEdge(
                        source_entity="Account",
                        source_field="Primary_Contact__c",
                        target_entity="Contact",
                        target_field="id",
                        nullable=False,
                    )
                ],
            ),
            "Contact": EntitySchema(
                name="Contact",
                primary_key="id",
                fields=[
                    FieldSchema(name="id", field_type=FieldType.STRING, is_primary_key=True),
                    FieldSchema(name="AccountId", field_type=FieldType.STRING, nullable=False),
                ],
                foreign_keys=[
                    ForeignKeyEdge(
                        source_entity="Contact",
                        source_field="AccountId",
                        target_entity="Account",
                        target_field="id",
                        nullable=False,
                    )
                ],
            ),
        },
    )


def test_required_cycle_escalates_to_atomic_graph_when_supported() -> None:
    cat = _required_cycle_catalog()
    plan = CycleBreakingPlanner().build_plan(
        cat, ["Account", "Contact"], supports_atomic_graph=True
    )
    assert plan.blocking_warnings == []
    assert plan.sccs == [["Account", "Contact"]]
    assert len(plan.phases) == 1
    assert plan.phases[0].mode == "atomic_graph"
    assert plan.phases[0].cluster_entities == ["Account", "Contact"]


def test_required_cycle_surfaces_gate1_blocking_warning_when_unsupported() -> None:
    cat = _required_cycle_catalog()
    plan = CycleBreakingPlanner().build_plan(
        cat, ["Account", "Contact"], supports_atomic_graph=False
    )
    assert len(plan.blocking_warnings) == 1
    assert "Required-cycle escalation blocked" in plan.blocking_warnings[0]
    assert plan.phases == []
