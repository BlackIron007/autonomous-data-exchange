"""Unit tests for NetworkX Tarjan SCC cycle-breaking planner."""

from __future__ import annotations

from gtadx.engine.planner import CycleBreakingPlanner
from gtadx.schema.ir import (
    EntitySchema,
    FieldSchema,
    FieldType,
    ForeignKeyEdge,
    SchemaCatalog,
)


def test_tarjan_scc_breaks_departments_employees_cycle() -> None:
    catalog = SchemaCatalog(
        system_name="target",
        protocol="openapi3",
        entities={
            "departments": EntitySchema(
                name="departments",
                primary_key="id",
                fields=[
                    FieldSchema(name="id", field_type=FieldType.INT64, is_primary_key=True),
                    FieldSchema(name="manager_id", field_type=FieldType.INT64, nullable=True),
                ],
                foreign_keys=[
                    ForeignKeyEdge(
                        source_entity="departments",
                        source_field="manager_id",
                        target_entity="employees",
                        target_field="id",
                        nullable=True,
                    )
                ],
            ),
            "employees": EntitySchema(
                name="employees",
                primary_key="id",
                fields=[
                    FieldSchema(name="id", field_type=FieldType.INT64, is_primary_key=True),
                    FieldSchema(name="department_id", field_type=FieldType.INT64, nullable=False),
                ],
                foreign_keys=[
                    ForeignKeyEdge(
                        source_entity="employees",
                        source_field="department_id",
                        target_entity="departments",
                        target_field="id",
                        nullable=False,
                    )
                ],
            ),
        },
    )

    plan = CycleBreakingPlanner().build_plan(catalog, ["departments", "employees"])
    assert plan.sccs == [["departments", "employees"]]
    assert [(p.mode, p.entity, p.deferred_fk_fields) for p in plan.phases] == [
        ("insert", "departments", ["manager_id"]),
        ("insert", "employees", []),
        ("patch", "departments", ["manager_id"]),
    ]
    assert plan.rollback_order == ["employees", "departments"]
