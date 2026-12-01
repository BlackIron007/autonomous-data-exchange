"""Unit tests for SequenceGuard, BlastRadiusAnalyzer, and parent-ID batch sorting."""

from __future__ import annotations

import pyarrow as pa

from gtadx.engine.transform import DuckDBTransformer
from gtadx.preflight.blast_radius import BlastRadiusAnalyzer
from gtadx.preflight.sequence_guard import SequenceGuard
from gtadx.schema.ir import (
    EntityMapping,
    EntitySchema,
    FieldMapping,
    FieldSchema,
    FieldType,
    MappingSpec,
    SchemaCatalog,
    SequenceStrategy,
    SideEffectDescriptor,
)


def test_sequence_guard_and_blast_radius_report() -> None:
    target_catalog = SchemaCatalog(
        system_name="target_api",
        protocol="openapi3",
        entities={
            "departments": EntitySchema(
                name="departments",
                primary_key="id",
                fields=[
                    FieldSchema(
                        name="id",
                        field_type=FieldType.INT64,
                        is_primary_key=True,
                        is_auto_number=True,
                        sequence_name="dept_id_seq",
                        read_only=True,
                    ),
                    FieldSchema(
                        name="dept_code",
                        field_type=FieldType.STRING,
                        is_auto_number=True,
                        sequence_name="dept_code_seq",
                        read_only=True,
                    ),
                    FieldSchema(name="name", field_type=FieldType.STRING, nullable=False),
                ],
                side_effects=[
                    SideEffectDescriptor(
                        kind="trigger",
                        name="AuditTrigger",
                        entity="departments",
                        severity="high",
                        description="Fires audit webhook on insert",
                    ),
                    SideEffectDescriptor(
                        kind="validation_rule",
                        name="BudgetPositive",
                        entity="departments",
                        blocking=True,
                        severity="medium",
                    ),
                ],
            )
        },
    )
    mapping = MappingSpec(
        entities=[
            EntityMapping(
                source_entity="src_depts",
                target_entity="departments",
                field_mappings=[
                    FieldMapping(source_field="title", target_field="name"),
                    FieldMapping(source_field="legacy_code", target_field="dept_code"),
                ],
            )
        ]
    )

    analyzer = BlastRadiusAnalyzer()
    report = analyzer.analyze(
        target_catalog=target_catalog,
        mapping=mapping,
        estimated_row_counts={"src_depts": 1200},
    )

    assert len(report.sequence_findings) == 2
    assert any("direct inserts will be rejected" in f.warning for f in report.sequence_findings)
    assert report.irreversible_risk_score > 50
    gap_warnings = SequenceGuard.rollback_sequence_warnings(report.sequence_findings)
    assert len(gap_warnings) == 2
    assert "SEQUENCE GAP WARNING" in gap_warnings[0]


def test_duckdb_transformer_drops_readonly_autonumber_and_sorts_by_parent() -> None:
    target_schema = EntitySchema(
        name="employees",
        primary_key="id",
        fields=[
            FieldSchema(
                name="id",
                field_type=FieldType.INT64,
                is_primary_key=True,
                is_auto_number=True,
                read_only=True,
            ),
            FieldSchema(name="full_name", field_type=FieldType.STRING),
            FieldSchema(name="department_id", field_type=FieldType.INT64),
        ],
    )
    mapping = EntityMapping(
        source_entity="src_emp",
        target_entity="employees",
        field_mappings=[
            FieldMapping(source_field="emp_id", target_field="id"),
            FieldMapping(source_field="emp_name", target_field="full_name"),
            FieldMapping(source_field="dept_ref", target_field="department_id"),
        ],
        sequence_strategy=SequenceStrategy.READ_ONLY_SKIP,
    )
    table = pa.table(
        {
            "emp_id": [1, 2, 3],
            "emp_name": ["Zoe", "Bob", "Amy"],
            "dept_ref": [20, 10, 10],
        }
    )

    transformed = DuckDBTransformer().transform_and_dedup(
        source_table=table,
        source_pk="emp_id",
        mapping=mapping,
        target_schema=target_schema,
        parent_sort_field="department_id",
    )
    assert "id" not in transformed.column_names
    assert transformed.column("department_id").to_pylist() == [10, 10, 20]
    assert transformed.column("__source_id").to_pylist() == ["2", "3", "1"]
