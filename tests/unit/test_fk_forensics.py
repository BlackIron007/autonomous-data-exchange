"""Unit tests for Hidden Relationship Forensics (DuckDB FK inclusion & noise suppression)."""

from __future__ import annotations

import pyarrow as pa

from gtadx.schema.fk_forensics import RelationshipForensicsAnalyzer
from gtadx.schema.ir import EntitySchema, FieldSchema, FieldType, ForeignKeyEdge, SchemaCatalog


def test_forensics_discovers_nullable_hidden_fk_and_suppresses_low_cardinality_noise() -> None:
    catalog = SchemaCatalog(
        system_name="erp",
        protocol="sql",
        entities={
            "Clients": EntitySchema(
                name="Clients",
                primary_key="CLIENT_KEY",
                fields=[
                    FieldSchema(
                        name="CLIENT_KEY", field_type=FieldType.STRING, is_primary_key=True
                    ),
                    FieldSchema(name="STATUS_CODE", field_type=FieldType.STRING),
                    FieldSchema(name="IS_ACTIVE", field_type=FieldType.BOOLEAN),
                ],
            ),
            "Invoices": EntitySchema(
                name="Invoices",
                primary_key="INV_ID",
                fields=[
                    FieldSchema(name="INV_ID", field_type=FieldType.STRING, is_primary_key=True),
                    FieldSchema(
                        name="LEGACY_REF_01", field_type=FieldType.STRING, nullable=True
                    ),  # hidden FK with NULLs and blanks!
                    FieldSchema(name="KNOWN_CLIENT", field_type=FieldType.STRING),
                    FieldSchema(name="INV_STATUS", field_type=FieldType.STRING),
                    FieldSchema(name="PAID_FLAG", field_type=FieldType.BOOLEAN),
                    FieldSchema(name="NOTES", field_type=FieldType.STRING),
                ],
                foreign_keys=[
                    ForeignKeyEdge(
                        source_entity="Invoices",
                        source_field="KNOWN_CLIENT",
                        target_entity="Clients",
                        target_field="CLIENT_KEY",
                    )
                ],
            ),
            "Regions": EntitySchema(
                name="Regions",
                primary_key="REG_CODE",
                fields=[
                    FieldSchema(name="REG_CODE", field_type=FieldType.STRING, is_primary_key=True),
                ],
            ),
        },
    )

    clients_tbl = pa.table(
        {
            "CLIENT_KEY": ["C001", "C002", "C003", "C004", "C005", "C006"],
            "STATUS_CODE": ["Active", "Active", "Archived", "Active", "Archived", "Pending"],
            "IS_ACTIVE": [True, True, False, True, False, True],
        }
    )
    invoices_tbl = pa.table(
        {
            "INV_ID": ["I1", "I2", "I3", "I4", "I5", "I6", "I7", "I8"],
            # 6 non-null non-blank valid FKs + 1 NULL + 1 blank -> 100% inclusion
            "LEGACY_REF_01": ["C001", "C002", None, "C003", "", "C004", "C005", "C006"],
            "KNOWN_CLIENT": ["C001", "C002", "C003", "C004", "C005", "C006", "C001", "C002"],
            # Low cardinality enum that happens to match Regions (3 values)
            "INV_STATUS": [
                "Active",
                "Pending",
                "Closed",
                "Active",
                "Pending",
                "Closed",
                "Active",
                "Pending",
            ],
            "PAID_FLAG": [True, False, True, False, True, False, True, False],
            "NOTES": [
                "Quarterly enterprise audit invoice settlement note" for _ in range(8)
            ],
        }
    )
    regions_tbl = pa.table(
        {
            "REG_CODE": ["Active", "Pending", "Closed"],
        }
    )

    analyzer = RelationshipForensicsAnalyzer(min_overlap=0.90, min_distinct=3)
    edges = analyzer.analyze(
        catalog=catalog,
        tables_by_entity={
            "Clients": clients_tbl,
            "Invoices": invoices_tbl,
            "Regions": regions_tbl,
        },
    )

    pairs = {(e.source_entity, e.source_col, e.target_entity, e.target_col) for e in edges}
    # Hidden FK with NULL/blanks detected accurately even though column is named LEGACY_REF_01!
    assert ("Invoices", "LEGACY_REF_01", "Clients", "CLIENT_KEY") in pairs
    # Formal KNOWN_CLIENT FK skipped (no duplicates)
    assert ("Invoices", "KNOWN_CLIENT", "Clients", "CLIENT_KEY") not in pairs
    # Low-cardinality unrelated enum/bool suppressed cleanly
    assert ("Invoices", "INV_STATUS", "Regions", "REG_CODE") not in pairs
    assert not any(e.source_col == "PAID_FLAG" for e in edges)

    hit = next(e for e in edges if e.source_col == "LEGACY_REF_01")
    assert hit.overlap_ratio == 1.0
    assert hit.source_distinct_count == 6
