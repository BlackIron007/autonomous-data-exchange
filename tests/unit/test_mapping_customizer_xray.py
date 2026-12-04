"""Unit tests for manual mapping modes (merge/split/constant/picklist), X-Ray & DDL export."""

from __future__ import annotations

import pyarrow as pa

from gtadx.engine.transform import DuckDBTransformer
from gtadx.schema.ddl_export import generate_target_field_snippets
from gtadx.schema.ir import EntityMapping, EntitySchema, FieldMapping, FieldSchema, FieldType


def _sample_target() -> EntitySchema:
    return EntitySchema(
        name="Employee__c",
        primary_key="Id",
        fields=[
            FieldSchema(
                name="Id", field_type=FieldType.STRING, is_primary_key=True, read_only=True
            ),
            FieldSchema(name="Full_Name__c", field_type=FieldType.STRING, nullable=False),
            FieldSchema(name="Primary_First__c", field_type=FieldType.STRING),
            FieldSchema(name="Region__c", field_type=FieldType.STRING),
            FieldSchema(name="Country_Code__c", field_type=FieldType.STRING),
            FieldSchema(name="Salary__c", field_type=FieldType.FLOAT64),
            FieldSchema(name="Broken_Col__c", field_type=FieldType.INT64),
        ],
    )


def test_transform_supports_merge_split_constant_and_picklist_fallback() -> None:
    src = pa.table(
        {
            "EMP_ID": ["1", "2"],
            "FIRST_NAME": ["Ananya", "Rohan"],
            "LAST_NAME": ["Sharma", "Mehta"],
            "COUNTRY": ["IN", "ZZ"],
            "SALARY": [120000.0, 95000.0],
        }
    )
    mapping = EntityMapping(
        source_entity="Emp",
        target_entity="Employee__c",
        field_mappings=[
            FieldMapping(
                source_fields=["FIRST_NAME", "LAST_NAME"],
                target_field="Full_Name__c",
                mapping_kind="merge",
            ),
            FieldMapping(
                source_field="FIRST_NAME",
                target_field="Primary_First__c",
                mapping_kind="split",
            ),
            FieldMapping(
                target_field="Region__c",
                mapping_kind="constant",
                constant_value="APAC",
            ),
            FieldMapping(
                source_field="COUNTRY",
                target_field="Country_Code__c",
                mapping_kind="picklist",
                picklist_map={"IN": "IND"},
                picklist_default="OTHER",
            ),
        ],
    )
    transformer = DuckDBTransformer()
    out = transformer.transform_and_dedup(
        source_table=src,
        source_pk="EMP_ID",
        mapping=mapping,
        target_schema=_sample_target(),
    )
    rows = out.to_pylist()
    assert rows[0]["Full_Name__c"] == "Ananya Sharma"
    assert rows[0]["Region__c"] == "APAC"
    assert rows[0]["Country_Code__c"] == "IND"
    assert rows[1]["Country_Code__c"] == "OTHER"


def test_xray_10_row_preview_redacts_pii_caps_at_10_and_reports_cell_warnings() -> None:
    rows_n = 12
    src = pa.table(
        {
            "EMP_ID": [str(i) for i in range(rows_n)],
            "FIRST_NAME": [None if i == 0 else f"User{i}" for i in range(rows_n)],
            "LAST_NAME": [None if i == 0 else "Singh" for i in range(rows_n)],
            "COUNTRY": ["IN"] * rows_n,
            "ssn": ["123-45-6789"] * rows_n,
        }
    )
    mapping = EntityMapping(
        source_entity="Emp",
        target_entity="Employee__c",
        field_mappings=[
            FieldMapping(
                source_field="FIRST_NAME",
                target_field="Full_Name__c",
                mapping_kind="direct",
            ),
            FieldMapping(
                source_field="COUNTRY",
                target_field="Broken_Col__c",
                mapping_kind="sql_expr",
                transform_sql="nonexistent_column_ref + 1",
            ),
        ],
    )
    transformer = DuckDBTransformer()
    xray = transformer.preview_transform(
        source_table=src,
        mapping=mapping,
        target_schema=_sample_target(),
        limit=10,
        redact_pii=True,
    )
    assert len(xray.rows) == 10
    assert xray.llm_tokens_at_runtime == 0
    assert xray.rows[0].source_row["ssn"] == "***6789"
    assert "Full_Name__c" in xray.rows[0].cell_warnings
    assert xray.rows[0].cell_warnings["Full_Name__c"][0].code == "null_into_non_nullable"
    assert xray.rows[0].cell_warnings["Broken_Col__c"][0].code == "sql_eval_error"


def test_ddl_and_salesforce_xml_snippets_escape_safely() -> None:
    fld = FieldSchema(
        name="Risk_&_Score__c",
        field_type=FieldType.FLOAT64,
        nullable=False,
        is_external_id=True,
        default=0.0,
    )
    snippets = generate_target_field_snippets("Department__c", fld)
    assert 'ALTER TABLE "Department__c" ADD COLUMN "Risk_&_Score__c" DOUBLE PRECISION' in (
        snippets["sql_ddl"]
    )
    assert "UNIQUE" in snippets["sql_ddl"]
    assert "<fullName>Risk_&amp;_Score__c</fullName>" in snippets["salesforce_xml"]
    assert "<externalId>true</externalId>" in snippets["salesforce_xml"]
