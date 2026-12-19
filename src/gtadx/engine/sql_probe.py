"""Zero-row DuckDB schema-bind validator for safe expression & predicate verification."""

from __future__ import annotations

from gtadx.engine.duckdb_config import open_duckdb
from gtadx.schema.ir import EntitySchema, FieldType

_DUCKDB_TYPES: dict[FieldType, str] = {
    FieldType.STRING: "VARCHAR",
    FieldType.INT64: "BIGINT",
    FieldType.FLOAT64: "DOUBLE",
    FieldType.BOOLEAN: "BOOLEAN",
    FieldType.DATE: "DATE",
    FieldType.TIMESTAMP_UTC: "TIMESTAMP",
    FieldType.JSON: "VARCHAR",
    FieldType.BINARY: "BLOB",
}


def _quote_ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def validate_expression_against_schema(
    expr: str,
    source_entity: EntitySchema,
    *,
    expect_boolean: bool = False,
) -> None:
    """Bind-validate a scalar SQL expression or boolean predicate against a zero-row schema table.

    Raises ValueError on safety allow-list violations or DuckDB Binder/Parser/Conversion errors.
    """
    from gtadx.schema.ai_mapper import validate_safe_scalar_sql

    validate_safe_scalar_sql(expr)

    if source_entity.fields:
        cols_def = ", ".join(
            f"CAST(NULL AS {_DUCKDB_TYPES.get(f.field_type, 'VARCHAR')}) AS {_quote_ident(f.name)}"
            for f in source_entity.fields
        )
    else:
        pk_name = source_entity.primary_key or "__row_id"
        cols_def = f"CAST(NULL AS VARCHAR) AS {_quote_ident(pk_name)}"

    con = open_duckdb(":memory:")
    try:
        con.execute(f"CREATE TABLE _schema_probe AS SELECT {cols_def} WHERE FALSE")
        if expect_boolean:
            desc = con.execute(
                f"DESCRIBE SELECT ({expr}) AS _gt_probe_expr FROM _schema_probe"
            ).fetchone()
            expr_type = str(desc[1]).upper() if desc and len(desc) >= 2 else ""
            if expr_type != "BOOLEAN":
                raise ValueError(
                    f"Expected a BOOLEAN predicate, got {expr_type or 'UNKNOWN'} for {expr!r}"
                )
            con.execute(f"SELECT COUNT(*) FROM _schema_probe WHERE ({expr})")
        else:
            con.execute(f"SELECT ({expr}) FROM _schema_probe LIMIT 0")
    except Exception as exc:
        kind = "predicate" if expect_boolean else "expression"
        raise ValueError(
            f"Invalid DuckDB {kind} against schema {source_entity.name!r}: {exc}"
        ) from exc
    finally:
        con.close()


def humanize_sql_validation_error(err: Exception | str, *, target_field: str = "") -> str:
    """Translate DuckDB bind/parse exceptions into concise plain-English guidance."""
    raw = str(err)
    low = raw.lower()
    prefix = f"Formula for '{target_field}'" if target_field else "Formula"
    if "not found in from clause" in low or "referenced column" in low:
        return (
            f"{prefix} references a column that does not exist in the source table. "
            "Quote exact source column names (for example, TRIM(\"Route\"))."
        )
    if (
        "cannot mix values of type" in low
        or "conversion error" in low
        or "no function matches" in low
    ):
        return (
            f"{prefix} combines incompatible data types. "
            "Check that text, number, date, and true/false comparisons match the column types."
        )
    if "parser" in low or "syntax error" in low:
        return f"{prefix} has a syntax error. Check quotes, parentheses, and operators."
    if "unsafe" in low or "rejected" in low:
        return (
            f"{prefix} uses disallowed SQL syntax. "
            "Only simple single-value expressions without SELECT/FROM/DML are permitted."
        )
    return f"{prefix} could not be validated against the source table columns."
