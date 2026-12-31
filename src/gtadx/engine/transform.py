"""DuckDB vectorized mapping projection, natural-key dedup, X-Ray preview & parent sorting."""

from __future__ import annotations

import re
from typing import Any, Literal

import pyarrow as pa
from pydantic import BaseModel, Field

from gtadx.engine import financial
from gtadx.engine.duckdb_config import open_duckdb
from gtadx.engine.sql_probe import validate_expression_against_schema
from gtadx.hygiene.normalize import standardize_table_for_mapping
from gtadx.schema.ai_mapper import validate_safe_scalar_sql
from gtadx.schema.ir import EntityMapping, EntitySchema, FieldMapping, FieldType, SequenceStrategy
from gtadx.security.redactor import redact_dict

_PII_SENSITIVE_TAIL_TOKENS = (
    "ssn",
    "tax_id",
    "tin",
    "pan",
    "aadhaar",
    "aadhar",
    "national_id",
    "gstin",
    "passport",
    "iban",
    "routing",
    "bank_account",
    "credit_card",
    "card_number",
    "cvv",
    "password",
    "secret",
    "token",
    "salary",
)
_EMAIL_VALUE_RE = re.compile(
    r"^([A-Za-z0-9._%+-]+)@([A-Za-z0-9.-]+\.[A-Za-z]{2,})$"
)
_INLINE_EMAIL_RE = re.compile(
    r"([A-Za-z0-9._%+-]+)@([A-Za-z0-9.-]+\.[A-Za-z]{2,})"
)
_PHONE_VALUE_RE = re.compile(
    r"^(?!\d{4}-\d{2}-\d{2}$)"
    r"(?!\d{1,2}[.-]\d{1,2}[.-]\d{4}$)"
    r"(?!\d+\.\d+$)"
    r"(?!\d{1,9}$)"
    r"\+?[0-9][0-9\s().-]{6,}[0-9]$"
)


class XRayCellWarning(BaseModel):
    """Per-cell validation or conversion diagnostic surfaced during 10-Row X-Ray Preview."""

    target_field: str
    severity: Literal["warning", "error"] = "warning"
    code: str
    message: str


class XRayPreviewRow(BaseModel):
    """Single source-to-target transformed row in 10-Row X-Ray Preview."""

    row_index: int
    source_row: dict[str, Any]
    target_row: dict[str, Any]
    cell_warnings: dict[str, list[XRayCellWarning]] = Field(default_factory=dict)


class XRayPreviewResult(BaseModel):
    """Result returned by DuckDBTransformer.preview_transform."""

    rows: list[XRayPreviewRow]
    warning_count: int = 0
    error_count: int = 0
    llm_tokens_at_runtime: int = 0


def _field_to_arrow_type(ft: FieldType) -> pa.DataType:
    return {
        FieldType.STRING: pa.string(),
        FieldType.INT64: pa.int64(),
        FieldType.FLOAT64: pa.float64(),
        FieldType.BOOLEAN: pa.bool_(),
        FieldType.TIMESTAMP_UTC: pa.timestamp("us", tz="UTC"),
        FieldType.DATE: pa.date32(),
        FieldType.JSON: pa.string(),
        FieldType.BINARY: pa.binary(),
    }.get(ft, pa.string())


def presence_columns(mapping: EntityMapping, schema: EntitySchema) -> dict[str, tuple[str, str]]:
    """Track direct relationship inputs across padding, sorting and projection."""
    fields = {e.source_field for e in schema.foreign_keys}
    fields.update(f.name for f in schema.fields if f.has_server_default or f.default is not None)
    return {
        f"__gtadx_present_{i}": (fm.effective_source_fields()[0], fm.target_field)
        for i, fm in enumerate(mapping.field_mappings)
        if fm.target_field in fields and fm.mapping_kind == "direct"
        and not fm.transform_sql and not fm.default_if_empty and fm.effective_source_fields()
    }


def pad_missing_source_fields(table: pa.Table, source_schema: EntitySchema) -> pa.Table:
    """Append user-added custom source fields missing from raw read batches using defaults."""
    existing = set(table.column_names)
    missing = [f for f in source_schema.fields if f.name not in existing]
    out = table
    n_rows = out.num_rows
    if n_rows == 0:
        for fld in missing:
            arr = pa.array([], type=_field_to_arrow_type(fld.field_type))
            out = out.append_column(fld.name, arr)
        if out.num_columns == 0:
            pk_name = source_schema.primary_key or "__row_id"
            out = out.append_column(pk_name, pa.array([], type=pa.string()))
        return out
    if not missing:
        return out
    for fld in missing:
        val = fld.default
        if val is not None:
            try:
                if fld.field_type == FieldType.INT64:
                    val = int(val)
                elif fld.field_type == FieldType.FLOAT64:
                    val = float(val)
                elif fld.field_type == FieldType.BOOLEAN:
                    val = str(val).strip().lower() in {"1", "true", "yes"}
            except (ValueError, TypeError):
                pass
        arr = pa.array([val] * n_rows, type=_field_to_arrow_type(fld.field_type))
        out = out.append_column(fld.name, arr)
    return out


def _sql_literal(value: Any) -> str:
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return "TRUE" if value else "FALSE"
    if isinstance(value, (int, float)):
        return str(value)
    escaped = str(value).replace("'", "''")
    return f"'{escaped}'"


def _quote_ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def build_field_expr_sql(fm: FieldMapping) -> str:
    """Compile a FieldMapping (direct, merge, split, constant, picklist, sql_expr) to scalar SQL."""
    kind = fm.mapping_kind
    sources = fm.effective_source_fields()

    if kind == "constant":
        return f"({_sql_literal(fm.constant_value)})"

    expr_sql: str
    if kind == "picklist":
        if not sources:
            raise ValueError(f"Picklist mapping for {fm.target_field!r} requires a source_field")
        src_ident = _quote_ident(sources[0])
        if not fm.picklist_map:
            expr_sql = (
                _sql_literal(fm.picklist_default)
                if fm.picklist_default is not None
                else src_ident
            )
        else:
            clauses = " ".join(
                f"WHEN {_sql_literal(k)} THEN {_sql_literal(v)}"
                for k, v in fm.picklist_map.items()
            )
            else_sql = (
                _sql_literal(fm.picklist_default)
                if fm.picklist_default is not None
                else f"CAST({src_ident} AS VARCHAR)"
            )
            expr_sql = f"(CASE CAST({src_ident} AS VARCHAR) {clauses} ELSE {else_sql} END)"
    elif fm.transform_sql:
        validate_safe_scalar_sql(fm.transform_sql)
        expr_sql = f"({fm.transform_sql})"
    elif kind == "merge":
        if not sources:
            raise ValueError(f"Merge mapping for {fm.target_field!r} requires source_fields")
        cols = ", ".join(_quote_ident(s) for s in sources)
        expr_sql = f"CONCAT_WS(' ', {cols})"
    elif kind == "split":
        if not sources:
            raise ValueError(f"Split mapping for {fm.target_field!r} requires source_field")
        delim = fm.split_delimiter if fm.split_delimiter else " "
        part_idx = int(fm.split_index) if fm.split_index != 0 else 1
        expr_sql = (
            f"SPLIT_PART(CAST({_quote_ident(sources[0])} AS VARCHAR), "
            f"{_sql_literal(delim)}, {part_idx})"
        )
    else:
        if not sources:
            raise ValueError(f"Direct mapping for {fm.target_field!r} requires source_field")
        expr_sql = _quote_ident(sources[0])

    if fm.default_if_empty is not None and fm.default_if_empty != "":
        fallback_lit = _sql_literal(fm.default_if_empty)
        return f"COALESCE(NULLIF(TRIM(CAST(({expr_sql}) AS VARCHAR)), ''), {fallback_lit})"
    return expr_sql


def build_field_projection_sql(fm: FieldMapping) -> str:
    """Compile a FieldMapping to a `SELECT` column projection SQL string."""
    target_ident = _quote_ident(fm.target_field)
    return f"{build_field_expr_sql(fm)} AS {target_ident}"


def validate_field_mapping_sql(fm: FieldMapping, source_entity: EntitySchema) -> None:
    """Validate FieldMapping transform_sql and default_if_empty against source_entity in DuckDB."""
    if fm.transform_sql is not None and fm.transform_sql.strip():
        validate_expression_against_schema(
            fm.transform_sql, source_entity, expect_boolean=False
        )
    if fm.transform_sql or (fm.default_if_empty is not None and fm.default_if_empty != ""):
        expr_sql = build_field_expr_sql(fm)
        validate_expression_against_schema(expr_sql, source_entity, expect_boolean=False)


def _mask_email_literal(text: str) -> str:
    m = _EMAIL_VALUE_RE.match(text.strip())
    if m:
        local, domain = m.group(1), m.group(2)
        return f"{local[0]}***@{domain}"
    return _INLINE_EMAIL_RE.sub(lambda mm: f"{mm.group(1)[0]}***@{mm.group(2)}", text)


def _mask_phone_literal(text: str) -> str:
    digits = re.sub(r"\D+", "", text)
    if len(digits) >= 4:
        return f"***-***-{digits[-4:]}"
    return "***"


_MULTI_WORD_PII_TOKENS = (
    "tax_id",
    "national_id",
    "credit_card",
    "card_number",
    "bank_account",
)


def _is_sensitive_tail_key(key: str) -> bool:
    spaced = re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", key).lower()
    tokens = [t for t in re.split(r"[^a-z0-9]+", spaced) if t]
    joined = "_".join(tokens)
    if any(tok in joined for tok in _MULTI_WORD_PII_TOKENS):
        return True
    tok_set = set(tokens)
    return any(tok in tok_set for tok in _PII_SENSITIVE_TAIL_TOKENS)


def _mask_pii_fields(row: dict[str, Any]) -> dict[str, Any]:
    cleaned = redact_dict(row)
    out: dict[str, Any] = {}
    for key, val in cleaned.items():
        if val is None:
            out[key] = None
            continue
        low = key.lower()
        text = str(val)
        if not text.strip():
            out[key] = val
            continue
        if _is_sensitive_tail_key(key):
            tail = text[-4:] if len(text) > 4 else ""
            out[key] = f"***{tail}"
        elif (
            "email" in low
            or "e_mail" in low
            or low == "mail"
            or _EMAIL_VALUE_RE.match(text.strip())
        ):
            out[key] = _mask_email_literal(text)
        elif "dob" in low or "birth" in low:
            out[key] = "****-**-**"
        elif any(tok in low for tok in ("address", "street")):
            out[key] = "*** (redacted)"
        elif (
            "phone" in low
            or "mobile" in low
            or "tel" in low
            or (
                _PHONE_VALUE_RE.match(text.strip())
                and not re.match(r"^\d{4}-\d{2}-\d{2}$", text.strip())
            )
        ):
            out[key] = _mask_phone_literal(text)
        elif isinstance(val, str) and _INLINE_EMAIL_RE.search(val):
            out[key] = _mask_email_literal(val)
        else:
            out[key] = val
    return out


class DuckDBTransformer:
    """Transforms Arrow batches using embedded DuckDB SQL with zero Python row loops."""

    def transform_and_dedup(
        self,
        *,
        source_table: pa.Table,
        source_pk: str,
        mapping: EntityMapping,
        target_schema: EntitySchema,
        parent_sort_field: str | None = None,
        presence: dict[str, tuple[str, str]] | None = None,
        preserve: frozenset[str] | None = None,
    ) -> pa.Table:
        """Apply field mappings, drop read-only auto-numbers, dedup on match_keys, and sort."""
        if source_table.num_rows == 0:
            return source_table

        source_table, _ = standardize_table_for_mapping(
            source_table, mapping=mapping, target_schema=target_schema,
            preserve=preserve or {source_pk},
        )

        auto_readonly = {
            f.name
            for f in target_schema.fields
            if f.is_auto_number and mapping.sequence_strategy == SequenceStrategy.READ_ONLY_SKIP
        }

        select_exprs: list[str] = [f'CAST({_quote_ident(source_pk)} AS VARCHAR) AS "__source_id"']
        for marker in presence or {}:
            if marker in source_table.column_names:
                select_exprs.append(_quote_ident(marker))
        projected_targets: list[str] = []
        seen_targets: set[str] = set()
        for fm in mapping.field_mappings:
            if fm.target_field in auto_readonly:
                continue
            if fm.target_field in seen_targets:
                raise ValueError(f"Duplicate target field mapping: {fm.target_field!r}")
            seen_targets.add(fm.target_field)
            projected_targets.append(fm.target_field)
            select_exprs.append(build_field_projection_sql(fm))

        con = open_duckdb(":memory:")
        try:
            con.register("raw_src", source_table)
            proj_sql = f"SELECT {', '.join(select_exprs)} FROM raw_src"

            valid_keys = (
                [k for k in mapping.match_keys if k in projected_targets]
                if mapping.match_keys
                else []
            )

            if valid_keys:
                partition_expr = ", ".join(_quote_ident(k) for k in valid_keys)
                dedup_sql = f"""
                    WITH projected AS ({proj_sql}),
                    ranked AS (
                        SELECT *,
                               ROW_NUMBER() OVER (
                                   PARTITION BY {partition_expr}
                                   ORDER BY "__source_id" ASC
                               ) AS __rn
                        FROM projected
                    )
                    SELECT * EXCLUDE (__rn)
                    FROM ranked
                    WHERE __rn = 1
                """
            else:
                dedup_sql = proj_sql

            if parent_sort_field and parent_sort_field in projected_targets:
                final_sql = (
                    f"SELECT * FROM ({dedup_sql}) "
                    f'ORDER BY {_quote_ident(parent_sort_field)} ASC NULLS LAST, "__source_id" ASC'
                )
            else:
                final_sql = f'SELECT * FROM ({dedup_sql}) ORDER BY "__source_id" ASC'

            return con.sql(final_sql).to_arrow_table()
        finally:
            con.close()

    def preview_transform(
        self,
        *,
        source_table: pa.Table,
        mapping: EntityMapping,
        target_schema: EntitySchema,
        limit: int = 10,
        redact_pii: bool = True,
    ) -> XRayPreviewResult:
        """Execute field rules over <=10 sample rows in ephemeral DuckDB returning X-Ray diffs."""
        capped = min(max(1, limit), 10)
        sample_table = source_table.slice(0, min(capped, source_table.num_rows))
        raw_sources = sample_table.to_pylist()
        if not raw_sources:
            return XRayPreviewResult(rows=[], warning_count=0, error_count=0)

        standardized_sample, _ = standardize_table_for_mapping(
            sample_table, mapping=mapping, target_schema=target_schema
        )

        auto_readonly = {
            f.name
            for f in target_schema.fields
            if f.is_auto_number and mapping.sequence_strategy == SequenceStrategy.READ_ONLY_SKIP
        }
        tgt_field_meta = {f.name: f for f in target_schema.fields}

        con = open_duckdb(":memory:")
        col_outputs: dict[str, list[Any]] = {}
        col_errors: dict[str, str] = {}
        try:
            con.register("xray_src", standardized_sample)
            for fm in mapping.field_mappings:
                if fm.target_field in auto_readonly:
                    continue
                if fm.target_field in col_outputs or fm.target_field in col_errors:
                    col_errors[fm.target_field] = (
                        f"Duplicate target mapping for {fm.target_field!r}"
                    )
                    continue
                try:
                    proj_sql = build_field_projection_sql(fm)
                    tbl = con.sql(f"SELECT {proj_sql} FROM xray_src").to_arrow_table()
                    col_outputs[fm.target_field] = tbl.column(0).to_pylist()
                except Exception as exc:
                    col_errors[fm.target_field] = str(exc)
                    col_outputs[fm.target_field] = [None] * len(raw_sources)
        finally:
            con.close()

        from gtadx.hygiene.readiness import SchemaReadinessValidator

        policies = {
            name: control for control in mapping.financial_controls
            for name in (control.amount_field, control.currency_field) if name
        }
        preview_rows: list[XRayPreviewRow] = []
        warning_count = 0
        error_count = 0

        for idx, src_row in enumerate(raw_sources):
            tgt_row: dict[str, Any] = {}
            cell_warnings: dict[str, list[XRayCellWarning]] = {}

            for fm in mapping.field_mappings:
                tf_name = fm.target_field
                if tf_name in auto_readonly:
                    continue
                val = col_outputs.get(tf_name, [None] * len(raw_sources))[idx]
                warns: list[XRayCellWarning] = []
                if tf_name in policies and tf_name not in col_errors:
                    try:
                        val = financial.canonical_cell(
                            val, tf_name, policies[tf_name], target_schema,
                        )
                    except ValueError:
                        warns.append(XRayCellWarning(
                            target_field=tf_name, severity="error",
                            code="invalid_financial_value", message=financial.INVALID,
                        ))
                        error_count += 1
                        val = None
                tgt_row[tf_name] = val

                if tf_name in col_errors:
                    warns.append(
                        XRayCellWarning(
                            target_field=tf_name,
                            severity="error",
                            code="sql_eval_error",
                            message=col_errors[tf_name],
                        )
                    )
                    error_count += 1
                else:
                    tf_meta = tgt_field_meta.get(tf_name)
                    if tf_meta is not None:
                        for issue in SchemaReadinessValidator.validate_cell_value(
                            fld=tf_meta,
                            value=val,
                            entity_mapping=mapping,
                            target_schema=target_schema,
                        ):
                            sev: Literal["warning", "error"] = (
                                "error" if issue["severity"] == "error" else "warning"
                            )
                            warns.append(
                                XRayCellWarning(
                                    target_field=tf_name,
                                    severity=sev,
                                    code=issue["code"],
                                    message=issue["message"],
                                )
                            )
                            if sev == "error":
                                error_count += 1
                            else:
                                warning_count += 1

                if warns:
                    cell_warnings[tf_name] = warns

            safe_src = _mask_pii_fields(src_row) if redact_pii else redact_dict(src_row)
            safe_tgt = _mask_pii_fields(tgt_row) if redact_pii else redact_dict(tgt_row)
            preview_rows.append(
                XRayPreviewRow(
                    row_index=idx + 1,
                    source_row=safe_src,
                    target_row=safe_tgt,
                    cell_warnings=cell_warnings,
                )
            )

        return XRayPreviewResult(
            rows=preview_rows,
            warning_count=warning_count,
            error_count=error_count,
            llm_tokens_at_runtime=0,
        )
