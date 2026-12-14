"""Metadata-only Plain-English Business Rule Compiler & DuckDB Impact Engine."""

from __future__ import annotations

import re
import uuid
from typing import Any, Literal

import pyarrow as pa
from pydantic import BaseModel, ConfigDict, Field, field_validator

from gtadx.engine.duckdb_config import open_duckdb
from gtadx.engine.transform import _mask_pii_fields
from gtadx.schema.ai_mapper import validate_safe_scalar_sql
from gtadx.schema.ir import EntitySchema, FieldSchema, FieldType
from gtadx.schema.llm_provider import AINotConfiguredError, UniversalLLMClient
from gtadx.security.redactor import redact_dict

_PREDICATE_RE = re.compile(
    r"^(?P<lhs>\"(?:[^\"]|\"\")+\"|[A-Za-z_][A-Za-z0-9_ \-]*?)\s*"
    r"(?P<op>is\s+not|is|>=|<=|!=|<>|==|=|>|<)\s*"
    r"(?P<rhs>.+)$",
    re.IGNORECASE,
)
_SET_WHEN_RE = re.compile(
    r"\bset\s+(?P<col>\"(?:[^\"]|\"\")+\"|[A-Za-z_][A-Za-z0-9_ \-]*?)\s*(?:=|to)\s*"
    r"(?P<val>'[^']*'|-?\d+(?:\.\d+)?|true|false|null)"
    r"(?:\s+when\s+(?P<cond>.+))?$",
    re.IGNORECASE,
)
_SPLIT_OR_RE = re.compile(r"\s+\bor\b\s+(?=(?:[^']*'[^']*')*[^']*$)", re.IGNORECASE)
_SPLIT_AND_RE = re.compile(r"\s+\band\b\s+(?=(?:[^']*'[^']*')*[^']*$)", re.IGNORECASE)


class BusinessRuleSpec(BaseModel):
    """Validated DuckDB business rule compiled from plain English."""

    model_config = ConfigDict(extra="ignore")

    rule_id: str
    entity: str
    rule_text: str
    exclude_where_sql: str | None = None
    column_updates: dict[str, str] = Field(default_factory=dict)
    rationale: str = ""
    used_fallback: bool = False
    llm_tokens_at_runtime: int = 0

    @field_validator("rationale", mode="before")
    @classmethod
    def _coerce_rationale(cls, value: Any) -> str:
        return "" if value is None else str(value)


class RuleSampleDiff(BaseModel):
    """Single row impact diff produced during DuckDB transient preview."""

    row_index: int
    status: Literal["EXCLUDED", "MODIFIED", "UNCHANGED"]
    before_row: dict[str, Any]
    after_row: dict[str, Any]


class RuleImpactPreview(BaseModel):
    """Live Impact Diff metrics and redacted sample diffs returned prior to Gate 2 lock."""

    rule: BusinessRuleSpec
    rows_before: int
    rows_excluded: int
    rows_modified: int
    sample_diffs: list[RuleSampleDiff] = Field(default_factory=list)
    llm_tokens_at_runtime: int = 0


def _quote(ident: str) -> str:
    return '"' + ident.replace('"', '""') + '"'


def _resolve_field(name: str, schema: EntitySchema) -> FieldSchema | None:
    stripped = name.strip()
    if stripped.startswith('"') and stripped.endswith('"') and len(stripped) >= 2:
        stripped = stripped[1:-1].replace('""', '"').strip()
    low = stripped.lower()
    norm = re.sub(r"[^a-z0-9]+", "_", low).strip("_")
    for f in schema.fields:
        if f.name.lower() == low:
            return f
    for f in schema.fields:
        f_norm = re.sub(r"[^a-z0-9]+", "_", f.name.lower()).strip("_")
        if f_norm == norm and norm:
            return f
    return None


def _resolve_year_expr(schema: EntitySchema) -> str:
    direct = _resolve_field("year", schema)
    if direct is not None:
        return _quote(direct.name)
    for f in schema.fields:
        if f.field_type in {FieldType.DATE, FieldType.TIMESTAMP_UTC}:
            return f'EXTRACT(YEAR FROM TRY_CAST({_quote(f.name)} AS TIMESTAMP))'
    for f in schema.fields:
        low = f.name.lower()
        if any(tok in low for tok in ("year", "date", "created", "updated")):
            return f'EXTRACT(YEAR FROM TRY_CAST({_quote(f.name)} AS TIMESTAMP))'
    raise ValueError(f"Cannot resolve 'year' predicate on entity {schema.name!r}")


def _format_literal(raw_rhs: str) -> str:
    s = raw_rhs.strip()
    low = s.lower()
    if low == "null":
        return "NULL"
    if low in {"true", "false"}:
        return "TRUE" if low == "true" else "FALSE"
    if (s.startswith("'") and s.endswith("'")) or (s.startswith('"') and s.endswith('"')):
        inner = s[1:-1].replace("'", "''")
        return f"'{inner}'"
    if re.match(r"^-?\d+(?:\.\d+)?$", s):
        return s
    escaped = s.replace("'", "''")
    return f"'{escaped}'"


def _numeric_expr_from_varchar(col_sql: str) -> str:
    """Safely cast currency/accounting strings (e.g. '₹-500', '($1,200.00)') to DOUBLE."""
    cleaned = f"REGEXP_REPLACE(CAST({col_sql} AS VARCHAR), '[^0-9.-]', '', 'g')"
    return (
        f"(CASE WHEN REGEXP_MATCHES(TRIM(CAST({col_sql} AS VARCHAR)), '^\\([^)]+\\)$') "
        f"THEN -TRY_CAST({cleaned} AS DOUBLE) "
        f"ELSE TRY_CAST({cleaned} AS DOUBLE) END)"
    )


def _compile_atomic_predicate(atom: str, schema: EntitySchema) -> str:
    m = _PREDICATE_RE.match(atom.strip())
    if not m:
        raise ValueError(f"Unsupported rule predicate clause: {atom!r}")
    lhs_raw = m.group("lhs")
    op_raw = re.sub(r"\s+", " ", m.group("op").strip().lower())
    rhs_raw = m.group("rhs").strip()

    fld: FieldSchema | None = None
    if lhs_raw.lower() == "year" and _resolve_field("year", schema) is None:
        lhs_sql = _resolve_year_expr(schema)
    else:
        fld = _resolve_field(lhs_raw, schema)
        if fld is None:
            raise ValueError(f"Unknown field {lhs_raw!r} on entity {schema.name!r}")
        lhs_sql = _quote(fld.name)

    if rhs_raw.lower() == "null":
        if op_raw in {"is", "=", "=="}:
            return f"{lhs_sql} IS NULL"
        if op_raw in {"is not", "!=", "<>"}:
            return f"{lhs_sql} IS NOT NULL"
        raise ValueError(f"Unsupported NULL operator {op_raw!r}")

    if (
        fld is not None
        and fld.field_type == FieldType.STRING
        and re.match(r"^-?\d+(?:\.\d+)?$", rhs_raw)
    ):
        lhs_sql = _numeric_expr_from_varchar(lhs_sql)

    rhs_sql = _format_literal(rhs_raw)
    op_map = {"is": "=", "is not": "!=", "==": "=", "=": "=", "!=": "!=", "<>": "!="}
    sql_op = op_map.get(op_raw, op_raw)
    return f"{lhs_sql} {sql_op} {rhs_sql}"


def _compile_condition(cond_text: str, schema: EntitySchema) -> str:
    or_parts = [p.strip() for p in _SPLIT_OR_RE.split(cond_text.strip()) if p.strip()]
    if not or_parts:
        raise ValueError("Empty rule condition")
    compiled_ors: list[str] = []
    for or_part in or_parts:
        and_parts = [p.strip() for p in _SPLIT_AND_RE.split(or_part) if p.strip()]
        compiled_ands = [_compile_atomic_predicate(p, schema) for p in and_parts]
        if len(compiled_ands) > 1:
            compiled_ors.append("(" + " AND ".join(compiled_ands) + ")")
        else:
            compiled_ors.append(compiled_ands[0])
    return " OR ".join(compiled_ors)


def deterministic_compile_business_rule(
    *,
    schema: EntitySchema,
    rule_text: str,
    rule_id: str | None = None,
) -> BusinessRuleSpec:
    """Parse plain-English exclude and conditional set clauses deterministically without an LLM."""
    text = rule_text.strip()
    if not text:
        raise ValueError("Rule text cannot be empty")
    if "\x00" in text or len(text) > 2000:
        raise ValueError("Rule text is invalid or exceeds maximum allowed length")

    # Extract optional exclusion clause & assignment clauses
    exclude_sql: str | None = None
    column_updates: dict[str, str] = {}

    # Split major segments before ", and set" / "; and set" / " and set " / "; "
    segments = re.split(
        r"(?:,\s+and\s+|;\s*|\s+\band\b\s+(?=set\b))(?=(?:[^']*'[^']*')*[^']*$)",
        text,
        flags=re.IGNORECASE,
    )
    for seg in segments:
        s = seg.strip().rstrip(".")
        if not s:
            continue
        excl_m = re.match(
            r"^(?:exclude(?:\s+records|\s+rows)?\s+where|drop\s+rows\s+where|filter\s+out)\s+(.+)$",
            s,
            re.IGNORECASE,
        )
        if excl_m:
            cond_expr = _compile_condition(excl_m.group(1), schema)
            exclude_sql = cond_expr if not exclude_sql else f"({exclude_sql}) OR ({cond_expr})"
            continue

        keep_m = re.match(r"^keep\s+(?:only\s+)?(?:records\s+where\s+)?(.+)$", s, re.IGNORECASE)
        if keep_m:
            cond_expr = _compile_condition(keep_m.group(1), schema)
            excl = f"NOT COALESCE(({cond_expr}), FALSE)"
            exclude_sql = excl if not exclude_sql else f"({exclude_sql}) OR ({excl})"
            continue

        set_m = _SET_WHEN_RE.match(s)
        if set_m:
            target_fld = _resolve_field(set_m.group("col"), schema)
            if target_fld is None:
                raise ValueError(
                    f"Unknown target column {set_m.group('col')!r} on {schema.name!r}"
                )
            val_sql = _format_literal(set_m.group("val"))
            cond_str = set_m.group("cond")
            if cond_str:
                cond_sql = _compile_condition(cond_str, schema)
                column_updates[target_fld.name] = (
                    f"CASE WHEN ({cond_sql}) THEN {val_sql} ELSE {_quote(target_fld.name)} END"
                )
            else:
                column_updates[target_fld.name] = val_sql
            continue

        raise ValueError(
            f"Could not parse clause {s!r}; supported forms: "
            "'Exclude records where ...', 'Keep ...', 'set Field = Value when ...'"
        )

    if exclude_sql is None and not column_updates:
        raise ValueError("No filter or column update clause found in rule text")

    rule = BusinessRuleSpec(
        rule_id=rule_id or f"rule-{uuid.uuid4().hex[:8]}",
        entity=schema.name,
        rule_text=text,
        exclude_where_sql=exclude_sql,
        column_updates=column_updates,
        rationale="Deterministic natural-language rule compilation ($0.00 cost)",
        used_fallback=True,
        llm_tokens_at_runtime=0,
    )
    validate_business_rule_sql(rule, schema)
    return rule


def validate_business_rule_sql(rule: BusinessRuleSpec, schema: EntitySchema) -> None:
    """Validate rule SQL safety via allow-list and verify expressions compile cleanly in DuckDB."""
    known_fields = {f.name: f for f in schema.fields}
    if rule.exclude_where_sql:
        validate_safe_scalar_sql(rule.exclude_where_sql)
    for col, expr in rule.column_updates.items():
        if col not in known_fields:
            raise ValueError(f"Unknown column_updates target {col!r} on {schema.name!r}")
        if known_fields[col].is_primary_key:
            raise ValueError(f"Cannot overwrite primary key column {col!r} via business rule")
        validate_safe_scalar_sql(expr)

    # Dry-run 0-row SELECT in isolated :memory: DuckDB to catch unknown identifiers/types
    duck_types = {
        FieldType.INT64: "BIGINT",
        FieldType.FLOAT64: "DOUBLE",
        FieldType.BOOLEAN: "BOOLEAN",
        FieldType.DATE: "DATE",
        FieldType.TIMESTAMP_UTC: "TIMESTAMP",
    }
    cols_def = ", ".join(
        f"CAST(NULL AS {duck_types.get(f.field_type, 'VARCHAR')}) AS {_quote(f.name)}"
        for f in schema.fields
    )
    con = open_duckdb(":memory:")
    try:
        con.execute(f"CREATE TABLE _schema_probe AS SELECT {cols_def} WHERE FALSE")
        if rule.exclude_where_sql:
            con.execute(
                "SELECT COUNT(*) FROM _schema_probe "
                f"WHERE NOT COALESCE(({rule.exclude_where_sql}), FALSE)"
            )
        for col, expr in rule.column_updates.items():
            con.execute(f"SELECT ({expr}) AS {_quote(col)} FROM _schema_probe")
    except Exception as exc:
        raise ValueError(f"Invalid DuckDB rule SQL against schema {schema.name!r}: {exc}") from exc
    finally:
        con.close()


class BusinessRuleCompiler:
    """Compile plain-English rules using metadata LLM (1 retry) or explicit deterministic mode."""

    def __init__(self, llm_client: UniversalLLMClient | None = None) -> None:
        self.llm_client = llm_client

    async def compile(
        self,
        *,
        schema: EntitySchema,
        rule_text: str,
        rule_id: str | None = None,
    ) -> BusinessRuleSpec:
        """Compile rule_text strictly from EntitySchema metadata (zero bulk rows sent to LLM)."""
        if self.llm_client is None:
            return deterministic_compile_business_rule(
                schema=schema,
                rule_text=rule_text,
                rule_id=rule_id,
            )

        if self.llm_client.is_explicit_deterministic():
            return deterministic_compile_business_rule(
                schema=schema,
                rule_text=rule_text,
                rule_id=rule_id,
            )

        if not self.llm_client.is_ai_enabled():
            raise AINotConfiguredError("AI features are not enabled on this server yet.")

        feedback: str | None = None
        last_err: Exception | None = None
        for attempt in range(2):
            try:
                raw = await self.llm_client.compile_business_rule(
                    entity_schema=schema,
                    rule_text=rule_text,
                    repair_feedback=feedback,
                )
                if not isinstance(raw, dict):
                    raise ValueError("LLM response was not a JSON object")
                excl_sql = (
                    raw.get("exclude_where_sql")
                    or raw.get("exclude_where")
                    or raw.get("where_sql")
                )
                raw_updates = (
                    raw.get("column_updates")
                    if raw.get("column_updates") is not None
                    else raw.get("updates")
                )
                if raw_updates is None:
                    raw_updates = {}
                if isinstance(raw_updates, list):
                    folded: dict[str, Any] = {}
                    for entry in raw_updates:
                        if isinstance(entry, dict):
                            col_k = (
                                entry.get("column")
                                or entry.get("field")
                                or entry.get("target_field")
                            )
                            col_v = (
                                entry.get("sql")
                                if entry.get("sql") is not None
                                else entry.get("value")
                            )
                            if col_k is not None and col_v is not None:
                                folded[str(col_k)] = col_v
                    raw_updates = folded
                if not isinstance(raw_updates, dict):
                    raise ValueError("LLM response column_updates must be a JSON object")
                col_updates: dict[str, str] = {}
                for raw_k, raw_v in raw_updates.items():
                    resolved = _resolve_field(str(raw_k), schema)
                    if resolved is None:
                        raise ValueError(
                            f"Unknown column_updates target {raw_k!r} on {schema.name!r}"
                        )
                    col_updates[resolved.name] = str(raw_v)
                if (not excl_sql or not str(excl_sql).strip()) and not col_updates:
                    raise ValueError(
                        "LLM response must include exclude_where_sql or non-empty column_updates"
                    )
                rule = BusinessRuleSpec(
                    rule_id=rule_id or f"rule-{uuid.uuid4().hex[:8]}",
                    entity=schema.name,
                    rule_text=rule_text,
                    exclude_where_sql=str(excl_sql).strip() if excl_sql else None,
                    column_updates=col_updates,
                    rationale=str(raw.get("rationale") or "Metadata-only AI rule compilation"),
                    used_fallback=False,
                    llm_tokens_at_runtime=0,
                )
                validate_business_rule_sql(rule, schema)
                return rule
            except (ValueError, TypeError, KeyError) as exc:
                last_err = exc
                feedback = str(exc)
                if attempt == 0:
                    continue
                raise ValueError(
                    f"AI rule compilation failed after repair retry: {last_err}"
                ) from exc

        raise ValueError(f"AI rule compilation failed: {last_err}")


class BusinessRuleEngine:
    """Executes compiled business rules in ephemeral DuckDB for impact diff or run execution."""

    def preview_impact(
        self,
        *,
        table: pa.Table,
        schema: EntitySchema,
        rule: BusinessRuleSpec,
        limit: int = 10,
        redact_pii: bool = True,
    ) -> RuleImpactPreview:
        """Execute rule in transient DuckDB and return redacted before/after impact diffs."""
        validate_business_rule_sql(rule, schema)
        if table.num_rows == 0:
            return RuleImpactPreview(
                rule=rule, rows_before=0, rows_excluded=0, rows_modified=0, sample_diffs=[]
            )

        con = open_duckdb(":memory:")
        try:
            con.register("_rule_src", table)
            excl_expr = (
                f"COALESCE(({rule.exclude_where_sql}), FALSE)"
                if rule.exclude_where_sql
                else "FALSE"
            )

            col_names = table.column_names
            proj_parts: list[str] = []
            modified_terms: list[str] = []
            for cname in col_names:
                c_q = _quote(cname)
                if cname in rule.column_updates:
                    upd = rule.column_updates[cname]
                    proj_parts.append(f"({upd}) AS {c_q}")
                    modified_terms.append(f"(({upd}) IS DISTINCT FROM {c_q})")
                else:
                    proj_parts.append(c_q)
            for extra_col, expr in rule.column_updates.items():
                if extra_col not in col_names:
                    proj_parts.append(f"({expr}) AS {_quote(extra_col)}")
                    modified_terms.append("TRUE")

            mod_expr = " OR ".join(modified_terms) if modified_terms else "FALSE"
            agg_row = con.execute(
                f"""
                WITH tagged AS (
                    SELECT
                        ROW_NUMBER() OVER () AS __gt_idx,
                        ({excl_expr}) AS __gt_excluded,
                        ({mod_expr}) AS __gt_modified
                    FROM _rule_src
                )
                SELECT
                    COUNT(*) AS rows_before,
                    COALESCE(SUM(CASE WHEN __gt_excluded THEN 1 ELSE 0 END), 0) AS rows_excluded,
                    COALESCE(
                        SUM(CASE WHEN NOT __gt_excluded AND __gt_modified THEN 1 ELSE 0 END),
                        0
                    ) AS rows_modified
                FROM tagged
                """
            ).fetchone()
            rows_before = int(agg_row[0]) if agg_row else 0
            rows_excluded = int(agg_row[1]) if agg_row else 0
            rows_modified = int(agg_row[2]) if agg_row else 0

            # Sample only up to `limit` rows via DuckDB ORDER BY + LIMIT (never full to_pylist).
            sample_indices = con.execute(
                f"""
                WITH tagged AS (
                    SELECT
                        ROW_NUMBER() OVER () AS __gt_idx,
                        ({excl_expr}) AS __gt_excluded,
                        ({mod_expr}) AS __gt_modified
                    FROM _rule_src
                )
                SELECT __gt_idx
                FROM tagged
                ORDER BY CASE WHEN __gt_excluded OR __gt_modified THEN 0 ELSE 1 END, __gt_idx ASC
                LIMIT ?
                """,
                [max(1, limit)],
            ).fetchall()
            picked_ids = {int(r[0]) for r in sample_indices}

            before_by_idx: dict[int, dict[str, Any]] = {}
            after_rows_sample: list[dict[str, Any]] = []
            if picked_ids:
                id_csv = ", ".join(str(i) for i in sorted(picked_ids))
                before_tbl = con.sql(
                    f"""
                    SELECT * FROM (
                        SELECT ROW_NUMBER() OVER () AS __gt_idx, * FROM _rule_src
                    ) WHERE __gt_idx IN ({id_csv})
                    """
                ).to_arrow_table()
                for br in before_tbl.to_pylist():
                    idx_val = int(br.pop("__gt_idx"))
                    before_by_idx[idx_val] = br

                after_tbl = con.sql(
                    f"""
                    SELECT
                        __gt_idx,
                        ({excl_expr}) AS __gt_excluded,
                        ({mod_expr}) AS __gt_modified,
                        {', '.join(proj_parts)}
                    FROM (
                        SELECT ROW_NUMBER() OVER () AS __gt_idx, * FROM _rule_src
                    )
                    WHERE __gt_idx IN ({id_csv})
                    ORDER BY CASE WHEN ({excl_expr}) OR ({mod_expr}) THEN 0 ELSE 1 END, __gt_idx ASC
                    """
                ).to_arrow_table()
                after_rows_sample = after_tbl.to_pylist()
        finally:
            con.close()

        diffs: list[RuleSampleDiff] = []
        for a_full in after_rows_sample[:limit]:
            idx_val = int(a_full.pop("__gt_idx"))
            is_excl = bool(a_full.pop("__gt_excluded"))
            is_mod = bool(a_full.pop("__gt_modified"))
            b_row = before_by_idx.get(idx_val, {})
            safe_before = _mask_pii_fields(b_row) if redact_pii else redact_dict(b_row)
            if is_excl:
                diffs.append(
                    RuleSampleDiff(
                        row_index=idx_val,
                        status="EXCLUDED",
                        before_row=safe_before,
                        after_row={},
                    )
                )
            elif is_mod:
                safe_after = _mask_pii_fields(a_full) if redact_pii else redact_dict(a_full)
                diffs.append(
                    RuleSampleDiff(
                        row_index=idx_val,
                        status="MODIFIED",
                        before_row=safe_before,
                        after_row=safe_after,
                    )
                )
            else:
                safe_after = _mask_pii_fields(a_full) if redact_pii else redact_dict(a_full)
                diffs.append(
                    RuleSampleDiff(
                        row_index=idx_val,
                        status="UNCHANGED",
                        before_row=safe_before,
                        after_row=safe_after,
                    )
                )

        return RuleImpactPreview(
            rule=rule,
            rows_before=rows_before,
            rows_excluded=rows_excluded,
            rows_modified=rows_modified,
            sample_diffs=diffs,
            llm_tokens_at_runtime=0,
        )

    def apply_rules(
        self,
        *,
        table: pa.Table,
        rules: list[BusinessRuleSpec],
    ) -> tuple[pa.Table, int]:
        """Apply approved BusinessRuleSpec transformations sequentially in DuckDB."""
        if table.num_rows == 0 or not rules:
            return table, 0

        initial_count = table.num_rows
        current = table
        for rule in rules:
            if current.num_rows == 0:
                break
            con = open_duckdb(":memory:")
            try:
                con.register("_apply_src", current)
                col_names = current.column_names
                select_cols: list[str] = []
                for cname in col_names:
                    c_q = _quote(cname)
                    if cname in rule.column_updates:
                        select_cols.append(f"({rule.column_updates[cname]}) AS {c_q}")
                    else:
                        select_cols.append(c_q)
                for extra_col, expr in rule.column_updates.items():
                    if extra_col not in col_names:
                        select_cols.append(f"({expr}) AS {_quote(extra_col)}")

                where_clause = (
                    f" WHERE NOT COALESCE(({rule.exclude_where_sql}), FALSE)"
                    if rule.exclude_where_sql
                    else ""
                )
                current = con.sql(
                    f"SELECT {', '.join(select_cols)} FROM _apply_src{where_clause}"
                ).to_arrow_table()
            finally:
                con.close()

        return current, max(0, initial_count - current.num_rows)
