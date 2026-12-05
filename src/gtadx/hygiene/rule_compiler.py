"""Metadata-only Plain-English Business Rule Compiler & DuckDB Impact Engine."""

from __future__ import annotations

import re
import uuid
from typing import Any, Literal

import duckdb
import pyarrow as pa
from pydantic import BaseModel, Field

from gtadx.engine.transform import _mask_pii_fields
from gtadx.schema.ai_mapper import validate_safe_scalar_sql
from gtadx.schema.ir import EntitySchema, FieldSchema, FieldType
from gtadx.schema.llm_provider import UniversalLLMClient
from gtadx.security.redactor import redact_dict

_PREDICATE_RE = re.compile(
    r"^(?P<lhs>[A-Za-z_][A-Za-z0-9_]*)\s*"
    r"(?P<op>is\s+not|is|>=|<=|!=|<>|==|=|>|<)\s*"
    r"(?P<rhs>.+)$",
    re.IGNORECASE,
)
_SET_WHEN_RE = re.compile(
    r"\bset\s+(?P<col>[A-Za-z_][A-Za-z0-9_]*)\s*(?:=|to)\s*"
    r"(?P<val>'[^']*'|-?\d+(?:\.\d+)?|true|false|null)"
    r"(?:\s+when\s+(?P<cond>.+))?$",
    re.IGNORECASE,
)
_SPLIT_OR_RE = re.compile(r"\s+\bor\b\s+(?=(?:[^']*'[^']*')*[^']*$)", re.IGNORECASE)
_SPLIT_AND_RE = re.compile(r"\s+\band\b\s+(?=(?:[^']*'[^']*')*[^']*$)", re.IGNORECASE)


class BusinessRuleSpec(BaseModel):
    """Validated DuckDB business rule compiled from plain English."""

    rule_id: str
    entity: str
    rule_text: str
    exclude_where_sql: str | None = None
    column_updates: dict[str, str] = Field(default_factory=dict)
    rationale: str = ""
    used_fallback: bool = False
    llm_tokens_at_runtime: int = 0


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
    low = name.strip().lower()
    for f in schema.fields:
        if f.name.lower() == low:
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


def _compile_atomic_predicate(atom: str, schema: EntitySchema) -> str:
    m = _PREDICATE_RE.match(atom.strip())
    if not m:
        raise ValueError(f"Unsupported rule predicate clause: {atom!r}")
    lhs_raw = m.group("lhs")
    op_raw = re.sub(r"\s+", " ", m.group("op").strip().lower())
    rhs_raw = m.group("rhs").strip()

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
    validate_safe_scalar_sql(text)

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
    con = duckdb.connect(":memory:")
    try:
        con.execute(f"CREATE TABLE _schema_probe AS SELECT {cols_def} WHERE FALSE")
        if rule.exclude_where_sql:
            con.execute(
                "SELECT COUNT(*) FROM _schema_probe "
                f"WHERE NOT COALESCE(({rule.exclude_where_sql}), FALSE)"
            )
        for col, expr in rule.column_updates.items():
            con.execute(f"SELECT ({expr}) AS {_quote(col)} FROM _schema_probe")
    except duckdb.Error as exc:
        raise ValueError(f"Invalid DuckDB rule SQL against schema {schema.name!r}: {exc}") from exc
    finally:
        con.close()


class BusinessRuleCompiler:
    """Compiles plain-English rules using metadata-only LLM with deterministic fallback."""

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
        if self.llm_client is not None:
            raw = await self.llm_client.compile_business_rule(
                entity_schema=schema,
                rule_text=rule_text,
            )
            if raw is not None:
                rule = BusinessRuleSpec(
                    rule_id=rule_id or f"rule-{uuid.uuid4().hex[:8]}",
                    entity=schema.name,
                    rule_text=rule_text,
                    exclude_where_sql=raw.get("exclude_where_sql"),
                    column_updates={
                        str(k): str(v) for k, v in (raw.get("column_updates") or {}).items()
                    },
                    rationale=str(raw.get("rationale", "Metadata-only AI rule compilation")),
                    used_fallback=bool(self.llm_client.last_fallback_used),
                    llm_tokens_at_runtime=0,
                )
                validate_business_rule_sql(rule, schema)
                return rule

        return deterministic_compile_business_rule(
            schema=schema,
            rule_text=rule_text,
            rule_id=rule_id,
        )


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

        con = duckdb.connect(":memory:")
        try:
            con.register("_rule_src", table)
            excl_expr = (
                f"COALESCE(({rule.exclude_where_sql}), FALSE)"
                if rule.exclude_where_sql
                else "FALSE"
            )

            col_names = table.column_names
            proj_parts: list[str] = []
            for cname in col_names:
                c_q = _quote(cname)
                if cname in rule.column_updates:
                    proj_parts.append(f"({rule.column_updates[cname]}) AS {c_q}")
                else:
                    proj_parts.append(c_q)
            for extra_col, expr in rule.column_updates.items():
                if extra_col not in col_names:
                    proj_parts.append(f"({expr}) AS {_quote(extra_col)}")

            before_rows = table.to_pylist()
            eval_tbl = con.sql(
                f"SELECT ({excl_expr}) AS __gt_excluded, {', '.join(proj_parts)} FROM _rule_src"
            ).to_arrow_table()
            after_rows = eval_tbl.to_pylist()
        finally:
            con.close()

        rows_before = len(before_rows)
        rows_excluded = 0
        rows_modified = 0
        interesting: list[RuleSampleDiff] = []
        unchanged: list[RuleSampleDiff] = []

        for idx, (b_row, a_full) in enumerate(zip(before_rows, after_rows, strict=False)):
            is_excl = bool(a_full.get("__gt_excluded"))
            a_row = {k: v for k, v in a_full.items() if k != "__gt_excluded"}
            safe_before = _mask_pii_fields(b_row) if redact_pii else redact_dict(b_row)
            safe_after = _mask_pii_fields(a_row) if redact_pii else redact_dict(a_row)

            if is_excl:
                rows_excluded += 1
                if len(interesting) < limit:
                    interesting.append(
                        RuleSampleDiff(
                            row_index=idx + 1,
                            status="EXCLUDED",
                            before_row=safe_before,
                            after_row={},
                        )
                    )
                continue

            changed = any(
                col in b_row and b_row[col] != a_row.get(col) for col in rule.column_updates
            ) or any(col not in b_row for col in rule.column_updates)
            if changed:
                rows_modified += 1
                if len(interesting) < limit:
                    interesting.append(
                        RuleSampleDiff(
                            row_index=idx + 1,
                            status="MODIFIED",
                            before_row=safe_before,
                            after_row=safe_after,
                        )
                    )
            elif len(unchanged) < limit:
                unchanged.append(
                    RuleSampleDiff(
                        row_index=idx + 1,
                        status="UNCHANGED",
                        before_row=safe_before,
                        after_row=safe_after,
                    )
                )

        combined = (interesting + unchanged)[:limit]
        return RuleImpactPreview(
            rule=rule,
            rows_before=rows_before,
            rows_excluded=rows_excluded,
            rows_modified=rows_modified,
            sample_diffs=combined,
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
            con = duckdb.connect(":memory:")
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
