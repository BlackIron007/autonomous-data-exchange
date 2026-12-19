"""Metadata-only Plain-English Business Rule Compiler & DuckDB Impact Engine."""

from __future__ import annotations

import math
import re
import uuid
from difflib import SequenceMatcher
from typing import Any, Literal

import pyarrow as pa
from pydantic import BaseModel, ConfigDict, Field, field_validator

from gtadx.engine.duckdb_config import open_duckdb
from gtadx.engine.sql_probe import validate_expression_against_schema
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
_SIMPLE_NL_REMOVE_RE = re.compile(
    r"^(?:remove|exclude|drop|filter\s+out|skip)\s+(?P<subject>.+?)\s+"
    r"(?:that|which|whose|with)\s+(?:are|is|have\s+status|has\s+status)\s+"
    r"(?:either\s+)?(?P<vals>.+)$",
    re.IGNORECASE,
)
_SQL_FUNC_HINT_RE = re.compile(
    r"^(?:upper|lower|trim|ltrim|rtrim|coalesce|try_cast|cast|case|regexp_replace|abs|"
    r"substr|substring|concat|concat_ws|nullif|replace|round|floor|ceil|split_part|if)\s*[\(\s]",
    re.IGNORECASE,
)

RuleConditionOp = Literal[
    "eq",
    "neq",
    "in",
    "not_in",
    "contains",
    "starts_with",
    "gt",
    "gte",
    "lt",
    "lte",
    "is_blank",
    "not_blank",
]

_OP_ALIASES: dict[str, RuleConditionOp] = {
    "=": "eq",
    "==": "eq",
    "equals": "eq",
    "is": "eq",
    "!=": "neq",
    "<>": "neq",
    "not_equals": "neq",
    "not_eq": "neq",
    "is_not": "neq",
    "not in": "not_in",
    "like": "contains",
    "starts with": "starts_with",
    "startswith": "starts_with",
    ">": "gt",
    ">=": "gte",
    "<": "lt",
    "<=": "lte",
    "is blank": "is_blank",
    "is_empty": "is_blank",
    "empty": "is_blank",
    "blank": "is_blank",
    "is_null": "is_blank",
    "not blank": "not_blank",
    "is_not_blank": "not_blank",
    "is_not_empty": "not_blank",
    "not_empty": "not_blank",
    "is_not_null": "not_blank",
    "not_null": "not_blank",
}


class StructuredRuleCondition(BaseModel):
    """Typed filter condition compiled deterministically into DuckDB SQL."""

    model_config = ConfigDict(extra="ignore")

    column: str
    op: RuleConditionOp
    value: Any = None

    @field_validator("op", mode="before")
    @classmethod
    def _norm_op(cls, value: Any) -> str:
        raw = str(value or "").strip().lower()
        return _OP_ALIASES.get(raw, raw.replace(" ", "_"))


class StructuredRuleIR(BaseModel):
    """Structured predicate IR preferred over raw LLM SQL strings."""

    model_config = ConfigDict(extra="ignore")

    action: Literal["exclude", "update"] = "exclude"
    logic: Literal["AND", "OR"] = "AND"
    conditions: list[StructuredRuleCondition] = Field(default_factory=list)
    column_updates: dict[str, Any] = Field(default_factory=dict)
    where_sql: str | None = None
    rationale: str = ""

    @field_validator("action", mode="before")
    @classmethod
    def _norm_action(cls, value: Any) -> str:
        raw = str(value or "exclude").strip().lower()
        return "update" if raw in {"update", "set", "modify"} else "exclude"

    @field_validator("logic", mode="before")
    @classmethod
    def _norm_logic(cls, value: Any) -> str:
        raw = str(value or "AND").strip().upper()
        return "OR" if raw == "OR" else "AND"

    @field_validator("rationale", mode="before")
    @classmethod
    def _norm_rationale(cls, value: Any) -> str:
        return "" if value is None else str(value)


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


def _strip_outer_parens(expr: str) -> str:
    s = expr.strip()
    while s.startswith("(") and s.endswith(")"):
        depth = 0
        in_single = False
        in_double = False
        wraps_all = True
        i = 0
        while i < len(s):
            ch = s[i]
            nxt = s[i + 1] if i + 1 < len(s) else ""
            if in_single:
                if ch == "'" and nxt == "'":
                    i += 2
                    continue
                if ch == "'":
                    in_single = False
            elif in_double:
                if ch == '"' and nxt == '"':
                    i += 2
                    continue
                if ch == '"':
                    in_double = False
            else:
                if ch == "'":
                    in_single = True
                elif ch == '"':
                    in_double = True
                elif ch == "(":
                    depth += 1
                elif ch == ")":
                    depth -= 1
                    if depth == 0 and i < len(s) - 1:
                        wraps_all = False
                        break
            i += 1
        if wraps_all and depth == 0:
            s = s[1:-1].strip()
        else:
            break
    return s


def _strip_outer_coalesce_false(expr: str) -> str:
    """Peel redundant outer COALESCE(<pred>, FALSE) wrappers without touching inner SQL."""
    s = _strip_outer_parens(expr)
    while True:
        m = re.match(r"^COALESCE\s*\(", s, re.IGNORECASE)
        if not m or not s.endswith(")"):
            break
        inner_start = m.end()
        inner_end = len(s) - 1
        depth = 0
        in_single = False
        in_double = False
        top_commas: list[int] = []
        closed_early = False
        i = inner_start
        while i < inner_end:
            ch = s[i]
            nxt = s[i + 1] if i + 1 < len(s) else ""
            if in_single:
                if ch == "'" and nxt == "'":
                    i += 2
                    continue
                if ch == "'":
                    in_single = False
            elif in_double:
                if ch == '"' and nxt == '"':
                    i += 2
                    continue
                if ch == '"':
                    in_double = False
            else:
                if ch == "'":
                    in_single = True
                elif ch == '"':
                    in_double = True
                elif ch == "(":
                    depth += 1
                elif ch == ")":
                    depth -= 1
                    if depth < 0:
                        closed_early = True
                        break
                elif ch == "," and depth == 0:
                    top_commas.append(i)
            i += 1
        if closed_early or depth != 0 or len(top_commas) != 1:
            break
        split_at = top_commas[0]
        first_arg = s[inner_start:split_at].strip()
        second_arg = s[split_at + 1 : inner_end].strip()
        if second_arg.upper() != "FALSE":
            break
        s = _strip_outer_parens(first_arg)
    return s


def _wrap_outer_coalesce_false(expr: str) -> str:
    """Wrap a validated boolean predicate strictly once in COALESCE((...), FALSE)."""
    inner = _strip_outer_coalesce_false(expr)
    return f"COALESCE(({inner}), FALSE)"


def _tokenize_col(text: str) -> set[str]:
    spaced = re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", text)
    return {tok for tok in re.split(r"[^a-z0-9]+", spaced.lower()) if tok}


def _resolve_field(name: str, schema: EntitySchema) -> FieldSchema | None:
    stripped = name.strip()
    if stripped.startswith('"') and stripped.endswith('"') and len(stripped) >= 2:
        stripped = stripped[1:-1].replace('""', '"').strip()
    if not stripped:
        return None
    low = stripped.lower()
    norm = re.sub(r"[^a-z0-9]+", "_", low).strip("_")
    compact = re.sub(r"[^a-z0-9]+", "", low)

    for f in schema.fields:
        if f.name == stripped:
            return f
    for f in schema.fields:
        if f.name.lower() == low:
            return f
    for f in schema.fields:
        f_norm = re.sub(r"[^a-z0-9]+", "_", f.name.lower()).strip("_")
        if f_norm == norm and norm:
            return f
    for f in schema.fields:
        f_compact = re.sub(r"[^a-z0-9]+", "", f.name.lower())
        if f_compact == compact and compact:
            return f

    # Unique token-subset match (e.g. "status" -> "Action Status")
    target_tokens = _tokenize_col(stripped)
    if target_tokens:
        subset_matches = [f for f in schema.fields if target_tokens.issubset(_tokenize_col(f.name))]
        if len(subset_matches) == 1:
            return subset_matches[0]

    # High-confidence fuzzy match
    scored: list[tuple[float, FieldSchema]] = []
    for f in schema.fields:
        f_compact = re.sub(r"[^a-z0-9]+", "", f.name.lower())
        ratio = SequenceMatcher(None, compact, f_compact).ratio()
        if ratio >= 0.78:
            scored.append((ratio, f))
    if scored:
        scored.sort(key=lambda item: -item[0])
        if len(scored) == 1 or (scored[0][0] - scored[1][0]) >= 0.05:
            return scored[0][1]
    return None


def _resolve_status_field(schema: EntitySchema) -> FieldSchema | None:
    for candidate in ("status", "action status", "state", "stage"):
        found = _resolve_field(candidate, schema)
        if found is not None:
            return found
    for f in schema.fields:
        toks = _tokenize_col(f.name)
        if toks & {"status", "state", "stage"}:
            return f
    return None


def _resolve_year_expr(schema: EntitySchema) -> str:
    direct = _resolve_field("year", schema)
    if direct is not None:
        return _quote(direct.name)
    for f in schema.fields:
        if f.field_type in {FieldType.DATE, FieldType.TIMESTAMP_UTC}:
            return f"EXTRACT(YEAR FROM TRY_CAST({_quote(f.name)} AS TIMESTAMP))"
    for f in schema.fields:
        low = f.name.lower()
        if any(tok in low for tok in ("year", "date", "created", "updated")):
            return f"EXTRACT(YEAR FROM TRY_CAST({_quote(f.name)} AS TIMESTAMP))"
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


def _escape_like_pattern(text: str) -> str:
    escaped = text.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
    return escaped.replace("'", "''")


def _norm_str_literal(value: Any) -> str:
    cleaned = str(value).strip().lower().replace("'", "''")
    return f"'{cleaned}'"


def _parse_numeric_value(value: Any) -> float | None:
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, (int, float)):
        return float(value) if math.isfinite(float(value)) else None
    text = str(value).strip()
    if not text:
        return None
    cleaned = text.replace(",", "")
    m = re.match(r"^\(\s*([^)]+)\s*\)$", cleaned)
    negative = False
    if m:
        cleaned = m.group(1)
        negative = True
    cleaned = re.sub(r"[^0-9.-]", "", cleaned)
    if not cleaned or cleaned in {"-", ".", "-."}:
        return None
    try:
        num = float(cleaned)
    except ValueError:
        return None
    if negative and num > 0:
        num = -num
    return num if math.isfinite(num) else None


def _numeric_expr_from_varchar(col_sql: str) -> str:
    """Safely cast currency/accounting strings (e.g. '₹-500', '($1,200.00)') to DOUBLE."""
    cleaned = f"REGEXP_REPLACE(CAST({col_sql} AS VARCHAR), '[^0-9.-]', '', 'g')"
    return (
        f"(CASE WHEN REGEXP_MATCHES(TRIM(CAST({col_sql} AS VARCHAR)), '^\\([^)]+\\)$') "
        f"THEN -TRY_CAST({cleaned} AS DOUBLE) "
        f"ELSE TRY_CAST({cleaned} AS DOUBLE) END)"
    )


def _format_num_sql(num: float) -> str:
    if num.is_integer():
        return str(int(num))
    return str(num)


def _is_iso_date_str(value: Any) -> bool:
    if not isinstance(value, str):
        return False
    return bool(re.match(r"^\d{4}-\d{2}-\d{2}(?:[T ]\d{2}:\d{2}:\d{2}.*)?$", value.strip()))


def _compile_structured_condition(cond: StructuredRuleCondition, schema: EntitySchema) -> str:
    fld = _resolve_field(cond.column, schema)
    if fld is None:
        raise ValueError(f"Unknown field {cond.column!r} on entity {schema.name!r}")

    col_q = _quote(fld.name)
    op = cond.op

    if op == "is_blank":
        return f"({col_q} IS NULL OR TRIM(CAST({col_q} AS VARCHAR)) = '')"
    if op == "not_blank":
        return f"({col_q} IS NOT NULL AND TRIM(CAST({col_q} AS VARCHAR)) <> '')"

    val = cond.value
    if val is None:
        if op == "eq":
            return f"({col_q} IS NULL OR TRIM(CAST({col_q} AS VARCHAR)) = '')"
        if op == "neq":
            return f"({col_q} IS NOT NULL AND TRIM(CAST({col_q} AS VARCHAR)) <> '')"
        raise ValueError(f"Condition operator {op!r} on {fld.name!r} requires a value")

    cmp_op_map = {"eq": "=", "neq": "<>", "gt": ">", "gte": ">=", "lt": "<", "lte": "<="}
    is_range_op = op in {"gt", "gte", "lt", "lte"}

    # Boolean column
    if fld.field_type == FieldType.BOOLEAN:
        low = str(val).strip().lower()
        if isinstance(val, bool):
            b_sql = "TRUE" if val else "FALSE"
        elif low in {"true", "1", "yes", "y"}:
            b_sql = "TRUE"
        elif low in {"false", "0", "no", "n"}:
            b_sql = "FALSE"
        else:
            raise ValueError(f"Invalid boolean value {val!r} for field {fld.name!r}")
        if op == "eq":
            return f"(CAST({col_q} AS BOOLEAN) = {b_sql})"
        if op == "neq":
            return f"(CAST({col_q} AS BOOLEAN) <> {b_sql})"
        raise ValueError(f"Unsupported operator {op!r} for boolean field {fld.name!r}")

    # Date / Timestamp column (or ISO date range comparison)
    if fld.field_type in {FieldType.DATE, FieldType.TIMESTAMP_UTC} or (
        is_range_op and _is_iso_date_str(val)
    ):
        date_lhs = f"TRY_CAST({col_q} AS DATE)"
        if op in {"in", "not_in"}:
            vals = list(val) if isinstance(val, (list, tuple, set)) else [val]
            if not vals:
                raise ValueError(f"Operator {op!r} requires at least one value")
            lits = ", ".join(
                f"TRY_CAST({_format_literal(str(v)[:10])} AS DATE)" for v in vals
            )
            kw = "IN" if op == "in" else "NOT IN"
            return f"({date_lhs} {kw} ({lits}))"
        if op in cmp_op_map:
            date_lit = f"TRY_CAST({_format_literal(str(val).strip()[:10])} AS DATE)"
            return f"({date_lhs} {cmp_op_map[op]} {date_lit})"

    # Numeric column OR numeric comparison on STRING column
    parsed_single_num = (
        _parse_numeric_value(val) if not isinstance(val, (list, tuple, set)) else None
    )
    is_numeric_col = fld.field_type in {FieldType.INT64, FieldType.FLOAT64}
    if is_numeric_col or (is_range_op and parsed_single_num is not None):
        num_lhs = (
            f"TRY_CAST({col_q} AS DOUBLE)"
            if is_numeric_col
            else _numeric_expr_from_varchar(col_q)
        )
        if op in {"in", "not_in"}:
            raw_vals = list(val) if isinstance(val, (list, tuple, set)) else [val]
            nums = [_parse_numeric_value(v) for v in raw_vals]
            if not nums or any(n is None for n in nums):
                raise ValueError(f"Numeric operator {op!r} on {fld.name!r} has non-numeric values")
            lits = ", ".join(_format_num_sql(n) for n in nums if n is not None)
            kw = "IN" if op == "in" else "NOT IN"
            return f"({num_lhs} {kw} ({lits}))"
        if op in cmp_op_map:
            if parsed_single_num is None:
                raise ValueError(
                    f"Numeric comparison on {fld.name!r} requires a number, got {val!r}"
                )
            return f"({num_lhs} {cmp_op_map[op]} {_format_num_sql(parsed_single_num)})"

    # Case-insensitive STRING / text comparison
    str_lhs = f"LOWER(TRIM(CAST({col_q} AS VARCHAR)))"
    if op == "eq":
        return f"({str_lhs} = {_norm_str_literal(val)})"
    if op == "neq":
        return f"({str_lhs} <> {_norm_str_literal(val)})"
    if op in {"in", "not_in"}:
        raw_vals = list(val) if isinstance(val, (list, tuple, set)) else [val]
        clean_vals = [v for v in raw_vals if v is not None]
        if not clean_vals:
            raise ValueError(f"Operator {op!r} on {fld.name!r} requires at least one value")
        lits = ", ".join(_norm_str_literal(v) for v in clean_vals)
        kw = "IN" if op == "in" else "NOT IN"
        return f"({str_lhs} {kw} ({lits}))"
    if op == "contains":
        pat = _escape_like_pattern(str(val).strip().lower())
        return f"({str_lhs} LIKE '%{pat}%' ESCAPE '\\')"
    if op == "starts_with":
        pat = _escape_like_pattern(str(val).strip().lower())
        return f"({str_lhs} LIKE '{pat}%' ESCAPE '\\')"

    raise ValueError(f"Unsupported condition operator {op!r} on field {fld.name!r}")


def _format_update_expr(raw_val: Any, target_fld: FieldSchema) -> str:
    if raw_val is None:
        return "NULL"
    if isinstance(raw_val, bool):
        return "TRUE" if raw_val else "FALSE"
    if isinstance(raw_val, (int, float)):
        return str(raw_val)
    text = str(raw_val).strip()
    if not text:
        return "''"
    if text.lower() in {"null", "true", "false"}:
        return text.upper()
    if re.match(r"^-?\d+(?:\.\d+)?$", text):
        return text
    if text.startswith("'") and text.endswith("'") and len(text) >= 2:
        return text
    # Preserve explicit scalar SQL expressions referencing quoted cols or known functions
    if '"' in text or _SQL_FUNC_HINT_RE.match(text):
        validate_safe_scalar_sql(text)
        return text
    if target_fld.field_type in {FieldType.INT64, FieldType.FLOAT64}:
        num = _parse_numeric_value(text)
        if num is not None:
            return _format_num_sql(num)
    return _format_literal(text)


def compile_structured_rule(
    ir: StructuredRuleIR,
    *,
    schema: EntitySchema,
    rule_text: str,
    rule_id: str | None = None,
    used_fallback: bool = False,
) -> BusinessRuleSpec:
    """Deterministically compile StructuredRuleIR into a DuckDB-verified BusinessRuleSpec."""
    cond_sql: str | None = None
    if ir.conditions:
        parts = [_compile_structured_condition(c, schema) for c in ir.conditions]
        if len(parts) == 1:
            cond_sql = parts[0]
        else:
            joined = f" {ir.logic} ".join(parts)
            cond_sql = f"({joined})"
    elif ir.where_sql and ir.where_sql.strip():
        cond_sql = _strip_outer_coalesce_false(ir.where_sql.strip())

    col_updates: dict[str, str] = {}
    if ir.column_updates:
        for raw_k, raw_v in ir.column_updates.items():
            target_fld = _resolve_field(str(raw_k), schema)
            if target_fld is None:
                raise ValueError(
                    f"Unknown column_updates target {raw_k!r} on {schema.name!r}"
                )
            if target_fld.is_primary_key:
                raise ValueError(
                    f"Cannot overwrite primary key column {target_fld.name!r} via business rule"
                )
            val_sql = _format_update_expr(raw_v, target_fld)
            if ir.action == "update" and cond_sql:
                col_updates[target_fld.name] = (
                    f"CASE WHEN {_wrap_outer_coalesce_false(cond_sql)} "
                    f"THEN {val_sql} ELSE {_quote(target_fld.name)} END"
                )
            else:
                col_updates[target_fld.name] = val_sql

    exclude_sql: str | None = None
    if ir.action == "exclude" or (not col_updates and cond_sql):
        exclude_sql = cond_sql

    if exclude_sql is None and not col_updates:
        raise ValueError("Rule must specify at least one condition or column_updates entry")

    rule = BusinessRuleSpec(
        rule_id=rule_id or f"rule-{uuid.uuid4().hex[:8]}",
        entity=schema.name,
        rule_text=rule_text,
        exclude_where_sql=exclude_sql,
        column_updates=col_updates,
        rationale=ir.rationale or "Structured predicate compilation",
        used_fallback=used_fallback,
        llm_tokens_at_runtime=0,
    )
    validate_business_rule_sql(rule, schema)
    return rule


def _compile_atomic_predicate(atom: str, schema: EntitySchema) -> str:
    m = _PREDICATE_RE.match(atom.strip())
    if not m:
        raise ValueError(f"Unsupported rule predicate clause: {atom!r}")
    lhs_raw = m.group("lhs")
    op_raw = re.sub(r"\s+", " ", m.group("op").strip().lower())
    rhs_raw = m.group("rhs").strip()

    if lhs_raw.lower() == "year" and _resolve_field("year", schema) is None:
        lhs_sql = _resolve_year_expr(schema)
        rhs_sql = _format_literal(rhs_raw)
        op_map = {"is": "=", "is not": "!=", "==": "=", "=": "=", "!=": "!=", "<>": "!="}
        return f"{lhs_sql} {op_map.get(op_raw, op_raw)} {rhs_sql}"

    fld = _resolve_field(lhs_raw, schema)
    if fld is None:
        raise ValueError(f"Unknown field {lhs_raw!r} on entity {schema.name!r}")

    if rhs_raw.lower() == "null":
        if op_raw in {"is", "=", "=="}:
            return f"({_quote(fld.name)} IS NULL)"
        if op_raw in {"is not", "!=", "<>"}:
            return f"({_quote(fld.name)} IS NOT NULL)"
        raise ValueError(f"Unsupported NULL operator {op_raw!r}")

    op_alias_map: dict[str, RuleConditionOp] = {
        "is": "eq",
        "is not": "neq",
        "==": "eq",
        "=": "eq",
        "!=": "neq",
        "<>": "neq",
        ">": "gt",
        ">=": "gte",
        "<": "lt",
        "<=": "lte",
    }
    clean_rhs = rhs_raw
    if (
        (clean_rhs.startswith("'") and clean_rhs.endswith("'"))
        or (clean_rhs.startswith('"') and clean_rhs.endswith('"'))
    ) and len(clean_rhs) >= 2:
        clean_rhs = clean_rhs[1:-1]
    cond = StructuredRuleCondition(
        column=fld.name,
        op=op_alias_map.get(op_raw, "eq"),
        value=clean_rhs,
    )
    return _compile_structured_condition(cond, schema)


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


def _parse_simple_nl_remove(text: str, schema: EntitySchema) -> StructuredRuleIR | None:
    m = _SIMPLE_NL_REMOVE_RE.match(text.strip().rstrip("."))
    if not m:
        return None
    status_fld = _resolve_status_field(schema)
    if status_fld is None:
        return None
    raw_vals_part = m.group("vals").strip()
    parts = [
        p.strip().strip("'\"")
        for p in re.split(r"\s*(?:,\s*or\s+|,\s*|\s+or\s+)\s*", raw_vals_part, flags=re.IGNORECASE)
        if p.strip().strip("'\"")
    ]
    if not parts:
        return None
    if len(parts) == 1:
        return StructuredRuleIR(
            action="exclude",
            logic="AND",
            conditions=[StructuredRuleCondition(column=status_fld.name, op="eq", value=parts[0])],
            rationale=f"Exclude records where {status_fld.name} is {parts[0]!r}",
        )
    return StructuredRuleIR(
        action="exclude",
        logic="OR",
        conditions=[StructuredRuleCondition(column=status_fld.name, op="in", value=parts)],
        rationale=f"Exclude records where {status_fld.name} is one of {parts!r}",
    )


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

    nl_ir = _parse_simple_nl_remove(text, schema)
    if nl_ir is not None:
        return compile_structured_rule(
            nl_ir,
            schema=schema,
            rule_text=text,
            rule_id=rule_id,
            used_fallback=True,
        )

    exclude_sql: str | None = None
    column_updates: dict[str, str] = {}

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
            r"^(?:exclude(?:\s+records|\s+rows)?\s+where|drop\s+rows\s+where|"
            r"remove(?:\s+records|\s+rows)?\s+where|filter\s+out)\s+(.+)$",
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
            excl = f"NOT ({_wrap_outer_coalesce_false(cond_expr)})"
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
                    f"CASE WHEN {_wrap_outer_coalesce_false(cond_sql)} "
                    f"THEN {val_sql} ELSE {_quote(target_fld.name)} END"
                )
            else:
                column_updates[target_fld.name] = val_sql
            continue

        raise ValueError(
            f"Could not parse clause {s!r}; supported forms: "
            "'Exclude records where ...', 'Remove <rows> that are ...', "
            "'Keep ...', 'set Field = Value when ...'"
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
    """Validate rule safety and verify DuckDB boolean/scalar binding against zero-row schema."""
    known_fields = {f.name: f for f in schema.fields}
    if rule.exclude_where_sql:
        inner = _strip_outer_coalesce_false(rule.exclude_where_sql)
        validate_expression_against_schema(inner, schema, expect_boolean=True)
        validate_expression_against_schema(
            _wrap_outer_coalesce_false(inner), schema, expect_boolean=True
        )
    for col, expr in rule.column_updates.items():
        if col not in known_fields:
            raise ValueError(f"Unknown column_updates target {col!r} on {schema.name!r}")
        if known_fields[col].is_primary_key:
            raise ValueError(f"Cannot overwrite primary key column {col!r} via business rule")
        validate_expression_against_schema(expr, schema, expect_boolean=False)


def _normalize_raw_updates_dict(raw_updates: Any) -> dict[str, Any]:
    if raw_updates is None:
        return {}
    if isinstance(raw_updates, list):
        folded: dict[str, Any] = {}
        for entry in raw_updates:
            if isinstance(entry, dict):
                col_k = entry.get("column") or entry.get("field") or entry.get("target_field")
                col_v = entry.get("sql") if entry.get("sql") is not None else entry.get("value")
                if col_k is not None and col_v is not None:
                    folded[str(col_k)] = col_v
        return folded
    if not isinstance(raw_updates, dict):
        raise ValueError("LLM response column_updates must be a JSON object")
    return raw_updates


class BusinessRuleCompiler:
    """Compile plain-English rules using structured IR (1 retry) or explicit deterministic mode."""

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
        if self.llm_client is None or self.llm_client.is_explicit_deterministic():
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

                raw_updates = _normalize_raw_updates_dict(
                    raw.get("column_updates")
                    if raw.get("column_updates") is not None
                    else raw.get("updates")
                )

                # Preferred path: structured predicate IR compiled deterministically in Python
                raw_conditions = raw.get("conditions")
                if isinstance(raw_conditions, list) and raw_conditions:
                    ir = StructuredRuleIR(
                        action=raw.get("action") or ("update" if raw_updates else "exclude"),
                        logic=raw.get("logic") or "AND",
                        conditions=[
                            StructuredRuleCondition.model_validate(c) for c in raw_conditions
                        ],
                        column_updates=raw_updates,
                        rationale=str(
                            raw.get("rationale") or "Metadata-only structured rule compilation"
                        ),
                    )
                    return compile_structured_rule(
                        ir,
                        schema=schema,
                        rule_text=rule_text,
                        rule_id=rule_id,
                        used_fallback=False,
                    )

                # Fallback path: optional raw where_sql / legacy exclude_where_sql
                excl_sql = (
                    raw.get("where_sql")
                    or raw.get("exclude_where_sql")
                    or raw.get("exclude_where")
                )
                clean_excl = (
                    _strip_outer_coalesce_false(str(excl_sql).strip())
                    if excl_sql and str(excl_sql).strip()
                    else None
                )
                col_updates: dict[str, str] = {}
                for raw_k, raw_v in raw_updates.items():
                    resolved = _resolve_field(str(raw_k), schema)
                    if resolved is None:
                        raise ValueError(
                            f"Unknown column_updates target {raw_k!r} on {schema.name!r}"
                        )
                    col_updates[resolved.name] = _format_update_expr(raw_v, resolved)

                if not clean_excl and not col_updates:
                    raise ValueError(
                        "LLM response must include structured conditions, where_sql, "
                        "or non-empty column_updates"
                    )
                rule = BusinessRuleSpec(
                    rule_id=rule_id or f"rule-{uuid.uuid4().hex[:8]}",
                    entity=schema.name,
                    rule_text=rule_text,
                    exclude_where_sql=clean_excl,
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
                _wrap_outer_coalesce_false(rule.exclude_where_sql)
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
                    f" WHERE NOT {_wrap_outer_coalesce_false(rule.exclude_where_sql)}"
                    if rule.exclude_where_sql
                    else ""
                )
                current = con.sql(
                    f"SELECT {', '.join(select_cols)} FROM _apply_src{where_clause}"
                ).to_arrow_table()
            finally:
                con.close()

        return current, max(0, initial_count - current.num_rows)
