"""Shared SchemaReadinessValidator used by Step 2 sample X-Ray and Stage 2 full-dataset checks."""

from __future__ import annotations

import math
import re
from datetime import date, datetime
from typing import Any

from gtadx.hygiene.normalize import normalize_flexible_date, normalize_timestamp_utc
from gtadx.schema.ir import EntityMapping, EntitySchema, FieldSchema, FieldType

_EMAIL_FIELD_NAMES = frozenset(
    {"email", "work_email", "personal_email", "secondary_email", "e_mail"}
)
_EMAIL_RE = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")
_EMAIL_SQL_REGEX = "^[^@\\s]+@[^@\\s]+\\.[^@\\s]+$"
_REF_ID_RE = re.compile(
    r"^(?:[A-Za-z0-9]{15}(?:[A-Za-z0-9]{3})?|"
    r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}|\d+)$"
)
_REF_ID_SQL_REGEX = (
    "^(?:[A-Za-z0-9]{15}(?:[A-Za-z0-9]{3})?|"
    "[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}|\\d+)$"
)


def is_email_target_field(fld: FieldSchema) -> bool:
    """Return True if target field expects an email address format."""
    if fld.semantic_hint == "email":
        return True
    if fld.field_type != FieldType.STRING:
        return False
    low = fld.name.lower()
    return (
        low in _EMAIL_FIELD_NAMES or low.endswith("email") or low.endswith("email__c")
    )


def max_allowed_numeric_magnitude(fld: FieldSchema) -> float:
    """Compute exclusive upper bound 10^(precision - scale), defaulting to 1e16."""
    if fld.precision is not None and fld.precision > 0:
        int_digits = max(1, int(fld.precision) - int(fld.scale or 0))
        return float(10.0 ** min(int_digits, 18))
    return 1e16


def _parse_finite_float(val: Any) -> float | None:
    if val is None or isinstance(val, bool):
        return None
    if isinstance(val, (int, float)):
        num = float(val)
        return num if math.isfinite(num) else None
    raw = str(val).strip()
    if not raw:
        return None
    try:
        num = float(raw)
        return num if math.isfinite(num) else None
    except ValueError:
        return None


def _is_resolved_by_in_scope_parent(
    fld: FieldSchema,
    entity_mapping: EntityMapping,
    target_schema: EntitySchema,
    target_catalog_entities_in_scope: set[str] | None,
) -> bool:
    """Return True when reference field points to a parent table included in this transfer."""
    if target_catalog_entities_in_scope is None:
        # Step 2 single-entity preview doesn't always pass full mapping; infer via FK targets
        fk_match = next(
            (fk for fk in target_schema.foreign_keys if fk.source_field == fld.name),
            None,
        )
        if fk_match is not None:
            return True
        return bool(fld.reference_to) and any(
            fm.target_field == fld.name for fm in entity_mapping.field_mappings
        )
    for fk in target_schema.foreign_keys:
        if fk.source_field == fld.name and fk.target_entity in target_catalog_entities_in_scope:
            return True
    return any(rt in target_catalog_entities_in_scope for rt in fld.reference_to)


def _is_effectively_required(
    fld: FieldSchema,
    entity_mapping: EntityMapping,
    target_schema: EntitySchema,
) -> bool:
    """Return True when target column must be non-blank for this mapped payload."""
    if not fld.writable or fld.read_only or fld.default is not None:
        return False
    if not fld.nullable:
        return True
    # Dual Business/Person API objects mark Name nullable solely for Person rows.
    if fld.name.lower() == "name" and any(
        tf.field_group == "person_extension" for tf in target_schema.fields
    ):
        has_person_name_mapping = any(
            fm.target_field.lower() in {"firstname", "lastname"}
            for fm in entity_mapping.field_mappings
        )
        return not has_person_name_mapping
    return False


def _is_valid_date_or_timestamp_cell(value: Any, *, allow_time: bool) -> bool:
    if isinstance(value, (date, datetime)):
        return True
    trimmed = str(value).strip()
    if not trimmed:
        return True
    norm_val, _changed = normalize_flexible_date(trimmed, as_timestamp=allow_time)
    if isinstance(norm_val, (date, datetime)):
        return True
    cand = str(norm_val or "").strip()
    if cand:
        try:
            date.fromisoformat(cand[:10])
            return True
        except ValueError:
            pass
    if allow_time:
        iso_ts = normalize_timestamp_utc(trimmed)
        if iso_ts:
            try:
                datetime.fromisoformat(iso_ts.replace("Z", "+00:00"))
                return True
            except ValueError:
                pass
    return False


def invalid_date_sql_predicate(expr_sql: str, str_expr: str) -> str:
    """DuckDB SQL predicate matching non-blank values that fail date/timestamp parsing."""
    cast_str = f"CAST(({expr_sql}) AS VARCHAR)"
    return (
        f"(TRY_CAST({cast_str} AS DATE) IS NULL "
        f"AND TRY_CAST({cast_str} AS TIMESTAMP) IS NULL "
        f"AND TRY_STRPTIME({str_expr}, '%d-%b-%Y') IS NULL "
        f"AND TRY_STRPTIME({str_expr}, '%d/%m/%Y') IS NULL "
        f"AND TRY_STRPTIME({str_expr}, '%m/%d/%Y') IS NULL)"
    )


class SchemaReadinessValidator:
    """Unified validator for Step 2 cell previews and Stage 2 full-dataset readiness checks."""

    @staticmethod
    def validate_cell_value(
        *,
        fld: FieldSchema,
        value: Any,
        entity_mapping: EntityMapping,
        target_schema: EntitySchema,
        target_entities_in_scope: set[str] | None = None,
    ) -> list[dict[str, str]]:
        """Validate one transformed target cell for Step 2 preview warnings."""
        warnings: list[dict[str, str]] = []
        is_blank = value is None or (isinstance(value, str) and value.strip() == "") or value == ""

        if _is_effectively_required(fld, entity_mapping, target_schema) and is_blank:
            warnings.append(
                {
                    "code": "REQUIRED_BLANK",
                    "severity": "error",
                    "message": f"{fld.name} is required on destination",
                }
            )
            return warnings

        if is_blank:
            return warnings

        text = str(value)
        trimmed = text.strip()

        if (
            fld.max_length is not None
            and fld.max_length > 0
            and fld.field_type == FieldType.STRING
            and len(text) > fld.max_length
        ):
            warnings.append(
                {
                    "code": "MAX_LENGTH",
                    "severity": "warning",
                    "message": f"{fld.name} exceeds {fld.max_length} characters ({len(text)})",
                }
            )

        if fld.field_type in {FieldType.INT64, FieldType.FLOAT64}:
            num = _parse_finite_float(value)
            if num is None:
                warnings.append(
                    {
                        "code": "INVALID_NUMERIC",
                        "severity": "warning",
                        "message": f"Value {value!r} is not a valid number",
                    }
                )
            elif abs(num) >= max_allowed_numeric_magnitude(fld):
                warnings.append(
                    {
                        "code": "NUMERIC_OVERFLOW",
                        "severity": "warning",
                        "message": f"{fld.name} value {value!r} exceeds maximum numeric precision",
                    }
                )

        if is_email_target_field(fld) and (not _EMAIL_RE.match(trimmed) or ".." in trimmed):
            warnings.append(
                {
                    "code": "INVALID_EMAIL",
                    "severity": "warning",
                    "message": f"Invalid email address {trimmed!r}",
                }
            )

        if fld.restricted_picklist and fld.picklist_values:
            allowed_low = {pv.strip().lower() for pv in fld.picklist_values if pv.strip()}
            if trimmed.lower() not in allowed_low:
                warnings.append(
                    {
                        "code": "INVALID_PICKLIST",
                        "severity": "warning",
                        "message": f"Value {trimmed!r} is not an allowed picklist choice",
                    }
                )

        if (
            fld.field_type in {FieldType.DATE, FieldType.TIMESTAMP_UTC}
            and not _is_valid_date_or_timestamp_cell(
                value, allow_time=(fld.field_type == FieldType.TIMESTAMP_UTC)
            )
        ):
            warnings.append(
                {
                    "code": "INVALID_DATE",
                    "severity": "warning",
                    "message": f"Value {value!r} is not a valid date",
                }
            )

        if (
            fld.is_reference
            and not _is_resolved_by_in_scope_parent(
                fld, entity_mapping, target_schema, target_entities_in_scope
            )
            and not _REF_ID_RE.match(trimmed)
        ):
            warnings.append(
                {
                    "code": "INVALID_REFERENCE_ID",
                    "severity": "warning",
                    "message": f"Value {trimmed!r} is not a valid destination reference ID",
                }
            )

        return warnings

    @staticmethod
    def profile_staged_table(
        con: Any,
        *,
        clean_table: str,
        entity_mapping: EntityMapping,
        target_schema: EntitySchema,
        target_entities_in_scope: set[str] | None = None,
    ) -> list[dict[str, Any]]:
        """Run single-pass DuckDB SQL readiness checks across 100% of rows in clean_table."""
        from gtadx.engine.transform import _quote_ident, build_field_expr_sql

        q_table = _quote_ident(clean_table)
        clean_cols = {str(r[1]) for r in con.execute(f"PRAGMA table_info({q_table})").fetchall()}
        total_row = con.execute(f"SELECT COUNT(*) FROM {q_table}").fetchone()
        if not total_row or int(total_row[0] or 0) == 0:
            return []

        tgt_fields_by_name = {f.name: f for f in target_schema.fields}
        # (field_name, issue_type, agg_sql, suggested_action, suggested_label, max_len_or_tag)
        checks: list[tuple[str, str, str, str, str, str]] = []
        seen_checks: set[tuple[str, str]] = set()
        target_ent = str(entity_mapping.target_entity)

        for fm in entity_mapping.field_mappings:
            tgt_f = tgt_fields_by_name.get(fm.target_field)
            if tgt_f is None:
                continue
            if fm.mapping_kind != "constant":
                src_fields = fm.effective_source_fields()
                if not src_fields or any(sf not in clean_cols for sf in src_fields):
                    continue
            try:
                expr_sql = build_field_expr_sql(fm)
            except Exception:
                continue

            str_expr = f"TRIM(CAST(({expr_sql}) AS VARCHAR))"
            is_blank = f"(({expr_sql}) IS NULL OR {str_expr} = '')"
            non_blank = f"(({expr_sql}) IS NOT NULL AND {str_expr} != '')"

            if (
                _is_effectively_required(tgt_f, entity_mapping, target_schema)
                and (tgt_f.name, "REQUIRED_BLANK") not in seen_checks
            ):
                seen_checks.add((tgt_f.name, "REQUIRED_BLANK"))
                if tgt_f.field_type == FieldType.STRING:
                    s_act, s_lbl = "fill_default", "Fill blank with 'Unknown'"
                else:
                    s_act, s_lbl = "skip_rows", "Skip rows missing required value"
                checks.append(
                    (
                        tgt_f.name,
                        "REQUIRED_BLANK",
                        f"CAST(COALESCE(SUM(CASE WHEN {is_blank} THEN 1 ELSE 0 END), 0) AS BIGINT)",
                        s_act,
                        s_lbl,
                        "",
                    )
                )

            if (
                tgt_f.max_length is not None
                and tgt_f.max_length > 0
                and tgt_f.field_type == FieldType.STRING
                and (tgt_f.name, "MAX_LENGTH") not in seen_checks
            ):
                seen_checks.add((tgt_f.name, "MAX_LENGTH"))
                max_len = int(tgt_f.max_length)
                checks.append(
                    (
                        tgt_f.name,
                        "MAX_LENGTH",
                        "CAST(COALESCE(SUM(CASE WHEN "
                        f"{non_blank} AND LENGTH(CAST(({expr_sql}) AS VARCHAR)) > {max_len} "
                        "THEN 1 ELSE 0 END), 0) AS BIGINT)",
                        "truncate",
                        f"Trim to {max_len} chars",
                        str(max_len),
                    )
                )

            if tgt_f.field_type in {FieldType.INT64, FieldType.FLOAT64}:
                if (tgt_f.name, "INVALID_NUMERIC") not in seen_checks:
                    seen_checks.add((tgt_f.name, "INVALID_NUMERIC"))
                    s_act = "clear_invalid" if tgt_f.nullable else "skip_rows"
                    s_lbl = "Clear invalid values" if tgt_f.nullable else "Skip invalid rows"
                    checks.append(
                        (
                            tgt_f.name,
                            "INVALID_NUMERIC",
                            "CAST(COALESCE(SUM(CASE WHEN "
                            f"{non_blank} AND (TRY_CAST(CAST(({expr_sql}) AS VARCHAR) AS DOUBLE) "
                            "IS NULL OR NOT ISFINITE(TRY_CAST(CAST(({0}) AS VARCHAR) AS DOUBLE))) "
                            "THEN 1 ELSE 0 END), 0) AS BIGINT)".format(expr_sql),
                            s_act,
                            s_lbl,
                            "",
                        )
                    )
                max_mag = max_allowed_numeric_magnitude(tgt_f)
                if (tgt_f.name, "NUMERIC_OVERFLOW") not in seen_checks:
                    seen_checks.add((tgt_f.name, "NUMERIC_OVERFLOW"))
                    s_act = "clear_invalid" if tgt_f.nullable else "skip_rows"
                    s_lbl = "Clear overflowing values" if tgt_f.nullable else "Skip invalid rows"
                    checks.append(
                        (
                            tgt_f.name,
                            "NUMERIC_OVERFLOW",
                            "CAST(COALESCE(SUM(CASE WHEN "
                            f"{non_blank} AND TRY_CAST(CAST(({expr_sql}) AS VARCHAR) AS DOUBLE) "
                            "IS NOT NULL AND ABS(TRY_CAST(CAST(({0}) AS VARCHAR) AS DOUBLE)) "
                            f">= {max_mag} THEN 1 ELSE 0 END), 0) AS BIGINT)".format(expr_sql),
                            s_act,
                            s_lbl,
                            "",
                        )
                    )

            if is_email_target_field(tgt_f) and (tgt_f.name, "INVALID_EMAIL") not in seen_checks:
                seen_checks.add((tgt_f.name, "INVALID_EMAIL"))
                s_act = "clear_invalid" if tgt_f.nullable else "skip_rows"
                s_lbl = "Clear invalid emails" if tgt_f.nullable else "Skip invalid rows"
                checks.append(
                    (
                        tgt_f.name,
                        "INVALID_EMAIL",
                        "CAST(COALESCE(SUM(CASE WHEN "
                        f"{non_blank} AND ((NOT REGEXP_MATCHES({str_expr}, "
                        f"'{_EMAIL_SQL_REGEX}')) OR CONTAINS({str_expr}, '..')) "
                        "THEN 1 ELSE 0 END), 0) AS BIGINT)",
                        s_act,
                        s_lbl,
                        "",
                    )
                )

            if (
                tgt_f.restricted_picklist
                and tgt_f.picklist_values
                and (tgt_f.name, "INVALID_PICKLIST") not in seen_checks
            ):
                seen_checks.add((tgt_f.name, "INVALID_PICKLIST"))
                allowed_sql = ", ".join(
                    "'" + pv.strip().lower().replace("'", "''") + "'"
                    for pv in tgt_f.picklist_values
                    if pv.strip()
                )
                if allowed_sql:
                    s_act = "clear_invalid" if tgt_f.nullable else "unmap_field"
                    s_lbl = "Clear invalid values" if tgt_f.nullable else "Unmap field"
                    checks.append(
                        (
                            tgt_f.name,
                            "INVALID_PICKLIST",
                            "CAST(COALESCE(SUM(CASE WHEN "
                            f"{non_blank} AND LOWER({str_expr}) NOT IN ({allowed_sql}) "
                            "THEN 1 ELSE 0 END), 0) AS BIGINT)",
                            s_act,
                            s_lbl,
                            "",
                        )
                    )

            if (
                tgt_f.field_type in {FieldType.DATE, FieldType.TIMESTAMP_UTC}
                and not tgt_f.read_only
                and tgt_f.writable
                and (tgt_f.name, "INVALID_DATE") not in seen_checks
            ):
                seen_checks.add((tgt_f.name, "INVALID_DATE"))
                bad_date_pred = invalid_date_sql_predicate(expr_sql, str_expr)
                s_act = "clear_invalid" if tgt_f.nullable else "skip_rows"
                s_lbl = "Clear invalid dates" if tgt_f.nullable else "Skip invalid rows"
                checks.append(
                    (
                        tgt_f.name,
                        "INVALID_DATE",
                        "CAST(COALESCE(SUM(CASE WHEN "
                        f"{non_blank} AND {bad_date_pred} "
                        "THEN 1 ELSE 0 END), 0) AS BIGINT)",
                        s_act,
                        s_lbl,
                        "",
                    )
                )

            if (
                tgt_f.is_reference
                and not _is_resolved_by_in_scope_parent(
                    tgt_f, entity_mapping, target_schema, target_entities_in_scope
                )
                and (tgt_f.name, "INVALID_REFERENCE_ID") not in seen_checks
            ):
                seen_checks.add((tgt_f.name, "INVALID_REFERENCE_ID"))
                checks.append(
                    (
                        tgt_f.name,
                        "INVALID_REFERENCE_ID",
                        "CAST(COALESCE(SUM(CASE WHEN "
                        f"{non_blank} AND NOT REGEXP_MATCHES({str_expr}, '{_REF_ID_SQL_REGEX}') "
                        "THEN 1 ELSE 0 END), 0) AS BIGINT)",
                        "unmap_field",
                        "Unmap field",
                        "",
                    )
                )

        if not checks:
            return []

        counts: list[int] | None = None
        try:
            agg_sql = ", ".join(c[2] for c in checks)
            row = con.execute(f"SELECT {agg_sql} FROM {q_table}").fetchone()
            if row is not None:
                counts = [int(v or 0) for v in row]
        except Exception:
            counts = None

        if counts is None:
            counts = []
            for _, _, agg_expr, _, _, _ in checks:
                try:
                    single_row = con.execute(f"SELECT {agg_expr} FROM {q_table}").fetchone()
                    counts.append(int((single_row[0] if single_row else 0) or 0))
                except Exception:
                    counts.append(0)

        issues: list[dict[str, Any]] = []
        for (fld_name, issue_type, _, s_act, s_lbl, tag), cnt in zip(checks, counts, strict=True):
            if cnt <= 0:
                continue
            if issue_type == "REQUIRED_BLANK":
                noun = "row is" if cnt == 1 else "rows are"
                summary = f"{target_ent}.{fld_name}: {cnt} {noun} blank (required by destination)"
            elif issue_type == "MAX_LENGTH":
                verb = "row exceeds" if cnt == 1 else "rows exceed"
                summary = f"{target_ent}.{fld_name}: {cnt} {verb} {tag} characters"
            elif issue_type == "INVALID_NUMERIC":
                verb = "row has" if cnt == 1 else "rows have"
                summary = f"{target_ent}.{fld_name}: {cnt} {verb} unparseable numeric values"
            elif issue_type == "NUMERIC_OVERFLOW":
                verb = "row exceeds" if cnt == 1 else "rows exceed"
                summary = (
                    f"{target_ent}.{fld_name}: {cnt} {verb} maximum allowed numeric precision"
                )
            elif issue_type == "INVALID_EMAIL":
                verb = "row has" if cnt == 1 else "rows have"
                summary = f"{target_ent}.{fld_name}: {cnt} {verb} invalid email addresses"
            elif issue_type == "INVALID_PICKLIST":
                verb = "row has" if cnt == 1 else "rows have"
                summary = (
                    f"{target_ent}.{fld_name}: {cnt} {verb} values outside allowed picklist choices"
                )
            elif issue_type == "INVALID_DATE":
                verb = "row has" if cnt == 1 else "rows have"
                summary = f"{target_ent}.{fld_name}: {cnt} {verb} unparseable dates"
            else:
                verb = "row has" if cnt == 1 else "rows have"
                summary = f"{target_ent}.{fld_name}: {cnt} {verb} invalid reference IDs"
            issues.append(
                {
                    "source_entity": entity_mapping.source_entity,
                    "entity": target_ent,
                    "field": fld_name,
                    "issue_type": issue_type,
                    "affected_rows": cnt,
                    "summary": summary,
                    "suggested_action": s_act,
                    "suggested_label": s_lbl,
                }
            )
        return issues
