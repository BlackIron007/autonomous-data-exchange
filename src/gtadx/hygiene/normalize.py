"""Deterministic data normalization and case-insensitive canonical match-key generation."""

from __future__ import annotations

import re
import unicodedata
from datetime import UTC, date, datetime
from typing import TYPE_CHECKING, Any

import phonenumbers
import pyarrow as pa
import pycountry

from gtadx.hygiene.legal_forms import canonicalize_entity_name

if TYPE_CHECKING:
    from gtadx.schema.ir import EntityMapping, EntitySchema

_WHITESPACE_RE = re.compile(r"\s+")
_PUNCT_RE = re.compile(r"[^\w\s]", re.UNICODE)
_CURRENCY_DOT_DEC_RE = re.compile(
    r"^\s*([+-]?)\s*(?:[$₹€£¥]|INR|USD|EUR|GBP|CAD|AUD|SGD|JPY)?\s*([+-]?)\s*"
    r"((?:\d{1,2}(?:,\d{2})*,\d{3}|\d{1,3}(?:[,\s]\d{3})+|\d+)(?:\.\d+)?)\s*"
    r"(?:[$₹€£¥]|INR|USD|EUR|GBP|CAD|AUD|SGD|JPY)?\s*$",
    re.IGNORECASE,
)
_CURRENCY_EURO_DEC_RE = re.compile(
    r"^\s*([+-]?)\s*(?:[$₹€£¥]|EUR)?\s*([+-]?)\s*"
    r"((?:\d{1,3}(?:[.\s]\d{3})+|\d+),\d{1,2})\s*(?:[$₹€£¥]|EUR)?\s*$",
    re.IGNORECASE,
)
_COUNTRY_ALIASES: dict[str, str] = {
    "bharat": "IN",
    "india": "IN",
    "republic of india": "IN",
    "deutschland": "DE",
    "bundesrepublik deutschland": "DE",
    "germany": "DE",
    "allemagne": "DE",
    "espana": "ES",
    "españa": "ES",
    "italia": "IT",
    "nederland": "NL",
    "belgie": "BE",
    "belgië": "BE",
    "belgique": "BE",
    "schweiz": "CH",
    "suisse": "CH",
    "svizzera": "CH",
    "osterreich": "AT",
    "österreich": "AT",
    "sverige": "SE",
    "danmark": "DK",
    "norge": "NO",
    "suomi": "FI",
    "polska": "PL",
    "nippon": "JP",
    "nihon": "JP",
    "zhongguo": "CN",
    "brasil": "BR",
    "mexico": "MX",
    "méxico": "MX",
    "eire": "IE",
    "éire": "IE",
    "rossiya": "RU",
    "turkiye": "TR",
    "türkiye": "TR",
    "france": "FR",
    "republique francaise": "FR",
    "république française": "FR",
    "united states": "US",
    "united states of america": "US",
    "usa": "US",
    "u.s.a": "US",
    "u.s.a.": "US",
    "u.s": "US",
    "u.s.": "US",
    "uk": "GB",
    "u.k": "GB",
    "u.k.": "GB",
    "united kingdom": "GB",
    "great britain": "GB",
    "england": "GB",
    "uae": "AE",
    "u.a.e": "AE",
    "u.a.e.": "AE",
    "south korea": "KR",
    "republic of korea": "KR",
    "russia": "RU",
    "vietnam": "VN",
}
_COUNTRY_FIELD_TOKENS = frozenset({"country", "country_code", "nation", "nationality"})


def normalize_whitespace_unicode(value: str | None) -> str | None:
    """Normalize Unicode to NFC, strip outer whitespace, and collapse inner spaces."""
    if value is None:
        return None
    normalized = unicodedata.normalize("NFC", str(value)).strip()
    return _WHITESPACE_RE.sub(" ", normalized)


def canonical_match_key(value: str | None) -> str:
    """Produce a lowercased, trimmed, punctuation-stripped canonical key for fuzzy blocking."""
    cleaned = normalize_whitespace_unicode(value)
    if not cleaned:
        return ""
    no_punct = _PUNCT_RE.sub(" ", cleaned.casefold())
    return _WHITESPACE_RE.sub(" ", no_punct).strip()


def canonical_entity_match_key(value: str | None, field_name: str = "") -> str:
    """Normalize company/person/email/phone values for duplicate clustering."""
    raw = normalize_whitespace_unicode(value)
    if not raw:
        return ""
    low_col = field_name.lower()
    if "email" in low_col or "e_mail" in low_col or low_col == "mail" or "@" in raw:
        return raw.casefold()
    if "phone" in low_col or "mobile" in low_col or "tel" in low_col:
        digits = re.sub(r"\D+", "", raw)
        return digits[-10:] if len(digits) >= 7 else canonical_match_key(raw)
    canon, tokens = canonicalize_entity_name(raw)
    if not canon:
        canon = canonical_match_key(raw)
        tokens = canon.split()
    if len(tokens) > 1 and tokens[0] == "the":
        canon = " ".join(tokens[1:])
    return _WHITESPACE_RE.sub(" ", canon).strip()


def normalize_phone_e164(value: str | None, default_region: str = "US") -> str | None:
    """Standardize phone numbers to E.164 when parseable; otherwise return cleaned text."""
    cleaned = normalize_whitespace_unicode(value)
    if not cleaned:
        return None
    try:
        parsed = phonenumbers.parse(cleaned, default_region)
        if phonenumbers.is_valid_number(parsed):
            return phonenumbers.format_number(parsed, phonenumbers.PhoneNumberFormat.E164)
    except phonenumbers.NumberParseException:
        pass
    return cleaned


def normalize_country_iso2(value: str | None) -> str | None:
    """Standardize country names/aliases/codes to ISO-3166-1 alpha-2 ('Bharat' -> 'IN')."""
    cleaned = normalize_whitespace_unicode(value)
    if not cleaned:
        return None
    alias_hit = _COUNTRY_ALIASES.get(cleaned.casefold())
    if alias_hit:
        return alias_hit
    try:
        match = pycountry.countries.lookup(cleaned)
        return str(match.alpha_2)
    except LookupError:
        return cleaned.upper() if (len(cleaned) == 2 and cleaned.isalpha()) else cleaned


def is_country_column(field_name: str, semantic_hint: str | None = None) -> bool:
    """Return True strictly for country/nation semantic columns (never person/city names)."""
    if semantic_hint == "country":
        return True
    spaced = re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", field_name).lower()
    tokens = {t for t in re.split(r"[^a-z0-9]+", spaced) if t}
    if "club" in tokens:
        return False
    return bool(tokens & _COUNTRY_FIELD_TOKENS) or spaced in {"country", "country_code"}


def normalize_numeric_currency(
    value: Any, *, target_is_int: bool = False
) -> tuple[int | float | None, bool]:
    """Parse currency/thousands strings (e.g. '₹75,000.50' -> 75000.5) safely."""
    if value is None or isinstance(value, bool):
        return None, False
    if isinstance(value, int):
        return value, False
    if isinstance(value, float):
        return (round(value) if target_is_int and value.is_integer() else value), False
    if not isinstance(value, str):
        return None, False

    raw = value.strip()
    if not raw:
        return None, False

    # Already plain unformatted numeric string ("100", "-42.5") -> not counted as currency clean
    try:
        plain = float(raw)
        if target_is_int and plain.is_integer():
            return int(plain), False
        return (int(plain) if target_is_int and plain.is_integer() else plain), False
    except ValueError:
        pass

    paren_neg = False
    work = raw
    if work.startswith("(") and work.endswith(")") and len(work) > 2:
        paren_neg = True
        work = work[1:-1].strip()

    sign_mul = -1.0 if paren_neg or work.startswith("-") or "(-" in raw else 1.0
    m_euro = _CURRENCY_EURO_DEC_RE.match(work)
    if m_euro:
        sign_tok, inner_sign, num_part = m_euro.groups()
        if sign_tok == "-" or inner_sign == "-":
            sign_mul = -1.0
        canonical = num_part.replace(".", "").replace(" ", "").replace(",", ".")
        val = abs(float(canonical)) * sign_mul
        if target_is_int and val.is_integer():
            return int(val), True
        return (round(val) if target_is_int else val), True

    m_dot = _CURRENCY_DOT_DEC_RE.match(work)
    if m_dot:
        sign_tok, inner_sign, num_part = m_dot.groups()
        if sign_tok == "-" or inner_sign == "-":
            sign_mul = -1.0
        canonical = num_part.replace(",", "").replace(" ", "")
        val = abs(float(canonical)) * sign_mul
        if target_is_int and val.is_integer():
            return int(val), True
        return (round(val) if target_is_int else val), True

    return None, False


def _infer_column_day_first(values: list[Any]) -> bool:
    """Infer DD/MM vs MM/DD consensus across non-null date strings in a column."""
    for v in values:
        if not isinstance(v, str):
            continue
        m = re.match(r"^\s*(\d{1,2})[/.\-](\d{1,2})[/.\-](\d{4})\s*$", v)
        if not m:
            continue
        a, b = int(m.group(1)), int(m.group(2))
        if a > 12 >= b:
            return True
        if b > 12 >= a:
            return False
    return True


def normalize_flexible_date(
    value: Any, *, as_timestamp: bool = False, day_first: bool = True
) -> tuple[str | None, bool]:
    """Normalize common DD/MM/YYYY, MM-DD-YYYY, YYYY/MM/DD dates cleanly into ISO format."""
    if value is None:
        return None, False
    if isinstance(value, datetime):
        dt = value if value.tzinfo is not None else value.replace(tzinfo=UTC)
        return (dt.astimezone(UTC).isoformat() if as_timestamp else dt.date().isoformat()), False
    if isinstance(value, date):
        return (
            f"{value.isoformat()}T00:00:00+00:00" if as_timestamp else value.isoformat()
        ), False

    text = normalize_whitespace_unicode(str(value))
    if not text:
        return None, False

    if re.match(r"^\d{4}-\d{2}-\d{2}$", text):
        return (f"{text}T00:00:00+00:00" if as_timestamp else text), False

    candidate = text[:-1] + "+00:00" if text.endswith("Z") else text
    try:
        dt_iso = datetime.fromisoformat(candidate)
        if dt_iso.tzinfo is None:
            dt_iso = dt_iso.replace(tzinfo=UTC)
        out = dt_iso.astimezone(UTC).isoformat() if as_timestamp else dt_iso.date().isoformat()
        return out, False
    except ValueError:
        pass

    month_name_fmts = [
        "%d-%b-%Y",
        "%d %b %Y",
        "%d-%B-%Y",
        "%d %B %Y",
        "%b %d, %Y",
        "%B %d, %Y",
        "%b %d %Y",
        "%B %d %Y",
        "%d-%b-%y",
        "%Y-%b-%d",
    ]
    fmts = (
        ["%Y/%m/%d", "%d/%m/%Y", "%d-%m-%Y", "%d.%m.%Y", "%m/%d/%Y", "%m-%d-%Y"]
        if day_first
        else ["%Y/%m/%d", "%m/%d/%Y", "%m-%d-%Y", "%d/%m/%Y", "%d-%m-%Y", "%d.%m.%Y"]
    ) + month_name_fmts
    for fmt in fmts:
        try:
            dt = datetime.strptime(text, fmt).replace(tzinfo=UTC)
            out = dt.isoformat() if as_timestamp else dt.date().isoformat()
            return out, out != text
        except ValueError:
            continue
    return text, False


def normalize_timestamp_utc(value: Any) -> str | None:
    """Align datetime or ISO timestamp strings to canonical UTC ISO-8601 format."""
    if value is None:
        return None
    if isinstance(value, datetime):
        dt = value if value.tzinfo is not None else value.replace(tzinfo=UTC)
        return dt.astimezone(UTC).isoformat()
    text = normalize_whitespace_unicode(str(value))
    if not text:
        return None
    candidate = text[:-1] + "+00:00" if text.endswith("Z") else text
    try:
        dt = datetime.fromisoformat(candidate)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=UTC)
        return dt.astimezone(UTC).isoformat()
    except ValueError:
        return text


def cleanse_table(
    table: pa.Table,
    *,
    semantic_hints: dict[str, str] | None = None,
    match_columns: list[str] | None = None,
    default_region: str = "US",
    preserve: set[str] | None = None,
) -> pa.Table:
    """Cleanse columns deterministically and append __match_<col> keys for fuzzy blocking."""
    hints = semantic_hints or {}
    columns_data: dict[str, list[Any]] = table.to_pydict()
    row_count = table.num_rows

    # Infer row-level country codes for country-aware E.164 phone parsing.
    row_regions: list[str] = [default_region] * row_count
    country_col_candidate = next(
        (
            col
            for col in columns_data
            if hints.get(col) == "country" or is_country_column(col, hints.get(col))
        ),
        None,
    )
    if country_col_candidate:
        for idx, raw_c in enumerate(columns_data[country_col_candidate]):
            iso2 = normalize_country_iso2(str(raw_c)) if raw_c is not None else None
            if iso2 and len(iso2) == 2 and iso2.isalpha() and iso2.isupper():
                row_regions[idx] = iso2

    for col_name, values in list(columns_data.items()):
        if preserve and col_name in preserve:
            continue
        hint = hints.get(col_name)
        if hint == "phone":
            columns_data[col_name] = [
                normalize_phone_e164(
                    v,
                    default_region=row_regions[idx] if idx < len(row_regions) else default_region,
                )
                if v is not None
                else None
                for idx, v in enumerate(values)
            ]
        elif hint == "country":
            columns_data[col_name] = [
                normalize_country_iso2(v) if v is not None else None for v in values
            ]
        elif hint == "timestamp":
            columns_data[col_name] = [
                normalize_timestamp_utc(v) if v is not None else None for v in values
            ]
        elif hint == "email":
            columns_data[col_name] = [
                (normalize_whitespace_unicode(v) or "").lower() if v is not None else None
                for v in values
            ]
        elif pa.types.is_string(table.schema.field(col_name).type) or pa.types.is_large_string(
            table.schema.field(col_name).type
        ):
            columns_data[col_name] = [
                normalize_whitespace_unicode(v) if v is not None else None for v in values
            ]

    target_match_cols = match_columns or [
        name
        for name in table.column_names
        if pa.types.is_string(table.schema.field(name).type)
        or pa.types.is_large_string(table.schema.field(name).type)
    ]
    for col_name in target_match_cols:
        if col_name in columns_data:
            columns_data[f"__match_{col_name}"] = [
                canonical_match_key(v) if v is not None else "" for v in columns_data[col_name]
            ]

    if row_count == 0:
        return table
    return pa.table(columns_data)


def _looks_like_currency_column(values: list[Any]) -> bool:
    """Return True if all non-blank entries parse as numbers/currency and >=1 needs cleaning."""
    saw_changed = False
    for v in values:
        if v is None:
            continue
        if isinstance(v, (int, float)) and not isinstance(v, bool):
            continue
        s = normalize_whitespace_unicode(str(v))
        if not s:
            continue
        parsed, changed = normalize_numeric_currency(s, target_is_int=False)
        if parsed is None:
            try:
                float(s)
            except ValueError:
                return False
        if changed:
            saw_changed = True
    return saw_changed


def _looks_like_date_column(values: list[Any]) -> bool:
    """Return True if all non-blank entries parse as dates and >=1 needs ISO alignment."""
    day_first = _infer_column_day_first(values)
    saw_changed = False
    for v in values:
        if v is None:
            continue
        if isinstance(v, (date, datetime)):
            continue
        s = normalize_whitespace_unicode(str(v))
        if not s:
            continue
        if re.match(r"^\d{4}-\d{2}-\d{2}$", s):
            continue
        norm_dt, changed = normalize_flexible_date(s, as_timestamp=False, day_first=day_first)
        if not changed and norm_dt == s:
            try:
                datetime.fromisoformat(s[:-1] + "+00:00" if s.endswith("Z") else s)
            except ValueError:
                return False
        if changed:
            saw_changed = True
    return saw_changed


def standardize_table_for_mapping(
    table: pa.Table,
    *,
    mapping: EntityMapping,
    target_schema: EntitySchema,
    source_schema: EntitySchema | None = None,
    preserve: set[str] | frozenset[str] | None = None,
) -> tuple[pa.Table, dict[str, int]]:
    """Auto-clean currency numerics, country aliases, and mixed dates aligned to target types."""
    counts = {
        "country_standardized": 0,
        "numeric_cleaned": 0,
        "dates_standardized": 0,
    }
    if table.num_rows == 0:
        return table, counts

    tgt_fields = {f.name: f for f in target_schema.fields}
    src_fields = {f.name: f for f in source_schema.fields} if source_schema else {}
    columns_data: dict[str, list[Any]] = table.to_pydict()
    modified_any = False

    # Automatic numeric and address cleanup cannot change identity spellings.
    identities = {target_schema.primary_key, *(e.source_field for e in target_schema.foreign_keys)}
    customized_src_cols = {
        src_col
        for fm in mapping.field_mappings
        if fm.mapping_kind in {"constant", "picklist", "split", "sql_expr"}
        or fm.target_field in identities
        for src_col in fm.effective_source_fields()
    }

    if source_schema:
        customized_src_cols.add(source_schema.primary_key)
    customized_src_cols.update(preserve or ())
    customized_src_cols.update(mapping.financial_inputs)

    for fm in mapping.field_mappings:
        if fm.mapping_kind in {"constant", "picklist", "split", "sql_expr"}:
            continue
        tf = tgt_fields.get(fm.target_field)
        if tf is None:
            continue
        for src_col in fm.effective_source_fields():
            if src_col in customized_src_cols or src_col not in columns_data:
                continue
            vals = columns_data[src_col]
            src_meta = src_fields.get(src_col)
            hint = tf.semantic_hint or (src_meta.semantic_hint if src_meta else None)
            ft_val = str(tf.field_type.value)

            is_numeric_col = ft_val in {"int64", "float64"} or (
                ft_val == "string" and _looks_like_currency_column(vals)
            )
            is_date_col = ft_val in {"date", "timestamp_utc"} or (
                ft_val == "string" and _looks_like_date_column(vals)
            )

            if is_numeric_col:
                is_int = ft_val == "int64"
                new_vals: list[Any] = []
                col_changed = False
                for v in vals:
                    parsed, changed = normalize_numeric_currency(v, target_is_int=is_int)
                    if changed and parsed is not None:
                        new_vals.append(parsed)
                        counts["numeric_cleaned"] += 1
                        col_changed = True
                    elif (
                        v is not None
                        and isinstance(v, str)
                        and normalize_whitespace_unicode(v)
                    ):
                        # Keep numeric representation cleanly for mixed plain/currency CSV columns
                        try:
                            plain = float(normalize_whitespace_unicode(v))
                            new_vals.append(int(plain) if is_int and plain.is_integer() else plain)
                        except ValueError:
                            new_vals.append(v)
                    else:
                        new_vals.append(v)
                if col_changed:
                    # Ensure Arrow column accommodates numeric values if mix of floats/ints & None
                    if all(x is None or isinstance(x, (int, float)) for x in new_vals):
                        columns_data[src_col] = new_vals
                    else:
                        columns_data[src_col] = [
                            str(x) if isinstance(x, (int, float)) else x for x in new_vals
                        ]
                    modified_any = True

            elif is_country_column(tf.name, hint) or is_country_column(src_col, hint):
                new_vals = []
                col_changed = False
                for v in vals:
                    if v is None:
                        new_vals.append(None)
                        continue
                    orig = str(v)
                    norm = normalize_country_iso2(orig)
                    if norm is not None and norm != orig.strip():
                        counts["country_standardized"] += 1
                        col_changed = True
                    new_vals.append(norm if norm is not None else v)
                if col_changed:
                    columns_data[src_col] = new_vals
                    modified_any = True

            elif is_date_col:
                day_first = _infer_column_day_first(vals)
                as_ts = ft_val == "timestamp_utc"
                new_vals = []
                col_changed = False
                for v in vals:
                    norm_dt, changed = normalize_flexible_date(
                        v, as_timestamp=as_ts, day_first=day_first
                    )
                    if changed:
                        counts["dates_standardized"] += 1
                        col_changed = True
                    new_vals.append(norm_dt)
                if col_changed:
                    columns_data[src_col] = new_vals
                    modified_any = True

    if not modified_any:
        return table, counts
    return pa.table(columns_data), counts


def format_auto_clean_summary(clean_counts: dict[str, int], *, duplicate_groups: int = 0) -> str:
    """Render a plain-English summary of automated format and duplicate standardization."""
    parts: list[str] = []
    c_cnt = int(clean_counts.get("country_standardized", 0))
    n_cnt = int(clean_counts.get("numeric_cleaned", 0))
    d_cnt = int(clean_counts.get("dates_standardized", 0))
    if c_cnt > 0:
        parts.append(f"Standardized {c_cnt} country value{'s' if c_cnt != 1 else ''}")
    if n_cnt > 0:
        parts.append(f"cleaned {n_cnt} currency/numeric value{'s' if n_cnt != 1 else ''}")
    if d_cnt > 0:
        parts.append(f"aligned {d_cnt} date value{'s' if d_cnt != 1 else ''}")
    if duplicate_groups > 0:
        parts.append(
            f"proposed merging {duplicate_groups} duplicate group"
            f"{'s' if duplicate_groups != 1 else ''}"
        )
    if not parts:
        return ""
    head = parts[0][0].upper() + parts[0][1:]
    if len(parts) == 1:
        return head
    if len(parts) == 2:
        return f"{head} and {parts[1]}"
    return f"{head}, {', '.join(parts[1:-1])}, and {parts[-1]}"
