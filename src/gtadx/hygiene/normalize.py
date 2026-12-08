"""Deterministic data normalization and case-insensitive canonical match-key generation."""

from __future__ import annotations

import re
import unicodedata
from datetime import UTC, datetime
from typing import Any

import phonenumbers
import pyarrow as pa
import pycountry

_WHITESPACE_RE = re.compile(r"\s+")
_PUNCT_RE = re.compile(r"[^\w\s]", re.UNICODE)
_ORG_SUFFIX_RE = re.compile(
    r"(?:\b(?:corporation|corp|incorporated|inc|private\s+limited|pvt\s+ltd|pvt|limited|ltd|llc|llp|gmbh|plc|co|company)\s*)+$",
    re.IGNORECASE,
)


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
    base = canonical_match_key(raw)
    stripped = _ORG_SUFFIX_RE.sub("", base).strip()
    candidate = stripped if stripped else base
    tokens = candidate.split()
    if len(tokens) > 1 and tokens[0] == "the":
        candidate = " ".join(tokens[1:])
    return _WHITESPACE_RE.sub(" ", candidate).strip()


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
    """Standardize country names/codes to ISO-3166-1 alpha-2 (e.g. 'United States' -> 'US')."""
    cleaned = normalize_whitespace_unicode(value)
    if not cleaned:
        return None
    try:
        match = pycountry.countries.lookup(cleaned)
        return str(match.alpha_2)
    except LookupError:
        return cleaned.upper()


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
) -> pa.Table:
    """Cleanse columns deterministically and append __match_<col> keys for fuzzy blocking."""
    hints = semantic_hints or {}
    columns_data: dict[str, list[Any]] = table.to_pydict()
    row_count = table.num_rows

    for col_name, values in list(columns_data.items()):
        hint = hints.get(col_name)
        if hint == "phone":
            columns_data[col_name] = [
                normalize_phone_e164(v, default_region=default_region) if v is not None else None
                for v in values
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
