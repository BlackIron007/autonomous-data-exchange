"""Unit tests for deterministic normalization, case-insensitive blocking, and Golden dedup."""

from __future__ import annotations

import pyarrow as pa

from gtadx.hygiene.dedup import GoldenRecordDeduplicator
from gtadx.hygiene.normalize import canonical_match_key, cleanse_table


def test_canonical_match_key_and_cleanse_table() -> None:
    assert canonical_match_key("  Acme   Corp., Inc.! ") == "acme corp inc"
    assert canonical_match_key("ALICE   SMITH-JONES") == "alice smith jones"

    raw = pa.table(
        {
            "id": [1, 2],
            "full_name": ["  ALICE   SMITH-JONES ", "alice smith jones"],
            "phone": [" (415) 555-0100 ", "+1 415 555 0100"],
            "country": ["united states", "USA"],
            "hired_at": ["2026-01-15T09:00:00-05:00", "2026-01-15T14:00:00Z"],
        }
    )
    cleaned = cleanse_table(
        raw,
        semantic_hints={"phone": "phone", "country": "country", "hired_at": "timestamp"},
        match_columns=["full_name"],
    )
    assert cleaned.column("phone").to_pylist() == ["+14155550100", "+14155550100"]
    assert cleaned.column("country").to_pylist() == ["US", "US"]
    assert cleaned.column("hired_at").to_pylist() == [
        "2026-01-15T14:00:00+00:00",
        "2026-01-15T14:00:00+00:00",
    ]
    assert cleaned.column("__match_full_name").to_pylist() == [
        "alice smith jones",
        "alice smith jones",
    ]


def test_golden_record_fuzzy_dedup_merges_fields_and_tracks_lineage() -> None:
    raw = pa.table(
        {
            "id": [10, 11, 12],
            "full_name": ["ALICE SMITH-JONES", "Alice Smith Jones", "Bob Builder"],
            "email": ["alice@acme.com", None, "bob@acme.com"],
            "phone": [None, "(415) 555-0100", "(415) 555-0199"],
        }
    )
    cleaned = cleanse_table(raw, semantic_hints={"phone": "phone"}, match_columns=["full_name"])
    out = GoldenRecordDeduplicator().deduplicate(
        entity="employees",
        table=cleaned,
        primary_key="id",
        fuzzy_fields=["full_name"],
        threshold=0.88,
    )
    assert out.input_row_count == 3
    assert out.output_row_count == 2
    assert len(out.proposals) == 1
    assert out.source_to_golden["10"] == "10"
    assert out.source_to_golden["11"] == "10"

    rows_by_id = {r["id"]: r for r in out.cleaned_table.to_pylist()}
    assert rows_by_id[10]["email"] == "alice@acme.com"
    assert rows_by_id[10]["phone"] == "+14155550100"
