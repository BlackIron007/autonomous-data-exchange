"""DuckDB blocking-key fuzzy deduplication and Golden Record survivorship engine."""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Any

import duckdb
import networkx as nx
import pyarrow as pa
from pydantic import BaseModel

from gtadx.hygiene.normalize import canonical_entity_match_key, canonical_match_key

_DIGITS_TOKEN_RE = re.compile(r"\d+")


class MergeProposal(BaseModel):
    """Proposed or executed Golden Record merge grouping duplicate source IDs."""

    cluster_id: str = ""
    entity: str
    golden_source_id: str
    merged_source_ids: list[str]
    match_score: float
    blocking_key: str
    reason: str
    excluded: bool = False
    before_records: list[dict[str, Any]] | None = None
    golden_record: dict[str, Any] | None = None


@dataclass(slots=True)
class HygieneOutput:
    """Result of deterministic cleansing + Golden Record deduplication."""

    cleaned_table: pa.Table
    proposals: list[MergeProposal]
    source_to_golden: dict[str, str]
    golden_to_merged: dict[str, list[str]]
    input_row_count: int
    output_row_count: int


class GoldenRecordDeduplicator:
    """Clusters fuzzy duplicates via DuckDB jaro_winkler_similarity on canonicalized keys."""

    def deduplicate(
        self,
        *,
        entity: str,
        table: pa.Table,
        primary_key: str,
        fuzzy_fields: list[str],
        blocking_field: str | None = None,
        threshold: float = 0.88,
        excluded_cluster_ids: set[str] | None = None,
    ) -> HygieneOutput:
        """Merge duplicate rows into a Golden Record and return complete ID lineage."""
        input_count = table.num_rows
        if input_count <= 1 or not fuzzy_fields:
            pk_vals = [str(v) for v in table.column(primary_key).to_pylist()] if input_count else []
            return HygieneOutput(
                cleaned_table=table,
                proposals=[],
                source_to_golden={pk: pk for pk in pk_vals},
                golden_to_merged={pk: [pk] for pk in pk_vals},
                input_row_count=input_count,
                output_row_count=input_count,
            )

        missing = [f for f in fuzzy_fields if f not in table.column_names]
        if missing:
            raise ValueError(f"Fuzzy match columns not found on entity {entity!r}: {missing}")
        if blocking_field and blocking_field not in table.column_names:
            raise ValueError(
                f"Blocking column {blocking_field!r} not found on entity {entity!r}"
            )

        rows = table.to_pylist()
        email_cols = [
            f for f in fuzzy_fields if any(tok in f.lower() for tok in ("email", "e_mail", "mail"))
        ]
        phone_cols = [
            f for f in fuzzy_fields if any(tok in f.lower() for tok in ("phone", "mobile", "tel"))
        ]
        text_cols = [f for f in fuzzy_fields if f not in email_cols and f not in phone_cols]

        # Build canonical entity match keys (stripping legal suffixes on org/name cols)
        # while preserving __match_<col> keys when already created by cleanse_table().
        for row in rows:
            for field in fuzzy_fields:
                raw_val = str(row[field]) if row.get(field) is not None else ""
                match_col = f"__match_{field}"
                if match_col not in row:
                    row[match_col] = canonical_match_key(raw_val)
                row[f"__ent_{field}"] = canonical_entity_match_key(raw_val, field)

            if blocking_field and f"__ent_{blocking_field}" not in row:
                raw_blk = str(row[blocking_field]) if row.get(blocking_field) is not None else ""
                row[f"__ent_{blocking_field}"] = canonical_entity_match_key(raw_blk, blocking_field)
                row["__match_" + blocking_field] = row.get(
                    f"__match_{blocking_field}", canonical_match_key(raw_blk)
                )

            primary_text = (
                row.get(f"__ent_{text_cols[0]}")
                if text_cols
                else row.get(f"__ent_{fuzzy_fields[0]}")
            ) or ""
            primary_email = row.get(f"__ent_{email_cols[0]}", "") if email_cols else ""
            primary_phone = row.get(f"__ent_{phone_cols[0]}", "") if phone_cols else ""

            if blocking_field:
                blk = str(row.get(f"__ent_{blocking_field}") or "")
                row["__block_key"] = blk or str(primary_text)[:3]
            else:
                row["__block_key"] = str(primary_text)[:3]
            row["__block_email"] = str(primary_email or "")
            row["__block_phone"] = str(primary_phone or "")

        enriched_table = pa.Table.from_pylist(rows)
        con = duckdb.connect(":memory:")
        try:
            con.register("src_rows", enriched_table)
            sim_cols = text_cols or fuzzy_fields
            sim_terms = [
                f'jaro_winkler_similarity(a."__ent_{f}", b."__ent_{f}")'
                for f in sim_cols
            ]
            avg_sim_expr = f"({' + '.join(sim_terms)}) / {float(len(sim_terms))}"
            if blocking_field:
                block_cond = (
                    "(a.\"__block_key\" <> '' AND a.\"__block_key\" = b.\"__block_key\")"
                    " OR (a.\"__block_email\" <> '' AND a.\"__block_email\" = b.\"__block_email\")"
                    " OR (a.\"__block_phone\" <> '' AND a.\"__block_phone\" = b.\"__block_phone\")"
                )
            else:
                block_cond = (
                    "(a.\"__block_key\" <> '' AND a.\"__block_key\" = b.\"__block_key\")"
                    " OR (a.\"__block_email\" <> '' AND a.\"__block_email\" = b.\"__block_email\")"
                    " OR (a.\"__block_phone\" <> '' AND a.\"__block_phone\" = b.\"__block_phone\")"
                )
            query = f"""
                SELECT
                    CAST(a."{primary_key}" AS VARCHAR) AS id_a,
                    CAST(b."{primary_key}" AS VARCHAR) AS id_b,
                    COALESCE(
                        NULLIF(a."__block_email", ''),
                        NULLIF(a."__block_phone", ''),
                        a."__block_key"
                    ) AS block_key,
                    {avg_sim_expr} AS text_score,
                    CASE
                        WHEN a."__block_email" <> '' AND a."__block_email" = b."__block_email"
                        THEN 1 ELSE 0
                    END AS email_exact,
                    CASE
                        WHEN a."__block_phone" <> '' AND a."__block_phone" = b."__block_phone"
                        THEN 1 ELSE 0
                    END AS phone_exact
                FROM src_rows a
                JOIN src_rows b
                  ON ({block_cond})
                 AND CAST(a."{primary_key}" AS VARCHAR) < CAST(b."{primary_key}" AS VARCHAR)
            """
            raw_pairs = con.execute(query).fetchall()
        finally:
            con.close()

        graph = nx.Graph()
        row_by_id: dict[str, dict[str, Any]] = {}
        for row in rows:
            sid = str(row[primary_key])
            row_by_id[sid] = row
            graph.add_node(sid)

        pair_scores: dict[tuple[str, str], tuple[str, float]] = {}
        for id_a, id_b, block_key, text_score, email_exact, phone_exact in raw_pairs:
            row_a = row_by_id[str(id_a)]
            row_b = row_by_id[str(id_b)]

            # Veto pairs with conflicting non-empty emails or non-empty phones
            if any(
                row_a.get(f"__ent_{ec}")
                and row_b.get(f"__ent_{ec}")
                and row_a[f"__ent_{ec}"] != row_b[f"__ent_{ec}"]
                for ec in email_cols
            ):
                continue
            if not email_exact and any(
                row_a.get(f"__ent_{pc}")
                and row_b.get(f"__ent_{pc}")
                and row_a[f"__ent_{pc}"] != row_b[f"__ent_{pc}"]
                for pc in phone_cols
            ):
                continue

            # Never false-merge numbered sequences (User1 vs User10) unless shared email matches
            if not email_exact and any(
                _DIGITS_TOKEN_RE.findall(str(row_a.get(f"__ent_{tc}") or ""))
                != _DIGITS_TOKEN_RE.findall(str(row_b.get(f"__ent_{tc}") or ""))
                for tc in sim_cols
            ):
                continue

            score = float(text_score or 0.0)
            if email_exact and score >= 0.72:
                score = max(score, 0.94)
            elif phone_exact and score >= 0.80:
                score = max(score, 0.92)

            if score >= threshold:
                graph.add_edge(str(id_a), str(id_b))
                pair_scores[(str(id_a), str(id_b))] = (str(block_key or ""), score)

        proposals: list[MergeProposal] = []
        source_to_golden: dict[str, str] = {}
        golden_to_merged: dict[str, list[str]] = {}
        surviving_rows: list[dict[str, Any]] = []

        # Preserve deterministic ordering by iterating components ordered by smallest member ID.
        components = sorted(nx.connected_components(graph), key=lambda c: min(c))
        for component in components:
            member_ids = sorted(component)
            if len(member_ids) == 1:
                sid = member_ids[0]
                source_to_golden[sid] = sid
                golden_to_merged[sid] = [sid]
                surviving_rows.append(_strip_internal_match_cols(row_by_id[sid]))
                continue

            # Survivorship: most populated non-null fields wins; tie-break by lowest source ID.
            def _completeness(sid: str) -> tuple[int, str]:
                r = row_by_id[sid]
                non_null = sum(
                    1
                    for k, v in r.items()
                    if not k.startswith("__") and v not in (None, "")
                )
                return (-non_null, sid)

            ordered = sorted(member_ids, key=_completeness)
            golden_id = ordered[0]
            cluster_id = f"{entity}:{golden_id}"
            is_excluded = bool(
                excluded_cluster_ids
                and (
                    cluster_id in excluded_cluster_ids
                    or golden_id in excluded_cluster_ids
                    or any(f"{entity}:{sid}" in excluded_cluster_ids for sid in member_ids)
                )
            )
            golden_row = dict(row_by_id[golden_id])

            # Fill missing attributes on the Golden Record from absorbed duplicates.
            for donor_id in ordered[1:]:
                donor_row = row_by_id[donor_id]
                for key, val in donor_row.items():
                    if key.startswith("__") or key == primary_key:
                        continue
                    if golden_row.get(key) in (None, "") and val not in (None, ""):
                        golden_row[key] = val

            block_key = ""
            best_score = threshold
            for (a, b), (blk, sc) in pair_scores.items():
                if a in component and b in component:
                    block_key = blk
                    best_score = max(best_score, sc)

            if is_excluded:
                for sid in member_ids:
                    source_to_golden[sid] = sid
                    golden_to_merged[sid] = [sid]
                    surviving_rows.append(_strip_internal_match_cols(row_by_id[sid]))
            else:
                for sid in member_ids:
                    source_to_golden[sid] = golden_id
                golden_to_merged[golden_id] = member_ids
                surviving_rows.append(_strip_internal_match_cols(golden_row))

            clean_before = [
                {k: v for k, v in _strip_internal_match_cols(row_by_id[sid]).items()}
                for sid in ordered
            ]
            clean_golden = _strip_internal_match_cols(golden_row)

            proposals.append(
                MergeProposal(
                    cluster_id=cluster_id,
                    entity=entity,
                    golden_source_id=golden_id,
                    merged_source_ids=member_ids,
                    match_score=round(best_score, 4),
                    blocking_key=block_key,
                    reason=(
                        f"Combined {len(member_ids)} similar records matching on "
                        f"{', '.join(fuzzy_fields)} into record {golden_id}"
                    ),
                    excluded=is_excluded,
                    before_records=clean_before,
                    golden_record=clean_golden,
                )
            )

        out_table = (
            pa.Table.from_pylist(surviving_rows, schema=_strip_internal_schema(table.schema))
            if surviving_rows
            else table.slice(0, 0)
        )
        return HygieneOutput(
            cleaned_table=out_table,
            proposals=proposals,
            source_to_golden=source_to_golden,
            golden_to_merged=golden_to_merged,
            input_row_count=input_count,
            output_row_count=out_table.num_rows,
        )


def _strip_internal_match_cols(row: dict[str, Any]) -> dict[str, Any]:
    return {k: v for k, v in row.items() if not k.startswith("__")}


def _strip_internal_schema(schema: pa.Schema) -> pa.Schema:
    return pa.schema([f for f in schema if not f.name.startswith("__")])
