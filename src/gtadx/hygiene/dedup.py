"""DuckDB blocking-key fuzzy deduplication and Golden Record survivorship engine."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

import duckdb
import networkx as nx
import pyarrow as pa
from pydantic import BaseModel

from gtadx.hygiene.normalize import canonical_match_key


class MergeProposal(BaseModel):
    """Proposed or executed Golden Record merge grouping duplicate source IDs."""

    entity: str
    golden_source_id: str
    merged_source_ids: list[str]
    match_score: float
    blocking_key: str
    reason: str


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
        # Ensure __match_<field> canonical lowercase/trimmed/punctuation-stripped keys exist.
        for row in rows:
            for field in fuzzy_fields:
                match_col = f"__match_{field}"
                if match_col not in row:
                    row[match_col] = canonical_match_key(
                        str(row[field]) if row.get(field) is not None else ""
                    )
            if blocking_field and f"__match_{blocking_field}" not in row:
                row[f"__match_{blocking_field}"] = canonical_match_key(
                    str(row[blocking_field]) if row.get(blocking_field) is not None else ""
                )
            # Short prefix block fallback if no explicit blocking field is provided.
            primary_match = row.get(f"__match_{fuzzy_fields[0]}", "") or ""
            row["__block_key"] = (
                str(row.get(f"__match_{blocking_field}") or "")
                if blocking_field
                else primary_match[:3]
            )

        enriched_table = pa.Table.from_pylist(rows)
        con = duckdb.connect(":memory:")
        try:
            con.register("src_rows", enriched_table)
            sim_terms = [
                f"jaro_winkler_similarity(a.\"__match_{f}\", b.\"__match_{f}\")"
                for f in fuzzy_fields
            ]
            avg_sim_expr = f"({' + '.join(sim_terms)}) / {float(len(sim_terms))}"
            query = f"""
                SELECT
                    CAST(a."{primary_key}" AS VARCHAR) AS id_a,
                    CAST(b."{primary_key}" AS VARCHAR) AS id_b,
                    a."__block_key" AS block_key,
                    {avg_sim_expr} AS score
                FROM src_rows a
                JOIN src_rows b
                  ON a."__block_key" = b."__block_key"
                 AND CAST(a."{primary_key}" AS VARCHAR) < CAST(b."{primary_key}" AS VARCHAR)
                WHERE a."__block_key" <> ''
                  AND {avg_sim_expr} >= ?
            """
            pairs = con.execute(query, [threshold]).fetchall()
        finally:
            con.close()

        graph = nx.Graph()
        row_by_id: dict[str, dict[str, Any]] = {}
        for row in rows:
            sid = str(row[primary_key])
            row_by_id[sid] = row
            graph.add_node(sid)

        pair_scores: dict[tuple[str, str], tuple[str, float]] = {}
        for id_a, id_b, block_key, score in pairs:
            graph.add_edge(id_a, id_b)
            pair_scores[(id_a, id_b)] = (str(block_key), float(score))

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

            for sid in member_ids:
                source_to_golden[sid] = golden_id
            golden_to_merged[golden_id] = member_ids
            surviving_rows.append(_strip_internal_match_cols(golden_row))

            proposals.append(
                MergeProposal(
                    entity=entity,
                    golden_source_id=golden_id,
                    merged_source_ids=member_ids,
                    match_score=round(best_score, 4),
                    blocking_key=block_key,
                    reason=(
                        f"Merged {len(member_ids)} fuzzy duplicates on {fuzzy_fields} "
                        f"(score={best_score:.3f}, golden={golden_id})"
                    ),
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
