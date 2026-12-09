"""DuckDB blocking-key fuzzy deduplication and Golden Record survivorship engine."""

from __future__ import annotations

import math
import re
from collections import Counter, defaultdict
from dataclasses import dataclass
from difflib import SequenceMatcher
from typing import Any

import networkx as nx
import pyarrow as pa
from pydantic import BaseModel

from gtadx.engine.duckdb_config import open_duckdb
from gtadx.hygiene.normalize import canonical_entity_match_key, canonical_match_key

_DIGITS_TOKEN_RE = re.compile(r"\d+")


def _quote_ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _sorted_tokens_str(canonical: str) -> str:
    if not canonical:
        return ""
    return " ".join(sorted(tok for tok in canonical.split() if tok))


def _token_similar(tok_a: str, tok_b: str) -> bool:
    if tok_a == tok_b:
        return True
    if len(tok_a) >= 3 and len(tok_b) >= 3:
        if tok_a.startswith(tok_b) or tok_b.startswith(tok_a):
            return True
        if SequenceMatcher(None, tok_a, tok_b).ratio() >= 0.78:
            return True
    return False


def _idf_token_dice(tokens_a: list[str], tokens_b: list[str], idf: dict[str, float]) -> float:
    set_a = set(tokens_a)
    set_b = set(tokens_b)
    if not set_a and not set_b:
        return 1.0
    if not set_a or not set_b:
        return 0.0
    w_a = sum(idf.get(t, 1.0) for t in set_a)
    w_b = sum(idf.get(t, 1.0) for t in set_b)
    if w_a + w_b == 0:
        return 0.0
    w_shared = sum(idf.get(t, 1.0) for t in (set_a & set_b))
    return (2.0 * w_shared) / (w_a + w_b)


def _has_conflicting_distinctive_tokens(tokens_a: list[str], tokens_b: list[str]) -> bool:
    """Return True when both sides have unmatched brand tokens that do not match or resemble."""
    set_a = set(tokens_a)
    set_b = set(tokens_b)
    excl_a = [t for t in (set_a - set_b) if len(t) >= 2]
    excl_b = [t for t in (set_b - set_a) if len(t) >= 2]
    if not excl_a or not excl_b:
        return False
    return all(not any(_token_similar(ta, tb) for tb in excl_b) for ta in excl_a)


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

        # Build canonical entity match keys (ISO 20275 legal forms stripped)
        # while preserving __match_<col> keys when already created by cleanse_table().
        row_tokens: dict[str, dict[str, list[str]]] = defaultdict(dict)
        token_df: dict[str, Counter[str]] = defaultdict(Counter)
        sim_cols = text_cols or fuzzy_fields

        for row in rows:
            sid = str(row[primary_key])
            for field in fuzzy_fields:
                raw_val = str(row[field]) if row.get(field) is not None else ""
                match_col = f"__match_{field}"
                if match_col not in row:
                    row[match_col] = canonical_match_key(raw_val)
                ent_canon = canonical_entity_match_key(raw_val, field)
                row[f"__ent_{field}"] = ent_canon
                row[f"__entsort_{field}"] = _sorted_tokens_str(ent_canon)
                toks = [t for t in ent_canon.split() if t]
                row_tokens[field][sid] = toks
                for tok in set(toks):
                    token_df[field][tok] += 1

            if blocking_field and f"__ent_{blocking_field}" not in row:
                raw_blk = str(row[blocking_field]) if row.get(blocking_field) is not None else ""
                blk_canon = canonical_entity_match_key(raw_blk, blocking_field)
                row[f"__ent_{blocking_field}"] = blk_canon
                row["__match_" + blocking_field] = row.get(
                    f"__match_{blocking_field}", canonical_match_key(raw_blk)
                )

            primary_col = text_cols[0] if text_cols else fuzzy_fields[0]
            primary_text = str(row.get(f"__ent_{primary_col}") or "")
            primary_sorted = str(row.get(f"__entsort_{primary_col}") or "")
            primary_email = row.get(f"__ent_{email_cols[0]}", "") if email_cols else ""
            primary_phone = row.get(f"__ent_{phone_cols[0]}", "") if phone_cols else ""

            if blocking_field:
                blk = str(row.get(f"__ent_{blocking_field}") or "")
                row["__block_key"] = blk or primary_text[:3]
            else:
                row["__block_key"] = primary_text[:3]
            row["__block_sorted"] = primary_sorted[:3]
            row["__block_email"] = str(primary_email or "")
            row["__block_phone"] = str(primary_phone or "")

        # Compute IDF weights per text field over rows to down-weight generic words.
        idf_by_col: dict[str, dict[str, float]] = {}
        n_docs = len(rows)
        for col in sim_cols:
            idf_by_col[col] = {
                tok: math.log((1.0 + n_docs) / (1.0 + freq)) + 1.0
                for tok, freq in token_df[col].items()
            }

        # Build candidate pairs from blocking keys + inverted distinctive token index
        # so token-reordered firms (e.g. "Northwind Global" vs "Global Northwind") match.
        cand_pairs: set[tuple[str, str]] = set()
        buckets: dict[str, list[str]] = defaultdict(list)
        max_bucket = max(50, int(0.45 * n_docs))
        for row in rows:
            sid = str(row[primary_key])
            if row["__block_key"]:
                buckets[f"blk:{row['__block_key']}"].append(sid)
            if row["__block_sorted"]:
                buckets[f"sblk:{row['__block_sorted']}"].append(sid)
            if row["__block_email"]:
                buckets[f"em:{row['__block_email']}"].append(sid)
            if row["__block_phone"]:
                buckets[f"ph:{row['__block_phone']}"].append(sid)
            for col in sim_cols:
                for tok in set(row_tokens[col].get(sid, [])):
                    if len(tok) >= 2:
                        buckets[f"tok:{col}:{tok}"].append(sid)

        for bucket_sids in buckets.values():
            if len(bucket_sids) < 2 or len(bucket_sids) > max_bucket:
                continue
            unique_sids = sorted(set(bucket_sids))
            for i in range(len(unique_sids)):
                for j in range(i + 1, len(unique_sids)):
                    cand_pairs.add((unique_sids[i], unique_sids[j]))

        raw_pairs: list[tuple[str, str, str, float, float, int, int]] = []
        if cand_pairs:
            enriched_table = pa.Table.from_pylist(rows)
            cand_table = pa.Table.from_pylist(
                [{"id_a": a, "id_b": b} for a, b in sorted(cand_pairs)]
            )
            pk_q = _quote_ident(primary_key)
            jw_terms = [
                f'jaro_winkler_similarity(a.{_quote_ident(f"__ent_{f}")}, '
                f'b.{_quote_ident(f"__ent_{f}")})'
                for f in sim_cols
            ]
            jws_terms = [
                f'jaro_winkler_similarity(a.{_quote_ident(f"__entsort_{f}")}, '
                f'b.{_quote_ident(f"__entsort_{f}")})'
                for f in sim_cols
            ]
            avg_jw_expr = f"({' + '.join(jw_terms)}) / {float(len(jw_terms))}"
            avg_jws_expr = f"({' + '.join(jws_terms)}) / {float(len(jws_terms))}"

            con = open_duckdb(":memory:")
            try:
                con.register("src_rows", enriched_table)
                con.register("cand_pairs", cand_table)
                query = f"""
                    SELECT
                        c.id_a,
                        c.id_b,
                        COALESCE(
                            NULLIF(a."__block_email", ''),
                            NULLIF(a."__block_phone", ''),
                            a."__block_key"
                        ) AS block_key,
                        {avg_jw_expr} AS jw_score,
                        {avg_jws_expr} AS jw_sorted_score,
                        CASE
                            WHEN a."__block_email" <> '' AND a."__block_email" = b."__block_email"
                            THEN 1 ELSE 0
                        END AS email_exact,
                        CASE
                            WHEN a."__block_phone" <> '' AND a."__block_phone" = b."__block_phone"
                            THEN 1 ELSE 0
                        END AS phone_exact
                    FROM cand_pairs c
                    JOIN src_rows a ON CAST(a.{pk_q} AS VARCHAR) = c.id_a
                    JOIN src_rows b ON CAST(b.{pk_q} AS VARCHAR) = c.id_b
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
        for id_a, id_b, block_key, jw_score, jw_sorted_score, email_exact, phone_exact in raw_pairs:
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

            # Hybrid score: combine IDF-weighted token-set Dice with max(JW, token-sorted JW)
            dice_vals = [
                _idf_token_dice(
                    row_tokens[col].get(str(id_a), []),
                    row_tokens[col].get(str(id_b), []),
                    idf_by_col[col],
                )
                for col in sim_cols
            ]
            avg_dice = sum(dice_vals) / len(dice_vals) if dice_vals else 0.0
            best_jw = max(float(jw_score or 0.0), float(jw_sorted_score or 0.0))
            score = 0.50 * avg_dice + 0.50 * best_jw

            # Prevent false merges between firms with distinct conflicting brand tokens
            # (e.g. "Global Tech Services" vs "Global Food Services") unless exact contact confirms.
            if not email_exact and not phone_exact and any(
                _has_conflicting_distinctive_tokens(
                    row_tokens[col].get(str(id_a), []),
                    row_tokens[col].get(str(id_b), []),
                )
                for col in sim_cols
            ):
                score = min(score * 0.72, threshold - 0.12)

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
                dict(
                    _strip_internal_match_cols(
                        row_by_id[sid],
                        drop_synthetic_pk=(primary_key == "__row_id"),
                    )
                )
                for sid in ordered
            ]
            clean_golden = _strip_internal_match_cols(
                golden_row,
                drop_synthetic_pk=(primary_key == "__row_id"),
            )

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

        stripped_schema = _strip_internal_schema(table.schema)
        out_table = (
            pa.Table.from_pylist(surviving_rows, schema=stripped_schema)
            if surviving_rows
            else pa.Table.from_pylist([], schema=stripped_schema)
        )
        return HygieneOutput(
            cleaned_table=out_table,
            proposals=proposals,
            source_to_golden=source_to_golden,
            golden_to_merged=golden_to_merged,
            input_row_count=input_count,
            output_row_count=out_table.num_rows,
        )


_INTERNAL_DEDUP_PREFIXES = ("__match_", "__ent_", "__entsort_", "__block_")


def _strip_internal_match_cols(
    row: dict[str, Any], *, drop_synthetic_pk: bool = False
) -> dict[str, Any]:
    return {
        k: v
        for k, v in row.items()
        if not k.startswith(_INTERNAL_DEDUP_PREFIXES)
        and not (drop_synthetic_pk and k == "__row_id")
    }


def _strip_internal_schema(schema: pa.Schema) -> pa.Schema:
    return pa.schema([f for f in schema if not f.name.startswith(_INTERNAL_DEDUP_PREFIXES)])
