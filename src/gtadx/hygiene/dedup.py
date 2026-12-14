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
from gtadx.schema.ir import EntitySchema

_DIGITS_TOKEN_RE = re.compile(r"\d+")
_AUDIT_COL_COMPACT = frozenset({
    "createdbyid",
    "lastmodifiedbyid",
    "ownerid",
    "recordtypeid",
    "createddate",
    "lastmodifieddate",
    "systemmodstamp",
    "isdeleted",
    "createdat",
    "updatedat",
    "createdby",
    "updatedby",
    "modifiedby",
    "version",
    "etag",
    "rowversion",
})
_NON_EXT_CODE_COLS = frozenset({
    "countrycode",
    "zipcode",
    "postalcode",
    "currencycode",
    "areacode",
    "phonecode",
    "langcode",
    "languagecode",
    "statuscode",
})
_EXT_KEY_SUFFIX_RE = re.compile(
    r"^(?:.*_)?(?:external_?id|ext_?id|sku|order_?num(?:ber)?|invoice_?num(?:ber)?|"
    r"case_?num(?:ber)?|contract_?num(?:ber)?|employee_?id|emp_?id)(?:__c)?$",
    re.IGNORECASE,
)
_CODE_SUFFIX_RE = re.compile(r"^(?:.*_)?code(?:__c)?$", re.IGNORECASE)
_MONETARY_COL_RE = re.compile(
    r"^(?:.*_)?(?:amount|total|price|revenue|expectedrevenue|quantity|balance|budget)(?:__c)?$",
    re.IGNORECASE,
)
_PARENT_FK_NAME_RE = re.compile(r"(?:_id|Id)$")


def _compact_col_key(name: str) -> str:
    return re.sub(r"[^a-z0-9]+", "", name.lower())


def _norm_col_key(name: str) -> str:
    return re.sub(r"[^a-z0-9]+", "_", name.lower()).strip("_")


def _is_audit_col(name: str) -> bool:
    return _compact_col_key(name) in _AUDIT_COL_COMPACT


def _try_float(val: Any) -> float | None:
    if isinstance(val, bool) or val is None:
        return None
    if isinstance(val, (int, float)):
        return float(val) if math.isfinite(float(val)) else None
    text = str(val).strip().replace(",", "")
    if not text:
        return None
    try:
        num = float(text)
        return num if math.isfinite(num) else None
    except ValueError:
        return None


def _values_conflict(val_a: Any, val_b: Any, *, numeric_only: bool = False) -> bool:
    if val_a in (None, "") or val_b in (None, ""):
        return False
    fa = _try_float(val_a)
    fb = _try_float(val_b)
    if fa is not None and fb is not None:
        return abs(fa - fb) > 1e-6
    if numeric_only:
        return str(val_a).strip().lower() != str(val_b).strip().lower()
    return str(val_a).strip().lower() != str(val_b).strip().lower()


def _detect_veto_and_scope_cols(
    column_names: list[str],
    *,
    primary_key: str,
    fuzzy_fields: list[str],
    exact_scope_fields: list[str] | None,
    entity_schema: EntitySchema | None,
) -> tuple[list[str], list[str], list[str]]:
    fuzzy_set = set(fuzzy_fields)
    schema_fk_cols: set[str] = set()
    schema_ext_cols: set[str] = set()
    if entity_schema is not None:
        for fk in entity_schema.foreign_keys:
            if fk.source_field and not _is_audit_col(fk.source_field):
                schema_fk_cols.add(fk.source_field)
        if entity_schema.external_id_field:
            schema_ext_cols.add(entity_schema.external_id_field)
        for fld in entity_schema.fields:
            if fld.is_external_id:
                schema_ext_cols.add(fld.name)

    ext_cols: list[str] = []
    money_cols: list[str] = []
    scope_cols: list[str] = []
    explicit_scope = set(exact_scope_fields or []) | schema_fk_cols

    for col in column_names:
        if col.startswith("__") or col == primary_key or col in fuzzy_set or _is_audit_col(col):
            continue
        norm = _norm_col_key(col)
        compact = _compact_col_key(col)
        is_scope = col in explicit_scope
        is_ext = (
            col in schema_ext_cols
            or bool(_EXT_KEY_SUFFIX_RE.match(norm))
            or (
                bool(_CODE_SUFFIX_RE.match(norm))
                and compact not in _NON_EXT_CODE_COLS
                and not is_scope
            )
        )
        is_money = bool(_MONETARY_COL_RE.match(norm))
        if not is_scope and not is_ext and _PARENT_FK_NAME_RE.search(col):
            is_scope = True

        if is_ext:
            ext_cols.append(col)
        if is_money:
            money_cols.append(col)
        if is_scope:
            scope_cols.append(col)

    return ext_cols, money_cols, scope_cols


def _rows_conflict_on_cols(
    row_a: dict[str, Any],
    row_b: dict[str, Any],
    *,
    ext_cols: list[str],
    money_cols: list[str],
    scope_cols: list[str],
) -> bool:
    for c in ext_cols:
        if _values_conflict(row_a.get(c), row_b.get(c)):
            return True
    for c in scope_cols:
        if _values_conflict(row_a.get(c), row_b.get(c)):
            return True
    return any(
        _values_conflict(row_a.get(c), row_b.get(c), numeric_only=True) for c in money_cols
    )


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
    auto_selected: bool = True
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
        included_cluster_ids: set[str] | None = None,
        exact_scope_fields: list[str] | None = None,
        entity_schema: EntitySchema | None = None,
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
        ext_cols, money_cols, scope_cols = _detect_veto_and_scope_cols(
            list(table.column_names),
            primary_key=primary_key,
            fuzzy_fields=fuzzy_fields,
            exact_scope_fields=exact_scope_fields,
            entity_schema=entity_schema,
        )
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

        # Phase 1 (O(N)): Collapse exact normalized-key duplicates BEFORE fuzzy bucketing so
        # blocks > 50 (identical scope, no veto conflicts) never drop silently or blow up O(N^2).
        row_by_id: dict[str, dict[str, Any]] = {}
        exact_buckets: dict[tuple[tuple[str, ...], tuple[str, ...]], list[str]] = defaultdict(list)
        no_identity_sids: list[str] = []
        for row in rows:
            sid = str(row[primary_key])
            row_by_id[sid] = row
            id_sig = tuple(str(row.get(f"__ent_{f}") or "") for f in fuzzy_fields)
            if not any(id_sig):
                no_identity_sids.append(sid)
                continue
            scope_sig = tuple(
                str(row.get(sc) or "").strip().lower() for sc in scope_cols
            )
            exact_buckets[(scope_sig, id_sig)].append(sid)

        rep_members: dict[str, list[str]] = {}
        rep_rows: list[dict[str, Any]] = []
        for sid in no_identity_sids:
            rep_members[sid] = [sid]
            rep_rows.append(row_by_id[sid])

        def _completeness_key(sid: str) -> tuple[int, str]:
            r = row_by_id[sid]
            non_null = sum(
                1 for k, v in r.items() if not k.startswith("__") and v not in (None, "")
            )
            return (-non_null, sid)

        for bucket_sids in exact_buckets.values():
            if len(bucket_sids) == 1:
                only_sid = bucket_sids[0]
                rep_members[only_sid] = [only_sid]
                rep_rows.append(row_by_id[only_sid])
                continue
            # Partition any subgroup conflicting on ext/money/email/phone vetoes in linear passes.
            ordered_bucket = sorted(bucket_sids, key=_completeness_key)
            subgroups: list[list[str]] = []
            for sid in ordered_bucket:
                cur_row = row_by_id[sid]
                placed = False
                for sg in subgroups:
                    rep_row = row_by_id[sg[0]]
                    if _rows_conflict_on_cols(
                        rep_row,
                        cur_row,
                        ext_cols=ext_cols,
                        money_cols=money_cols,
                        scope_cols=scope_cols,
                    ):
                        continue
                    if any(
                        rep_row.get(f"__ent_{ec}")
                        and cur_row.get(f"__ent_{ec}")
                        and rep_row[f"__ent_{ec}"] != cur_row[f"__ent_{ec}"]
                        for ec in email_cols
                    ):
                        continue
                    if not (
                        email_cols
                        and rep_row.get(f"__ent_{email_cols[0]}")
                        and rep_row.get(f"__ent_{email_cols[0]}")
                        == cur_row.get(f"__ent_{email_cols[0]}")
                    ) and any(
                        rep_row.get(f"__ent_{pc}")
                        and cur_row.get(f"__ent_{pc}")
                        and rep_row[f"__ent_{pc}"] != cur_row[f"__ent_{pc}"]
                        for pc in phone_cols
                    ):
                        continue
                    sg.append(sid)
                    placed = True
                    break
                if not placed:
                    subgroups.append([sid])
            for sg in subgroups:
                lead = sg[0]
                rep_members[lead] = sg
                rep_rows.append(row_by_id[lead])

        # Compute IDF weights per text field over rows to down-weight generic words.
        idf_by_col: dict[str, dict[str, float]] = {}
        n_docs = len(rows)
        for col in sim_cols:
            idf_by_col[col] = {
                tok: math.log((1.0 + n_docs) / (1.0 + freq)) + 1.0
                for tok, freq in token_df[col].items()
            }

        # Build candidate pairs over distinct representatives from blocking keys + token index.
        cand_pairs: set[tuple[str, str]] = set()
        buckets: dict[str, list[str]] = defaultdict(list)
        max_bucket = max(50, int(0.45 * max(1, len(rep_rows))))
        for row in rep_rows:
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
            enriched_table = pa.Table.from_pylist(rep_rows)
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
        for r in rep_rows:
            graph.add_node(str(r[primary_key]))

        pair_scores: dict[tuple[str, str], tuple[str, float]] = {}
        for id_a, id_b, block_key, jw_score, jw_sorted_score, email_exact, phone_exact in raw_pairs:
            row_a = row_by_id[str(id_a)]
            row_b = row_by_id[str(id_b)]

            # Veto pairs with differing external keys, primary monetary values, or parent FKs.
            if _rows_conflict_on_cols(
                row_a,
                row_b,
                ext_cols=ext_cols,
                money_cols=money_cols,
                scope_cols=scope_cols,
            ):
                continue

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

        # Preserve deterministic ordering by expanding exact-collapsed groups into full components.
        rep_components = sorted(nx.connected_components(graph), key=lambda c: min(c))
        for rep_comp in rep_components:
            member_ids = sorted(
                sid for rep_sid in rep_comp for sid in rep_members.get(rep_sid, [rep_sid])
            )
            if len(member_ids) == 1:
                sid = member_ids[0]
                source_to_golden[sid] = sid
                golden_to_merged[sid] = [sid]
                surviving_rows.append(_strip_internal_match_cols(row_by_id[sid]))
                continue

            ordered = sorted(member_ids, key=_completeness_key)
            golden_id = ordered[0]
            cluster_id = f"{entity}:{golden_id}"
            golden_row = dict(row_by_id[golden_id])

            # Fill missing attributes on the Golden Record from absorbed duplicates.
            for donor_id in ordered[1:]:
                donor_row = row_by_id[donor_id]
                for key, val in donor_row.items():
                    if key.startswith("__") or key == primary_key:
                        continue
                    if golden_row.get(key) in (None, "") and val not in (None, ""):
                        golden_row[key] = val

            block_key = str(golden_row.get("__block_key") or "")
            has_fuzzy_edges = any(
                a in rep_comp and b in rep_comp for (a, b) in pair_scores
            )
            best_score = 1.0 if not has_fuzzy_edges else threshold
            for (a, b), (blk, sc) in pair_scores.items():
                if a in rep_comp and b in rep_comp:
                    if blk:
                        block_key = blk
                    best_score = max(best_score, sc)

            fuzzy_set_lower = {f.lower() for f in fuzzy_fields}
            has_non_audit_conflict = False
            for col in table.column_names:
                if (
                    col.startswith("__")
                    or col == primary_key
                    or col.lower() in fuzzy_set_lower
                    or _is_audit_col(col)
                ):
                    continue
                vals = [
                    row_by_id[sid].get(col)
                    for sid in ordered
                    if row_by_id[sid].get(col) not in (None, "")
                ]
                if len(vals) >= 2:
                    is_m = col in money_cols
                    base_v = vals[0]
                    if any(_values_conflict(base_v, ov, numeric_only=is_m) for ov in vals[1:]):
                        has_non_audit_conflict = True
                        break

            auto_selected = bool(round(best_score, 4) >= 0.95 and not has_non_audit_conflict)
            explicit_excl = bool(
                excluded_cluster_ids
                and (
                    cluster_id in excluded_cluster_ids
                    or golden_id in excluded_cluster_ids
                    or any(f"{entity}:{sid}" in excluded_cluster_ids for sid in member_ids)
                )
            )
            explicit_incl = bool(
                included_cluster_ids
                and (
                    cluster_id in included_cluster_ids
                    or golden_id in included_cluster_ids
                    or any(f"{entity}:{sid}" in included_cluster_ids for sid in member_ids)
                )
            )
            is_excluded = (
                True
                if explicit_excl
                else (False if explicit_incl else (not auto_selected))
            )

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
                    auto_selected=auto_selected,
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
