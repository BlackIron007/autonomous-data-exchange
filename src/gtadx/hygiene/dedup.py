"""DuckDB blocking-key fuzzy deduplication and Golden Record survivorship engine."""

from __future__ import annotations

import math
import re
from collections import Counter, defaultdict
from dataclasses import dataclass
from difflib import SequenceMatcher
from typing import TYPE_CHECKING, Any

import networkx as nx
import pyarrow as pa
from pydantic import BaseModel

if TYPE_CHECKING:
    import duckdb

from gtadx.engine.duckdb_config import open_duckdb
from gtadx.hygiene.normalize import (
    canonical_entity_match_key,
    canonical_match_key,
    normalize_numeric_currency,
)
from gtadx.schema.ir import EntitySchema

_DIGITS_TOKEN_RE = re.compile(r"\d+")
_AUDIT_COL_COMPACT = frozenset(
    {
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
    }
)
_NON_EXT_CODE_COLS = frozenset(
    {
        "countrycode",
        "zipcode",
        "postalcode",
        "currencycode",
        "areacode",
        "phonecode",
        "langcode",
        "languagecode",
        "statuscode",
    }
)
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
    parsed, ok = normalize_numeric_currency(val)
    if ok and isinstance(parsed, (int, float)) and math.isfinite(float(parsed)):
        return float(parsed)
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
    pk_cols_lower = {primary_key.lower()}
    schema_fk_cols: set[str] = set()
    schema_ext_cols: set[str] = set()
    if entity_schema is not None:
        if entity_schema.primary_key:
            pk_cols_lower.add(entity_schema.primary_key.lower())
        for fk in entity_schema.foreign_keys:
            if fk.source_field and not _is_audit_col(fk.source_field):
                schema_fk_cols.add(fk.source_field)
        if (
            entity_schema.external_id_field
            and entity_schema.external_id_field.lower() not in pk_cols_lower
        ):
            schema_ext_cols.add(entity_schema.external_id_field)
        for fld in entity_schema.fields:
            if fld.is_primary_key and not fld.is_external_id:
                pk_cols_lower.add(fld.name.lower())
            if fld.is_external_id:
                schema_ext_cols.add(fld.name)

    ext_cols: list[str] = []
    money_cols: list[str] = []
    scope_cols: list[str] = []
    explicit_scope = set(exact_scope_fields or []) | schema_fk_cols

    for col in column_names:
        if (
            col.startswith("__")
            or col.lower() in pk_cols_lower
            or col in fuzzy_set
            or _is_audit_col(col)
        ):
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
    return any(_values_conflict(row_a.get(c), row_b.get(c), numeric_only=True) for c in money_cols)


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


_SUBSIDIARY_GEO_TOKENS: frozenset[str] = frozenset(
    {
        "india",
        "usa",
        "us",
        "uk",
        "emea",
        "apac",
        "latam",
        "americas",
        "europe",
        "asia",
        "singapore",
        "australia",
        "canada",
        "germany",
        "france",
        "japan",
    }
)


def _idf_token_dice(tokens_a: list[str], tokens_b: list[str], idf: dict[str, float]) -> float:
    set_a = set(tokens_a)
    set_b = set(tokens_b)
    if not set_a and not set_b:
        return 1.0
    if not set_a or not set_b:
        return 0.0
    shared = set_a & set_b

    def _w(tok: str) -> float:
        base = idf.get(tok, 1.0)
        if tok not in shared and tok in _SUBSIDIARY_GEO_TOKENS and shared:
            return base * 0.35
        return base

    w_a = sum(_w(t) for t in set_a)
    w_b = sum(_w(t) for t in set_b)
    if w_a + w_b == 0:
        return 0.0
    w_shared = sum(idf.get(t, 1.0) for t in shared)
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
    display_label: str = ""
    reason: str
    auto_selected: bool = True
    excluded: bool = False
    before_records: list[dict[str, Any]] | None = None
    golden_record: dict[str, Any] | None = None
    total_records_in_cluster: int | None = None


def build_proposal_display_label(
    golden_row: dict[str, Any] | None,
    fuzzy_fields: list[str],
    fallback_id: str,
) -> str:
    """Build a human-readable label (e.g. 'Aarav Mehta' or 'Acme Corp') without blocking_key."""
    if not golden_row:
        return fallback_id
    non_empty: dict[str, str] = {}
    by_norm: dict[str, str] = {}
    for k, v in golden_row.items():
        if k.startswith("__") or v is None:
            continue
        txt = str(v).strip()
        if not txt:
            continue
        non_empty[k] = txt
        norm = re.sub(r"[^a-z0-9]+", "", k.lower())
        if norm and norm not in by_norm:
            by_norm[norm] = txt

    first_val = next(
        (
            by_norm[k]
            for k in ("firstname", "givenname", "first", "forename")
            if k in by_norm
        ),
        None,
    )
    last_val = next(
        (
            by_norm[k]
            for k in ("lastname", "surname", "familyname", "last")
            if k in by_norm
        ),
        None,
    )
    if first_val and last_val:
        return f"{first_val} {last_val}".strip()

    preferred_norms = (
        "name",
        "fullname",
        "accountname",
        "companyname",
        "company",
        "clientname",
        "customername",
        "organizationname",
        "organization",
        "orgname",
        "title",
        "subject",
        "deptname",
        "departmentname",
        "email",
        "emailaddress",
        "mail",
    )
    for norm_k in preferred_norms:
        if norm_k in by_norm:
            return by_norm[norm_k]

    for fld in fuzzy_fields:
        val = non_empty.get(fld)
        if val:
            return val

    for k, val in non_empty.items():
        norm = re.sub(r"[^a-z0-9]+", "", k.lower())
        if not norm.endswith(("id", "pk", "key", "uuid", "guid", "ref")):
            return val
    return fallback_id


@dataclass(slots=True)
class HygieneOutput:
    """Result of deterministic cleansing + Golden Record deduplication."""

    cleaned_table: pa.Table | None
    proposals: list[MergeProposal]
    source_to_golden: dict[str, str]
    golden_to_merged: dict[str, list[str]]
    input_row_count: int
    output_row_count: int
    staged_table: str | None = None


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
            raise ValueError(f"Blocking column {blocking_field!r} not found on entity {entity!r}")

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
            scope_sig = tuple(str(row.get(sc) or "").strip().lower() for sc in scope_cols)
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
                f"jaro_winkler_similarity(a.{_quote_ident(f'__ent_{f}')}, "
                f"b.{_quote_ident(f'__ent_{f}')})"
                for f in sim_cols
            ]
            jws_terms = [
                f"jaro_winkler_similarity(a.{_quote_ident(f'__entsort_{f}')}, "
                f"b.{_quote_ident(f'__entsort_{f}')})"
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
            if (
                not email_exact
                and not phone_exact
                and any(
                    _has_conflicting_distinctive_tokens(
                        row_tokens[col].get(str(id_a), []),
                        row_tokens[col].get(str(id_b), []),
                    )
                    for col in sim_cols
                )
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
            has_fuzzy_edges = any(a in rep_comp and b in rep_comp for (a, b) in pair_scores)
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
                True if explicit_excl else (False if explicit_incl else (not auto_selected))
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
                for sid in ordered[:5]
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
                    display_label=build_proposal_display_label(
                        clean_golden, fuzzy_fields, golden_id
                    ),
                    reason=(
                        f"Combined {len(member_ids)} similar records matching on "
                        f"{', '.join(fuzzy_fields)} into record {golden_id}"
                    ),
                    auto_selected=auto_selected,
                    excluded=is_excluded,
                    before_records=clean_before,
                    golden_record=clean_golden,
                    total_records_in_cluster=len(ordered),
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

    def deduplicate_duckdb(
        self,
        *,
        con: duckdb.DuckDBPyConnection,
        entity: str,
        source_table: str,
        dest_table: str,
        primary_key: str,
        fuzzy_fields: list[str],
        blocking_field: str | None = None,
        threshold: float = 0.88,
        excluded_cluster_ids: set[str] | None = None,
        included_cluster_ids: set[str] | None = None,
        exact_scope_fields: list[str] | None = None,
        entity_schema: EntitySchema | None = None,
        chunk_size: int = 10_000,
    ) -> HygieneOutput:
        """Stream out-of-core DuckDB deduplication keeping 100k-1M row payloads on disk."""
        src_q = _quote_ident(source_table)
        dst_q = _quote_ident(dest_table)
        info_rows = con.execute(f"PRAGMA table_info({src_q})").fetchall()
        all_cols = [str(r[1]) for r in info_rows]
        out_cols = [c for c in all_cols if not c.startswith(_INTERNAL_DEDUP_PREFIXES)]
        out_cols_sql = ", ".join(_quote_ident(c) for c in out_cols)

        cnt_rows = con.execute(f"SELECT COUNT(*) FROM {src_q}").fetchall()
        input_count = int(cnt_rows[0][0]) if cnt_rows else 0
        if input_count <= 1 or not fuzzy_fields:
            con.execute(f"CREATE OR REPLACE TABLE {dst_q} AS SELECT {out_cols_sql} FROM {src_q}")
            return HygieneOutput(
                cleaned_table=None,
                staged_table=dest_table,
                proposals=[],
                source_to_golden={},
                golden_to_merged={},
                input_row_count=input_count,
                output_row_count=input_count,
            )

        col_set = set(all_cols)
        missing = [f for f in fuzzy_fields if f not in col_set]
        if missing:
            raise ValueError(f"Fuzzy match columns not found on entity {entity!r}: {missing}")
        if blocking_field and blocking_field not in col_set:
            raise ValueError(f"Blocking column {blocking_field!r} not found on entity {entity!r}")

        ext_cols, money_cols, scope_cols = _detect_veto_and_scope_cols(
            all_cols,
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
        sim_cols = text_cols or fuzzy_fields
        primary_col = text_cols[0] if text_cols else fuzzy_fields[0]

        scan_cols = list(
            dict.fromkeys(
                [
                    primary_key,
                    *fuzzy_fields,
                    *([blocking_field] if blocking_field else []),
                    *scope_cols,
                ]
            )
        )
        non_internal_cols = [c for c in all_cols if not c.startswith("__")]
        nn_terms = [
            f"(CASE WHEN {_quote_ident(c)} IS NOT NULL AND "
            f"CAST({_quote_ident(c)} AS VARCHAR) <> '' THEN 1 ELSE 0 END)"
            for c in non_internal_cols
        ]
        nn_expr = f"({' + '.join(nn_terms)})" if nn_terms else "0"
        scan_sql = ", ".join(_quote_ident(c) for c in scan_cols)

        ent_cols = [f"__ent_{f}" for f in fuzzy_fields]
        entsort_cols = [f"__entsort_{f}" for f in sim_cols]
        dkeys_tbl = "_m7_dedup_keys"
        drep_tbl = "_m7_dedup_rep"
        dtok_tbl = "_m7_dedup_tok"
        cand_tbl = "_m7_dedup_cand"
        excl_tbl = "_m7_dedup_excl"
        need_tbl = "_m7_dedup_need"
        drop_tbl = "_m7_dedup_drop"
        repl_tbl = "_m7_dedup_repl"
        pk_q = _quote_ident(primary_key)

        try:
            # Step 1: Stream 10k compact key chunks to populate disk-backed _m7_dedup_keys
            key_schema_fields = [
                pa.field("__sid", pa.string()),
                pa.field("__nn", pa.int64()),
                pa.field("__scope_sig", pa.string()),
                pa.field("__id_sig", pa.string()),
                pa.field("__has_identity", pa.int8()),
                pa.field("__block_key", pa.string()),
                pa.field("__block_sorted", pa.string()),
                pa.field("__block_email", pa.string()),
                pa.field("__block_phone", pa.string()),
                *[pa.field(ec, pa.string()) for ec in ent_cols],
                *[pa.field(sc, pa.string()) for sc in entsort_cols],
            ]
            key_schema = pa.schema(key_schema_fields)
            empty_keys = pa.Table.from_pylist([], schema=key_schema)
            con.register("_m7_dk_init", empty_keys)
            con.execute(f"CREATE OR REPLACE TEMP TABLE {dkeys_tbl} AS SELECT * FROM _m7_dk_init")
            con.unregister("_m7_dk_init")

            token_df: dict[str, Counter[str]] = defaultdict(Counter)
            read_cur = con.cursor()
            rel = read_cur.sql(f'SELECT {scan_sql}, {nn_expr} AS "__nn" FROM {src_q}')
            reader = (
                rel.to_arrow_reader(batch_size=chunk_size)
                if hasattr(rel, "to_arrow_reader")
                else rel.fetch_record_batch(chunk_size)
            )
            try:
                for batch in reader:
                    b_dict = batch.to_pydict()
                    n_rows = batch.num_rows
                    if n_rows == 0:
                        continue
                    sids = [str(v) for v in b_dict[primary_key]]
                    nns = [int(v or 0) for v in b_dict["__nn"]]

                    ent_lists: dict[str, list[str]] = {}
                    entsort_lists: dict[str, list[str]] = {}
                    for f in fuzzy_fields:
                        col_vals = b_dict[f]
                        ec_list: list[str] = []
                        for rv in col_vals:
                            raw_s = str(rv) if rv is not None else ""
                            ec_val = canonical_entity_match_key(raw_s, f)
                            ec_list.append(ec_val)
                            if f in sim_cols:
                                for tok in {t for t in ec_val.split() if t}:
                                    token_df[f][tok] += 1
                        ent_lists[f"__ent_{f}"] = ec_list
                        if f in sim_cols:
                            entsort_lists[f"__entsort_{f}"] = [
                                _sorted_tokens_str(ev) for ev in ec_list
                            ]

                    blk_override_list: list[str] | None = None
                    if blocking_field:
                        if f"__ent_{blocking_field}" in ent_lists:
                            blk_override_list = ent_lists[f"__ent_{blocking_field}"]
                        else:
                            blk_override_list = [
                                canonical_entity_match_key(
                                    str(rv) if rv is not None else "", blocking_field
                                )
                                for rv in b_dict[blocking_field]
                            ]

                    scope_cols_vals = [
                        [str(v or "").strip().lower() for v in b_dict[sc]] for sc in scope_cols
                    ]
                    scope_sigs = (
                        ["\x1f".join(vals[i] for vals in scope_cols_vals) for i in range(n_rows)]
                        if scope_cols
                        else [""] * n_rows
                    )
                    id_sigs: list[str] = []
                    has_ids: list[int] = []
                    block_keys: list[str] = []
                    block_sorteds: list[str] = []
                    block_emails: list[str] = []
                    block_phones: list[str] = []

                    prim_ent_list = ent_lists[f"__ent_{primary_col}"]
                    prim_sort_list = entsort_lists[f"__entsort_{primary_col}"]
                    prim_em_list = ent_lists[f"__ent_{email_cols[0]}"] if email_cols else None
                    prim_ph_list = ent_lists[f"__ent_{phone_cols[0]}"] if phone_cols else None

                    for i in range(n_rows):
                        parts = [ent_lists[f"__ent_{f}"][i] for f in fuzzy_fields]
                        id_sigs.append("\x1f".join(parts))
                        has_ids.append(1 if any(parts) else 0)
                        ptxt = prim_ent_list[i]
                        blk_k = blk_override_list[i] if blk_override_list is not None else ""
                        block_keys.append(blk_k or ptxt[:3])
                        block_sorteds.append(prim_sort_list[i][:3])
                        block_emails.append(prim_em_list[i] if prim_em_list is not None else "")
                        block_phones.append(prim_ph_list[i] if prim_ph_list is not None else "")

                    chunk_arrays: dict[str, pa.Array] = {
                        "__sid": pa.array(sids, type=pa.string()),
                        "__nn": pa.array(nns, type=pa.int64()),
                        "__scope_sig": pa.array(scope_sigs, type=pa.string()),
                        "__id_sig": pa.array(id_sigs, type=pa.string()),
                        "__has_identity": pa.array(has_ids, type=pa.int8()),
                        "__block_key": pa.array(block_keys, type=pa.string()),
                        "__block_sorted": pa.array(block_sorteds, type=pa.string()),
                        "__block_email": pa.array(block_emails, type=pa.string()),
                        "__block_phone": pa.array(block_phones, type=pa.string()),
                    }
                    for ec, vals in ent_lists.items():
                        chunk_arrays[ec] = pa.array(vals, type=pa.string())
                    for sc, vals in entsort_lists.items():
                        chunk_arrays[sc] = pa.array(vals, type=pa.string())
                    chunk_tbl = pa.table(chunk_arrays, schema=key_schema)
                    con.register("_m7_dk_chunk", chunk_tbl)
                    con.execute(f"INSERT INTO {dkeys_tbl} SELECT * FROM _m7_dk_chunk")
                    con.unregister("_m7_dk_chunk")
            finally:
                read_cur.close()

            # Step 2: Resolve exact-duplicate buckets first via SQL bucket identification
            exact_dup_sids_rows = con.execute(
                f"""
                SELECT k.__sid, k.__scope_sig, k.__id_sig, k.__nn
                FROM {dkeys_tbl} k
                JOIN (
                    SELECT __scope_sig, __id_sig
                    FROM {dkeys_tbl}
                    WHERE __has_identity = 1
                    GROUP BY __scope_sig, __id_sig
                    HAVING COUNT(*) > 1
                ) d ON k.__scope_sig = d.__scope_sig AND k.__id_sig = d.__id_sig
                """
            ).fetchall()

            exact_dup_sid_to_nn: dict[str, int] = {
                str(r[0]): int(r[3]) for r in exact_dup_sids_rows
            }
            exact_buckets_by_key: dict[tuple[str, str], list[str]] = defaultdict(list)
            for r_sid, r_sc, r_id, _nn in exact_dup_sids_rows:
                exact_buckets_by_key[(str(r_sc), str(r_id))].append(str(r_sid))

            row_by_id: dict[str, dict[str, Any]] = {}
            rep_members: dict[str, list[str]] = {}
            absorbed_in_exact: list[str] = []

            if exact_dup_sid_to_nn:
                need_exact_tbl = pa.table(
                    {"__sid": pa.array(list(exact_dup_sid_to_nn.keys()), type=pa.string())}
                )
                con.register("_m7_need_ex", need_exact_tbl)
                ent_select = ", ".join(_quote_ident(ec) for ec in ent_cols)
                ex_full_tbl = con.sql(
                    f"SELECT s.*, k.__nn, k.__block_key, {ent_select} "
                    f"FROM {src_q} s "
                    f"JOIN _m7_need_ex n ON CAST(s.{pk_q} AS VARCHAR) = n.__sid "
                    f"JOIN {dkeys_tbl} k ON k.__sid = n.__sid"
                ).to_arrow_table()
                con.unregister("_m7_need_ex")
                # Fetch normalized __ent_ columns via dkeys join nicely
                for row in ex_full_tbl.to_pylist():
                    row_by_id[str(row[primary_key])] = row

                for bucket_sids in exact_buckets_by_key.values():
                    ordered_bucket = sorted(
                        bucket_sids,
                        key=lambda s: (-exact_dup_sid_to_nn[s], s),
                    )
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
                        absorbed_in_exact.extend(sg[1:])

            excl_tbl_pa = pa.table({"__sid": pa.array(absorbed_in_exact, type=pa.string())})
            con.register(excl_tbl, excl_tbl_pa)
            con.execute(
                f"""
                CREATE OR REPLACE TEMP TABLE {drep_tbl} AS
                SELECT k.*
                FROM {dkeys_tbl} k
                LEFT JOIN {excl_tbl} x ON k.__sid = x.__sid
                WHERE k.__has_identity = 1 AND x.__sid IS NULL
                """
            )
            con.unregister(excl_tbl)

            rep_count_rows = con.execute(f"SELECT COUNT(*) FROM {drep_tbl}").fetchall()
            rep_count = int(rep_count_rows[0][0]) if rep_count_rows else 0
            max_bucket = min(200, max(50, int(0.45 * max(1, rep_count))))

            # Step 3: Fuzzy candidate blocking + DuckDB JW pre-filter completely on disk
            tok_unions = [
                f"SELECT {idx} AS col_idx, t.tok AS tok, r.__sid AS __sid "
                f"FROM {drep_tbl} r, UNNEST("
                f"string_split(r.{_quote_ident(f'__ent_{col}')}, ' ')) AS t(tok) "
                f"WHERE length(t.tok) >= 2"
                for idx, col in enumerate(sim_cols)
            ]
            con.execute(f"CREATE OR REPLACE TEMP TABLE {dtok_tbl} AS {' UNION '.join(tok_unions)}")

            jw_terms = [
                f"jaro_winkler_similarity(a.{_quote_ident(f'__ent_{f}')}, "
                f"b.{_quote_ident(f'__ent_{f}')})"
                for f in sim_cols
            ]
            jws_terms = [
                f"jaro_winkler_similarity(a.{_quote_ident(f'__entsort_{f}')}, "
                f"b.{_quote_ident(f'__entsort_{f}')})"
                for f in sim_cols
            ]
            avg_jw_expr = f"({' + '.join(jw_terms)}) / {float(len(jw_terms))}"
            avg_jws_expr = f"({' + '.join(jws_terms)}) / {float(len(jws_terms))}"
            min_jw = max(0.45, 2.0 * threshold - 1.05)

            raw_pairs = con.execute(
                f"""
                WITH cand_union AS (
                    SELECT a.__sid AS id_a, b.__sid AS id_b
                    FROM {drep_tbl} a
                    JOIN {drep_tbl} b ON a.__block_key = b.__block_key AND a.__sid < b.__sid
                    JOIN (
                        SELECT __block_key FROM {drep_tbl}
                        WHERE __block_key <> ''
                        GROUP BY __block_key
                        HAVING COUNT(*) BETWEEN 2 AND {max_bucket}
                    ) k ON a.__block_key = k.__block_key
                    UNION
                    SELECT a.__sid AS id_a, b.__sid AS id_b
                    FROM {drep_tbl} a
                    JOIN {drep_tbl} b ON a.__block_sorted = b.__block_sorted AND a.__sid < b.__sid
                    JOIN (
                        SELECT __block_sorted FROM {drep_tbl}
                        WHERE __block_sorted <> ''
                        GROUP BY __block_sorted
                        HAVING COUNT(*) BETWEEN 2 AND {max_bucket}
                    ) k ON a.__block_sorted = k.__block_sorted
                    UNION
                    SELECT a.__sid AS id_a, b.__sid AS id_b
                    FROM {drep_tbl} a
                    JOIN {drep_tbl} b ON a.__block_email = b.__block_email AND a.__sid < b.__sid
                    JOIN (
                        SELECT __block_email FROM {drep_tbl}
                        WHERE __block_email <> ''
                        GROUP BY __block_email
                        HAVING COUNT(*) BETWEEN 2 AND {max_bucket}
                    ) k ON a.__block_email = k.__block_email
                    UNION
                    SELECT a.__sid AS id_a, b.__sid AS id_b
                    FROM {drep_tbl} a
                    JOIN {drep_tbl} b ON a.__block_phone = b.__block_phone AND a.__sid < b.__sid
                    JOIN (
                        SELECT __block_phone FROM {drep_tbl}
                        WHERE __block_phone <> ''
                        GROUP BY __block_phone
                        HAVING COUNT(*) BETWEEN 2 AND {max_bucket}
                    ) k ON a.__block_phone = k.__block_phone
                    UNION
                    SELECT a.__sid AS id_a, b.__sid AS id_b
                    FROM {dtok_tbl} a
                    JOIN {dtok_tbl} b ON a.col_idx = b.col_idx
                        AND a.tok = b.tok AND a.__sid < b.__sid
                    JOIN (
                        SELECT col_idx, tok FROM {dtok_tbl}
                        GROUP BY col_idx, tok
                        HAVING COUNT(*) BETWEEN 2 AND {max_bucket}
                    ) tk ON a.col_idx = tk.col_idx AND a.tok = tk.tok
                ),
                scored AS (
                    SELECT
                        c.id_a,
                        c.id_b,
                        COALESCE(
                            NULLIF(a.__block_email, ''),
                            NULLIF(a.__block_phone, ''),
                            a.__block_key
                        ) AS block_key,
                        {avg_jw_expr} AS jw_score,
                        {avg_jws_expr} AS jw_sorted_score,
                        CASE
                            WHEN a.__block_email <> '' AND a.__block_email = b.__block_email
                            THEN 1 ELSE 0
                        END AS email_exact,
                        CASE
                            WHEN a.__block_phone <> '' AND a.__block_phone = b.__block_phone
                            THEN 1 ELSE 0
                        END AS phone_exact
                    FROM cand_union c
                    JOIN {drep_tbl} a ON a.__sid = c.id_a
                    JOIN {drep_tbl} b ON b.__sid = c.id_b
                )
                SELECT id_a, id_b, block_key, jw_score, jw_sorted_score, email_exact, phone_exact
                FROM scored
                WHERE GREATEST(jw_score, jw_sorted_score) >= {min_jw}
                   OR email_exact = 1
                   OR phone_exact = 1
                """
            ).fetchall()

            # Step 4: Fetch ONLY full rows for surviving fuzzy candidate IDs
            fuzzy_cand_sids = {str(r[0]) for r in raw_pairs} | {str(r[1]) for r in raw_pairs}
            missing_sids = sorted(sid for sid in fuzzy_cand_sids if sid not in row_by_id)
            nn_by_sid: dict[str, int] = dict(exact_dup_sid_to_nn)
            if missing_sids:
                need_pa = pa.table({"__sid": pa.array(missing_sids, type=pa.string())})
                con.register(need_tbl, need_pa)
                ent_select = ", ".join(_quote_ident(ec) for ec in ent_cols)
                cand_full_tbl = con.sql(
                    f"SELECT s.*, k.__nn, k.__block_key, {ent_select} "
                    f"FROM {src_q} s "
                    f"JOIN {need_tbl} n ON CAST(s.{pk_q} AS VARCHAR) = n.__sid "
                    f"JOIN {dkeys_tbl} k ON k.__sid = n.__sid"
                ).to_arrow_table()
                con.unregister(need_tbl)
                for row in cand_full_tbl.to_pylist():
                    sid_val = str(row[primary_key])
                    nn_by_sid[sid_val] = int(row.pop("__nn", 0) or 0)
                    row_by_id[sid_val] = row
            for sid_val, row in row_by_id.items():
                if "__nn" in row:
                    nn_by_sid[sid_val] = int(row.pop("__nn", 0) or 0)

            # Build IDF + candidate tokens ONLY over needed rows
            idf_by_col: dict[str, dict[str, float]] = {
                col: {
                    tok: math.log((1.0 + input_count) / (1.0 + freq)) + 1.0
                    for tok, freq in token_df[col].items()
                }
                for col in sim_cols
            }
            cand_tokens: dict[str, dict[str, list[str]]] = defaultdict(dict)
            for sid_val, row in row_by_id.items():
                for col in sim_cols:
                    cand_tokens[col][sid_val] = [
                        t for t in str(row.get(f"__ent_{col}") or "").split() if t
                    ]

            graph = nx.Graph()
            for sid_val in set(rep_members.keys()) | fuzzy_cand_sids:
                if sid_val in row_by_id:
                    graph.add_node(sid_val)
            pair_scores: dict[tuple[str, str], tuple[str, float]] = {}

            for (
                id_a,
                id_b,
                block_key,
                jw_score,
                jw_sorted_score,
                email_exact,
                phone_exact,
            ) in raw_pairs:
                sa, sb = str(id_a), str(id_b)
                row_a, row_b = row_by_id[sa], row_by_id[sb]
                if _rows_conflict_on_cols(
                    row_a, row_b, ext_cols=ext_cols, money_cols=money_cols, scope_cols=scope_cols
                ):
                    continue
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
                if not email_exact and any(
                    _DIGITS_TOKEN_RE.findall(str(row_a.get(f"__ent_{tc}") or ""))
                    != _DIGITS_TOKEN_RE.findall(str(row_b.get(f"__ent_{tc}") or ""))
                    for tc in sim_cols
                ):
                    continue

                dice_vals = [
                    _idf_token_dice(
                        cand_tokens[col].get(sa, []),
                        cand_tokens[col].get(sb, []),
                        idf_by_col[col],
                    )
                    for col in sim_cols
                ]
                avg_dice = sum(dice_vals) / len(dice_vals) if dice_vals else 0.0
                best_jw = max(float(jw_score or 0.0), float(jw_sorted_score or 0.0))
                score = 0.50 * avg_dice + 0.50 * best_jw

                if (
                    not email_exact
                    and not phone_exact
                    and any(
                        _has_conflicting_distinctive_tokens(
                            cand_tokens[col].get(sa, []),
                            cand_tokens[col].get(sb, []),
                        )
                        for col in sim_cols
                    )
                ):
                    score = min(score * 0.72, threshold - 0.12)
                if email_exact and score >= 0.72:
                    score = max(score, 0.94)
                elif phone_exact and score >= 0.80:
                    score = max(score, 0.92)
                if score >= threshold:
                    graph.add_edge(sa, sb)
                    pair_scores[(sa, sb)] = (str(block_key or ""), score)

            # Step 5: Resolve multi-record clusters & materialize clean table via DuckDB SQL
            proposals: list[MergeProposal] = []
            source_to_golden: dict[str, str] = {}
            golden_to_merged: dict[str, list[str]] = {}
            drop_sids: list[str] = []
            golden_repl_rows: list[dict[str, Any]] = []
            fuzzy_set_lower = {f.lower() for f in fuzzy_fields}

            rep_components = sorted(nx.connected_components(graph), key=lambda c: min(c))
            for rep_comp in rep_components:
                member_ids = sorted(
                    sid for rep_sid in rep_comp for sid in rep_members.get(rep_sid, [rep_sid])
                )
                if len(member_ids) <= 1:
                    continue

                ordered = sorted(
                    member_ids,
                    key=lambda s: (-nn_by_sid.get(s, 0), s),
                )
                golden_id = ordered[0]
                cluster_id = f"{entity}:{golden_id}"
                golden_row = dict(row_by_id[golden_id])

                donor_filled = False
                for donor_id in ordered[1:]:
                    donor_row = row_by_id[donor_id]
                    for key, val in donor_row.items():
                        if key.startswith("__") or key == primary_key:
                            continue
                        if golden_row.get(key) in (None, "") and val not in (None, ""):
                            golden_row[key] = val
                            donor_filled = True

                block_key = str(golden_row.get("__block_key") or "")
                has_fuzzy_edges = any(a in rep_comp and b in rep_comp for (a, b) in pair_scores)
                best_score = 1.0 if not has_fuzzy_edges else threshold
                for (a, b), (blk, sc) in pair_scores.items():
                    if a in rep_comp and b in rep_comp:
                        if blk:
                            block_key = blk
                        best_score = max(best_score, sc)
                if not block_key:
                    p_val = str(golden_row.get(f"__ent_{primary_col}") or "")
                    block_key = p_val[:3]

                has_non_audit_conflict = False
                for col in all_cols:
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
                    True if explicit_excl else (False if explicit_incl else (not auto_selected))
                )

                if not is_excluded:
                    for sid in member_ids:
                        source_to_golden[sid] = golden_id
                    golden_to_merged[golden_id] = member_ids
                    drop_sids.extend(sid for sid in member_ids if sid != golden_id)
                    if donor_filled:
                        drop_sids.append(golden_id)
                        golden_repl_rows.append({c: golden_row.get(c) for c in out_cols})

                clean_before = [
                    dict(
                        _strip_internal_match_cols(
                            row_by_id[sid],
                            drop_synthetic_pk=(primary_key == "__row_id"),
                        )
                    )
                    for sid in ordered[:5]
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
                        display_label=build_proposal_display_label(
                            clean_golden, fuzzy_fields, golden_id
                        ),
                        reason=(
                            f"Combined {len(member_ids)} similar records matching on "
                            f"{', '.join(fuzzy_fields)} into record {golden_id}"
                        ),
                        auto_selected=auto_selected,
                        excluded=is_excluded,
                        before_records=clean_before,
                        golden_record=clean_golden,
                        total_records_in_cluster=len(ordered),
                    )
                )

            if drop_sids:
                drop_pa = pa.table({"__sid": pa.array(list(set(drop_sids)), type=pa.string())})
                con.register(drop_tbl, drop_pa)
                con.execute(
                    f"CREATE OR REPLACE TABLE {dst_q} AS "
                    f"SELECT {', '.join('s.' + _quote_ident(c) for c in out_cols)} "
                    f"FROM {src_q} s "
                    f"LEFT JOIN {drop_tbl} d ON CAST(s.{pk_q} AS VARCHAR) = d.__sid "
                    f"WHERE d.__sid IS NULL"
                )
                con.unregister(drop_tbl)
                if golden_repl_rows:
                    dst_schema = (
                        con.sql(f"SELECT {out_cols_sql} FROM {dst_q} LIMIT 0")
                        .to_arrow_table()
                        .schema
                    )
                    repl_pa = pa.Table.from_pylist(golden_repl_rows, schema=dst_schema)
                    con.register(repl_tbl, repl_pa)
                    con.execute(
                        f"INSERT INTO {dst_q} ({out_cols_sql}) "
                        f"SELECT {out_cols_sql} FROM {repl_tbl}"
                    )
                    con.unregister(repl_tbl)
            else:
                con.execute(
                    f"CREATE OR REPLACE TABLE {dst_q} AS SELECT {out_cols_sql} FROM {src_q}"
                )

            out_cnt_rows = con.execute(f"SELECT COUNT(*) FROM {dst_q}").fetchall()
            out_count = int(out_cnt_rows[0][0]) if out_cnt_rows else 0
            return HygieneOutput(
                cleaned_table=None,
                staged_table=dest_table,
                proposals=proposals,
                source_to_golden=source_to_golden,
                golden_to_merged=golden_to_merged,
                input_row_count=input_count,
                output_row_count=out_count,
            )
        finally:
            for tbl in (dkeys_tbl, drep_tbl, dtok_tbl, cand_tbl):
                con.execute(f"DROP TABLE IF EXISTS {tbl}")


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
