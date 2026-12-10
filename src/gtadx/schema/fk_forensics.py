"""DuckDB-powered Hidden Relationship Forensics for discovering implicit Foreign Keys."""

from __future__ import annotations

import re

import duckdb
import pyarrow as pa
from pydantic import BaseModel, Field

from gtadx.engine.duckdb_config import open_duckdb
from gtadx.schema.ir import EntitySchema, FieldSchema, FieldType, SchemaCatalog

_ID_TYPES = {FieldType.STRING, FieldType.INT64}
_ID_SUFFIX_RE = re.compile(r"(?:^id$|(?:^|[\s_\-])(?:id|pk|key|code|ref|fk)$)", re.IGNORECASE)


def _tokenize(name: str) -> set[str]:
    spaced = re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", name).lower()
    return {tok for tok in re.split(r"[^a-z0-9]+", spaced) if tok}


class ProposedForeignKeyEdge(BaseModel):
    """Candidate FK relationship discovered via DuckDB distinct-value set inclusion."""

    source_entity: str
    source_col: str
    target_entity: str
    target_col: str
    overlap_ratio: float = Field(ge=0.0, le=1.0)
    confidence: float = Field(ge=0.0, le=1.0)
    source_distinct_count: int
    target_distinct_count: int
    rationale: str


def _quote(ident: str) -> str:
    return '"' + ident.replace('"', '""') + '"'


class RelationshipForensicsAnalyzer:
    """Discovers missing cross-entity and self-referential FK relationships via DuckDB."""

    def __init__(
        self,
        *,
        min_overlap: float = 0.90,
        min_distinct: int = 3,
        max_avg_words: float = 4.0,
        max_avg_len: float = 64.0,
    ) -> None:
        self.min_overlap = min_overlap
        self.min_distinct = min_distinct
        self.max_avg_words = max_avg_words
        self.max_avg_len = max_avg_len

    def _is_candidate_target(
        self,
        con: duckdb.DuckDBPyConnection,
        table_alias: str,
        entity: EntitySchema,
        fld: FieldSchema,
    ) -> int | None:
        """Return distinct non-null/blank count if column is a unique FK target, else None."""
        if fld.name.startswith("__") or fld.field_type not in _ID_TYPES:
            return None
        col_q = _quote(fld.name)
        rows = con.sql(
            f"""
            SELECT
                COUNT(*) AS total_cnt,
                COUNT(DISTINCT val) AS distinct_cnt,
                COALESCE(AVG(LENGTH(val)), 0.0) AS avg_len,
                COALESCE(AVG(ARRAY_LENGTH(STRING_SPLIT(val, ' '))), 0.0) AS avg_words
            FROM (
                SELECT TRIM(CAST({col_q} AS VARCHAR)) AS val
                FROM {_quote(table_alias)}
                WHERE {col_q} IS NOT NULL AND TRIM(CAST({col_q} AS VARCHAR)) <> ''
            ) t
            """
        ).fetchall()
        if not rows:
            return None
        row = rows[0]
        total_cnt, distinct_cnt = int(row[0]), int(row[1])
        avg_len, avg_words = float(row[2]), float(row[3])
        if distinct_cnt < self.min_distinct or total_cnt != distinct_cnt:
            return None
        if avg_len > self.max_avg_len or avg_words > self.max_avg_words:
            return None
        # Strongly prefer explicit keys or ID/code/key-suffixed unique columns as FK targets
        if not (
            fld.is_primary_key
            or fld.is_natural_key
            or fld.is_external_id
            or _ID_SUFFIX_RE.search(fld.name)
        ):
            return None
        return distinct_cnt

    def analyze(
        self,
        *,
        catalog: SchemaCatalog,
        tables_by_entity: dict[str, pa.Table],
    ) -> list[ProposedForeignKeyEdge]:
        """Scan sample tables cleanly via DuckDB to detect hidden FK edges (overlap >= 0.90)."""
        existing_edges = {
            (fk.source_entity, fk.source_field, fk.target_entity, fk.target_field)
            for fk in catalog.all_edges()
        }

        con = open_duckdb(":memory:")
        proposals: list[ProposedForeignKeyEdge] = []
        try:
            aliases: dict[str, str] = {}
            for idx, (ent_name, tbl) in enumerate(tables_by_entity.items()):
                if ent_name not in catalog.entities or tbl.num_rows == 0:
                    continue
                alias = f"ent_{idx}"
                con.register(alias, tbl)
                aliases[ent_name] = alias

            target_candidates: list[tuple[str, EntitySchema, FieldSchema, int]] = []
            for ent_name, alias in aliases.items():
                ent = catalog.entities[ent_name]
                for fld in ent.fields:
                    if fld.name not in tables_by_entity[ent_name].column_names:
                        continue
                    t_distinct = self._is_candidate_target(con, alias, ent, fld)
                    if t_distinct is not None:
                        target_candidates.append((ent_name, ent, fld, t_distinct))

            for src_name, src_alias in aliases.items():
                src_ent = catalog.entities[src_name]
                src_tbl = tables_by_entity[src_name]
                for sf in src_ent.fields:
                    if (
                        sf.name.startswith("__")
                        or sf.field_type not in _ID_TYPES
                        or sf.name not in src_tbl.column_names
                    ):
                        continue
                    sf_q = _quote(sf.name)
                    s_rows = con.sql(
                        f"""
                        SELECT
                            COUNT(DISTINCT val) AS distinct_cnt,
                            COALESCE(AVG(LENGTH(val)), 0.0) AS avg_len,
                            COALESCE(AVG(ARRAY_LENGTH(STRING_SPLIT(val, ' '))), 0.0) AS avg_words
                        FROM (
                            SELECT TRIM(CAST({sf_q} AS VARCHAR)) AS val
                            FROM {_quote(src_alias)}
                            WHERE {sf_q} IS NOT NULL AND TRIM(CAST({sf_q} AS VARCHAR)) <> ''
                        ) s
                        """
                    ).fetchall()
                    if not s_rows:
                        continue
                    s_stats = s_rows[0]
                    s_distinct = int(s_stats[0])
                    s_avg_len = float(s_stats[1])
                    s_avg_words = float(s_stats[2])
                    if (
                        s_distinct < self.min_distinct
                        or s_avg_len > self.max_avg_len
                        or s_avg_words > self.max_avg_words
                    ):
                        continue

                    src_tokens = _tokenize(sf.name)
                    has_id_suffix = bool(_ID_SUFFIX_RE.search(sf.name))

                    for tgt_name, _tgt_ent, tf, t_distinct in target_candidates:
                        if sf.field_type != tf.field_type:
                            continue
                        if src_name == tgt_name and sf.name == tf.name:
                            continue
                        if sf.is_primary_key and src_name == tgt_name:
                            continue
                        if (src_name, sf.name, tgt_name, tf.name) in existing_edges:
                            continue

                        tgt_tokens = _tokenize(tgt_name) | _tokenize(tf.name)
                        name_overlap = bool(src_tokens & tgt_tokens)

                        # Suppress low-cardinality enum/status false positives
                        if (
                            s_distinct < 5
                            and t_distinct < 5
                            and not (name_overlap or has_id_suffix)
                        ):
                            continue

                        tgt_alias = aliases[tgt_name]
                        tf_q = _quote(tf.name)
                        ov_rows = con.sql(
                            f"""
                            WITH src_vals AS (
                                SELECT DISTINCT TRIM(CAST({sf_q} AS VARCHAR)) AS v
                                FROM {_quote(src_alias)}
                                WHERE {sf_q} IS NOT NULL AND TRIM(CAST({sf_q} AS VARCHAR)) <> ''
                            ),
                            tgt_vals AS (
                                SELECT DISTINCT TRIM(CAST({tf_q} AS VARCHAR)) AS v
                                FROM {_quote(tgt_alias)}
                                WHERE {tf_q} IS NOT NULL AND TRIM(CAST({tf_q} AS VARCHAR)) <> ''
                            )
                            SELECT
                                COUNT(*) FILTER (WHERE v IN (SELECT v FROM tgt_vals)) * 1.0
                                / NULLIF(COUNT(*), 0)
                            FROM src_vals
                            """
                        ).fetchall()
                        ov_row = ov_rows[0] if ov_rows else None
                        ratio = float(ov_row[0]) if ov_row and ov_row[0] is not None else 0.0
                        if ratio < self.min_overlap:
                            continue

                        bonus = 0.07 if name_overlap else 0.0
                        card_factor = min(0.05, s_distinct / 200.0)
                        conf = round(min(0.99, ratio * 0.87 + bonus + card_factor), 3)
                        proposals.append(
                            ProposedForeignKeyEdge(
                                source_entity=src_name,
                                source_col=sf.name,
                                target_entity=tgt_name,
                                target_col=tf.name,
                                overlap_ratio=round(ratio, 4),
                                confidence=conf,
                                source_distinct_count=s_distinct,
                                target_distinct_count=t_distinct,
                                rationale=(
                                    f"{round(ratio * 100, 1)}% non-null value inclusion across "
                                    f"{s_distinct} distinct source values -> {tgt_name}.{tf.name}"
                                ),
                            )
                        )
        finally:
            con.close()

        proposals.sort(key=lambda p: (p.confidence, p.overlap_ratio), reverse=True)
        return proposals
