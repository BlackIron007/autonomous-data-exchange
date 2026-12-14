"""Post-Migration Parity Reconciler verifying counts, aggregate sums, and FK integrity."""

from __future__ import annotations

import shutil
import tempfile
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pyarrow as pa
from pydantic import BaseModel, Field

from gtadx.config import RuntimeSettings
from gtadx.connectors.base import ProtocolConnector
from gtadx.engine.duckdb_config import open_duckdb
from gtadx.hitl.ledger import HITLLedger
from gtadx.schema.ir import MappingSpec, SchemaCatalog


class EntityReconciliation(BaseModel):
    """Source-vs-target reconciliation summary for one mapped entity."""

    source_entity: str
    target_entity: str
    source_total_rows: int
    excluded_by_rule_count: int = 0
    merged_duplicates_count: int
    quarantined_or_blocked_count: int
    expected_target_rows: int
    actual_target_rows: int
    source_numeric_sums: dict[str, float] = Field(default_factory=dict)
    target_numeric_sums: dict[str, float] = Field(default_factory=dict)
    orphaned_fk_count: int = 0
    passed: bool
    notes: list[str] = Field(default_factory=list)


class ReconciliationReport(BaseModel):
    """Full post-migration parity report persisted in the SQLite audit ledger."""

    run_id: str
    passed: bool
    entities: list[EntityReconciliation]
    created_at_utc: str


async def _collect_table(connector: ProtocolConnector, entity: str) -> pa.Table | None:
    tables: list[pa.Table] = []
    async for batch in connector.read_batches(entity, batch_size=5000):
        if batch.num_rows > 0:
            tables.append(batch)
    if not tables:
        return None
    return pa.concat_tables(tables)


async def _stream_target_to_duckdb(
    con: Any,
    connector: ProtocolConnector,
    entity: str,
    duck_table: str,
) -> tuple[int, list[str]]:
    """Stream target batches directly into a disk-backed DuckDB table without RAM buffering."""
    total_rows = 0
    col_names: list[str] = []
    created = False
    tbl_q = f'"{duck_table.replace(chr(34), chr(34) * 2)}"'
    async for batch in connector.read_batches(entity, batch_size=10_000):
        if batch.num_rows == 0:
            continue
        if not col_names:
            col_names = list(batch.column_names)
        con.register("_m7_rec_chunk", batch)
        try:
            if not created:
                con.execute(f"CREATE OR REPLACE TABLE {tbl_q} AS SELECT * FROM _m7_rec_chunk")
                created = True
            else:
                con.execute(f"INSERT INTO {tbl_q} SELECT * FROM _m7_rec_chunk")
        finally:
            con.unregister("_m7_rec_chunk")
        total_rows += batch.num_rows
    return total_rows, col_names


class ParityReconciler:
    """Runs DuckDB parity checks (row counts, sums, zero orphaned FKs) before COMPLETED."""

    async def reconcile(
        self,
        *,
        run_id: str,
        mapping: MappingSpec,
        target_catalog: SchemaCatalog,
        target_connector: ProtocolConnector,
        expected_source_tables: dict[str, pa.Table],
        raw_source_counts: dict[str, int],
        merged_duplicate_counts: dict[str, int],
        quarantined_or_blocked_counts: dict[str, int],
        excluded_by_rule_counts: dict[str, int] | None = None,
        expected_numeric_sums: dict[str, dict[str, float]] | None = None,
        ledger: HITLLedger,
    ) -> ReconciliationReport:
        """Verify parity via streaming disk-backed DuckDB without full-table RAM concatenation."""
        cfg = RuntimeSettings.from_env()
        cfg.temp_dir.mkdir(parents=True, exist_ok=True)
        rec_dir = Path(tempfile.mkdtemp(prefix="gtadx_reconcile_", dir=cfg.temp_dir))
        rec_db = rec_dir / "reconcile.duckdb"
        con = open_duckdb(rec_db, settings=cfg)
        entity_reports: list[EntityReconciliation] = []
        all_passed = True

        tgt_table_map: dict[str, str] = {}
        tgt_row_counts: dict[str, int] = {}
        tgt_col_map: dict[str, list[str]] = {}

        try:
            for idx, entity_map in enumerate(mapping.entities):
                tgt_name = entity_map.target_entity
                if tgt_name in tgt_table_map:
                    continue
                duck_name = f"tgt_{idx}"
                cnt, cols = await _stream_target_to_duckdb(
                    con, target_connector, tgt_name, duck_name
                )
                tgt_table_map[tgt_name] = duck_name
                tgt_row_counts[tgt_name] = cnt
                tgt_col_map[tgt_name] = cols

            for src_name, src_tbl in expected_source_tables.items():
                if src_tbl is not None and src_tbl.num_rows > 0:
                    con.register(f"src_{src_name}", src_tbl)

            for entity_map in mapping.entities:
                src_name = entity_map.source_entity
                tgt_name = entity_map.target_entity
                src_tbl = expected_source_tables.get(src_name)
                tgt_duck = tgt_table_map.get(tgt_name, "")
                tgt_duck_q = f'"{tgt_duck.replace(chr(34), chr(34) * 2)}"'
                tgt_cols = tgt_col_map.get(tgt_name, [])
                actual_rows = tgt_row_counts.get(tgt_name, 0)

                raw_total = raw_source_counts.get(src_name, 0)
                excluded_cnt = (excluded_by_rule_counts or {}).get(src_name, 0)
                merged_cnt = merged_duplicate_counts.get(src_name, 0)
                q_or_b_cnt = quarantined_or_blocked_counts.get(src_name, 0)
                expected_rows = max(0, raw_total - excluded_cnt - merged_cnt - q_or_b_cnt)

                notes: list[str] = []
                passed = True

                if expected_rows != actual_rows:
                    passed = False
                    notes.append(
                        f"Row count mismatch: expected={expected_rows}, actual={actual_rows}"
                    )

                src_sums: dict[str, float] = {}
                tgt_sums: dict[str, float] = {}
                if entity_map.numeric_reconcile_fields:
                    streamed_sums = (expected_numeric_sums or {}).get(src_name)
                    for fld in entity_map.numeric_reconcile_fields:
                        s_val = 0.0
                        t_val = 0.0
                        if streamed_sums is not None and fld in streamed_sums:
                            s_val = float(streamed_sums[fld])
                        elif (
                            src_tbl is not None
                            and src_tbl.num_rows > 0
                            and fld in src_tbl.column_names
                        ):
                            rows = con.execute(
                                f'SELECT COALESCE(SUM(CAST("{fld}" AS DOUBLE)), 0.0) '
                                f'FROM "src_{src_name}"'
                            ).fetchall()
                            s_val = float(rows[0][0]) if rows else 0.0
                        if actual_rows > 0 and fld in tgt_cols:
                            rows = con.execute(
                                f'SELECT COALESCE(SUM(CAST("{fld}" AS DOUBLE)), 0.0) '
                                f"FROM {tgt_duck_q}"
                            ).fetchall()
                            t_val = float(rows[0][0]) if rows else 0.0
                        src_sums[fld] = round(s_val, 6)
                        tgt_sums[fld] = round(t_val, 6)
                        if abs(s_val - t_val) > 1e-6:
                            passed = False
                            notes.append(
                                f"Numeric sum mismatch on {fld}: source={s_val}, target={t_val}"
                            )

                # Check zero orphaned foreign keys for in-scope destination tables only.
                migrated_target_entities = {em.target_entity for em in mapping.entities}
                orphan_count = 0
                tgt_schema = target_catalog.entities.get(tgt_name)
                if tgt_schema is not None and actual_rows > 0:
                    for fk in tgt_schema.foreign_keys:
                        if fk.target_entity not in migrated_target_entities:
                            continue
                        if fk.source_field not in tgt_cols:
                            continue
                        parent_rows = tgt_row_counts.get(fk.target_entity, 0)
                        parent_duck = tgt_table_map.get(fk.target_entity, "")
                        parent_duck_q = f'"{parent_duck.replace(chr(34), chr(34) * 2)}"'
                        if parent_rows == 0:
                            cnt_rows = con.execute(
                                f"SELECT COUNT(*) FROM {tgt_duck_q} "
                                f'WHERE "{fk.source_field}" IS NOT NULL'
                            ).fetchall()
                            orphans = int(cnt_rows[0][0]) if cnt_rows else 0
                        else:
                            cnt_rows = con.execute(
                                f"""
                                SELECT COUNT(*)
                                FROM {tgt_duck_q} c
                                LEFT JOIN {parent_duck_q} p
                                  ON CAST(c."{fk.source_field}" AS VARCHAR)
                                   = CAST(p."{fk.target_field}" AS VARCHAR)
                                WHERE c."{fk.source_field}" IS NOT NULL
                                  AND p."{fk.target_field}" IS NULL
                                """
                            ).fetchall()
                            orphans = int(cnt_rows[0][0]) if cnt_rows else 0
                        if orphans > 0:
                            orphan_count += orphans
                            passed = False
                            notes.append(
                                f"Orphaned FK references on {tgt_name}.{fk.source_field}: {orphans}"
                            )

                if not passed:
                    all_passed = False
                entity_reports.append(
                    EntityReconciliation(
                        source_entity=src_name,
                        target_entity=tgt_name,
                        source_total_rows=raw_total,
                        excluded_by_rule_count=excluded_cnt,
                        merged_duplicates_count=merged_cnt,
                        quarantined_or_blocked_count=q_or_b_cnt,
                        expected_target_rows=expected_rows,
                        actual_target_rows=actual_rows,
                        source_numeric_sums=src_sums,
                        target_numeric_sums=tgt_sums,
                        orphaned_fk_count=orphan_count,
                        passed=passed,
                        notes=notes,
                    )
                )
        finally:
            con.close()
            shutil.rmtree(rec_dir, ignore_errors=True)

        report = ReconciliationReport(
            run_id=run_id,
            passed=all_passed,
            entities=entity_reports,
            created_at_utc=datetime.now(UTC).isoformat(),
        )
        ledger.save_reconciliation_report(
            run_id=run_id,
            passed=all_passed,
            report_payload=report.model_dump(mode="json"),
        )
        return report
