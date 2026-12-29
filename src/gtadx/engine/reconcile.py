"""Post-Migration Parity Reconciler verifying counts, aggregate sums, and FK integrity."""

from __future__ import annotations

import contextlib
import json
import shutil
import tempfile
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any

import pyarrow as pa
from pydantic import BaseModel, Field

from gtadx.config import RuntimeSettings
from gtadx.connectors.base import ProtocolConnector, call_verify_records_exist
from gtadx.engine.duckdb_config import open_duckdb
from gtadx.hitl.ledger import HITLLedger
from gtadx.schema.ir import MappingSpec, SchemaCatalog

if TYPE_CHECKING:
    from gtadx.engine.state import StateStore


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


def _connector_supports_verify(connector: Any) -> bool:
    cur = connector
    seen: set[int] = set()
    while cur is not None and id(cur) not in seen:
        seen.add(id(cur))
        if getattr(cur, "protocol", None) == "file_export":
            return False
        fn = getattr(type(cur), "verify_records_exist", None)
        if fn is not None and callable(fn):
            return True
        cur = getattr(cur, "_inner", None)
    return False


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
        identity_issues: dict[str, str] | None = None,
        excluded_by_rule_counts: dict[str, int] | None = None,
        expected_numeric_sums: dict[str, dict[str, float]] | None = None,
        ledger: HITLLedger,
        state_store: StateStore | None = None,
    ) -> ReconciliationReport:
        """Verify parity via run-scoped ID existence checks and DuckDB without RAM bloat."""
        cfg = RuntimeSettings.from_env()
        cfg.temp_dir.mkdir(parents=True, exist_ok=True)
        rec_dir = Path(tempfile.mkdtemp(prefix="gtadx_reconcile_", dir=cfg.temp_dir))
        rec_db = rec_dir / "reconcile.duckdb"
        con = open_duckdb(rec_db, settings=cfg)
        entity_reports: list[EntityReconciliation] = []
        # Count parity over the published subset cannot resolve a disputed write.
        all_passed = state_store is None or not (
            state_store.unresolved_writes(run_id) or state_store.pending_sources(run_id)
        )

        tgt_table_map: dict[str, str] = {}
        tgt_row_counts: dict[str, int] = {}
        tgt_col_map: dict[str, list[str]] = {}
        is_ephemeral_export = (
            getattr(target_connector, "protocol", None) == "file_export"
            or type(target_connector).__name__ == "FileExportConnector"
        )
        can_verify_by_id = (
            not is_ephemeral_export
            and state_store is not None
            and _connector_supports_verify(target_connector)
        )
        minted_ids_by_target: dict[str, list[str]] = {}
        verified_by_id_targets: set[str] = set()

        try:
            for idx, entity_map in enumerate(mapping.entities):
                tgt_name = entity_map.target_entity
                if can_verify_by_id and state_store is not None:
                    src_ids = state_store.list_succeeded_target_ids(
                        run_id, entity_map.source_entity
                    )
                    if src_ids:
                        minted_ids_by_target.setdefault(tgt_name, [])
                        seen_t = set(minted_ids_by_target[tgt_name])
                        for tid in src_ids:
                            if tid not in seen_t:
                                seen_t.add(tid)
                                minted_ids_by_target[tgt_name].append(tid)

                if tgt_name in tgt_table_map or tgt_name in verified_by_id_targets:
                    continue

                minted_ids = minted_ids_by_target.get(tgt_name, [])
                if can_verify_by_id and minted_ids:
                    verified_cnt = await call_verify_records_exist(
                        target_connector, tgt_name, minted_ids
                    )
                    if verified_cnt is not None:
                        tgt_row_counts[tgt_name] = verified_cnt
                        verified_by_id_targets.add(tgt_name)
                        continue
                if can_verify_by_id and not minted_ids:
                    raw_t = raw_source_counts.get(entity_map.source_entity, 0)
                    ex_t = (excluded_by_rule_counts or {}).get(entity_map.source_entity, 0)
                    mg_t = merged_duplicate_counts.get(entity_map.source_entity, 0)
                    qb_t = quarantined_or_blocked_counts.get(entity_map.source_entity, 0)
                    if max(0, raw_t - ex_t - mg_t - qb_t) == 0:
                        tgt_row_counts[tgt_name] = 0
                        verified_by_id_targets.add(tgt_name)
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

            succeeded_payloads_cache: dict[str, list[tuple[str, dict[str, Any]]]] = {}

            def _get_succeeded_payloads(src_entity: str) -> list[tuple[str, dict[str, Any]]]:
                if src_entity in succeeded_payloads_cache:
                    return succeeded_payloads_cache[src_entity]
                out: list[tuple[str, dict[str, Any]]] = []
                if state_store is not None:
                    for rec in state_store.list_record_states(run_id, src_entity):
                        if str(rec.get("status")) != "SUCCEEDED":
                            continue
                        raw_p = rec.get("payload_json")
                        parsed = json.loads(raw_p) if isinstance(raw_p, str) and raw_p else {}
                        if isinstance(parsed, dict):
                            out.append((str(rec["source_id"]), parsed))
                succeeded_payloads_cache[src_entity] = out
                return out

            minted_id_sets = {k: set(v) for k, v in minted_ids_by_target.items()}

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
                if identity_issues and src_name in identity_issues:
                    notes.append(identity_issues[src_name])
                    passed = False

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
                        if actual_rows > 0 and tgt_name in verified_by_id_targets:
                            for _sid, p_dict in _get_succeeded_payloads(src_name):
                                pv = p_dict.get(fld)
                                if pv is not None and str(pv).strip() != "":
                                    with contextlib.suppress(TypeError, ValueError):
                                        t_val += float(pv)
                        elif actual_rows > 0 and fld in tgt_cols:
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
                    patch_map = (
                        state_store.list_patched_cycle_fk_map(run_id, tgt_name)
                        if (state_store is not None and tgt_name in verified_by_id_targets)
                        else {}
                    )
                    for fk in tgt_schema.foreign_keys:
                        if fk.target_entity not in migrated_target_entities:
                            continue
                        if tgt_name in verified_by_id_targets:
                            parent_id_set = minted_id_sets.get(fk.target_entity, set())
                            missing_candidates: list[str] = []
                            for sid, p_dict in _get_succeeded_payloads(src_name):
                                patched = patch_map.get(sid, {})
                                val = patched.get(fk.source_field, p_dict.get(fk.source_field))
                                if val is None or str(val).strip() == "":
                                    continue
                                s_fk = str(val).strip()
                                if s_fk not in parent_id_set:
                                    missing_candidates.append(s_fk)
                            if missing_candidates:
                                unique_missing = list(dict.fromkeys(missing_candidates))
                                confirmed = await call_verify_records_exist(
                                    target_connector, fk.target_entity, unique_missing
                                )
                                if confirmed == len(unique_missing):
                                    orphans = 0
                                elif confirmed is not None:
                                    orphans = max(0, len(missing_candidates) - confirmed)
                                else:
                                    orphans = len(missing_candidates)
                            else:
                                orphans = 0
                        else:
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
