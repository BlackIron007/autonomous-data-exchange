"""Post-Migration Parity Reconciler verifying counts, aggregate sums, and FK integrity."""

from __future__ import annotations

from datetime import UTC, datetime

import pyarrow as pa
from pydantic import BaseModel, Field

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
        ledger: HITLLedger,
    ) -> ReconciliationReport:
        """Verify parity against target connector and persist ReconciliationReport."""
        target_tables: dict[str, pa.Table | None] = {}
        for entity_map in mapping.entities:
            target_tables[entity_map.target_entity] = await _collect_table(
                target_connector, entity_map.target_entity
            )

        con = open_duckdb(":memory:")
        entity_reports: list[EntityReconciliation] = []
        all_passed = True

        try:
            for target_name, tgt_tbl in target_tables.items():
                if tgt_tbl is not None and tgt_tbl.num_rows > 0:
                    con.register(f"tgt_{target_name}", tgt_tbl)
            for src_name, src_tbl in expected_source_tables.items():
                if src_tbl is not None and src_tbl.num_rows > 0:
                    con.register(f"src_{src_name}", src_tbl)

            for entity_map in mapping.entities:
                src_name = entity_map.source_entity
                tgt_name = entity_map.target_entity
                src_tbl = expected_source_tables.get(src_name)
                tgt_tbl = target_tables.get(tgt_name)

                raw_total = raw_source_counts.get(src_name, 0)
                excluded_cnt = (excluded_by_rule_counts or {}).get(src_name, 0)
                merged_cnt = merged_duplicate_counts.get(src_name, 0)
                q_or_b_cnt = quarantined_or_blocked_counts.get(src_name, 0)
                expected_rows = max(0, raw_total - excluded_cnt - merged_cnt - q_or_b_cnt)
                actual_rows = tgt_tbl.num_rows if tgt_tbl is not None else 0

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
                    for fld in entity_map.numeric_reconcile_fields:
                        s_val = 0.0
                        t_val = 0.0
                        if (
                            src_tbl is not None
                            and src_tbl.num_rows > 0
                            and fld in src_tbl.column_names
                        ):
                            rows = con.execute(
                                f'SELECT COALESCE(SUM(CAST("{fld}" AS DOUBLE)), 0.0) '
                                f'FROM "src_{src_name}"'
                            ).fetchall()
                            s_val = float(rows[0][0]) if rows else 0.0
                        if (
                            tgt_tbl is not None
                            and tgt_tbl.num_rows > 0
                            and fld in tgt_tbl.column_names
                        ):
                            rows = con.execute(
                                f'SELECT COALESCE(SUM(CAST("{fld}" AS DOUBLE)), 0.0) '
                                f'FROM "tgt_{tgt_name}"'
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
                if tgt_schema is not None and tgt_tbl is not None and tgt_tbl.num_rows > 0:
                    for fk in tgt_schema.foreign_keys:
                        if fk.target_entity not in migrated_target_entities:
                            continue
                        parent_tbl = target_tables.get(fk.target_entity)
                        if fk.source_field not in tgt_tbl.column_names:
                            continue
                        if parent_tbl is None or parent_tbl.num_rows == 0:
                            cnt_rows = con.execute(
                                f'SELECT COUNT(*) FROM "tgt_{tgt_name}" '
                                f'WHERE "{fk.source_field}" IS NOT NULL'
                            ).fetchall()
                            orphans = int(cnt_rows[0][0]) if cnt_rows else 0
                        else:
                            cnt_rows = con.execute(
                                f"""
                                SELECT COUNT(*)
                                FROM "tgt_{tgt_name}" c
                                LEFT JOIN "tgt_{fk.target_entity}" p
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
