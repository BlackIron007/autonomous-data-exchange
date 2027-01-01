"""Post-Migration Parity Reconciler verifying counts, aggregate sums, and FK integrity."""

from __future__ import annotations

import json
import shutil
import tempfile
import uuid
from collections import Counter
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal

import httpx
import pyarrow as pa
from pydantic import BaseModel, Field, field_validator, model_serializer

from gtadx.config import RuntimeSettings
from gtadx.connectors.base import ProtocolConnector, call_verify_records_exist, destination_id
from gtadx.connectors.http_resilience import UpstreamNetworkError
from gtadx.connectors.identity import (
    DestinationCoverage,
    DuplicateObservationError,
    track_probe_repeats,
)
from gtadx.engine import financial
from gtadx.engine import numeric as unitless
from gtadx.engine.duckdb_config import open_duckdb
from gtadx.engine.execution import ExecutionStatus
from gtadx.engine.verification import CheckIssue, resolve_issues
from gtadx.hitl.ledger import HITLLedger
from gtadx.schema.ir import MappingSpec, SchemaCatalog
from gtadx.strict_json import exact_scope

if TYPE_CHECKING:
    from gtadx.engine.state import StateStore


_READ_INTERRUPTED = (TimeoutError, ConnectionError, httpx.TransportError, UpstreamNetworkError)


def _expected_totals(
    fields: list[str], count: int, supplied: dict[str, float] | None,
    table: pa.Table | None, state: StateStore | None, run: str, source: str,
) -> dict[str, int]:
    """Use the final successful record payload for all execution paths."""
    totals = dict.fromkeys(fields, 0)
    if supplied is not None:
        for field in fields:
            try:
                totals[field] = unitless.units(supplied.get(field))
            except ValueError:
                totals.pop(field, None)
        return totals
    if table is not None:
        if table.num_rows != count:
            return {}
        for field in fields:
            try:
                totals[field] = sum(unitless.units(v.as_py()) for v in table[field])
            except (ValueError, KeyError):
                totals.pop(field, None)
        return totals
    if not state:
        return {}
    with state._lock:
        seen = 0
        for (raw,) in state.conn.execute(
            "SELECT payload_json FROM record_states WHERE run_id=? AND entity=? "
            "AND status='SUCCEEDED'", (run, source),
        ):
            seen += 1
            row = json.loads(raw)
            for field in tuple(totals):
                try:
                    totals[field] += unitless.units(row.get(field))
                except ValueError:
                    del totals[field]
        return totals if seen == count else {}


class EntityReconciliation(BaseModel):
    """Source-vs-target reconciliation summary for one mapped entity."""

    source_entity: str
    target_entity: str
    source_total_rows: int
    excluded_by_rule_count: int = 0
    merged_duplicates_count: int
    quarantined_or_blocked_count: int
    expected_target_rows: int
    actual_target_rows: int | None
    repeated_destination_ids: bool = False
    financial_checks: list[financial.FinancialCheck] = Field(default_factory=list)
    check_issues: list[CheckIssue] = Field(default_factory=list)
    execution_status: ExecutionStatus | None = None
    verification_status: Literal["VERIFIED", "FAILED", "UNAVAILABLE"] = "VERIFIED"
    numeric_reason: str | None = None
    source_numeric_sums: dict[str, int | str | float] = Field(default_factory=dict)
    target_numeric_sums: dict[str, int | str | float] = Field(default_factory=dict)
    orphaned_fk_count: int = 0
    passed: bool
    notes: list[str] = Field(default_factory=list)

    @model_serializer(mode="wrap")
    def serialize_checks(self, handler: Any) -> dict[str, Any]:
        data = handler(self)
        if not self.financial_checks:
            data.pop("financial_checks", None)
        if not self.check_issues:
            data.pop("check_issues", None)
        if not self.numeric_reason:
            data.pop("numeric_reason", None)
        return data

    @property
    def observed_count(self) -> str:
        return "N/A" if self.actual_target_rows is None else f"{self.actual_target_rows:,}"


class ReconciliationReport(BaseModel):
    """Full post-migration parity report persisted in the SQLite audit ledger."""

    run_id: str
    coverage_version: int | None = None
    numeric_evidence_version: int | None = None
    report_revision: str | None = None
    passed: bool
    execution_status: ExecutionStatus | None = None
    verification_status: Literal["VERIFIED", "FAILED", "UNAVAILABLE"] = "VERIFIED"
    entities: list[EntityReconciliation]
    created_at_utc: str

    @field_validator("numeric_evidence_version", mode="before")
    @classmethod
    def arithmetic_version(cls, value: Any) -> int | None:
        # A deserialized certificate must not coerce true, 1.0 or "1" into proof.
        return value if type(value) is int else None

    @model_serializer(mode="wrap")
    def serialize_evidence(self, handler: Any) -> dict[str, Any]:
        data = handler(self)
        for key in ("numeric_evidence_version", "report_revision"):
            if data.get(key) is None:
                data.pop(key, None)
        return data

    def save(self, ledger: HITLLedger) -> None:
        ledger.save_reconciliation_report(
            run_id=self.run_id, passed=self.passed, report_payload=self.model_dump(mode="json"),
        )

    @property
    def can_complete(self) -> bool:
        return self.execution_status == "COMPLETE" and (
            self.passed or self.verification_status == "UNAVAILABLE"
        )


async def _stream_target_to_duckdb(
    con: Any,
    connector: ProtocolConnector,
    entity: str,
    duck_table: str,
    scope: tuple[str, DestinationCoverage] | None = None,
    exact: frozenset[str] = frozenset(),
    numeric: frozenset[str] = frozenset(),
    references: frozenset[str] = frozenset(),
    hidden: frozenset[str] = frozenset(),
) -> tuple[int, list[str]]:
    """Stream target batches directly into a disk-backed DuckDB table without RAM buffering."""
    total_rows = 0
    col_names: list[str] = []
    created = False
    missing_key = False
    missing_references: set[str] = set()
    tbl_q = f'"{duck_table.replace(chr(34), chr(34) * 2)}"'
    reader = getattr(connector, "read_verification_batches", None) or connector.read_batches
    async for batch in reader(entity, batch_size=10_000):
        if batch.num_rows == 0:
            continue
        if exact or numeric:
            if "__source_id" in batch.column_names:
                # The private dispatch identity is never destination evidence.
                raise NotImplementedError("Submission echo cannot verify amounts")
            # Project by exact Arrow names before DuckDB can conflate ASCII case.
            # Carry only keys and evidence, including fields for incoming references.
            selected = (exact | numeric | references) - hidden
            if scope:
                selected = selected | {scope[0]}
            if len({n.lower() for n in selected}) != len(selected):
                raise NotImplementedError("Ambiguous destination field names")
            # Treat a repeated name as missing for that field only. An ambiguous
            # key still invalidates the scan before any row can be attributed.
            names = Counter(batch.column_names)
            if scope and names[scope[0]] != 1:
                # This page cannot be attributed. Later keyed pages can still
                # contradict a financial settlement, in either delivery order.
                missing_key = True
                continue
            batch = batch.select([n for n in names if n in selected and names[n] == 1])
            batch = financial.prepare_columns(batch, exact, reading=True)
            if scope and scope[0] in batch.column_names:
                key = scope[0]
                ids = [destination_id(v) for v in batch.column(key).to_pylist()]
                batch = batch.set_column(
                    batch.schema.get_field_index(key), key, pa.array(ids, pa.string()),
                )
        for field in sorted(numeric - exact):
            index = batch.schema.get_field_index(field)
            if index < 0:
                batch = batch.append_column(field, pa.nulls(batch.num_rows, pa.string()))
            else:
                values = [unitless.text_value(v) for v in batch.column(index).to_pylist()]
                batch = batch.set_column(index, field, pa.array(values, pa.string()))
        if scope is not None:
            key, coverage = scope
            if key not in batch.column_names:
                raise NotImplementedError("Destination key is not readable")
            # Keep only independent observations of this run's exact keys.
            batch = batch.filter(pa.array([
                coverage.observe(destination_id(v))
                for v in batch.column(key).to_pylist()
            ]))
            if not batch.num_rows:
                continue
        if exact or numeric:
            for name in sorted(references - set(batch.column_names)):
                batch = batch.append_column(name, pa.nulls(batch.num_rows, pa.string()))
                missing_references.add(name)
        if not col_names:
            col_names = list(batch.column_names)
        con.register("_m7_rec_chunk", batch)
        try:
            if not created:
                con.execute(f"CREATE OR REPLACE TABLE {tbl_q} AS SELECT * FROM _m7_rec_chunk")
                created = True
            else:
                con.execute(f"INSERT INTO {tbl_q} BY NAME SELECT * FROM _m7_rec_chunk")
        finally:
            con.unregister("_m7_rec_chunk")
        total_rows += batch.num_rows
    if missing_key:
        raise NotImplementedError("Destination key is not readable")
    return total_rows, [n for n in col_names if n not in missing_references]


def _connector_supports_verify(connector: Any) -> bool:
    cur = connector
    seen: set[int] = set()
    while cur is not None and id(cur) not in seen:
        seen.add(id(cur))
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
        execution: dict[str, ExecutionStatus] | None = None,
        retained: unitless.Expectations | None = None,
        persist: bool = True,
    ) -> ReconciliationReport:
        """Verify parity via run-scoped ID existence checks and DuckDB without RAM bloat."""
        cfg = RuntimeSettings.from_env()
        cfg.temp_dir.mkdir(parents=True, exist_ok=True)
        rec_dir = Path(tempfile.mkdtemp(prefix="gtadx_reconcile_", dir=cfg.temp_dir))
        rec_db = rec_dir / "reconcile.duckdb"
        con = open_duckdb(rec_db, settings=cfg)
        entity_reports: list[EntityReconciliation] = []
        # Count parity over the published subset cannot resolve a disputed write.
        unresolved = {
            entity for entity, _ in state_store.unresolved_writes(run_id)
        } if state_store is not None else set()
        all_passed = not unresolved and not (state_store and state_store.pending_sources(run_id))

        tgt_table_map: dict[str, str] = {}
        tgt_row_counts: dict[str, int | None] = {}
        tgt_col_map: dict[str, list[str]] = {}
        verification_key = getattr(target_connector, "verification_key", None)
        scoped = state_store is not None
        can_verify_by_id = scoped and _connector_supports_verify(target_connector)
        minted_ids_by_target: dict[str, list[str]] = {}
        shared_counts: dict[int, int] = {}
        target_counts = Counter(em.target_entity for em in mapping.entities)
        migrated_target_entities = {em.target_entity for em in mapping.entities}
        exact_fields = {
            target: frozenset(
                name for em in mapping.for_target(target) for name in em.financial_fields
            ) for target in target_counts
        }
        numeric_fields = {
            target: frozenset(
                name for em in mapping.for_target(target) for name in em.numeric_reconcile_fields
            ) for target in target_counts
        }
        has_numeric = any(numeric_fields.values())
        track_issues = has_numeric or any(exact_fields.values())
        references = {name: set() for name in target_counts}
        for name, schema in target_catalog.entities.items():
            if name in target_counts:
                for fk in schema.foreign_keys:
                    if fk.target_entity in target_counts:
                        references[name].add(fk.source_field)
                        references[fk.target_entity].add(fk.target_field)
        interrupted: dict[str, str] = {}
        verified_by_id_targets: set[str] = set()
        inconsistent_reads: set[str] = set()
        repeated: set[str] = set()
        probe_repeats: dict[str, frozenset[str] | None] = {}
        repeated_scopes: dict[str, DestinationCoverage] = {}
        partial_sets: set[str] = set()

        can_read = getattr(target_connector, "can_read_destination", None)
        unreadable = {
            name for name in target_counts if callable(can_read) and not can_read(name)
        }
        if retained:
            for name, identity in retained.addresses.items():
                schema = target_catalog.entities[name]
                if any(
                    (field := schema.get_field(key)) is not None and not field.readable
                    for key, _, _ in identity.keys
                ):
                    unreadable.add(name)

        async def probe(entity: str, ids: list[str]) -> int | None:
            with exact_scope(exact_fields[entity]), track_probe_repeats() as keys:
                try:
                    count = await call_verify_records_exist(target_connector, entity, ids)
                except DuplicateObservationError as exc:
                    repeated.add(entity)
                    count = exc.distinct
                except _READ_INTERRUPTED:
                    if not exact_fields[entity] and not numeric_fields[entity]:
                        raise
                    count = None
            if keys or entity in repeated:
                # Freeze only repeated identities. A count-only error gives no
                # attribution, so even a partial shared scan cannot supply pairs.
                repeated.add(entity)
                probe_repeats[entity] = frozenset(keys) or None
            return count

        async def shared_probe(entity: str, ids: list[str]) -> int | None:
            """A partial union count proves a shortfall but cannot attribute it to a source."""
            if not can_verify_by_id or target_counts[entity] <= 1 or entity in repeated:
                return None
            observed = await probe(entity, ids)
            if entity in repeated:
                return None
            if observed is not None and observed not in (0, len(ids)):
                partial_sets.add(entity)
                return None
            return observed

        try:
            if scoped and state_store is not None:
                for idx, entity_map in enumerate(mapping.entities):
                    tgt_name = entity_map.target_entity
                    if tgt_name in unreadable:
                        continue
                    src_ids = (
                        retained.keys[entity_map.source_entity] if retained
                        else state_store.list_succeeded_target_ids(run_id, entity_map.source_entity)
                    )
                    if target_counts[tgt_name] > 1:
                        shared_counts[idx] = len(src_ids)
                        con.register("_keys", pa.table({"id": pa.array(src_ids, pa.string())}))
                        try:
                            con.execute(f"CREATE TEMP TABLE keys_{idx} AS SELECT id FROM _keys")
                        finally:
                            con.unregister("_keys")
                        minted_ids_by_target.setdefault(tgt_name, []).extend(src_ids)
                    else:
                        minted_ids_by_target[tgt_name] = src_ids

            for idx, entity_map in enumerate(mapping.entities):
                tgt_name = entity_map.target_entity
                if tgt_name in tgt_row_counts:
                    continue

                minted_ids = minted_ids_by_target.get(tgt_name, [])
                shared = target_counts[tgt_name] > 1
                if shared:
                    minted_ids = list(dict.fromkeys(minted_ids))
                    minted_ids_by_target[tgt_name] = minted_ids
                if tgt_name in unreadable:
                    tgt_row_counts[tgt_name] = None
                    continue
                # Shared targets need per-source membership. Observe the complete stream
                # once instead of first requesting an aggregate union count.
                if can_verify_by_id and not shared:
                    # An unavailable scoped check must never fall back to a collection
                    # count. An unrelated record could satisfy that comparison.
                    tgt_row_counts[tgt_name] = await probe(tgt_name, minted_ids)
                    # Only an attributed dispute leaves independent financial pairs
                    # to check. Count-only callers keep their original stopping point.
                    if tgt_name in probe_repeats and (
                        not exact_fields[tgt_name] or probe_repeats[tgt_name] is None
                    ):
                        continue
                    if tgt_row_counts[tgt_name] is not None:
                        verified_by_id_targets.add(tgt_name)
                    schema = target_catalog.entities.get(tgt_name)
                    check_fields = (
                        exact_fields[tgt_name] or entity_map.numeric_reconcile_fields
                    ) or (
                        schema and any(
                            fk.target_entity in migrated_target_entities
                            for fk in schema.foreign_keys
                        )
                    )
                    if not check_fields or (
                        not tgt_row_counts[tgt_name] and not exact_fields[tgt_name]
                        and not numeric_fields[tgt_name]
                    ):
                        continue
                scope = None
                if scoped:
                    schema = target_catalog.entities.get(tgt_name)
                    if not verification_key and (
                        not schema or not schema.scalar_id_represents(schema.primary_key)
                    ):
                        if tgt_name not in verified_by_id_targets:
                            tgt_row_counts[tgt_name] = await shared_probe(tgt_name, minted_ids)
                        continue
                    scope = verification_key or schema.primary_key, DestinationCoverage(minted_ids)
                if not callable(getattr(target_connector, "read_batches", None)):
                    if tgt_name not in verified_by_id_targets:
                        tgt_row_counts[tgt_name] = await shared_probe(tgt_name, minted_ids)
                    continue

                schema = target_catalog.entities.get(tgt_name)
                hidden = frozenset(
                    f.name for f in schema.fields if not f.readable
                ) if schema else frozenset()
                duck_name = f"tgt_{idx}"
                try:
                    with exact_scope(exact_fields[tgt_name]):
                        cnt, cols = await _stream_target_to_duckdb(
                            con, target_connector, tgt_name, duck_name, scope,
                            exact_fields[tgt_name], numeric_fields[tgt_name],
                            frozenset(references[tgt_name]), hidden,
                        )
                except (NotImplementedError, httpx.HTTPStatusError, *_READ_INTERRUPTED) as exc:
                    # Denial of the additional field read cannot undo an already
                    # established probe dispute. Keep other HTTP failures visible.
                    if isinstance(exc, httpx.HTTPStatusError) and (
                        tgt_name not in probe_repeats or exc.response.status_code != 403
                    ):
                        raise
                    if not (exact_fields[tgt_name] or numeric_fields[tgt_name]) and not isinstance(
                        exc, NotImplementedError,
                    ):
                        raise
                    # A partial stream can contradict a settlement, but cannot
                    # establish complete coverage even if a key probe succeeded.
                    if scope and scope[1].distinct and exact_fields[tgt_name]:
                        interrupted[tgt_name] = duck_name
                    if scope and scope[1].duplicate:
                        repeated.add(tgt_name)
                        repeated_scopes[tgt_name] = scope[1]
                    if tgt_name not in verified_by_id_targets:
                        tgt_row_counts[tgt_name] = await shared_probe(tgt_name, minted_ids)
                    continue
                tgt_table_map[tgt_name] = duck_name
                if scope and scope[1].duplicate:
                    repeated.add(tgt_name)
                    repeated_scopes[tgt_name] = scope[1]
                if tgt_name in verified_by_id_targets and cnt != tgt_row_counts[tgt_name]:
                    inconsistent_reads.add(tgt_name)
                tgt_row_counts[tgt_name] = cnt
                tgt_col_map[tgt_name] = cols

            disputed = inconsistent_reads | repeated | partial_sets
            observed_ids = {
                entity: set(ids) for entity, ids in minted_ids_by_target.items()
                if tgt_row_counts[entity] == len(ids)
                and entity not in disputed
            }
            for idx, entity_map in enumerate(mapping.entities):
                src_name = entity_map.source_entity
                tgt_name = entity_map.target_entity
                src_tbl = expected_source_tables.get(src_name)
                tgt_duck = tgt_table_map.get(tgt_name, "")
                tgt_duck_q = f'"{tgt_duck.replace(chr(34), chr(34) * 2)}"'
                tgt_cols = tgt_col_map.get(tgt_name, [])
                actual_rows = tgt_row_counts[tgt_name]
                duplicate = tgt_name in repeated
                if retained and idx in shared_counts and tgt_name in repeated_scopes:
                    duplicate = repeated_scopes[tgt_name].repeated_in(retained.keys[src_name])
                expected_keys = shared_counts.get(idx, len(minted_ids_by_target.get(tgt_name, [])))
                if idx in shared_counts and actual_rows and not tgt_duck:
                    # The complete distinct union was independently observed by key.
                    actual_rows = expected_keys
                if idx in shared_counts and actual_rows and tgt_duck:
                    # Scope sums and outgoing references to this mapping. Incoming
                    # references can still select any observed parent in the union.
                    key = (verification_key or target_catalog.entities[tgt_name].primary_key)
                    key = key.replace('"', '""')
                    con.execute(
                        f'CREATE TEMP TABLE mapped_{idx} AS SELECT t.* FROM {tgt_duck_q} t '
                        f'SEMI JOIN keys_{idx} k ON CAST(t."{key}" AS VARCHAR) = k.id'
                    )
                    tgt_duck_q = f"mapped_{idx}"
                    actual_rows = con.execute(f"SELECT COUNT(*) FROM {tgt_duck_q}").fetchall()[0][0]

                raw_total = raw_source_counts.get(src_name, 0)
                excluded_cnt = (excluded_by_rule_counts or {}).get(src_name, 0)
                merged_cnt = merged_duplicate_counts.get(src_name, 0)
                q_or_b_cnt = quarantined_or_blocked_counts.get(src_name, 0)
                expected_rows = max(0, raw_total - excluded_cnt - merged_cnt - q_or_b_cnt)

                notes: list[str] = []
                passed = True
                if tgt_name in unresolved:
                    notes.append("Unresolved destination write evidence.")
                    passed = False
                if identity_issues and src_name in identity_issues:
                    notes.append(identity_issues[src_name])
                    passed = False

                if tgt_name in partial_sets:
                    passed = False
                    notes.append("Missing shared destination identities. Source counts unknown.")
                if tgt_name in inconsistent_reads:
                    passed = False
                    notes.append("Destination observations changed during verification.")
                if duplicate:
                    passed = False
                    notes.append("Repeated destination identity. Row evidence withheld.")
                unavailable = actual_rows is None
                if scoped and actual_rows is not None and actual_rows < expected_keys:
                    passed = False
                    missing = expected_keys - actual_rows
                    notes.append(f"Missing destination identities: {missing}.")
                if unavailable:
                    notes.append("Independent destination verification unavailable.")
                elif expected_rows != actual_rows:
                    passed = False
                    notes.append(
                        f"Row count mismatch: expected={expected_rows}, actual={actual_rows}"
                    )

                issues = []
                if not passed or unavailable:
                    issues.append(CheckIssue(
                        kind="coverage", observation="FAILED" if not passed else "UNAVAILABLE",
                    ))
                coverage_complete = passed and not unavailable
                src_sums: dict[str, int | str] = {}
                tgt_sums: dict[str, int | str] = {}
                numeric = entity_map.numeric_reconcile_fields
                if coverage_complete and numeric:
                    if retained is not None:
                        expected_values = retained.totals.get(src_name, {})
                    elif execution is not None and state_store is not None:
                        with state_store._lock:
                            expected_values = unitless.retained_totals(
                                state_store.conn, run_id, entity_map,
                                target_catalog.entities[tgt_name], expected_rows,
                            ) or {}
                    else:
                        expected_values = _expected_totals(
                            numeric, expected_rows, (expected_numeric_sums or {}).get(src_name),
                            src_tbl, state_store, run_id, src_name,
                        )
                    for field in numeric:
                        value = expected_values.get(field)
                        if value is None or not tgt_duck or (actual_rows and field not in tgt_cols):
                            unavailable = True
                            notes.append("Numeric evidence unavailable.")
                            continue
                        observed = 0
                        if actual_rows:
                            column = field.replace('"', '""')
                            cursor = con.execute(f'SELECT "{column}" FROM {tgt_duck_q}')
                            try:
                                while batch := cursor.fetchmany(5000):
                                    observed += sum(unitless.units(row[0]) for row in batch)
                            except ValueError:
                                unavailable = True
                                notes.append("Destination numeric value unavailable.")
                                continue
                        src_sums[field] = unitless.result(value)
                        tgt_sums[field] = unitless.result(observed)
                        if value != observed:
                            passed = False
                            notes.append(f"Numeric sum mismatch on {field}.")
                for field in numeric:
                    if field not in tgt_sums or src_sums[field] != tgt_sums[field]:
                        issues.append(CheckIssue(
                            kind="unitless", field=field,
                            observation="FAILED" if field in tgt_sums else "UNAVAILABLE",
                        ))

                disputed_scope = (
                    duplicate or tgt_name in inconsistent_reads or tgt_name in partial_sets
                )
                disputed_keys = disputed_scope or (
                    scoped and actual_rows is not None and actual_rows != expected_keys
                )
                # An empty scan creates no DuckDB table. Only an empty obligation
                # can be verified without joining any destination rows.
                readable = tgt_name in interrupted or (
                    bool(tgt_duck) and (bool(actual_rows) or not expected_rows)
                )
                exclusions = probe_repeats.get(tgt_name, frozenset())
                checks, financial_issues, supported = financial.reconcile_fields(
                    con, state_store, run_id, entity_map, expected_rows,
                    interrupted.get(tgt_name, tgt_duck_q),
                    verification_key or (
                        target_catalog.entities[tgt_name].primary_key
                        if tgt_name in target_catalog.entities else ""
                    ),
                    readable=scoped and readable and exclusions is not None,
                    probe_repeats=exclusions or frozenset(),
                    interrupted=tgt_name in interrupted,
                    disputed=disputed_keys,
                    coverage=repeated_scopes.get(tgt_name),
                )
                issues.extend(financial_issues)
                if any(c.verification_status == "FAILED" for c in checks):
                    passed = False
                    notes.append("Financial verification failed.")
                if any(c.verification_status == "UNAVAILABLE" for c in checks):
                    unavailable = True
                    notes.append("Financial evidence unavailable.")
                if not supported and execution is not None:
                    execution[src_name] = "INCOMPLETE"

                # Check zero orphaned foreign keys for in-scope destination tables only.
                orphan_count = 0
                tgt_schema = target_catalog.entities.get(tgt_name)
                pending_refs = {
                    fk.source_field for fk in tgt_schema.foreign_keys
                    if fk.target_entity in migrated_target_entities
                } if tgt_schema and expected_rows else set()
                if tgt_schema and actual_rows and not disputed_scope:
                    for fk in tgt_schema.foreign_keys:
                        if fk.target_entity not in migrated_target_entities:
                            continue
                        if fk.target_entity in unreadable:
                            unavailable = True
                            notes.append("Parent verification unavailable.")
                            continue
                        if fk.target_entity in disputed:
                            unavailable = True
                            notes.append("Parent destination observations are disputed.")
                            continue
                        if fk.source_field not in tgt_cols:
                            unavailable = True
                            notes.append("Destination relationship field unavailable.")
                            continue
                        if can_verify_by_id:
                            # The crosswalk scopes reads. It cannot prove either the stored
                            # reference or the existence of the referenced record.
                            observed = observed_ids.get(fk.target_entity, set())
                            field = fk.source_field.replace('"', '""')
                            missing_candidates = [
                                str(row[0]) for row in con.execute(
                                    f'SELECT "{field}" FROM {tgt_duck_q} '
                                    f'WHERE "{field}" IS NOT NULL'
                                ).fetchall() if str(row[0]).strip() and str(row[0]) not in observed
                            ]
                            if missing_candidates:
                                unique_missing = list(dict.fromkeys(missing_candidates))
                                try:
                                    confirmed = await call_verify_records_exist(
                                        target_connector, fk.target_entity, unique_missing
                                    )
                                except DuplicateObservationError:
                                    passed = False
                                    pending_refs.discard(fk.source_field)
                                    issues.append(CheckIssue(
                                        kind="relationship", field=fk.source_field,
                                        observation="FAILED",
                                    ))
                                    notes.append("Repeated parent destination identity.")
                                    continue
                                if confirmed == len(unique_missing):
                                    orphans = 0
                                elif confirmed is not None:
                                    orphans = max(0, len(missing_candidates) - confirmed)
                                else:
                                    unavailable = True
                                    notes.append("Parent verification unavailable.")
                                    continue
                            else:
                                orphans = 0
                        else:
                            parent_rows = tgt_row_counts.get(fk.target_entity, 0)
                            parent_duck = tgt_table_map.get(fk.target_entity, "")
                            parent_duck_q = f'"{parent_duck.replace(chr(34), chr(34) * 2)}"'
                            if parent_rows and fk.target_field not in tgt_col_map.get(
                                fk.target_entity, []
                            ):
                                unavailable = True
                                notes.append("Parent reference field unavailable.")
                                continue
                            if parent_rows is None:
                                unavailable = True
                                notes.append("Parent verification unavailable.")
                                continue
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
                        if coverage_complete or orphans:
                            pending_refs.discard(fk.source_field)
                        if orphans > 0:
                            issues.append(CheckIssue(
                                kind="relationship", field=fk.source_field, observation="FAILED",
                            ))
                            orphan_count += orphans
                            passed = False
                            notes.append(
                                f"Orphaned FK references on {tgt_name}.{fk.source_field}: {orphans}"
                            )

                if pending_refs:
                    unavailable = True
                issues.extend(
                    CheckIssue(kind="relationship", field=field, observation="UNAVAILABLE")
                    for field in sorted(pending_refs)
                )
                if retained:
                    issues = resolve_issues(
                        issues, retained.entities[src_name], retained.report_revision,
                        retained.masked.get(src_name),
                    )
                    unresolved_controls = {}
                    for issue in issues:
                        if not issue.retained_from:
                            continue
                        passed = False
                        notes.append(issue.message)
                        if issue.kind == "financial":
                            unresolved_controls[issue.field] = issue.message
                    for index, check in enumerate(checks):
                        if reason := unresolved_controls.get(check.amount_field):
                            checks[index] = check.model_copy(update={
                                "verification_status": "FAILED",
                                "reasons": [*check.reasons, reason],
                            })
                if not passed:
                    all_passed = False
                status = execution.get(src_name, "INCOMPLETE") if execution is not None else None
                if status == "INCOMPLETE":
                    notes.append("Execution incomplete. Check source membership and receipts.")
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
                        repeated_destination_ids=duplicate,
                        financial_checks=checks,
                        check_issues=issues if track_issues else [],
                        source_numeric_sums=src_sums,
                        target_numeric_sums=tgt_sums,
                        orphaned_fk_count=orphan_count,
                        execution_status=status,
                        passed=passed and not unavailable and status != "INCOMPLETE",
                        verification_status=(
                            "FAILED" if not passed else "UNAVAILABLE" if unavailable else "VERIFIED"
                        ),
                        notes=notes,
                    )
                )
        finally:
            con.close()
            shutil.rmtree(rec_dir, ignore_errors=True)

        unavailable = any(e.verification_status == "UNAVAILABLE" for e in entity_reports)
        overall: ExecutionStatus | None = None
        if execution is not None:
            overall = (
                "INCOMPLETE" if not execution or len(execution) != len(entity_reports)
                or any(e.execution_status == "INCOMPLETE" for e in entity_reports)
                else "HELD" if "HELD" in execution.values() or unresolved
                else "COMPLETE"
            )
        report = ReconciliationReport(
            run_id=run_id,
            coverage_version=1,
            numeric_evidence_version=unitless.EVIDENCE_VERSION if has_numeric else None,
            report_revision=uuid.uuid4().hex,
            execution_status=overall,
            # Parity can hold for the acknowledged subset of a run in review.
            # Only can_complete can promote that observation to completion.
            passed=all_passed and not unavailable and overall != "INCOMPLETE",
            verification_status=(
                "FAILED" if not all_passed else "UNAVAILABLE" if unavailable else "VERIFIED"
            ),
            entities=entity_reports,
            created_at_utc=datetime.now(UTC).isoformat(),
        )
        if persist:
            report.save(ledger)
        return report
