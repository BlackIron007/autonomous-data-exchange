"""SQLite-backed HITL audit ledger for gate decisions and reconciliation reports."""

from __future__ import annotations

import json
import sqlite3
import threading
from collections.abc import Callable
from contextlib import nullcontext
from datetime import UTC, datetime
from typing import Any

from gtadx.connectors.identity import DestinationIdentity
from gtadx.engine import execution, financial, numeric
from gtadx.hitl.gates import GateDecisionType, GateName, HITLDecision, compute_artifact_hash
from gtadx.schema.ir import EntityMapping, EntitySchema
from gtadx.strict_json import strict_json


class HITLLedger:
    """Persists HITL gate approvals, artifact hashes, policy overrides, and audit reports."""

    def __init__(
        self, conn: sqlite3.Connection, lock: threading.RLock | None = None, *,
        pending_repair: Callable[[str], bool] | None = None,
        execution_gap: Callable[[str], bool] | None = None,
    ) -> None:
        self._conn = conn
        self._pending_repair = pending_repair
        self._execution_gap = execution_gap or (lambda run: execution.historical_gap(conn, run))
        self._lock = lock or threading.RLock()
        self._init_tables()

    def _init_tables(self) -> None:
        with self._lock:
            execution.initialize(self._conn)
            self._conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS hitl_decisions (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    run_id TEXT NOT NULL,
                    gate TEXT NOT NULL,
                    decision TEXT NOT NULL,
                    approver TEXT NOT NULL,
                    decided_at_utc TEXT NOT NULL,
                    artifact_hash TEXT NOT NULL,
                    policy_overrides_json TEXT NOT NULL,
                    notes TEXT NOT NULL DEFAULT ''
                );

                CREATE TABLE IF NOT EXISTS hitl_gate_artifacts (
                    run_id TEXT NOT NULL,
                    gate TEXT NOT NULL,
                    artifact_hash TEXT NOT NULL,
                    artifact_json TEXT NOT NULL,
                    updated_at_utc TEXT NOT NULL,
                    PRIMARY KEY (run_id, gate)
                );

                CREATE TABLE IF NOT EXISTS financial_snapshots (
                    id INTEGER PRIMARY KEY,
                    run_id TEXT NOT NULL,
                    created_at_utc TEXT NOT NULL,
                    report_json TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS reconciliation_history (
                    id INTEGER PRIMARY KEY,
                    run_id TEXT NOT NULL,
                    passed INTEGER NOT NULL,
                    report_json TEXT NOT NULL,
                    created_at_utc TEXT NOT NULL,
                    report_digest TEXT
                );
                CREATE INDEX IF NOT EXISTS idx_report_history ON reconciliation_history(run_id);

                CREATE TABLE IF NOT EXISTS reconciliation_reports (
                    run_id TEXT PRIMARY KEY,
                    passed INTEGER NOT NULL,
                    report_json TEXT NOT NULL,
                    created_at_utc TEXT NOT NULL
                );
                """
            )
            for table in ("reconciliation_reports", "reconciliation_history"):
                if "report_digest" not in {
                    r[1] for r in self._conn.execute(f"PRAGMA table_info({table})")
                }:
                    self._conn.execute(f"ALTER TABLE {table} ADD COLUMN report_digest TEXT")
            # Older snapshots used the wall clock as a unique key. Preserve insertion
            # order and the original bytes even when two observations share a clock tick.
            with self._conn:
                if "id" not in {
                    r[1] for r in self._conn.execute("PRAGMA table_info(financial_snapshots)")
                }:
                    self._conn.execute("BEGIN IMMEDIATE")
                    self._conn.execute(
                        """CREATE TABLE ordered_snapshots (
                           id INTEGER PRIMARY KEY, run_id TEXT NOT NULL,
                           created_at_utc TEXT NOT NULL, report_json TEXT NOT NULL)"""
                    )
                    self._conn.execute(
                        "INSERT INTO ordered_snapshots SELECT rowid,* FROM financial_snapshots"
                    )
                    self._conn.execute("DROP TABLE financial_snapshots")
                    self._conn.execute(
                        "ALTER TABLE ordered_snapshots RENAME TO financial_snapshots"
                    )
                self._conn.execute(
                    "CREATE INDEX IF NOT EXISTS idx_financial_run ON financial_snapshots(run_id)"
                )

    def save_gate_artifact(
        self,
        *,
        run_id: str,
        gate: GateName,
        artifact_hash: str,
        artifact_payload: dict[str, Any],
    ) -> None:
        """Persist the latest gate artifact snapshot awaiting or receiving approval."""
        now = datetime.now(UTC).isoformat()
        with self._lock:
            self._conn.execute(
                """
                INSERT INTO hitl_gate_artifacts
                    (run_id, gate, artifact_hash, artifact_json, updated_at_utc)
                VALUES (?, ?, ?, ?, ?)
                ON CONFLICT(run_id, gate) DO UPDATE SET
                    artifact_hash = excluded.artifact_hash,
                    artifact_json = excluded.artifact_json,
                    updated_at_utc = excluded.updated_at_utc
                """,
                (run_id, gate.value, artifact_hash, json.dumps(artifact_payload, default=str), now),
            )
            self._conn.commit()

    def get_gate_artifact(self, run_id: str, gate: GateName) -> dict[str, Any] | None:
        """Fetch persisted artifact snapshot for operator inspection."""
        with self._lock:
            row = self._conn.execute(
                "SELECT artifact_hash, artifact_json FROM hitl_gate_artifacts "
                "WHERE run_id = ? AND gate = ?",
                (run_id, gate.value),
            ).fetchone()
        if row is None:
            return None
        return {
            "artifact_hash": row[0],
            "payload": strict_json(row[1]) if gate == GateName.QUARANTINE_RESOLUTION
            else json.loads(row[1]),
        }

    def record_decision(
        self,
        *,
        run_id: str,
        gate: GateName,
        decision: GateDecisionType,
        approver: str,
        artifact_hash: str,
        policy_overrides: dict[str, Any] | None = None,
        notes: str = "",
    ) -> HITLDecision:
        """Append an immutable HITL decision record to the audit ledger."""
        now = datetime.now(UTC).isoformat()
        overrides = policy_overrides or {}
        with self._lock:
            self._conn.execute(
                """
                INSERT INTO hitl_decisions
                    (run_id, gate, decision, approver, decided_at_utc,
                     artifact_hash, policy_overrides_json, notes)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    run_id,
                    gate.value,
                    decision.value,
                    approver,
                    now,
                    artifact_hash,
                    json.dumps(overrides, sort_keys=True),
                    notes,
                ),
            )
            self._conn.commit()
        return HITLDecision(
            run_id=run_id,
            gate=gate,
            decision=decision,
            approver=approver,
            decided_at_utc=now,
            artifact_hash=artifact_hash,
            policy_overrides=overrides,
            notes=notes,
        )

    def get_latest_decision(
        self,
        run_id: str,
        gate: GateName,
    ) -> HITLDecision | None:
        """Return the most recent decision for (run_id, gate), if any."""
        with self._lock:
            row = self._conn.execute(
                """
                SELECT run_id, gate, decision, approver, decided_at_utc,
                       artifact_hash, policy_overrides_json, notes
                FROM hitl_decisions
                WHERE run_id = ? AND gate = ?
                ORDER BY id DESC
                LIMIT 1
                """,
                (run_id, gate.value),
            ).fetchone()
        if row is None:
            return None
        return HITLDecision(
            run_id=row[0],
            gate=GateName(row[1]),
            decision=GateDecisionType(row[2]),
            approver=row[3],
            decided_at_utc=row[4],
            artifact_hash=row[5],
            policy_overrides=json.loads(row[6]),
            notes=row[7],
        )

    def list_decisions(self, run_id: str) -> list[HITLDecision]:
        """Return all recorded HITL decisions for a run in chronological order."""
        with self._lock:
            rows = self._conn.execute(
                """
                SELECT run_id, gate, decision, approver, decided_at_utc,
                       artifact_hash, policy_overrides_json, notes
                FROM hitl_decisions
                WHERE run_id = ?
                ORDER BY id ASC
                """,
                (run_id,),
            ).fetchall()
        return [
            HITLDecision(
                run_id=r[0],
                gate=GateName(r[1]),
                decision=GateDecisionType(r[2]),
                approver=r[3],
                decided_at_utc=r[4],
                artifact_hash=r[5],
                policy_overrides=json.loads(r[6]),
                notes=r[7],
            )
            for r in rows
        ]

    def has_valid_approval(
        self,
        *,
        run_id: str,
        gate: GateName,
        expected_hash: str,
    ) -> HITLDecision | None:
        """Return the approval if it matches expected_hash and was not rejected."""
        decision = self.get_latest_decision(run_id, gate)
        if decision is None:
            return None
        if decision.decision == GateDecisionType.REJECTED:
            return None
        if decision.artifact_hash != expected_hash:
            return None
        return decision

    def save_reconciliation_report(
        self,
        *,
        run_id: str,
        passed: bool,
        report_payload: dict[str, Any],
    ) -> None:
        """Persist a ReconciliationReport in the SQLite audit ledger."""
        now = datetime.now(UTC).isoformat()
        raw = json.dumps(report_payload, default=str)
        with self._lock, (nullcontext() if self._conn.in_transaction else self._conn):
            self._conn.execute(
                """INSERT INTO reconciliation_history
                   (run_id, passed, report_json, created_at_utc, report_digest)
                   SELECT run_id, passed, report_json, created_at_utc, report_digest
                   FROM reconciliation_reports WHERE run_id=?""", (run_id,),
            )
            if any(e.get("financial_checks") for e in report_payload.get("entities", [])):
                self._conn.execute(
                    "INSERT INTO financial_snapshots (run_id,created_at_utc,report_json) "
                    "VALUES (?,?,?)",
                    (run_id, now, raw),
                )
            self._conn.execute(
                """
                INSERT INTO reconciliation_reports
                    (run_id, passed, report_json, created_at_utc, report_digest)
                VALUES (?, ?, ?, ?, ?)
                ON CONFLICT(run_id) DO UPDATE SET
                    passed = excluded.passed,
                    report_json = excluded.report_json,
                    created_at_utc = excluded.created_at_utc,
                    report_digest = excluded.report_digest
                """,
                (run_id, int(passed), raw, now, compute_artifact_hash(report_payload)),
            )

    def incomplete_repairs(self, run_id: str) -> bool:
        """Include the crash window after publication but before patch registration."""
        with self._lock:
            return self._conn.execute(
                """SELECT 1 FROM write_intents i WHERE i.run_id=?
                   AND i.operation IN ('repair','dependent','repair_patch')
                   AND (i.status!='SUCCEEDED' OR (i.patch_required='yes' AND NOT EXISTS (
                       SELECT 1 FROM write_intents p WHERE p.run_id=i.run_id
                       AND p.source_entity=i.source_entity AND p.target_entity=i.target_entity
                       AND p.source_id=i.source_id AND p.operation='repair_patch'
                       AND p.status='SUCCEEDED'))) LIMIT 1""", (run_id,),
            ).fetchone() is not None

    def pending_review(self, run_id: str) -> bool:
        """Keep every reader behind the same source and repair checks."""
        with self._lock:
            if self._pending_repair and self._pending_repair(run_id):
                return True
            if not self._conn.execute(
                "SELECT 1 FROM sqlite_master WHERE name='source_revalidation'"
            ).fetchone():
                return False
            return self.incomplete_repairs(run_id) or self._conn.execute(
                """SELECT 1 FROM source_revalidation WHERE run_id=?
                   UNION ALL SELECT 1 FROM pipeline_runs r JOIN write_intents i
                   ON r.run_id=i.run_id WHERE r.run_id=? AND r.state='QUARANTINE_REVIEW'
                   AND i.operation IN ('repair','dependent','repair_patch') LIMIT 1""",
                (run_id, run_id),
            ).fetchone() is not None

    def has_undo_attempt(self, run_id: str) -> bool:
        """A preflight refusal alone must still allow source and patch revalidation."""
        with self._lock:
            return self._conn.execute(
                """SELECT 1 FROM wal_entries WHERE run_id=? AND
                   (status!='APPLIED' OR undo_evidence IS NOT NULL OR undo_binding IS NOT NULL)
                   UNION ALL SELECT 1 FROM record_states WHERE run_id=? AND status='COMPENSATED'
                   LIMIT 1""", (run_id, run_id),
            ).fetchone() is not None

    def reconciliation_current(self, run_id: str) -> bool:
        """An attempted Undo retires migration parity, even for standalone readers."""
        with self._lock:
            if not self._conn.execute(
                "SELECT 1 FROM sqlite_master WHERE name='pipeline_runs'"
            ).fetchone():
                return True
            row = self._conn.execute(
                "SELECT state,error_detail_json FROM pipeline_runs WHERE run_id=?", (run_id,),
            ).fetchone()
            if row:
                code = json.loads(row[1]).get("code") if row[1] else None
                if row[0] in ("ROLLING_BACK", "ROLLED_BACK") or code in (
                    "ROLLBACK_PARTIAL", "ROLLBACK_BLOCKED",
                ):
                    return False
            return not self.has_undo_attempt(run_id)

    def current_verification(self, run_id: str) -> dict[str, Any] | None:
        """Project current claims without modifying the stored report or its seal."""
        with self._lock:
            if not self.reconciliation_current(run_id):
                return None
            report = self._coverage(run_id)
            if report:
                self._project_numeric(run_id, report)
            return report

    def _project_numeric(self, run_id: str, report: dict[str, Any]) -> None:
        entities = report.get("entities", [])
        sources = {e.get("source_entity") for e in entities if numeric.has_sums(e)}
        try:
            artifact = self.get_gate_artifact(run_id, GateName.SCHEMA_APPROVAL)
            schema = artifact["payload"] if artifact else {}
            configured = {
                m["source_entity"]: m for m in schema.get("mapping", {}).get("entities", [])
                if m.get("numeric_reconcile_fields")
            }
        except (AttributeError, KeyError, TypeError, ValueError):
            numeric.withhold(report, sources, numeric.MISSING)
            return
        sources.update(configured)
        if not sources:
            return
        if not numeric.proven(report):
            numeric.withhold(report, sources, numeric.HISTORICAL)
            report.pop("numeric_evidence_version", None)
            return
        digest = self._conn.execute(
            "SELECT report_digest FROM reconciliation_reports WHERE run_id=?", (run_id,),
        ).fetchone()
        if not digest or digest[0] != compute_artifact_hash(report):
            numeric.withhold(report, sources, numeric.MISSING)
            return
        if not report.get("execution_status"):
            return  # Standalone checks have no migration approvals or settlements.
        if report.get("execution_status") == "INCOMPLETE" or not financial.approved_settlements(
            self._conn, run_id,
        ):
            numeric.withhold(report, sources, numeric.MISSING)
            return
        for entity in entities:
            source = entity["source_entity"]
            if source not in sources:
                continue
            try:
                mapping = EntityMapping.model_validate(configured[source])
                target = schema["target_catalog"]["entities"][mapping.target_entity]
                totals = numeric.retained_totals(
                    self._conn, run_id, mapping, EntitySchema.model_validate(target),
                    entity["expected_target_rows"],
                )
                valid = (
                    totals is not None and mapping.target_entity == entity["target_entity"]
                    and numeric.consistent(entity, mapping, totals)
                )
            except (KeyError, TypeError, ValueError, sqlite3.Error):
                valid = False
            if not valid:
                numeric.withhold(report, {source}, numeric.MISSING)

    def _coverage(self, run_id: str) -> dict[str, Any] | None:
        """Older reports did not distinguish observations from acknowledgements."""
        report = self.get_reconciliation_report(run_id)
        if report and (
            report.get("execution_status") in (None, "COMPLETE")
            or any(e.get("financial_checks") for e in report.get("entities", []))
        ):
            with self._lock:
                if self._execution_gap(run_id):
                    # Keep the accepted policy even if a projection lost its controls.
                    snapshot = financial.latest_snapshot(self._conn, run_id)
                    if snapshot and (saved := execution.read_report(snapshot)):
                        digest = self._conn.execute(
                            "SELECT report_digest FROM reconciliation_reports WHERE run_id=?",
                            (run_id,),
                        ).fetchone()
                        if digest and digest[0] == compute_artifact_hash(saved):
                            report = saved
                    report.update(execution_status="INCOMPLETE", passed=False)
                    for entity in report.get("entities", []):
                        entity.update(execution_status="INCOMPLETE", passed=False)
                        if checks := entity.get("financial_checks"):
                            financial.withhold(checks)
                            for item in (entity, report):
                                if item.get("verification_status") != "FAILED":
                                    item.update(verification_status="UNAVAILABLE")
        if not report or report.get("coverage_version") == 1:
            return report
        # Historical stream counts contain no distinctness evidence. Preserve
        # independent key probes and the original JSON, including known failures.
        contracts = {}
        with self._lock:
            if self._conn.execute(
                "SELECT 1 FROM sqlite_master WHERE name='destination_identities'"
            ).fetchone():
                for name, data in self._conn.execute(
                    "SELECT entity, contract FROM destination_identities WHERE run_id=?", (run_id,)
                ):
                    try:
                        contracts[name] = DestinationIdentity.model_validate_json(data)
                    except ValueError:
                        continue
        legacy = "verification_status" not in report
        unavailable = legacy
        for entity in report.get("entities", []):
            identity = contracts.get(entity.get("target_entity"))
            if legacy or (
                entity.get("passed") and (
                    not identity or not identity.legacy_coverage(
                        entity.get("actual_target_rows") or 0,
                        numeric=bool(entity.get("target_numeric_sums")),
                    )
                )
            ):
                unavailable = True
                entity.update(
                    passed=False, verification_status="UNAVAILABLE",
                    actual_target_rows=None, target_numeric_sums={}, orphaned_fk_count=0,
                )
                entity.setdefault("notes", []).append("Historical identity coverage unavailable.")
        if unavailable and report.get("verification_status") != "FAILED":
            report.update(passed=False, verification_status="UNAVAILABLE")
        return report

    def get_reconciliation_report(self, run_id: str) -> dict[str, Any] | None:
        """Keep the migration snapshot intact but withhold it during repair."""
        with self._lock:
            if self.pending_review(run_id):
                return None
            row = self._conn.execute(
                "SELECT report_json FROM reconciliation_reports WHERE run_id = ?",
                (run_id,),
            ).fetchone()
        if row is None:
            return None
        return execution.read_report(row[0])
