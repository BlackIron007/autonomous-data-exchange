"""SQLite-backed HITL audit ledger for gate decisions and reconciliation reports."""

from __future__ import annotations

import json
import sqlite3
import threading
from collections.abc import Callable
from datetime import UTC, datetime
from typing import Any

from gtadx.connectors.identity import DestinationIdentity
from gtadx.engine import financial
from gtadx.engine.execution import historical_gap
from gtadx.hitl.gates import GateDecisionType, GateName, HITLDecision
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
        self._execution_gap = execution_gap or (lambda run: historical_gap(conn, run))
        self._lock = lock or threading.RLock()
        self._init_tables()

    def _init_tables(self) -> None:
        with self._lock:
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
                    run_id TEXT NOT NULL,
                    created_at_utc TEXT NOT NULL,
                    report_json TEXT NOT NULL,
                    PRIMARY KEY(run_id, created_at_utc)
                );

                CREATE TABLE IF NOT EXISTS reconciliation_reports (
                    run_id TEXT PRIMARY KEY,
                    passed INTEGER NOT NULL,
                    report_json TEXT NOT NULL,
                    created_at_utc TEXT NOT NULL
                );
                """
            )
            self._conn.commit()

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
        with self._lock, self._conn:
            if any(e.get("financial_checks") for e in report_payload.get("entities", [])):
                self._conn.execute(
                    "INSERT INTO financial_snapshots VALUES (?,?,?)",
                    (run_id, now, json.dumps(report_payload, default=str)),
                )
            self._conn.execute(
                """
                INSERT INTO reconciliation_reports (run_id, passed, report_json, created_at_utc)
                VALUES (?, ?, ?, ?)
                ON CONFLICT(run_id) DO UPDATE SET
                    passed = excluded.passed,
                    report_json = excluded.report_json,
                    created_at_utc = excluded.created_at_utc
                """,
                (run_id, 1 if passed else 0, json.dumps(report_payload, default=str), now),
            )
            self._conn.commit()

    def current_verification(self, run_id: str) -> dict[str, Any] | None:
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
                    if snapshot:
                        report = strict_json(snapshot)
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
            if self._pending_repair and self._pending_repair(run_id):
                return None
            row = self._conn.execute(
                "SELECT report_json FROM reconciliation_reports WHERE run_id = ?",
                (run_id,),
            ).fetchone()
        if row is None:
            return None
        return dict(json.loads(row[0]))
