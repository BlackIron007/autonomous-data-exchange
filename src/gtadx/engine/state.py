"""Durable SQLite ledger for key_map crosswalks, record states, checkpoints, and WAL."""

from __future__ import annotations

import hashlib
import json
import sqlite3
import threading
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum
from itertools import batched, groupby
from pathlib import Path
from typing import Any

from pydantic import BaseModel

from gtadx.connectors.base import (
    CompensationReceipt,
    WriteEffect,
    WriteOperationResult,
    check_atomic_results,
    graph_namespace,
    uncertain_write,
)
from gtadx.connectors.identity import DestinationIdentity, active_destination
from gtadx.engine import execution, financial, numeric
from gtadx.engine.events import RunEvent, RunEventType
from gtadx.hitl.gates import RunState, compute_artifact_hash
from gtadx.hitl.ledger import HITLLedger
from gtadx.strict_json import strict_json


@dataclass(frozen=True)
class WriteIntent:
    """Each canonical ID plus the scope identifies one logical write across batches."""

    run_id: str
    source_entity: str
    target_entity: str
    operation: str
    source_ids: tuple[str, ...]
    migration_digests: dict[str, str] | None = None
    financial_policy: str | None = None
    numeric_policy: str | None = None

    @property
    def scope(self) -> tuple[str, str, str, str]:
        return self.run_id, self.source_entity, self.target_entity, self.operation


@dataclass(frozen=True)
class WriteBatch:
    """The canonical inputs and lineage needed to publish one entity's results."""

    intent: WriteIntent
    payloads: dict[str, dict[str, Any]]
    aliases: dict[str, list[str]]


@dataclass(frozen=True)
class RepairEvidence:
    """Registration and settlement must agree on the exact approved operation."""

    approval: str
    inputs: dict[str, str]
    digests: dict[str, str]
    patches: set[str]

    def fields(self, sid: str) -> tuple[str, str, str, str]:
        return (
            self.approval, self.inputs[sid], self.digests[sid],
            "yes" if sid in self.patches else "no",
        )


@dataclass(frozen=True)
class WriteGroup:
    """One atomic operation, independent of traversal, chunk and response order."""

    batches: tuple[WriteBatch, ...]
    relationships: tuple[tuple[str, ...], ...] = ()

    @staticmethod
    def identity(entities: Iterable[str]) -> str:
        return hashlib.sha256(json.dumps(sorted(entities)).encode()).hexdigest()

    @property
    def group_id(self) -> str:
        return self.identity({b.intent.target_entity for b in self.batches})

    @staticmethod
    def reference(source: str, sid: str, shared: bool) -> str:
        if not shared:
            return sid
        return f"{graph_namespace(source)}_{hashlib.sha256(sid.encode()).hexdigest()}"

    def expected(self) -> dict[str, tuple[str, ...]]:
        """Connector receipts are keyed by target and reference, ledger rows by source."""
        targets: dict[str, list[WriteIntent]] = {}
        for batch in self.batches:
            targets.setdefault(batch.intent.target_entity, []).append(batch.intent)
        return {
            entity: tuple(
                self.reference(i.source_entity, sid, len(intents) > 1)
                for i in intents for sid in i.source_ids
            )
            for entity, intents in targets.items()
        }

    @property
    def run_id(self) -> str:
        return self.batches[0].intent.run_id

    def digest(self) -> str:
        digest = hashlib.sha256()
        if self.relationships:
            digest.update(json.dumps(sorted(self.relationships)).encode())
        sources: set[str] = set()
        seen: set[tuple[str, str]] = set()
        for batch in sorted(self.batches, key=lambda b: b.intent.scope):
            intent = batch.intent
            if (
                intent.run_id != self.run_id or intent.source_entity in sources
                or len(intent.source_ids) != len(batch.payloads)
                or set(intent.source_ids) != batch.payloads.keys()
            ):
                raise ValueError("Invalid atomic membership")
            sources.add(intent.source_entity)
            digest.update(json.dumps(intent.scope).encode())
            if intent.financial_policy:
                digest.update(intent.financial_policy.encode())
            for sid in sorted(intent.source_ids):
                aliases = sorted(set(batch.aliases.get(sid, [])) | {sid})
                for alias in aliases:
                    key = (intent.source_entity, alias)
                    if key in seen:
                        raise ValueError("Overlapping atomic membership")
                    seen.add(key)
                row = batch.payloads[sid]
                if not sid.strip() or str(row["__source_id"]) != sid:
                    raise ValueError("Invalid atomic source ID")
                digest.update(json.dumps(
                    [sid, aliases, row], sort_keys=True,
                    default=lambda v: [type(v).__name__, str(v)],
                ).encode())
        return digest.hexdigest()


class RecordStatus(StrEnum):
    """Per-record execution and quarantine lifecycle states."""

    PENDING = "PENDING"
    SUCCEEDED = "SUCCEEDED"
    REJECTED = "REJECTED"
    BLOCKED_ON_PARENT = "BLOCKED_ON_PARENT"
    QUARANTINED = "QUARANTINED"
    COMPENSATED = "COMPENSATED"


class WALAction(StrEnum):
    """Persist outcomes in the existing TEXT column. INSERT is legacy intent only."""

    INSERT = "INSERT"
    CREATED = "CREATED"
    UPDATED = "UPDATED"
    UNKNOWN = "UNKNOWN"
    UNRESOLVED = "UNRESOLVED"
    PATCH_CYCLE_FK = "PATCH_CYCLE_FK"

    @classmethod
    def _missing_(cls, value: object) -> WALAction:
        return cls.UNKNOWN

    @classmethod
    def from_write(cls, result: WriteOperationResult) -> WALAction:
        if result.status == "UNCERTAIN":
            return cls.UNRESOLVED
        effect = getattr(result, "effect", WriteEffect.UNKNOWN)
        if result.status == "SUCCEEDED" and (result.target_id or "").strip():
            if effect == WriteEffect.CREATED:
                return cls.CREATED
            if effect == WriteEffect.UPDATED:
                return cls.UPDATED
        return cls.UNKNOWN


class WALEntry(BaseModel):
    """Single WAL record enabling reverse-dependency compensating rollback."""

    id: int
    run_id: str
    seq_no: int
    action: WALAction
    target_entity: str
    target_id: str
    source_id: str
    patch_fields: dict[str, Any]
    status: str
    undo_evidence: str | None = None
    address_binding: str | None = None
    source_entity: str | None = None
    legacy_source: str | None = None

    @property
    def owner(self) -> str | None:
        return self.source_entity or self.legacy_source

    def undo_binding(self, evidence: str) -> str:
        return compute_artifact_hash([
            self.id, self.run_id, self.seq_no, self.action.value, self.target_entity,
            self.target_id, self.source_id, self.patch_fields, self.address_binding, evidence,
        ])


def _patch_fields(raw: str) -> dict[str, Any]:
    """Invalid evidence must block Undo without modifying the stored bytes."""
    try:
        fields = strict_json(raw)
    except (TypeError, ValueError):
        return {}
    return fields if isinstance(fields, dict) else {}


def _patch_binding(
    scope: tuple[str, str, str, str], sid: str, digest: str,
    seq: int, selector: str, fields: dict[str, Any],
) -> str:
    return compute_artifact_hash([scope, sid, digest, seq, selector, fields])


def rollback_blocker(entries: list[WALEntry], dispatching: int = 0) -> dict[str, str] | None:
    """Validate the entire pending set, including ownership of every cycle patch."""
    creations = {
        (e.target_entity, e.target_id, e.source_id): e
        for e in entries
        if e.action == WALAction.CREATED and e.target_entity.strip() and e.target_id.strip()
    }
    updated = unknown = legacy = unsafe_patches = 0
    unresolved = dispatching
    seen_creations: set[tuple[str, str]] = set()
    for entry in entries:
        creation = creations.get((entry.target_entity, entry.target_id, entry.source_id))
        if entry.action == WALAction.CREATED and creation is not None:
            key = (entry.target_entity, entry.target_id)
            if key in seen_creations:
                unresolved += 1
            seen_creations.add(key)
            continue
        if entry.action == WALAction.PATCH_CYCLE_FK:
            # An older single-source creation may lack a namespace. Shared runs
            # additionally require scoped publication evidence in rollback_preflight.
            if (
                not creation or creation.seq_no >= entry.seq_no or not entry.patch_fields
                or (creation.owner is not None and creation.owner != entry.owner)
            ):
                unsafe_patches += 1
        elif entry.action == WALAction.UPDATED:
            updated += 1
        elif entry.action == WALAction.INSERT:
            legacy += 1
        elif entry.action == WALAction.UNRESOLVED:
            unresolved += 1
        else:
            unknown += 1
    if not (updated or unknown or legacy or unsafe_patches or unresolved):
        return None
    fix = (
        "Review destination IDs and relationships against a backup or audit history "
        "with the destination administrator. Restore changes manually."
    )
    return {
        "code": "ROLLBACK_BLOCKED",
        "title": "Automatic Undo blocked",
        "plain_english_reason": (
            "Some records were updated or could not be verified as new. "
            "Undo made no changes in this attempt. " + fix
        ),
        "suggested_fix": fix,
        "technical_detail": (
            f"Updated: {updated}, unknown: {unknown}, legacy inserts: {legacy}, "
            f"unverified relationship patches: {unsafe_patches}, unresolved writes: {unresolved}."
        ),
    }


class StateStore:
    """Durable SQLite state store managing runs, key_map, record states, and WAL."""

    def __init__(self, db_path: Path | str = ":memory:") -> None:
        if isinstance(db_path, Path):
            db_path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self.conn = sqlite3.connect(str(db_path), timeout=30.0, check_same_thread=False)
        self.conn.row_factory = sqlite3.Row
        self._history_version: tuple[int, int] | None = None
        self._history_gaps: dict[str, bool] = {}
        with self._lock:
            self.conn.execute("PRAGMA journal_mode=WAL;")
            self.conn.execute("PRAGMA synchronous=FULL;")
            self.conn.execute("PRAGMA busy_timeout=5000;")
            self._init_schema()
            self.ledger = HITLLedger(
                self.conn, lock=self._lock, execution_gap=self.execution_gap,
            )

    def _init_schema(self) -> None:
        with self._lock:
            self.conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS pipeline_runs (
                    run_id TEXT PRIMARY KEY,
                    session_id TEXT NOT NULL DEFAULT 'default',
                    state TEXT NOT NULL,
                    source_name TEXT NOT NULL,
                    target_name TEXT NOT NULL,
                    error_detail_json TEXT,
                    created_at_utc TEXT NOT NULL,
                    updated_at_utc TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS key_map (
                    run_id TEXT NOT NULL,
                    source_entity TEXT NOT NULL,
                    source_id TEXT NOT NULL,
                    target_entity TEXT NOT NULL,
                    target_id TEXT NOT NULL,
                    is_canonical INTEGER NOT NULL DEFAULT 1,
                    merged_into_source_id TEXT NOT NULL,
                    PRIMARY KEY (run_id, source_entity, source_id)
                );

                CREATE TABLE IF NOT EXISTS record_states (
                    run_id TEXT NOT NULL,
                    entity TEXT NOT NULL,
                    source_id TEXT NOT NULL,
                    status TEXT NOT NULL,
                    target_id TEXT,
                    error_message TEXT,
                    payload_json TEXT NOT NULL DEFAULT '{}',
                    heal_attempt INTEGER NOT NULL DEFAULT 0,
                    updated_at_utc TEXT NOT NULL,
                    PRIMARY KEY (run_id, entity, source_id)
                );

                CREATE TABLE IF NOT EXISTS run_events (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    run_id TEXT NOT NULL,
                    seq_no INTEGER NOT NULL,
                    event_type TEXT NOT NULL,
                    payload_json TEXT NOT NULL DEFAULT '{}',
                    timestamp_utc TEXT NOT NULL
                );

                CREATE INDEX IF NOT EXISTS idx_run_events_run_seq
                    ON run_events (run_id, seq_no);

                CREATE TABLE IF NOT EXISTS write_intents (
                    run_id TEXT NOT NULL,
                    source_entity TEXT NOT NULL,
                    target_entity TEXT NOT NULL,
                    operation TEXT NOT NULL,
                    source_id TEXT NOT NULL,
                    status TEXT NOT NULL CHECK (
                        status IN ('DISPATCHING','SUCCEEDED','REJECTED','UNCERTAIN')
                    ),
                    PRIMARY KEY (run_id, source_entity, target_entity, operation, source_id)
                ) WITHOUT ROWID;
                CREATE INDEX IF NOT EXISTS idx_dispatching ON write_intents(run_id)
                    WHERE status='DISPATCHING';

                CREATE TABLE IF NOT EXISTS destination_identities (
                    run_id TEXT NOT NULL, entity TEXT NOT NULL, contract TEXT NOT NULL,
                    PRIMARY KEY(run_id, entity)
                );
                CREATE TABLE IF NOT EXISTS wal_entries (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    run_id TEXT NOT NULL,
                    seq_no INTEGER NOT NULL,
                    action TEXT NOT NULL,
                    target_entity TEXT NOT NULL,
                    target_id TEXT NOT NULL,
                    source_id TEXT NOT NULL,
                    patch_fields_json TEXT NOT NULL DEFAULT '{}',
                    status TEXT NOT NULL DEFAULT 'APPLIED'
                );

                CREATE INDEX IF NOT EXISTS idx_wal_sequence ON wal_entries(run_id, seq_no);
                CREATE INDEX IF NOT EXISTS idx_missing_identity ON wal_entries(run_id)
                    WHERE action='UNKNOWN' AND target_id='' AND status='APPLIED';
                CREATE INDEX IF NOT EXISTS idx_unresolved ON wal_entries(run_id)
                    WHERE action='UNRESOLVED' AND status='APPLIED';
                CREATE INDEX IF NOT EXISTS idx_mapping_destination
                    ON key_map(run_id, target_entity, target_id);

                CREATE TABLE IF NOT EXISTS hygiene_lineage (
                    run_id TEXT NOT NULL,
                    entity TEXT NOT NULL,
                    golden_source_id TEXT NOT NULL,
                    merged_source_id TEXT NOT NULL,
                    PRIMARY KEY (run_id, entity, merged_source_id)
                );

                CREATE TABLE IF NOT EXISTS repair_alternates (
                    run_id TEXT NOT NULL, entity TEXT NOT NULL, field TEXT NOT NULL,
                    reference TEXT NOT NULL, source_id TEXT NOT NULL,
                    PRIMARY KEY(run_id,entity,field,reference,source_id)
                ) WITHOUT ROWID;

                CREATE TABLE IF NOT EXISTS checkpoints (
                    run_id TEXT NOT NULL,
                    entity TEXT NOT NULL,
                    cursor_value TEXT NOT NULL,
                    updated_at_utc TEXT NOT NULL,
                    PRIMARY KEY (run_id, entity)
                );
                """
            )
            cols = {
                str(r["name"])
                for r in self.conn.execute("PRAGMA table_info(pipeline_runs)").fetchall()
            }
            if "session_id" not in cols:
                self.conn.execute(
                    "ALTER TABLE pipeline_runs "
                    "ADD COLUMN session_id TEXT NOT NULL DEFAULT 'default'"
                )
            if "error_detail_json" not in cols:
                self.conn.execute(
                    "ALTER TABLE pipeline_runs ADD COLUMN error_detail_json TEXT"
                )
            if "repair_issue" not in {
                r["name"] for r in self.conn.execute("PRAGMA table_info(record_states)")
            }:
                self.conn.execute("ALTER TABLE record_states ADD COLUMN repair_issue TEXT")
            columns = {r["name"] for r in self.conn.execute("PRAGMA table_info(write_intents)")}
            for column in (
                "group_id", "group_digest", "patch_digest", "patch_issue", "patch_binding",
                "repair_approval", "repair_input", "repair_digest", "repair_binding",
                "patch_required", "migration_digest",
            ):
                if column not in columns:
                    self.conn.execute(f"ALTER TABLE write_intents ADD COLUMN {column} TEXT")
            if "source_entity" not in {
                r["name"] for r in self.conn.execute("PRAGMA table_info(wal_entries)")
            }:
                self.conn.execute("ALTER TABLE wal_entries ADD COLUMN source_entity TEXT")
            # Old receipts have no source column. Infer only a unique canonical publication
            # for this exact key, leaving the original signed bytes unchanged.
            self.conn.execute(
                """CREATE VIEW IF NOT EXISTS scoped_wal AS
                   SELECT w.*, COALESCE(w.source_entity, (
                     SELECT MIN(k.source_entity) FROM key_map k
                     WHERE k.run_id=w.run_id AND k.target_entity=w.target_entity
                       AND k.target_id=w.target_id AND k.source_id=w.source_id
                       AND k.is_canonical=1 HAVING COUNT(*)=1
                   )) AS owner FROM wal_entries w"""
            )
            if "address_binding" not in {
                r["name"] for r in self.conn.execute("PRAGMA table_info(wal_entries)")
            }:
                self.conn.execute("ALTER TABLE wal_entries ADD COLUMN address_binding TEXT")
            if "undo_evidence" not in {
                r["name"] for r in self.conn.execute("PRAGMA table_info(wal_entries)")
            }:
                with self.conn:
                    self.conn.execute("SAVEPOINT upgrade_undo")
                    self.conn.execute("ALTER TABLE wal_entries ADD COLUMN undo_evidence TEXT")
                    self.conn.execute("ALTER TABLE wal_entries ADD COLUMN undo_binding TEXT")
                    # An interrupted legacy attempt may have sent any pending member.
                    self.conn.execute(
                        """UPDATE wal_entries SET undo_evidence='UNCERTAIN'
                           WHERE status='APPLIED' AND run_id IN (
                               SELECT run_id FROM pipeline_runs
                               WHERE state IN ('ROLLING_BACK','ROLLED_BACK')
                               OR error_detail_json LIKE '%ROLLBACK_PARTIAL%')"""
                    )
                    self.conn.execute("RELEASE upgrade_undo")
            self.conn.execute(
                """CREATE INDEX IF NOT EXISTS idx_undo_attempt ON wal_entries(run_id)
                   WHERE status!='APPLIED' OR undo_evidence IS NOT NULL
                      OR undo_binding IS NOT NULL"""
            )
            if "patch_origin" not in {
                r["name"] for r in self.conn.execute("PRAGMA table_info(wal_entries)")
            }:
                self.conn.execute("ALTER TABLE wal_entries ADD COLUMN patch_origin TEXT")
            self.conn.execute(
                """CREATE INDEX IF NOT EXISTS idx_write_group ON write_intents(run_id, group_id)
                   WHERE group_id IS NOT NULL"""
            )
            self.conn.execute(
                """CREATE INDEX IF NOT EXISTS idx_cycle_patch ON write_intents(run_id,target_entity)
                   WHERE operation='cycle_patch'"""
            )
            self.conn.execute(
                """CREATE INDEX IF NOT EXISTS idx_repair ON write_intents(run_id)
                   WHERE operation IN ('repair','dependent','repair_patch')"""
            )
            # A v3 ledger can have both tables and still have lost alternate
            # observations. Fence its publications before any recovery operation.
            if self.conn.execute("PRAGMA user_version").fetchone()[0] < 4 or self.conn.execute(
                """SELECT count(*) FROM sqlite_master WHERE type='table'
                   AND name IN ('source_revalidation','source_hold_counts')"""
            ).fetchone()[0] != 2:
                with self.conn:
                    self.conn.execute("SAVEPOINT upgrade_sources")
                    self.conn.execute(
                        """CREATE TABLE IF NOT EXISTS source_revalidation (
                           run_id TEXT NOT NULL, entity TEXT NOT NULL,
                           PRIMARY KEY(run_id,entity)) WITHOUT ROWID"""
                    )
                    self.conn.execute(
                        """CREATE TABLE IF NOT EXISTS source_hold_counts (
                           run_id TEXT NOT NULL, entity TEXT NOT NULL, extra INTEGER NOT NULL,
                           PRIMARY KEY(run_id,entity)) WITHOUT ROWID"""
                    )
                    self.conn.execute(
                        """INSERT OR IGNORE INTO source_revalidation
                           SELECT run_id,source_entity FROM write_intents
                           UNION SELECT run_id,entity FROM record_states"""
                    )
                    self.conn.execute(
                        """UPDATE pipeline_runs SET state='QUARANTINE_REVIEW'
                           WHERE state='COMPLETED' AND run_id IN
                             (SELECT run_id FROM source_revalidation)"""
                    )
                    self.conn.execute("PRAGMA user_version=4")
                    self.conn.execute("RELEASE upgrade_sources")
            self.conn.commit()
            self._upgrade_creation_claims()

    def _upgrade_creation_claims(self) -> None:
        """Build the lookup index and invalidate old contradictions in one transaction."""
        if self.conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='index' AND name='idx_wal_destination'"
        ).fetchone():
            return
        with self.conn:
            self.conn.execute("BEGIN IMMEDIATE")
            self.conn.execute(
                """CREATE INDEX IF NOT EXISTS idx_wal_destination ON wal_entries
                   (run_id, target_entity, target_id, action, status, source_id)"""
            )
            conflicts = self.conn.execute(
                """SELECT run_id, target_entity, target_id FROM wal_entries
                   WHERE action='CREATED' AND status='APPLIED'
                   GROUP BY run_id, target_entity, target_id HAVING COUNT(*)>1
                   ORDER BY run_id, target_entity"""
            ).fetchall()
            for (run_id, entity), rows in groupby(conflicts, key=lambda row: row[:2]):
                for ids in batched((row[2] for row in rows), 900):
                    self._revoke_claims(run_id, entity, ids)

    def upsert_run(
        self,
        *,
        run_id: str,
        state: RunState,
        source_name: str,
        target_name: str,
        session_id: str | None = None,
        error_detail: dict[str, Any] | None = None,
        clear_error_detail: bool = False,
    ) -> None:
        now = datetime.now(UTC).isoformat()
        explicit_session = session_id.strip() if session_id and session_id.strip() else None
        insert_session = explicit_session or "default"
        err_json = json.dumps(error_detail, default=str) if error_detail is not None else None
        with self._lock:
            if clear_error_detail:
                self.conn.execute(
                    """
                    INSERT INTO pipeline_runs
                        (run_id, session_id, state, source_name, target_name,
                         error_detail_json, created_at_utc, updated_at_utc)
                    VALUES (?, ?, ?, ?, ?, NULL, ?, ?)
                    ON CONFLICT(run_id) DO UPDATE SET
                        state = excluded.state,
                        session_id = COALESCE(?, pipeline_runs.session_id),
                        error_detail_json = NULL,
                        updated_at_utc = excluded.updated_at_utc
                    """,
                    (
                        run_id,
                        insert_session,
                        state.value,
                        source_name,
                        target_name,
                        now,
                        now,
                        explicit_session,
                    ),
                )
            else:
                self.conn.execute(
                    """
                    INSERT INTO pipeline_runs
                        (run_id, session_id, state, source_name, target_name,
                         error_detail_json, created_at_utc, updated_at_utc)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(run_id) DO UPDATE SET
                        state = excluded.state,
                        session_id = COALESCE(?, pipeline_runs.session_id),
                        error_detail_json = COALESCE(
                            excluded.error_detail_json, pipeline_runs.error_detail_json
                        ),
                        updated_at_utc = excluded.updated_at_utc
                    """,
                    (
                        run_id,
                        insert_session,
                        state.value,
                        source_name,
                        target_name,
                        err_json,
                        now,
                        now,
                        explicit_session,
                    ),
                )
            self.conn.commit()

    def set_run_session(self, run_id: str, session_id: str) -> None:
        with self._lock:
            self.conn.execute(
                "UPDATE pipeline_runs SET session_id = ? WHERE run_id = ?",
                (session_id, run_id),
            )
            self.conn.commit()

    def get_run_session_id(self, run_id: str) -> str | None:
        with self._lock:
            row = self.conn.execute(
                "SELECT session_id FROM pipeline_runs WHERE run_id = ?",
                (run_id,),
            ).fetchone()
        return str(row["session_id"]) if row else None

    def get_run_state(self, run_id: str) -> RunState | None:
        with self._lock:
            row = self.conn.execute(
                "SELECT state FROM pipeline_runs WHERE run_id = ?",
                (run_id,),
            ).fetchone()
        return self._reported_state(run_id, row["state"]) if row else None

    def data_version(self) -> tuple[int, int]:
        """Observe both changes on this connection and commits by other writers."""
        with self._lock:
            return self.conn.total_changes, self.conn.execute("PRAGMA data_version").fetchone()[0]

    def execution_gap(self, run_id: str) -> bool:
        """Reuse one bulk evidence check across projections until either writer changes data."""
        with self._lock:
            if self.conn.in_transaction:
                return execution.historical_gap(self.conn, run_id)
            version = self.data_version()
            if version != self._history_version:
                self._history_gaps.clear()
                self._history_version = version
            if run_id not in self._history_gaps:
                self._history_gaps[run_id] = execution.historical_gap(self.conn, run_id)
            return self._history_gaps[run_id]

    def _reported_state(self, run_id: str, state: str) -> RunState:
        if state == RunState.COMPLETED and self.execution_gap(run_id):
            return RunState.FAILED
        if state == RunState.ROLLED_BACK and self.undo_blocker(run_id):
            return RunState.FAILED
        return RunState(state)

    def get_run_info(self, run_id: str) -> dict[str, Any] | None:
        with self._lock:
            row = self.conn.execute(
                "SELECT run_id, session_id, state, source_name, target_name, error_detail_json "
                "FROM pipeline_runs WHERE run_id = ?",
                (run_id,),
            ).fetchone()
        if not row:
            return None
        out = dict(row)
        raw_err = out.pop("error_detail_json", None)
        out["error_detail"] = json.loads(raw_err) if raw_err else None
        if out["state"] == RunState.COMPLETED and self._reported_state(
            run_id, out["state"],
        ) == RunState.FAILED:
            out.update(state=RunState.FAILED.value, error_detail=execution.failure_detail())
        return out

    def get_run_failure_detail(self, run_id: str) -> dict[str, Any] | None:
        info = self.get_run_info(run_id)
        if not info:
            return None
        detail = info.get("error_detail")
        return dict(detail) if isinstance(detail, dict) else None

    def list_runs(self, *, session_id: str | None = None) -> list[dict[str, Any]]:
        with self._lock:
            if session_id is None:
                rows = self.conn.execute(
                    """
                    SELECT run_id, session_id, state, source_name, target_name,
                           created_at_utc, updated_at_utc
                    FROM pipeline_runs
                    ORDER BY updated_at_utc DESC
                    """
                ).fetchall()
            else:
                rows = self.conn.execute(
                    """
                    SELECT run_id, session_id, state, source_name, target_name,
                           created_at_utc, updated_at_utc
                    FROM pipeline_runs
                    WHERE session_id = ?
                    ORDER BY updated_at_utc DESC
                    """,
                    (session_id,),
                ).fetchall()
        return [
            {**r, "state": self._reported_state(r["run_id"], r["state"]).value} for r in rows
        ]

    def record_hygiene_lineage(
        self,
        *,
        run_id: str,
        entity: str,
        golden_to_merged: dict[str, list[str]],
    ) -> None:
        rows_to_write: list[tuple[str, str, str, str]] = []
        for golden_id, merged_ids in golden_to_merged.items():
            g_str = str(golden_id)
            if len(merged_ids) <= 1 and (not merged_ids or str(merged_ids[0]) == g_str):
                continue
            for sid in merged_ids:
                rows_to_write.append((run_id, entity, g_str, str(sid)))
        # Each materialization supplies a complete snapshot, including when
        # revalidation withdraws the last alias of a formerly approved merge.
        with self._lock, self.conn:
            self.conn.execute(
                "DELETE FROM hygiene_lineage WHERE run_id=? AND entity=?", (run_id, entity),
            )
            self.conn.executemany(
                """
                INSERT INTO hygiene_lineage
                    (run_id, entity, golden_source_id, merged_source_id)
                VALUES (?, ?, ?, ?)
                ON CONFLICT(run_id, entity, merged_source_id) DO UPDATE SET
                    golden_source_id = excluded.golden_source_id
                """,
                rows_to_write,
            )

    def get_hygiene_lineage_map(self, run_id: str, entity: str) -> dict[str, str]:
        with self._lock:
            rows = self.conn.execute(
                """
                SELECT merged_source_id, golden_source_id FROM hygiene_lineage
                WHERE run_id = ? AND entity = ?
                """,
                (run_id, entity),
            ).fetchall()
        return {str(r["merged_source_id"]): str(r["golden_source_id"]) for r in rows}

    def resolve_golden_source_id(self, run_id: str, entity: str, source_id: str) -> str:
        with self._lock:
            row = self.conn.execute(
                """
                SELECT golden_source_id FROM hygiene_lineage
                WHERE run_id = ? AND entity = ? AND merged_source_id = ?
                """,
                (run_id, entity, str(source_id)),
            ).fetchone()
        return str(row["golden_source_id"]) if row else str(source_id)

    def get_merged_source_ids(self, run_id: str, entity: str, golden_source_id: str) -> list[str]:
        with self._lock:
            rows = self.conn.execute(
                """
                SELECT merged_source_id FROM hygiene_lineage
                WHERE run_id = ? AND entity = ? AND golden_source_id = ?
                """,
                (run_id, entity, str(golden_source_id)),
            ).fetchall()
        merged = [str(r["merged_source_id"]) for r in rows]
        return merged if merged else [str(golden_source_id)]

    def put_key_mapping(
        self,
        *,
        run_id: str,
        source_entity: str,
        source_ids: list[str],
        golden_source_id: str,
        target_entity: str,
        target_id: str,
    ) -> None:
        """Persist target_id for the Golden source_id and every merged duplicate source_id."""
        with self._lock:
            for sid in source_ids:
                self.conn.execute(
                    """
                    INSERT INTO key_map
                        (run_id, source_entity, source_id, target_entity, target_id,
                         is_canonical, merged_into_source_id)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(run_id, source_entity, source_id) DO UPDATE SET
                        target_id = excluded.target_id,
                        is_canonical = excluded.is_canonical,
                        merged_into_source_id = excluded.merged_into_source_id
                    """,
                    (
                        run_id,
                        source_entity,
                        str(sid),
                        target_entity,
                        str(target_id),
                        1 if str(sid) == str(golden_source_id) else 0,
                        str(golden_source_id),
                    ),
                )
            self.conn.commit()

    def put_key_mappings_bulk(
        self,
        *,
        run_id: str,
        entries: list[tuple[str, list[str], str, str, str]],
    ) -> None:
        """Persist batches of mapped keys (source_entity, source_ids, golden, target, target_id)."""
        with self._lock, self.conn:
            self._put_key_mappings_bulk(run_id=run_id, entries=entries)

    def _put_key_mappings_bulk(
        self,
        *,
        run_id: str,
        entries: list[tuple[str, list[str], str, str, str]],
    ) -> None:
        if not entries:
            return
        rows_to_write: list[tuple[str, str, str, str, str, int, str]] = []
        for src_ent, src_ids, golden_sid, tgt_ent, tgt_id in entries:
            g_str = str(golden_sid)
            t_str = str(tgt_id)
            for sid in src_ids:
                s_str = str(sid)
                rows_to_write.append(
                    (run_id, src_ent, s_str, tgt_ent, t_str, 1 if s_str == g_str else 0, g_str)
                )
        self.conn.executemany(
            """
            INSERT INTO key_map
                (run_id, source_entity, source_id, target_entity, target_id,
                 is_canonical, merged_into_source_id)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(run_id, source_entity, source_id) DO UPDATE SET
                target_id = excluded.target_id,
                is_canonical = excluded.is_canonical,
                merged_into_source_id = excluded.merged_into_source_id
            """,
            rows_to_write,
        )

    def require_source_check(self, run_id: str, entity: str) -> None:
        """Fence previous evidence durably before replacing a retained source stage."""
        with self._lock, self.conn:
            self.conn.execute(
                """INSERT OR IGNORE INTO source_revalidation
                   SELECT ?,? WHERE EXISTS (
                     SELECT 1 FROM record_states WHERE run_id=? AND entity=?
                   ) OR EXISTS (
                     SELECT 1 FROM write_intents WHERE run_id=? AND source_entity=?
                   )""",
                (run_id, entity) * 3,
            )

            # Blocked rows have no dispatch intent. Their old projected payload
            # is executable at Gate 4 only if the new pass supplies it again.
            self.conn.execute(
                """UPDATE record_states SET payload_json='{}'
                   WHERE run_id=? AND entity=? AND status='BLOCKED_ON_PARENT'
                     AND heal_attempt=0""",
                (run_id, entity),
            )

    def pending_sources(self, run_id: str) -> set[str]:
        with self._lock:
            return {r[0] for r in self.conn.execute(
                "SELECT entity FROM source_revalidation WHERE run_id=?", (run_id,),
            )}

    def finish_source_check(self, run_id: str, entity: str) -> None:
        """Only after all prior attempts have matched or become individually uncertain."""
        with self._lock, self.conn:
            self.conn.execute(
                "DELETE FROM source_revalidation WHERE run_id=? AND entity=?", (run_id, entity),
            )

    def verified_parent_keys(
        self, run_id: str, source_entity: str, target_entity: str,
    ) -> dict[str, str]:
        """Only release canonical keys corroborated by successful parent publication."""
        with self._lock:
            rows = self.conn.execute(
                """SELECT k.source_id, k.target_id, d.contract FROM key_map k
                   LEFT JOIN destination_identities d
                     ON d.run_id=k.run_id AND d.entity=k.target_entity
                   JOIN record_states r ON r.run_id=k.run_id AND r.entity=k.source_entity
                     AND r.source_id=k.source_id AND r.target_id=k.target_id
                   JOIN write_intents i ON i.run_id=k.run_id AND i.source_entity=k.source_entity
                     AND i.target_entity=k.target_entity AND i.source_id=k.source_id
                   WHERE k.run_id=? AND k.source_entity=? AND k.target_entity=?
                     AND NOT EXISTS (SELECT 1 FROM source_revalidation v
                                     WHERE v.run_id=k.run_id AND v.entity=k.source_entity)
                     AND k.is_canonical=1 AND k.merged_into_source_id=k.source_id
                     AND r.status='SUCCEEDED' AND i.status='SUCCEEDED'
                     AND (i.operation='migration' OR
                         (i.operation IN ('repair','dependent')
                          AND i.repair_binding IS NOT NULL AND i.repair_digest IS NOT NULL
                          AND i.repair_approval IS NOT NULL AND r.heal_attempt=1))""",
                (run_id, source_entity, target_entity),
            )
            accepts = None
            published = {}
            for sid, key, contract in rows:
                if contract and accepts is None:
                    identity = DestinationIdentity.model_validate_json(contract)
                    if identity.ambiguous_receipts:
                        return {}
                    accepts = identity.accepts
                if sid.strip() and key.strip() and (accepts is None or accepts(key)):
                    published[sid] = key
            return published

    def published_lineage(
        self, run_id: str, source: str, target: str, keys: dict[str, str],
        *, merges: dict[str, list[str]] | None = None,
    ) -> dict[str, str]:
        """Corroborate merged aliases, including runs restored from a staged approval."""
        approved = self.get_hygiene_lineage_map(run_id, source)
        if merges is not None:
            current = {sid: owner for owner, aliases in merges.items() for sid in aliases}
            for sid in approved.keys() | current.keys():
                owner = current.get(sid, sid)
                approved[sid] = owner if approved.get(sid, owner) == owner else ""
        # A compensation checkpoint can precede the record status change. Require
        # exactly one applied publication for the canonical row behind every alias.
        lineage = dict.fromkeys(approved, "")
        with self._lock:
            for sid, canonical, key, flag, receipt in self.conn.execute(
                """WITH receipts AS (
                       SELECT source_id, target_id FROM scoped_wal
                       WHERE run_id=? AND target_entity=? AND owner=? AND action!='PATCH_CYCLE_FK'
                       GROUP BY source_id
                       HAVING COUNT(*)=1 AND status='APPLIED'
                         AND action IN ('CREATED','UPDATED','UNKNOWN')
                   )
                   SELECT k.source_id,k.merged_into_source_id,k.target_id,k.is_canonical,w.target_id
                   FROM key_map k LEFT JOIN receipts w ON w.source_id=k.merged_into_source_id
                   WHERE k.run_id=? AND k.source_entity=? AND k.target_entity=?""",
                (run_id, target, source, run_id, source, target),
            ):
                valid = (
                    flag == int(sid == canonical) and keys.get(canonical) == key == receipt
                    and approved.get(sid, sid) == canonical
                    and approved.get(canonical, canonical) == canonical
                )
                lineage[sid] = canonical if valid else ""
        return lineage

    def shared_selectors(self, run_id: str, target: str) -> set[str]:
        """Two canonical inputs cannot both own a deferred update to the same row."""
        with self._lock:
            return {r[0] for r in self.conn.execute(
                """SELECT target_id FROM key_map WHERE run_id=? AND target_entity=?
                   AND is_canonical=1 GROUP BY target_id HAVING COUNT(*)>1""", (run_id, target),
            )}

    def lookup_target_ids_map(self, run_id: str, source_entity: str) -> dict[str, str]:
        with self._lock:
            rows = self.conn.execute(
                """
                SELECT source_id, target_id FROM key_map
                WHERE run_id = ? AND source_entity = ?
                """,
                (run_id, source_entity),
            ).fetchall()
        return {str(r["source_id"]): str(r["target_id"]) for r in rows}

    def lookup_target_id(
        self,
        run_id: str,
        source_entity: str,
        source_id: str,
    ) -> str | None:
        with self._lock:
            row = self.conn.execute(
                """
                SELECT target_id FROM key_map
                WHERE run_id = ? AND source_entity = ? AND source_id = ?
                """,
                (run_id, source_entity, str(source_id)),
            ).fetchone()
        return str(row["target_id"]) if row else None

    def set_record_state(
        self,
        *,
        run_id: str,
        entity: str,
        source_id: str,
        status: RecordStatus,
        target_id: str | None = None,
        error_message: str | None = None,
        payload: dict[str, Any] | None = None,
        heal_attempt: int | None = None,
    ) -> None:
        now = datetime.now(UTC).isoformat()
        payload_json = json.dumps(payload, default=str) if payload is not None else None
        with self._lock:
            self.conn.execute(
                """
                INSERT INTO record_states
                    (run_id, entity, source_id, status, target_id, error_message,
                     payload_json, heal_attempt, updated_at_utc)
                VALUES (?, ?, ?, ?, ?, ?, COALESCE(?, '{}'), COALESCE(?, 0), ?)
                ON CONFLICT(run_id, entity, source_id) DO UPDATE SET
                    status = excluded.status,
                    target_id = COALESCE(excluded.target_id, record_states.target_id),
                    error_message = excluded.error_message,
                    payload_json = COALESCE(?, record_states.payload_json),
                    heal_attempt = COALESCE(?, record_states.heal_attempt),
                    updated_at_utc = excluded.updated_at_utc
                """,
                (
                    run_id,
                    entity,
                    str(source_id),
                    status.value,
                    target_id,
                    error_message,
                    payload_json,
                    heal_attempt,
                    now,
                    payload_json,
                    heal_attempt,
                ),
            )
            self.conn.commit()

    def set_record_states_bulk(self, entries: list[dict[str, Any]]) -> None:
        """Persist batches of record states in a single SQLite transaction."""
        with self._lock, self.conn:
            self._set_record_states_bulk(entries)

    def _set_record_states_bulk(self, entries: list[dict[str, Any]]) -> None:
        if not entries:
            return
        now = datetime.now(UTC).isoformat()
        params_list: list[tuple[Any, ...]] = []
        for entry in entries:
            payload = entry.get("payload")
            payload_json = json.dumps(payload, default=str) if payload is not None else None
            heal_attempt = entry.get("heal_attempt")
            params_list.append(
                (
                    entry["run_id"],
                    entry["entity"],
                    str(entry["source_id"]),
                    entry["status"].value
                    if isinstance(entry["status"], RecordStatus)
                    else str(entry["status"]),
                    entry.get("target_id"),
                    entry.get("error_message"),
                    payload_json,
                    heal_attempt,
                    now,
                    payload_json,
                    heal_attempt,
                )
            )
        self.conn.executemany(
            """
            INSERT INTO record_states
                (run_id, entity, source_id, status, target_id, error_message,
                 payload_json, heal_attempt, updated_at_utc)
            VALUES (?, ?, ?, ?, ?, ?, COALESCE(?, '{}'), COALESCE(?, 0), ?)
            ON CONFLICT(run_id, entity, source_id) DO UPDATE SET
                status = excluded.status,
                target_id = COALESCE(excluded.target_id, record_states.target_id),
                error_message = excluded.error_message,
                payload_json = COALESCE(?, record_states.payload_json),
                heal_attempt = COALESCE(?, record_states.heal_attempt),
                updated_at_utc = excluded.updated_at_utc
            """,
            params_list,
        )

    def get_record_statuses_map(self, run_id: str, entity: str) -> dict[str, RecordStatus]:
        with self._lock:
            rows = self.conn.execute(
                """
                SELECT source_id, status FROM record_states
                WHERE run_id = ? AND entity = ?
                """,
                (run_id, entity),
            ).fetchall()
        return {str(r["source_id"]): RecordStatus(str(r["status"])) for r in rows}

    def list_quarantined_records(self, run_id: str) -> list[dict[str, Any]]:
        """Return all QUARANTINED records with stored payloads and heal_attempt counters."""
        with self._lock:
            rows = self.conn.execute(
                """
                SELECT run_id, entity, source_id, status, error_message,
                       payload_json, heal_attempt, updated_at_utc
                FROM record_states
                WHERE run_id = ? AND status = ?
                ORDER BY entity, source_id
                """,
                (run_id, RecordStatus.QUARANTINED.value),
            ).fetchall()
        result: list[dict[str, Any]] = []
        for r in rows:
            item = dict(r)
            item["payload"] = json.loads(item.pop("payload_json") or "{}")
            result.append(item)
        return result

    def append_event(
        self,
        *,
        run_id: str,
        event_type: RunEventType,
        payload: dict[str, Any] | None = None,
    ) -> RunEvent:
        """Persist a monotonic run lifecycle event for WebSocket replay."""
        now = datetime.now(UTC).isoformat()
        clean_payload = payload or {}
        with self._lock:
            row = self.conn.execute(
                "SELECT COALESCE(MAX(seq_no), 0) AS max_seq FROM run_events WHERE run_id = ?",
                (run_id,),
            ).fetchone()
            next_seq = int(row["max_seq"]) + 1
            self.conn.execute(
                """
                INSERT INTO run_events (run_id, seq_no, event_type, payload_json, timestamp_utc)
                VALUES (?, ?, ?, ?, ?)
                """,
                (run_id, next_seq, event_type.value, json.dumps(clean_payload, default=str), now),
            )
            self.conn.commit()
        return RunEvent(
            run_id=run_id,
            seq_no=next_seq,
            event_type=event_type,
            payload=clean_payload,
            timestamp_utc=now,
        )

    def list_events(self, run_id: str, *, since_seq: int = 0) -> list[RunEvent]:
        """Fetch persisted run events strictly after since_seq."""
        with self._lock:
            rows = self.conn.execute(
                """
                SELECT run_id, seq_no, event_type, payload_json, timestamp_utc
                FROM run_events
                WHERE run_id = ? AND seq_no > ?
                ORDER BY seq_no ASC
                """,
                (run_id, since_seq),
            ).fetchall()
        events = [
            RunEvent(
                run_id=str(r["run_id"]),
                seq_no=int(r["seq_no"]),
                event_type=RunEventType(r["event_type"]),
                payload=json.loads(r["payload_json"]),
                timestamp_utc=str(r["timestamp_utc"]),
            )
            for r in rows
        ]
        if not any(self._report_event(e) for e in events):
            return events
        with self._lock:
            return self._current_events(run_id, events)

    def current_event(
        self, event: RunEvent, *, version: tuple[int, int] | None = None,
    ) -> RunEvent | None:
        """Recheck a queued or buffered verdict without altering the shared event."""
        if not self._report_event(event):
            return event
        with self._lock:
            if version is not None and version == self.data_version():
                return event
            events = self._current_events(event.run_id, [event.model_copy(deep=True)])
            return events[0] if events else None

    @staticmethod
    def _report_event(event: RunEvent) -> bool:
        return event.event_type in (RunEventType.PARITY_VERIFIED, RunEventType.RUN_COMPLETED) or (
            event.event_type == RunEventType.RUN_FAILED and (
                "report_revision" in event.payload or event.payload.get("code") in (
                    "PARITY_CHECK_FAILED", "EXECUTION_INCOMPLETE",
                )
            )
        )

    def _current_events(self, run_id: str, events: list[RunEvent]) -> list[RunEvent]:
        """Bind replay to the durable report even if no new event has arrived yet."""
        if not self.reconciliation_current(run_id) or self.ledger.pending_review(run_id):
            return [e for e in events if not self._report_event(e)]
        report = self.ledger.current_verification(run_id)
        snapshot = financial.latest_snapshot(self.conn, run_id)
        if not report and not snapshot:
            return [e for e in events if not self._report_event(e)]
        raw = strict_json(snapshot) if snapshot else report
        revision = raw.get("report_revision")
        digest = compute_artifact_hash(raw) if snapshot else None
        reasons = {
            e["numeric_reason"] for e in (report or {}).get("entities", [])
            if e.get("numeric_reason")
        }
        numeric = bool(reasons or raw.get("numeric_evidence_version"))
        legacy_seq = None
        if numeric and not revision:
            # An old writer could overwrite its report and exit before emitting
            # parity. Never relabel an earlier success as the latest failure.
            previous = self.conn.execute(
                """SELECT seq_no,payload_json FROM run_events
                   WHERE run_id=? AND event_type='PARITY_VERIFIED'
                   ORDER BY seq_no DESC LIMIT 1""", (run_id,),
            ).fetchone()
            stored = self.ledger.get_reconciliation_report(run_id)
            if previous and stored:
                verdict = json.loads(previous[1])
                if verdict.get("verification_status") == stored.get("verification_status"):
                    legacy_seq = previous[0]
        gap = self.execution_gap(run_id)
        archived = self.conn.execute(
            "SELECT 1 FROM execution_history WHERE run_id=?", (run_id,),
        ).fetchone()
        current = []
        for event in events:
            if not self._report_event(event):
                current.append(event)
                continue
            payload = event.payload
            # Older shared execution recovery keeps completed visits as
            # acknowledgements. A gap can only project an incomplete visit.
            legacy_visit = not numeric and not snapshot and (
                (archived and event.event_type == RunEventType.RUN_COMPLETED)
                or (gap and not payload.get("report_revision"))
            )
            if payload.get("report_revision") != revision and not legacy_visit:
                continue
            if numeric and not revision and (legacy_seq is None or event.seq_no < legacy_seq):
                continue
            if digest and payload.get("financial_snapshot") != digest and not (
                not revision and event.event_type == RunEventType.RUN_FAILED
                and raw.get("verification_status") == "FAILED"
            ):
                continue
            if event.event_type == RunEventType.RUN_COMPLETED:
                if gap or reasons or raw.get("verification_status") == "FAILED" or (
                    archived and payload.get("execution_status") != "COMPLETE"
                ):
                    continue
            elif event.event_type == RunEventType.PARITY_VERIFIED:
                if report:
                    payload["verification_status"] = report.get("verification_status")
                    payload["passed"] = bool(payload.get("passed") and report["passed"])
                if reasons:
                    payload["numeric_reason"] = " ".join(sorted(reasons))
                    payload.pop("numeric_evidence_version", None)
                if ((gap or archived) and "execution_status" not in payload) or (
                    gap and (
                        payload.get("state") == RunState.COMPLETED
                        or payload.get("financial_checks")
                    )
                ):
                    payload.update(execution_status="INCOMPLETE", passed=False)
                    if payload.get("state") != RunState.QUARANTINE_REVIEW:
                        payload["state"] = RunState.FAILED.value
                    if groups := payload.get("financial_checks"):
                        for checks in groups.values():
                            financial.withhold(checks)
                        if payload.get("verification_status") != "FAILED":
                            payload["verification_status"] = "UNAVAILABLE"
            current.append(event)
        return current

    def get_record_status(self, run_id: str, entity: str, source_id: str) -> RecordStatus | None:
        with self._lock:
            row = self.conn.execute(
                """
                SELECT status FROM record_states
                WHERE run_id = ? AND entity = ? AND source_id = ?
                """,
                (run_id, entity, str(source_id)),
            ).fetchone()
        return RecordStatus(row["status"]) if row else None

    def set_extra_source_holds(self, run_id: str, entity: str, extra: int) -> None:
        """Count anonymous rows and additional occurrences without synthetic source IDs."""
        with self._lock, self.conn:
            self.conn.execute(
                "INSERT OR REPLACE INTO source_hold_counts VALUES (?,?,?)",
                (run_id, entity, extra),
            )

    def count_record_statuses(self, run_id: str) -> dict[str, int]:
        with self._lock:
            rows = self.conn.execute(
                """SELECT status, sum(n) AS cnt FROM (
                       SELECT status, count(*) AS n FROM record_states
                       WHERE run_id=? GROUP BY status
                       UNION ALL
                       SELECT 'BLOCKED_ON_PARENT', extra FROM source_hold_counts
                       WHERE run_id=? AND extra>0
                   ) GROUP BY status""",
                (run_id, run_id),
            ).fetchall()
        return {str(r["status"]): int(r["cnt"]) for r in rows}

    def list_record_states(self, run_id: str, entity: str | None = None) -> list[dict[str, Any]]:
        with self._lock:
            if entity is None:
                rows = self.conn.execute(
                    "SELECT * FROM record_states WHERE run_id = ? ORDER BY entity, source_id",
                    (run_id,),
                ).fetchall()
            else:
                rows = self.conn.execute(
                    "SELECT * FROM record_states WHERE run_id = ? AND entity = ? "
                    "ORDER BY source_id",
                    (run_id, entity),
                ).fetchall()
        return [dict(r) for r in rows]

    def list_succeeded_target_ids(self, run_id: str, source_entity: str) -> list[str]:
        """Return deduplicated non-empty target IDs committed for SUCCEEDED rows."""
        with self._lock:
            rows = self.conn.execute(
                """
                SELECT COALESCE(NULLIF(rs.target_id, ''), km.target_id) AS tid
                FROM record_states rs
                LEFT JOIN key_map km
                  ON km.run_id = rs.run_id
                 AND km.source_entity = rs.entity
                 AND km.source_id = rs.source_id
                WHERE rs.run_id = ? AND rs.entity = ? AND rs.status = ?
                """,
                (run_id, source_entity, RecordStatus.SUCCEEDED.value),
            ).fetchall()
        out: list[str] = []
        seen: set[str] = set()
        for r in rows:
            tid = str(r["tid"] or "")
            if tid.strip() and tid not in seen:
                seen.add(tid)
                out.append(tid)
        return out

    def list_patched_cycle_fk_map(
        self, run_id: str, target_entity: str, *, source_entity: str | None = None,
    ) -> dict[str, dict[str, Any]]:
        """Read one source namespace. A bare ID must never combine sibling patches."""
        with self._lock:
            rows = self.conn.execute(
                """
                SELECT owner, source_id, patch_fields_json
                FROM scoped_wal
                WHERE run_id = ?
                  AND target_entity = ?
                  AND action = ?
                  AND status = 'APPLIED'
                ORDER BY seq_no ASC
                """,
                (run_id, target_entity, WALAction.PATCH_CYCLE_FK.value),
            ).fetchall()
        if source_entity is None and len({r["owner"] for r in rows}) > 1:
            raise ValueError("Specify a source entity for shared destination patches.")
        merged: dict[str, dict[str, Any]] = {}
        for r in rows:
            if source_entity is not None and r["owner"] != source_entity:
                continue
            sid = str(r["source_id"])
            parsed = _patch_fields(r["patch_fields_json"])
            if parsed:
                merged.setdefault(sid, {}).update(parsed)
        return merged

    def list_run_record_crosswalk(
        self,
        run_id: str,
        *,
        entity: str | None = None,
        status: str | None = None,
        limit: int | None = 50,
        offset: int = 0,
        entity_to_target: dict[str, str] | None = None,
    ) -> tuple[int, list[dict[str, Any]]]:
        """Return (total, items) of per-record source_pk -> target_id audit crosswalk rows."""
        with self._lock:
            rows = self.conn.execute(
                """
                SELECT rs.entity,
                       rs.source_id,
                       rs.status,
                       COALESCE(NULLIF(rs.target_id, ''), km.target_id) AS resolved_target_id,
                       COALESCE(NULLIF(km.target_entity, ''), '') AS mapped_target_entity,
                       rs.error_message,
                       rs.updated_at_utc
                FROM record_states rs
                LEFT JOIN key_map km
                  ON km.run_id = rs.run_id
                 AND km.source_entity = rs.entity
                 AND km.source_id = rs.source_id
                WHERE rs.run_id = ?
                ORDER BY rs.entity ASC, rs.source_id ASC
                """,
                (run_id,),
            ).fetchall()

        verified = {
            (e.owner, e.target_entity, e.source_id, e.target_id)
            for e in self.verified_compensations(run_id) if e.action == WALAction.CREATED
        }
        tgt_lookup = entity_to_target or {}
        ambiguous = {
            name for name, item in self._addresses(run_id).items() if item.ambiguous_receipts
        }
        ent_filter = entity.strip().lower() if entity and entity.strip() else None
        stat_filter = status.strip().upper() if status and status.strip() else None

        filtered: list[dict[str, Any]] = []
        for r in rows:
            src_ent = str(r["entity"])
            tgt_ent = str(r["mapped_target_entity"] or tgt_lookup.get(src_ent) or src_ent)
            raw_status = str(r["status"])
            display_status = raw_status
            if raw_status == RecordStatus.SUCCEEDED.value and tgt_ent in ambiguous:
                display_status = "REVIEW_REQUIRED"
            if raw_status == RecordStatus.COMPENSATED.value:
                key = tgt_ent, str(r["source_id"]), str(r["resolved_target_id"])
                proven = (src_ent, *key) in verified or (None, *key) in verified
                display_status = "ROLLED_BACK" if proven else "REVIEW_REQUIRED"
            if ent_filter and src_ent.lower() != ent_filter and tgt_ent.lower() != ent_filter:
                continue
            if (
                stat_filter
                and display_status.upper() != stat_filter
                and raw_status.upper() != stat_filter
            ):
                continue
            filtered.append(
                {
                    "entity": src_ent,
                    "target_entity": tgt_ent,
                    "source_pk": str(r["source_id"]),
                    "target_id": str(r["resolved_target_id"]) if r["resolved_target_id"] else None,
                    "status": display_status,
                    "error": str(r["error_message"]) if r["error_message"] else None,
                    "updated_at": str(r["updated_at_utc"]),
                }
            )

        total = len(filtered)
        if limit is None:
            return total, filtered[max(0, offset) :]
        start = max(0, int(offset))
        end = start + max(1, int(limit))
        return total, filtered[start:end]

    def save_repair_alternates(
        self, run_id: str, entity: str, field: str, pairs: list[tuple[Any, Any]],
    ) -> None:
        """Keep the source namespace across stage cleanup, without storing alternate values."""
        # A missing owner is ambiguous even when a second row has a valid key.
        # Dropping just the ownerless pair would make that row unique at Gate 4.
        unowned = {alt for pk, alt in pairs if pk is None}
        with self._lock, self.conn:
            self.conn.execute(
                "DELETE FROM repair_alternates WHERE run_id=? AND entity=? AND field=?",
                (run_id, entity, field),
            )
            self.conn.executemany(
                "INSERT OR IGNORE INTO repair_alternates VALUES (?,?,?,?,?)",
                ((run_id, entity, field, compute_artifact_hash([str(alt)]), str(pk))
                 for pk, alt in pairs if alt is not None and alt not in unowned),
            )

    def repair_alternates(self, run_id: str) -> list[tuple[str, str, str, str]]:
        with self._lock:
            return [tuple(r) for r in self.conn.execute(
                """SELECT entity,field,reference,source_id FROM repair_alternates
                   WHERE run_id=? ORDER BY entity,field,reference,source_id""", (run_id,),
            )]

    def has_repairs(self, run_id: str) -> bool:
        """Once Gate 4 starts, ordinary resume must never reopen earlier migration refusals."""
        with self._lock:
            return self.conn.execute(
                """SELECT 1 FROM write_intents WHERE run_id=?
                   AND operation IN ('repair','dependent','repair_patch') LIMIT 1""", (run_id,),
            ).fetchone() is not None

    def incomplete_repair_patch(self, run_id: str, target: str) -> bool:
        with self._lock:
            return self.conn.execute(
                """SELECT 1 FROM write_intents WHERE run_id=? AND target_entity=?
                   AND operation='repair_patch' AND status!='SUCCEEDED' LIMIT 1""",
                (run_id, target),
            ).fetchone() is not None

    def incomplete_repairs(self, run_id: str) -> bool:
        return self.ledger.incomplete_repairs(run_id)

    def hold_repairs(self, run_id: str, issues: list[tuple[str, str, str]]) -> None:
        with self._lock, self.conn:
            self.conn.executemany(
                """UPDATE record_states SET repair_issue=? WHERE entity=? AND source_id=?
                   AND run_id=? AND status IN ('QUARANTINED','BLOCKED_ON_PARENT')""",
                ((*issue, run_id) for issue in issues),
            )

    def repair_records(self, run_id: str) -> list[dict[str, Any]]:
        with self._lock:
            return [dict(r) for r in self.conn.execute(
                """SELECT * FROM record_states WHERE run_id=? AND
                   (status IN ('QUARANTINED','BLOCKED_ON_PARENT') OR heal_attempt>0)
                   ORDER BY entity,source_id""", (run_id,),
            )]

    def repair_history(self, run_id: str) -> list[dict[str, Any]]:
        with self._lock:
            return [dict(r) for r in self.conn.execute(
                """SELECT * FROM write_intents WHERE run_id=?
                   AND (operation IN ('repair','dependent') OR (operation='migration'
                   AND (status!='SUCCEEDED' OR group_id IS NOT NULL OR (source_entity,source_id)
                        IN (SELECT entity,source_id FROM record_states WHERE run_id=?
                            AND status IN ('QUARANTINED','BLOCKED_ON_PARENT')))))""",
                (run_id, run_id),
            )]

    def begin_repair(
        self, intent: WriteIntent, evidence: RepairEvidence,
        records: dict[tuple[str, str], dict[str, Any]],
    ) -> None:
        """Reserve the one logical attempt even if the process dies before sending."""
        if intent.operation not in ("repair", "dependent"):
            raise ValueError("Invalid repair operation")
        expected = "QUARANTINED" if intent.operation == "repair" else "BLOCKED_ON_PARENT"
        with self._lock, self.conn:
            self.conn.execute("BEGIN IMMEDIATE")
            self.conn.execute(
                "UPDATE pipeline_runs SET state='QUARANTINE_REVIEW' WHERE run_id=?",
                (intent.run_id,),
            )
            cursor = self.conn.executemany(
                """UPDATE record_states SET heal_attempt=1, repair_issue=NULL
                   WHERE run_id=? AND entity=? AND source_id=? AND status=? AND heal_attempt=0
                   AND payload_json=? AND error_message IS ? AND target_id IS NULL""",
                ((intent.run_id, intent.source_entity, sid, expected,
                  records[intent.source_entity, sid]["payload_json"],
                  records[intent.source_entity, sid]["error_message"])
                 for sid in intent.source_ids),
            )
            if cursor.rowcount != len(intent.source_ids):
                raise PermissionError("Repair input no longer eligible.")
            cursor = self.conn.executemany(
                """INSERT INTO write_intents
                   (run_id,source_entity,target_entity,operation,source_id,status,
                    repair_approval,repair_input,repair_digest,patch_required)
                   VALUES (?,?,?,?,?,'DISPATCHING',?,?,?,?)""",
                ((*intent.scope, sid, *evidence.fields(sid)) for sid in intent.source_ids),
            )
            if cursor.rowcount != len(intent.source_ids):
                raise RuntimeError("Incomplete repair registration")

    def _bind_repair(
        self, batch: WriteBatch, checked: list[WriteOperationResult], evidence: RepairEvidence,
    ) -> None:
        intent = batch.intent
        seq = self.conn.execute(
            "SELECT COALESCE(MAX(seq_no),0) FROM wal_entries WHERE run_id=?", (intent.run_id,),
        ).fetchone()[0] - sum(r.status != "REJECTED" for r in checked)
        bindings = []
        for result in checked:
            sid = result.source_id
            receipt = None
            if result.status != "REJECTED":
                seq += 1
                receipt = [seq, WALAction.from_write(result), result.target_id or ""]
            binding = compute_artifact_hash([
                intent.scope, sid, evidence.fields(sid), result.status, receipt,
                batch.payloads[sid], sorted(batch.aliases.get(sid, [sid])) if receipt else [],
            ])
            bindings.append((binding, *intent.scope, sid, *evidence.fields(sid)))
        cursor = self.conn.executemany(
            """UPDATE write_intents SET repair_binding=?
               WHERE run_id=? AND source_entity=? AND target_entity=? AND operation=?
               AND source_id=? AND repair_approval=? AND repair_input=? AND repair_digest=?
               AND patch_required=? AND repair_binding IS NULL""", bindings,
        )
        if cursor.rowcount != len(checked):
            raise RuntimeError("Repair settlement changed. Review destination history.")

    def repair_conflicts(self, run_id: str, *, undo: bool = False) -> set[tuple[str, str]]:
        """Check receipts and publication in bulk. Undo may include earlier checkpoints."""
        with self._lock:
            conflicts = self._patch_conflicts(run_id, operation="repair_patch", undo=undo)
            if not self.has_repairs(run_id):
                return conflicts
            receipts: dict[tuple[str, str, str], list[Any]] = {}
            for owner, entity, sid, seq, action, key, status in self.conn.execute(
                """SELECT owner,target_entity,source_id,seq_no,action,target_id,status
                   FROM scoped_wal WHERE run_id=? AND action!='PATCH_CYCLE_FK'""", (run_id,),
            ):
                if (owner, entity, sid) in receipts or (
                    status != "APPLIED" and not (undo and status == "COMPENSATED")
                ):
                    conflicts.add((entity, sid))
                receipts[owner, entity, sid] = [seq, action, key]
            aliases: dict[tuple[str, str, str, str], list[str]] = {}
            for src, entity, sid, canonical, key, flag in self.conn.execute(
                """SELECT source_entity,target_entity,source_id,merged_into_source_id,
                          target_id,is_canonical FROM key_map WHERE run_id=?""", (run_id,),
            ):
                if flag == int(sid == canonical):
                    aliases.setdefault((src, entity, canonical, key), []).append(sid)
            for row in self.conn.execute(
                """SELECT i.*,r.payload_json,r.target_id,r.status AS record_status,r.heal_attempt
                   FROM write_intents i LEFT JOIN record_states r ON r.run_id=i.run_id
                   AND r.entity=i.source_entity AND r.source_id=i.source_id
                   WHERE i.run_id=? AND i.operation IN ('repair','dependent')""", (run_id,),
            ):
                src, entity, sid = row["source_entity"], row["target_entity"], row["source_id"]
                scope = run_id, src, entity, row["operation"]
                receipt = receipts.get((src, entity, sid))
                key = row["target_id"]
                success = row["status"] == "SUCCEEDED"
                if (
                    row["heal_attempt"] != 1 or row["status"] not in ("SUCCEEDED", "REJECTED")
                    or (row["record_status"] != ("SUCCEEDED" if success else "QUARANTINED")
                        and not (undo and success and row["record_status"] == "COMPENSATED"))
                    or (success and (not receipt or not key or key != receipt[2]))
                    or row["repair_binding"] != compute_artifact_hash([
                        scope, sid, (row["repair_approval"], row["repair_input"],
                                     row["repair_digest"], row["patch_required"]),
                        row["status"], receipt,
                        _patch_fields(row["payload_json"]),
                        sorted(aliases.get((src, entity, sid, key), [])),
                    ])
                ):
                    conflicts.add((entity, sid))
            return conflicts

    def check_migration_scopes(self, run_id: str, planned: set[tuple[str, str]]) -> None:
        """An omitted parent must not turn an attempted relationship into a native one."""
        with self._lock, self.conn:
            previous = {tuple(r) for r in self.conn.execute(
                """SELECT DISTINCT source_entity,target_entity FROM write_intents
                   WHERE run_id=? AND operation='migration' AND group_id IS NULL""", (run_id,),
            )}
            missing = previous - planned
            if missing:
                self.conn.executemany(
                    """UPDATE write_intents SET status='UNCERTAIN'
                       WHERE run_id=? AND source_entity=? AND target_entity=?
                       AND operation='migration' AND group_id IS NULL""",
                    ((run_id, *pair) for pair in missing),
                )
        if missing:
            raise RuntimeError("Migration scope changed. Review destination history.")

    def migration_history(
        self, run_id: str, source: str,
    ) -> dict[str, tuple[str, str, str | None]]:
        """Read previous standard submissions once, independent of chunk boundaries."""
        with self._lock:
            return {
                sid: (target, status, digest)
                for sid, target, status, digest in self.conn.execute(
                    """SELECT source_id,target_entity,status,migration_digest FROM write_intents
                       WHERE run_id=? AND source_entity=? AND operation='migration'
                       AND group_id IS NULL""",
                    (run_id, source),
                )
            }

    def dispute_migrations(self, run_id: str, source: str, ids: Iterable[str]) -> None:
        """Preserve publications for review but withdraw authorization to reuse or undo."""
        with self._lock, self.conn:
            self.conn.executemany(
                """UPDATE write_intents SET status='UNCERTAIN'
                   WHERE run_id=? AND source_entity=? AND source_id=?
                   AND operation='migration' AND group_id IS NULL""",
                ((run_id, source, sid) for sid in ids),
            )

    def begin_write(self, intent: WriteIntent) -> None:
        """Commit eligibility before I/O. Only a confirmed rejection can be reopened."""
        with self._lock, self.conn:
            if intent.operation == "migration" and self.has_repairs(intent.run_id):
                raise RuntimeError("Gate 4 already started. Review the repair plan.")
            self._begin_write(intent)

    def _begin_write(
        self, intent: WriteIntent, group_id: str | None = None, digest: str | None = None,
    ) -> None:
        cursor = self.conn.executemany(
            """INSERT INTO write_intents
               (run_id, source_entity, target_entity, operation, source_id, status,
                group_id, group_digest, migration_digest)
               VALUES (?, ?, ?, ?, ?, 'DISPATCHING', ?, ?, ?)
               ON CONFLICT DO UPDATE SET status='DISPATCHING' WHERE status='REJECTED'
                 AND excluded.operation='migration' AND group_id IS excluded.group_id
                 AND group_digest IS excluded.group_digest
                 AND migration_digest IS excluded.migration_digest""",
            ((*intent.scope, sid, group_id, digest,
              intent.migration_digests[sid] if intent.migration_digests is not None else None)
             for sid in intent.source_ids),
        )
        if cursor.rowcount != len(intent.source_ids):
            raise RuntimeError("Existing write evidence prevents dispatch. Review history.")

    def check_write_groups(self, run_id: str, planned: set[str]) -> None:
        """Detect a dropped or repartitioned group before any replacement wave can run."""
        with self._lock, self.conn:
            previous = {r[0] for r in self.conn.execute(
                """SELECT DISTINCT group_id FROM write_intents
                   WHERE run_id=? AND group_id IS NOT NULL""", (run_id,),
            )}
            missing = previous - planned
            if missing:
                self.conn.executemany(
                    """UPDATE write_intents SET status='UNCERTAIN'
                       WHERE run_id=? AND group_id=?""", ((run_id, g) for g in missing),
                )
        if missing:
            raise RuntimeError("Atomic membership changed. Review destination history.")

    def block_group(self, group: WriteGroup, reason: str) -> None:
        """Record a local hold without manufacturing a remote refusal or repair payload."""
        with self._lock, self.conn:
            prior = self.conn.execute(
                """UPDATE write_intents SET status='UNCERTAIN'
                   WHERE run_id=? AND group_id=?""", (group.run_id, group.group_id),
            )
            if prior.rowcount:
                # Preserve previously published results for destination review.
                self.conn.execute(
                    """UPDATE record_states SET error_message=? WHERE run_id=? AND
                       (entity,source_id) IN (SELECT source_entity,source_id FROM write_intents
                       WHERE run_id=? AND group_id=?)""",
                    (reason, group.run_id, group.run_id, group.group_id),
                )
                return
            self._set_record_states_bulk([
                dict(run_id=group.run_id, entity=b.intent.source_entity, source_id=sid,
                     status=RecordStatus.BLOCKED_ON_PARENT, error_message=reason)
                for b in group.batches for sid in b.intent.source_ids
            ])

    def begin_group(self, group: WriteGroup) -> bool:
        """Register every member or reuse a fully published identical group."""
        group_id, digest = group.group_id, group.digest()
        members = {
            (b.intent.source_entity, b.intent.target_entity, b.intent.operation, sid)
            for b in group.batches for sid in b.intent.source_ids
        }
        with self._lock, self.conn:
            self.conn.execute("BEGIN IMMEDIATE")
            rows = self.conn.execute(
                """SELECT i.source_entity, i.target_entity, i.operation, i.source_id,
                          i.status, i.group_digest, k.target_id AS published
                   FROM write_intents i
                   LEFT JOIN record_states r ON r.run_id=i.run_id AND r.entity=i.source_entity
                     AND r.source_id=i.source_id AND r.status='SUCCEEDED'
                   LEFT JOIN key_map k ON k.run_id=i.run_id AND k.source_entity=i.source_entity
                     AND k.source_id=i.source_id AND k.target_entity=i.target_entity
                     AND k.target_id=r.target_id AND k.is_canonical=1
                   WHERE i.run_id=? AND i.group_id=?""",
                (group.run_id, group_id),
            ).fetchall()
            if not rows:
                # An older installation may have published records without intents.
                for batch in group.batches:
                    if self.conn.execute(
                        """SELECT 1 FROM record_states WHERE run_id=? AND entity=?
                           AND status IN ('SUCCEEDED','COMPENSATED') LIMIT 1""",
                        (group.run_id, batch.intent.source_entity),
                    ).fetchone():
                        raise RuntimeError("Existing records prevent atomic dispatch.")
            elif any(r["status"] in {"DISPATCHING", "UNCERTAIN"} for r in rows):
                raise RuntimeError("Existing write evidence prevents atomic dispatch.")

            matches = (
                {r[:4] for r in rows} == members and all(r["group_digest"] == digest for r in rows)
            )
            if not rows or (matches and all(r["status"] == "REJECTED" for r in rows)):
                for batch in group.batches:
                    self._begin_write(batch.intent, group_id, digest)
                return bool(members)
            if matches and all(r["status"] == "SUCCEEDED" and r["published"] for r in rows):
                return False

            # Commit the review hold before raising so reopening cannot bypass it.
            self.conn.execute(
                """UPDATE write_intents SET status='UNCERTAIN'
                   WHERE run_id=? AND group_id=?""", (group.run_id, group_id),
            )
        raise RuntimeError("Atomic membership or payload changed. Review destination history.")

    def settle_group(
        self, group: WriteGroup, results: object,
    ) -> dict[str, list[WriteOperationResult]]:
        """Only a complete, consistent atomic response can publish any member's key."""
        expected = group.expected()
        checked = check_atomic_results(expected, results)
        group_id, digest = group.group_id, group.digest()
        with self._lock, self.conn:
            self.conn.execute("BEGIN IMMEDIATE")
            count = self.conn.execute(
                """SELECT COUNT(*) FROM write_intents WHERE run_id=? AND group_id=?""",
                (group.run_id, group_id),
            ).fetchone()[0]
            if count != sum(map(len, expected.values())):
                raise RuntimeError("Incomplete atomic settlement")
            addresses = self.destinations(group.run_id)
            if any(
                not self._valid_publication(row, addresses.get(entity))
                for entity, rows in checked.items() for row in rows
            ):
                checked = check_atomic_results(expected, None)
            # check_atomic_results returns exact submitted order, even for reordered receipts.
            ordered = {entity: iter(rows) for entity, rows in checked.items()}
            settled = {}
            for batch in group.batches:
                intent = batch.intent
                rows = [
                    next(ordered[intent.target_entity]).model_copy(update={"source_id": sid})
                    for sid in intent.source_ids
                ]
                settled[intent.source_entity] = self._append_write_results(
                    group.run_id, intent.target_entity, rows, addresses,
                    source=intent.source_entity,
                )
            # A disputed creation discovered in the ledger also holds the entire group.
            if any(r.status == "UNCERTAIN" for rows in settled.values() for r in rows):
                settled = check_atomic_results(
                    {b.intent.source_entity: b.intent.source_ids for b in group.batches}, None,
                )
            for batch in group.batches:
                self._publish_write(
                    batch, settled[batch.intent.source_entity], group_id=group_id, digest=digest,
                )
        return settled

    def settle_write(
        self,
        intent: WriteIntent,
        results: list[WriteOperationResult],
        *,
        payloads: dict[str, dict[str, Any]],
        aliases: dict[str, list[str]],
        compact_fields: list[str] | None = None,
        repair: RepairEvidence | None = None,
    ) -> list[WriteOperationResult]:
        """Publish checked claims, mappings, record states and outcomes in one commit."""
        if len(results) != len(intent.source_ids) or {r.source_id for r in results} != set(
            intent.source_ids
        ):
            raise ValueError("Incomplete write settlement")
        with self._lock, self.conn:
            self.conn.execute("BEGIN IMMEDIATE")
            checked = self._append_write_results(
                intent.run_id, intent.target_entity, results, source=intent.source_entity,
            )
            batch = WriteBatch(intent, payloads, aliases)
            self._publish_write(batch, checked, compact_fields)
            if intent.operation in ("repair", "dependent"):
                if repair is None:
                    raise ValueError("Missing repair execution evidence")
                self._bind_repair(batch, checked, repair)
        return checked

    def _publish_write(
        self, batch: WriteBatch, checked: list[WriteOperationResult],
        compact_fields: list[str] | None = None, *,
        group_id: str | None = None, digest: str | None = None,
    ) -> None:
        intent, payloads, aliases = batch.intent, batch.payloads, batch.aliases
        mappings = []
        records = []
        seals = {}
        numeric_seals = {}
        identity = (
            numeric.pinned_identity(self.conn, intent.run_id, intent.target_entity)
            if intent.numeric_policy else None
        )
        for result in checked:
            sid = result.source_id
            payload = payloads[sid]
            record: dict[str, Any] = {
                "run_id": intent.run_id, "entity": intent.source_entity, "source_id": sid,
            }
            if intent.operation in ("repair", "dependent"):
                record["heal_attempt"] = 1
            if result.status == "SUCCEEDED" and result.target_id is not None:
                source_ids = aliases.get(sid, [sid])
                if group_id is not None and sid not in source_ids:
                    source_ids = [sid, *source_ids]
                mappings.append((
                    intent.source_entity, source_ids, sid,
                    intent.target_entity, result.target_id,
                ))
                record.update(status=RecordStatus.SUCCEEDED, target_id=result.target_id)
                if compact_fields is not None:
                    payload = {field: payload.get(field) for field in compact_fields}
                if intent.financial_policy:
                    seals[sid] = financial.binding(
                        intent.financial_policy, intent.scope, sid, result.target_id,
                        json.dumps(payload, default=str),
                    )
                if intent.numeric_policy and identity:
                    numeric_seals[sid] = financial.binding(
                        intent.numeric_policy, (*intent.scope, identity.binding),
                        sid, result.target_id, json.dumps(payload, default=str),
                    )
            else:
                reason = result.error
                if intent.financial_policy:
                    # Adapters may echo customer values in validation errors.
                    # Retain the repair classification and a safe grouping key.
                    from gtadx.engine.self_heal import (
                        classify_quarantine_error,
                        normalize_error_signature,
                    )

                    if classify_quarantine_error(reason) == "system_protocol":
                        reason = "Financial protocol refusal."
                    else:
                        group = compute_artifact_hash([normalize_error_signature(reason)])
                        reason = f"Financial validation refusal ({group})."
                record.update(status=RecordStatus.QUARANTINED, error_message=reason)
            records.append({**record, "payload": payload})
        self._put_key_mappings_bulk(run_id=intent.run_id, entries=mappings)
        self._set_record_states_bulk(records)
        self._finish_write(
            intent, ((r.status, r.source_id) for r in checked), group_id, digest, seals,
            numeric_seals,
        )

    def reject_write(self, intent: WriteIntent) -> None:
        """A confirmed whole-dispatch refusal can resume without row-level repair."""
        with self._lock, self.conn:
            self._finish_write(intent, (("REJECTED", sid) for sid in intent.source_ids))

    def _finish_write(
        self, intent: WriteIntent, outcomes: Iterable[tuple[str, str]],
        group_id: str | None = None, digest: str | None = None,
        seals: dict[str, str] | None = None,
        numeric_seals: dict[str, str] | None = None,
    ) -> None:
        cursor = self.conn.executemany(
            """UPDATE write_intents SET status=?, financial_digest=?, numeric_digest=?
               WHERE run_id=? AND source_entity=? AND target_entity=? AND operation=?
                 AND source_id=? AND status='DISPATCHING'
                 AND group_id IS ? AND group_digest IS ? AND migration_digest IS ?""",
            ((status, (seals or {}).get(sid), (numeric_seals or {}).get(sid),
              *intent.scope, sid, group_id, digest,
              intent.migration_digests[sid] if intent.migration_digests is not None else None)
             for status, sid in outcomes),
        )
        if cursor.rowcount != len(intent.source_ids):
            raise RuntimeError("Write intent no longer eligible for settlement")

    def incomplete_patches(self, run_id: str, target: str | None = None) -> bool:
        with self._lock:
            return self.conn.execute(
                """SELECT 1 FROM write_intents WHERE run_id=? AND operation='cycle_patch'
                   AND status!='SUCCEEDED' AND (? IS NULL OR target_entity=?) LIMIT 1""",
                (run_id, target, target),
            ).fetchone() is not None

    def check_patch_plan(self, run_id: str, scopes: set[tuple[str, str]]) -> None:
        """A removed phase cannot silently strand previously registered operations."""
        with self._lock, self.conn:
            prior = {tuple(row) for row in self.conn.execute(
                """SELECT DISTINCT source_entity,target_entity FROM write_intents
                   WHERE run_id=? AND operation='cycle_patch'""", (run_id,),
            )}
            missing = prior - scopes
            if missing:
                self.conn.executemany(
                    """UPDATE write_intents SET status='UNCERTAIN',
                       patch_issue='Patch phase removed. Review destination history.'
                       WHERE run_id=? AND source_entity=? AND target_entity=?
                       AND operation='cycle_patch'""", ((run_id, *pair) for pair in missing),
                )
        if missing:
            raise RuntimeError("Patch phase removed. Review destination history.")

    def _patch_conflicts(
        self, run_id: str, target: str | None = None, operation: str = "cycle_patch",
        *, undo: bool = False,
    ) -> set[tuple[str, str]]:
        """Compare patch intents and compensation in the caller's ledger snapshot.

        Undo includes checkpointed history. Restart requires a still-applied update.
        Unmarked history cannot substitute for an ordinary receipt.
        """
        expected = {}
        conflicts = set()
        for src, entity, sid, status, digest, binding in self.conn.execute(
            """SELECT source_entity,target_entity,source_id,status,patch_digest,patch_binding
               FROM write_intents WHERE run_id=? AND operation=?
               AND (? IS NULL OR target_entity=?)""", (run_id, operation, target, target),
        ):
            key = src, sid
            if key in expected or (status == "SUCCEEDED") != bool(binding) or (
                operation == "repair_patch" and status in ("DISPATCHING", "UNCERTAIN")
            ):
                conflicts.add(key)
            expected[key] = (entity, digest, binding)
        seen = set()
        for src, entity, sid, selector, seq, raw, status, origin in self.conn.execute(
            """SELECT owner,target_entity,source_id,target_id,seq_no,patch_fields_json,status,
                      patch_origin FROM scoped_wal WHERE run_id=? AND action='PATCH_CYCLE_FK'
               AND (? IS NULL OR target_entity=?)""", (run_id, target, target),
        ):
            key = src, sid
            if operation == "repair_patch" and origin != operation:
                if key in expected:
                    conflicts.add(key)
                continue
            if operation == "cycle_patch" and origin in ("repair", "repair_patch"):
                continue
            if key not in expected:
                if origin is not None or target is not None:
                    conflicts.add(key)
                continue
            expected_target, digest, binding = expected[key]
            fields = _patch_fields(raw)
            if (
                key in seen or entity != expected_target or origin != operation
                or not fields or not digest
                or (status != "APPLIED" and (not undo or status != "COMPENSATED"))
                or binding != _patch_binding(
                    (run_id, src, entity, operation), sid, digest, seq, selector, fields,
                )
            ):
                conflicts.add(key)
            seen.add(key)
        conflicts.update(
            key for key, (_, _, binding) in expected.items() if binding and key not in seen
        )
        return conflicts

    def begin_patches(
        self, intent: WriteIntent, digests: dict[str, str], issues: dict[str, str],
    ) -> set[str]:
        """Compare the whole phase before releasing any batch. Never republish insertions."""
        if (
            intent.operation not in ("cycle_patch", "repair_patch")
            or set(intent.source_ids) != digests.keys()
        ):
            raise ValueError("Invalid patch membership")
        with self._lock, self.conn:
            self.conn.execute("BEGIN IMMEDIATE")
            prior = {r[0]: r[1:] for r in self.conn.execute(
                """SELECT source_id,status,patch_digest FROM write_intents
                   WHERE run_id=? AND source_entity=? AND target_entity=? AND operation=?""",
                intent.scope,
            )}
            for owner, sid in self._patch_conflicts(
                intent.run_id, intent.target_entity, intent.operation,
            ):
                if owner is None or owner == intent.source_entity:
                    issues[sid] = "Patch compensation unverifiable. Review destination history."
            conflicts = [
                sid for sid, (status, digest) in prior.items()
                if status not in ("SUCCEEDED", "REJECTED") or sid in issues
                or sid not in digests or digests[sid] != digest
            ]
            if conflicts:
                self.conn.executemany(
                    """UPDATE write_intents SET status='UNCERTAIN',
                       patch_issue='Patch changed or removed. Review destination history.'
                       WHERE run_id=? AND source_entity=? AND target_entity=? AND operation=?
                       AND source_id=?""", ((*intent.scope, sid) for sid in conflicts),
                )
                return set()
            pending = [sid for sid in digests if sid not in prior or prior[sid][0] == "REJECTED"]
            cursor = self.conn.executemany(
                """INSERT INTO write_intents
                   (run_id,source_entity,target_entity,operation,source_id,status,
                    patch_digest,patch_issue) VALUES (?,?,?,?,?,?,?,?)
                   ON CONFLICT DO UPDATE SET status=excluded.status,patch_issue=excluded.patch_issue
                   WHERE status='REJECTED' AND patch_digest=excluded.patch_digest""",
                ((*intent.scope, sid, "UNCERTAIN" if sid in issues else "DISPATCHING",
                  digests[sid], issues.get(sid)) for sid in pending),
            )
            if cursor.rowcount != len(pending):
                raise RuntimeError("Incomplete patch registration")
            return set(pending) - issues.keys()

    def settle_patches(
        self, intent: WriteIntent, digests: dict[str, str],
        outcomes: dict[str, str], verified: dict[str, tuple[str, dict[str, Any]]],
    ) -> None:
        """Consume only the registered operations and append compensation in the same commit."""
        if (
            intent.operation not in ("cycle_patch", "repair_patch")
            or set(intent.source_ids) != outcomes.keys()
            or verified.keys() != {sid for sid, status in outcomes.items() if status == "SUCCEEDED"}
        ):
            raise ValueError("Incomplete patch settlement")
        with self._lock, self.conn:
            self.conn.execute("BEGIN IMMEDIATE")
            addresses = self.destinations(intent.run_id)
            identity = addresses.get(intent.target_entity)
            if identity:
                verified = verified.copy()
                for sid, (key, _) in list(verified.items()):
                    if not identity.accepts(key):
                        outcomes[sid] = "UNCERTAIN"
                        del verified[sid]
            last = self._insert_wal_bulk(run_id=intent.run_id, entries=[
                (WALAction.PATCH_CYCLE_FK, intent.target_entity, key, sid, fields)
                for sid, (key, fields) in verified.items()
            ], patch_origin=intent.operation, source=intent.source_entity, addresses=addresses)
            bindings = {
                sid: _patch_binding(intent.scope, sid, digests[sid], seq, key, fields)
                for seq, (sid, (key, fields)) in enumerate(
                    verified.items(), start=last - len(verified) + 1,
                )
            }
            cursor = self.conn.executemany(
                """UPDATE write_intents SET status=?,patch_binding=?,patch_issue=?
                   WHERE run_id=? AND source_entity=? AND target_entity=? AND operation=?
                     AND source_id=? AND patch_digest=? AND status='DISPATCHING'""",
                ((status, bindings.get(sid), None if status == "SUCCEEDED" else
                  "Patch refused." if status == "REJECTED" else
                  "Unverified patch receipt. Review destination history.",
                  *intent.scope, sid, digests[sid]) for sid, status in outcomes.items()),
            )
            if cursor.rowcount != len(intent.source_ids):
                raise RuntimeError("Patch no longer eligible for settlement")

    def dispatching_count(self, run_id: str) -> int:
        with self._lock:
            return self.conn.execute(
                "SELECT COUNT(*) FROM write_intents WHERE run_id=? AND status='DISPATCHING'",
                (run_id,),
            ).fetchone()[0]

    def destinations(self, run_id: str) -> dict[str, DestinationIdentity]:
        with self._lock:
            return {
                name: DestinationIdentity.model_validate_json(data)
                for name, data in self.conn.execute(
                    "SELECT entity, contract FROM destination_identities WHERE run_id=?", (run_id,),
                )
            }

    def pin_destinations(self, run_id: str, identities: dict[str, DestinationIdentity]) -> None:
        """Seal before the first write. Never infer authority from a replacement catalog."""
        with self._lock, self.conn:
            self.conn.execute("BEGIN IMMEDIATE")
            existing = self.destinations(run_id)
            if existing:
                if existing != identities:
                    raise PermissionError("Destination identity changed. Review the original run.")
                return
            if self.conn.execute(
                "SELECT 1 FROM wal_entries WHERE run_id=? LIMIT 1", (run_id,),
            ).fetchone():
                return
            self.conn.executemany(
                "INSERT INTO destination_identities VALUES (?,?,?)",
                ((run_id, name, value.model_dump_json()) for name, value in identities.items()),
            )

    def _addresses(self, run_id: str) -> dict[str, DestinationIdentity]:
        try:
            return self.destinations(run_id)
        except ValueError:
            return {}

    @staticmethod
    def _address_matches(entry: WALEntry, addresses: dict[str, DestinationIdentity]) -> bool:
        identity = addresses.get(entry.target_entity)
        if (
            not identity or identity.ambiguous_receipts or not identity.resource
            or identity.entity != entry.target_entity or not identity.accepts(entry.target_id)
        ):
            return False
        return entry.address_binding == execution.address_binding(
            identity, entry.run_id, entry.seq_no, entry.action.value, entry.target_entity,
            entry.target_id, entry.source_id, entry.patch_fields, entry.source_entity,
        )

    def reconciliation_current(self, run_id: str) -> bool:
        return self.ledger.reconciliation_current(run_id)

    def has_undo_attempt(self, run_id: str) -> bool:
        return self.ledger.has_undo_attempt(run_id)

    @staticmethod
    def _valid_undo(row: sqlite3.Row, addresses: dict[str, DestinationIdentity]) -> bool:
        entry = StateStore._wal_entry(row)
        evidence = row["undo_evidence"]
        return (
            (row["status"] == "APPLIED" and evidence in ("UNSUPPORTED", "NOT_APPLIED"))
            or (row["status"] == "COMPENSATED" and (
                evidence == "VERIFIED" or
                (evidence == "ABSENT" and row["action"] == "CREATED")
            ))
        ) and entry.undo_binding(evidence) == row["undo_binding"] and StateStore._address_matches(
            entry, addresses,
        )

    def verified_compensations(self, run_id: str) -> Iterable[WALEntry]:
        with self._lock:
            addresses = self._addresses(run_id)
            for row in self.conn.execute(
                "SELECT * FROM scoped_wal WHERE run_id=? AND status='COMPENSATED'", (run_id,),
            ):
                if self._valid_undo(row, addresses):
                    yield self._wal_entry(row)

    def undo_blocker(
        self, run_id: str, *, addresses: dict[str, DestinationIdentity] | None = None,
    ) -> dict[str, str] | None:
        """Never promote an old checkpoint or release an interrupted dispatch."""
        with self._lock:
            if addresses is None:
                addresses = self._addresses(run_id)
                if self.disputed_publication(run_id, addresses):
                    return self.identity_blocker()
            rows = self.conn.execute(
                """SELECT * FROM wal_entries WHERE run_id=? AND
                   (status!='APPLIED' OR undo_evidence IS NOT NULL OR undo_binding IS NOT NULL)""",
                (run_id,),
            )
            for row in rows:
                if self._valid_undo(row, addresses):
                    continue
                return {
                    "code": "ROLLBACK_BLOCKED",
                    "title": "Undo needs destination review",
                    "plain_english_reason": (
                        "A previous Undo operation could not be verified. Further changes "
                        "are blocked. Review destination records and audit history."
                    ),
                    "suggested_fix": "Check destination IDs and relationships against a backup.",
                    "technical_detail": "Missing, inconsistent or uncertain Undo evidence.",
                }
        return None

    def disputed_publication(
        self, run_id: str, addresses: dict[str, DestinationIdentity] | None = None,
    ) -> bool:
        """Detect invalid values retained by older writers without rewriting audit history."""
        with self._lock:
            if addresses is None:
                addresses = self._addresses(run_id)
            if not addresses:
                return False
            # A subsequent DELETE acknowledgement cannot attest to the original receipt.
            ambiguous = {name for name, item in addresses.items() if item.ambiguous_receipts}
            if ambiguous and any(
                entity in ambiguous for (entity,) in self.conn.execute(
                    """SELECT target_entity FROM write_intents WHERE run_id=?
                       UNION SELECT target_entity FROM wal_entries WHERE run_id=?""",
                    (run_id, run_id),
                )
            ):
                return True
            return any(
                entity in addresses and not addresses[entity].accepts(key)
                for entity, key in self.conn.execute(
                    """SELECT target_entity,target_id FROM wal_entries
                       WHERE run_id=? AND status='APPLIED' AND target_id!=''
                       AND action!='UNRESOLVED'""", (run_id,),
                )
            )

    def rollback_preflight(self, run_id: str) -> tuple[list[WALEntry], dict[str, str] | None]:
        """Read both ledgers from one snapshot, including runs with no compensation log."""
        with self._lock, self.conn:
            self.conn.execute("BEGIN")
            entries = self.get_applied_wal_reverse(run_id)
            addresses = self._addresses(run_id)
            blocker = self.undo_blocker(run_id, addresses=addresses) or rollback_blocker(
                entries, self.dispatching_count(run_id),
            )
            if blocker is None:
                # A membership conflict can survive even a previously empty refusal.
                uncertain = self.conn.execute(
                    """SELECT COUNT(*) FROM write_intents WHERE run_id=?
                       AND status='UNCERTAIN'""", (run_id,),
                ).fetchone()[0]
                blocker = rollback_blocker(
                    entries, uncertain + len(self._patch_conflicts(run_id, undo=True))
                    + len(self.repair_conflicts(run_id, undo=True))
                    + len(self.pending_sources(run_id)),
                )
            if not blocker and not all(self._address_matches(e, addresses) for e in entries):
                blocker = self.identity_blocker()
            if not blocker and (
                self.conn.execute(
                    "SELECT 1 FROM execution_scopes WHERE run_id=? AND inputs IS NOT NULL LIMIT 1",
                    (run_id,),
                ).fetchone() or execution.historical_gap(self.conn, run_id)
            ) and (
                any(e.owner is None for e in entries)
                or not execution.consistent_publications(self.conn, run_id)
            ):
                blocker = self.identity_blocker()
            return entries, blocker

    @staticmethod
    def identity_blocker() -> dict[str, str]:
        return {
            "code": "ROLLBACK_BLOCKED",
            "title": "Destination identity needs review",
            "plain_english_reason": "Undo could not verify the original destination and key.",
            "suggested_fix": "Review the original connection, schema and destination records.",
            "technical_detail": "Missing or incompatible destination selector evidence.",
        }

    def repair_exclusions(self, run_id: str, source: str, target: str) -> set[str]:
        """An unscoped, unresolved old receipt cannot safely release either namespace."""
        with self._lock:
            return {r[0] for r in self.conn.execute(
                """WITH held AS (
                     SELECT source_id FROM record_states WHERE run_id=? AND entity=?
                       AND status IN ('QUARANTINED','BLOCKED_ON_PARENT')
                   )
                   SELECT source_id FROM write_intents WHERE run_id=? AND source_entity=?
                   AND (status IN ('UNCERTAIN','DISPATCHING') OR group_id IS NOT NULL
                        OR operation!='migration') AND source_id IN held
                   UNION ALL SELECT source_id FROM scoped_wal
                   WHERE run_id=? AND target_entity=? AND status='APPLIED'
                   AND (owner IS NULL OR owner=?) AND source_id IN held""",
                (run_id, source, run_id, source, run_id, target, source),
            )}

    def unresolved_writes(self, run_id: str) -> set[tuple[str, str]]:
        """Return target entity and canonical source ID pairs requiring manual review."""
        with self._lock:
            return {
                (row["target_entity"], row["source_id"])
                for row in self.conn.execute(
                    """SELECT target_entity, source_id FROM wal_entries
                       WHERE run_id=? AND (action='UNRESOLVED' OR
                           undo_evidence IN ('DISPATCHING','UNCERTAIN')) AND status='APPLIED'
                       UNION ALL
                       SELECT target_entity, source_id FROM wal_entries
                       WHERE run_id=? AND action='UNKNOWN' AND target_id='' AND status='APPLIED'
                       UNION ALL
                       SELECT target_entity, source_id FROM write_intents
                       WHERE run_id=? AND status='DISPATCHING'
                       UNION ALL
                       SELECT target_entity, source_id FROM write_intents
                       WHERE run_id=? AND status='UNCERTAIN'""",
                    (run_id, run_id, run_id, run_id),
                )
            }

    def append_write_results(
        self, run_id: str, entity: str, results: list[WriteOperationResult]
    ) -> list[WriteOperationResult]:
        """Commit claims and revoke disputed mappings before releasing any results."""
        with self._lock, self.conn:
            return self._append_write_results(run_id, entity, results)

    @staticmethod
    def _valid_publication(
        row: WriteOperationResult, identity: DestinationIdentity | None,
    ) -> bool:
        # Preserve a bodyless fulfilment as UNKNOWN. It cannot publish a key.
        return (
            row.status != "SUCCEEDED" or row.target_id is None
            or identity is None or identity.accepts(row.target_id)
        )

    def _append_write_results(
        self, run_id: str, entity: str, results: list[WriteOperationResult],
        addresses: dict[str, DestinationIdentity] | None = None, *, source: str | None = None,
    ) -> list[WriteOperationResult]:
        if addresses is None:
            addresses = self.destinations(run_id)
        identity = addresses.get(entity)
        # Copies and assignments can bypass model validation after dispatch.
        results = [
            r if self._valid_publication(r.classify(), identity) else uncertain_write(r.source_id)
            for r in results
        ]
        entries = [
            (WALAction.from_write(r), entity, r.target_id or "", r.source_id, None)
            for r in results
            if r.status in {"SUCCEEDED", "UNCERTAIN"}
        ]
        ids = {tid for _, _, tid, _, _ in entries if tid}
        disputed: set[str] = set()
        self._insert_wal_bulk(run_id=run_id, entries=entries, addresses=addresses, source=source)
        for chunk in batched(ids, 900):
            marks = ",".join("(?)" for _ in chunk)
            rows = self.conn.execute(
                f"""WITH submitted(id) AS (VALUES {marks})
                    SELECT id FROM submitted WHERE EXISTS (
                        SELECT 1 FROM wal_entries
                        WHERE run_id=? AND target_entity=? AND target_id=submitted.id
                          AND action='UNRESOLVED' AND status='APPLIED'
                    ) OR EXISTS (
                        SELECT 1 FROM wal_entries
                        WHERE run_id=? AND target_entity=? AND target_id=submitted.id
                          AND action='CREATED' AND status='APPLIED'
                        GROUP BY target_id HAVING COUNT(*)>1
                    )""",
                (*chunk, run_id, entity, run_id, entity),
            )
            conflicts = tuple(row[0] for row in rows)
            if conflicts:
                self._revoke_claims(run_id, entity, conflicts)
                disputed.update(conflicts)
        return [
            uncertain_write(r.source_id)
            if r.status == "SUCCEEDED" and r.target_id in disputed else r
            for r in results
        ]

    def _revoke_claims(self, run_id: str, entity: str, ids: tuple[str, ...]) -> None:
        """Retain disputed IDs only in the ledger, including after a later batch."""
        marks = ",".join("?" for _ in ids)
        scope = f"run_id=? AND target_entity=? AND target_id IN ({marks})"
        params = (run_id, entity, *ids)
        self.conn.execute(
            f"""UPDATE wal_entries SET action='UNRESOLVED'
                WHERE {scope} AND status='APPLIED' AND action IN ('CREATED','UPDATED','UNKNOWN')""",
            params,
        )
        self.conn.execute(
            f"""UPDATE record_states SET status='QUARANTINED', target_id=NULL,
                    error_message='Conflicting creation claims. Review destination history.',
                    updated_at_utc=?
                WHERE (run_id, entity, source_id) IN (
                    SELECT run_id, source_entity, source_id FROM key_map WHERE {scope}
                )""",
            (datetime.now(UTC).isoformat(), *params),
        )
        self.conn.execute(
            f"""UPDATE write_intents SET status='UNCERTAIN' WHERE status='SUCCEEDED'
                AND (run_id,source_entity,target_entity,source_id) IN (
                    SELECT run_id,source_entity,target_entity,source_id FROM key_map
                    WHERE {scope} AND is_canonical=1
                )""",
            params,
        )
        self.conn.execute(f"DELETE FROM key_map WHERE {scope}", params)

    def append_wal(
        self,
        *,
        run_id: str,
        action: WALAction,
        target_entity: str,
        target_id: str,
        source_id: str,
        patch_fields: dict[str, Any] | None = None,
        repair_patch: bool = False,
    ) -> int:
        with self._lock, self.conn:
            return self._insert_wal_bulk(
                run_id=run_id,
                entries=[(action, target_entity, target_id, source_id, patch_fields)],
                patch_origin="repair" if repair_patch else None,
            )

    def get_applied_wal_reverse(self, run_id: str) -> list[WALEntry]:
        with self._lock:
            rows = self.conn.execute(
                """
                SELECT id, run_id, seq_no, action, target_entity, target_id,
                       source_id, patch_fields_json, status, undo_evidence, address_binding,
                       source_entity, owner
                FROM scoped_wal
                WHERE run_id = ? AND status = 'APPLIED'
                ORDER BY seq_no DESC
                """,
                (run_id,),
            ).fetchall()
        return [self._wal_entry(r) for r in rows]

    @staticmethod
    def _wal_entry(row: sqlite3.Row) -> WALEntry:
        return WALEntry(
            id=row["id"], run_id=row["run_id"], seq_no=row["seq_no"],
            action=WALAction(row["action"]), target_entity=row["target_entity"],
            target_id=row["target_id"], source_id=row["source_id"],
            patch_fields=_patch_fields(row["patch_fields_json"]), status=row["status"],
            undo_evidence=row["undo_evidence"], address_binding=row["address_binding"],
            source_entity=row["source_entity"],
            legacy_source=dict(row).get("owner") if not row["source_entity"] else None,
        )

    def append_wal_bulk(
        self,
        *,
        run_id: str,
        entries: list[tuple[WALAction, str, str, str, dict[str, Any] | None]],
    ) -> int:
        with self._lock, self.conn:
            return self._insert_wal_bulk(run_id=run_id, entries=entries)

    def _insert_wal_bulk(
        self,
        *,
        run_id: str,
        entries: list[tuple[WALAction, str, str, str, dict[str, Any] | None]],
        patch_origin: str | None = None,
        source: str | None = None,
        addresses: dict[str, DestinationIdentity] | None = None,
    ) -> int:
        """Append within the caller's transaction."""
        if not entries:
            return 0
        with self._lock:
            row = self.conn.execute(
                "SELECT COALESCE(MAX(seq_no), 0) AS max_seq FROM wal_entries WHERE run_id = ?",
                (run_id,),
            ).fetchone()
            base_seq = int(row["max_seq"])
            if addresses is None:
                addresses = self._addresses(run_id)
            rows_to_insert = [
                (
                    run_id,
                    base_seq + idx,
                    action.value,
                    tgt_entity,
                    str(tgt_id),
                    str(src_id),
                    json.dumps(patch_fields or {}, default=str),
                    patch_origin,
                    source,
                    execution.address_binding(
                        addresses[tgt_entity], run_id, base_seq + idx, action.value,
                        tgt_entity, str(tgt_id), str(src_id), patch_fields or {}, source,
                    ) if tgt_entity in addresses and addresses[tgt_entity].resource else None,
                )
                for idx, (action, tgt_entity, tgt_id, src_id, patch_fields) in enumerate(
                    entries, start=1
                )
            ]
            self.conn.executemany(
                """
                INSERT INTO wal_entries
                    (run_id, seq_no, action, target_entity, target_id,
                     source_id, patch_fields_json, status, patch_origin, source_entity,
                     address_binding)
                VALUES (?, ?, ?, ?, ?, ?, ?, 'APPLIED', ?, ?, ?)
                """,
                rows_to_insert,
            )
        return base_seq + len(entries)

    def begin_compensation(self, entries: list[WALEntry]) -> None:
        """Claim the exact pending chunk before allowing any external effect."""
        with self._lock, self.conn:
            self.conn.execute("BEGIN IMMEDIATE")
            self._check_pending(entries)
            cursor = self.conn.executemany(
                """UPDATE wal_entries SET undo_evidence='DISPATCHING', undo_binding=?
                   WHERE id=? AND status='APPLIED' AND (undo_evidence IS NULL
                   OR undo_evidence IN ('NOT_APPLIED','UNSUPPORTED'))""",
                ((e.undo_binding("DISPATCHING"), e.id) for e in entries),
            )
            if cursor.rowcount != len(entries):
                raise RuntimeError("Undo dispatch blocked by an earlier attempt")

    def _check_pending(self, entries: list[WALEntry], *, dispatching: bool = False) -> None:
        expected = {e.id: e for e in entries}
        for ids in batched(expected, 500):
            marks = ",".join("?" for _ in ids)
            for row in self.conn.execute(f"SELECT * FROM wal_entries WHERE id IN ({marks})", ids):
                entry = expected[row["id"]]
                evidence = "DISPATCHING" if dispatching else entry.undo_evidence
                if (
                    entry.run_id != row["run_id"] or entry.seq_no != row["seq_no"]
                    or entry.action != row["action"] or entry.target_entity != row["target_entity"]
                    or entry.target_id != row["target_id"] or entry.source_id != row["source_id"]
                    or entry.patch_fields != _patch_fields(row["patch_fields_json"])
                    or entry.source_entity != row["source_entity"]
                    or entry.address_binding != row["address_binding"]
                    or entry.status != row["status"] or evidence != row["undo_evidence"]
                    or row["undo_binding"] != (entry.undo_binding(evidence) if evidence else None)
                ):
                    raise RuntimeError("Undo membership changed. Review destination history.")

    def settle_compensation(
        self, entries: list[WALEntry], receipts: list[CompensationReceipt], source: str | None,
    ) -> int:
        """Commit a complete partition and its record states in one transaction."""
        identity = active_destination.get()
        if identity is None or any(r.destination != identity for r in receipts):
            raise ValueError("Inconsistent Undo resource")
        by_id = {r.target_id: r for r in receipts}
        if len(by_id) != len(receipts) or by_id.keys() != {e.target_id for e in entries}:
            raise ValueError("Inconsistent Undo membership")
        fields: dict[str, set[str]] = {}
        updates, records = [], []
        resolved = 0
        for entry in entries:
            receipt = by_id[entry.target_id]
            delete = entry.action == WALAction.CREATED
            if (
                entry.target_entity != receipt.entity
                or entry.action not in (WALAction.CREATED, WALAction.PATCH_CYCLE_FK)
                or receipt.action != ("delete" if delete else "patch_null")
            ):
                raise ValueError("Inconsistent Undo operation")
            fields.setdefault(entry.target_id, set()).update(entry.patch_fields)
            evidence = receipt.evidence.value
            status = "COMPENSATED" if receipt.verified else "APPLIED"
            updates.append((status, evidence, entry.undo_binding(evidence), entry.id))
            if receipt.verified:
                resolved += 1
                if delete and (entry.owner or source):
                    records.append(dict(
                        run_id=entry.run_id, entity=entry.owner or source,
                        source_id=entry.source_id,
                        status=RecordStatus.COMPENSATED, target_id=entry.target_id,
                    ))
        if any(r.fields != fields[r.target_id] for r in receipts):
            raise ValueError("Inconsistent Undo fields")
        with self._lock, self.conn:
            self.conn.execute("BEGIN IMMEDIATE")
            self._check_pending(entries, dispatching=True)
            cursor = self.conn.executemany(
                """UPDATE wal_entries SET status=?, undo_evidence=?, undo_binding=?
                   WHERE id=? AND status='APPLIED' AND undo_evidence='DISPATCHING'""",
                updates,
            )
            if cursor.rowcount != len(entries):
                raise RuntimeError("Undo settlement blocked. Review destination history.")
            self._set_record_states_bulk(records)
        return resolved

    def checkpoint_wal(self) -> None:
        """Flush WAL frames safely back into the main SQLite database file."""
        with self._lock:
            self.conn.execute("PRAGMA wal_checkpoint(TRUNCATE);")

    def close(self) -> None:
        with self._lock:
            self.conn.close()
