"""Durable SQLite ledger for key_map crosswalks, record states, checkpoints, and WAL."""

from __future__ import annotations

import json
import sqlite3
from datetime import UTC, datetime
from enum import StrEnum
from pathlib import Path
from typing import Any

from pydantic import BaseModel

from gtadx.engine.events import RunEvent, RunEventType
from gtadx.hitl.gates import RunState


class RecordStatus(StrEnum):
    """Per-record execution and quarantine lifecycle states."""

    PENDING = "PENDING"
    SUCCEEDED = "SUCCEEDED"
    REJECTED = "REJECTED"
    BLOCKED_ON_PARENT = "BLOCKED_ON_PARENT"
    QUARANTINED = "QUARANTINED"
    COMPENSATED = "COMPENSATED"


class WALAction(StrEnum):
    """Compensatable write actions logged in the Write-Ahead Log."""

    INSERT = "INSERT"
    PATCH_CYCLE_FK = "PATCH_CYCLE_FK"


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


class StateStore:
    """Durable SQLite state store managing runs, key_map, record states, and WAL."""

    def __init__(self, db_path: Path | str = ":memory:") -> None:
        if isinstance(db_path, Path):
            db_path.parent.mkdir(parents=True, exist_ok=True)
        self.conn = sqlite3.connect(str(db_path), timeout=30.0, check_same_thread=False)
        self.conn.row_factory = sqlite3.Row
        self.conn.execute("PRAGMA journal_mode=WAL;")
        self.conn.execute("PRAGMA busy_timeout=5000;")
        self._init_schema()

    def _init_schema(self) -> None:
        self.conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS pipeline_runs (
                run_id TEXT PRIMARY KEY,
                state TEXT NOT NULL,
                source_name TEXT NOT NULL,
                target_name TEXT NOT NULL,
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

            CREATE TABLE IF NOT EXISTS hygiene_lineage (
                run_id TEXT NOT NULL,
                entity TEXT NOT NULL,
                golden_source_id TEXT NOT NULL,
                merged_source_id TEXT NOT NULL,
                PRIMARY KEY (run_id, entity, merged_source_id)
            );

            CREATE TABLE IF NOT EXISTS checkpoints (
                run_id TEXT NOT NULL,
                entity TEXT NOT NULL,
                cursor_value TEXT NOT NULL,
                updated_at_utc TEXT NOT NULL,
                PRIMARY KEY (run_id, entity)
            );
            """
        )
        self.conn.commit()

    def upsert_run(
        self,
        *,
        run_id: str,
        state: RunState,
        source_name: str,
        target_name: str,
    ) -> None:
        now = datetime.now(UTC).isoformat()
        self.conn.execute(
            """
            INSERT INTO pipeline_runs
                (run_id, state, source_name, target_name, created_at_utc, updated_at_utc)
            VALUES (?, ?, ?, ?, ?, ?)
            ON CONFLICT(run_id) DO UPDATE SET
                state = excluded.state,
                updated_at_utc = excluded.updated_at_utc
            """,
            (run_id, state.value, source_name, target_name, now, now),
        )
        self.conn.commit()

    def get_run_state(self, run_id: str) -> RunState | None:
        row = self.conn.execute(
            "SELECT state FROM pipeline_runs WHERE run_id = ?",
            (run_id,),
        ).fetchone()
        return RunState(row["state"]) if row else None

    def get_run_info(self, run_id: str) -> dict[str, Any] | None:
        row = self.conn.execute(
            "SELECT run_id, state, source_name, target_name FROM pipeline_runs WHERE run_id = ?",
            (run_id,),
        ).fetchone()
        return dict(row) if row else None

    def list_runs(self) -> list[dict[str, Any]]:
        rows = self.conn.execute(
            """
            SELECT run_id, state, source_name, target_name, created_at_utc, updated_at_utc
            FROM pipeline_runs
            ORDER BY updated_at_utc DESC
            """
        ).fetchall()
        return [dict(r) for r in rows]

    def record_hygiene_lineage(
        self,
        *,
        run_id: str,
        entity: str,
        golden_to_merged: dict[str, list[str]],
    ) -> None:
        for golden_id, merged_ids in golden_to_merged.items():
            for sid in merged_ids:
                self.conn.execute(
                    """
                    INSERT INTO hygiene_lineage
                        (run_id, entity, golden_source_id, merged_source_id)
                    VALUES (?, ?, ?, ?)
                    ON CONFLICT(run_id, entity, merged_source_id) DO UPDATE SET
                        golden_source_id = excluded.golden_source_id
                    """,
                    (run_id, entity, str(golden_id), str(sid)),
                )
        self.conn.commit()

    def resolve_golden_source_id(self, run_id: str, entity: str, source_id: str) -> str:
        row = self.conn.execute(
            """
            SELECT golden_source_id FROM hygiene_lineage
            WHERE run_id = ? AND entity = ? AND merged_source_id = ?
            """,
            (run_id, entity, str(source_id)),
        ).fetchone()
        return str(row["golden_source_id"]) if row else str(source_id)

    def get_merged_source_ids(self, run_id: str, entity: str, golden_source_id: str) -> list[str]:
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

    def lookup_target_id(
        self,
        run_id: str,
        source_entity: str,
        source_id: str,
    ) -> str | None:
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

    def list_quarantined_records(self, run_id: str) -> list[dict[str, Any]]:
        """Return all QUARANTINED records with stored payloads and heal_attempt counters."""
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
        row = self.conn.execute(
            "SELECT COALESCE(MAX(seq_no), 0) AS max_seq FROM run_events WHERE run_id = ?",
            (run_id,),
        ).fetchone()
        next_seq = int(row["max_seq"]) + 1
        now = datetime.now(UTC).isoformat()
        clean_payload = payload or {}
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
        rows = self.conn.execute(
            """
            SELECT run_id, seq_no, event_type, payload_json, timestamp_utc
            FROM run_events
            WHERE run_id = ? AND seq_no > ?
            ORDER BY seq_no ASC
            """,
            (run_id, since_seq),
        ).fetchall()
        return [
            RunEvent(
                run_id=str(r["run_id"]),
                seq_no=int(r["seq_no"]),
                event_type=RunEventType(r["event_type"]),
                payload=json.loads(r["payload_json"]),
                timestamp_utc=str(r["timestamp_utc"]),
            )
            for r in rows
        ]

    def get_record_status(self, run_id: str, entity: str, source_id: str) -> RecordStatus | None:
        row = self.conn.execute(
            """
            SELECT status FROM record_states
            WHERE run_id = ? AND entity = ? AND source_id = ?
            """,
            (run_id, entity, str(source_id)),
        ).fetchone()
        return RecordStatus(row["status"]) if row else None

    def count_record_statuses(self, run_id: str) -> dict[str, int]:
        rows = self.conn.execute(
            "SELECT status, COUNT(*) AS cnt FROM record_states WHERE run_id = ? GROUP BY status",
            (run_id,),
        ).fetchall()
        return {str(r["status"]): int(r["cnt"]) for r in rows}

    def list_record_states(self, run_id: str, entity: str | None = None) -> list[dict[str, Any]]:
        if entity is None:
            rows = self.conn.execute(
                "SELECT * FROM record_states WHERE run_id = ? ORDER BY entity, source_id",
                (run_id,),
            ).fetchall()
        else:
            rows = self.conn.execute(
                "SELECT * FROM record_states WHERE run_id = ? AND entity = ? ORDER BY source_id",
                (run_id, entity),
            ).fetchall()
        return [dict(r) for r in rows]

    def append_wal(
        self,
        *,
        run_id: str,
        action: WALAction,
        target_entity: str,
        target_id: str,
        source_id: str,
        patch_fields: dict[str, Any] | None = None,
    ) -> int:
        row = self.conn.execute(
            "SELECT COALESCE(MAX(seq_no), 0) AS max_seq FROM wal_entries WHERE run_id = ?",
            (run_id,),
        ).fetchone()
        next_seq = int(row["max_seq"]) + 1
        self.conn.execute(
            """
            INSERT INTO wal_entries
                (run_id, seq_no, action, target_entity, target_id,
                 source_id, patch_fields_json, status)
            VALUES (?, ?, ?, ?, ?, ?, ?, 'APPLIED')
            """,
            (
                run_id,
                next_seq,
                action.value,
                target_entity,
                str(target_id),
                str(source_id),
                json.dumps(patch_fields or {}, default=str),
            ),
        )
        self.conn.commit()
        return next_seq

    def get_applied_wal_reverse(self, run_id: str) -> list[WALEntry]:
        rows = self.conn.execute(
            """
            SELECT id, run_id, seq_no, action, target_entity, target_id,
                   source_id, patch_fields_json, status
            FROM wal_entries
            WHERE run_id = ? AND status = 'APPLIED'
            ORDER BY seq_no DESC
            """,
            (run_id,),
        ).fetchall()
        return [
            WALEntry(
                id=int(r["id"]),
                run_id=str(r["run_id"]),
                seq_no=int(r["seq_no"]),
                action=WALAction(r["action"]),
                target_entity=str(r["target_entity"]),
                target_id=str(r["target_id"]),
                source_id=str(r["source_id"]),
                patch_fields=json.loads(r["patch_fields_json"]),
                status=str(r["status"]),
            )
            for r in rows
        ]

    def mark_wal_compensated(self, entry_id: int) -> None:
        self.conn.execute(
            "UPDATE wal_entries SET status = 'COMPENSATED' WHERE id = ?",
            (entry_id,),
        )
        self.conn.commit()

    def close(self) -> None:
        self.conn.close()
