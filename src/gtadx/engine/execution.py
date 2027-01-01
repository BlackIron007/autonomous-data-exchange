"""Execution coverage is independent of the destination's read capabilities."""

from __future__ import annotations

import hashlib
import json
import sqlite3
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Literal

from gtadx.connectors.identity import DestinationIdentity, fingerprint
from gtadx.engine.financial import approved_settlements, intact, latest_snapshot
from gtadx.hitl.gates import GateDecisionType, GateName, compute_artifact_hash
from gtadx.schema.ir import EntitySchema, MappingSpec
from gtadx.strict_json import strict_json

if TYPE_CHECKING:
    from gtadx.engine.source_identity import SourceIdentities
    from gtadx.engine.state import StateStore
    from gtadx.hitl.ledger import HITLLedger

ExecutionStatus = Literal["COMPLETE", "HELD", "INCOMPLETE"]
_LIMIT = 10_000


@dataclass(frozen=True)
class Obligation:
    source: str
    target: str
    raw: int
    excluded: int
    merged: int
    invalid: int
    identities: str
    inputs: str | None
    deferred: bool


def _membership(cursor: Any) -> tuple[int, str]:
    """Hash a binary-sorted stream with unambiguous framing in bounded memory."""
    count = 0
    digest = hashlib.sha256()
    while rows := cursor.fetchmany(_LIMIT):
        count += len(rows)
        block = json.dumps([r[0] for r in rows], ensure_ascii=False, separators=(",", ":"))
        digest.update(block[1:-1].encode())
        digest.update(b",")
    return count, digest.hexdigest()


def settlement_digest(conn: sqlite3.Connection, run_id: str) -> str:
    """Detect replacement of even a valid sealed submission during a read."""
    seals = _membership(conn.execute(
        """SELECT json_array(migration_digest,group_digest,numeric_digest,financial_digest)
           FROM write_intents WHERE run_id=? AND status='SUCCEEDED'
           ORDER BY source_entity,target_entity,operation,source_id""", (run_id,),
    ))[1]
    scopes = conn.execute(
        "SELECT * FROM execution_scopes WHERE run_id=? ORDER BY source", (run_id,),
    )
    return compute_artifact_hash([seals, [tuple(row) for row in scopes]])


def staged_obligation(
    con: Any, idx: int, identity: SourceIdentities, source: str, target: str, *,
    raw: int, excluded: int, merged: int, invalid: int, shared: bool, deferred: bool,
) -> Obligation:
    """Freeze membership before any phase runs, including zero-row sources."""
    pk = '"' + identity.primary.replace('"', '""') + '"'
    query = f"SELECT CAST({pk} AS VARCHAR) AS sid FROM clean_{idx}"
    if invalid:
        from gtadx.engine.source_identity import ISSUE

        # Repeated or anonymous occurrences are counted separately in source_hold_counts.
        query += (
            f" UNION ALL SELECT DISTINCT CAST({pk} AS VARCHAR) FROM raw_{idx}"
            f" WHERE {ISSUE} IS NOT NULL AND {pk} IS NOT NULL"
        )
    _, identities = _membership(con.execute(query + " ORDER BY sid"))
    inputs = None
    if shared:
        sizes = con.execute(
            f"SELECT (SELECT count(*) FROM raw_{idx}), (SELECT count(*) FROM clean_{idx})"
        ).fetchone()
        if sizes != (raw, raw - excluded - merged - invalid):
            raise ExecutionReviewError("Review incomplete shared source staging.")
        # Bind the retained data for still-undispatched siblings without storing row bodies.
        tables = ["raw", "clean"]
        if identity.alternates:
            tables.append("competing")
        # Pack the columns explicitly. A column named like a table alias would
        # otherwise shadow the row expression and leave sibling fields unbound.
        hashes = " UNION ALL ".join(
            f"SELECT '{name}' || sha256(to_json(struct_pack(*COLUMNS(*)))) FROM {name}_{idx}"
            for name in tables
        )
        _, inputs = _membership(con.execute(hashes + " ORDER BY 1"))
    return Obligation(source, target, raw, excluded, merged, invalid, identities, inputs, deferred)


def schema_mapping(mapping: MappingSpec) -> dict[str, Any]:
    """Gate 1 excludes the rules and merge selections authorized at Gate 2."""
    mapping_payload = mapping.model_dump(mode="json")
    for entity_mapping in mapping_payload.get("entities", []):
        if isinstance(entity_mapping, dict):
            entity_mapping.pop("business_rules", None)
            entity_mapping.pop("excluded_cluster_ids", None)
            entity_mapping.pop("included_cluster_ids", None)
    return mapping_payload


def address_binding(
    identity: DestinationIdentity, run: str, seq: int, action: str,
    target: str, key: str, sid: str, fields: dict[str, Any], source: str | None,
) -> str:
    """The same receipt must identify the destination for verification and Undo."""
    return fingerprint(
        identity.binding, run, seq, action, target, key, sid, fields,
        *([source] if source is not None else []),
    )


def submission_contract(
    run: str, source: str, schema: EntitySchema, mode: str,
    relationships: list[Any], deferred: set[str], policy: str | None,
) -> str:
    """Keep the original standard write contract byte-compatible."""
    return compute_artifact_hash([
        run, source, schema.name, mode, schema.primary_key, schema.external_id_field,
        relationships, sorted(deferred), *([policy] if policy else []),
    ])


def failure_detail() -> dict[str, str]:
    return {
        "code": "EXECUTION_INCOMPLETE",
        "title": "Transfer incomplete",
        "plain_english_reason": "Some approved source work lacks a verified outcome.",
        "suggested_fix": "Review the retained source and dispatch history before resuming.",
        "technical_detail": "Execution coverage does not match the approved source mappings.",
    }


def read_report(raw: str) -> dict[str, Any] | None:
    """Malformed report bytes cannot establish execution or replay authority."""
    try:
        data = strict_json(raw)
    except (TypeError, ValueError):
        return None
    if not isinstance(data, dict) or not isinstance(data.get("entities", []), list):
        return None
    if not all(isinstance(e, dict) for e in data.get("entities", [])):
        return None
    return data


def historical_gap(conn: sqlite3.Connection, run_id: str) -> bool:
    """Prior target-only plans cannot attest to finishing all their source mappings."""
    if conn.execute(
        """SELECT count(*) FROM sqlite_master WHERE type='table'
           AND name IN ('hitl_gate_artifacts','pipeline_runs')"""
    ).fetchone()[0] != 2:
        return False
    run = conn.execute(
        "SELECT state,error_detail_json FROM pipeline_runs WHERE run_id=?", (run_id,),
    ).fetchone()
    if run and run[0] == "QUARANTINE_REVIEW" and run[1] and (
        json.loads(run[1]).get("code") == "EXECUTION_INCOMPLETE"
    ):
        return True
    report = conn.execute(
        "SELECT report_json,report_digest FROM reconciliation_reports WHERE run_id=?", (run_id,),
    ).fetchone()
    snapshot = latest_snapshot(conn, run_id)
    if snapshot and (not report or snapshot != report[0]):
        return True
    data = read_report(report[0]) if report else {}
    if data is None:
        return True
    if data.get("execution_status"):
        recorded = data.get("entities", [])
        financial = any(e.get("financial_checks") for e in recorded)
        # A held transfer can verify its settled subset. It can never support
        # a claim that execution finished, even if someone changes the run state.
        if data["execution_status"] != "COMPLETE" and not (
            data["execution_status"] == "HELD" and financial and run
            and run[0] == "QUARANTINE_REVIEW"
        ):
            return True
        # A stale success cannot outlive its source obligations or a restarted visit.
        visits = conn.execute(
            """SELECT source,target,inserted,patched,raw,excluded,merged FROM execution_scopes
               WHERE run_id=? AND (NOT ? OR (
                   length(inputs)=64 AND inputs NOT GLOB '*[^0-9a-f]*'
               ))""", (run_id, financial),
        )
        required = {
            (e.get("source_entity"), e.get("target_entity"), 1, 1, e.get("source_total_rows"),
             e.get("excluded_by_rule_count", 0), e.get("merged_duplicates_count", 0))
            for e in recorded
        }
        if not required or len(required) != len(recorded) or set(map(tuple, visits)) != required:
            return True
        # A preserved report cannot replace missing settlement evidence on reopen.
        shared = len({e["target_entity"] for e in recorded}) < len(recorded)
        if financial or snapshot or conn.execute(
            "SELECT 1 FROM write_intents WHERE run_id=? AND financial_digest IS NOT NULL LIMIT 1",
            (run_id,),
        ).fetchone():
            if not financial or not snapshot or data.get("coverage_version") != 1:
                return True
            if data.get("report_revision") and report[1] != compute_artifact_hash(data):
                return True
            if not approved_settlements(conn, run_id, recorded):
                return True
        return (shared or financial) and not consistent_publications(conn, run_id)
    schema = conn.execute(
        "SELECT artifact_json FROM hitl_gate_artifacts WHERE run_id=? AND gate=?",
        (run_id, GateName.SCHEMA_APPROVAL),
    ).fetchone()
    entities = json.loads(schema[0]).get("mapping", {}).get("entities", []) if schema else []
    if any(e.get("financial_checks") for e in data.get("entities", [])) or (
        (report or (run and run[0] == "COMPLETED"))
        and any(e.get("financial_controls") for e in entities)
    ):
        return True
    if not entities and not run:
        return False
    for group in (entities, data.get("entities", [])):
        targets = [e.get("target_entity") for e in group]
        if len(set(targets)) < len(targets):
            return True
    return False


class ExecutionReviewError(ValueError):
    """The original execution cannot be safely reconstructed."""


def _alias_count(conn: sqlite3.Connection, run_id: str, src: str, target: str) -> int:
    return conn.execute(
        """SELECT count(*) FROM hygiene_lineage h
           JOIN key_map a ON a.run_id=h.run_id AND a.source_entity=h.entity
             AND a.source_id=h.merged_source_id AND a.is_canonical=0
             AND a.merged_into_source_id=h.golden_source_id
           JOIN key_map k ON k.run_id=h.run_id AND k.source_entity=h.entity
             AND k.source_id=h.golden_source_id AND k.target_id=a.target_id
             AND k.is_canonical=1 AND a.target_entity=k.target_entity
           WHERE h.run_id=? AND h.entity=? AND k.target_entity=?""",
        (run_id, src, target),
    ).fetchone()[0]


def consistent_publications(conn: sqlite3.Connection, run_id: str) -> bool:
    """Corroborate shared publications before reporting, recovery or compensation."""
    settled = dict(conn.execute(
        """SELECT source_entity,COUNT(*) FROM key_map
           WHERE run_id=? AND is_canonical=1 GROUP BY source_entity""", (run_id,),
    ))
    counts = conn.execute(
        """SELECT
           (SELECT COUNT(*) FROM write_intents WHERE run_id=? AND status='SUCCEEDED'
            AND operation IN ('migration','repair','dependent')),
           (SELECT COUNT(*) FROM record_states WHERE run_id=?
            AND status IN ('SUCCEEDED','COMPENSATED')),
           (SELECT COUNT(*) FROM wal_entries WHERE run_id=? AND action!='PATCH_CYCLE_FK'),
           (SELECT COUNT(*) FROM execution_publications WHERE run_id=?)""",
        (run_id,) * 4,
    ).fetchone()
    total = sum(settled.values())
    if any(count != total for count in counts) or conn.execute(
        """SELECT 1 FROM wal_entries WHERE run_id=? AND action='CREATED'
           GROUP BY target_entity,target_id HAVING COUNT(*)>1 LIMIT 1""", (run_id,),
    ).fetchone():
        return False
    # These events count newly settled records only. They can contradict a truncated
    # ledger but can never justify an outcome in place of a durable receipt.
    announced = sum(
        json.loads(row[0]).get("succeeded", 0) for row in conn.execute(
            """SELECT payload_json FROM run_events
               WHERE run_id=? AND event_type='BATCH_PROGRESS'""", (run_id,),
        )
    )
    if announced > total:
        return False
    # An atomic group can finish without any per-batch progress events.
    if conn.execute(
        "SELECT 1 FROM sqlite_master WHERE name='reconciliation_reports'"
    ).fetchone():
        row = conn.execute(
            "SELECT report_json FROM reconciliation_reports WHERE run_id=?", (run_id,),
        ).fetchone()
        report = json.loads(row[0]) if row else {}
        status = report.get("execution_status")
        if report and status in ("COMPLETE", None):
            # Before v3.39 only the first source of each target was visited. Its
            # eligible rows still require receipts even if progress was pruned.
            visited = set()
            for entity in report.get("entities", []):
                target, source = entity.get("target_entity"), entity.get("source_entity")
                if not status and target in visited:
                    continue
                visited.add(target)
                expected = entity.get("expected_target_rows")
                if not target or not source or settled.get(source, 0) != expected:
                    return False
                merged = entity.get("merged_duplicates_count", 0)
                if status and merged and _alias_count(conn, run_id, source, target) != merged:
                    return False
            if not visited:
                return False
    return True


def shared_resume(
    state: StateStore, ledger: HITLLedger, run_id: str, mapping: MappingSpec,
) -> bool:
    """Fence a previous shared run before replacing any approval or staging evidence."""
    schema = ledger.get_gate_artifact(run_id, GateName.SCHEMA_APPROVAL)
    old = schema["payload"].get("mapping", {}).get("entities", []) if schema else []
    targets = [m["target_entity"] for m in old]
    shared = len(targets) != len(set(targets)) or len(mapping.entities) != len({
        m.target_entity for m in mapping.entities
    })
    financial = any(e.get("financial_controls") for e in old) or any(
        em.financial_controls for em in mapping.entities
    )
    if financial:
        decision = ledger.get_latest_decision(run_id, GateName.SCHEMA_APPROVAL)
        if decision and (
            not schema or decision.decision == GateDecisionType.REJECTED
            or compute_artifact_hash(schema["payload"]) != decision.artifact_hash
            or schema["artifact_hash"] != decision.artifact_hash
            or not any(em.financial_controls for em in mapping.entities)
        ):
            raise ExecutionReviewError("Review changed financial approval.")
    if not shared and not financial:
        if schema:
            return False
        # A missing approval cannot turn previous shared work into a fresh single-source run.
        with state._lock:
            if state.conn.execute(
                "SELECT 1 FROM execution_scopes WHERE run_id=? AND inputs IS NOT NULL LIMIT 1",
                (run_id,),
            ).fetchone() or historical_gap(state.conn, run_id):
                raise ExecutionReviewError("Review missing shared schema approval.")
        return False
    if not state.destinations(run_id):
        with state._lock:
            if state.conn.execute(
                """SELECT 1 FROM write_intents WHERE run_id=?
                   UNION ALL SELECT 1 FROM wal_entries WHERE run_id=?
                   UNION ALL SELECT 1 FROM record_states WHERE run_id=?
                   UNION ALL SELECT 1 FROM key_map WHERE run_id=?
                   UNION ALL SELECT 1 FROM reconciliation_reports WHERE run_id=?
                   UNION ALL SELECT 1 FROM run_events WHERE run_id=?
                     AND event_type='BATCH_PROGRESS' LIMIT 1""", (run_id,) * 6,
            ).fetchone():
                raise ExecutionReviewError("Review missing shared destination bindings.")
        return False
    gates = {}
    for gate in (GateName.SCHEMA_APPROVAL, GateName.HYGIENE_APPROVAL, GateName.EXECUTION_APPROVAL):
        artifact = ledger.get_gate_artifact(run_id, gate)
        if not artifact or (
            compute_artifact_hash(artifact["payload"]) != artifact["artifact_hash"]
            or not ledger.has_valid_approval(
                run_id=run_id, gate=gate, expected_hash=artifact["artifact_hash"],
            )
        ):
            raise ExecutionReviewError("Review missing or changed shared approvals.")
        gates[gate] = artifact
    with state._lock, state.conn:
        state.conn.execute(
            """INSERT OR IGNORE INTO execution_history
               SELECT p.run_id,p.state,?,r.report_json FROM pipeline_runs p
               LEFT JOIN reconciliation_reports r ON r.run_id=p.run_id WHERE p.run_id=?""",
            (json.dumps(gates), run_id),
        )
    with state._lock:
        # A missing intent is proof of non-dispatch only with an intact write-ahead
        # contract and no contradictory crosswalk, compensation or record evidence.
        if financial and not intact(state.conn, run_id, old):
            raise ExecutionReviewError("Review changed financial evidence.")
        if not consistent_publications(state.conn, run_id):
            raise ExecutionReviewError("Review inconsistent shared destination history.")
        if state.conn.execute(
            "SELECT 1 FROM wal_entries WHERE run_id=? AND source_entity IS NOT NULL LIMIT 1",
            (run_id,),
        ).fetchone() and not state.conn.execute(
            "SELECT 1 FROM execution_scopes WHERE run_id=? AND inputs IS NOT NULL LIMIT 1",
            (run_id,),
        ).fetchone():
            raise ExecutionReviewError("Review missing shared execution obligations.")
        addresses = state.destinations(run_id)
        for row in state.conn.execute(
            "SELECT * FROM scoped_wal WHERE run_id=? AND source_entity IS NULL", (run_id,),
        ):
            entry = state._wal_entry(row)
            if not entry.owner or not state._address_matches(entry, addresses):
                raise ExecutionReviewError("Review historical receipt ownership.")
    return True


def check_execution_approval(
    ledger: HITLLedger, run_id: str, mapping: MappingSpec,
    estimates: dict[str, int], current: dict[str, Any],
) -> None:
    """Only the known change to the old target count is compatible with automatic resume."""
    approval = ledger.get_gate_artifact(run_id, GateName.EXECUTION_APPROVAL)
    if approval and approval["payload"] == current:
        return
    # v3.38 listed one target per source but only retained the last source's estimate.
    # A changed risk score, warning, side effect or sequence still requires review.
    legacy = dict(current)
    legacy["affected_entities"] = [em.target_entity for em in mapping.entities]
    legacy["estimated_inserts"] = {
        em.target_entity: estimates[em.source_entity] for em in mapping.entities
    }
    if not approval or approval["payload"] != legacy:
        raise ExecutionReviewError("Review changed shared execution risks before resuming.")


def initialize(conn: sqlite3.Connection) -> None:
    """Install receipt evidence on each ledger connection, including standalone readers."""
    columns = {row[1] for row in conn.execute("PRAGMA table_info(write_intents)")}
    if not columns:
        return  # An approval-only ledger has no migration schema.
    for column in ("financial_digest", "numeric_digest"):
        if column not in columns:
            conn.execute(f"ALTER TABLE write_intents ADD COLUMN {column} TEXT")
    conn.executescript("""
        CREATE TEMP VIEW IF NOT EXISTS execution_publications AS
            SELECT k.run_id,k.source_entity,k.target_entity,k.source_id,w.status,
                   r.target_id,r.payload_json,i.operation,i.financial_digest,i.repair_approval,
                   i.numeric_digest,i.migration_digest,w.seq_no,w.action,w.patch_fields_json,
                   w.address_binding,w.source_entity AS wal_source
            FROM key_map k
            JOIN record_states r ON r.run_id=k.run_id AND r.entity=k.source_entity
              AND r.source_id=k.source_id AND r.target_id=k.target_id
            JOIN write_intents i ON i.run_id=k.run_id AND i.source_entity=k.source_entity
              AND i.source_id=k.source_id AND i.target_entity=k.target_entity
              AND i.operation IN ('migration','repair','dependent')
              AND i.status='SUCCEEDED' AND (
                (i.operation='migration' AND (i.migration_digest IS NOT NULL
                                             OR i.group_digest IS NOT NULL))
                OR (i.operation IN ('repair','dependent') AND i.repair_binding IS NOT NULL))
            JOIN scoped_wal w ON w.run_id=k.run_id AND w.target_entity=k.target_entity
              AND w.target_id=k.target_id AND w.source_id=k.source_id AND w.owner=k.source_entity
              AND w.action IN ('CREATED','UPDATED','UNKNOWN')
            WHERE k.is_canonical=1 AND k.merged_into_source_id=k.source_id AND
              ((w.status='APPLIED' AND r.status='SUCCEEDED') OR
               (w.status='COMPENSATED' AND r.status='COMPENSATED'));
        CREATE TABLE IF NOT EXISTS execution_scopes (
            run_id TEXT NOT NULL, source TEXT NOT NULL, target TEXT NOT NULL,
            raw INTEGER NOT NULL, excluded INTEGER NOT NULL, merged INTEGER NOT NULL,
            invalid INTEGER NOT NULL, identities TEXT NOT NULL, inputs TEXT,
            inserted INTEGER NOT NULL, patched INTEGER NOT NULL,
            PRIMARY KEY(run_id,source)
        ) WITHOUT ROWID;
        CREATE TABLE IF NOT EXISTS execution_history (
            run_id TEXT PRIMARY KEY, state TEXT NOT NULL, gates TEXT NOT NULL,
            report_json TEXT
        );
    """)


def register(state: StateStore, run_id: str, obligations: list[Obligation]) -> None:
    """Reset visit evidence on every execution, including resume."""
    with state._lock, state.conn:
        state.conn.execute("BEGIN IMMEDIATE")
        previous = {
            r[0]: tuple(r[1:]) for r in state.conn.execute(
                """SELECT source,target,raw,excluded,merged,invalid,identities,inputs
                   FROM execution_scopes WHERE run_id=?""",
                (run_id,),
            )
        }
        if any(row[-1] is not None for row in previous.values()) and previous != {
            o.source: (o.target, o.raw, o.excluded, o.merged, o.invalid, o.identities, o.inputs)
            for o in obligations
        }:
            raise ExecutionReviewError("Shared input changed. Review destination history.")
        state.conn.execute("DELETE FROM execution_scopes WHERE run_id=?", (run_id,))
        state.conn.executemany(
            """INSERT INTO execution_scopes VALUES (?,?,?,?,?,?,?,?,?,0,?)""",
            ((run_id, o.source, o.target, o.raw, o.excluded, o.merged, o.invalid,
              o.identities, o.inputs, not o.deferred) for o in obligations),
        )


def visited(
    state: StateStore, run_id: str, source: str, *,
    deferred: dict[str, dict[str, Any]] | None = None,
) -> None:
    """Credit Pass 2 only if every supplied reference has a hold or patch intent."""
    with state._lock, state.conn:
        if deferred:
            covered = sum(
                sid in deferred for sid, in state.conn.execute(
                    """SELECT r.source_id FROM record_states r
                       JOIN execution_scopes s ON s.run_id=r.run_id AND s.source=r.entity
                       LEFT JOIN write_intents i ON i.run_id=s.run_id AND i.source_entity=s.source
                         AND i.target_entity=s.target AND i.operation='cycle_patch'
                         AND i.source_id=r.source_id
                       WHERE r.run_id=? AND r.entity=?
                         AND (r.status!='SUCCEEDED' OR i.source_id IS NOT NULL)""",
                    (run_id, source),
                )
            )
            if covered != len(deferred):
                return
        column = "patched" if deferred is not None else "inserted"
        state.conn.execute(
            f"UPDATE execution_scopes SET {column}=1 WHERE run_id=? AND source=?",
            (run_id, source),
        )


def _outcomes(conn: sqlite3.Connection, run_id: str, src: str, target: str) -> tuple[int, str]:
    # One ordered query per mapping. A record alone, an alias or a bare intent cannot
    # stand in for a canonical publication with the corresponding applied receipt.
    return _membership(conn.execute(
        """SELECT source_id FROM execution_publications
           WHERE run_id=? AND source_entity=? AND target_entity=? AND status='APPLIED'
           UNION ALL
           SELECT source_id FROM record_states WHERE run_id=? AND entity=?
             AND status IN ('BLOCKED_ON_PARENT','QUARANTINED')
           ORDER BY 1""", (run_id, src, target, run_id, src),
    ))


def execution_status(
    state: StateStore, run_id: str, mapping: MappingSpec,
) -> dict[str, ExecutionStatus]:
    """Compare exact canonical membership, approvals and durable outcomes independently."""
    with state._lock:
        conn = state.conn
        scopes = {r["source"]: r for r in conn.execute(
            "SELECT * FROM execution_scopes WHERE run_id=?", (run_id,),
        )}
        results: dict[str, ExecutionStatus] = dict.fromkeys(
            (m.source_entity for m in mapping.entities), "INCOMPLETE",
        )
        if results.keys() != scopes.keys() or len(results) != len(mapping.entities):
            return results
        extras = dict(conn.execute(
            "SELECT entity,extra FROM source_hold_counts WHERE run_id=?", (run_id,),
        ))
        records = {src: (count, paused) for src, count, paused in conn.execute(
            """SELECT entity,count(*),max(status!='SUCCEEDED') FROM record_states
               WHERE run_id=? GROUP BY entity""", (run_id,),
        )}
        if records.keys() - scopes.keys():
            return results
        held = {src for src, (_, paused) in records.items() if paused}
        held.update(state.pending_sources(run_id))
        held.update(r[0] for r in conn.execute(
            """SELECT DISTINCT source_entity FROM write_intents WHERE run_id=? AND
               (status IN ('DISPATCHING','UNCERTAIN') OR
                (operation IN ('cycle_patch','repair_patch') AND status!='SUCCEEDED'))""",
            (run_id,),
        ))
        for em in mapping.entities:
            src = em.source_entity
            scope = scopes[src]
            if not scope["inserted"] or not scope["patched"] or scope["target"] != em.target_entity:
                continue
            count, identities = _outcomes(conn, run_id, src, em.target_entity)
            expected = scope["raw"] - scope["excluded"] - scope["merged"]
            if (
                count != records.get(src, (0, False))[0] or identities != scope["identities"]
                or count + extras.get(src, 0) != expected
            ):
                continue
            if src in held or scope["invalid"]:
                results[src] = "HELD"
                continue
            merged = scope["merged"]
            if merged and _alias_count(conn, run_id, src, em.target_entity) != merged:
                continue
            results[src] = "COMPLETE"
        return results
