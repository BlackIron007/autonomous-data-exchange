"""Unitless arithmetic and retained evidence for destination-only amount checks."""

from __future__ import annotations

import json
import sqlite3
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from typing import TYPE_CHECKING, Any

from gtadx.connectors.identity import DestinationIdentity
from gtadx.engine import execution, financial
from gtadx.engine.verification import masked_failures
from gtadx.hitl.gates import GateName, compute_artifact_hash
from gtadx.schema.arrow_codec import exact_text
from gtadx.schema.ir import EntityMapping, EntitySchema, MappingSpec, SchemaCatalog

if TYPE_CHECKING:
    from gtadx.engine.state import StateStore

EVIDENCE_VERSION = 1
_SCALE = 38
HISTORICAL = "Numeric verification unavailable. The original calculation method is unknown."
MISSING = "Numeric verification unavailable. Retained settlement evidence is incomplete."


def text_value(value: Any) -> str | None:
    if type(value) is float:
        # Only legacy fields permit an already approximate input.
        return str(value)
    return exact_text(value)


def units(value: Any) -> int:
    text = text_value(value)
    try:
        number = Decimal(text or "")
    except InvalidOperation as exc:
        raise ValueError("Invalid numeric value") from exc
    if not number.is_finite() or abs(number.as_tuple().exponent) > 128:
        raise ValueError("Unsupported numeric range")
    n, d = number.as_integer_ratio()
    scaled, remainder = divmod(n * 10**_SCALE, d)
    if remainder:
        raise ValueError("Unsupported numeric scale")
    return scaled


def result(value: int) -> int | str:
    integer, fraction = divmod(value, 10**_SCALE)
    if not fraction:
        # JSON consumers cannot preserve every integer outside this interval.
        return integer if abs(integer) < 2**53 else str(integer)
    return financial.render(value, _SCALE).rstrip("0")


def proven(report: dict[str, Any]) -> bool:
    version = report.get("numeric_evidence_version")
    return type(version) is int and version == EVIDENCE_VERSION


def has_sums(entity: dict[str, Any]) -> bool:
    return bool(entity.get("source_numeric_sums") or entity.get("target_numeric_sums"))


def withhold(report: dict[str, Any], sources: set[str], reason: str) -> None:
    """Project a copy only. Keep counts, exact checks and independent failures."""
    for entity in report.get("entities", []):
        if entity.get("source_entity") not in sources:
            continue
        entity.update(source_numeric_sums={}, target_numeric_sums={}, numeric_reason=reason)
        # Older mismatch notes included the rounded values themselves.
        notes = [
            note.split(": source=", 1)[0] if note.startswith("Numeric sum mismatch") else note
            for note in entity.get("notes", [])
        ]
        if reason not in notes:
            notes.append(reason)
        entity["notes"] = notes
        for item in (entity, report):
            item["passed"] = False
            if item.get("verification_status") != "FAILED":
                item["verification_status"] = "UNAVAILABLE"
        if entity["verification_status"] == "FAILED":
            report["verification_status"] = "FAILED"


def consistent(entity: dict[str, Any], em: EntityMapping, totals: dict[str, int]) -> bool:
    """Corroborate every published sum. Missing observations never become zero."""
    expected = entity.get("source_numeric_sums", {})
    observed = entity.get("target_numeric_sums", {})
    if expected.keys() != observed.keys() or any(
        f not in totals or result(totals[f]) != value for f, value in expected.items()
    ):
        return False
    return entity.get("verification_status") != "VERIFIED" or (
        expected == observed and set(expected) == set(em.numeric_reconcile_fields)
    )


def policy_digest(em: EntityMapping) -> str | None:
    fields = em.numeric_reconcile_fields
    return compute_artifact_hash(["unitless", fields]) if fields else None


def pinned_identity(
    conn: sqlite3.Connection, run: str, target: str,
) -> DestinationIdentity | None:
    row = conn.execute(
        "SELECT contract FROM destination_identities WHERE run_id=? AND entity=?", (run, target),
    ).fetchone()
    return DestinationIdentity.model_validate_json(row[0]) if row else None


@dataclass(frozen=True)
class Expectations:
    catalog: SchemaCatalog
    addresses: dict[str, DestinationIdentity]
    entities: dict[str, dict[str, Any]]
    keys: dict[str, list[str]]
    totals: dict[str, dict[str, int]]
    proposals: list[dict[str, Any]]
    masked: dict[str, dict[str, str]]
    settlement_digest: str
    report_digest: str
    report_revision: str | None
    approval_digest: str


def expectations(state: StateStore, run_id: str, mapping: MappingSpec) -> Expectations | None:
    """Treat missing and malformed evidence alike. Never fall back to execution."""
    try:
        return _expectations(state, run_id, mapping)
    except (AttributeError, KeyError, TypeError, ValueError, sqlite3.Error):
        return None


def _approved_merges(mapping: MappingSpec, hygiene: dict[str, Any]) -> bool:
    """Gate 1 omits merge selections. Check explicit choices against Gate 2."""
    excluded = set(hygiene.get("excluded_cluster_ids", []))
    included: dict[str, set[str]] = {}
    for proposal in hygiene.get("proposals", []):
        if not proposal["excluded"]:
            source = proposal["entity"]
            choices = included.setdefault(source, set())
            choices.update((proposal["cluster_id"], proposal["golden_source_id"]))
            choices.update(f"{source}:{sid}" for sid in proposal["merged_source_ids"])
    return all(
        excluded.issuperset(em.excluded_cluster_ids)
        and included.get(em.source_entity, set()).issuperset(em.included_cluster_ids)
        for em in mapping.entities
    )


def _expectations(state: StateStore, run_id: str, mapping: MappingSpec) -> Expectations | None:
    """Validate the original scope, approvals and submitted values before any I/O."""
    original = state.ledger.get_reconciliation_report(run_id)
    owner = state.get_run_session_id(run_id)
    if (
        not owner or not original or original.get("run_id") != run_id
        or original.get("execution_status") != "COMPLETE"
        or not state.reconciliation_current(run_id) or state.execution_gap(run_id)
        or state.unresolved_writes(run_id) or state.has_repairs(run_id)
        or not financial.approved_settlements(state.conn, run_id, original["entities"])
        or not execution.consistent_publications(state.conn, run_id)
    ):
        return None
    report_digest = compute_artifact_hash(original)
    if proven(original) or original.get("report_revision"):
        stored = state.conn.execute(
            "SELECT report_digest FROM reconciliation_reports WHERE run_id=?", (run_id,),
        ).fetchone()
        if not stored or stored[0] != report_digest:
            return None
    schema = state.ledger.get_gate_artifact(run_id, GateName.SCHEMA_APPROVAL)["payload"]
    hygiene = state.ledger.get_gate_artifact(run_id, GateName.HYGIENE_APPROVAL)["payload"]
    target = SchemaCatalog.model_validate(schema["target_catalog"])
    if (
        execution.schema_mapping(mapping) != schema["mapping"] or hygiene.get("entity_warnings")
        or not _approved_merges(mapping, hygiene)
        or hygiene["applied_rules"] != {
            em.source_entity: em.business_rules for em in mapping.entities if em.business_rules
        }
        or set(execution.execution_status(state, run_id, mapping).values()) != {"COMPLETE"}
    ):
        return None
    addresses = state.destinations(run_id)
    if set(addresses) != {em.target_entity for em in mapping.entities} or any(
        not identity.resource or identity.ambiguous_receipts for identity in addresses.values()
    ) or any(
        not state._address_matches(state._wal_entry(row), addresses)
        for row in state.conn.execute("SELECT * FROM scoped_wal WHERE run_id=?", (run_id,))
    ):
        return None
    entities = {e["source_entity"]: e for e in original["entities"]}
    totals = {}
    keys = {}
    for em in mapping.entities:
        name = em.source_entity
        claim = entities[name]
        if (
            claim["source_total_rows"] != hygiene["raw_counts"][name]
            or claim["excluded_by_rule_count"] != hygiene["excluded_by_rule"].get(name, 0)
            or claim["target_entity"] != em.target_entity
            or claim["execution_status"] != "COMPLETE"
            or claim["quarantined_or_blocked_count"]
            or claim["expected_target_rows"] != (
                claim["source_total_rows"] - claim["excluded_by_rule_count"]
                - claim["merged_duplicates_count"]
            )
        ):
            return None
        keys[name] = state.list_succeeded_target_ids(run_id, name)
        if em.numeric_reconcile_fields:
            values = retained_totals(
                state.conn, run_id, em, target.entities[em.target_entity],
                claim["expected_target_rows"],
            )
            # An intact receipt can contain no usable numeric value. Keep its
            # checks unavailable without losing independent sibling observations.
            if values is None:
                return None
            totals[name] = values
    if not totals and not any(em.financial_controls for em in mapping.entities):
        return None
    approvals = state.conn.execute(
        """SELECT d.*,a.updated_at_utc FROM hitl_decisions d
           JOIN hitl_gate_artifacts a ON a.run_id=d.run_id AND a.gate=d.gate
           WHERE d.id IN (
               SELECT MAX(id) FROM hitl_decisions WHERE run_id=? GROUP BY gate
           ) ORDER BY d.id""", (run_id,),
    )
    return Expectations(
        catalog=target, addresses=addresses, entities=entities, keys=keys, totals=totals,
        proposals=[p for p in hygiene.get("proposals", []) if p.get("sample_digest")],
        masked=masked_failures(state.conn, original),
        settlement_digest=execution.settlement_digest(state.conn, run_id),
        report_digest=report_digest, report_revision=original.get("report_revision"),
        approval_digest=compute_artifact_hash([owner, [tuple(row) for row in approvals]]),
    )


def retained_totals(
    conn: sqlite3.Connection, run: str, em: EntityMapping, schema: EntitySchema, expected: int,
) -> dict[str, int] | None:
    """Only canonical applied records can establish an expectation, never a prior sum."""
    policy = policy_digest(em)
    if not policy:
        return {}
    identity = pinned_identity(conn, run, em.target_entity)
    if not identity or identity.ambiguous_receipts or identity.entity != em.target_entity:
        return None
    totals = dict.fromkeys(em.numeric_reconcile_fields, 0)
    scope = run, em.source_entity, em.target_entity
    mode = "upsert" if schema.supports_upsert and schema.external_id_field else "insert"
    contract = execution.submission_contract(
        run, em.source_entity, schema, mode, [], set(), financial.policy_digest(em),
    )
    count = 0
    approval = None
    cursor = conn.execute(
        """SELECT source_id,target_id,payload_json,operation,numeric_digest,migration_digest,
                  seq_no,action,patch_fields_json,address_binding,wal_source,repair_approval
           FROM execution_publications WHERE run_id=? AND source_entity=? AND target_entity=?
           AND status='APPLIED'""", scope,
    )
    for (
        sid, key, raw, operation, seal, submission, seq, action, fields, address, owner, decision,
    ) in cursor:
        try:
            if operation != "migration":
                if approval is None:
                    approval = financial.repair_approval(conn, run)
                if decision != approval:
                    return None
            row = json.loads(raw)
            patches = json.loads(fields)
        except (TypeError, ValueError):
            return None
        if not isinstance(row, dict) or not isinstance(patches, dict) or not identity.accepts(key):
            return None
        if identity.resource:
            if address != execution.address_binding(
                identity, run, seq, action, em.target_entity, key, sid, patches, owner,
            ):
                return None
        elif address is not None or seal is None:
            # A fresh scan can attest keys without a persistent resource address.
            # Only a receipt explicitly bound to that key contract qualifies.
            return None
        if seal is not None:
            if seal != financial.binding(
                policy, (*scope, operation, identity.binding), sid, key, raw,
            ):
                return None
        elif (
            operation != "migration" or schema.foreign_keys or row.get("__source_id") != sid
            or submission != compute_artifact_hash([contract, row, [], []])
        ):
            # Legacy compact, aliased, graph and relationship receipts may lack
            # parts of the original hash preimage. Do not guess or resubmit.
            return None
        for field in tuple(totals):
            try:
                totals[field] += units(row.get(field))
            except ValueError:
                del totals[field]
        count += 1
    return totals if count == expected else None
