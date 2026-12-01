"""Unit tests for HITLLedger hash binding and reconciliation audit persistence."""

from __future__ import annotations

from gtadx.engine.state import StateStore
from gtadx.hitl.gates import GateDecisionType, GateName, compute_artifact_hash
from gtadx.hitl.ledger import HITLLedger


def test_hitl_ledger_hash_binding_and_invalidation() -> None:
    store = StateStore(":memory:")
    ledger = HITLLedger(store.conn)

    artifact_v1 = {"entities": ["departments", "employees"], "version": 1}
    h1 = compute_artifact_hash(artifact_v1)
    ledger.save_gate_artifact(
        run_id="run-1",
        gate=GateName.SCHEMA_APPROVAL,
        artifact_hash=h1,
        artifact_payload=artifact_v1,
    )
    ledger.record_decision(
        run_id="run-1",
        gate=GateName.SCHEMA_APPROVAL,
        decision=GateDecisionType.APPROVED,
        approver="architect@acme.com",
        artifact_hash=h1,
    )

    assert ledger.has_valid_approval(
        run_id="run-1", gate=GateName.SCHEMA_APPROVAL, expected_hash=h1
    )

    h2 = compute_artifact_hash({"entities": ["departments", "employees"], "version": 2})
    assert (
        ledger.has_valid_approval(run_id="run-1", gate=GateName.SCHEMA_APPROVAL, expected_hash=h2)
        is None
    )
    store.close()
