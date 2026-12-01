"""Unit tests for EventBus slow-consumer safety, SQLite replay, and XSS-safe Certificates."""

from __future__ import annotations

import pytest

from gtadx.engine.certificate import AuditCertificateGenerator
from gtadx.engine.events import EventBus, RunEvent, RunEventType
from gtadx.engine.reconcile import EntityReconciliation, ReconciliationReport
from gtadx.engine.state import RecordStatus, StateStore, WALAction
from gtadx.hitl.gates import GateDecisionType, GateName, RunState
from gtadx.hitl.ledger import HITLLedger


@pytest.mark.asyncio
async def test_event_bus_bounded_non_blocking_and_sqlite_replay() -> None:
    store = StateStore(":memory:")
    bus = EventBus(max_queue_size=2)

    async with bus.subscribe("run-ev") as queue:
        for i in range(5):
            ev = store.append_event(
                run_id="run-ev",
                event_type=RunEventType.BATCH_PROGRESS,
                payload={"batch": i},
            )
            bus.publish(ev)

        # Bounded queue drops oldest without blocking publisher
        received: list[RunEvent] = []
        while not queue.empty():
            received.append(queue.get_nowait())
        assert [r.seq_no for r in received] == [4, 5]

    # SQLite retains full monotonic history for ?since_seq replay
    replayed = store.list_events("run-ev", since_seq=2)
    assert [e.seq_no for e in replayed] == [3, 4, 5]
    store.close()


def test_audit_certificate_sha256_and_xss_escaping() -> None:
    store = StateStore(":memory:")
    ledger = HITLLedger(store.conn)
    run_id = "run-cert-1"
    store.upsert_run(
        run_id=run_id,
        state=RunState.COMPLETED,
        source_name="legacy_<script>alert(1)</script>",
        target_name="crm_prod",
    )
    store.set_record_state(
        run_id=run_id,
        entity="accounts",
        source_id="a1",
        status=RecordStatus.SUCCEEDED,
        target_id="001x",
    )
    store.append_wal(
        run_id=run_id,
        action=WALAction.INSERT,
        target_entity="Account",
        target_id="001x",
        source_id="a1",
    )
    ledger.record_decision(
        run_id=run_id,
        gate=GateName.EXECUTION_APPROVAL,
        decision=GateDecisionType.APPROVED,
        approver="auditor<img src=x onerror=alert(1)>",
        artifact_hash="abcd1234" * 8,
    )
    rec = ReconciliationReport(
        run_id=run_id,
        passed=True,
        entities=[
            EntityReconciliation(
                source_entity="src_acc",
                target_entity="Account",
                source_total_rows=1,
                merged_duplicates_count=0,
                quarantined_or_blocked_count=0,
                expected_target_rows=1,
                actual_target_rows=1,
                orphaned_fk_count=0,
                passed=True,
            )
        ],
        created_at_utc="2026-12-01T00:00:00+00:00",
    )
    ledger.save_reconciliation_report(
        run_id=run_id, passed=True, report_payload=rec.model_dump(mode="json")
    )

    gen = AuditCertificateGenerator()
    cert = gen.generate(run_id=run_id, state_store=store, ledger=ledger)
    assert len(cert.certificate_sha256) == 64
    assert cert.wal_entries_total == 1

    html_doc = gen.render_html(cert)
    assert "<script>alert(1)</script>" not in html_doc
    assert "<img src=x" not in html_doc
    assert "&lt;script&gt;alert(1)&lt;/script&gt;" in html_doc
    store.close()
