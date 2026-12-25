"""Milestone 1 vertical slice integration tests covering scenarios (a)-(e) and parity."""

from __future__ import annotations

import sqlite3
from pathlib import Path

import httpx
import pytest
from tests.fixtures.openapi_target_app import create_target_app

from gtadx.connectors.http_resilience import HTTPWritePolicy
from gtadx.connectors.openapi import OpenAPIConnector
from gtadx.connectors.sql import SQLConnector
from gtadx.engine.runner import MigrationRunner
from gtadx.engine.state import RecordStatus, StateStore
from gtadx.hitl.gates import GateName, RunState
from gtadx.schema.ir import EntityMapping, FieldMapping, MappingSpec


def _seed_circular_sqlite_source(db_path: Path, *, include_invalid: bool = False) -> str:
    conn = sqlite3.connect(str(db_path))
    conn.executescript(
        """
        CREATE TABLE src_departments (
            dept_pk INTEGER PRIMARY KEY,
            dept_title TEXT NOT NULL,
            dept_country TEXT,
            dept_budget REAL NOT NULL,
            mgr_emp_id INTEGER
        );
        CREATE TABLE src_employees (
            emp_pk INTEGER PRIMARY KEY,
            emp_name TEXT NOT NULL,
            emp_mail TEXT,
            emp_phone TEXT,
            emp_salary REAL NOT NULL,
            hired_at TEXT,
            dept_ref_id INTEGER,
            FOREIGN KEY (dept_ref_id) REFERENCES src_departments(dept_pk)
        );
        """
    )
    if not include_invalid:
        # Scenario (a) + (b): circular Departments <-> Employees + messy formatting + fuzzy dup.
        conn.execute(
            "INSERT INTO src_departments VALUES "
            "(1, '  Engineering ', 'united states', 500000.0, 20)"
        )
        conn.execute(
            "INSERT INTO src_departments VALUES (2, 'Sales', 'USA', 250000.0, 30)"
        )
        # Employees 10 and 20 are fuzzy duplicates; Dept 1 points mgr_emp_id=20 (the absorbed dup!)
        conn.execute(
            "INSERT INTO src_employees VALUES "
            "(10, 'ALICE   SMITH-JONES', 'Alice@Acme.com', NULL, 180000.0, "
            "'2026-01-15T09:00:00-05:00', 1)"
        )
        conn.execute(
            "INSERT INTO src_employees VALUES "
            "(20, 'alice smith jones', NULL, '(415) 555-0100', 180000.0, "
            "'2026-01-15T14:00:00Z', 1)"
        )
        conn.execute(
            "INSERT INTO src_employees VALUES "
            "(30, 'Bob Builder', 'bob@acme.com', '(415) 555-0199', 140000.0, "
            "'2026-02-01T10:00:00Z', 2)"
        )
    else:
        # Scenario (d): mid-batch parent validation failure + cascading child BLOCKED_ON_PARENT.
        conn.execute(
            "INSERT INTO src_departments VALUES (1, 'Engineering', 'US', 300000.0, 10)"
        )
        conn.execute(
            "INSERT INTO src_departments VALUES (2, 'FORBIDDEN Ops', 'US', 100000.0, 30)"
        )
        conn.execute(
            "INSERT INTO src_employees VALUES "
            "(10, 'Alice Lead', 'alice@acme.com', '(415) 555-0100', 160000.0, "
            "'2026-01-15T14:00:00Z', 1)"
        )
        conn.execute(
            "INSERT INTO src_employees VALUES "
            "(20, 'Carol Dev', 'carol@acme.com', '(415) 555-0101', 140000.0, "
            "'2026-01-16T14:00:00Z', 1)"
        )
        conn.execute(
            "INSERT INTO src_employees VALUES "
            "(30, 'Mallory Blocked', 'mallory@acme.com', '(415) 555-0102', 120000.0, "
            "'2026-01-17T14:00:00Z', 2)"
        )
    conn.commit()
    conn.close()
    return f"sqlite:///{db_path}"


def _build_mismatched_mapping() -> MappingSpec:
    return MappingSpec(
        entities=[
            EntityMapping(
                source_entity="src_departments",
                target_entity="departments",
                field_mappings=[
                    FieldMapping(source_field="dept_title", target_field="name"),
                    FieldMapping(source_field="dept_country", target_field="country"),
                    FieldMapping(source_field="dept_budget", target_field="budget"),
                    FieldMapping(source_field="mgr_emp_id", target_field="manager_id"),
                ],
                match_keys=["name"],
                numeric_reconcile_fields=["budget"],
            ),
            EntityMapping(
                source_entity="src_employees",
                target_entity="employees",
                field_mappings=[
                    FieldMapping(source_field="emp_name", target_field="full_name"),
                    FieldMapping(source_field="emp_mail", target_field="email"),
                    FieldMapping(source_field="emp_phone", target_field="phone"),
                    FieldMapping(source_field="emp_salary", target_field="salary"),
                    FieldMapping(source_field="hired_at", target_field="hired_at"),
                    FieldMapping(source_field="dept_ref_id", target_field="department_id"),
                ],
                match_keys=["full_name"],
                fuzzy_match_fields=["full_name"],
                fuzzy_threshold=0.88,
                numeric_reconcile_fields=["salary"],
            ),
        ]
    )


@pytest.mark.asyncio
async def test_m1_vertical_slice_hitl_hygiene_cycle_reconcile_and_rollback(tmp_path: Path) -> None:
    source_uri = _seed_circular_sqlite_source(tmp_path / "src.sqlite", include_invalid=False)
    app, target_db = create_target_app()
    state_store = StateStore(tmp_path / "gtadx_state.sqlite")
    runner = MigrationRunner(state_store)
    mapping = _build_mismatched_mapping()

    source = SQLConnector(source_uri, system_name="legacy_sqlite")
    target = OpenAPIConnector(
        "http://127.0.0.1:8000",
        allow_private_network=True,
        inner_transport=httpx.ASGITransport(app=app),
        # The fixture rejects invalid departments before allocating or storing a row.
        write_policies={
            ("departments", "insert"): HTTPWritePolicy(non_application_statuses={422}),
        },
    )

    try:
        # Gate 1: Pauses at AWAITING_SCHEMA_APPROVAL
        res1 = await runner.run(source=source, target=target, mapping=mapping, run_id="m1-run-1")
        assert res1.state == RunState.AWAITING_SCHEMA_APPROVAL
        assert res1.paused_gate == GateName.SCHEMA_APPROVAL
        assert res1.plan is not None and res1.plan.sccs == [["departments", "employees"]]

        runner.approve_gate(run_id="m1-run-1", gate=GateName.SCHEMA_APPROVAL, approver="lead-eng")

        # Gate 2: Pauses at AWAITING_HYGIENE_APPROVAL with Golden Record merge proposal
        res2 = await runner.run(source=source, target=target, mapping=mapping, run_id="m1-run-1")
        assert res2.state == RunState.AWAITING_HYGIENE_APPROVAL
        assert res2.paused_gate == GateName.HYGIENE_APPROVAL
        assert len(res2.merge_proposals) == 1
        assert set(res2.merge_proposals[0].merged_source_ids) == {"10", "20"}

        runner.approve_gate(
            run_id="m1-run-1", gate=GateName.HYGIENE_APPROVAL, approver="data-steward"
        )

        # Gate 3: Pauses at AWAITING_EXECUTION_APPROVAL with BlastRadiusReport & Sequence findings
        res3 = await runner.run(source=source, target=target, mapping=mapping, run_id="m1-run-1")
        assert res3.state == RunState.AWAITING_EXECUTION_APPROVAL
        assert res3.paused_gate == GateName.EXECUTION_APPROVAL
        assert res3.blast_radius is not None
        assert len(res3.blast_radius.sequence_findings) == 4
        assert len(res3.blast_radius.side_effects) >= 3
        assert res3.blast_radius.irreversible_risk_score > 0

        runner.approve_gate(
            run_id="m1-run-1", gate=GateName.EXECUTION_APPROVAL, approver="sre-lead"
        )

        # Execute + Reconcile -> COMPLETED
        res4 = await runner.run(source=source, target=target, mapping=mapping, run_id="m1-run-1")
        assert res4.state == RunState.COMPLETED
        assert res4.reconciliation is not None and res4.reconciliation.passed is True

        # Verify target state: 2 departments, 2 employees (duplicate 20 merged into 10)
        assert len(target_db.departments) == 2
        assert len(target_db.employees) == 2

        # Verify multi-ID crosswalk in SQLite key_map maps BOTH 10 and 20 -> minted 5001
        alice_target_10 = state_store.lookup_target_id("m1-run-1", "src_employees", "10")
        alice_target_20 = state_store.lookup_target_id("m1-run-1", "src_employees", "20")
        assert alice_target_10 is not None
        assert alice_target_10 == alice_target_20

        # Verify circular FK resolution + normalization on target records
        eng_dept = next(d for d in target_db.departments.values() if d["name"] == "Engineering")
        assert eng_dept["country"] == "US"
        assert eng_dept["manager_id"] == int(alice_target_10)
        alice_target_rec = target_db.employees[int(alice_target_10)]
        assert alice_target_rec["phone"] == "+14155550100"
        assert alice_target_rec["email"] == "alice@acme.com"
        assert alice_target_rec["department_id"] == eng_dept["id"]

        # Verify persisted ReconciliationReport in SQLite audit ledger
        persisted_rec = runner.ledger.get_reconciliation_report("m1-run-1")
        assert persisted_rec is not None and persisted_rec["passed"] is True

        # Scenario (e): Rollback first emits sequence-gap warnings if unconfirmed
        rb_warn = await runner.rollback(
            run_id="m1-run-1",
            target=target,
            mapping=mapping,
            confirm_sequence_gaps=False,
        )
        assert len(rb_warn.sequence_gap_warnings) > 0
        assert len(target_db.departments) == 2

        # Confirmed 1-click reverse-dependency WAL rollback (PATCH null -> DELETE leaf-first)
        rb_done = await runner.rollback(
            run_id="m1-run-1",
            target=target,
            mapping=mapping,
            confirm_sequence_gaps=True,
        )
        assert rb_done.state == RunState.ROLLED_BACK
        assert rb_done.compensated_count == 6  # 4 inserts + 2 cyclic manager_id patches
        assert len(target_db.departments) == 0
        assert len(target_db.employees) == 0
        assert (
            state_store.get_record_status("m1-run-1", "src_departments", "1")
            == RecordStatus.COMPENSATED
        )
    finally:
        source.close()
        await target.aclose()
        state_store.close()


@pytest.mark.asyncio
async def test_m1_mid_batch_quarantine_and_cascading_child_block(tmp_path: Path) -> None:
    source_uri = _seed_circular_sqlite_source(tmp_path / "src_q.sqlite", include_invalid=True)
    app, target_db = create_target_app()
    state_store = StateStore(tmp_path / "gtadx_q_state.sqlite")
    runner = MigrationRunner(state_store)
    mapping = _build_mismatched_mapping()

    source = SQLConnector(source_uri, system_name="legacy_sqlite")
    target = OpenAPIConnector(
        "http://127.0.0.1:8000",
        allow_private_network=True,
        inner_transport=httpx.ASGITransport(app=app),
        # The fixture rejects invalid departments before allocating or storing a row.
        write_policies={
            ("departments", "insert"): HTTPWritePolicy(non_application_statuses={422}),
        },
    )

    try:
        res = await runner.run(
            source=source,
            target=target,
            mapping=mapping,
            run_id="m1-quarantine",
            auto_approve=True,
        )
        assert res.state == RunState.QUARANTINE_REVIEW
        assert res.quarantined_count == 1
        assert res.blocked_count == 1
        assert res.succeeded_count == 3  # 1 Engineering dept + 2 Engineering employees
        assert res.reconciliation is not None and res.reconciliation.passed is True

        # Dept 2 ('FORBIDDEN Ops') quarantined; Employee 30 blocked locally without hitting target!
        assert (
            state_store.get_record_status("m1-quarantine", "src_departments", "2")
            == RecordStatus.QUARANTINED
        )
        assert (
            state_store.get_record_status("m1-quarantine", "src_employees", "30")
            == RecordStatus.BLOCKED_ON_PARENT
        )
        # Only 2 employees ever hit target_db (emp_badge_seq == 2, never attempted Mallory!)
        assert target_db.emp_badge_seq == 2
        assert len(target_db.departments) == 1
        assert len(target_db.employees) == 2

        # Verify --auto-approve still wrote explicit audit records to hitl_decisions
        decisions = runner.ledger.list_decisions("m1-quarantine")
        assert len(decisions) == 3
        assert all(d.approver == "auto-approve-policy" for d in decisions)
    finally:
        source.close()
        await target.aclose()
        state_store.close()
