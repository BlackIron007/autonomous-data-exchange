"""Unitless reconciliation across old ledgers, rechecks and replay. No Git checkout required."""

import asyncio
import hashlib
import json
import sqlite3
from contextlib import closing
from datetime import UTC, datetime

import pytest
from fastapi.testclient import TestClient
from test_financial import mapping, pdf_text
from test_shared_execution import Target, read, undo
from test_standard_relationships import root, run, setup  # noqa: F401

from gtadx.api.app import create_control_plane_app
from gtadx.api.manager import ControlPlaneManager
from gtadx.auth.vault import MemoryVault
from gtadx.engine.certificate import AuditCertificateGenerator
from gtadx.engine.state import StateStore

CASES = [
    ("9007199254740992.01", "9007199254740992.02"),
    ("1.00000001", "1.00000002"),
]


class NoSource:
    def __init__(self):
        self.calls = 0

    async def discover_schema(self):
        self.calls += 1
        raise AssertionError("Source discovery during a recheck")

    async def read_batches(self, *args, **kwargs):
        self.calls += 1
        raise AssertionError("Source read during a recheck")


class Observer(Target):
    def __init__(self, path, **kwargs):
        super().__init__(path, **kwargs)
        self.discoveries = self.mutations = 0

    async def discover_schema(self):
        self.discoveries += 1
        return await super().discover_schema()

    async def write_batch(self, *args, **kwargs):
        self.mutations += 1
        raise AssertionError("A verification attempted a write")

    upsert_batch = compensate_batch = execute_atomic_graph = write_batch


def prepare(path, initial, stored):
    setup(
        path,
        "CREATE TABLE East(id INTEGER PRIMARY KEY,uid TEXT,amt TEXT,cc TEXT);"
        f"INSERT INTO East VALUES(1,'A','{initial}','USD');",
        "CREATE TABLE Item(id TEXT PRIMARY KEY,amount TEXT,currency TEXT);"
        "INSERT INTO Item VALUES('Z','8.35','JPY');"
        "CREATE TRIGGER drift AFTER INSERT ON Item WHEN NEW.id='A' BEGIN "
        f"UPDATE Item SET amount='{stored}' WHERE id=NEW.id; END;",
    )
    spec = mapping()
    spec.entities[0].financial_controls = []
    spec.entities[0].numeric_reconcile_fields = ["amount"]
    return spec


def physical(path, stored):
    assert read(path, "SELECT * FROM Item ORDER BY id") == [
        ("A", stored, "USD"), ("Z", "8.35", "JPY"),
    ]


def audit(db):
    return {
        table: list(map(tuple, db.execute(f"SELECT * FROM {table}")))
        for table in (
            "hitl_gate_artifacts", "hitl_decisions", "write_intents", "record_states",
            "key_map", "wal_entries", "execution_scopes", "destination_identities",
        )
    }


def raw_events(db):
    return list(map(tuple, db.execute("SELECT * FROM run_events ORDER BY seq_no")))


def terminal(state, since=0):
    return [
        e for e in state.list_events("r", since_seq=since)
        if e.event_type in ("PARITY_VERIFIED", "RUN_COMPLETED", "RUN_FAILED")
    ]


async def historical(path, initial, stored):
    """Model the persisted old format, including unversioned sums and events."""
    spec = prepare(path, initial, stored)
    with closing(Target(path)) as target:
        result = await run(path, target, spec)
        assert len(target.calls) == 1
        assert result.reconciliation.verification_status == (
            "VERIFIED" if initial == stored else "FAILED"
        )
        assert result.reconciliation.numeric_evidence_version == 1
    physical(path, stored)
    with closing(StateStore(path / "state.db")) as state, state.conn as db:
        report = state.ledger.get_reconciliation_report("r")
        report.pop("numeric_evidence_version")
        report.pop("report_revision")
        report.update(passed=True, verification_status="VERIFIED")
        rounded = {"amount": round(float(initial), 6)}
        report["entities"][0].update(
            passed=True, verification_status="VERIFIED", notes=[],
            source_numeric_sums=rounded, target_numeric_sums=rounded,
        )
        # Noncanonical spacing detects archival via parse/serialize.
        original = json.dumps(report, indent=2)
        db.execute(
            "UPDATE reconciliation_reports SET passed=1,report_json=?,report_digest=NULL",
            (original,),
        )
        db.execute("UPDATE write_intents SET numeric_digest=NULL")
        db.execute("UPDATE pipeline_runs SET state='COMPLETED', error_detail_json=NULL")
        db.execute(
            "UPDATE run_events SET payload_json=? WHERE event_type='PARITY_VERIFIED'",
            (json.dumps(dict(
                state="COMPLETED", execution_status="COMPLETE",
                verification_status="VERIFIED", passed=True,
            )),),
        )
        db.execute(
            "UPDATE run_events SET event_type='RUN_COMPLETED',payload_json=? "
            "WHERE event_type IN ('RUN_COMPLETED','RUN_FAILED')",
            (json.dumps(dict(state="COMPLETED", execution_status="COMPLETE")),),
        )
        return spec, original, audit(db), raw_events(db)


def unavailable(report):
    assert report["verification_status"] == "UNAVAILABLE" and not report["passed"]
    entity = report["entities"][0]
    assert entity["verification_status"] == "UNAVAILABLE" and not entity["passed"]
    assert not entity["source_numeric_sums"] and not entity["target_numeric_sums"]
    assert entity["numeric_reason"] in entity["notes"]


@pytest.mark.parametrize(("initial", "stored"), CASES)
async def test_historical_numeric_recheck(root, initial, stored):  # noqa: F811
    spec, original, evidence, events = await historical(root, initial, stored)
    source = NoSource()
    with closing(Observer(root)) as dst:
        for _ in range(2):
            with closing(ControlPlaneManager(
                state_db_path=root / "state.db", vault=MemoryVault(),
            )) as mgr:
                report = mgr.get_run_summary("r")["reconciliation"]
                unavailable(report)
                assert report["execution_status"] == "COMPLETE"
                assert report["entities"][0]["actual_target_rows"] == 1
                assert mgr.runner.ledger.get_reconciliation_report("r") == json.loads(original)
                cert, html = mgr.generate_certificate("r")
                assert cert.reconciliation.model_dump(mode="json") == report
                for doc in (html, pdf_text(mgr.cert_gen.render_pdf(cert))):
                    assert "Verification Unavailable" in doc and "100% Match" not in doc
                    assert "Numeric verification unavailable" in doc
                (parity,) = terminal(mgr.state)
                assert parity.payload["verification_status"] == "UNAVAILABLE"
                assert not parity.payload["passed"] and parity.payload["numeric_reason"]
                cursor = parity.seq_no
                assert not terminal(mgr.state, cursor)
                assert raw_events(mgr.state.conn) == events
        revisions = set()
        for attempt in (1, 2):
            result = await run(root, dst, spec, source=source)
            assert result.state == "FAILED" and not result.reconciliation.passed
            report = result.reconciliation
            assert report.execution_status == "COMPLETE" and report.verification_status == "FAILED"
            assert report.entities[0].source_numeric_sums == {"amount": initial}
            assert report.entities[0].target_numeric_sums == {"amount": stored}
            assert not report.entities[0].financial_checks
            assert source.calls == dst.mutations == 0
            assert dst.discoveries == dst.probes == dst.scans == attempt
            physical(root, stored)
            with closing(StateStore(root / "state.db")) as state:
                assert state.ledger.current_verification("r") == report.model_dump(mode="json")
                db = state.conn
                assert audit(db) == evidence and raw_events(db)[:len(events)] == events
                history = db.execute("SELECT report_json FROM reconciliation_history ORDER BY id")
                archived = [r[0] for r in history]
                assert len(archived) == attempt and archived[0] == original
                for since in (0, cursor):
                    pair = terminal(state, since)
                    assert [e.event_type for e in pair] == ["PARITY_VERIFIED", "RUN_FAILED"]
                    assert pair[0].payload["verification_status"] == "FAILED"
                    assert all(e.payload["report_revision"] == report.report_revision for e in pair)
                revisions.add(report.report_revision)
                cursor = pair[0].seq_no
        assert len(revisions) == 2


@pytest.mark.parametrize("damage", [
    "DELETE FROM record_states",
    "UPDATE record_states SET payload_json='{}'",
    "UPDATE record_states SET payload_json='invalid'",
    "UPDATE record_states SET payload_json=json_set(payload_json,'$.amount','1.00000002')",
    "DELETE FROM hitl_decisions WHERE gate='schema_approval'",
    "DELETE FROM hitl_gate_artifacts WHERE gate='hygiene_approval'",
    "DELETE FROM hitl_decisions WHERE gate='execution_approval'",
    "DELETE FROM key_map",
    "DELETE FROM execution_scopes",
    "DELETE FROM destination_identities",
    "DELETE FROM write_intents",
    "DELETE FROM wal_entries",
    "UPDATE wal_entries SET address_binding=NULL",
])
async def test_missing_expectation_never_reenters_execution(root, damage):  # noqa: F811
    spec, original, _, events = await historical(root, *CASES[1])
    with closing(sqlite3.connect(root / "state.db")) as db, db:
        db.execute(damage)
        evidence = audit(db)
    source = NoSource()
    with closing(Observer(root)) as dst:
        for _ in range(2):
            result = await run(root, dst, spec, source=source)
            unavailable(result.reconciliation.model_dump(mode="json"))
            assert source.calls == dst.discoveries == dst.probes == dst.scans == dst.mutations == 0
            with closing(StateStore(root / "state.db")) as state:
                unavailable(state.ledger.current_verification("r"))
                assert raw_events(state.conn) == events and audit(state.conn) == evidence
                assert state.ledger.get_reconciliation_report("r") == json.loads(original)
            physical(root, CASES[1][1])


async def test_api_without_connectors_and_immutable_certificate(root):  # noqa: F811
    _, original, evidence, events = await historical(root, *CASES[0])
    mgr = ControlPlaneManager(state_db_path=root / "state.db", vault=MemoryVault())
    with TestClient(create_control_plane_app(mgr)) as client:
        for _ in range(2):
            report = client.get("/runs/r").json()["reconciliation"]
            unavailable(report)
            certificate = client.get("/runs/r/certificate").json()
            digest = certificate.pop("certificate_sha256")
            certificate.pop("generated_at_utc")
            body = json.dumps(certificate, sort_keys=True, separators=(",", ":"))
            assert hashlib.sha256(body.encode()).hexdigest() == digest
            assert certificate["reconciliation"] == report
            for doc in (
                client.get("/runs/r/certificate?format=html").text,
                pdf_text(client.get("/runs/r/certificate?format=pdf").content),
            ):
                assert "Numeric verification unavailable" in doc and "100% Match" not in doc
            replay = client.get("/runs/r/events").json()
            assert replay[-1]["payload"]["verification_status"] == "UNAVAILABLE"
            cursor = replay[-1]["seq_no"]
            assert client.get(f"/runs/r/events?since_seq={cursor}").json() == []
            assert raw_events(mgr.state.conn) == events and audit(mgr.state.conn) == evidence
        generator = AuditCertificateGenerator()
        cert, _ = mgr.generate_certificate("r")
        for version in (None, "1", True, 1.0, 99):
            legacy = json.loads(original)
            if version is not None:
                legacy["numeric_evidence_version"] = version
            old = type(cert).model_validate({
                **cert.model_dump(mode="json"), "reconciliation": legacy,
            })
            raw = old.model_dump_json()
            assert "100% Match" not in generator.render_html(old)
            assert "100% Match" not in pdf_text(generator.render_pdf(old))
            assert old.model_dump_json() == raw
    physical(root, CASES[0][1])


async def test_crash_before_parity_same_timestamp_and_cursor(root, monkeypatch):  # noqa: F811
    class Stop(StateStore):
        def append_event(self, **kwargs):
            if kwargs["event_type"] == "PARITY_VERIFIED":
                raise asyncio.CancelledError
            return super().append_event(**kwargs)

    class Clock(datetime):
        @classmethod
        def now(cls, tz=UTC):
            return cls(2026, 1, 1, tzinfo=tz)

    monkeypatch.setattr("gtadx.hitl.ledger.datetime", Clock)
    monkeypatch.setattr("gtadx.engine.reconcile.datetime", Clock)
    spec = prepare(root, "9.71", "9.71")
    with closing(Target(root)) as dst:
        first = await run(root, dst, spec)
        assert first.reconciliation.passed
    with closing(StateStore(root / "state.db")) as state:
        old = terminal(state)
        assert old[0].payload["passed"] and old[1].event_type == "RUN_COMPLETED"
    with closing(Observer(root)) as dst:
        for expected, stored in [("VERIFIED", "9.71"), ("FAILED", "9.72")]:
            with closing(sqlite3.connect(root / "dst.db")) as db, db:
                db.execute("UPDATE Item SET amount=? WHERE id='A'", (stored,))
            with pytest.raises(asyncio.CancelledError):
                await run(root, dst, spec, source=NoSource(), store=Stop(root / "state.db"))
            with closing(StateStore(root / "state.db")) as state:
                current = state.ledger.current_verification("r")
                assert current["verification_status"] == expected
                assert current["created_at_utc"] == first.reconciliation.created_at_utc
                assert current["report_revision"] != first.reconciliation.report_revision
                for since in (0, old[0].seq_no):
                    assert terminal(state, since) == []
            physical(root, stored)
        assert not dst.mutations and dst.scans == 2


@pytest.mark.parametrize("mode", ["count", "write", "echo"])
async def test_insufficient_independent_observation(root, mode):  # noqa: F811
    class Limited(Observer):
        async def read_batches(self, *args, **kwargs):
            if mode == "count":
                raise NotImplementedError
            async for batch in super().read_batches(*args, **kwargs):
                import pyarrow as pa

                yield batch.append_column("__source_id", pa.array(["1"] * batch.num_rows))

    spec, *_ = await historical(root, *CASES[0])
    with closing(Limited(root, readable=mode != "write")) as dst:
        result = await run(root, dst, spec, source=NoSource())
        assert not dst.mutations and result.state == "COMPLETED"
        report = result.reconciliation
        assert not report.passed and report.verification_status == "UNAVAILABLE"
        entity = report.entities[0]
        assert entity.actual_target_rows == (None if mode == "write" else 1)
        assert not entity.source_numeric_sums and not entity.target_numeric_sums
    physical(root, CASES[0][1])


async def test_numeric_undo_retires_current_report(root):  # noqa: F811
    spec, *_ = await historical(root, *CASES[1])
    with closing(Target(root)) as dst:
        assert (await undo(root, dst, spec)).state == "ROLLED_BACK"
    assert read(root, "SELECT * FROM Item") == [("Z", "8.35", "JPY")]
    with closing(StateStore(root / "state.db")) as state:
        assert state.ledger.current_verification("r") is None
        assert state.ledger.get_reconciliation_report("r")["passed"]
        assert not terminal(state)
        assert any(e.event_type == "ROLLBACK_COMPLETED" for e in state.list_events("r"))


@pytest.mark.parametrize("version", [None, True, "1", 1.0, 0, 2])
@pytest.mark.parametrize("failed", [True, False])
def test_arithmetic_provenance_is_strict_and_local(version, failed):
    with closing(StateStore()) as state:
        base = dict(
            passed=True, verification_status="VERIFIED", actual_target_rows=2,
            expected_target_rows=2, source_numeric_sums={}, target_numeric_sums={},
        )
        numeric = dict(
            base, source_entity="East", target_entity="Item",
            source_numeric_sums={"amount": "1.00000001"},
            target_numeric_sums={"amount": "1.00000001"},
        )
        independent = dict(base, source_entity="West", target_entity="Other")
        if failed:
            independent.update(passed=False, verification_status="FAILED", actual_target_rows=1)
        report = dict(
            coverage_version=1, numeric_evidence_version=version, passed=not failed,
            verification_status="FAILED" if failed else "VERIFIED",
            entities=[numeric, independent],
        )
        state.ledger.save_reconciliation_report(
            run_id="r", passed=not failed, report_payload=report,
        )
        current = state.ledger.current_verification("r")
        assert not current["passed"]
        assert current["verification_status"] == ("FAILED" if failed else "UNAVAILABLE")
        first, second = current["entities"]
        assert first["actual_target_rows"] == 2 and not first["passed"]
        assert not first["source_numeric_sums"] and not first["target_numeric_sums"]
        assert second == independent
        assert state.ledger.get_reconciliation_report("r") == report


@pytest.mark.parametrize("mode", ["match", "drift", "held", "invalid"])
async def test_legacy_mixed_checks_preserve_approved_currency(root, mode):  # noqa: F811
    from gtadx.hitl.gates import compute_artifact_hash

    initial = "1.00"
    stored = "1.01" if mode == "drift" else initial
    prepare(root, initial, stored)
    spec = mapping()
    entity = spec.entities[0]
    field = entity.field_mappings[1].model_copy(update={"target_field": "value"})
    entity.field_mappings.append(field)
    entity.numeric_reconcile_fields = ["value"]
    with closing(sqlite3.connect(root / "dst.db")) as db, db:
        db.execute("ALTER TABLE Item ADD COLUMN value TEXT")
        if mode == "held":
            db.executescript(
                "CREATE TRIGGER refuse BEFORE INSERT ON Item WHEN NEW.id='B' BEGIN "
                "SELECT RAISE(ABORT, 'refused'); END;"
            )
    held = mode in ("held", "invalid")
    if held:
        with closing(sqlite3.connect(root / "src.db")) as db, db:
            db.execute("INSERT INTO East VALUES(2,'B',?,'USD')", (
                "bad" if mode == "invalid" else "2.00",
            ))
    with closing(Target(root)) as dst:
        result = await run(root, dst, spec)
        assert result.reconciliation.entities[0].source_numeric_sums == {"value": 1}
    with closing(StateStore(root / "state.db")) as state, state.conn as db:
        report = state.ledger.get_reconciliation_report("r")
        report.pop("numeric_evidence_version")
        report.pop("report_revision")
        raw = json.dumps(report)
        db.execute("UPDATE reconciliation_reports SET report_json=?", (raw,))
        db.execute("UPDATE financial_snapshots SET report_json=?", (raw,))
        db.execute("UPDATE write_intents SET numeric_digest=NULL")
        for seq, data in db.execute(
            "SELECT seq_no,payload_json FROM run_events WHERE event_type IN "
            "('PARITY_VERIFIED','RUN_COMPLETED','RUN_FAILED')"
        ).fetchall():
            payload = json.loads(data)
            payload.pop("numeric_evidence_version")
            payload.pop("report_revision")
            payload["financial_snapshot"] = compute_artifact_hash(report)
            db.execute("UPDATE run_events SET payload_json=? WHERE seq_no=?", (
                json.dumps(payload), seq,
            ))
    with closing(StateStore(root / "state.db")) as state:
        current = state.ledger.current_verification("r")
        status = "FAILED" if mode in ("drift", "invalid") else "UNAVAILABLE"
        assert current["verification_status"] == status
        assert current["execution_status"] == ("HELD" if held else "COMPLETE")
        first = current["entities"][0]
        assert not first["passed"] and first["actual_target_rows"] == 1
        assert first["financial_checks"] == report["entities"][0]["financial_checks"]
        assert not first["source_numeric_sums"] and not first["target_numeric_sums"]
        parity = terminal(state)[0].payload
        assert parity["financial_checks"]["East"] == first["financial_checks"]
        assert not parity["passed"] and parity["verification_status"] == status
        if held:
            assert parity["state"] == "QUARANTINE_REVIEW"
        assert state.ledger.get_reconciliation_report("r") == report


async def test_api_same_run_uses_only_the_pinned_destination(root):  # noqa: F811
    from gtadx.api.models import ConnectionSummary

    spec, _, evidence, _ = await historical(root, *CASES[1])
    mgr = ControlPlaneManager(state_db_path=root / "state.db", vault=MemoryVault())
    source = NoSource()
    with closing(Observer(root)) as dst, TestClient(create_control_plane_app(mgr)) as client:
        for name, connector in [("src", source), ("dst", dst)]:
            mgr.register_injected_connector(name, connector, summary=ConnectionSummary(
                conn_id=name, protocol="sql", endpoint_url="sqlite://",
            ))
        for url, args in [
            ("/runs", dict(run_id="r", source_conn_id="src", target_conn_id="dst",
                           mapping=spec.model_dump())),
            ("/runs/r/resume", {}),
        ]:
            res = client.post(url, json={**args, "auto_approve": True})
            assert res.status_code == 200 and res.json()["state"] == "FAILED"
            summary = client.get("/runs/r").json()
            assert summary["reconciliation"]["verification_status"] == "FAILED"
            assert client.get("/runs/r/certificate").json()["reconciliation"] == (
                summary["reconciliation"]
            )
            assert audit(mgr.state.conn) == evidence
        assert source.calls == dst.mutations == 0 and dst.scans == dst.probes == 2
    physical(root, CASES[1][1])


async def test_payload_change_during_observation_cannot_authorize_a_match(root):  # noqa: F811
    spec, *_ = await historical(root, *CASES[1])

    class ConcurrentEdit(Observer):
        async def read_batches(self, *args, **kwargs):
            with closing(sqlite3.connect(root / "state.db")) as db, db:
                db.execute(
                    "UPDATE record_states SET payload_json=json_set(payload_json,'$.amount',?)",
                    (CASES[1][1],),
                )
            async for batch in super().read_batches(*args, **kwargs):
                yield batch

    with closing(ConcurrentEdit(root)) as dst:
        result = await run(root, dst, spec, source=NoSource())
        assert not result.reconciliation.passed and not dst.mutations
        with closing(StateStore(root / "state.db")) as state:
            assert not state.ledger.current_verification("r")["passed"]
            assert not any(e.event_type == "RUN_COMPLETED" for e in terminal(state))
    physical(root, CASES[1][1])


@pytest.mark.parametrize("damage", ["totals", "state", "execution", "missing"])
async def test_changed_numeric_report_does_not_authorize_current_success(root, damage):  # noqa: F811
    spec = prepare(root, "7.00", "7.00")
    with closing(Target(root)) as dst:
        assert (await run(root, dst, spec)).reconciliation.passed
    with closing(StateStore(root / "state.db")) as state:
        with state.conn as db:
            if damage == "totals":
                db.execute(
                    "UPDATE reconciliation_reports SET report_json=json_set(report_json,"
                    "'$.entities[0].source_numeric_sums.amount',8,"
                    "'$.entities[0].target_numeric_sums.amount',8)"
                )
            elif damage == "missing":
                db.execute(
                    "UPDATE reconciliation_reports SET report_json=json_remove(report_json,"
                    "'$.entities[0].target_numeric_sums.amount')"
                )
            elif damage == "execution":
                db.execute("DELETE FROM execution_scopes")
            else:
                db.execute("DELETE FROM destination_identities")
        current = state.ledger.current_verification("r")
        unavailable(current)
        assert not any(e.event_type == "RUN_COMPLETED" for e in terminal(state))


async def test_recheck_uses_live_field_visibility(root):  # noqa: F811
    spec, *_ = await historical(root, *CASES[0])

    class Hidden(Observer):
        async def discover_schema(self):
            catalog = await super().discover_schema()
            catalog.entities["Item"].get_field("amount").readable = False
            return catalog

    with closing(Hidden(root)) as dst:
        result = await run(root, dst, spec, source=NoSource())
        assert result.reconciliation.verification_status == "UNAVAILABLE"
        assert result.reconciliation.entities[0].actual_target_rows == 1
        assert not dst.mutations


async def test_unversioned_failure_notes_do_not_disclose_unsupported_totals(root):  # noqa: F811
    spec = prepare(root, *CASES[0])
    with closing(Target(root)) as dst:
        assert (await run(root, dst, spec)).state == "FAILED"
    with closing(StateStore(root / "state.db")) as state:
        original = state.ledger.get_reconciliation_report("r")
        original.pop("numeric_evidence_version")
        original["entities"][0]["notes"] = [
            "Numeric sum mismatch on amount: source=17.125, target=14.25",
        ]
        state.ledger.save_reconciliation_report(run_id="r", passed=False, report_payload=original)
        current = state.ledger.current_verification("r")
        assert current["verification_status"] == "FAILED" and not current["passed"]
        assert "17.125" not in json.dumps(current) and "14.25" not in json.dumps(current)
        assert not current["entities"][0]["target_numeric_sums"]
        assert state.ledger.get_reconciliation_report("r") == original


async def test_approval_loss_during_matching_scan_never_publishes_success(root):  # noqa: F811
    spec, original, _, events = await historical(root, "7.25", "7.25")

    class LostApproval(Observer):
        async def read_batches(self, *args, **kwargs):
            async for batch in super().read_batches(*args, **kwargs):
                yield batch
            with closing(sqlite3.connect(root / "state.db")) as db, db:
                db.execute("DELETE FROM hitl_decisions WHERE gate='schema_approval'")

    with closing(LostApproval(root)) as dst, closing(StateStore(root / "state.db")) as state:
        from gtadx.engine.runner import MigrationRunner

        runner = MigrationRunner(state)
        async with runner.event_bus.subscribe("r") as queue:
            result = await runner.run(
                source=NoSource(), target=dst, mapping=spec, run_id="r", auto_approve=True,
            )
            assert not result.reconciliation.passed and queue.empty()
        unavailable(state.ledger.current_verification("r"))
        assert state.ledger.get_reconciliation_report("r") == json.loads(original)
        assert raw_events(state.conn) == events
        assert dst.scans == 1 and not dst.mutations


async def test_identical_legacy_sums_need_a_new_observation(root):  # noqa: F811
    spec, original, evidence, _ = await historical(root, "2.50", "2.50")
    with closing(StateStore(root / "state.db")) as state:
        unavailable(state.ledger.current_verification("r"))
    with closing(Observer(root)) as dst:
        for value, passed in (("2.50", True), ("2.51", False), ("2.50", True)):
            with closing(sqlite3.connect(root / "dst.db")) as db, db:
                db.execute("UPDATE Item SET amount=? WHERE id='A'", (value,))
            result = await run(root, dst, spec, source=NoSource())
            assert result.reconciliation.passed is passed
            assert result.reconciliation.numeric_evidence_version == 1
            with closing(StateStore(root / "state.db")) as state:
                assert state.ledger.current_verification("r") == result.reconciliation.model_dump(
                    mode="json",
                )
                parity, terminal_event = terminal(state)
                assert parity.payload["passed"] is passed
                assert terminal_event.event_type == ("RUN_COMPLETED" if passed else "RUN_FAILED")
                revision = parity.payload["report_revision"]
                assert terminal_event.payload["report_revision"] == revision
                assert audit(state.conn) == evidence
                assert state.conn.execute(
                    "SELECT report_json FROM reconciliation_history ORDER BY id LIMIT 1",
                ).fetchone()[0] == original
        assert dst.scans == dst.probes == 3 and not dst.mutations


@pytest.mark.parametrize("interruption", ["accept", "replay"])
async def test_websocket_does_not_replay_superseded_parity(root, interruption):  # noqa: F811
    from fastapi import WebSocketDisconnect

    spec = prepare(root, "7.50", "7.50")
    with closing(Target(root)) as dst:
        assert (await run(root, dst, spec)).state == "COMPLETED"
    with closing(sqlite3.connect(root / "dst.db")) as db, db:
        db.execute("UPDATE Item SET amount='7.51' WHERE id='A'")
    with closing(ControlPlaneManager(state_db_path=root / "state.db", vault=MemoryVault())) as mgr:
        app = create_control_plane_app(mgr)
        stream = next(r.endpoint for r in app.routes if r.path == "/ws/runs/{run_id}")
        sent = []

        async def replace():
            with closing(Observer(root)) as dst:
                result = await mgr.runner.run(
                    source=NoSource(), target=dst, mapping=spec, run_id="r", auto_approve=True,
                )
                assert result.state == "FAILED" and not dst.mutations

        class Socket:
            async def accept(self):
                if interruption == "accept":
                    await replace()

            async def send_json(self, data):
                sent.append(data)
                if interruption == "replay" and len(sent) == 1:
                    await replace()
                if data["event_type"] in ("RUN_COMPLETED", "RUN_FAILED"):
                    raise WebSocketDisconnect

        await asyncio.wait_for(
            stream(Socket(), "r", since_seq=0, token=None, ticket=None, session_id="default"),
            timeout=5,
        )
        assert sent[-1]["event_type"] == "RUN_FAILED"
        assert not any(e["payload"].get("passed") for e in sent)
        parity = [e for e in sent if e["event_type"] == "PARITY_VERIFIED"]
        assert len(parity) == 1 and parity[0]["payload"]["verification_status"] == "FAILED"


async def test_separate_ledger_view_respects_undo(root):  # noqa: F811
    from gtadx.hitl.ledger import HITLLedger

    spec, *_ = await historical(root, *CASES[0])
    with closing(Target(root)) as dst:
        assert (await undo(root, dst, spec)).state == "ROLLED_BACK"
    with closing(StateStore(root / "state.db")) as state:
        assert HITLLedger(state.conn).current_verification("r") is None


@pytest.mark.parametrize("generation", ["legacy", "unitless", "mixed"])
async def test_standalone_connection_agrees_with_managed_ledger(root, generation):  # noqa: F811
    from gtadx.hitl.ledger import HITLLedger

    if generation == "legacy":
        await historical(root, *CASES[0])
        with closing(sqlite3.connect(root / "state.db")) as db, db:
            db.execute("ALTER TABLE write_intents DROP COLUMN numeric_digest")
            db.execute("ALTER TABLE write_intents DROP COLUMN financial_digest")
    else:
        spec = prepare(root, "1.00", "1.00")
        if generation == "mixed":
            spec = mapping()
            entity = spec.entities[0]
            field = entity.field_mappings[1].model_copy(update={"target_field": "value"})
            entity.field_mappings.append(field)
            entity.numeric_reconcile_fields = ["value"]
            with closing(sqlite3.connect(root / "dst.db")) as db, db:
                db.execute("ALTER TABLE Item ADD COLUMN value TEXT")
        with closing(Target(root)) as dst:
            assert (await run(root, dst, spec)).reconciliation.passed
    with closing(sqlite3.connect(root / "state.db")) as db:
        direct = HITLLedger(db).current_verification("r")
        if generation == "legacy":
            unavailable(direct)
        else:
            assert direct["passed"]
    with closing(StateStore(root / "state.db")) as state:
        assert state.ledger.current_verification("r") == direct
        state.require_source_check("r", "East")
        assert state.ledger.current_verification("r") is None
        assert not terminal(state)
    with closing(sqlite3.connect(root / "state.db")) as db:
        assert HITLLedger(db).current_verification("r") is None


@pytest.mark.parametrize("key_only", [True, False])
async def test_fresh_key_observation_cannot_replace_a_resource_binding(root, key_only):  # noqa: F811
    spec = prepare(root, "1.00", "1.00")
    with closing(Target(root)) as dst:
        if key_only:
            dst.destination_address = None
        assert (await run(root, dst, spec)).reconciliation.passed
    if key_only:
        with closing(Observer(root)) as dst:
            source = NoSource()
            result = await run(root, dst, spec, source=source)
            assert result.error_message and result.reconciliation.passed
            assert source.calls == dst.discoveries == dst.probes == dst.scans == dst.mutations == 0
    with closing(StateStore(root / "state.db")) as state:
        assert state.ledger.current_verification("r")["passed"]
        with state.conn as db:
            if key_only:
                db.execute("UPDATE write_intents SET numeric_digest=NULL")
            else:
                db.execute("UPDATE wal_entries SET address_binding=NULL")
                db.execute(
                    "UPDATE destination_identities SET contract=json_set(contract,'$.resource','')"
                )
        unavailable(state.ledger.current_verification("r"))
        events = raw_events(db)
    with closing(Observer(root)) as dst:
        source = NoSource()
        result = await run(root, dst, spec, source=source)
        unavailable(result.reconciliation.model_dump(mode="json"))
        assert source.calls == dst.discoveries == dst.probes == dst.scans == dst.mutations == 0
    with closing(StateStore(root / "state.db")) as state:
        assert raw_events(state.conn) == events
    physical(root, "1.00")


async def test_repaired_totals_require_the_retained_decision(root, monkeypatch):  # noqa: F811
    from gtadx.engine.runner import MigrationRunner
    from gtadx.hitl.gates import GateName

    spec = prepare(root, "1.00", "1.00")
    with closing(sqlite3.connect(root / "src.db")) as db, db:
        db.execute("INSERT INTO East VALUES (2, 'B', '2.00', 'USD')")
    with closing(sqlite3.connect(root / "dst.db")) as db, db:
        db.executescript("""
            CREATE TRIGGER refuse BEFORE INSERT ON Item WHEN NEW.amount='2.00' BEGIN
                SELECT RAISE(ABORT, 'refused');
            END;
        """)
    with closing(Target(root)) as dst:
        assert (await run(root, dst, spec)).state == "QUARANTINE_REVIEW"

    def repair(**kwargs):
        return dict(target_field="amount", repair_sql="'2.01'", rationale="Correction")

    monkeypatch.setattr("gtadx.engine.self_heal._synthesize_deterministic_repair", repair)
    with closing(Target(root)) as dst, closing(StateStore(root / "state.db")) as state:
        runner = MigrationRunner(state)
        options = dict(run_id="r", mapping=spec, target_catalog=await dst.discover_schema())
        assert len((await runner.propose_self_heal(**options)).proposals) == 1
        runner.approve_gate(run_id="r", gate=GateName.QUARANTINE_RESOLUTION, approver="reviewer")
        await runner.apply_self_heal(**options, target=dst)
        report = state.ledger.current_verification("r")
        assert report["passed"] and len(dst.calls) == 1
        assert report["entities"][0]["source_numeric_sums"] == {"amount": "3.01"}
        with state.conn:
            state.conn.execute(
                "DELETE FROM hitl_decisions WHERE gate=?", (GateName.QUARANTINE_RESOLUTION,),
            )
        unavailable(state.ledger.current_verification("r"))
        assert state.ledger.get_reconciliation_report("r") == report
        assert not any(e.event_type == "RUN_COMPLETED" for e in terminal(state))
        assert len(dst.calls) == 1


@pytest.mark.parametrize("loss", ["history", "run", "status", "schema"])
async def test_incomplete_history_cannot_restart_dispatch(root, loss):  # noqa: F811
    spec = prepare(root, *CASES[0])
    with closing(Target(root)) as dst:
        assert (await run(root, dst, spec)).state == "FAILED"
    with closing(sqlite3.connect(root / "state.db")) as db, db:
        if loss == "history":
            db.execute("DELETE FROM reconciliation_reports")
            db.execute("DELETE FROM run_events")
        elif loss == "run":
            db.execute("DELETE FROM pipeline_runs")
        elif loss == "status":
            db.execute("UPDATE wal_entries SET address_binding=NULL")
        else:
            db.execute(
                "UPDATE hitl_gate_artifacts SET artifact_json='{' WHERE gate='schema_approval'"
            )
        evidence, events = audit(db), raw_events(db)
    source = NoSource()
    with closing(Observer(root)) as dst:
        result = await run(root, dst, spec, source=source)
        assert source.calls == dst.discoveries == dst.probes == dst.scans == dst.mutations == 0
        assert result.reconciliation is None or not result.reconciliation.passed
    with closing(StateStore(root / "state.db")) as state:
        assert audit(state.conn) == evidence and raw_events(state.conn) == events
        current = state.ledger.current_verification("r")
        assert not current or not current["passed"]
        if loss in ("schema", "status"):
            assert current["verification_status"] == "FAILED"
            assert not current["entities"][0]["source_numeric_sums"]
    physical(root, CASES[0][1])


async def test_compact_unitless_evidence_roundtrips_without_precision_loss(root):  # noqa: F811
    first, second = "9007199254740993", "9007199254740994"
    spec = prepare(root, first, first)
    with closing(sqlite3.connect(root / "src.db")) as db, db:
        db.executemany("INSERT INTO East VALUES(?,?,0,'USD')", (
            (i, f"item{i}") for i in range(2, 5002)
        ))
    with closing(Target(root)) as dst:
        result = await run(root, dst, spec)
        assert result.reconciliation.passed and result.succeeded_count == 5001
    with closing(StateStore(root / "state.db")) as state:
        raw = state.conn.execute(
            "SELECT payload_json FROM record_states WHERE source_id='1'"
        ).fetchone()[0]
        assert json.loads(raw) == {"amount": first}
        report = state.ledger.current_verification("r")
        assert report["entities"][0]["source_numeric_sums"] == {"amount": first}
        assert report["passed"] and report["numeric_evidence_version"] == 1
    with closing(sqlite3.connect(root / "dst.db")) as db, db:
        db.execute("UPDATE Item SET amount=? WHERE id='A'", (second,))
    source = NoSource()
    with closing(Observer(root)) as dst:
        result = await run(root, dst, spec, source=source)
        assert result.state == "FAILED" and dst.scans == 1 and not dst.mutations
        assert result.reconciliation.entities[0].target_numeric_sums == {"amount": second}
        with closing(ControlPlaneManager(
            state_db_path=root / "state.db", vault=MemoryVault(),
        )) as mgr:
            cert, html = mgr.generate_certificate("r")
            for doc in (html, pdf_text(mgr.cert_gen.render_pdf(cert))):
                assert first in doc and second in doc and "Unitless" in doc
                assert "100% Match" not in doc and "Fixed currency" not in doc
            with mgr.state.conn as db:
                db.execute("UPDATE record_states SET payload_json='{}' WHERE source_id='1'")
            current = mgr.state.ledger.current_verification("r")
            assert not current["entities"][0]["source_numeric_sums"]
        await run(root, dst, spec, source=source)
        assert source.calls == dst.mutations == 0 and dst.scans == dst.probes == 1
    assert read(root, "SELECT * FROM Item WHERE id='Z'") == [("Z", "8.35", "JPY")]


@pytest.mark.parametrize("background", [False, True])
@pytest.mark.parametrize("legacy", [False, True])
async def test_aborted_recheck_is_not_a_transfer_failure(root, legacy, background):  # noqa: F811
    from gtadx.api.models import ConnectionSummary

    class Offline(Observer):
        async def discover_schema(self):
            self.discoveries += 1
            raise TimeoutError("Destination discovery interrupted")

    if legacy:
        spec, *_ = await historical(root, *CASES[0])
    else:
        spec = prepare(root, "7.25", "7.25")
        with closing(Target(root)) as dst:
            assert (await run(root, dst, spec)).reconciliation.passed
    source = NoSource()
    with closing(ControlPlaneManager(
        state_db_path=root / "state.db", vault=MemoryVault(),
    )) as mgr, closing(Offline(root)) as offline:
        before = mgr.get_run_summary("r")
        db = mgr.state.conn
        evidence, events = audit(db), raw_events(db)
        if background:
            for name, connector in [("src", source), ("dst", offline)]:
                mgr.register_injected_connector(name, connector, summary=ConnectionSummary(
                    conn_id=name, protocol="sql", endpoint_url="sqlite://",
                ))
            mgr._run_configs["r"] = dict(
                source_conn_id="src", target_conn_id="dst", mapping=spec,
            )
            await mgr.start_resume_background("r", auto_approve=True)
            await mgr._background_tasks["r"]
            assert mgr.get_run_summary("r")["error"]
        else:
            with pytest.raises(TimeoutError):
                await run(root, offline, spec, source=source)
        assert offline.discoveries == 1
        assert source.calls == offline.probes == offline.scans == offline.mutations == 0
        after = mgr.get_run_summary("r")
        assert after["state"] == before["state"] == "COMPLETED"
        assert after["reconciliation"] == before["reconciliation"]
        assert raw_events(db) == events and audit(db) == evidence
        assert not any(e.event_type == "RUN_FAILED" for e in terminal(mgr.state))
    with closing(Observer(root)) as dst:
        result = await run(root, dst, spec, source=source)
        assert result.reconciliation.verification_status == ("FAILED" if legacy else "VERIFIED")
        assert source.calls == dst.mutations == 0 and dst.scans == dst.probes == 1
    physical(root, CASES[0][1] if legacy else "7.25")


async def test_recheck_without_field_access_does_not_erase_failure(root):  # noqa: F811
    spec = prepare(root, *CASES[1])
    with closing(Target(root)) as dst:
        assert (await run(root, dst, spec)).state == "FAILED"
    with closing(Observer(root, readable=False)) as dst:
        result = await run(root, dst, spec, source=NoSource())
        assert result.state == result.reconciliation.verification_status == "FAILED"
        assert dst.mutations == dst.probes == dst.scans == 0
    with closing(StateStore(root / "state.db")) as state:
        assert state.ledger.current_verification("r")["verification_status"] == "FAILED"
        assert terminal(state)[-1].event_type == "RUN_FAILED"


async def test_unversioned_replacement_already_in_history(root):  # noqa: F811
    """An earlier writer replaced a report before or after recording its verdict."""
    from gtadx.engine.events import RunEventType

    _, original, _, events = await historical(root, *CASES[1])
    with closing(StateStore(root / "state.db")) as state:
        failed = json.loads(original)
        for claim in (failed, *failed["entities"]):
            claim.update(verification_status="FAILED", passed=False)
        with state.conn as db:
            db.execute(
                "UPDATE reconciliation_reports SET passed=0,report_json=?", (json.dumps(failed),)
            )
            db.execute("UPDATE pipeline_runs SET state='FAILED'")
        assert terminal(state) == []
        parity = state.append_event(
            run_id="r", event_type=RunEventType.PARITY_VERIFIED,
            payload=dict(
                verification_status="FAILED", passed=False,
                execution_status="COMPLETE", state="FAILED",
            ),
        )
        failure = state.append_event(
            run_id="r", event_type=RunEventType.RUN_FAILED, payload={"code": "PARITY_CHECK_FAILED"},
        )
        for cursor in (0, events[-2][2], events[-1][2]):
            pair = terminal(state, cursor)
            assert [e.seq_no for e in pair] == [parity.seq_no, failure.seq_no]
            assert pair[0].payload["verification_status"] == "FAILED"
        assert raw_events(state.conn)[:len(events)] == events


async def test_count_only_completion_uses_current_revision(root):  # noqa: F811
    spec = prepare(root, *CASES[1])
    spec.entities[0].numeric_reconcile_fields = []
    with closing(Target(root)) as dst:
        for _ in range(2):
            result = await run(root, dst, spec)
            assert result.state == "COMPLETED" and result.reconciliation.passed
            assert result.reconciliation.numeric_evidence_version is None
            with closing(StateStore(root / "state.db")) as state:
                parity, complete = terminal(state)
                assert parity.payload["passed"] and complete.event_type == "RUN_COMPLETED"
                assert all(
                    e.payload["report_revision"] == result.reconciliation.report_revision
                    for e in (parity, complete)
                )
        assert len(dst.calls) == 1
    physical(root, CASES[1][1])


async def test_equal_clock_legacy_financial_snapshots_keep_bytes(root, monkeypatch):  # noqa: F811
    class Clock(datetime):
        @classmethod
        def now(cls, tz=UTC):
            return cls(2026, 1, 1, tzinfo=tz)

    monkeypatch.setattr("gtadx.hitl.ledger.datetime", Clock)
    spec = prepare(root, "1.00", "1.00")
    entity = spec.entities[0]
    entity.numeric_reconcile_fields = ["value"]
    field = entity.field_mappings[1].model_copy(update={"target_field": "value"})
    entity.field_mappings.append(field)
    entity.financial_controls = mapping().entities[0].financial_controls
    with closing(sqlite3.connect(root / "dst.db")) as db, db:
        db.execute("ALTER TABLE Item ADD COLUMN value TEXT")
    with closing(Target(root)) as dst:
        assert (await run(root, dst, spec)).reconciliation.passed
    with closing(sqlite3.connect(root / "state.db")) as db, db:
        db.executescript("""
            CREATE TABLE old_snapshots(
                run_id TEXT NOT NULL, created_at_utc TEXT NOT NULL, report_json TEXT NOT NULL,
                PRIMARY KEY(run_id, created_at_utc)
            );
            INSERT INTO old_snapshots
                SELECT run_id,created_at_utc,report_json FROM financial_snapshots;
            DROP TABLE financial_snapshots;
            ALTER TABLE old_snapshots RENAME TO financial_snapshots;
        """)
        raw = db.execute("SELECT * FROM financial_snapshots").fetchone()
        evidence = audit(db)
    with closing(sqlite3.connect(root / "dst.db")) as db, db:
        db.execute("UPDATE Item SET value='1.01' WHERE id='A'")
    with closing(Observer(root)) as dst:
        for attempt in (1, 2):
            result = await run(root, dst, spec, source=NoSource())
            assert result.state == "FAILED" and dst.scans == attempt and not dst.mutations
            with closing(StateStore(root / "state.db")) as state:
                report = state.ledger.current_verification("r")
                assert report["verification_status"] == "FAILED"
                checks = report["entities"][0]["financial_checks"]
                assert checks[0]["verification_status"] == "VERIFIED"
                assert audit(state.conn) == evidence
                rows = state.conn.execute(
                    "SELECT run_id,created_at_utc,report_json FROM financial_snapshots ORDER BY id"
                ).fetchall()
                assert len(rows) == attempt + 1 and tuple(rows[0]) == raw
                assert {row[1] for row in rows} == {raw[1]}
                assert json.loads(rows[-1][2]) == report
                parity, failure = terminal(state)
                assert parity.payload["financial_checks"]["East"] == checks
                assert failure.event_type == "RUN_FAILED"
