"""Changing read permissions across independent, read-only numeric checks."""

import asyncio
import hashlib
import json
import sqlite3
from contextlib import closing

import pytest
from fastapi.testclient import TestClient
from test_financial import mapping, pdf_text, prepare
from test_numeric_history import NoSource, Observer, audit, raw_events, terminal
from test_shared_execution import Target, read
from test_standard_relationships import root, run, setup  # noqa: F401

from gtadx.api.app import create_control_plane_app
from gtadx.api.manager import ControlPlaneManager
from gtadx.auth.vault import MemoryVault
from gtadx.engine.state import StateStore
from gtadx.engine.verification import CheckIssue, resolve_issues


def test_resolve_by_field_and_kind():
    previous = {
        "verification_status": "FAILED",
        "source_numeric_sums": {"tax": 3, "amount": 10},
        "target_numeric_sums": {"tax": 4, "amount": 10},
    }
    missing = CheckIssue(kind="unitless", field="tax", observation="UNAVAILABLE")
    another = CheckIssue(kind="financial", field="tax", observation="UNAVAILABLE")
    fresh = CheckIssue(kind="unitless", field="amount", observation="FAILED")
    issues = resolve_issues([missing, another, fresh], previous, None)
    assert [i.retained_from for i in issues] == ["unversioned", None, None]
    assert not missing.retained_from
    previous["check_issues"] = [i.model_dump() for i in issues]
    second = resolve_issues([missing, fresh.model_copy(update={"observation": "UNAVAILABLE"})],
                            previous, "second")
    assert [i.retained_from for i in second] == ["unversioned", "second"]
    assert resolve_issues([], previous, "second") == []


class Limited(Observer):
    def __init__(self, path, *, tables=(), fields=()):
        super().__init__(path)
        self.tables = tables
        self.fields = fields

    def can_read_destination(self, entity):
        return entity not in self.tables

    async def discover_schema(self):
        schema = await super().discover_schema()
        for field in self.fields:
            schema.entities["Item"].get_field(field).readable = False
        return schema


def change(path, sql):
    with closing(sqlite3.connect(path / "dst.db")) as db, db:
        db.executescript(sql)


async def verify(path, spec, *, tables=(), fields=(), observer=Limited, shared=False):
    source = NoSource()
    with closing(StateStore(path / "state.db")) as state:
        before, raw = audit(state.conn), raw_events(state.conn)
        cursor = terminal(state)[0].seq_no
        original = state.conn.execute(
            "SELECT report_json,created_at_utc,report_digest FROM reconciliation_reports"
        ).fetchone()
    files = [path / "src.db", path / "dst.db"]
    stored = [p.read_bytes() for p in files]
    with closing(observer(path, tables=tables, fields=fields)) as dst:
        result = await run(path, dst, spec, source=source)
        assert dst.discoveries == 1 and dst.mutations == source.calls == 0
        scans = len({em.target_entity for em in spec.entities} - set(tables))
        assert dst.scans == scans and dst.probes == (0 if shared else scans)
    assert [p.read_bytes() for p in files] == stored
    report = result.reconciliation
    assert report.execution_status == "COMPLETE"
    failed = report.verification_status == "FAILED"
    assert result.state == ("FAILED" if failed else "COMPLETED")
    assert report.passed == (report.verification_status == "VERIFIED")
    with closing(StateStore(path / "state.db")) as state:
        assert audit(state.conn) == before and raw_events(state.conn)[:len(raw)] == raw
        assert state.ledger.current_verification("r") == report.model_dump(mode="json")
        archived = state.conn.execute(
            "SELECT report_json,created_at_utc,report_digest FROM reconciliation_history "
            "ORDER BY id DESC LIMIT 1"
        ).fetchone()
        assert tuple(archived) == tuple(original)
        assert report.report_revision != json.loads(original[0])["report_revision"]
        parity, end = terminal(state, cursor)
        assert terminal(state) == [parity, end]
        assert end.event_type == ("RUN_FAILED" if failed else "RUN_COMPLETED")
        assert parity.payload["report_revision"] == end.payload["report_revision"] == (
            report.report_revision
        )
        assert parity.payload["verification_status"] == report.verification_status
    return report


async def test_rotating_access_recovery_and_new_drift(root):  # noqa: F811
    spec = mapping(("East", "West", "North"))
    setup(
        root,
        "".join(
            f"CREATE TABLE {em.source_entity}(id INTEGER PRIMARY KEY,uid TEXT,amt TEXT,cc TEXT);"
            f"INSERT INTO {em.source_entity} VALUES(1,'A','10.00','USD');"
            for em in spec.entities
        ),
        "".join(
            f"CREATE TABLE {t}(id TEXT PRIMARY KEY,amount TEXT,currency TEXT);"
            for t in ("Invoice", "Payment", "Credit")
        ),
    )
    for em, name in zip(spec.entities, ("Invoice", "Payment", "Credit"), strict=True):
        em.target_entity = name
        em.financial_controls = []
        em.numeric_reconcile_fields = ["amount"]
    with closing(Target(root)) as dst:
        assert (await run(root, dst, spec)).reconciliation.passed
    change(root, "UPDATE Invoice SET amount='10.01'")
    first = await verify(root, spec)
    change(root, "UPDATE Payment SET amount='10.02'")
    second = await verify(root, spec, tables=["Invoice"])
    change(root, "UPDATE Credit SET amount='10.03'")
    third = await verify(root, spec, tables=["Invoice", "Payment"])
    assert [e.verification_status for e in third.entities] == ["FAILED"] * 3
    assert [e.target_numeric_sums for e in third.entities] == [{}, {}, {"amount": "10.03"}]
    assert [e.check_issues[-1].retained_from for e in third.entities] == [
        first.report_revision, second.report_revision, None,
    ]
    mgr = ControlPlaneManager(state_db_path=root / "state.db", vault=MemoryVault())
    with TestClient(create_control_plane_app(mgr)) as client:
        current = client.get("/runs/r").json()["reconciliation"]
        assert current == third.model_dump(mode="json")
        cert = client.get("/runs/r/certificate").json()
        seal = cert.pop("certificate_sha256")
        cert.pop("generated_at_utc")
        body = json.dumps(cert, sort_keys=True, separators=(",", ":"))
        assert hashlib.sha256(body.encode()).hexdigest() == seal
        assert cert["reconciliation"] == current
        for doc in (
            client.get("/runs/r/certificate?format=html").text,
            pdf_text(client.get("/runs/r/certificate?format=pdf").content),
        ):
            assert "Unresolved failure" in doc and "10.03" in doc
            assert "10.01" not in doc and "10.02" not in doc
        parity = client.get("/runs/r/events").json()[-2]["payload"]
        assert parity["check_issues"]["East"] == current["entities"][0]["check_issues"]
    change(root, "UPDATE Invoice SET amount='10.00'; UPDATE Payment SET amount='10.00'")
    partial = await verify(root, spec, tables=["Credit"])
    assert [e.verification_status for e in partial.entities] == ["VERIFIED", "VERIFIED", "FAILED"]
    assert partial.entities[2].check_issues[-1].retained_from == third.report_revision
    change(root, "UPDATE Credit SET amount='10.00'")
    assert (await verify(root, spec)).passed
    assert (await verify(root, spec, tables=["Payment"])).verification_status == "UNAVAILABLE"
    change(root, "UPDATE Payment SET amount='10.04'")
    again = await verify(root, spec)
    assert again.entities[1].target_numeric_sums == {"amount": "10.04"}
    assert again.verification_status == "FAILED"


def two_fields(path, *, exact=False, shared=False):
    names = ("East", "West") if shared else ("East",)
    prepare(path, {
        name: [(key, "10.00", "USD")] for name, key in zip(names, "AB", strict=False)
    }, names=names)
    change(path, "ALTER TABLE Item ADD COLUMN fee TEXT")
    spec = mapping(names)
    for em in spec.entities:
        em.field_mappings.append(em.field_mappings[1].model_copy(update={"target_field": "fee"}))
        em.numeric_reconcile_fields = ["fee"]
        if not exact:
            em.financial_controls = []
            em.numeric_reconcile_fields.append("amount")
    return spec


@pytest.mark.parametrize("exact", [False, True])
async def test_alternating_fields_and_repeated_loss(root, exact):  # noqa: F811
    spec = two_fields(root, exact=exact)
    with closing(Target(root)) as dst:
        assert (await run(root, dst, spec)).reconciliation.passed
    change(root, "UPDATE Item SET amount='10.01' WHERE id='A'")
    first = await verify(root, spec)
    change(root, "UPDATE Item SET fee='10.02' WHERE id='A'")
    both = await verify(root, spec, fields=["amount"])
    entity = both.entities[0]
    assert entity.target_numeric_sums == {"fee": "10.02"}
    assert {i.field: i.retained_from for i in entity.check_issues} == {
        "amount": first.report_revision, "fee": None,
    }
    if exact:
        check, = entity.financial_checks
        assert check.verification_status == "FAILED"
        assert check.mismatch_count is check.observed_count is None
        assert check.buckets[0].observed_sum is None
        assert check.buckets[0].expected_sum == "10.00"
        assert any(first.report_revision in r for r in check.reasons)
    change(root, "UPDATE Item SET amount='10.00' WHERE id='A'")
    for _ in range(2):
        partial = await verify(root, spec, fields=["fee"])
        assert partial.verification_status == "FAILED"
        issue, = partial.entities[0].check_issues
        assert issue.field == "fee" and issue.retained_from == both.report_revision
        assert "fee" not in partial.entities[0].target_numeric_sums
        if exact:
            assert partial.entities[0].financial_checks[0].verification_status == "VERIFIED"
    change(root, "UPDATE Item SET fee='10.00' WHERE id='A'")
    assert (await verify(root, spec, fields=["amount"])).verification_status == "UNAVAILABLE"
    assert (await verify(root, spec)).passed


async def test_shared_membership_and_interrupted_stream(root):  # noqa: F811
    spec = two_fields(root, exact=True, shared=True)
    with closing(Target(root)) as dst:
        assert (await run(root, dst, spec)).reconciliation.passed
    change(root, "UPDATE Item SET fee='10.01' WHERE id='A'")
    first = await verify(root, spec, shared=True)
    change(root, "UPDATE Item SET amount='10.02' WHERE id='B'")

    class Interrupted(Limited):
        async def read_batches(self, *args, **kwargs):
            async for page in super().read_batches(*args, **kwargs):
                yield page
            raise TimeoutError

        async def verify_records_exist(self, *args, **kwargs):
            return None

    partial = await verify(root, spec, shared=True, observer=Interrupted)
    east, west = partial.entities
    assert {(i.kind, i.field): i.retained_from for i in east.check_issues} == {
        ("coverage", None): None, ("unitless", "fee"): first.report_revision,
        ("financial", "amount"): None,
    }
    assert west.financial_checks[0].verification_status == "FAILED"
    assert west.financial_checks[0].buckets[0].observed_sum is None
    change(root, "UPDATE Item SET fee='10.00' WHERE id='A'")
    again = await verify(root, spec, shared=True, fields=["amount"])
    east, west = again.entities
    assert east.verification_status == "UNAVAILABLE"
    assert west.verification_status == again.verification_status == "FAILED"
    assert west.check_issues[0].retained_from == partial.report_revision
    change(root, "UPDATE Item SET amount='10.00' WHERE id='B'")
    assert (await verify(root, spec, shared=True)).passed
    assert read(root, "SELECT * FROM Item ORDER BY id") == [
        ("A", "10.00", "USD", "10.00"), ("B", "10.00", "USD", "10.00"),
        ("Z", "9.99", "XYZ", None),
    ]


async def test_missing_key_cannot_replace_a_numeric_observation(root):  # noqa: F811
    spec = two_fields(root)
    with closing(Target(root)) as dst:
        assert (await run(root, dst, spec)).reconciliation.passed
    change(root, "UPDATE Item SET fee='10.02' WHERE id='A'")
    first = await verify(root, spec)
    change(root, "DELETE FROM Item WHERE id='A'")
    missing = await verify(root, spec)
    entity = missing.entities[0]
    assert entity.actual_target_rows == 0 and not entity.target_numeric_sums
    assert entity.check_issues[1].retained_from == first.report_revision
    change(root, "INSERT INTO Item VALUES('A','10.00','USD','10.00')")
    again = await verify(root, spec, fields=["fee"])
    assert again.verification_status == "FAILED"
    assert again.entities[0].check_issues[0].retained_from == first.report_revision
    assert (await verify(root, spec)).passed


async def test_restart_after_partial_report_before_parity(root):  # noqa: F811
    class Stop(StateStore):
        def append_event(self, **kwargs):
            if kwargs["event_type"] == "PARITY_VERIFIED":
                raise asyncio.CancelledError
            return super().append_event(**kwargs)

    spec = two_fields(root)
    with closing(Target(root)) as dst:
        assert (await run(root, dst, spec)).reconciliation.passed
    change(root, "UPDATE Item SET fee='10.02' WHERE id='A'")
    first = await verify(root, spec)
    with closing(StateStore(root / "state.db")) as state:
        cursor = terminal(state)[0].seq_no
        events = raw_events(state.conn)
    change(root, "UPDATE Item SET amount='10.01' WHERE id='A'")
    source = NoSource()
    with closing(Limited(root, fields=["fee"])) as dst:
        with pytest.raises(asyncio.CancelledError):
            await run(root, dst, spec, source=source, store=Stop(root / "state.db"))
        assert source.calls == dst.mutations == 0
    with closing(StateStore(root / "state.db")) as state:
        report = state.ledger.current_verification("r")
        assert report["report_revision"] != first.report_revision
        assert report["entities"][0]["target_numeric_sums"] == {"amount": "10.01"}
        assert report["entities"][0]["check_issues"][0]["retained_from"] == first.report_revision
        assert terminal(state) == terminal(state, cursor) == []
        assert raw_events(state.conn) == events
    change(root, "UPDATE Item SET fee='10.00' WHERE id='A'")
    with closing(Limited(root, fields=["amount"])) as dst:
        retry = await run(root, dst, spec, source=source)
        assert source.calls == dst.mutations == 0
        assert retry.state == "FAILED"
        assert retry.reconciliation.entities[0].check_issues[0].retained_from == (
            report["report_revision"]
        )


async def test_hidden_key_cannot_clear_failure(root):  # noqa: F811
    spec = two_fields(root)
    with closing(Target(root)) as dst:
        assert (await run(root, dst, spec)).reconciliation.passed
    change(root, "UPDATE Item SET amount='10.01' WHERE id='A'")
    first = await verify(root, spec)
    change(root, "UPDATE Item SET amount='10.00' WHERE id='A'")
    source = NoSource()
    with closing(Limited(root, fields=["id"])) as dst:
        result = await run(root, dst, spec, source=source)
        assert result.state == "FAILED"
        entity = result.reconciliation.entities[0]
        assert not entity.target_numeric_sums and entity.actual_target_rows is None
        assert entity.check_issues[-1].retained_from == first.report_revision
        assert source.calls == dst.scans == dst.probes == dst.mutations == 0
    assert (await verify(root, spec)).passed


async def test_ambiguous_field_keeps_independent_observations(root):  # noqa: F811
    class Duplicate(Limited):
        async def read_batches(self, *args, **kwargs):
            async for page in super().read_batches(*args, **kwargs):
                yield page.append_column("amount", page["amount"])

    spec = two_fields(root)
    with closing(Target(root)) as dst:
        assert (await run(root, dst, spec)).reconciliation.passed
    change(root, "UPDATE Item SET amount='10.01' WHERE id='A'")
    first = await verify(root, spec)
    change(root, "UPDATE Item SET fee='10.02' WHERE id='A'")
    partial = await verify(root, spec, observer=Duplicate)
    assert partial.entities[0].target_numeric_sums == {"fee": "10.02"}
    assert partial.entities[0].check_issues[-1].retained_from == first.report_revision
    change(root, "UPDATE Item SET amount='10.00' WHERE id='A'")
    assert (await verify(root, spec, fields=["fee"])).verification_status == "FAILED"


async def test_non_numeric_settlement_does_not_mask_sibling_drift(root):  # noqa: F811
    spec = two_fields(root, shared=True)
    with closing(sqlite3.connect(root / "src.db")) as db, db:
        db.execute("UPDATE East SET amt='unknown'")
    with closing(Target(root)) as dst:
        first = await run(root, dst, spec)
        assert first.reconciliation.verification_status == "UNAVAILABLE"
        assert first.reconciliation.entities[1].verification_status == "VERIFIED"
    change(root, "UPDATE Item SET fee='10.02' WHERE id='B'")
    partial = await verify(root, spec, shared=True)
    east, west = partial.entities
    assert east.verification_status == "UNAVAILABLE" and not east.target_numeric_sums
    assert west.verification_status == partial.verification_status == "FAILED"
    assert west.target_numeric_sums == {"amount": 10, "fee": "10.02"}


@pytest.mark.parametrize("writer", ["report", "approval"])
async def test_matching_scan_cannot_replace_concurrent_evidence(root, writer):  # noqa: F811
    spec = two_fields(root)
    with closing(Target(root)) as dst:
        assert (await run(root, dst, spec)).reconciliation.passed
    source = NoSource()
    if writer == "approval":
        change(root, "UPDATE Item SET amount='10.01' WHERE id='A'")
        assert (await verify(root, spec)).verification_status == "FAILED"
        change(root, "UPDATE Item SET amount='10.00' WHERE id='A'")

    class Concurrent(Observer):
        async def read_batches(self, *args, **kwargs):
            async for page in super().read_batches(*args, **kwargs):
                yield page
            if writer == "report":
                change(root, "UPDATE Item SET fee='10.02' WHERE id='A'")
                assert (await verify(root, spec)).verification_status == "FAILED"
            else:
                with closing(sqlite3.connect(root / "state.db")) as db, db:
                    db.execute(
                        """INSERT INTO hitl_decisions
                           SELECT NULL,run_id,gate,decision,approver,decided_at_utc,
                                  artifact_hash,policy_overrides_json,notes
                           FROM hitl_decisions WHERE gate='execution_approval'"""
                    )
            with closing(StateStore(root / "state.db")) as state:
                self.winner = state.ledger.current_verification("r")
                self.events = raw_events(state.conn)

    with closing(Concurrent(root)) as dst:
        result = await run(root, dst, spec, source=source)
        assert source.calls == dst.mutations == 0
        assert result.error_message and result.state == "FAILED"
        assert result.reconciliation.model_dump(mode="json") == dst.winner
        with closing(StateStore(root / "state.db")) as state:
            assert raw_events(state.conn) == dst.events
            assert state.ledger.current_verification("r") == dst.winner
