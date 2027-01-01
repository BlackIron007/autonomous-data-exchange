"""Independent destination-only verification of approved currency controls."""

import asyncio
import hashlib
import json
import sqlite3
from contextlib import closing

import pytest
import sqlalchemy as sa
from fastapi.testclient import TestClient
from test_financial import mapping, pdf_text, prepare
from test_numeric_history import NoSource, audit, raw_events, terminal
from test_numeric_mixed_recheck import amounts
from test_partial_verification import Limited, change, two_fields, verify
from test_shared_execution import Target, mapped
from test_standard_relationships import root, run, setup  # noqa: F401

from gtadx.api.app import create_control_plane_app
from gtadx.api.manager import ControlPlaneManager
from gtadx.api.models import ConnectionSummary
from gtadx.auth.vault import MemoryVault
from gtadx.engine import financial
from gtadx.engine.state import StateStore
from gtadx.hitl.gates import compute_artifact_hash
from gtadx.schema.ir import FieldMapping, FinancialControl


class ReadOnly(Limited):
    def __init__(self, path, **kwargs):
        super().__init__(path, **kwargs)
        sa.event.listen(self._engine, "connect", self.guard)

    def guard(self, db, _):
        def authorize(action, *args):
            if action in (sqlite3.SQLITE_INSERT, sqlite3.SQLITE_UPDATE, sqlite3.SQLITE_DELETE):
                self.mutations += 1
                return sqlite3.SQLITE_DENY
            return sqlite3.SQLITE_OK

        db.execute("PRAGMA query_only=ON")
        db.set_authorizer(authorize)


async def initial(path, spec):
    with closing(Target(path)) as dst:
        result = await run(path, dst, spec)
        assert result.reconciliation.passed
        return result.reconciliation


async def rotation(path, reverse):
    names = ("West", "East") if reverse else ("East", "West")
    spec = mapping(names, precision=15)
    spec.by_source("East").target_entity = "Invoice"
    spec.by_source("West").target_entity = "Payment"
    setup(
        path,
        "".join(
            f"CREATE TABLE {name}(id INTEGER PRIMARY KEY,uid TEXT,amt TEXT,cc TEXT);"
            f"INSERT INTO {name} VALUES(1,'A','10.00','USD');" for name in names
        ),
        "".join(
            f"CREATE TABLE {name}(id TEXT PRIMARY KEY,amount TEXT,currency TEXT);"
            for name in ("Invoice", "Payment")
        ),
    )
    await initial(path, spec)
    return spec


def unresolved(entity, origin, field="amount"):
    issue, = [i for i in entity.check_issues if i.kind == "financial" and i.field == field]
    assert issue.observation == "UNAVAILABLE" and issue.retained_from == origin
    check, = [c for c in entity.financial_checks if c.amount_field == field]
    assert entity.verification_status == check.verification_status == "FAILED"
    assert check.observed_count is check.mismatch_count is None
    assert all(b.observed_sum is b.observed_count is None for b in check.buckets)
    assert issue.message in check.reasons


@pytest.mark.parametrize("reverse", [False, True])
async def test_currency_rotation(root, reverse):  # noqa: F811
    spec = await rotation(root, reverse)

    async def visit(*hidden):
        report = await verify(root, spec, tables=hidden, observer=ReadOnly)
        assert "numeric_evidence_version" not in report.model_dump()
        return report, {e.source_entity: e for e in report.entities}

    change(root, "UPDATE Invoice SET amount='10.01'")
    first, rows = await visit()
    assert rows["East"].financial_checks[0].mismatch_count == 1
    assert rows["West"].passed
    change(root, "UPDATE Payment SET amount='10.02'")
    both, rows = await visit("Invoice")
    unresolved(rows["East"], first.report_revision)
    assert rows["West"].financial_checks[0].buckets[0].observed_sum == "10.02"
    assert not rows["West"].check_issues[0].retained_from
    change(root, "UPDATE Invoice SET amount='10.00'")
    for _ in range(2):
        partial, rows = await visit("Payment")
        assert partial.verification_status == "FAILED" and rows["East"].passed
        unresolved(rows["West"], both.report_revision)
        assert amounts(root) == [("10.00",), ("10.02",)]
    fresh, rows = await visit()
    assert fresh.verification_status == "FAILED"
    assert rows["West"].check_issues[0].observation == "FAILED"
    assert not rows["West"].check_issues[0].retained_from
    change(root, "UPDATE Payment SET amount='10.00'")
    assert (await visit())[0].passed
    assert (await visit("Payment"))[0].verification_status == "UNAVAILABLE"
    change(root, "UPDATE Payment SET amount='10.03'")
    latest, rows = await visit()
    assert latest.verification_status == "FAILED"
    assert rows["West"].financial_checks[0].buckets[0].observed_sum == "10.03"


async def test_alternating_currency_and_fixed_amount_with_equal_totals(root):  # noqa: F811
    prepare(root, [("A", "10.00", "USD"), ("B", "10.00", "USD")])
    change(root, "ALTER TABLE Item ADD COLUMN fee TEXT")
    spec = mapping()
    em = spec.entities[0]
    em.field_mappings.append(em.field_mappings[1].model_copy(update={"target_field": "fee"}))
    em.financial_controls.append(FinancialControl(
        amount_field="fee", precision=12, scale=3, fixed_currency="EUR",
    ))
    await initial(root, spec)
    change(root, "UPDATE Item SET currency='JPY' WHERE id='A'")
    first = await verify(root, spec, observer=ReadOnly)
    assert first.entities[0].financial_checks[0].mismatch_count == 1
    change(root, "UPDATE Item SET fee='10.001' WHERE id='A';"
                 "UPDATE Item SET fee='9.999' WHERE id='B';"
                 "UPDATE Item SET currency='USD' WHERE id='A'")
    both = await verify(root, spec, fields=["currency"], observer=ReadOnly)
    entity, = both.entities
    unresolved(entity, first.report_revision)
    fee = entity.financial_checks[1]
    assert fee.mismatch_count == 2 and fee.verification_status == "FAILED"
    assert fee.buckets[0].observed_sum == fee.buckets[0].expected_sum == "20.000"
    for _ in range(2):
        again = await verify(root, spec, fields=["fee"], observer=ReadOnly)
        assert again.entities[0].financial_checks[0].verification_status == "VERIFIED"
        unresolved(again.entities[0], both.report_revision, "fee")
    change(root, "UPDATE Item SET fee='10.000' WHERE id IN ('A','B')")
    assert (await verify(root, spec, observer=ReadOnly)).passed


@pytest.mark.parametrize("loss", ["field", "missing", "repeated", "ambiguous", "ambiguous_first"])
async def test_shared_keys_and_reordered_pages(root, loss):  # noqa: F811
    spec = two_fields(root, exact=True, shared=True)
    for em in spec.entities:
        em.numeric_reconcile_fields = []
    await initial(root, spec)
    change(root, "UPDATE Item SET amount='10.01' WHERE id='A'")
    first = await verify(root, spec, observer=ReadOnly, shared=True)
    change(root, "UPDATE Item SET amount='10.00' WHERE id IN ('A','Z');"
                 "UPDATE Item SET amount='10.02' WHERE id='B'")

    class Pages(ReadOnly):
        # Collection-only readback, with no independent key-count endpoint.
        verify_records_exist = None

        async def read_batches(self, *args, **kwargs):
            async for batch in super().read_batches(*args, **kwargs):
                indices = sorted(range(batch.num_rows), key=lambda i: batch["id"][i].as_py(),
                                 reverse=loss != "ambiguous_first")
                for i in indices:
                    row = batch.slice(i, 1)
                    if row["id"][0].as_py() == "A":
                        if loss == "missing":
                            continue
                        if loss == "repeated":
                            yield row
                        if loss == "field":
                            row = row.drop(["amount"])
                        if loss.startswith("ambiguous"):
                            row = row.append_column("id", row["id"])
                    yield row

    partial = await verify(root, spec, shared=True, observer=Pages)
    east, west = partial.entities
    unresolved(east, first.report_revision)
    assert partial.verification_status == "FAILED"
    if loss in ("missing", "repeated"):
        assert east.check_issues[0].kind == "coverage"
        assert east.check_issues[0].observation == "FAILED"
    assert west.verification_status == "FAILED"
    assert west.check_issues[-1].observation == "FAILED"
    change(root, "UPDATE Item SET amount='10.00' WHERE id='B'")
    latest = await verify(root, spec, fields=["amount"], shared=True, observer=ReadOnly)
    unresolved(latest.entities[0], first.report_revision)
    unresolved(latest.entities[1], partial.report_revision)
    assert (await verify(root, spec, observer=ReadOnly, shared=True)).passed


async def test_duplicate_cannot_mask_independent_relationship(root):  # noqa: F811
    class Duplicate(ReadOnly):
        async def read_batches(self, entity, **kwargs):
            async for page in super().read_batches(entity, **kwargs):
                yield page
                if entity == "Item":
                    yield page.slice(page["id"].to_pylist().index("A"), 1)

    setup(
        root,
        "CREATE TABLE Parent(id INTEGER PRIMARY KEY,uid TEXT);INSERT INTO Parent VALUES(1,'P');"
        + "".join(
            f"CREATE TABLE {name}(id INTEGER PRIMARY KEY,uid TEXT,amt TEXT,cc TEXT,"
            f"p INTEGER REFERENCES Parent(id));"
            f"INSERT INTO {name} VALUES(1,'{k}','10.00','USD',1);"
            for name, k in (("East", "A"), ("West", "B"))
        ),
        "CREATE TABLE P(id TEXT PRIMARY KEY);"
        "CREATE TABLE Item(id TEXT PRIMARY KEY,amount TEXT,currency TEXT,"
        "p TEXT NOT NULL REFERENCES P(id));",
    )
    spec = mapping(("East", "West"))
    for em in spec.entities:
        em.field_mappings.append(FieldMapping(source_field="p", target_field="p"))
    spec.entities.append(mapped("Parent", "P", uid="id"))
    await initial(root, spec)
    src = NoSource()
    for key in ("P", "missing"):
        change(root, f"UPDATE Item SET p='{key}' WHERE id='B'")
        with closing(Duplicate(root)) as dst:
            result = await run(root, dst, spec, source=src)
            assert src.calls == dst.mutations == 0 and result.state == "FAILED"
            east, west, parent = result.reconciliation.entities
            assert parent.passed and east.repeated_destination_ids
            assert west.financial_checks[0].verification_status == "VERIFIED"
            if key == "P":
                assert west.passed and not west.check_issues
            else:
                assert not west.passed and west.orphaned_fk_count == 1
                issue, = west.check_issues
                assert issue.kind == "relationship" and issue.observation == "FAILED"


async def test_missing_key_does_not_hide_a_pair_mismatch(root):  # noqa: F811
    prepare(root, [("A", "10.00", "USD"), ("B", "10.00", "USD")])
    spec = mapping()
    await initial(root, spec)
    change(root, "DELETE FROM Item WHERE id='A';"
                 "UPDATE Item SET amount='10.02' WHERE id='B'")
    first = await verify(root, spec, observer=ReadOnly)
    entity, = first.entities
    assert {(i.kind, i.observation) for i in entity.check_issues} == {
        ("coverage", "FAILED"), ("financial", "FAILED"),
    }
    assert entity.financial_checks[0].buckets[0].observed_sum is None
    change(root, "INSERT INTO Item VALUES('A','10.00','USD')")
    partial = await verify(root, spec, observer=ReadOnly, fields=["amount"])
    unresolved(partial.entities[0], first.report_revision)
    change(root, "UPDATE Item SET amount='10.00' WHERE id='B'")
    assert (await verify(root, spec, observer=ReadOnly)).passed


async def test_managed_resume_and_exports_without_source(root, monkeypatch):  # noqa: F811
    spec = await rotation(root, False)
    change(root, "UPDATE Invoice SET amount='10.01'")
    manager = ControlPlaneManager(state_db_path=root / "state.db", vault=MemoryVault())
    built = []
    build = manager.build_connector

    def destination_only(name, **kwargs):
        built.append(name)
        assert name == "dst"
        return build(name, **kwargs)

    monkeypatch.setattr(manager, "build_connector", destination_only)
    db = manager.state.conn
    before, events = audit(db), raw_events(db)
    stage = {p: p.read_bytes() for p in (root / "stage").rglob("*") if p.is_file()}
    with closing(ReadOnly(root)) as dst, TestClient(create_control_plane_app(manager)) as client:
        manager.register_injected_connector("dst", dst, summary=ConnectionSummary(
            conn_id="dst", protocol="sql", endpoint_url="sqlite://",
        ))
        request = dict(run_id="r", source_conn_id="expired", target_conn_id="dst",
                       mapping=spec.model_dump())
        stored = (root / "dst.db").read_bytes()
        first = client.post("/runs", json=request)
        assert first.status_code == 200 and first.json()["state"] == "FAILED"
        assert (root / "dst.db").read_bytes() == stored
        original = client.get("/runs/r/certificate").json()
        origin = original["reconciliation"]["report_revision"]
        dst.tables = ["Invoice"]
        change(root, "UPDATE Payment SET amount='10.02'")
        stored = (root / "dst.db").read_bytes()
        second = client.post("/runs/r/resume", json={}).json()
        assert second["state"] == "FAILED" and (root / "dst.db").read_bytes() == stored
        summary = client.get("/runs/r").json()
        report = second["reconciliation"]
        assert report == summary["reconciliation"] and summary["state"] == "FAILED"
        assert report["report_revision"] != origin
        cert = client.get("/runs/r/certificate").json()
        assert cert["reconciliation"] == report
        for body in (original, cert):
            seal = body.pop("certificate_sha256")
            body.pop("generated_at_utc")
            raw = json.dumps(body, sort_keys=True, separators=(",", ":"))
            assert hashlib.sha256(raw.encode()).hexdigest() == seal
        assert original["reconciliation"] == first.json()["reconciliation"]
        for doc in (
            client.get("/runs/r/certificate?format=html").text,
            pdf_text(client.get("/runs/r/certificate?format=pdf").content),
        ):
            assert "Unresolved failure" in doc and "10.02" in doc
            assert "10.01" not in doc and "100% Match" not in doc
        parity, end = client.get("/runs/r/events").json()[-2:]
        assert parity["payload"]["check_issues"]["East"][-1]["retained_from"] == origin
        assert end["event_type"] == "RUN_FAILED"
        assert end["payload"]["report_revision"] == report["report_revision"]
        assert built == ["dst", "dst"] and dst.discoveries == 2
        assert dst.probes == dst.scans == 3 and dst.mutations == 0
        assert audit(db) == before and raw_events(db)[:len(events)] == events
        assert {p: p.read_bytes() for p in (root / "stage").rglob("*") if p.is_file()} == stage


async def test_background_currency_recheck_without_source(root):  # noqa: F811
    spec = await rotation(root, True)
    change(root, "UPDATE Payment SET amount='10.02'")
    with (
        closing(ControlPlaneManager(state_db_path=root / "state.db", vault=MemoryVault())) as mgr,
        closing(ReadOnly(root)) as dst,
    ):
        mgr.register_injected_connector("dst", dst, summary=ConnectionSummary(
            conn_id="dst", protocol="sql", endpoint_url="sqlite://",
        ))
        before = audit(mgr.state.conn)
        result = await mgr.start_or_resume_run(
            run_id="r", source_conn_id="gone", target_conn_id="dst", mapping=spec,
        )
        assert result.state == "FAILED"
        dst.tables = ["Payment"]
        await mgr.start_resume_background("r")
        await mgr._background_tasks["r"]
        current = mgr.get_run_summary("r")
        assert current["state"] == "FAILED"
        issue = current["reconciliation"]["entities"][0]["check_issues"][-1]
        assert issue["retained_from"] == result.reconciliation.report_revision
        assert audit(mgr.state.conn) == before
        assert dst.discoveries == 2 and dst.scans == dst.probes == 3 and dst.mutations == 0


@pytest.mark.parametrize("stop", ["scan", "PARITY_VERIFIED", "RUN_FAILED"])
async def test_interrupted_publication_and_cursor(root, stop):  # noqa: F811
    class Stop(StateStore):
        def append_event(self, **kwargs):
            if kwargs["event_type"] == stop:
                raise asyncio.CancelledError
            return super().append_event(**kwargs)

    class Cancel(ReadOnly):
        async def read_batches(self, *args, **kwargs):
            async for batch in super().read_batches(*args, **kwargs):
                yield batch
            if stop == "scan":
                raise asyncio.CancelledError

    prepare(root, [("A", "10.00", "USD")])
    spec = mapping()
    first = await initial(root, spec)
    with closing(StateStore(root / "state.db")) as state:
        before = raw_events(state.conn)
        evidence = audit(state.conn)
        cursor = terminal(state)[0].seq_no
    change(root, "UPDATE Item SET currency='EUR' WHERE id='A'")
    src = NoSource()
    with closing(Cancel(root)) as dst, pytest.raises(asyncio.CancelledError):
        await run(root, dst, spec, source=src, store=Stop(root / "state.db"))
    with closing(StateStore(root / "state.db")) as state:
        current = state.ledger.current_verification("r")
        assert raw_events(state.conn)[:len(before)] == before and audit(state.conn) == evidence
        if stop == "scan":
            assert current == first.model_dump(mode="json")
            assert raw_events(state.conn) == before
            assert terminal(state, cursor) == terminal(state)[1:]
        else:
            assert current["verification_status"] == state.get_run_state("r") == "FAILED"
            assert current["report_revision"] != first.report_revision
            replay = terminal(state)
            assert replay == terminal(state, cursor)
            assert [e.event_type for e in replay] == (
                ["PARITY_VERIFIED"] if stop == "RUN_FAILED" else []
            )
            assert all(e.payload["report_revision"] == current["report_revision"] for e in replay)
    with closing(ReadOnly(root, tables=["Item"])) as dst:
        result = await run(root, dst, spec, source=src)
        assert src.calls == dst.mutations == 0
        if stop == "scan":
            assert result.reconciliation.verification_status == "UNAVAILABLE"
        else:
            unresolved(result.reconciliation.entities[0], current["report_revision"])
        with closing(StateStore(root / "state.db")) as state:
            assert terminal(state, cursor) == terminal(state)
            parity, end = terminal(state)
            assert end.event_type == ("RUN_COMPLETED" if stop == "scan" else "RUN_FAILED")
            assert end.payload["report_revision"] == parity.payload["report_revision"]


@pytest.mark.parametrize("writer", ["decision", "settlement", "report"])
async def test_concurrent_change_cannot_publish_stale_match(root, writer):  # noqa: F811
    prepare(root, [("A", "10.00", "USD")])
    spec = mapping()
    await initial(root, spec)
    change(root, "UPDATE Item SET amount='10.01' WHERE id='A'")
    assert (await verify(root, spec, observer=ReadOnly)).verification_status == "FAILED"
    change(root, "UPDATE Item SET amount='10.00' WHERE id='A'")

    class Concurrent(ReadOnly):
        async def read_batches(self, *args, **kwargs):
            async for batch in super().read_batches(*args, **kwargs):
                yield batch
            if writer == "report":
                change(root, "UPDATE Item SET amount='10.02' WHERE id='A'")
                await verify(root, spec, observer=ReadOnly)
            else:
                with closing(sqlite3.connect(root / "state.db", timeout=0)) as db, db:
                    if writer == "decision":
                        db.execute(
                            """INSERT INTO hitl_decisions
                               SELECT NULL,run_id,gate,decision,approver,decided_at_utc,
                                      artifact_hash,policy_overrides_json,notes
                               FROM hitl_decisions WHERE gate='execution_approval'"""
                        )
                    else:
                        # Even a self-consistent replacement is a different settlement.
                        raw = db.execute("SELECT payload_json FROM record_states").fetchone()[0]
                        revised = json.dumps(json.loads(raw), indent=2)
                        assert revised != raw
                        seal = financial.binding(
                            financial.policy_digest(spec.entities[0]),
                            ("r", "East", "Item", "migration"), "1", "A", revised,
                        )
                        db.execute("UPDATE record_states SET payload_json=?", (revised,))
                        db.execute("UPDATE write_intents SET financial_digest=?", (seal,))
            with closing(StateStore(root / "state.db")) as state:
                self.winner = state.ledger.current_verification("r")
                self.events = raw_events(state.conn)

    with closing(Concurrent(root)) as dst:
        src = NoSource()
        result = await run(root, dst, spec, source=src)
        assert src.calls == dst.mutations == 0
        assert result.error_message and result.state == "FAILED"
        assert result.reconciliation.model_dump(mode="json") == dst.winner
        with closing(StateStore(root / "state.db")) as state:
            assert raw_events(state.conn) == dst.events
            assert state.ledger.current_verification("r") == dst.winner


@pytest.mark.parametrize("damage", [
    "policy", "identity", "selector", "snapshot", "seal", "approval", "report",
    "scope", "inputs", "veto", "inclusion",
])
async def test_recheck_refuses_unbound_evidence(root, damage):  # noqa: F811
    prepare(root, [("A", "10.00", "USD")])
    spec = mapping()
    await initial(root, spec)
    with closing(StateStore(root / "state.db")) as state, state.conn as db:
        if damage == "policy":
            spec.entities[0].financial_controls.clear()
        elif damage == "veto":
            spec.entities[0].excluded_cluster_ids = ["East:1"]
        elif damage == "inclusion":
            spec.entities[0].included_cluster_ids = ["East:1"]
        elif damage == "scope":
            db.execute("UPDATE execution_scopes SET raw=raw+1,excluded=excluded+1")
        elif damage == "inputs":
            db.execute("UPDATE execution_scopes SET inputs=NULL")
        elif damage == "snapshot":
            db.execute("DELETE FROM financial_snapshots")
        elif damage == "seal":
            db.execute("UPDATE reconciliation_reports SET report_digest=NULL")
        elif damage == "report":
            db.execute("UPDATE reconciliation_reports SET report_json='{'")
        elif damage == "approval":
            db.execute("DELETE FROM hitl_decisions WHERE gate='execution_approval'")
        before, raw = audit(db), raw_events(db)
        saved = state.ledger.get_reconciliation_report("r")
    src = NoSource()
    with closing(ReadOnly(root)) as dst:
        if damage == "identity":
            dst.destination_address = lambda schema: "different-resource"
        if damage == "selector":
            dst.verification_key = "currency"
        result = await run(root, dst, spec, source=src)
        assert result.error_message and not (result.reconciliation and result.reconciliation.passed)
        assert dst.discoveries == int(damage in ("identity", "selector"))
        assert src.calls == dst.scans == dst.probes == dst.mutations == 0
    with closing(StateStore(root / "state.db")) as state:
        assert audit(state.conn) == before and raw_events(state.conn) == raw
        assert state.ledger.get_reconciliation_report("r") == saved


@pytest.mark.parametrize("damage", ["snapshot", "structure", "payload", "approval"])
async def test_damaged_failure_withholds_untrusted_totals(root, damage):  # noqa: F811
    prepare(root, [("A", "10.00", "USD")])
    spec = mapping()
    await initial(root, spec)
    change(root, "UPDATE Item SET amount='10.02' WHERE id='A'")
    failed = await verify(root, spec, observer=ReadOnly)
    assert failed.verification_status == "FAILED"
    with closing(StateStore(root / "state.db")) as state, state.conn as db:
        if damage == "snapshot":
            db.execute("UPDATE financial_snapshots SET report_json='{'")
        elif damage == "structure":
            db.execute("UPDATE financial_snapshots SET report_json=?", ('{"tag":1}',))
        elif damage == "payload":
            db.execute("UPDATE record_states SET payload_json='{}'")
        else:
            db.execute("DELETE FROM hitl_decisions WHERE gate='schema_approval'")
        raw = raw_events(db)
    with closing(ReadOnly(root)) as dst:
        src = NoSource()
        assert (await run(root, dst, spec, source=src)).error_message
        assert src.calls == dst.discoveries == dst.probes == dst.scans == dst.mutations == 0
    with closing(ControlPlaneManager(
        state_db_path=root / "state.db", vault=MemoryVault(),
    )) as mgr:
        current = mgr.get_run_summary("r")["reconciliation"]
        cert, html = mgr.generate_certificate("r")
        assert current["execution_status"] == "INCOMPLETE"
        assert current["verification_status"] == "FAILED" and not current["passed"]
        assert cert.reconciliation.model_dump(mode="json") == current
        assert "10.02" not in html + pdf_text(mgr.cert_gen.render_pdf(cert)) + json.dumps(current)
        assert all("10.02" not in e.model_dump_json() for e in terminal(mgr.state))
        assert raw_events(mgr.state.conn) == raw
        assert mgr.state.ledger.get_reconciliation_report("r") == failed.model_dump(mode="json")


@pytest.mark.parametrize("history", ["direct", "masked", "corrected", "damaged", "other_unit"])
async def test_legacy_currency_origin_stops_at_correction_or_broken_chain(root, history):  # noqa: F811
    prepare(root, [("A", "10.00", "USD")])
    spec = mapping()
    await initial(root, spec)
    gap = await verify(root, spec, tables=["Item"], observer=ReadOnly)
    change(root, "UPDATE Item SET amount='10.02' WHERE id='A'")
    failed = await verify(root, spec, observer=ReadOnly)
    # Simulate the older writer which saved controls but no issue list.
    failed.entities[0].check_issues.clear()
    failed.report_revision = "old-failure"
    with closing(StateStore(root / "state.db")) as state:
        failed.save(state.ledger)
    if history == "corrected":
        change(root, "UPDATE Item SET amount='10.00' WHERE id='A'")
        with closing(ReadOnly(root)) as dst:
            assert (await run(root, dst, spec, source=NoSource())).reconciliation.passed
    with closing(StateStore(root / "state.db")) as state:
        if history != "direct":
            gap.entities[0].check_issues.clear()
            gap.entities[0].notes = ["Previous failure from an untrusted note."]
            if history == "other_unit":
                changed = gap.model_copy(deep=True)
                changed.report_revision = "other-policy"
                control = changed.entities[0].financial_checks[0]
                changed.entities[0].financial_checks = [control.model_copy(update={
                    "currency_field": None, "fixed_currency": "EUR",
                })]
                changed.save(state.ledger)
            for revision in ("old-gap-1", "old-gap-2"):
                gap.report_revision = revision
                gap.save(state.ledger)
            if history == "damaged":
                with state.conn as db:
                    db.execute("UPDATE reconciliation_history SET report_digest=NULL "
                               "WHERE json_extract(report_json,'$.report_revision')='old-failure'")
        previous = state.ledger.get_reconciliation_report("r")
        snapshots = list(map(tuple, state.conn.execute("SELECT * FROM financial_snapshots")))
        events = raw_events(state.conn)
    for _ in range(2):
        with closing(ReadOnly(root, tables=["Item"])) as dst:
            src = NoSource()
            result = await run(root, dst, spec, source=src)
            assert src.calls == dst.mutations == dst.scans == dst.probes == 0
            current = result.reconciliation
            if history in ("direct", "masked"):
                assert result.state == current.verification_status == "FAILED"
                unresolved(current.entities[0], "old-failure")
            else:
                assert current.verification_status == "UNAVAILABLE"
                assert not any(i.retained_from for i in current.entities[0].check_issues)
            assert "untrusted" not in current.model_dump_json()
        with closing(StateStore(root / "state.db")) as state:
            assert raw_events(state.conn)[:len(events)] == events
            assert list(map(tuple, state.conn.execute(
                "SELECT * FROM financial_snapshots ORDER BY id LIMIT ?", (len(snapshots),),
            ))) == snapshots
            raw, digest = state.conn.execute(
                "SELECT report_json,report_digest FROM reconciliation_history ORDER BY id DESC"
            ).fetchone()
            assert json.loads(raw) == previous and digest == compute_artifact_hash(previous)
            previous = current.model_dump(mode="json")
            assert state.ledger.current_verification("r") == previous
