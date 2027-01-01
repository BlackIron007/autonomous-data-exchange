"""One approved transfer, independent observations and recovery on the same ledger."""

import hashlib
import json
from contextlib import closing, contextmanager
from unittest.mock import patch

import pytest
import sqlalchemy as sa
from fastapi.testclient import TestClient
from test_financial import mapping, pdf_text
from test_financial_recheck import ReadOnly
from test_numeric_history import audit, raw_events
from test_partial_verification import change
from test_shared_execution import Target, mapped, read, undo
from test_standard_relationships import root, run, setup  # noqa: F401
from test_undo_evidence import Destination

from gtadx.api.app import create_control_plane_app
from gtadx.api.manager import ControlPlaneManager
from gtadx.api.models import ConnectionSummary
from gtadx.auth.vault import MemoryVault
from gtadx.connectors.base import WriteDispatchError
from gtadx.connectors.sql import SQLConnector
from gtadx.engine.state import StateStore


def accounts(path, first):
    setup(
        path,
        f"""
        CREATE TABLE East(id INTEGER PRIMARY KEY,uid TEXT,amt TEXT,cc TEXT);
        INSERT INTO East VALUES(1,'{first}','10.00','USD'),(2,'b','20.00','USD');
        CREATE TABLE West(id INTEGER PRIMARY KEY,uid TEXT,amt TEXT,cc TEXT);
        INSERT INTO West VALUES(1,'w','7.25','EUR');
        CREATE TABLE Links(id TEXT PRIMARY KEY,ea INTEGER REFERENCES East(id),
                           we INTEGER REFERENCES West(id));
        INSERT INTO Links VALUES('link',1,1);
        """,
        """
        CREATE TABLE items(id TEXT PRIMARY KEY,amount TEXT,currency TEXT);
        INSERT INTO items VALUES('a','8.00','USD'),('z','9.99','JPY');
        CREATE TABLE Links(id TEXT PRIMARY KEY,east TEXT NOT NULL REFERENCES items(id),
                           west TEXT NOT NULL REFERENCES items(id));
        """,
    )
    spec = mapping(("East", "West"))
    for entity in spec.entities:
        entity.target_entity = "items"
    spec.entities.append(mapped("Links", "Links", id="id", ea="east", we="west"))
    return spec


def physical(path, first, drift=False, undone=False):
    rows = {"a": ("8.00", "USD"), "z": ("9.99", "JPY")}
    if not undone:
        rows[first] = ("10.01" if drift else "10.00", "USD")
        rows["b"] = ("19.99" if drift else "20.00", "USD")
        rows["w"] = ("7.25", "EUR")
    assert read(path, "SELECT * FROM items ORDER BY id") == [
        (key, *rows[key]) for key in sorted(rows)
    ]
    assert read(path, "SELECT * FROM Links") == ([] if undone else [("link", first, "w")])
    assert not read(path, "PRAGMA foreign_key_check")


@pytest.mark.parametrize("refused", [False, True], ids=["lost", "refused"])
async def test_shared_parent_dispatch_recovery(root, refused):  # noqa: F811
    spec = accounts(root, "new")
    attempts = []

    class Interrupted(Target):
        async def write_batch(self, entity, batch, **kwargs):
            ids = tuple(batch["id"].to_pylist())
            attempts.append((entity, ids, kwargs["idempotency_key"]))
            stop = len(attempts) == 2
            if stop and refused:
                error = WriteDispatchError("Refused before execution")
                error.confirmed_rejected_ids = tuple(batch["__source_id"].to_pylist())
                raise error
            results = await super().write_batch(entity, batch, **kwargs)
            if stop:
                raise TimeoutError("Reply lost after commit")
            return results

    with closing(Interrupted(root)) as dst:
        first = await run(root, dst, spec)
    assert first.state == "QUARANTINE_REVIEW" and first.reconciliation.execution_status == "HELD"
    assert [(e, set(ids)) for e, ids, _ in attempts] == [
        ("items", {"new", "b"}), ("items", {"w"}),
    ]
    assert attempts[0][2] and attempts[1][2] and attempts[0][2] != attempts[1][2]
    assert not read(root, "SELECT * FROM Links")
    pending = read(root, "SELECT * FROM items ORDER BY id")
    assert pending == [
        ("a", "8.00", "USD"), ("b", "20.00", "USD"), ("new", "10.00", "USD"),
        *([] if refused else [("w", "7.25", "EUR")]), ("z", "9.99", "JPY"),
    ]
    with closing(StateStore(root / "state.db")) as store:
        assert store.lookup_target_ids_map("r", "East") == {"1": "new", "2": "b"}
        assert not store.lookup_target_ids_map("r", "West")
        assert store.get_record_status("r", "Links", "link") == "BLOCKED_ON_PARENT"
        assert store.conn.execute(
            "SELECT status FROM write_intents WHERE source_entity='West'"
        ).fetchone()[0] == ("REJECTED" if refused else "UNCERTAIN")
    for _ in range(2):
        with closing(Interrupted(root)) as dst:
            result = await run(root, dst, spec)
            if refused:
                assert result.state == "COMPLETED" and result.reconciliation.passed
                assert len(attempts) == 4 and attempts[2] == attempts[1]
                assert attempts[3][:2] == ("Links", ("link",))
                physical(root, "new")
            else:
                assert result.state == "QUARANTINE_REVIEW" and len(attempts) == 2
                with patch.object(dst, "compensate_batch", side_effect=AssertionError) as delete:
                    assert (await undo(root, dst, spec)).state != "ROLLED_BACK"
                    delete.assert_not_called()
                assert not read(root, "SELECT * FROM Links")
                assert read(root, "SELECT * FROM items ORDER BY id") == pending


def writer(path):
    # The fixture routes 'a' through a real SQL update and returns receipts in reverse.
    dst = Destination(path / "dst.db", "upsert")
    dst.attempted = []
    sa.event.listen(dst._engine, "connect", lambda db, _: db.execute("PRAGMA foreign_keys=ON"))

    @sa.event.listens_for(dst._engine, "before_cursor_execute")
    def record(conn, cursor, statement, params, context, many):
        verb = statement.split()[0].upper()
        if verb in {"INSERT", "UPDATE", "DELETE"}:
            dst.attempted.append(verb)

    return dst


def register(manager, name, connector):
    manager.register_injected_connector(
        name, connector, session_id="operator",
        summary=ConnectionSummary(conn_id=name, protocol="sql", endpoint_url="sqlite://"),
    )


@contextmanager
def operator(path):
    with (
        closing(ControlPlaneManager(state_db_path=path / "state.db", vault=MemoryVault())) as mgr,
        TestClient(create_control_plane_app(mgr), headers={"X-GTADX-Session": "operator"}) as api,
    ):
        yield mgr, api


def assert_session_boundary(api):
    other = {"X-GTADX-Session": "other"}
    assert api.get("/runs", headers=other).json() == []
    for suffix in ("", "/events", "/certificate", "/rollback/preflight"):
        assert api.get("/runs/r" + suffix, headers=other).status_code == 404
    for action in ("resume", "rollback"):
        assert api.post("/runs/r/" + action, headers=other, json={}).status_code == 404


def views(mgr, api, state, label, cursor=0):
    """Read-only views must work even after all registered connections expire."""
    with patch.object(mgr, "build_connector", side_effect=AssertionError) as build:
        run, = api.get("/runs").json()
        assert run["run_id"] == "r" and run["state"] == state
        summary = api.get("/runs/r").json()
        report = summary["reconciliation"]
        assert summary["state"] == mgr.state.get_run_state("r") == state
        assert report == mgr.state.ledger.current_verification("r")
        events = api.get("/runs/r/events").json()
        after = api.get(f"/runs/r/events?since_seq={cursor}").json()
        assert after == [e for e in events if e["seq_no"] > cursor]
        if after:
            with api.websocket_connect(f"/ws/runs/r?session_id=operator&since_seq={cursor}") as ws:
                for expected in after:
                    assert ws.receive_json() == expected
        url = "/runs/r/certificate"
        cert = api.get(url).json()
        assert cert["run_state"] == state and cert["reconciliation"] == report
        seal = cert.pop("certificate_sha256")
        cert.pop("generated_at_utc")
        canonical = json.dumps(cert, sort_keys=True, separators=(",", ":"))
        assert seal == hashlib.sha256(canonical.encode()).hexdigest()
        html = api.get(url + "?format=html").text
        pdf = pdf_text(api.get(url + "?format=pdf").content)
        assert seal in html and seal[:28] in pdf
        for doc in (html, pdf):
            assert label in doc and ("100% Match" in doc) == (label == "100% Match")
        build.assert_not_called()
    verdicts = [e for e in events if e["event_type"] in {
        "PARITY_VERIFIED", "RUN_FAILED", "RUN_COMPLETED",
    }]
    if report is None:
        assert not verdicts and cert["undo_started"]
        assert cert["wal_compensated_total"] == (4 if state == "ROLLED_BACK" else 0)
        assert ("rollback_error" in summary) == (state != "ROLLED_BACK")
        assert any(e["event_type"] == "ROLLBACK_COMPLETED" for e in events) == (
            state == "ROLLED_BACK"
        )
        return
    parity, end = verdicts
    assert cursor < parity["seq_no"] < end["seq_no"]
    assert parity["event_type"] == "PARITY_VERIFIED"
    assert end["event_type"] == "RUN_" + state
    assert end["payload"]["report_revision"] == report["report_revision"]
    for key in ("report_revision", "execution_status", "verification_status", "passed"):
        assert parity["payload"][key] == report[key]
    assert parity["payload"]["financial_checks"] == {
        e["source_entity"]: e["financial_checks"] for e in report["entities"]
        if e.get("financial_checks")
    }
    assert parity["payload"].get("check_issues", {}) == {
        e["source_entity"]: e["check_issues"] for e in report["entities"]
        if e.get("check_issues")
    }
    return report, parity["seq_no"]


def saved_report(db):
    return tuple(db.execute(
        "SELECT passed,report_json,created_at_utc,report_digest FROM reconciliation_reports"
    ).fetchone())


def assert_history(db, reports, events):
    assert raw_events(db)[:len(events)] == events
    history = db.execute(
        "SELECT passed,report_json,created_at_utc,report_digest FROM reconciliation_history "
        "ORDER BY id"
    )
    assert [tuple(row) for row in history] + [saved_report(db)] == reports
    snapshots = db.execute("SELECT report_json,created_at_utc FROM financial_snapshots ORDER BY id")
    assert [tuple(row) for row in snapshots] == [row[1:3] for row in reports]


def recover(path, mgr, api, mixed):
    with closing(writer(path)) as target:
        register(mgr, "dst", target)
        with patch.object(mgr, "build_connector", side_effect=AssertionError) as build:
            assert_session_boundary(api)
            pre = api.get("/runs/r/rollback/preflight").json()
            assert pre["applied_wal_count"] == 4
            assert bool(pre["rollback_error"]) == mixed
            assert api.get("/runs/r").json()["reconciliation"]["passed"]
            build.assert_not_called()
        assert not target.undo and not target.attempted
        response = api.post("/runs/r/rollback", json={}).json()
        assert response["compensated_count"] == (0 if mixed else 4)
        if mixed:
            assert pre["rollback_error"]["code"] == "ROLLBACK_BLOCKED"
            assert response["error_message"] and response["state"] != "ROLLED_BACK"
            assert not target.undo and not target.attempted
        else:
            assert response["state"] == "ROLLED_BACK"
            assert target.attempted == ["DELETE", "DELETE"]
            assert target.undo[0] == ("delete", ["link"])
            assert sorted(target.undo[1][1]) == ["b", "new", "w"]


@pytest.mark.parametrize("first", ["a", "new"], ids=["mixed", "created"])
def test_approved_transfer_recheck_and_undo(root, first):  # noqa: F811
    mixed = first == "a"
    spec = accounts(root, first)
    request = dict(
        run_id="r", source_conn_id="src", target_conn_id="dst", mapping=spec.model_dump(),
    )
    with (
        closing(SQLConnector(f"sqlite:///{root / 'src.db'}")) as src,
        closing(writer(root)) as dst,
        operator(root) as (mgr, api),
    ):
        register(mgr, "src", src)
        register(mgr, "dst", dst)
        result = api.post("/runs", json=request).json()
        for gate in ("schema_approval", "hygiene_approval", "execution_approval"):
            assert result["state"] == "AWAITING_" + gate.upper()
            artifact = api.get("/runs/r/gates/" + gate).json()
            assert api.post("/runs/r/approve", json=dict(
                gate=gate, approver="operator", expected_artifact_hash=artifact["artifact_hash"],
            )).status_code == 200
            assert not dst.attempted
            result = api.post("/runs/r/resume", json={}).json()
        assert dst.calls == ["upsert", "upsert", "insert"]
        assert sorted(dst.attempted) == ["INSERT"] * 3 + ["UPDATE" if mixed else "INSERT"]
        physical(root, first)
        entries = mgr.state.get_applied_wal_reverse("r")
        assert {(e.owner, e.source_id, e.target_id, e.action.value) for e in entries} == {
            ("East", "1", first, "UPDATED" if mixed else "CREATED"),
            ("East", "2", "b", "CREATED"), ("West", "1", "w", "CREATED"),
            ("Links", "link", "link", "CREATED"),
        }
        report, cursor = views(mgr, api, "COMPLETED", "100% Match")
        assert report == result["reconciliation"]
        assert report["execution_status"] == "COMPLETE"
        assert report["verification_status"] == "VERIFIED" and report["passed"]
        before = audit(mgr.state.conn)
        assert len(before["hitl_decisions"]) == 3
        events = raw_events(mgr.state.conn)
        reports = [saved_report(mgr.state.conn)]

    change(root, f"UPDATE items SET amount='10.01' WHERE id='{first}';"
                 "UPDATE items SET amount='19.99' WHERE id='b'")
    observations = [
        (False, "FAILED", "Review Required"),
        (True, "FAILED", "Review Required"),
        (False, "VERIFIED", "100% Match"),
        (True, "UNAVAILABLE", "Verification Unavailable"),
        (False, "VERIFIED", "100% Match"),
    ]
    for visit, (hidden, verdict, label) in enumerate(observations):
        if visit == 2:
            change(root, f"UPDATE items SET amount='10.00' WHERE id='{first}';"
                         "UPDATE items SET amount='20.00' WHERE id='b'")
        with operator(root) as (mgr, api), closing(ReadOnly(root)) as dst:
            db = mgr.state.conn
            assert_history(db, reports, events)
            assert api.get("/runs/r").json()["reconciliation"] == report
            register(mgr, "dst", dst)
            if hidden:
                dst.tables = ["items"]
            files = [root / "src.db", root / "dst.db"]
            stored = [p.read_bytes() for p in files]
            with (
                patch.object(mgr, "build_connector", wraps=mgr.build_connector) as build,
                patch(
                    "gtadx.engine.runner.get_run_stage_db_path", side_effect=AssertionError
                ) as stage,
            ):
                result = api.post("/runs", json=request).json()
                build.assert_called_once_with("dst")
                stage.assert_not_called()
            state = "FAILED" if verdict == "FAILED" else "COMPLETED"
            previous = report["report_revision"]
            report, cursor = views(mgr, api, state, label, cursor)
            assert report["report_revision"] != previous
            assert report == result["reconciliation"]
            assert report["execution_status"] == "COMPLETE"
            assert report["verification_status"] == verdict
            assert report["passed"] == (verdict == "VERIFIED")
            east, west, link = report["entities"]
            check, = east["financial_checks"]
            bucket, = check["buckets"]
            assert bucket["expected_sum"] == "30.00" and bucket["currency"] == "USD"
            assert west["financial_checks"][0]["buckets"][0]["expected_sum"] == "7.25"
            assert link["orphaned_fk_count"] == 0
            if not visit:
                assert check["mismatch_count"] == 2 and bucket["observed_sum"] == "30.00"
                origin = report["report_revision"]
            if hidden:
                assert check["mismatch_count"] is bucket["observed_sum"] is None
                issue, = [i for i in east["check_issues"] if i["kind"] == "financial"]
                assert issue["observation"] == "UNAVAILABLE"
                assert issue.get("retained_from") == (origin if visit == 1 else None)
            assert (dst.discoveries, dst.probes, dst.scans, dst.mutations) == (1, 1, 2 - hidden, 0)
            assert [p.read_bytes() for p in files] == stored
            assert audit(db) == before
            reports.append(saved_report(db))
            assert_history(db, reports, events)
            events = raw_events(db)
            physical(root, first, drift=visit < 2)
            if visit == len(observations) - 1:
                recover(root, mgr, api, mixed)

    with operator(root) as (mgr, api):
        views(mgr, api, "COMPLETED" if mixed else "ROLLED_BACK",
              "Undo Requires Review" if mixed else "Transfer Undone", cursor)
        assert_history(mgr.state.conn, reports, events)
        physical(root, first, undone=not mixed)
