"""Exercise the remote commit / local publication boundary with independent databases."""

import asyncio
import multiprocessing
import os
import sqlite3
from contextlib import closing

import httpx
import pytest

from gtadx.api.manager import ControlPlaneManager
from gtadx.connectors.base import BatchRetryableError, WriteEvidence, WriteOperationResult
from gtadx.connectors.http_resilience import UpstreamNetworkError, request_with_transient_retry
from gtadx.connectors.sql import SQLConnector
from gtadx.engine.runner import MigrationRunner
from gtadx.engine.state import StateStore, WriteIntent
from gtadx.hitl.gates import RunState
from gtadx.schema.ir import EntityMapping, FieldMapping, MappingSpec

SPEC = MappingSpec(
    entities=[
        EntityMapping(
            source_entity="inputs",
            target_entity="items",
            field_mappings=[FieldMapping(source_field=c, target_field=c) for c in ("id", "label")],
        )
    ]
)


@pytest.fixture
def files(tmp_path, monkeypatch):
    monkeypatch.setenv("GTADX_TEMP_DIR", str(tmp_path / "stage"))
    with sqlite3.connect(tmp_path / "src.db") as db:
        db.execute("CREATE TABLE inputs(id TEXT PRIMARY KEY, label TEXT)")
        db.execute("INSERT INTO inputs VALUES ('1','A'),('2','B')")
    with sqlite3.connect(tmp_path / "dst.db") as db:
        db.execute("CREATE TABLE items(id TEXT PRIMARY KEY, label TEXT)")
        db.execute("CREATE TABLE calls(kind TEXT)")
    return tmp_path


class Target(SQLConnector):
    def __init__(self, root, fault):
        self.path = root / "dst.db"
        super().__init__(f"sqlite:///{self.path}")
        self.fault = fault

    async def discover_schema(self):
        catalog = await super().discover_schema()
        if self.fault == "upsert":
            catalog.entities["items"].supports_upsert = True
            catalog.entities["items"].external_id_field = "id"
        return catalog

    async def upsert_batch(self, entity, batch, **kwargs):
        return await self.write_batch(entity, batch, mode="upsert")

    async def write_batch(self, entity, batch, *, mode, **kwargs):
        assert intents(self.path.parent) == {"1": "DISPATCHING", "2": "DISPATCHING"}
        with sqlite3.connect(self.path) as db:
            db.execute("INSERT INTO calls VALUES (?)", (mode,))
        if self.fault == "reject":
            return [
                WriteOperationResult(
                    source_id=s, status="REJECTED", status_code=422,
                    evidence=WriteEvidence.NOT_APPLIED,
                )
                for s in batch.column("__source_id").to_pylist()
            ]
        results = await super().write_batch(entity, batch, mode="insert")
        if self.fault == "exit":
            os._exit(71)
        if self.fault in ("timeout", "upsert"):
            raise TimeoutError("lost response")
        if self.fault == "cancel":
            raise asyncio.CancelledError
        if self.fault == "type":
            raise TypeError("internal idempotency_key error")
        if self.fault == "gateway":
            raise BatchRetryableError("gateway timeout", status_code=504, retry_after="0")
        if self.fault == "timeout_status":
            return [
                WriteOperationResult(source_id=r.source_id, status="REJECTED", status_code=504)
                for r in results
            ]
        if self.fault == "partial":
            return [r for r in results if r.source_id == "1"]
        return results

    async def compensate_batch(self, entity, **kwargs):
        with sqlite3.connect(self.path) as db:
            db.execute("INSERT INTO calls VALUES ('undo')")
        return await super().compensate_batch(entity, **kwargs)


async def transfer(root, store, fault):
    return await MigrationRunner(store).run(
        source=SQLConnector(f"sqlite:///{root / 'src.db'}"),
        target=Target(root, fault),
        mapping=SPEC,
        run_id="r",
        auto_approve=True,
    )


def crash(root):
    asyncio.run(transfer(root, StateStore(root / "state.db"), "exit"))


def destination(root):
    with closing(sqlite3.connect(root / "dst.db")) as db:
        return (
            [r[0] for r in db.execute("SELECT kind FROM calls")],
            dict(db.execute("SELECT * FROM items")),
        )


def intents(root):
    with closing(sqlite3.connect(root / "state.db")) as db:
        return dict(db.execute("SELECT source_id, status FROM write_intents WHERE run_id='r'"))


@pytest.mark.parametrize(
    "fault",
    [
        "timeout",
        "upsert",
        "cancel",
        "exit",
        "settlement",
        "partial",
        "type",
        "gateway",
        "timeout_status",
    ],
)
async def test_remote_commit_requires_review_across_restart(files, fault):
    path = files / "state.db"
    if fault == "exit":
        child = multiprocessing.get_context("spawn").Process(target=crash, args=(files,))
        child.start()
        child.join(60)
        if child.is_alive():
            child.kill()
            child.join()
        assert child.exitcode == 71
    else:
        with closing(StateStore(path)) as store:
            if fault == "settlement":
                store.conn.execute("""CREATE TRIGGER fail_publish BEFORE INSERT ON record_states
                    WHEN NEW.status='SUCCEEDED' AND NEW.source_id='2'
                    BEGIN SELECT RAISE(ABORT, 'failed publication'); END""")
            if fault in ("partial", "gateway", "timeout_status"):
                await transfer(files, store, fault)
            else:
                error = {
                    "cancel": asyncio.CancelledError,
                    "settlement": sqlite3.IntegrityError,
                    "type": TypeError,
                }.get(fault, TimeoutError)
                with pytest.raises(error):
                    await transfer(files, store, fault)

    expected = (["upsert" if fault == "upsert" else "insert"], {"1": "A", "2": "B"})
    assert destination(files) == expected
    manager = ControlPlaneManager(state_db_path=path)
    with closing(manager.state) as store:
        pre = manager.get_rollback_preflight("r")
        assert pre["rollback_error"] and pre["rollback_error"]["code"] == "ROLLBACK_BLOCKED"
        if fault == "partial":
            assert intents(files) == {"1": "SUCCEEDED", "2": "UNCERTAIN"}
            assert store.lookup_target_ids_map("r", "inputs") == {"1": "1"}
            assert store.unresolved_writes("r") == {("items", "2")}
        else:
            assert store.unresolved_writes("r") == {("items", "1"), ("items", "2")}
            assert store.lookup_target_ids_map("r", "inputs") == {}
            if fault in ("gateway", "timeout_status"):
                assert intents(files) == {"1": "UNCERTAIN", "2": "UNCERTAIN"}
            else:
                assert intents(files) == {"1": "DISPATCHING", "2": "DISPATCHING"}
                assert pre["applied_wal_count"] == 0
                assert not store.list_record_states("r")
        blocked = await manager.start_rollback_background("r", confirm_sequence_gaps=True)
        assert blocked["status"] == "ROLLBACK_BLOCKED"
        assert (await manager.rollback_run("r")).error_message
        rb = await MigrationRunner(store).rollback(
            run_id="r", target=Target(files, None), mapping=SPEC, confirm_sequence_gaps=True
        )
        assert rb.error_message and rb.state != RunState.ROLLED_BACK
        resumed = await transfer(files, store, None)
        assert resumed.error_message and resumed.state == RunState.QUARANTINE_REVIEW
    assert destination(files) == expected


async def test_failed_intent_never_dispatches(files):
    with closing(StateStore(files / "state.db")) as store:

        def deny_intent(action, table, *args):
            if action == sqlite3.SQLITE_INSERT and table == "write_intents":
                return sqlite3.SQLITE_DENY
            return sqlite3.SQLITE_OK

        store.conn.set_authorizer(deny_intent)
        with pytest.raises(sqlite3.DatabaseError):
            await transfer(files, store, None)
        assert destination(files) == ([], {})
        assert not store.unresolved_writes("r")
        assert not store.get_applied_wal_reverse("r")


async def test_rejection_and_empty_undo(files):
    with closing(StateStore(files / "state.db")) as store:
        await transfer(files, store, "reject")
        assert intents(files) == {"1": "REJECTED", "2": "REJECTED"}
        assert not store.unresolved_writes("r")
        assert not store.get_applied_wal_reverse("r")
        rb = await MigrationRunner(store).rollback(
            run_id="r", target=Target(files, None), mapping=SPEC, confirm_sequence_gaps=True
        )
        assert rb.state == RunState.ROLLED_BACK and not rb.error_message
        assert destination(files) == (["insert"], {})


async def test_lost_http_response_does_not_reissue_post():
    calls = []

    def disconnect(request):
        calls.append(request.method)
        raise httpx.RemoteProtocolError("response lost")

    async with httpx.AsyncClient(transport=httpx.MockTransport(disconnect)) as client:
        with pytest.raises(UpstreamNetworkError):
            await request_with_transient_retry(
                client,
                "POST",
                "https://example.com/items",
                headers={"Idempotency-Key": "logical-write"},
                backoff_delays=(0, 0),
            )
    assert calls == ["POST"]


def test_atomic_eligibility_and_stable_identity_across_regrouping(files):
    ids = tuple(map(str, range(2000)))
    with closing(StateStore(files / "state.db")) as store:
        intent = WriteIntent("r", "inputs", "items", "migration", ids)
        store.begin_write(intent)
        with pytest.raises(RuntimeError):
            store.begin_write(WriteIntent(*intent.scope, ("new", "1999")))
        assert len(intents(files)) == 2000 and "new" not in intents(files)
        store.reject_write(intent)
        store.begin_write(WriteIntent(*intent.scope, ("1999", "0")))
        assert store.unresolved_writes("r") == {("items", "0"), ("items", "1999")}
        assert not store.get_applied_wal_reverse("r")
