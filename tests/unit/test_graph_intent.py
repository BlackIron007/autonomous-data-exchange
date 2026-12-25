"""Exercise atomic graph boundaries against independent SQLite files."""

import asyncio
import multiprocessing
import os
import sqlite3
from contextlib import closing

import pytest

from gtadx.connectors.base import (
    BatchAtomicFailureError,
    WriteEffect,
    WriteEvidence,
    WriteOperationResult,
)
from gtadx.connectors.sql import SQLConnector
from gtadx.engine.runner import MigrationRunner
from gtadx.engine.state import StateStore, WriteBatch, WriteGroup, WriteIntent
from gtadx.hitl.gates import GateName, RunState
from gtadx.schema.ir import EntityMapping, FieldMapping, MappingSpec

SPEC = MappingSpec(
    entities=[
        EntityMapping(
            source_entity=e,
            target_entity=e,
            field_mappings=[FieldMapping(source_field=c, target_field=c) for c in ("id", "ref")],
        )
        for e in ("A", "B", "Child")
    ]
)


@pytest.fixture
def files(tmp_path, monkeypatch):
    monkeypatch.setenv("GTADX_TEMP_DIR", str(tmp_path / "stage"))
    for name in ("source", "destination"):
        with sqlite3.connect(tmp_path / f"{name}.db") as db:
            for entity, parent in (("A", "B"), ("B", "A"), ("Child", "A")):
                db.execute(
                    f"CREATE TABLE {entity}(id TEXT PRIMARY KEY, "
                    f"ref TEXT NOT NULL REFERENCES {parent}(id))"
                )
                if name == "source":
                    db.execute(f"INSERT INTO {entity} VALUES ('1','1')")
    return tmp_path


class Graph(SQLConnector):
    supports_atomic_graph = True

    def __init__(self, root, fault=None):
        super().__init__(f"sqlite:///{root / 'destination.db'}")
        self.root = root
        self.fault = fault
        self.calls = []

    async def write_atomic_graph_cluster(self, entities, batches, **kwargs):
        self.calls.append("graph")
        assert set(entities) == {"A", "B"}
        with sqlite3.connect(self.root / "state.db", timeout=0) as observer:
            observer.execute("BEGIN IMMEDIATE")
            assert dict(observer.execute("SELECT target_entity,status FROM write_intents")) == {
                "A": "DISPATCHING",
                "B": "DISPATCHING",
            }
        if self.fault == "before":
            os._exit(71)
        if self.fault == "refusal":
            raise BatchAtomicFailureError("refused", evidence=WriteEvidence.NOT_APPLIED)
        results = {}
        with sqlite3.connect(self.root / "destination.db") as db:
            for entity in entities:
                (sid,) = batches[entity]["__source_id"].to_pylist()
                key = entity + str(db.execute(f"SELECT count(*)+1 FROM {entity}").fetchone()[0])
                if self.fault == "reject":
                    result = WriteOperationResult(
                        source_id=sid,
                        status="REJECTED",
                        evidence=WriteEvidence.NOT_APPLIED,
                        status_code=422,
                    )
                else:
                    db.execute(
                        f"INSERT INTO {entity} VALUES (?,?)", (key, "B1" if entity == "A" else "A1")
                    )
                    result = WriteOperationResult(
                        source_id=sid,
                        target_id=key,
                        status="SUCCEEDED",
                        effect=WriteEffect.CREATED,
                    )
                results[entity] = [result]
        if self.fault == "timeout":
            raise TimeoutError
        if self.fault == "after":
            os._exit(72)
        if self.fault == "cancel":
            raise asyncio.CancelledError
        if self.fault == "missing":
            del results["B"]
        if self.fault == "duplicate":
            results["A"] *= 2
        if self.fault == "unexpected":
            results["X"] = results["A"]
        if self.fault == "mixed":
            results["B"] = [
                WriteOperationResult(
                    source_id="1",
                    status="REJECTED",
                    evidence=WriteEvidence.NOT_APPLIED,
                )
            ]
        if self.fault == "contradiction":
            results["A"][0].evidence = WriteEvidence.NOT_APPLIED
        if self.fault == "keyless":
            results["B"][0].target_id = None
        if self.fault == "uncertain":
            results["B"][0].status = "UNCERTAIN"
        return results

    async def write_batch(
        self, entity, batch, *, mode, id_field="id", source_id_field="__source_id"
    ):
        self.calls.append(entity)
        return await super().write_batch(
            entity,
            batch,
            mode=mode,
            id_field=id_field,
            source_id_field=source_id_field,
        )

    def rows(self):
        with sqlite3.connect(self.root / "destination.db") as db:
            return [db.execute(f"SELECT * FROM {e}").fetchall() for e in ("A", "B", "Child")]


async def transfer(store, target):
    return await MigrationRunner(store).run(
        source=SQLConnector(f"sqlite:///{target.root / 'source.db'}"),
        target=target,
        mapping=SPEC,
        run_id="r",
        auto_approve=True,
    )


@pytest.mark.parametrize("fault", ["timeout", "cancel", "settlement"])
async def test_interrupted_graph(files, fault):
    path = files / "state.db"
    target = Graph(files, fault)
    with closing(StateStore(path)) as store:
        if fault == "settlement":
            store.conn.execute("""CREATE TRIGGER abort_publish BEFORE INSERT ON record_states
                WHEN NEW.status='SUCCEEDED' AND NEW.entity='B'
                BEGIN SELECT RAISE(ABORT, 'failed publication'); END""")
        with pytest.raises(
            {
                "timeout": TimeoutError,
                "cancel": asyncio.CancelledError,
                "settlement": sqlite3.IntegrityError,
            }[fault]
        ):
            await transfer(store, target)
    assert target.rows() == [[("A1", "B1")], [("B1", "A1")], []]
    with closing(StateStore(path)) as store:
        assert not store.list_record_states("r")
        assert not store.get_applied_wal_reverse("r")
        assert all(not store.lookup_target_ids_map("r", e) for e in ("A", "B"))
        rb = await MigrationRunner(store).rollback(run_id="r", target=target, mapping=SPEC)
        assert rb.state != RunState.ROLLED_BACK and rb.error_message
        assert store.dispatching_count("r") == 2
        assert store.unresolved_writes("r") == {("A", "1"), ("B", "1")}
        assert (await transfer(store, target)).error_message
    assert target.calls == ["graph"]


async def test_successful_resume(files):
    target = Graph(files)
    for _ in range(2):
        with closing(StateStore(files / "state.db")) as store:
            result = await transfer(store, target)
            assert result.succeeded_count == 3
            assert target.calls == ["graph", "Child"]
            assert target.rows() == [[("A1", "B1")], [("B1", "A1")], [("1", "A1")]]
            assert len(store.get_applied_wal_reverse("r")) == 3
    with closing(StateStore(files / "state.db")) as store:
        rb = await MigrationRunner(store).rollback(run_id="r", target=target, mapping=SPEC)
        assert rb.compensated_count == 3
        assert target.rows() == [[], [], []]


@pytest.mark.parametrize(
    "fault",
    [
        "missing",
        "duplicate",
        "unexpected",
        "mixed",
        "contradiction",
        "keyless",
        "uncertain",
    ],
)
async def test_unverified_graph_holds_every_member(files, fault):
    target = Graph(files, fault)
    path = files / "state.db"
    with closing(StateStore(path)) as store:
        await transfer(store, target)
    with closing(StateStore(path)) as store:
        assert store.unresolved_writes("r") == {("A", "1"), ("B", "1")}
        assert all(not store.lookup_target_ids_map("r", e) for e in ("A", "B"))
        assert len(store.get_applied_wal_reverse("r")) == 2
        assert store.rollback_preflight("r")[1]
        assert (await transfer(store, target)).error_message
    assert target.calls == ["graph"]
    assert target.rows() == [[("A1", "B1")], [("B1", "A1")], []]


def crash(root, fault):
    asyncio.run(transfer(StateStore(root / "state.db"), Graph(root, fault)))


@pytest.mark.parametrize("fault", ["before", "after"])
async def test_process_loss(files, fault):
    child = multiprocessing.get_context("spawn").Process(target=crash, args=(files, fault))
    child.start()
    child.join(60)
    if child.is_alive():
        child.kill()
        child.join()
    assert child.exitcode == (71 if fault == "before" else 72)
    target = Graph(files)
    with closing(StateStore(files / "state.db")) as store:
        assert store.dispatching_count("r") == 2
        assert store.rollback_preflight("r")[1]
        assert (await transfer(store, target)).error_message
    assert not target.calls
    assert target.rows() == (
        [[], [], []] if fault == "before" else [[("A1", "B1")], [("B1", "A1")], []]
    )


async def test_failed_registration(files):
    target = Graph(files)
    with closing(StateStore(files / "state.db")) as store:
        store.conn.execute("""CREATE TRIGGER abort_intent BEFORE INSERT ON write_intents
            WHEN NEW.target_entity='B' BEGIN SELECT RAISE(ABORT, 'failed registration'); END""")
        with pytest.raises(sqlite3.IntegrityError):
            await transfer(store, target)
        assert not store.dispatching_count("r")
    assert not target.calls


@pytest.mark.parametrize("fault", ["reject", "mixed"])
async def test_old_repair_cannot_split_group(files, fault):
    target = Graph(files, fault)
    with closing(StateStore(files / "state.db")) as store:
        await transfer(store, target)
    with closing(StateStore(files / "state.db")) as store:
        runner = MigrationRunner(store)
        runner.ledger.save_gate_artifact(
            run_id="r",
            gate=GateName.QUARANTINE_RESOLUTION,
            artifact_hash="old",
            artifact_payload={
                "run_id": "r",
                "proposals": [
                    {
                        "source_entity": "A",
                        "target_entity": "A",
                        "affected_source_ids": ["1"],
                        "error_signature": "old",
                        "target_field": "ref",
                        "repair_sql": 'UPPER("ref")',
                    }
                ],
            },
        )
        summary = await runner.self_healer.apply_repairs(
            run_id="r",
            target=target,
            mapping=SPEC,
            target_catalog=await target.discover_schema(),
            state_store=store,
            ledger=runner.ledger,
            auto_approve=True,
        )
        assert summary["repaired_succeeded"] == 0
        assert target.calls == ["graph"]
        if fault == "reject":
            assert store.rollback_preflight("r") == ([], None)
            assert not store.unresolved_writes("r")
            with pytest.raises(RuntimeError):
                store.begin_write(WriteIntent("r", "A", "A", "migration", ("1",)))
            target.fault = None
            await transfer(store, target)
            assert target.calls == ["graph", "graph", "Child"]


def group(ids=("1", "2"), value="original"):
    return WriteGroup(
        tuple(
            WriteBatch(
                WriteIntent("r", e, e, "migration", ids),
                {sid: {"__source_id": sid, "value": value} for sid in ids},
                {"1": ["1", "alias"]},
            )
            for e in ("A", "B")
        )
    )


@pytest.mark.parametrize(
    "changed",
    [
        group(("1",)),
        group(("3", "4")),
        group(("1", "2", "3")),
        group(value="different"),
    ],
)
def test_stable_membership_and_payload(files, changed):
    path = files / "state.db"
    original = group()
    with closing(StateStore(path)) as store:
        assert store.begin_group(original)
        results = {
            e: [
                WriteOperationResult(
                    source_id=s,
                    target_id="t" + s,
                    status="SUCCEEDED",
                    effect=WriteEffect.CREATED,
                )
                for s in ("2", "1")
            ]
            for e in ("B", "A")
        }
        with pytest.raises(RuntimeError):
            store.settle_group(changed, results)
        assert store.dispatching_count("r") == 4
        assert not store.get_applied_wal_reverse("r")
        store.settle_group(original, results)
    with closing(StateStore(path)) as store:
        assert not store.begin_group(WriteGroup(tuple(reversed(group(("2", "1")).batches))))
        assert store.lookup_target_ids_map("r", "A") == {"1": "t1", "2": "t2", "alias": "t1"}
        with pytest.raises(RuntimeError):
            store.begin_group(changed)
    with closing(StateStore(path)) as store:
        assert store.rollback_preflight("r")[1]
        assert len(store.unresolved_writes("r")) == 4


async def test_verified_refusal_and_changed_plan(files):
    target = Graph(files, "refusal")
    with closing(StateStore(files / "state.db")) as store:
        await transfer(store, target)
        assert target.rows() == [[], [], []]
        assert store.rollback_preflight("r") == ([], None)
        assert [r[0] for r in store.conn.execute("SELECT status FROM write_intents")] == [
            "REJECTED",
            "REJECTED",
        ]
        with pytest.raises(RuntimeError):
            store.check_write_groups("r", {WriteGroup.identity(["A", "C"])})
    with closing(StateStore(files / "state.db")) as store:
        assert store.rollback_preflight("r")[1]
        assert (await transfer(store, target)).error_message
    assert target.calls == ["graph"]


def test_disputed_claim_withholds_aliases_and_siblings(files):
    with closing(StateStore(files / "state.db")) as store:
        original = group()
        assert store.begin_group(original)
        with pytest.raises(RuntimeError):
            store.reject_write(original.batches[0].intent)
        results = {
            e: [
                WriteOperationResult(
                    source_id=s,
                    target_id=s if e == "A" else "same",
                    status="SUCCEEDED",
                    effect=WriteEffect.CREATED,
                )
                for s in ("1", "2")
            ]
            for e in ("A", "B")
        }
        store.settle_group(original, results)
        assert len(store.unresolved_writes("r")) == 4
        assert all(not store.lookup_target_ids_map("r", e) for e in ("A", "B"))
        assert store.rollback_preflight("r")[1]


def test_additive_upgrade_preserves_existing_intents(files):
    path = files / "state.db"
    with sqlite3.connect(path) as db:
        db.execute("""CREATE TABLE write_intents (
            run_id TEXT, source_entity TEXT, target_entity TEXT, operation TEXT, source_id TEXT,
            status TEXT, PRIMARY KEY (run_id, source_entity, target_entity, operation, source_id)
        ) WITHOUT ROWID""")
        db.execute("INSERT INTO write_intents VALUES ('s','A','A','migration','1','DISPATCHING')")
    with closing(StateStore(path)) as store:
        assert store.unresolved_writes("s") == {("A", "1")}
        assert store.begin_group(group())
