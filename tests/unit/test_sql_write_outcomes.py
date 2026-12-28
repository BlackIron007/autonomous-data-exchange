"""Verify SQLAlchemy batch outcomes against committed SQLite rows and the reopened ledger."""

import sqlite3
from contextlib import closing

import pyarrow as pa
import pytest
import sqlalchemy as sa

from gtadx.connectors.base import WriteEvidence
from gtadx.connectors.sql import SQLConnector
from gtadx.engine.runner import MigrationRunner
from gtadx.engine.state import StateStore, WriteIntent
from gtadx.hitl.gates import RunState
from gtadx.schema.ir import EntityMapping, FieldMapping, MappingSpec


async def test_rollback_then_new_native_transaction(tmp_path):
    path = tmp_path / "db"
    with sqlite3.connect(path) as db:
        db.execute(
            "CREATE TABLE items(id INTEGER PRIMARY KEY, label TEXT UNIQUE ON CONFLICT ROLLBACK)"
        )
        db.execute("INSERT INTO items VALUES (900,'taken')")
    target = SQLConnector(f"sqlite:///{path}")
    results = await target.write_batch(
        "items", pa.table({"__source_id": ["a", "b", "c"], "label": ["A", "taken", "C"]}),
        mode="insert",
    )
    with sqlite3.connect(path) as db:
        assert dict(db.execute("SELECT * FROM items")) == {900: "taken", 901: "C"}
    assert [(r.status, r.target_id, r.effect) for r in results] == [
        ("REJECTED", None, "UNKNOWN"), ("REJECTED", None, "UNKNOWN"),
        ("SUCCEEDED", "901", "CREATED"),
    ]
    assert all(r.evidence == WriteEvidence.NOT_APPLIED for r in results[:2])


@pytest.mark.parametrize("fault", [
    "abort", "rollback", "trigger_rollback", "fail", "commit", "lost_commit", "lost_transaction",
])
async def test_parent_transaction_outcome(tmp_path, monkeypatch, fault):
    monkeypatch.setenv("GTADX_TEMP_DIR", str(tmp_path / "stage"))
    src, dst, log = (tmp_path / name for name in ("src", "dst", "log"))
    conflict = "ROLLBACK" if fault == "rollback" else "ABORT"
    duplicate = fault in ("abort", "rollback")
    seed = {"900": "B" if duplicate else "seed"}
    for path in (src, dst):
        with sqlite3.connect(path) as db:
            db.execute(
                "CREATE TABLE parents(id TEXT PRIMARY KEY, "
                f"label TEXT UNIQUE ON CONFLICT {conflict})"
            )
            db.execute("CREATE TABLE children(id TEXT PRIMARY KEY,ref TEXT REFERENCES parents(id))")
            if path == src:
                db.execute("INSERT INTO parents VALUES ('1','A'), ('2','B')")
                db.execute("INSERT INTO children VALUES ('c1','1'), ('c2','2')")
                continue
            db.executemany("INSERT INTO parents VALUES (?,?)", seed.items())
            if fault in ("trigger_rollback", "fail"):
                action = "ROLLBACK" if fault == "trigger_rollback" else "FAIL"
                db.execute(f"""CREATE TRIGGER reject AFTER INSERT ON parents WHEN NEW.label='B'
                               BEGIN SELECT RAISE({action}, 'receipt failed'); END""")
            if fault == "commit":
                db.execute("""CREATE TABLE audit(ref TEXT REFERENCES parents(id)
                               DEFERRABLE INITIALLY DEFERRED)""")
                db.execute("""CREATE TRIGGER audit_parent AFTER INSERT ON parents
                               BEGIN INSERT INTO audit VALUES ('missing'); END""")

    writes = []

    class Destination(SQLConnector):
        async def write_batch(self, entity, batch, *, mode, **kwargs):
            writes.append(entity)
            return await super().write_batch(entity, batch.sort_by("__source_id"), mode=mode)

    target = Destination(f"sqlite:///{dst}")
    if fault == "commit":
        @sa.event.listens_for(target._engine, "connect")
        def enable_constraints(connection, record):
            connection.execute("PRAGMA foreign_keys=ON")
    if fault == "lost_commit":
        commit = target._engine.dialect.do_commit

        def lose_ack(connection):
            commit(connection)
            raise RuntimeError("commit acknowledgement lost")

        monkeypatch.setattr(target._engine.dialect, "do_commit", lose_ack)
    if fault == "lost_transaction":
        @sa.event.listens_for(target._engine, "after_cursor_execute")
        def interrupt(connection, cursor, statement, parameters, context, executemany):
            if statement.startswith("INSERT") and "B" in parameters:
                connection.connection.driver_connection.rollback()
                raise RuntimeError("transaction interrupted")

    mapping = MappingSpec(entities=[
        EntityMapping(
            source_entity=name, target_entity=name,
            field_mappings=[FieldMapping(source_field=c, target_field=c) for c in ("id", field)],
        )
        for name, field in (("parents", "label"), ("children", "ref"))
    ])
    args = dict(run_id="r", target=target, mapping=mapping)
    source = SQLConnector(f"sqlite:///{src}")
    submitted = {}
    with closing(StateStore(log)) as store:
        begin = store.begin_write

        def capture(intent):
            if intent.target_entity == "parents":
                submitted.update(intent.migration_digests)
            begin(intent)

        monkeypatch.setattr(store, "begin_write", capture)
        run = MigrationRunner(store).run(source=source, auto_approve=True, **args)
        if fault == "commit":
            with pytest.raises(sa.exc.IntegrityError, match="FOREIGN KEY"):
                await run
        elif fault == "lost_commit":
            with pytest.raises(RuntimeError, match="acknowledgement lost"):
                await run
        elif fault == "lost_transaction":
            with pytest.raises(RuntimeError, match="transaction interrupted"):
                await run
        else:
            await run

    kept = fault in ("abort", "fail")
    expected = seed | ({"1": "A"} if kept else {}) | ({"2": "B"} if fault == "fail" else {})
    if fault == "lost_commit":
        expected.update({"1": "A", "2": "B"})
    with sqlite3.connect(dst) as db:
        assert dict(db.execute("SELECT * FROM parents")) == expected
        children = dict(db.execute("SELECT * FROM children"))
    with closing(StateStore(log)) as store:
        intents = dict(store.conn.execute(
            "SELECT source_id, status FROM write_intents WHERE target_entity='parents'"
        ))
        assert intents == {
            "abort": {"1": "SUCCEEDED", "2": "REJECTED"},
            "rollback": {"1": "REJECTED", "2": "REJECTED"},
            "trigger_rollback": {"1": "REJECTED", "2": "REJECTED"},
            "fail": {"1": "SUCCEEDED", "2": "UNCERTAIN"},
            "commit": {"1": "DISPATCHING", "2": "DISPATCHING"},
            "lost_commit": {"1": "DISPATCHING", "2": "DISPATCHING"},
            "lost_transaction": {"1": "DISPATCHING", "2": "DISPATCHING"},
        }[fault]
        assert store.lookup_target_ids_map("r", "parents") == ({"1": "1"} if kept else {})
        assert children == ({"c1": "1"} if kept else {})
        assert writes == ["parents"] + (["children"] if kept else [])
        actions = {
            entry.source_id: entry.action for entry in store.get_applied_wal_reverse("r")
            if entry.target_entity == "parents"
        }
        assert actions == ({"1": "CREATED"} if kept else {}) | (
            {"2": "UNRESOLVED"} if fault == "fail" else {}
        )
        unresolved = {("parents", sid) for sid, status in intents.items()
                      if status in ("UNCERTAIN", "DISPATCHING")}
        assert store.unresolved_writes("r") == unresolved
        runner = MigrationRunner(store)
        if unresolved:
            assert (await runner.run(source=source, auto_approve=True, **args)).error_message
        undo = await runner.rollback(**args, confirm_sequence_gaps=True)
        assert (undo.state == RunState.ROLLED_BACK) == (not unresolved)
        with sqlite3.connect(dst) as db:
            assert dict(db.execute("SELECT * FROM parents")) == (expected if unresolved else seed)
            assert dict(db.execute("SELECT * FROM children")) == (children if unresolved else {})
        for sid, status in intents.items():
            scope = ("r", "parents", "parents", "migration", (sid,))
            for missing_or_changed in (None, {sid: "changed"}):
                with pytest.raises(RuntimeError, match="prevents dispatch"):
                    store.begin_write(WriteIntent(*scope, migration_digests=missing_or_changed))
            intent = WriteIntent(*scope, migration_digests={sid: submitted[sid]})
            if status == "REJECTED":
                store.begin_write(intent)
            else:
                with pytest.raises(RuntimeError, match="prevents dispatch"):
                    store.begin_write(intent)
