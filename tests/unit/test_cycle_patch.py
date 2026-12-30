"""Real two-pass migrations against independent, FK-enforcing destinations."""

import asyncio
import json
import multiprocessing
import os
import sqlite3
from contextlib import closing

import httpx
import pyarrow as pa
import pytest
import sqlalchemy as sa
from http_destination import serve_catalog

from gtadx.api.manager import ControlPlaneManager, RunConflictError
from gtadx.connectors.base import WriteEffect, WriteEvidence, WriteOperationResult
from gtadx.connectors.http_resilience import HTTPWritePolicy
from gtadx.connectors.odata import ODataConnector
from gtadx.connectors.openapi import OpenAPIConnector
from gtadx.connectors.sql import SQLConnector
from gtadx.connectors.yaml_spec import YAMLConnectorSpec, YAMLSpecConnector
from gtadx.engine import runner
from gtadx.engine.runner import MigrationRunner
from gtadx.engine.state import StateStore, WALAction
from gtadx.hitl.gates import RunState
from gtadx.schema.ir import EntityMapping, FieldMapping, FieldType, MappingSpec


class Destination(SQLConnector):
    def __init__(self, root, fault=None):
        self.root = root
        super().__init__(f"sqlite:///{root / 'dest.db'}")
        sa.event.listen(self._engine, "connect", self.enable_fk)
        self.calls = []
        self.fault = fault

    @staticmethod
    def enable_fk(db, _):
        db.execute("PRAGMA foreign_keys=ON")

    async def write_batch(self, entity, batch, *, mode, id_field, source_id_field):
        if mode == "patch":
            self.calls.append(batch.to_pylist())
            with sqlite3.connect(self.root / "state.db", timeout=0) as observer:
                observer.execute("BEGIN IMMEDIATE")
                pending = dict(
                    observer.execute(
                        "SELECT source_id,status FROM write_intents WHERE operation='cycle_patch'"
                    )
                )
                assert all(pending[s] == "DISPATCHING" for s in batch[source_id_field].to_pylist())
            if self.fault == "before":
                os._exit(71)
            if self.fault == "reject":
                return [
                    WriteOperationResult(
                        source_id=sid,
                        status="REJECTED",
                        evidence=WriteEvidence.NOT_APPLIED,
                    )
                    for sid in batch[source_id_field].to_pylist()
                ]
            if self.fault == "mixed":
                key = batch[source_id_field][1].as_py()
                rejected = WriteOperationResult(
                    source_id=key,
                    status="REJECTED",
                    evidence=WriteEvidence.NOT_APPLIED,
                )
                batch = batch.slice(0, 1)
        results = await super().write_batch(
            entity,
            batch,
            mode=mode,
            id_field=id_field,
            source_id_field=source_id_field,
        )
        if mode == "patch":
            if self.fault == "retry_conflict":
                results[0].status = "REJECTED"
                results[0].evidence = WriteEvidence.NOT_APPLIED
                results[0].retryable = True
            if self.fault == "after":
                os._exit(72)
            if self.fault == "mixed":
                return [rejected, *results]
            if self.fault == "keyless":
                results[0].target_id = None
            if self.fault == "cancel":
                raise asyncio.CancelledError
            if self.fault == "source":
                results[0].source_id = "unsubmitted"
            if self.fault == "conflict":
                results[0].evidence = WriteEvidence.NOT_APPLIED
            if self.fault == "duplicate":
                results *= 2
            if self.fault == "lost":
                raise TimeoutError
            if self.fault == "wrong":
                results[0].target_id = "other"
            if self.fault == "unknown":
                results[0].effect = WriteEffect.UNKNOWN
        return results

    def joins(self):
        with sqlite3.connect(self.root / "dest.db") as db:
            return db.execute(
                "SELECT a.id,b.id,c.id FROM A a LEFT JOIN A b ON b.id=a.x "
                "LEFT JOIN A c ON c.id=a.y ORDER BY a.id"
            ).fetchall()


def setup(root, rows, receiver="TEXT", fault=None):
    for file in ("source", "dest"):
        with sqlite3.connect(root / f"{file}.db") as db:
            kind = "TEXT" if file == "source" else receiver
            db.execute(
                f"CREATE TABLE A(id TEXT PRIMARY KEY,x {kind} REFERENCES A(id),"
                "y TEXT REFERENCES A(id))"
            )
            if file == "source":
                db.executemany("INSERT INTO A VALUES (?,?,?)", rows)
    return Destination(root, fault)


@pytest.fixture(autouse=True)
def stage(tmp_path, monkeypatch):
    monkeypatch.setenv("GTADX_TEMP_DIR", str(tmp_path / "stage"))


async def run(store, dest, mapping=None):
    return await MigrationRunner(store).run(
        source=SQLConnector(f"sqlite:///{dest.root / 'source.db'}"),
        target=dest,
        mapping=mapping
        or MappingSpec(
            entities=[
                EntityMapping(
                    source_entity="A",
                    target_entity="A",
                    field_mappings=[
                        FieldMapping(source_field=k, target_field=k) for k in ("id", "x", "y")
                    ],
                )
            ]
        ),
        run_id="r",
        auto_approve=True,
    )


def statuses(store):
    return dict(
        store.conn.execute(
            "SELECT source_id,status FROM write_intents WHERE operation='cycle_patch'"
        )
    )


@pytest.mark.parametrize("protocol", ["openapi", "yaml"])
@pytest.mark.parametrize("code,body,status", [
    (200, '{"id":"A2","id":"A1"}', "UNCERTAIN"),
    (200, '{"x":"7","x":"007"}', "UNCERTAIN"),
    (200, '{"error":"failed","error":null}', "UNCERTAIN"),
    (409, '{"created":true,"created":false}', "UNCERTAIN"),
    (429, '{"success":true,"success":false}', "UNCERTAIN"),
    (401, '{"error":"failed","error":null}', "UNCERTAIN"),
    (200, '{"meta":{"key":"A2","key":"A1"}}', "UNCERTAIN"),
    (200, '{"meta":{"made":true,"made":false}}', "UNCERTAIN"),
    (503, '{"success":true,"success":false}', "UNCERTAIN"),
    (204, '', "SUCCEEDED"),
    (200, '{"id":"A1","x":"007","meta":{"key":"A1","made":false}}', "SUCCEEDED"),
    (409, '{"created":false}', "REJECTED"),
    (429, '{"success":false}', "SUCCEEDED"),
])
async def test_http_patch_evidence(tmp_path, monkeypatch, protocol, code, body, status):
    dest = setup(tmp_path, [("A1", "007", None), ("007", None, None)])
    calls = []

    def reply(req):
        calls.append((req.method, req.url.path, json.loads(req.content)))
        if code == 429 and len(calls) > 1:
            return httpx.Response(204)
        return httpx.Response(code, content=body, headers={"Retry-After": "0"})

    transport = httpx.MockTransport(reply)
    if protocol == "openapi":
        wire = OpenAPIConnector(
            "https://example.com", allow_private_network=True, inner_transport=transport,
            write_policies={("A", "patch"): HTTPWritePolicy(
                non_application_statuses={409, 429}, guaranteed_keyed_replay=True,
            )},
        )
        serve_catalog(wire, await dest.discover_schema())
        await wire.discover_schema()
    else:
        spec = YAMLConnectorSpec.from_yaml("""
system_name: test
base_url: https://example.com
allow_private_network: true
supports_idempotency_key: true
entities:
  A:
    fields: [{name: id, field_type: string}, {name: x, field_type: string}]
    patch:
      method: PATCH
      path: "/A/{id}"
      id_jmespath: meta.key
      created_jmespath: meta.made
      write_policy: {non_application_statuses: [409, 429], guaranteed_keyed_replay: true}
""")
        wire = YAMLSpecConnector(spec, inner_transport=transport)
    execute = runner.execute_patches

    async def patch(**kwargs):
        kwargs["target"] = wire
        return await execute(**kwargs)

    monkeypatch.setattr(runner, "execute_patches", patch)
    attempts = []
    try:
        for _ in range(2):
            with closing(StateStore(tmp_path / "state.db")) as store:
                await run(store, dest)
                attempts.append((
                    len(calls), statuses(store), store.list_patched_cycle_fk_map("r", "A"),
                    bool(store.rollback_preflight("r")[1]),
                ))
    finally:
        await wire.aclose()
    wal = {"A1": {"x": "007"}} if status == "SUCCEEDED" else {}
    counts = (2, 2) if code == 429 and wal else (1, 2) if status == "REJECTED" else (1, 1)
    assert attempts == [(n, {"A1": status}, wal, status == "UNCERTAIN") for n in counts]
    assert calls == [("PATCH", "/A/A1", {"x": "007"})] * len(calls)


@pytest.mark.parametrize("fault", [
    "field", "value", "type", "duplicate", "extra", "selector", "source", "entity",
    "missing", "orphan", "malformed", "duplicate_key", "unbound", "repair", "valid",
])
async def test_patch_correspondence(tmp_path, fault):
    dest = setup(tmp_path, [("A1", "007", None), ("007", None, None)])
    path = tmp_path / "state.db"
    with closing(StateStore(path)) as store:
        assert (await run(store, dest)).state == RunState.COMPLETED
        if fault in {"duplicate", "extra", "repair"}:
            store.append_wal(
                run_id="r", action=WALAction.PATCH_CYCLE_FK, source_id="A1",
                target_entity="A", target_id="A1",
                patch_fields={"y": "007"} if fault == "repair" else {
                    "x": "007" if fault == "duplicate" else "7"
                },
                repair_patch=fault == "repair",
            )
        elif fault == "unbound":
            store.conn.execute("UPDATE write_intents SET patch_binding=NULL")
            store.conn.execute("UPDATE wal_entries SET patch_origin=NULL")
        elif fault == "missing":
            store.conn.execute("DELETE FROM wal_entries WHERE action='PATCH_CYCLE_FK'")
        elif fault == "orphan":
            store.conn.execute("DELETE FROM write_intents WHERE operation='cycle_patch'")
        elif fault != "valid":
            column, value = {
                "field": ("patch_fields_json", '{"y":"007"}'),
                "value": ("patch_fields_json", '{"x":"7"}'),
                "type": ("patch_fields_json", '{"x":7}'),
                "duplicate_key": ("patch_fields_json", '{"x":"7","x":"007"}'),
                "malformed": ("patch_fields_json", '{'),
                "selector": ("target_id", "007"),
                "source": ("source_id", "007"),
                "entity": ("target_entity", "Other"),
            }[fault]
            store.conn.execute(
                f"UPDATE wal_entries SET {column}=? WHERE action='PATCH_CYCLE_FK'", (value,)
            )
        store.conn.commit()
    with closing(StateStore(path)) as store:
        blocked = bool(store.rollback_preflight("r")[1])
        mapping = MappingSpec(entities=[
            EntityMapping(source_entity="A", target_entity="A", field_mappings=[])
        ])
        if blocked:
            undo = await MigrationRunner(store).rollback(run_id="r", target=dest, mapping=mapping)
            assert undo.error_message and dest.joins()[-1] == ("A1", "007", None)
        result = await run(store, dest)
        assert len(dest.calls) == 1
        if fault in {"valid", "repair"}:
            assert not blocked and result.state == RunState.COMPLETED
            await MigrationRunner(store).rollback(run_id="r", target=dest, mapping=mapping)
            assert dest.joins() == []
            assert store.rollback_preflight("r") == ([], None)
        else:
            assert (blocked, statuses(store)) == (True, {"A1": "UNCERTAIN"})
            assert result.state == RunState.QUARANTINE_REVIEW


async def test_sparse(tmp_path):
    dest = setup(tmp_path, [("007", None, None), ("1", "007", None), ("2", None, "007")])
    with closing(StateStore(tmp_path / "state.db")) as store:
        result = await run(store, dest)
        assert dest.joins() == [("007", None, None), ("1", "007", None), ("2", None, "007")]
        assert result.state == RunState.COMPLETED
        assert dest.calls == [
            [{"__source_id": "1", "id": "1", "x": "007"}],
            [{"__source_id": "2", "id": "2", "y": "007"}],
        ]
        assert store.list_patched_cycle_fk_map("r", "A") == {"1": {"x": "007"}, "2": {"y": "007"}}


async def test_restart(tmp_path):
    dest = setup(tmp_path, [("0", "0", None)])
    for _ in range(2):
        with closing(StateStore(tmp_path / "state.db")) as store:
            assert (await run(store, dest)).state == RunState.COMPLETED
    assert len(dest.calls) == 1


@pytest.mark.parametrize("ref", ["missing", "007"])
async def test_unsafe(tmp_path, ref):
    dest = setup(tmp_path, [("007", None, None), ("7", None, None), ("1", ref, None)], "INTEGER")
    with closing(StateStore(tmp_path / "state.db")) as store:
        result = await run(store, dest)
        assert dest.calls == [], dest.joins()
        assert statuses(store) == {"1": "UNCERTAIN"}
        assert result.state == RunState.QUARANTINE_REVIEW


@pytest.mark.parametrize(
    "fault",
    [
        "lost",
        "reject",
        "wrong",
        "unknown",
        "keyless",
        "source",
        "conflict",
        "duplicate",
        "retry_conflict",
    ],
)
async def test_outcomes(tmp_path, fault):
    dest = setup(tmp_path, [("1", "1", None)], fault=fault)
    with closing(StateStore(tmp_path / "state.db")) as store:
        if fault == "lost":
            with pytest.raises(TimeoutError):
                await run(store, dest)
        else:
            assert (await run(store, dest)).state == RunState.QUARANTINE_REVIEW
    dest.fault = None
    with closing(StateStore(tmp_path / "state.db")) as store:
        assert not store.list_patched_cycle_fk_map("r", "A")
        assert statuses(store) == {
            "1": {"lost": "DISPATCHING", "reject": "REJECTED"}.get(fault, "UNCERTAIN")
        }
        assert bool(store.rollback_preflight("r")[1]) == (fault != "reject")
        await run(store, dest)
        assert len(dest.calls) == (2 if fault == "reject" else 1)


def crash(root, fault):
    asyncio.run(run(StateStore(root / "state.db"), Destination(root, fault)))


@pytest.mark.parametrize("fault", ["before", "after"])
async def test_process_exit(tmp_path, fault):
    dest = setup(tmp_path, [("0", "0", None)])
    child = multiprocessing.get_context("spawn").Process(target=crash, args=(tmp_path, fault))
    child.start()
    child.join(60)
    if child.is_alive():
        child.kill()
        child.join()
    assert child.exitcode == (71 if fault == "before" else 72)
    assert dest.joins() == [("0", None if fault == "before" else "0", None)]
    with closing(StateStore(tmp_path / "state.db")) as store:
        assert statuses(store) == {"0": "DISPATCHING"}
        assert store.rollback_preflight("r")[1]
        assert (await run(store, dest)).error_message
        assert not dest.calls
    manager = ControlPlaneManager(state_db_path=tmp_path / "state.db")
    with closing(manager.state):
        assert manager.get_rollback_preflight("r")["rollback_error"]
        with pytest.raises(RunConflictError):
            await manager.start_resume_background("r")
        assert (await manager.start_rollback_background("r"))["status"] == "ROLLBACK_BLOCKED"


@pytest.mark.parametrize("fault", ["register", "settle", "cancel"])
async def test_local_failures(tmp_path, fault):
    dest = setup(tmp_path, [("0", "0", None)], fault=fault)
    with closing(StateStore(tmp_path / "state.db")) as store:
        if fault == "cancel":
            with pytest.raises(asyncio.CancelledError):
                await run(store, dest)
        else:
            on = (
                "write_intents WHEN NEW.operation='cycle_patch'"
                if fault == "register"
                else "wal_entries WHEN NEW.action='PATCH_CYCLE_FK'"
            )
            store.conn.execute(
                f"CREATE TRIGGER fail BEFORE INSERT ON {on} "
                "BEGIN SELECT RAISE(ABORT,'local failure'); END"
            )
            with pytest.raises(sqlite3.IntegrityError):
                await run(store, dest)
    with closing(StateStore(tmp_path / "state.db")) as store:
        assert not store.list_patched_cycle_fk_map("r", "A")
        assert store.verified_parent_keys("r", "A", "A") == {"0": "0"}
        if fault == "register":
            assert not dest.calls and not statuses(store)
        else:
            assert statuses(store) == {"0": "DISPATCHING"}
            assert len(dest.calls) == 1 and store.rollback_preflight("r")[1]
            assert dest.joins() == [("0", "0", None)]


async def test_mixed(tmp_path):
    dest = setup(tmp_path, [("1", "2", None), ("2", "1", None)], fault="mixed")
    with closing(StateStore(tmp_path / "state.db")) as store:
        assert (await run(store, dest)).state == RunState.QUARANTINE_REVIEW
        assert statuses(store) == {"1": "SUCCEEDED", "2": "REJECTED"}
        assert store.list_patched_cycle_fk_map("r", "A") == {"1": {"x": "2"}}
        assert dest.joins() == [("1", "2", None), ("2", None, None)]
        with pytest.raises(PermissionError):
            await MigrationRunner(store).apply_self_heal(
                run_id="r",
                target=dest,
                target_catalog=await dest.discover_schema(),
                mapping=MappingSpec(entities=[]),
            )
    dest.fault = None
    with closing(StateStore(tmp_path / "state.db")) as store:
        assert (await run(store, dest)).state == RunState.COMPLETED
        assert [len(c) for c in dest.calls] == [2, 1]
        assert dest.calls[1][0]["id"] == "2"
        assert len(store.get_applied_wal_reverse("r")) == 4
        assert not store.rollback_preflight("r")[1]


@pytest.mark.parametrize(
    "change", ["payload", "removed", "selector", "held", "phase", "relationship"]
)
async def test_change(tmp_path, change, monkeypatch):
    dest = setup(tmp_path, [("1", "2", None), ("2", None, None)])
    with closing(StateStore(tmp_path / "state.db")) as store:
        await run(store, dest)
        assert statuses(store) == {"1": "SUCCEEDED"}
        if change == "phase":
            original = runner.CycleBreakingPlanner.build_plan

            def drop(*args, **kwargs):
                plan = original(*args, **kwargs)
                plan.phases = [p for p in plan.phases if p.mode != "patch"]
                return plan

            monkeypatch.setattr(runner.CycleBreakingPlanner, "build_plan", drop)
        elif change == "held":
            store.conn.execute(
                "UPDATE write_intents SET status='REJECTED' "
                "WHERE operation='migration' AND source_id='2'"
            )
        elif change == "selector":
            for table in ("key_map", "record_states"):
                store.conn.execute(f"UPDATE {table} SET target_id='3' WHERE source_id='1'")
        else:
            original = runner.execute_patches

            async def changed(**kwargs):
                if change == "relationship":
                    kwargs["destination"].entities["A"].foreign_keys[-1].target_field = "code"
                else:
                    kwargs["rows"]["1"]["x"] = "1" if change == "payload" else None
                return await original(**kwargs)

            monkeypatch.setattr(runner, "execute_patches", changed)
        store.conn.commit()
    with closing(StateStore(tmp_path / "state.db")) as store:
        if change == "phase":
            with pytest.raises(RuntimeError, match="Patch phase"):
                await run(store, dest)
        else:
            assert (await run(store, dest)).state == RunState.QUARANTINE_REVIEW
        assert statuses(store) == {"1": "UNCERTAIN"}
        assert len(dest.calls) == 1 and store.rollback_preflight("r")[1]
        assert store.list_patched_cycle_fk_map("r", "A") == {"1": {"x": "2"}}


@pytest.mark.parametrize("reverse", [True, False])
async def test_sparse_regroup(tmp_path, reverse, monkeypatch):
    dest = setup(tmp_path, [("1", "2", None), ("2", None, "1"), ("3", "1", None)])
    original = runner.execute_patches

    async def regroup(**kwargs):
        if reverse:
            kwargs["rows"] = dict(reversed(kwargs["rows"].items()))
        kwargs["chunk_size"] = 1 if reverse else 3
        return await original(**kwargs)

    monkeypatch.setattr(runner, "execute_patches", regroup)
    count = 3 if reverse else 2
    for _ in range(2):
        with closing(StateStore(tmp_path / "state.db")) as store:
            assert (await run(store, dest)).state == RunState.COMPLETED
            assert len(dest.calls) == count
            reverse = not reverse
    assert dest.joins() == [("1", "2", None), ("2", None, "1"), ("3", "1", None)]


@pytest.mark.parametrize("code", [204, 200, 201, 202, 409])
@pytest.mark.parametrize("protocol", ["odata", "yaml"])
async def test_patch_wire(protocol, code):
    sent = []

    def reply(req):
        data = json.loads(req.content)
        body = {"id": "7"} if code == 200 else {}
        if protocol == "odata":
            item = data["requests"][0]
            sent.append((item["url"], item["body"]))
            return httpx.Response(
                200, json={"responses": [{"id": "1", "status": code, "body": body}]}
            )
        sent.append((req.url.path, data))
        return httpx.Response(code, json=body if code != 204 else None)

    spec = YAMLConnectorSpec.from_yaml("""
system_name: example
base_url: https://example.com
allow_private_network: true
entities:
  A:
    fields: [{name: id, field_type: string}]
    patch: {method: PATCH, path: "/A/{id}"}
""")
    conn = YAMLSpecConnector(spec, inner_transport=httpx.MockTransport(reply))
    if protocol == "odata":
        catalog = await conn.discover_schema()
        await conn.aclose()
        conn = ODataConnector(
            "https://example.com",
            batch_format="json",
            allow_private_network=True,
            enable_csrf_handshake=False,
            inner_transport=httpx.MockTransport(reply),
        )
        conn._catalog = catalog
    try:
        (result,) = await conn.write_batch(
            "A", pa.table({"__source_id": ["1"], "id": ["007"], "x": ["007"]}), mode="patch"
        )
        assert sent == [("A('007')" if protocol == "odata" else "/A/007", {"x": "007"})]
        assert result.status == (
            "SUCCEEDED"
            if code == 204
            else "REJECTED"
            if code == 409 and protocol == "odata"
            else "UNCERTAIN"
        )
    finally:
        await conn.aclose()


@pytest.mark.parametrize("ambiguous", [True, False])
async def test_alternate_namespaces(tmp_path, ambiguous):
    with sqlite3.connect(tmp_path / "source.db") as db:
        db.execute(
            "CREATE TABLE A(id TEXT PRIMARY KEY, code TEXT, label TEXT,"
            "x TEXT REFERENCES A(code), y TEXT REFERENCES A(label))"
        )
        db.executemany(
            "INSERT INTO A VALUES (?,?,?,?,?)",
            [
                ("0", "7", "a", None, None),
                ("7", "7" if ambiguous else "b", "c", "7", "7"),
                ("007", "d", "7", None, None),
            ],
        )
    with sqlite3.connect(tmp_path / "dest.db") as db:
        db.execute(
            "CREATE TABLE A(id TEXT PRIMARY KEY,x TEXT REFERENCES A(id),y TEXT REFERENCES A(id))"
        )
    dest = Destination(tmp_path)
    with closing(StateStore(tmp_path / "state.db")) as store:
        result = await run(store, dest)
        if ambiguous:
            assert not dest.calls
            assert result.state == RunState.QUARANTINE_REVIEW
            assert statuses(store) == {"7": "UNCERTAIN"}
        else:
            assert dest.calls == [[{"__source_id": "7", "id": "7", "x": "0", "y": "007"}]]
            assert dest.joins()[-1] == ("7", "0", "007")
            assert result.state == RunState.COMPLETED


@pytest.mark.parametrize("fault", ["zero", "many", "unknown", "missing", "null"])
async def test_sql_evidence(tmp_path, fault, monkeypatch):
    setup(tmp_path, [("0", None, None)])
    dest = SQLConnector(f"sqlite:///{tmp_path / 'dest.db'}")
    with sqlite3.connect(tmp_path / "dest.db") as db:
        db.execute("INSERT INTO A(id) VALUES ('0')")
    row = {"__source_id": "s", "id": "0", "x": "0"}
    if fault == "missing":
        del row["id"]
    if fault == "null":
        row["id"] = None
    if fault == "zero":
        row["id"] = "absent"
    if fault in {"many", "unknown"}:
        original = sa.engine.Connection.execute

        def execute(self, statement, *args, **kwargs):
            result = original(self, statement, *args, **kwargs)
            if getattr(statement, "is_update", False):
                result.rowcount = 2 if fault == "many" else -1
            return result

        monkeypatch.setattr(sa.engine.Connection, "execute", execute)
    (result,) = await dest.write_batch("A", pa.Table.from_pylist([row]), mode="patch")
    if fault in {"missing", "null"}:
        assert result.status == "REJECTED" and result.evidence == WriteEvidence.NOT_APPLIED
    else:
        assert result.status == "UNCERTAIN" and result.effect == WriteEffect.UNKNOWN


@pytest.mark.parametrize("fault", ["selector", "composite", "unsupported", "readonly", "absent"])
async def test_contract(tmp_path, fault, monkeypatch):
    dest = setup(tmp_path, [("007", "007", None)])
    original = runner.execute_patches

    async def incompatible(**kwargs):
        schema = kwargs["destination"].entities["A"]
        if fault == "selector":
            schema.get_field("id").field_type = FieldType.INT64
        if fault == "composite":
            schema.key_fields = ["id", "x"]
        if fault == "unsupported":
            schema.supports_patch = False
        if fault == "readonly":
            schema.get_field("x").updateable = False
        if fault == "absent":
            with kwargs["state"].conn as db:
                db.execute("DELETE FROM key_map")
        return await original(**kwargs)

    monkeypatch.setattr(runner, "execute_patches", incompatible)
    with closing(StateStore(tmp_path / "state.db")) as store:
        assert (await run(store, dest)).state == RunState.QUARANTINE_REVIEW
        assert statuses(store) == {"007": "UNCERTAIN"}
        assert not dest.calls
        assert (
            store.conn.execute(
                "SELECT status FROM write_intents WHERE operation='migration'"
            ).fetchone()[0]
            == "SUCCEEDED"
        )
        assert store.rollback_preflight("r")[1]


@pytest.mark.parametrize("fault", [None, "reject"])
async def test_two_pass_with_dependent(tmp_path, fault):
    for file in ("source", "dest"):
        with sqlite3.connect(tmp_path / f"{file}.db") as db:
            for entity, ref in [("A", "B"), ("B", "A"), ("C", "A")]:
                db.execute(
                    f"CREATE TABLE {entity}(id INTEGER PRIMARY KEY,x INTEGER REFERENCES {ref}(id))"
                )
                if file == "source":
                    db.execute(f"INSERT INTO {entity} VALUES (0,0)")
    mapping = MappingSpec(
        entities=[
            EntityMapping(
                source_entity=name,
                target_entity=name,
                field_mappings=[FieldMapping(source_field=k, target_field=k) for k in ("id", "x")],
            )
            for name in ("A", "B", "C")
        ]
    )
    dest = Destination(tmp_path, fault)
    with closing(StateStore(tmp_path / "state.db")) as store:
        result = await run(store, dest, mapping)
        assert dest.calls == [[{"__source_id": "0", "id": 0, "x": 0}]]
        with sqlite3.connect(tmp_path / "dest.db") as db:
            assert db.execute("SELECT * FROM C").fetchall() == ([] if fault else [(0, 0)])
            assert db.execute("SELECT A.id FROM A JOIN B ON A.x=B.id AND B.x=A.id").fetchall() == (
                [] if fault else [(0,)]
            )
            assert not db.execute("PRAGMA foreign_key_check").fetchall()
        assert result.state == (RunState.QUARANTINE_REVIEW if fault else RunState.COMPLETED)
        if not fault:
            assert store.list_patched_cycle_fk_map("r", "A") == {"0": {"x": 0}}


async def test_constant_and_upgrade(tmp_path):
    dest = setup(tmp_path, [("1", None, None)])
    with sqlite3.connect(tmp_path / "dest.db") as db:
        db.execute("INSERT INTO A(id) VALUES ('007')")
    with sqlite3.connect(tmp_path / "state.db") as db:
        db.execute("""CREATE TABLE write_intents (
            run_id TEXT, source_entity TEXT, target_entity TEXT, operation TEXT, source_id TEXT,
            status TEXT, PRIMARY KEY (run_id,source_entity,target_entity,operation,source_id)
        ) WITHOUT ROWID""")
        db.execute("INSERT INTO write_intents VALUES ('old','A','A','migration','a','DISPATCHING')")
    mapping = MappingSpec(
        entities=[
            EntityMapping(
                source_entity="A",
                target_entity="A",
                field_mappings=[
                    FieldMapping(source_field="id", target_field="id"),
                    FieldMapping(target_field="x", mapping_kind="constant", constant_value="007"),
                ],
            )
        ]
    )
    with closing(StateStore(tmp_path / "state.db")) as store:
        assert store.dispatching_count("old") == 1
        await run(store, dest, mapping)
        assert dest.joins()[-1] == ("1", "007", None)
        assert store.list_patched_cycle_fk_map("r", "A") == {"1": {"x": "007"}}
        assert statuses(store) == {"1": "SUCCEEDED"}


async def test_zero_affected_preserves_verified_sibling(tmp_path):
    dest = setup(tmp_path, [("1", "2", None), ("2", "1", None)])
    with sqlite3.connect(tmp_path / "dest.db") as db:
        db.execute("""CREATE TRIGGER ignore_second BEFORE UPDATE ON A
                     WHEN NEW.id='2' BEGIN SELECT RAISE(IGNORE); END""")
    with closing(StateStore(tmp_path / "state.db")) as store:
        assert (await run(store, dest)).state == RunState.QUARANTINE_REVIEW
        assert statuses(store) == {"1": "SUCCEEDED", "2": "UNCERTAIN"}
        assert store.list_patched_cycle_fk_map("r", "A") == {"1": {"x": "2"}}
        assert store.verified_parent_keys("r", "A", "A") == {"1": "1", "2": "2"}
        assert dest.joins() == [("1", "2", None), ("2", None, None)]
        assert store.rollback_preflight("r")[1]
    with closing(StateStore(tmp_path / "state.db")) as store:
        assert (await run(store, dest)).error_message
        assert len(dest.calls) == 1
