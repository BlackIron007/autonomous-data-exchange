"""Exercise atomic graph boundaries against independent SQLite files."""

import asyncio
import json
import multiprocessing
import os
import sqlite3
from contextlib import closing

import httpx
import pytest

from gtadx.connectors.base import (
    BatchAtomicFailureError,
    WriteEffect,
    WriteEvidence,
    WriteOperationResult,
)
from gtadx.connectors.odata import ODataConnector
from gtadx.connectors.sql import SQLConnector
from gtadx.connectors.yaml_spec import YAMLConnectorSpec, YAMLSpecConnector
from gtadx.engine.runner import MigrationRunner
from gtadx.engine.state import StateStore, WriteBatch, WriteGroup, WriteIntent
from gtadx.hitl.gates import GateName, RunState
from gtadx.schema.ir import (
    EntityMapping,
    EntitySchema,
    FieldMapping,
    FieldSchema,
    FieldType,
    MappingSpec,
    identity_converter,
)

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


async def transfer(store, target, mapping=SPEC):
    return await MigrationRunner(store).run(
        source=SQLConnector(f"sqlite:///{target.root / 'source.db'}"),
        target=target,
        mapping=mapping,
        run_id="r",
        auto_approve=True,
    )


class RelatedGraph(Graph):
    async def write_atomic_graph_cluster(self, entities, batches, **kwargs):
        self.calls.append("graph")
        if self.fault == "refusal":
            raise BatchAtomicFailureError("refused", evidence=WriteEvidence.NOT_APPLIED)
        with sqlite3.connect(self.root / "destination.db") as db:
            db.execute("PRAGMA foreign_keys=ON")
            db.execute("BEGIN")
            db.execute("PRAGMA defer_foreign_keys=ON")
            db.execute("INSERT INTO A VALUES ('A1','B1',?)", (batches["A"]["parent"][0].as_py(),))
            db.execute("INSERT INTO B VALUES ('B1','A1')")
        return {
            e: [WriteOperationResult(
                source_id="1", target_id=e + "1", status="SUCCEEDED", effect=WriteEffect.CREATED,
            )] for e in entities
        }


class CompositeParentGraph(RelatedGraph):
    async def discover_schema(self):
        catalog = await super().discover_schema()
        if self.fault != "flags_only":
            catalog.entities["P"].key_fields = ["id", "code"]
        return catalog

    async def write_batch(
        self, entity, batch, *, mode, id_field="id", source_id_field="__source_id"
    ):
        if entity != "P":
            return await super().write_batch(
                entity, batch, mode=mode, id_field=id_field, source_id_field=source_id_field,
            )
        self.calls.append(entity)
        (row,) = batch.to_pylist()
        with sqlite3.connect(self.root / "destination.db") as db:
            db.execute("INSERT INTO P VALUES (:id,:code)", row)
        return [WriteOperationResult(
            source_id=str(row[source_id_field]),
            target_id=EntitySchema.encode_key(row, ["id", "code"]),
            status="SUCCEEDED", effect=WriteEffect.CREATED,
        )]


def related_mapping(files, case, *, identity="P900", receiver="TEXT", collision=True):
    mapping = SPEC.model_copy(deep=True)
    mapping.entities.append(EntityMapping(
        source_entity="Parents", target_entity="P",
        field_mappings=[FieldMapping(source_field="dest", target_field="id")],
    ))
    parent = FieldMapping(source_field="link", target_field="parent")
    if case == "destination_constant":
        parent = FieldMapping(mapping_kind="constant", target_field="parent", constant_value="ACME")
    elif case == "constant":
        parent = FieldMapping(mapping_kind="constant", target_field="parent", constant_value="7")
    mapping.by_target("A").field_mappings.append(parent)
    with sqlite3.connect(files / "source.db") as db:
        db.execute("CREATE TABLE Parents(id TEXT PRIMARY KEY, code TEXT, dest TEXT)")
        db.execute("INSERT INTO Parents VALUES ('7','other',?)", (identity,))
        if case == "merged":
            mapping.by_target("P").fuzzy_match_fields = ["name"]
            db.execute("INSERT INTO Parents VALUES ('8','other','P900')")
            db.execute("ALTER TABLE Parents ADD COLUMN name TEXT DEFAULT 'Central Store'")
        key = "id"
        if case in {"alternate", "ambiguous"}:
            key = "code"
            db.execute("INSERT INTO Parents VALUES ('8','7','P800')")
        if case == "ambiguous":
            db.execute("INSERT INTO Parents VALUES ('9','7','P901')")
        db.execute(f"ALTER TABLE A ADD COLUMN link TEXT REFERENCES Parents({key})")
        db.execute("UPDATE A SET link=?", ({"merged": "8", "missing": "missing"}.get(case, "7"),))
        if case == "internal":
            db.execute("UPDATE A SET ref='unknown'")
    with sqlite3.connect(files / "destination.db") as db:
        if case in {"collision", "no_evidence", "destination_constant", "composite", "flags_only"}:
            mapping.by_target("P").field_mappings.append(
                FieldMapping(source_field="code", target_field="code")
            )
            with sqlite3.connect(files / "source.db") as source:
                source.execute("UPDATE Parents SET code='ACME'")
            if case in {"composite", "flags_only"}:
                db.execute("CREATE TABLE P(id TEXT UNIQUE, code TEXT, PRIMARY KEY(id,code))")
                key = "id"
            else:
                db.execute("CREATE TABLE P(id TEXT PRIMARY KEY, code TEXT UNIQUE)")
                key = "code"
            other = "OTHER" if case == "no_evidence" else "P900"
            unrelated = "id=P900|code=ACME" if key == "id" else "7"
            db.execute("INSERT INTO P VALUES (?,?)", (unrelated, other))
            db.execute(f"ALTER TABLE A ADD COLUMN parent TEXT REFERENCES P({key})")
            return mapping
        db.execute("CREATE TABLE P(id TEXT PRIMARY KEY)")
        if collision:
            db.execute("INSERT INTO P VALUES ('7'),('missing')")
        db.execute(f"ALTER TABLE A ADD COLUMN parent {receiver} REFERENCES P(id)")
    return mapping


@pytest.mark.parametrize("value", [
    "+7", "-0", "-007", " 7", "7 ", "7\n", "\uff17", "7.0", "7e0", "7_0", "0x7",
    "1" * 100, "-9223372036854775809", "9223372036854775808",
])
def test_ambiguous_integer_identity(value):
    integer = FieldSchema(name="n", field_type=FieldType.INT64)
    text = FieldSchema(name="s", field_type=FieldType.STRING)
    assert identity_converter(text, integer)(value) is None
    assert identity_converter(integer, text)(value) is None
    assert identity_converter(text, text)(value) == value


def test_destination_identity_metadata():
    integer = FieldSchema(name="n", field_type=FieldType.INT64)
    text = FieldSchema(name="s", field_type=FieldType.STRING, max_length=2)
    unsupported = FieldSchema(name="f", field_type=FieldType.FLOAT64)
    assert identity_converter(integer, text)("007") is None
    assert identity_converter(integer, text)("-7") == "-7"
    assert identity_converter(text, text)("abc") is None
    for invalid in (None, unsupported):
        assert identity_converter(invalid, text) is None
        assert identity_converter(text, invalid) is None
    for n in (-(2**63), -7, 0, 2**63 - 1):
        assert identity_converter(integer, integer)(str(n)) == n


@pytest.mark.parametrize("identity,receiver,collision,expected", [
    ("007", "INTEGER", True, None),
    ("007", "INTEGER", False, None),
    ("7", "INTEGER", False, 7),
    ("007", "TEXT", True, "007"),
    ("9223372036854775808", "INTEGER", False, None),
    ("bad", "INTEGER", False, None),
    ("007", "REAL", True, None),
])
async def test_graph_identity(files, identity, receiver, collision, expected):
    mapping = related_mapping(
        files, "direct", identity=identity, receiver=receiver, collision=collision,
    )
    target = RelatedGraph(files)
    for _ in range(2):
        with closing(StateStore(files / "state.db")) as store:
            await transfer(store, target, mapping)
            assert store.lookup_target_id("r", "Parents", "7") == identity
            with sqlite3.connect(files / "destination.db") as db:
                assert db.execute("PRAGMA foreign_key_check").fetchall() == []
                # Apply the parent affinity as SQLite does for FK enforcement.
                links = db.execute(
                    "SELECT A.parent,P.id FROM A JOIN P ON P.id=+A.parent"
                ).fetchall()
            states = {
                e: store.list_record_states("r", e)[0]["status"] for e in ("A", "B", "Child")
            }
            if expected is None:
                assert links == [], (target.calls, states, links)
                assert target.calls == ["P"]
                assert target.rows() == [[], [], []]
                assert set(states.values()) == {"BLOCKED_ON_PARENT"}
                assert not store.conn.execute(
                    "SELECT 1 FROM write_intents WHERE group_id IS NOT NULL"
                ).fetchall()
            else:
                assert links == [(expected, identity)]
                assert target.calls == ["P", "graph", "Child"]
                assert set(states.values()) == {"SUCCEEDED"}


async def test_mixed_external_graph_fields(files):
    mapping = related_mapping(files, "direct", identity="007")
    mapping.by_target("B").field_mappings.append(FieldMapping(
        source_field="link", target_field="other",
    ))
    with sqlite3.connect(files / "source.db") as db:
        db.execute("ALTER TABLE B ADD COLUMN link TEXT REFERENCES Parents(id)")
        db.execute("UPDATE B SET link='7'")
    with sqlite3.connect(files / "destination.db") as db:
        db.execute("ALTER TABLE B ADD COLUMN other INTEGER REFERENCES P(id)")
    target = RelatedGraph(files)
    with closing(StateStore(files / "state.db")) as store:
        await transfer(store, target, mapping)
        assert target.calls == ["P"]
        assert target.rows() == [[], [], []]
        for e in ("A", "B"):
            (record,) = store.list_record_states("r", e)
            assert record["status"] == "BLOCKED_ON_PARENT"
            assert "B.other" in record["error_message"]


@pytest.mark.parametrize("case", [
    "collision", "no_evidence", "composite", "flags_only", "destination_constant",
])
async def test_graph_destination_field(files, case):
    mapping = related_mapping(files, case)
    composite = case in {"composite", "flags_only"}
    target = CompositeParentGraph(files, case) if composite else RelatedGraph(files)
    expected = "id=P900|code=ACME" if composite else "P900"
    key = "id" if composite else "code"
    for _ in range(2):
        with closing(StateStore(files / "state.db")) as store:
            await transfer(store, target, mapping)
            assert store.lookup_target_id("r", "Parents", "7") == expected
            with sqlite3.connect(files / "destination.db") as db:
                assert db.execute("PRAGMA foreign_key_check").fetchall() == []
                assert db.execute("SELECT code FROM P WHERE id='P900'").fetchone() == ("ACME",)
                links = db.execute(
                    f"SELECT A.parent, P.id FROM A JOIN P ON A.parent=P.{key}"
                ).fetchall()
            if case == "destination_constant":
                assert links == [("ACME", "P900")]
                assert target.calls == ["P", "graph", "Child"]
                continue
            assert links == []
            assert target.rows() == [[], [], []]
            assert target.calls == ["P"]
            for entity in ("A", "B", "Child"):
                (record,) = store.list_record_states("r", entity)
                assert record["status"] == "BLOCKED_ON_PARENT"


@pytest.mark.parametrize("case", [
    "direct", "alternate", "constant", "missing", "ambiguous", "merged", "internal",
])
async def test_graph_relationship(files, case):
    mapping = related_mapping(files, case)
    target = RelatedGraph(files)
    for _ in range(2):
        with closing(StateStore(files / "state.db")) as store:
            await transfer(store, target, mapping)
            assert store.lookup_target_id("r", "Parents", "7") == "P900"
            if case == "merged":
                assert store.get_hygiene_lineage_map("r", "Parents")["8"] == "7"
            if case in {"missing", "ambiguous", "internal"}:
                assert target.calls == ["P"]
                assert target.rows() == [[], [], []]
                for e in ("A", "B", "Child"):
                    (record,) = store.list_record_states("r", e)
                    assert record["status"] == "BLOCKED_ON_PARENT"
                    assert "parent" in record["error_message"].lower()
            else:
                key = {"alternate": "P800", "constant": "7"}.get(case, "P900")
                assert target.rows()[0] == [("A1", "B1", key)]
                assert target.calls == ["P", "graph", "Child"]


@pytest.mark.parametrize("change", ["key", "lost", "scope", "type"])
async def test_graph_relationship_restart(files, change):
    mapping = related_mapping(files, "direct", identity="007" if change == "type" else "P900")
    target = RelatedGraph(files, "refusal")
    with closing(StateStore(files / "state.db")) as store:
        await transfer(store, target, mapping)
        assert target.calls == ["P", "graph"]
        with store.conn as db:
            if change == "type":
                with sqlite3.connect(files / "destination.db") as dest:
                    dest.execute("ALTER TABLE A DROP COLUMN parent")
                    dest.execute("ALTER TABLE A ADD COLUMN parent INTEGER REFERENCES P(id)")
            elif change == "lost":
                db.execute("DELETE FROM key_map WHERE source_entity='Parents'")
            elif change == "scope":
                db.execute("UPDATE key_map SET target_entity='Other' WHERE source_entity='Parents'")
            else:
                db.execute("UPDATE key_map SET target_id='7' WHERE source_entity='Parents'")
                db.execute("UPDATE record_states SET target_id='7' WHERE entity='Parents'")
    with closing(StateStore(files / "state.db")) as store:
        if change == "key":
            with pytest.raises(RuntimeError, match="payload changed"):
                await transfer(store, target, mapping)
        else:
            await transfer(store, target, mapping)
        assert target.calls == ["P", "graph"]
        assert store.rollback_preflight("r")[1]
        if change == "type":
            assert store.unresolved_writes("r") == {("A", "1"), ("B", "1")}


@pytest.mark.parametrize("case,receiver,identity", [
    *((case, None, None) for case in ("yaml", "odata", "identity", "refusal", "envelope")),
    *((case, receiver, identity) for case in ("yaml", "odata")
      for receiver, identity in (("INTEGER", "007"), ("INTEGER", "7"), ("TEXT", "007"))),
])
async def test_graph_wire_and_review(files, case, receiver, identity):
    target = Graph(files)
    mapping = related_mapping(
        files, "direct", identity=identity, receiver=receiver, collision=False,
    ) if receiver else SPEC.model_copy(deep=True)
    mapping.by_target("B").fuzzy_match_fields = ["name"]
    mapping.by_target("B").field_mappings[1] = FieldMapping(
        target_field="ref", mapping_kind="constant", constant_value="1",
    )
    with sqlite3.connect(files / "source.db") as db:
        db.execute("INSERT INTO B VALUES ('2','1')")
        db.execute("ALTER TABLE B ADD COLUMN name TEXT DEFAULT 'Central Store'")
        db.execute("UPDATE A SET ref='2'")
    requests = []

    def respond(request):
        requests.append(json.loads(request.content))
        if case == "yaml":
            return httpx.Response(200, json={"graphs": [{"graphId": "g0", "isSuccessful": False}]})
        status = 400 if case == "refusal" else 201
        rows = [{"id": str(i), "status": status, "body": {"id": e + "1"}}
                for i, e in enumerate(("A", "B"), 1)]
        envelope = {"responses": rows}
        if case == "identity":
            rows[0]["body"]["d"] = {"id": "UNRELATED"}
        if case == "envelope":
            envelope["error"] = {"code": "failed"}
        if case == "refusal":
            for row in rows:
                row["body"]["d"] = {"error": {"code": "failed"}}
        return httpx.Response(200, json=envelope)

    transport = httpx.MockTransport(respond)
    if case == "yaml":
        adapter = YAMLSpecConnector(YAMLConnectorSpec.from_yaml("""
system_name: test
base_url: https://example.com
allow_private_network: true
composite_graph: {path: /graphs}
entities:
  A: {insert: {method: POST, path: /A}}
  B: {insert: {method: POST, path: /B}}
"""), inner_transport=transport)
    else:
        adapter = ODataConnector(
            "https://example.com", allow_private_network=True, batch_format="json",
            enable_csrf_handshake=False, inner_transport=transport,
        )
        adapter._catalog = await target.discover_schema()
    target.write_atomic_graph_cluster = adapter.write_atomic_graph_cluster
    try:
        with closing(StateStore(files / "state.db")) as store:
            await transfer(store, target, mapping)
            assert store.get_hygiene_lineage_map("r", "B")["2"] == "1"
            if receiver:
                assert store.lookup_target_id("r", "Parents", "7") == identity
                if receiver == "INTEGER" and identity == "007":
                    assert not requests
                    assert target.calls == ["P"]
                    return
            (wire,) = requests
            if case == "yaml":
                a, b = wire["graphs"][0]["compositeRequest"]
                assert a["body"]["ref"] == "@{ref_B_1.id}"
                assert b["body"]["ref"] == "1"
            elif case == "odata":
                assert wire["requests"][0]["body"]["ref"] == "$2"
                assert wire["requests"][1]["body"]["ref"] == "1"
            if receiver:
                ops = wire["graphs"][0]["compositeRequest"] if case == "yaml" else wire["requests"]
                assert ops[0]["body"]["parent"] == (7 if receiver == "INTEGER" else "007")
        if case in {"identity", "refusal", "envelope"}:
            with closing(StateStore(files / "state.db")) as store:
                await transfer(store, target, mapping)
                assert len(requests) == 1
                assert not target.calls
                assert store.unresolved_writes("r") == {("A", "1"), ("B", "1")}
                assert not store.lookup_target_ids_map("r", "A")
                assert store.rollback_preflight("r")[1]
    finally:
        await adapter.aclose()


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
