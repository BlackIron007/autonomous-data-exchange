"""Standard migration against a separate FK-enforcing destination and durable ledger."""

import asyncio
import json
import multiprocessing
import os
import sqlite3
from contextlib import aclosing, closing

import httpx
import pyarrow as pa
import pytest
import sqlalchemy as sa

from gtadx.connectors.base import WriteDispatchError
from gtadx.connectors.openapi import OpenAPIConnector
from gtadx.connectors.sql import SQLConnector
from gtadx.connectors.yaml_spec import YAMLConnectorSpec, YAMLSpecConnector
from gtadx.engine.runner import MigrationRunner
from gtadx.engine.state import StateStore
from gtadx.hitl.gates import RunState
from gtadx.schema.ir import EntityMapping, FieldMapping, MappingSpec


def mapping(**entities):
    return MappingSpec(
        entities=[
            EntityMapping(
                source_entity=name,
                target_entity=name,
                field_mappings=[
                    FieldMapping(source_field=src, target_field=dst) for src, dst in columns.items()
                ],
            )
            for name, columns in entities.items()
        ]
    )


class Destination(SQLConnector):
    def __init__(self, root, fault=None):
        self.root = root
        self.calls = []
        self.fault = fault
        super().__init__(f"sqlite:///{root / 'dst.db'}")
        sa.event.listen(self._engine, "connect", lambda db, _: db.execute("PRAGMA foreign_keys=ON"))

    def read(self, sql):
        with closing(sqlite3.connect(self.root / "dst.db")) as db:
            assert not db.execute("PRAGMA foreign_key_check").fetchall()
            return db.execute(sql).fetchall()

    async def discover_schema(self):
        cat = await super().discover_schema()
        parent = cat.entities["P"]
        if self.fault == "flags":
            parent.get_field("code").is_primary_key = True
        if self.fault == "ordered":
            parent.key_fields = ["id", "code"]
        return cat

    async def write_batch(self, entity, batch, **kwargs):
        self.calls.append((entity, batch.to_pylist()))
        if entity == "C" and self.fault == "refuse":
            exc = WriteDispatchError("refused")
            exc.confirmed_rejected_ids = tuple(batch["__source_id"].to_pylist())
            raise exc
        result = await super().write_batch(entity, batch, mode=kwargs["mode"])
        if entity == "C":
            if self.fault == "lost":
                raise TimeoutError
            if self.fault == "cancel":
                raise asyncio.CancelledError
            if self.fault == "exit":
                os._exit(72)
        return result


@pytest.fixture
def root(tmp_path, monkeypatch):
    monkeypatch.setenv("GTADX_TEMP_DIR", str(tmp_path / "stage"))
    return tmp_path


def setup(root, src, dst):
    for name, ddl in [("src", src), ("dst", dst)]:
        with closing(sqlite3.connect(root / f"{name}.db")) as db, db:
            db.executescript(ddl)


async def run(root, target, spec, source=None, store=None):
    with closing(store or StateStore(root / "state.db")) as ledger:
        return await MigrationRunner(ledger).run(
            source=source or SQLConnector(f"sqlite:///{root / 'src.db'}"),
            target=target,
            mapping=spec,
            run_id="r",
            auto_approve=True,
        )


def simple(
    root,
    *,
    collision=True,
    ref="7",
    parent="89",
    key="8",
    receiver="INTEGER",
    target_key="id",
    nullable="",
    key_decl="TEXT",
):
    setup(
        root,
        f"""
        CREATE TABLE P(id TEXT PRIMARY KEY, uid TEXT, code TEXT);
        CREATE TABLE C(id TEXT PRIMARY KEY, ref TEXT REFERENCES P(id));
        INSERT INTO P VALUES('{parent}','{key}','right');
        INSERT INTO C VALUES('c','{ref}');
    """,
        f"""
        PRAGMA foreign_keys=ON;
        CREATE TABLE P(id {key_decl} PRIMARY KEY, code TEXT UNIQUE);
        CREATE TABLE C(id TEXT PRIMARY KEY,p {receiver} {nullable} REFERENCES P({target_key}));
    """
        + ("INSERT INTO P VALUES('7','8');" if collision else ""),
    )
    return mapping(P=dict(uid="id", code="code"), C=dict(id="id", ref="p"))


@pytest.mark.parametrize("case", ["collision", "absent", "alternate", "flags", "ordered"])
async def test_no_substitution(root, case):
    spec = simple(
        root,
        collision=case != "absent",
        ref="7" if case in ("collision", "absent") else "89",
        target_key="code" if case == "alternate" else "id",
    )
    dst = Destination(root, case)
    result = await run(root, dst, spec)
    join = dst.read(
        "SELECT C.id,P.id FROM C JOIN P ON C.p=P." + ("code" if case == "alternate" else "id")
    )
    assert (join, [e for e, _ in dst.calls]) == ([], ["P"])
    assert result.blocked_count == 1 and result.state == RunState.QUARANTINE_REVIEW
    with closing(StateStore(root / "state.db")) as state:
        record = state.list_record_states("r", "C")[0]
        assert "C.p" in record["error_message"] and "P." in record["error_message"]
        assert not state.conn.execute(
            "SELECT 1 FROM write_intents WHERE source_entity='C'"
        ).fetchall()
        assert [w.target_entity for w in state.get_applied_wal_reverse("r")] == ["P"]


@pytest.mark.parametrize(
    "key",
    [
        "007",
        " 7",
        "7 ",
        "\u0667",
        "+7",
        "-0",
        "7.0",
        "7e0",
        "seven",
        "9223372036854775808",
        "-9223372036854775809",
        "",
        "0",
        "-7",
        "9223372036854775807",
        "-9223372036854775808",
    ],
)
async def test_lossless(root, key):
    valid = key in ("0", "-7", "9223372036854775807", "-9223372036854775808")
    spec = simple(root, ref="89", key=key)
    dst = Destination(root)
    result = await run(root, dst, spec)
    join = dst.read("SELECT C.p,P.id FROM C JOIN P ON CAST(C.p AS TEXT)=P.id")
    assert (join, [e for e, _ in dst.calls]) == (
        ([(int(key), key)], ["P", "C"]) if valid else ([], ["P"])
    )
    assert result.blocked_count == int(not valid)


@pytest.mark.parametrize(
    ("receiver", "key_decl"), [("TEXT", "TEXT"), ("VARCHAR(2)", "TEXT"), ("TEXT", "VARCHAR(2)")]
)
async def test_text_limit(root, receiver, key_decl):
    spec = simple(root, ref="89", key="007", receiver=receiver, key_decl=key_decl)
    dst = Destination(root)
    await run(root, dst, spec)
    valid = receiver == key_decl == "TEXT"
    assert dst.read("SELECT C.p,P.id FROM C JOIN P ON P.id=C.p") == (
        [("007", "007")] if valid else []
    )
    assert len(dst.calls) == 1 + valid


@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize(
    "case", ["valid", "missing", "ambiguous", "merged", "unavailable", "empty"]
)
async def test_namespaces(root, reverse, case):
    parents = [("7", "a", "1", "2", "aa"), ("8", "b", "7", "3", "bb"), ("9", "c", "4", "7", "cc")]
    if case in ("ambiguous", "merged"):
        parents.append(
            ("6", "b" if case == "merged" else "d", "7", "5", "bb" if case == "merged" else "dd")
        )
    if case == "missing":
        parents[1] = ("8", "b", "6", "3", "bb")
    if reverse:
        parents.reverse()
    alt = "absent" if case == "unavailable" else "a"
    val = "" if case == "empty" else "7"
    setup(
        root,
        f"""
        CREATE TABLE P(id TEXT PRIMARY KEY,uid TEXT,a TEXT,b TEXT,tag TEXT);
        CREATE TABLE C(id TEXT PRIMARY KEY, x TEXT REFERENCES P(id),
                       y TEXT REFERENCES P({alt}),z TEXT REFERENCES P(b));
        INSERT INTO C VALUES('c','7','{val}','7');
    """,
        """
        CREATE TABLE P(id TEXT PRIMARY KEY);
        CREATE TABLE C(id TEXT PRIMARY KEY, p TEXT REFERENCES P(id),
                       q TEXT REFERENCES P(id),r TEXT REFERENCES P(id));
    """,
    )
    with sqlite3.connect(root / "src.db") as db:
        db.executemany("INSERT INTO P VALUES(?,?,?,?,?)", parents)
    spec = mapping(P=dict(uid="id"), C=dict(id="id", x="p", y="q", z="r"))
    if case == "merged":
        spec.entities[0].fuzzy_match_fields = ["tag"]
        spec.entities[0].included_cluster_ids = ["P:6"]
    dst = Destination(root)
    for _ in range(2):
        result = await run(root, dst, spec)
        valid = case in ("valid", "merged")
        assert dst.read("SELECT p,q,r FROM C") == ([("a", "b", "c")] if valid else [])
        assert result.blocked_count == int(not valid)
        with closing(StateStore(root / "state.db")) as ledger:
            if case == "merged":
                keys = ledger.lookup_target_ids_map("r", "P")
                assert keys["6"] == keys["8"] == "b"
            if not valid:
                saved = json.loads(ledger.list_record_states("r", "C")[0]["payload_json"])
                assert saved["p"] == "7" and saved["q"] == val
                if case == "ambiguous":
                    assert ledger.repair_alternates("r")
    assert [e for e, _ in dst.calls].count("C") == int(valid)


@pytest.mark.parametrize(
    "sql",
    [
        "DELETE FROM key_map",
        "DELETE FROM write_intents",
        "UPDATE key_map SET target_entity='other'",
        "UPDATE key_map SET target_id='7'",
        "UPDATE key_map SET is_canonical=0",
        "UPDATE record_states SET status='QUARANTINED'",
        "UPDATE record_states SET status='BLOCKED_ON_PARENT'",
        "UPDATE write_intents SET status='UNCERTAIN'",
        "UPDATE write_intents SET status='DISPATCHING'",
        "UPDATE wal_entries SET action='UNRESOLVED'",
        "UPDATE wal_entries SET status='COMPENSATED'",
        "INSERT INTO hygiene_lineage VALUES('r','P','89','7')",
        "INSERT INTO key_map VALUES('r','P','7','P','7',0,'89')",
        "INSERT INTO key_map VALUES('r','P','7','P','8',0,'89')",
        "UPDATE record_states SET status='COMPENSATED'",
    ],
)
async def test_publication(root, sql, monkeypatch):
    alias = sql.startswith("INSERT")
    spec = simple(root, ref="7" if alias else "89")
    dst = Destination(root)
    store = StateStore(root / "state.db")
    settle = store.settle_write

    def change(intent, *args, **kwargs):
        result = settle(intent, *args, **kwargs)
        if intent.target_entity == "P":
            with store.conn:
                store.conn.execute(sql)
        return result

    monkeypatch.setattr(store, "settle_write", change)
    result = await run(root, dst, spec, store=store)
    assert dst.read("SELECT * FROM C") == []
    assert [e for e, _ in dst.calls] == ["P"]
    assert result.blocked_count >= 1


class Sparse(SQLConnector):
    async def read_batches(self, entity, **kwargs):
        if entity == "C":
            yield pa.table({"id": ["absent"]})
            yield pa.table({"id": ["null"], "ref": pa.array([None], type=pa.string())})
            yield pa.table({"id": ["value", "bad"], "ref": ["89", "7"]})
        else:
            async for batch in super().read_batches(entity, **kwargs):
                yield batch


@pytest.mark.parametrize("required", [True, False])
@pytest.mark.parametrize("default", [True, False])
async def test_sparse(root, required, default):
    spec = simple(
        root, nullable=("NOT NULL " if required else "") + ("DEFAULT 7" if default else "")
    )
    dst = Destination(root)
    result = await run(root, dst, spec, source=Sparse(f"sqlite:///{root / 'src.db'}"))
    expected = {"value": 8}
    if default or not required:
        expected["absent"] = 7 if default else None
    if not required:
        expected["null"] = None
    assert dict(dst.read("SELECT * FROM C")) == expected
    sent = {r["id"]: r for e, rows in dst.calls if e == "C" for r in rows}
    assert sent.keys() == expected.keys()
    assert "p" not in sent.get("absent", {})
    if not required:
        assert sent["null"]["p"] is None
    assert result.blocked_count == 4 - len(sent)


@pytest.mark.parametrize("case", ["constant", "external", "raw", "alias", "zero"])
async def test_native_and_exact_source(root, case):
    spec = simple(root, ref="0" if case == "zero" else "7", parent="0" if case == "zero" else "7")
    dst = Destination(root)
    if case == "constant":
        spec.entities[1].field_mappings[-1] = FieldMapping(
            mapping_kind="constant", constant_value=7, target_field="p"
        )
    elif case == "external":
        spec.entities.pop(0)
    elif case in ("raw", "alias"):
        with sqlite3.connect(root / "src.db") as db:
            if case == "raw":
                db.execute("INSERT INTO P VALUES(' 7 ','9','other')")
                db.execute("UPDATE C SET ref=' 7 '")
            else:
                db.execute("INSERT INTO P VALUES('6','8','right')")
                spec.entities[0].fuzzy_match_fields = ["code"]
    result = await run(root, dst, spec)
    assert dst.read("SELECT p FROM C") == [({"constant": 7, "external": 7, "raw": 9}.get(case, 8),)]
    assert result.state == RunState.COMPLETED


def crash(root):
    spec = mapping(P=dict(uid="id", code="code"), C=dict(id="id", ref="p"))
    asyncio.run(run(root, Destination(root, "exit"), spec))


@pytest.mark.parametrize(
    "fault", ["lost", "cancel", "exit", "before", "settlement", "refuse", "changed"]
)
async def test_restart(root, fault, monkeypatch):
    spec = simple(root, ref="89")
    if fault == "exit":
        child = multiprocessing.get_context("spawn").Process(target=crash, args=(root,))
        child.start()
        child.join(60)
        if child.is_alive():
            child.kill()
            child.join()
        assert child.exitcode == 72
    else:
        store = StateStore(root / "state.db")
        if fault == "settlement":
            store.conn.execute("""CREATE TRIGGER fail BEFORE INSERT ON record_states
                WHEN NEW.entity='C' BEGIN SELECT RAISE(ABORT,'lost'); END""")
        if fault == "before":
            begin = store.begin_write

            def stop(intent):
                begin(intent)
                if intent.target_entity == "C":
                    raise InterruptedError

            monkeypatch.setattr(store, "begin_write", stop)
        exc = {
            "lost": TimeoutError,
            "cancel": asyncio.CancelledError,
            "before": InterruptedError,
            "settlement": sqlite3.IntegrityError,
        }.get(fault, WriteDispatchError)
        with pytest.raises(exc):
            await run(
                root,
                Destination(root, "refuse" if fault == "changed" else fault),
                spec,
                store=store,
            )
    if fault == "changed":
        with sqlite3.connect(root / "state.db") as db:
            db.executescript("""UPDATE key_map SET target_id='7';
             UPDATE record_states SET target_id='7';
             UPDATE wal_entries SET target_id='7';""")
    dst = Destination(root)
    result = await run(root, dst, spec)
    assert dst.read("SELECT p FROM C") == ([] if fault in ("before", "changed") else [(8,)])
    assert len(dst.calls) == int(fault == "refuse")
    with closing(StateStore(root / "state.db")) as store:
        if fault == "refuse":
            assert result.state == RunState.COMPLETED
            undo = await MigrationRunner(store).rollback(
                run_id="r", target=dst, mapping=spec, confirm_sequence_gaps=True
            )
            assert undo.state == RunState.ROLLED_BACK
            assert dst.read("SELECT id FROM P") == [("7",)]
        else:
            assert store.rollback_preflight("r")[1]
            assert result.state == RunState.QUARANTINE_REVIEW


async def test_chunk_boundary(root):
    spec = simple(root, ref="89")
    with sqlite3.connect(root / "src.db") as db:
        db.executemany("INSERT INTO C VALUES(?,?)", ((str(i), "89") for i in range(10000)))
        db.execute("INSERT INTO C VALUES('bad','99')")
    dst = Destination(root)
    result = await run(root, dst, spec)
    assert dst.read("SELECT COUNT(*) FROM C JOIN P ON CAST(C.p AS TEXT)=P.id WHERE P.id='8'") == [
        (10001,)
    ]
    assert result.blocked_count == 1
    assert sorted(len(rows) for e, rows in dst.calls if e == "C") == [1, 10000]


@pytest.mark.parametrize("protocol", ["openapi", "yaml", "upsert"])
@pytest.mark.parametrize("echo", [7, "8", None, "omit", 8])
async def test_echo(root, protocol, echo, monkeypatch):
    setup(
        root,
        """
        CREATE TABLE P(id INTEGER PRIMARY KEY, budget INTEGER);
        CREATE TABLE C(id INTEGER PRIMARY KEY, p INTEGER REFERENCES P(id), label TEXT);
        CREATE TABLE D(id INTEGER PRIMARY KEY,c INTEGER REFERENCES C(id));
        INSERT INTO P VALUES(89,42);
        INSERT INTO C VALUES(11,89,'first'),(12,89,'second');
        INSERT INTO D VALUES(21,11),(22,12);
    """,
        """
        CREATE TABLE P(id INTEGER PRIMARY KEY,budget INTEGER);
        CREATE TABLE C(id INTEGER PRIMARY KEY,p INTEGER REFERENCES P(id),label TEXT);
        CREATE TABLE D(id INTEGER PRIMARY KEY,c INTEGER REFERENCES C(id));
        INSERT INTO P VALUES(7,99);
    """,
    )
    dst = Destination(root)
    catalog = await dst.discover_schema()
    spec = mapping(P=dict(budget="budget"), C=dict(p="p", label="label"), D=dict(c="c"))
    calls = []
    deletes = []
    upsert = protocol == "upsert"
    if upsert:
        catalog.entities["C"].supports_upsert = True
        catalog.entities["C"].external_id_field = "label"
        with sqlite3.connect(root / "dst.db") as db:
            db.execute("INSERT INTO C VALUES(1,7,'first')")

    def handle(request):
        name, _, key = request.url.path.strip("/").partition("/")
        assert name in {"P", "C", "D"}
        with closing(sqlite3.connect(root / "dst.db")) as db, db:
            db.execute("PRAGMA foreign_keys=ON")
            if request.method == "GET":
                db.row_factory = sqlite3.Row
                return httpx.Response(
                    200, json=[dict(r) for r in db.execute(f"SELECT * FROM {name}")]
                )
            if request.method == "DELETE":
                deletes.append(request.url.path)
                db.execute(f"DELETE FROM {name} WHERE id=?", (key,))
                return httpx.Response(204)
            body = json.loads(request.content)
            calls.append((request.method, name, dict(body)))
            first = body.get("label") == "first"
            updated = upsert and first
            if first and echo == 7:
                body["p"] = 7
            if updated:
                db.execute("UPDATE C SET p=? WHERE id=1", (body["p"],))
                pk = 1
            else:
                columns = ",".join(body)
                marks = ",".join("?" for _ in body)
                pk = db.execute(
                    f"INSERT INTO {name}({columns}) VALUES({marks})", tuple(body.values())
                ).lastrowid
            receipt = {"id": pk, "created": not updated}
            if first and echo != "omit":
                receipt["p"] = echo
            return httpx.Response(
                200 if updated else 201,
                json=(receipt if protocol == "openapi" else {"result": receipt}),
            )

    transport = httpx.MockTransport(handle)
    if protocol == "openapi":
        target = OpenAPIConnector(
            "https://example.com", allow_private_network=True, inner_transport=transport
        )
        target._catalog = catalog
        target._entity_paths = {name: f"/{name}" for name in catalog.entities}
        target._raw_spec = {"paths": {
            f"/{name}/{{id}}": {"delete": {"responses": {"204": {}}}}
            for name in catalog.entities
        }}

        async def discover():
            return catalog

        monkeypatch.setattr(target, "discover_schema", discover)
    else:
        target = YAMLSpecConnector(
            YAMLConnectorSpec.from_yaml("""
system_name: destination
base_url: https://example.com
auth_profile: test
allow_private_network: true
entities: {}
default_entity:
  read: {path: "/{entity}"}
  insert:
    method: POST
    path: "/{entity}"
    id_jmespath: 'result."id"'
  upsert:
    method: PUT
    path: "/{entity}"
    id_jmespath: 'result."id"'
    created_jmespath: 'result."created"'
  delete: {method: DELETE, path: "/{entity}/{id}"}
"""),
            inner_transport=transport,
        )
        target.seed_catalog(catalog)
    valid = echo in ("omit", 8)
    async with aclosing(target):
        result = await run(root, target, spec)
        assert dst.read("SELECT C.id,P.id,P.budget FROM C JOIN P ON C.p=P.id ORDER BY C.id") == [
            (1, 7, 99) if echo == 7 else (1, 8, 42),
            (2, 8, 42),
        ]
        assert [call for call in calls if call[1] == "C"] == [
            ("PUT" if upsert else "POST", "C", {"p": 8, "label": label})
            for label in ("first", "second")
        ]
        assert (
            result.state,
            result.reconciliation.passed,
            dst.read("SELECT c FROM D ORDER BY c"),
        ) == (
            (RunState.COMPLETED, True, [(1,), (2,)])
            if valid
            else (RunState.QUARANTINE_REVIEW, False, [(2,)])
        )
        assert len(calls) == 4 + valid
        with closing(StateStore(root / "state.db")) as state:
            assert state.lookup_target_ids_map("r", "C") == (
                {"11": "1", "12": "2"} if valid else {"12": "2"}
            )
            entries = {w.source_id: w.action for w in state.get_applied_wal_reverse("r")}
            assert entries["11"] == (
                ("UPDATED" if upsert else "CREATED") if valid else "UNRESOLVED"
            )
            assert entries["12"] == "CREATED"
            if not valid:
                assert state.unresolved_writes("r") == {("C", "11")}
                assert state.get_record_status("r", "D", "21") == "BLOCKED_ON_PARENT"
                assert (await run(root, target, spec)).state == RunState.QUARANTINE_REVIEW
                assert len(calls) == 4
            undo = await MigrationRunner(state).rollback(
                run_id="r", target=target, mapping=spec, confirm_sequence_gaps=True
            )
            if not valid or upsert:
                assert undo.error_message and not deletes
            else:
                assert undo.state == RunState.ROLLED_BACK
                assert sorted(deletes) == ["/C/1", "/C/2", "/D/1", "/D/2", "/P/8"]


@pytest.mark.parametrize("protocol", ["openapi", "yaml"])
async def test_sparse_http_source(root, protocol, monkeypatch):
    spec = simple(root, nullable="DEFAULT 7")
    dst = Destination(root)
    catalog = await SQLConnector(f"sqlite:///{root / 'src.db'}").discover_schema()
    source = http_source(
        protocol, monkeypatch, catalog, [{"id": "89", "uid": "8", "code": "right"}],
        [{"id": "a"}, {"id": "b", "ref": None}, {"id": "c", "ref": "89"}],
    )
    async with aclosing(source):
        result = await run(root, dst, spec, source=source)
    assert result.state == RunState.COMPLETED
    assert dst.read("SELECT * FROM C ORDER BY id") == [("a", 7), ("b", None), ("c", 8)]
    assert len([e for e, _ in dst.calls if e == "C"]) == 3


def http_source(protocol, monkeypatch, catalog, parents, children):
    def handle(request):
        rows = parents if request.url.path == "/P" else children
        return httpx.Response(200, json=rows)

    transport = httpx.MockTransport(handle)
    if protocol == "openapi":
        source = OpenAPIConnector(
            "https://example.com", allow_private_network=True, inner_transport=transport
        )
        source._catalog = catalog

        async def discover():
            return catalog

        monkeypatch.setattr(source, "discover_schema", discover)
    else:
        source = YAMLSpecConnector(
            YAMLConnectorSpec.from_yaml("""
system_name: source
base_url: https://example.com
auth_profile: test
allow_private_network: true
entities: {}
default_entity:
  read: {path: "/{entity}"}
"""),
            inner_transport=transport,
        )
        source.seed_catalog(catalog)
    return source


async def test_different_arrow_types_in_source_batches(root):
    spec = simple(root, parent="7")
    with sqlite3.connect(root / "src.db") as db:
        db.execute("INSERT INTO P VALUES('007','9','other')")

    class Mixed(SQLConnector):
        async def read_batches(self, entity, **kwargs):
            if entity == "C":
                yield pa.table({"id": ["a"], "ref": [7]})
                yield pa.table({"id": ["b"], "ref": ["007"]})
            else:
                async for batch in super().read_batches(entity, **kwargs):
                    yield batch

    dst = Destination(root)
    await run(root, dst, spec, source=Mixed(f"sqlite:///{root / 'src.db'}"))
    assert dst.read("SELECT * FROM C ORDER BY id") == [("a", 8), ("b", 9)]


@pytest.mark.parametrize("case", ["mapping", "omitted", "alias", "unbound"])
async def test_prior_relationship_needs_same_authorization(root, case):
    spec = simple(root, ref="89")
    dst = Destination(root)
    await run(root, dst, spec)
    assert dst.read("SELECT p FROM C") == [(8,)]
    if case == "mapping":
        spec.entities[1].field_mappings[-1] = FieldMapping(
            target_field="p", mapping_kind="constant", constant_value="8"
        )
    elif case == "omitted":
        spec.entities[1].field_mappings.pop()
    else:
        with sqlite3.connect(root / "state.db") as db:
            if case == "alias":
                db.execute("INSERT INTO hygiene_lineage VALUES('r','P','7','89')")
            else:
                db.execute("UPDATE write_intents SET migration_digest=NULL WHERE source_entity='C'")
    result = await run(root, dst, spec)
    assert result.state == RunState.QUARANTINE_REVIEW
    assert not result.reconciliation.passed
    assert [e for e, _ in dst.calls] == ["P", "C"]
    with closing(StateStore(root / "state.db")) as store:
        assert ("C", "c") in store.unresolved_writes("r")
        assert not store.verified_parent_keys("r", "C", "C")
        assert store.rollback_preflight("r")[1]


async def test_removed_scope_cannot_change_refusal_to_native(root):
    spec = simple(root, ref="89")
    with pytest.raises(WriteDispatchError):
        await run(root, Destination(root, "refuse"), spec)
    spec.entities.pop(0)
    dst = Destination(root)
    with pytest.raises(RuntimeError, match="scope changed"):
        await run(root, dst, spec)
    assert not dst.calls
    with closing(StateStore(root / "state.db")) as store:
        assert store.rollback_preflight("r")[1]
        assert ("P", "89") in store.unresolved_writes("r")


async def test_staged_approval_preserves_cycle_alias(root):
    setup(
        root,
        """
        CREATE TABLE P(id TEXT PRIMARY KEY, label TEXT, manager TEXT REFERENCES P(id));
        INSERT INTO P VALUES('1','Alice',NULL),('2','Alice',NULL),('3','Bob','2');
    """,
        """
        CREATE TABLE P(id TEXT PRIMARY KEY, label TEXT, manager TEXT REFERENCES P(id));
    """,
    )
    spec = mapping(P=dict(id="id", label="label", manager="manager"))
    spec.entities[0].fuzzy_match_fields = ["label"]
    dst = Destination(root)
    for db in ("fresh", "restored"):
        path = root / db
        result = await run(root, dst, spec, store=StateStore(path))
        assert result.state == RunState.COMPLETED
        assert dst.read("SELECT id,manager FROM P ORDER BY id") == [("1", None), ("3", "1")]
        with closing(StateStore(path)) as state:
            assert state.lookup_target_id("r", "P", "2") == "1"
            undo = await MigrationRunner(state).rollback(
                run_id="r", target=dst, mapping=spec, confirm_sequence_gaps=True
            )
            assert undo.state == RunState.ROLLED_BACK
        assert not dst.read("SELECT * FROM P")
