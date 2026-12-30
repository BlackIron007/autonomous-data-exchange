"""Destination effects, selector drift and current parity across process boundaries."""

import json
import sqlite3

import httpx
import pytest
from test_undo_receipts import seed

from gtadx.api.manager import ControlPlaneManager
from gtadx.connectors.openapi import OpenAPIConnector
from gtadx.connectors.sql import SQLConnector
from gtadx.connectors.yaml_spec import YAMLConnectorSpec, YAMLSpecConnector
from gtadx.engine.certificate import AuditCertificateGenerator
from gtadx.engine.runner import MigrationRunner
from gtadx.engine.state import StateStore
from gtadx.hitl.gates import RunState
from gtadx.schema.ir import EntityMapping, FieldMapping, MappingSpec

HOST = "https://93.184.216.34"
DDL = "CREATE TABLE Item(id TEXT PRIMARY KEY, code TEXT UNIQUE)"


@pytest.fixture
def db(tmp_path, monkeypatch):
    monkeypatch.setenv("GTADX_TEMP_DIR", str(tmp_path / "stage"))
    conn = sqlite3.connect(tmp_path / "dest.db", isolation_level=None)
    conn.execute(DDL)
    yield conn
    conn.close()


def rows(db):
    return db.execute("SELECT * FROM Item ORDER BY id").fetchall()


async def migrate(path, target, records):
    src = path / "source.db"
    with sqlite3.connect(src) as source:
        source.execute(DDL)
        source.executemany("INSERT INTO Item VALUES (?,?)", records)
    source.close()
    mapping = MappingSpec(entities=[EntityMapping(
        source_entity="Item", target_entity="Item",
        field_mappings=[FieldMapping(source_field=k, target_field=k) for k in ("id", "code")],
    )])
    store = StateStore(path / "ledger.db")
    connector = SQLConnector(f"sqlite:///{src}")
    result = await MigrationRunner(store).run(
        run_id="r", source=connector, target=target, mapping=mapping, auto_approve=True,
    )
    assert result.state == RunState.COMPLETED and result.reconciliation.passed
    store.close()
    connector.close()
    return mapping


class Service:
    def __init__(self, db, case):
        self.db = db
        self.calls = []
        self.case = case
        name = "code" if case in ("code", "cycle") else "id"
        self.route = "/Item/{" + name + "}"
        self.param = {
            "name": name, "in": "path", "required": True,
            "schema": {"type": "integer" if case == "integer" else "string"},
        }
        collection = {"post": {"requestBody": {"content": {
            "application/json": {"schema": {"$ref": "#/components/schemas/Item"}}
        }}}}
        self.paths = {
            "/Item": collection,
            self.route: {"delete": {"parameters": [self.param]}, "patch": {}},
            "/Parent": collection, "/Parent/{id}": {"delete": {}},
        }
        if case == "literal":
            self.paths["/Item/archived"] = {"delete": {}}
        self.schema = {"x-primary-key": "id", "properties": {
            k: {"type": "string"} for k in ("id", "code", "parent")
        }}

    def connector(self):
        return OpenAPIConnector(HOST, inner_transport=httpx.MockTransport(self.respond))

    def respond(self, request):
        path = request.url.path
        if path == "/openapi.json":
            return httpx.Response(200, json={
                "paths": self.paths, "components": {"schemas": {"Item": self.schema}},
            })
        if request.method == "GET":
            return httpx.Response(200, json=[dict(id=i, code=c) for i, c in rows(self.db)])
        if request.method == "POST":
            row = json.loads(request.content)
            self.db.execute("INSERT INTO Item VALUES (?,?)", (row["id"], row["code"]))
            return httpx.Response(201, json=row)
        self.calls.append((request.method, str(request.url.raw_path), request.content))
        key = path.split("/")[-1]
        if path.startswith("/Parent/"):
            self.db.execute("DELETE FROM Parent WHERE id=?", (key,))
        elif self.case == "literal":
            self.db.execute("DELETE FROM Item WHERE id='B'")
        else:
            column = "code" if self.case in ("code", "cycle") else "id"
            if self.case == "integer":
                key = str(int(key))
            op = "DELETE FROM Item" if request.method == "DELETE" else "UPDATE Item SET parent=NULL"
            self.db.execute(f"{op} WHERE {column}=?", (key,))
        return httpx.Response(204)


async def undo(path, target, mapping):
    store = StateStore(path / "ledger.db")
    result = await MigrationRunner(store).rollback(run_id="r", target=target, mapping=mapping)
    store.close()
    store = StateStore(path / "ledger.db")
    assert result.state == store.get_run_state("r")
    pending = store.get_applied_wal_reverse("r")
    verified = list(store.verified_compensations("r"))
    assert len(verified) == result.compensated_count
    store.close()
    return result.state.value, len(verified), len(pending)


@pytest.mark.parametrize("case", ["code", "literal", "integer", "exact", "cycle", "valid_cycle"])
async def test_route(tmp_path, db, case):
    service = Service(db, case)
    target = service.connector()
    key = {"literal": "archived", "integer": "007"}.get(case, "A")
    old = "7" if case == "integer" else "B"
    db.execute("INSERT INTO Item VALUES (?,'A')", (old,))
    cycle = case.endswith("cycle")
    if cycle:
        db.executescript("""
            ALTER TABLE Item ADD COLUMN parent TEXT;
            UPDATE Item SET parent='Q';
            INSERT INTO Item VALUES ('A','fresh','P');
            CREATE TABLE Parent(id TEXT PRIMARY KEY);
            INSERT INTO Parent VALUES ('P');
        """)
        store, mapping = seed(tmp_path / "ledger.db", cycle=True)
        store.close()
        await target.discover_schema()
    else:
        mapping = await migrate(tmp_path, target, [(key, "fresh")])
    await target.aclose()
    before = rows(db)
    target = service.connector()
    outcome = await undo(tmp_path, target, mapping)
    await target.aclose()
    count = 3 if cycle else 1
    ok = case in ("exact", "valid_cycle")
    parent = db.execute("SELECT * FROM Parent").fetchall() if cycle else []
    print(case, before, rows(db), parent, service.calls, outcome)
    assert len(service.calls) == (count if ok else 0)
    assert rows(db) == ([before[-1]] if ok else before)
    assert parent == ([("P",)] if case == "cycle" else [])
    assert outcome[1:] == ((count, 0) if ok else (0, count))
    assert (outcome[0] == "ROLLED_BACK") == ok


@pytest.mark.parametrize("case", ["A", "X", "unchanged"])
async def test_sql(tmp_path, db, case):
    uri = f"sqlite:///{tmp_path / 'dest.db'}"
    db.execute("INSERT INTO Item VALUES ('B',?)", (case,))
    target = SQLConnector(uri)
    mapping = await migrate(tmp_path, target, [("A", "fresh")])
    target.close()
    ok = case == "unchanged"
    if not ok:
        db.executescript("""
            ALTER TABLE Item RENAME TO previous;
            CREATE TABLE Item(id TEXT UNIQUE, code TEXT PRIMARY KEY);
            INSERT INTO Item SELECT * FROM previous;
            DROP TABLE previous;
        """)
    before = rows(db)
    target = SQLConnector(uri)
    calls = []
    from sqlalchemy import event
    event.listen(target._engine, "before_cursor_execute",
                 lambda c, cur, sql, args, ctx, many: calls.append((sql, args))
                 if sql.startswith(("DELETE", "UPDATE")) else None)
    outcome = await undo(tmp_path, target, mapping)
    target.close()
    print(case, before, rows(db), calls, outcome)
    assert rows(db) == ([("B", case)] if ok else before)
    assert len(calls) == int(ok)
    assert outcome[1:] == (int(ok), int(not ok))
    assert (outcome[0] == "ROLLED_BACK") == ok


async def test_partial_report(tmp_path, db):
    calls = []

    def respond(request):
        if request.method == "POST":
            row = json.loads(request.content)
            db.execute("INSERT INTO Item VALUES (?,?)", (row["id"], row["code"]))
            return httpx.Response(201, json=row)
        if request.method == "GET":
            return httpx.Response(200, json=[dict(id=i, code=c) for i, c in rows(db)])
        ids = request.url.params["ids"].split(",")
        calls.append(ids)
        results = []
        for key in ids:
            if key == "A" or len(calls) > 1:
                db.execute("DELETE FROM Item WHERE id=?", (key,))
                results.append({"id": key, "success": True})
            else:
                results.append({"id": key, "success": False, "errors": [{"code": "REFUSED"}]})
        return httpx.Response(200, json=results)

    spec = YAMLConnectorSpec.model_validate(dict(
        system_name="dst", base_url=HOST,
        entities={"Item": {
            "fields": [{"name": k, "field_type": "string"} for k in ("id", "code")],
            "read": {"path": "/Item"}, "insert": {"method": "POST", "path": "/Item"},
            "batch_delete": {"path": "/Item", "refusal_codes": ["REFUSED"]},
        }},
    ))
    target = YAMLSpecConnector(spec, inner_transport=httpx.MockTransport(respond))
    mapping = await migrate(tmp_path, target, [("A", "first"), ("B", "second")])
    outcome = await undo(tmp_path, target, mapping)
    manager = ControlPlaneManager(state_db_path=tmp_path / "ledger.db")
    summary = manager.get_run_summary("r")
    ledger = manager.runner.ledger
    assert ledger.get_reconciliation_report("r")["passed"]
    generator = AuditCertificateGenerator()
    cert = generator.generate(run_id="r", state_store=manager.state, ledger=ledger)
    matched = "100% Match" in generator.render_html(cert)
    print(rows(db), calls, outcome, summary["record_counts"], summary["rollback_error"]["code"],
          bool(summary["reconciliation"]), matched)
    assert rows(db) == [("B", "second")] and outcome[1:] == (1, 1)
    assert not matched and cert.reconciliation is None and summary["reconciliation"] is None
    retry = await manager.runner.rollback(run_id="r", target=target, mapping=mapping)
    assert retry.state == RunState.ROLLED_BACK and rows(db) == [] and calls[-1] == ["B"]
    assert manager.get_run_summary("r")["reconciliation"] is None
    manager.state.close()
    await target.aclose()
