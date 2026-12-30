"""Reopen real write ledgers against adversarial destination metadata."""

import asyncio
import sqlite3
from contextlib import closing

import httpx
import pytest
from test_undo_identity import Service, migrate, rows, undo
from test_undo_identity import db as db

from gtadx.api.manager import ControlPlaneManager
from gtadx.connectors.sql import SQLConnector
from gtadx.connectors.yaml_spec import YAMLConnectorSpec, YAMLSpecConnector
from gtadx.engine.certificate import AuditCertificateGenerator
from gtadx.engine.runner import MigrationRunner
from gtadx.engine.state import StateStore
from gtadx.hitl.gates import RunState


@pytest.mark.parametrize("case", [
    "path", "ref", "alias", "encoded", "case", "missing", "ambiguous", "conflict",
    "wrong_key", "changed_type", "encoded_literal", "other_name", "missing_type",
])
async def test_openapi_revalidation(tmp_path, db, case):
    service = Service(db, "exact")
    target = service.connector()
    key = "a ?#%" if case in ("encoded", "encoded_literal") else "007"
    mapping = await migrate(tmp_path, target, [(key, "fresh")])
    route = service.paths[service.route]
    if case == "path":
        route["parameters"] = route["delete"].pop("parameters")
    if case == "ref":
        route["parameters"] = [{"$ref": "#/components/parameters/missing"}]
    if case in ("alias", "case", "other_name"):
        alias = "ID" if case == "case" else "itemKey"
        service.paths["/Item/{" + alias + "}"] = service.paths.pop(service.route)
        service.param["name"] = alias
        if case == "alias":
            service.param["x-primary-key"] = "id"
    if case == "missing":
        del service.schema["properties"]["id"]
    if case == "ambiguous":
        service.paths["/Item/{other}"] = {"delete": {}}
    if case == "conflict":
        route["parameters"] = [dict(service.param, schema={"type": "integer"})]
    if case == "wrong_key":
        service.schema["x-primary-key"] = "code"
    if case == "changed_type":
        service.schema["properties"]["id"]["type"] = "integer"
        service.param["schema"]["type"] = "integer"
    if case == "encoded_literal":
        service.paths["/Item/a%20%3F%23%25"] = {"delete": {}}
    if case == "missing_type":
        service.param["schema"] = {}
    ok = case in ("path", "alias", "encoded")
    # Reuse the warm migration connector. Every Undo must revalidate its cache.
    outcome = await undo(tmp_path, target, mapping)
    await target.aclose()
    assert outcome[1:] == (int(ok), int(not ok))
    assert rows(db) == ([] if ok else [(key, "fresh")])
    expected = "a%20%3F%23%25" if case == "encoded" else key
    assert service.calls == ([("DELETE", f"b'/Item/{expected}'", b"")] if ok else [])


@pytest.mark.parametrize("definition", [
    "id TEXT, code TEXT, PRIMARY KEY(id,code)",
    "id TEXT, code TEXT, PRIMARY KEY(code,id)",
    "id INTEGER PRIMARY KEY, code TEXT",
    "other TEXT PRIMARY KEY, code TEXT",
    "ID TEXT PRIMARY KEY, code TEXT",
    "id TEXT COLLATE NOCASE PRIMARY KEY, code TEXT",
])
async def test_sql_rebuild(tmp_path, db, definition):
    uri = f"sqlite:///{tmp_path / 'dest.db'}"
    with closing(SQLConnector(uri)) as target:
        mapping = await migrate(tmp_path, target, [("1", "fresh")])
    db.executescript(f"""
        ALTER TABLE Item RENAME TO retained;
        CREATE TABLE Item({definition});
        INSERT INTO Item SELECT * FROM retained;
    """)
    with closing(SQLConnector(uri)) as target:
        assert (await undo(tmp_path, target, mapping))[1:] == (0, 1)
        assert db.execute("SELECT count(*) FROM Item").fetchone() == (1,)
        db.executescript("""
            DROP TABLE Item;
            ALTER TABLE retained RENAME TO Item;
            ALTER TABLE Item ADD COLUMN harmless TEXT;
        """)
        assert (await undo(tmp_path, target, mapping)) == ("ROLLED_BACK", 1, 0)
        assert rows(db) == []


@pytest.mark.parametrize("fault", ["endpoint", "ledger", "contract", "legacy", "absent"])
async def test_authority_cannot_be_replaced(tmp_path, db, fault):
    uri = f"sqlite:///{tmp_path / 'dest.db'}"
    with closing(SQLConnector(uri)) as target:
        mapping = await migrate(tmp_path, target, [("A", "fresh")])
    db.execute("INSERT INTO Item VALUES ('B','A')")
    if fault == "endpoint":
        other = tmp_path / "other.db"
        with closing(sqlite3.connect(other)) as other_db:
            db.backup(other_db)
        uri = f"sqlite:///{other}"
    elif fault == "absent":
        db.execute("DELETE FROM Item WHERE id='A'")
    else:
        with closing(StateStore(tmp_path / "ledger.db")) as store, store.conn:
            store.conn.execute({
                "ledger": "UPDATE wal_entries SET target_id='B'",
                "contract": "DELETE FROM destination_identities",
                "legacy": "UPDATE wal_entries SET address_binding=NULL",
            }[fault])
    with closing(SQLConnector(uri)) as target:
        result = await undo(tmp_path, target, mapping)
    if fault == "absent":
        assert result == ("ROLLED_BACK", 1, 0) and rows(db) == [("B", "A")]
        with closing(StateStore(tmp_path / "ledger.db")) as store:
            assert next(iter(store.verified_compensations("r"))).undo_evidence == "ABSENT"
    else:
        assert result[1:] == (0, 1) and rows(db) == [("A", "fresh"), ("B", "A")]
        if fault == "endpoint":
            with closing(sqlite3.connect(other)) as other_db:
                assert rows(other_db) == rows(db)


async def test_interruption_drift_and_recovery(tmp_path, db):
    uri = f"sqlite:///{tmp_path / 'dest.db'}"
    path = tmp_path / "ledger.db"
    generator = AuditCertificateGenerator()
    with closing(SQLConnector(uri)) as target:
        mapping = await migrate(tmp_path, target, [("A", "fresh"), ("B", "A")])
        with closing(StateStore(path)) as store:
            runner = MigrationRunner(store)
            report = runner.ledger.get_reconciliation_report("r")
            assert report["passed"]
            cert = generator.generate(run_id="r", state_store=store, ledger=runner.ledger)
            assert "100% Match" in generator.render_html(cert)
            target.compensation_chunk_size = lambda *_: 1
            register = store.begin_compensation

            def interrupt(entries):
                if entries[0].target_id == "A":
                    raise asyncio.CancelledError
                register(entries)

            store.begin_compensation = interrupt
            with pytest.raises(asyncio.CancelledError):
                await runner.rollback(run_id="r", target=target, mapping=mapping)
    assert rows(db) == [("A", "fresh")]
    db.executescript("""
        ALTER TABLE Item RENAME TO saved;
        CREATE TABLE Item(id TEXT UNIQUE, code TEXT PRIMARY KEY);
        INSERT INTO Item SELECT * FROM saved;
    """)
    manager = ControlPlaneManager(state_db_path=path)
    manager._run_configs["r"] = dict(mapping=mapping, target_conn_id="dst", source_conn_id="src")
    with closing(manager.state), closing(SQLConnector(uri)) as target:
        manager.build_connector = lambda _: target
        for stage in ("interrupted", "drift", "restored"):
            if stage == "drift":
                assert (await manager.rollback_run("r")).failed_count == 1
                assert rows(db) == [("A", "fresh")]
            if stage == "restored":
                db.executescript("DROP TABLE Item; ALTER TABLE saved RENAME TO Item;")
                assert (await manager.rollback_run("r")).state == RunState.ROLLED_BACK
                assert rows(db) == []
            assert manager.runner.ledger.get_reconciliation_report("r") == report
            assert manager.get_run_summary("r")["reconciliation"] is None
            cert = generator.generate(
                run_id="r", state_store=manager.state, ledger=manager.runner.ledger,
            )
            assert cert.reconciliation is None
            assert "100% Match" not in generator.render_html(cert)
            assert generator.render_pdf(cert).startswith(b"%PDF")


async def test_literal_holds_only_unsafe_member(tmp_path, db):
    service = Service(db, "exact")
    service.paths["/Item/reserved"] = {"delete": {}}
    target = service.connector()
    mapping = await migrate(tmp_path, target, [("reserved", "one"), ("B", "two")])
    assert (await undo(tmp_path, target, mapping))[1:] == (1, 1)
    assert rows(db) == [("reserved", "one")]
    assert service.calls == [("DELETE", "b'/Item/B'", b"")]
    manager = ControlPlaneManager(state_db_path=tmp_path / "ledger.db")
    with closing(manager.state):
        summary = manager.get_run_summary("r")
        assert summary["rollback_error"]["code"] == "ROLLBACK_PARTIAL"
        assert summary["reconciliation"] is None
        assert manager.runner.ledger.get_reconciliation_report("r")["passed"]
    del service.paths["/Item/reserved"]
    with closing(StateStore(tmp_path / "ledger.db")) as store:
        retry = await MigrationRunner(store).rollback(run_id="r", target=target, mapping=mapping)
        assert retry.state == RunState.ROLLED_BACK and retry.compensated_count == 1
        assert len(list(store.verified_compensations("r"))) == 2
        assert not store.get_applied_wal_reverse("r")
    assert rows(db) == [] and len(service.calls) == 2
    await target.aclose()


async def test_yaml_operation_drift_after_refusal(tmp_path, db):
    service = Service(db, "exact")
    attempts = []

    def respond(request):
        if request.method != "DELETE":
            return service.respond(request)
        attempts.append(request.url.path)
        if len(attempts) == 1:
            return httpx.Response(200, json=[
                {"id": "A", "success": False, "errors": [{"code": "REFUSED"}]},
            ])
        db.execute("DELETE FROM Item WHERE id='A'")
        return httpx.Response(200, json=[{"id": "A", "success": True}])

    spec = YAMLConnectorSpec.model_validate(dict(
        system_name="dst", base_url="https://93.184.216.34", entities={"Item": {
            "fields": [{"name": k, "field_type": "string"} for k in ("id", "code")],
            "insert": {"method": "POST", "path": "/Item"}, "read": {"path": "/Item"},
            "batch_delete": {"path": "/items", "refusal_codes": ["REFUSED"]},
        }},
    ))
    target = YAMLSpecConnector(spec, inner_transport=httpx.MockTransport(respond))
    mapping = await migrate(tmp_path, target, [("A", "fresh")])
    assert (await undo(tmp_path, target, mapping))[1:] == (0, 1)
    spec.entities["Item"].batch_delete.path = "/unrelated"
    assert (await undo(tmp_path, target, mapping))[1:] == (0, 1)
    assert attempts == ["/items"] and rows(db) == [("A", "fresh")]
    spec.entities["Item"].batch_delete.path = "/items"
    assert (await undo(tmp_path, target, mapping)) == ("ROLLED_BACK", 1, 0)
    assert attempts == ["/items", "/items"] and rows(db) == []
    await target.aclose()
