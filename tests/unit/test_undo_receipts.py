"""Exercise external effects separately from Undo bookkeeping."""

import asyncio
import json
import sqlite3

import httpx
import mcp.types as mcp
import pytest

from gtadx.api.manager import ControlPlaneManager
from gtadx.connectors.base import (
    CompensateBatchResult,
    CompensationEvidence,
    call_compensate_batch,
    compensation_request,
)
from gtadx.connectors.graphql import GraphQLConnector
from gtadx.connectors.identity import DestinationIdentity, destination_identities, fingerprint
from gtadx.connectors.mcp import MCPBridgeConnector
from gtadx.connectors.sql import SQLConnector
from gtadx.connectors.yaml_spec import YAMLConnectorSpec, YAMLSpecConnector
from gtadx.engine.certificate import AuditCertificateGenerator
from gtadx.engine.runner import MigrationRunner
from gtadx.engine.state import StateStore, WALAction, WriteIntent
from gtadx.hitl.gates import GateName, RunState
from gtadx.schema.ir import EntityMapping, EntitySchema, FieldSchema, MappingSpec, SchemaCatalog


def original_catalog(protocol="graphql"):
    return SchemaCatalog(system_name="dst", protocol=protocol, entities={
        name: EntitySchema(name=name, primary_key="id", fields=[
            FieldSchema(name="id", field_type="string", is_primary_key=True),
        ]) for name in ("Item", "Parent")
    })


def introspection():
    return httpx.Response(200, json={"data": {"__schema": {"types": [
        {"kind": "OBJECT", "name": name, "fields": [
            {"name": "id", "type": {"kind": "SCALAR", "name": "ID"}},
        ]} for name in ("Item", "Parent")
    ]}}})


class Endpoint:
    def __init__(self, db, case):
        self.db = db
        self.case = case
        self.calls = []
        self.tool = mcp.Tool(name="change", inputSchema={"type": "object"})

    async def list_resources(self):
        return mcp.ListResourcesResult(resources=[
            mcp.Resource(name=name, uri=f"test:///{name}") for name in ("Item", "Parent")
        ])

    async def list_tools(self):
        return mcp.ListToolsResult(
            tools=[
                self.tool,
                mcp.Tool(name="remove_parent", inputSchema={"type": "object"}),
            ]
        )

    async def call_tool(self, name, arguments):
        self.calls.append((name, arguments))
        if self.case == "mcp_error":
            return mcp.CallToolResult(isError=True, content=[])
        if self.case == "mcp_success":
            if "parent" in arguments:
                self.db.execute("UPDATE Item SET parent=NULL WHERE id=?", (arguments["id"],))
                return mcp.CallToolResult(structuredContent={"updated": arguments}, content=[])
            table = "Parent" if name == "remove_parent" else "Item"
            self.db.execute(f"DELETE FROM {table} WHERE id=?", (arguments["id"],))
            return mcp.CallToolResult(
                content=[
                    mcp.TextContent(
                        type="text",
                        text=json.dumps({"deletedId": arguments["id"]}),
                    )
                ]
            )
        return self.reply

    def respond(self, request):
        q = json.loads(request.content)["query"]
        if "IntrospectionQuery" in q:
            return introspection()
        self.calls.append(q)
        op = "updateItem" if "updateItem" in q else "deleteItem"
        if self.case == "cycle":
            if "updateItem" in q:
                assert 'id: "A", parent: null' in q and "item { id parent }" in q
                self.db.execute("UPDATE Item SET parent=NULL WHERE id='A'")
                data = {"updateItem": {"item": {"id": "A", "parent": None}}}
            elif "deleteParent" in q:
                assert not self.db.execute("SELECT * FROM Item").fetchall()
                self.db.execute("DELETE FROM Parent")
                data = {"deleteParent": {"deletedId": "P"}}
            else:
                assert self.db.execute("SELECT parent FROM Item").fetchone() == (None,)
                self.db.execute("DELETE FROM Item")
                data = {"deleteItem": {"deletedId": "A"}}
            return httpx.Response(200, json={"data": data})
        if self.case == "lost_patch":
            self.db.execute("UPDATE Item SET parent=NULL WHERE id='A'")
            raise httpx.ReadTimeout("synthetic diagnostic")
        if self.case == "incomplete_patch":
            return httpx.Response(200, json={"data": {"updateItem": {"item": {"id": "A"}}}})
        if self.case == "lost":
            self.db.execute("DELETE FROM Item")
            raise httpx.ReadTimeout("synthetic diagnostic")
        if self.case == "raw":
            return httpx.Response(200, text=self.reply)
        if self.case == "endpoint":
            return httpx.Response(404, text="GraphQL endpoint missing")
        if self.case == "errors":
            return httpx.Response(
                200,
                json={
                    "data": {op: None},
                    "errors": [{"message": "operation refused", "path": [op]}],
                },
            )
        if self.case == "success":
            self.db.execute("DELETE FROM Item WHERE id='A'")
        return httpx.Response(
            200, json={"data": {op: {"deletedId": "A" if self.case == "success" else "B"}}}
        )

    async def connector(self):
        if self.case.startswith("mcp"):
            bindings = {} if self.case == "mcp_missing" else {"patch": "change", "delete": "change"}
            target = MCPBridgeConnector(
                session=self,
                entity_tool_bindings={
                    "Item": bindings,
                    "Parent": {"delete": "remove_parent"},
                },
            )
            await target.discover_schema()
            return target
        return GraphQLConnector(
            "https://93.184.216.34", inner_transport=httpx.MockTransport(self.respond)
        )


@pytest.fixture
def db(tmp_path):
    conn = sqlite3.connect(tmp_path / "destination.db", isolation_level=None)
    conn.executescript("""
        CREATE TABLE Item(id TEXT PRIMARY KEY, parent TEXT);
        INSERT INTO Item VALUES ('A','P');
        CREATE TABLE Parent(id TEXT PRIMARY KEY);
        INSERT INTO Parent VALUES ('P');
    """)
    yield conn
    conn.close()


def seed(path, cycle=False, *, target=None):
    store = StateStore(path)
    store.upsert_run(run_id="r", state=RunState.COMPLETED, source_name="src", target_name="dst")
    names = ["Item", "Parent"] if cycle else ["Item"]
    if target is None:
        # The synthetic cyclic REST fixture has two collections using the same
        # Item schema, each with its own string primary key and creation log.
        identities = {
            name: DestinationIdentity.from_schema(
                "openapi3", original_catalog().entities[name],
                fingerprint("https://93.184.216.34", None, "/" + name, "Item", "string", None),
            ) for name in names
        }
    else:
        catalog = getattr(target, "_catalog", None) or original_catalog()
        identities = destination_identities(target, catalog, set(names))
    store.pin_destinations("r", identities)
    for name in names:
        store.append_wal(
            run_id="r",
            action=WALAction.CREATED,
            target_entity=name,
            target_id="A" if name == "Item" else "P",
            source_id="s",
        )
    if cycle:
        intent = WriteIntent("r", "Item", "Item", "cycle_patch", ("s",))
        store.begin_patches(intent, {"s": "digest"}, {})
        store.settle_patches(
            intent, {"s": "digest"}, {"s": "SUCCEEDED"}, {"s": ("A", {"parent": "P"})}
        )
        MigrationRunner(store).ledger.save_gate_artifact(
            run_id="r",
            gate=GateName.SCHEMA_APPROVAL,
            artifact_hash="plan",
            artifact_payload={"plan": {"rollback_order": names}},
        )
    assert not store.rollback_preflight("r")[1]
    return store, MappingSpec(
        entities=[
            EntityMapping(source_entity=name, target_entity=name, field_mappings=[])
            for name in names
        ]
    )


FAILURES = ["mcp_missing", "mcp_error", "errors", "endpoint"]


@pytest.mark.parametrize("case", [*FAILURES, "wrong", "success"])
async def test_delete(tmp_path, db, case):
    endpoint = Endpoint(db, case)
    path = tmp_path / "ledger.db"
    target = await endpoint.connector()
    store, mapping = seed(path, target=target)
    result = await MigrationRunner(store).rollback(run_id="r", target=target, mapping=mapping)
    store.close()
    store = StateStore(path)
    pending = len(store.get_applied_wal_reverse("r"))
    rows = db.execute("SELECT id FROM Item").fetchall()
    assert store.get_run_state("r") == result.state
    assert len(endpoint.calls) == int(case != "mcp_missing")
    again = await MigrationRunner(store).rollback(run_id="r", target=target, mapping=mapping)
    ok = case == "success"
    assert rows == ([] if ok else [("A",)])
    assert (result.state == RunState.ROLLED_BACK, result.compensated_count, pending) == (
        ok,
        int(ok),
        int(not ok),
    )
    assert (again.state == RunState.ROLLED_BACK) == ok
    assert len(endpoint.calls) == int(case != "mcp_missing")
    store.close()


@pytest.mark.parametrize("case", FAILURES)
async def test_patch(db, case):
    endpoint = Endpoint(db, case)
    events = []
    outcome = await call_compensate_batch(
        await endpoint.connector(),
        "Item",
        action="patch_null",
        target_ids=["A"],
        patch_fields_by_id={"A": {"parent": None}},
        on_chunk_done=lambda ok, err: events.append((ok, list(err))),
    )
    rows = db.execute("SELECT * FROM Item").fetchall()
    assert rows == [("A", "P")] and len(endpoint.calls) == int(case != "mcp_missing")
    assert events == [([], ["A"])] and not outcome.succeeded_ids


@pytest.mark.parametrize("case", [*FAILURES, "lost_patch", "incomplete_patch"])
async def test_cycle(tmp_path, db, case):
    endpoint = Endpoint(db, case)
    path = tmp_path / "ledger.db"
    target = await endpoint.connector()
    store, mapping = seed(path, cycle=True, target=target)
    for attempt in range(2):
        if attempt:
            store = StateStore(path)
        result = await MigrationRunner(store).rollback(run_id="r", target=target, mapping=mapping)
        parent = None if case == "lost_patch" else "P"
        assert db.execute("SELECT * FROM Item").fetchall() == [("A", parent)]
        assert db.execute("SELECT * FROM Parent").fetchall() == [("P",)]
        assert len(endpoint.calls) == int(case != "mcp_missing")
        assert result.state != RunState.ROLLED_BACK and result.compensated_count == 0
        pending = store.get_applied_wal_reverse("r")
        assert len(pending) == 3 and all(not e.undo_evidence for e in pending[1:])
        assert pending[0].undo_evidence == (
            "UNSUPPORTED" if case == "mcp_missing" else "UNCERTAIN"
        )
        store.close()


@pytest.mark.parametrize("case", ["mcp_success", "cycle"])
async def test_verified_cycle(tmp_path, db, case):
    path = tmp_path / "ledger.db"
    endpoint = Endpoint(db, case)
    target = await endpoint.connector()
    store, mapping = seed(path, cycle=True, target=target)
    result = await MigrationRunner(store).rollback(run_id="r", target=target, mapping=mapping)
    assert result.state == RunState.ROLLED_BACK and result.compensated_count == 3
    assert len(endpoint.calls) == 3
    assert not db.execute("SELECT * FROM Item").fetchall()
    assert not db.execute("SELECT * FROM Parent").fetchall()
    store.close()
    store = StateStore(path)
    assert store.rollback_preflight("r") == ([], None)
    assert store.count_record_statuses("r") == {"COMPENSATED": 2}
    await MigrationRunner(store).rollback(run_id="r", target=target, mapping=mapping)
    assert len(endpoint.calls) == 3
    store.close()


@pytest.mark.parametrize(
    "body",
    [
        "bad",
        "null",
        "{}",
        '{"data":null}',
        '{"data":{"deleteItem":null}}',
        '{"data":{"deleteItem":{"deletedId":"A","userErrors":[{"message":"failed"}]}}}',
        '{"data":{"deleteItem":{"deletedId":"A","success":false}}}',
        '{"data":{"deleteItem":{"deletedId":"B","deletedId":"A"}}}',
        '{"data":{"other":{"deletedId":"A"}}}',
        '{"data":{"deleteItem":{"deletedId":"A"}},"errors":[{"path":["deleteItem"]}]}',
        '{"data":{"updateItem":{"item":{"id":"A"}}}}',
        '{"data":{"updateItem":{"item":{"id":"B","parent":null}}}}',
        '{"data":{"updateItem":{"item":{"id":"A","parent":"P"}}}}',
        '{"data":{"updateItem":{"item":{"id":"A","parent":null},"errors":["failed"]}}}',
    ],
)
async def test_graphql_ambiguous(db, body):
    endpoint = Endpoint(db, "raw")
    endpoint.reply = body
    patch = "updateItem" in body
    outcome = await call_compensate_batch(
        await endpoint.connector(),
        "Item",
        action="patch_null" if patch else "delete",
        target_ids=["A"],
        patch_fields_by_id={"A": {"parent": None}} if patch else None,
    )
    assert outcome.failed_errors == {"A": "UNCERTAIN"} and len(endpoint.calls) == 1
    assert db.execute("SELECT * FROM Item").fetchall() == [("A", "P")]


@pytest.mark.parametrize(
    "text",
    [
        "OK",
        '{"id":"A"}',
        '{"deletedId":"B"}',
        '{"deletedId":"B","deletedId":"A"}',
        '{"deletedId":"A","error":"refused"}',
    ],
)
async def test_mcp_conflict_and_drift(db, text):
    endpoint = Endpoint(db, "mcp_conflict")
    endpoint.reply = mcp.CallToolResult(
        structuredContent={"deletedId": "A"},
        content=[mcp.TextContent(type="text", text=text)],
    )
    target = await endpoint.connector()
    for _ in range(2):
        result = await call_compensate_batch(target, "Item", action="delete", target_ids=["A"])
        assert result.failed_errors == {"A": "UNCERTAIN"}
        endpoint.tool.input_schema["required"] = ["changed"]
    assert len(endpoint.calls) == 1


@pytest.mark.parametrize(
    "fault",
    [
        "extra",
        "missing",
        "duplicate",
        "overlap",
        "callback",
        "entity",
        "action",
        "no_proof",
    ],
)
async def test_native_membership(tmp_path, db, fault):
    class BadBatch:
        def destination_address(self, schema):
            return "test"

        async def discover_schema(self):
            return original_catalog()

        async def compensate_batch(self, entity, *, action, target_ids, on_chunk_done, **kwargs):
            result = CompensateBatchResult()
            receipt = compensation_request(entity, action, "A").with_evidence(
                CompensationEvidence.VERIFIED
            )
            result.extend([receipt], on_chunk_done)
            if fault == "callback":
                on_chunk_done(["A"], {})
            elif fault == "extra":
                result.succeeded_ids.append("B")
            elif fault == "missing":
                result.succeeded_ids.clear()
            elif fault == "duplicate":
                result.receipts.append(receipt)
            elif fault == "overlap":
                result.failed_errors["A"] = "error"
            elif fault == "no_proof":
                result.receipts.clear()
            else:
                result.receipts[0] = receipt.model_copy(update={fault: "wrong"})
            return result

    store, mapping = seed(tmp_path / "ledger.db", target=BadBatch())
    result = await MigrationRunner(store).rollback(run_id="r", target=BadBatch(), mapping=mapping)
    assert result.state != RunState.ROLLED_BACK and result.compensated_count == 0
    assert store.rollback_preflight("r")[1]
    assert not store.count_record_statuses("r")
    assert db.execute("SELECT * FROM Item").fetchall() == [("A", "P")]
    store.close()


@pytest.mark.parametrize("failure", ["lost", "interrupt", "settlement"])
async def test_restart_after_effect(tmp_path, db, failure, monkeypatch):
    endpoint = Endpoint(db, "lost" if failure == "lost" else "success")
    path = tmp_path / "ledger.db"
    target = await endpoint.connector()
    store, mapping = seed(path, target=target)

    def interrupt(*args):
        if failure == "interrupt":
            raise asyncio.CancelledError
        raise sqlite3.OperationalError("temporary failure")

    if failure != "lost":
        monkeypatch.setattr(store, "_set_record_states_bulk", interrupt)
    task = MigrationRunner(store).rollback(run_id="r", target=target, mapping=mapping)
    if failure == "interrupt":
        with pytest.raises(asyncio.CancelledError):
            await task
    else:
        assert (await task).compensated_count == 0
    assert not store.count_record_statuses("r")
    assert not db.execute("SELECT * FROM Item").fetchall()
    store.close()
    db.execute("INSERT INTO Item VALUES ('A','replacement')")
    manager = ControlPlaneManager(state_db_path=path)
    assert manager.get_rollback_preflight("r")["rollback_error"]
    assert (await manager.start_rollback_background("r"))["status"] == "ROLLBACK_BLOCKED"
    assert (await manager.rollback_run("r")).error_message
    assert manager.get_run_summary("r")["rollback_error"]["code"] == "ROLLBACK_BLOCKED"
    assert len(manager.state.get_applied_wal_reverse("r")) == 1
    assert not any(e.event_type == "ROLLBACK_COMPLETED" for e in manager.state.list_events("r"))
    assert db.execute("SELECT * FROM Item").fetchall() == [("A", "replacement")]
    assert len(endpoint.calls) == 1
    manager.state.close()


@pytest.mark.parametrize("refusal", [True, False])
async def test_manager_mixed_retry(tmp_path, db, monkeypatch, refusal):
    path = tmp_path / "ledger.db"
    store, mapping = seed(path, target=await Endpoint(db, "success").connector())
    store.append_wal(
        run_id="r", action=WALAction.CREATED, target_entity="Item", target_id="B", source_id="other"
    )
    db.execute("INSERT INTO Item VALUES ('B',NULL)")
    store.close()
    calls = []

    def handler(request):
        if "IntrospectionQuery" in json.loads(request.content)["query"]:
            return introspection()
        tid = "B" if '"B"' in json.loads(request.content)["query"] else "A"
        calls.append(tid)
        if tid == "B" and calls.count("B") == 1:
            if not refusal:
                return httpx.Response(200, json={
                    "data": {"deleteItem": {"deletedId": "B"}},
                    "errors": [{"path": ["deleteItem"], "message": "failed"}],
                })
            return httpx.Response(
                400,
                json={
                    "errors": [
                        {"message": "invalid", "extensions": {"code": "GRAPHQL_VALIDATION_FAILED"}}
                    ]
                },
            )
        db.execute("DELETE FROM Item WHERE id=?", (tid,))
        return httpx.Response(200, json={"data": {"deleteItem": {"deletedId": tid}}})

    target = GraphQLConnector("https://93.184.216.34", inner_transport=httpx.MockTransport(handler))
    for attempt in range(2):
        manager = ControlPlaneManager(state_db_path=path)
        manager._run_configs["r"] = dict(
            mapping=mapping, source_conn_id="src", target_conn_id="dst"
        )
        monkeypatch.setattr(manager, "build_connector", lambda _: target)
        if not attempt:
            assert (await manager.start_rollback_background("r"))["status"] == "ROLLING_BACK"
            await manager._background_tasks["r"]
            expected = "ROLLBACK_PARTIAL" if refusal else "ROLLBACK_BLOCKED"
            assert manager.get_run_summary("r")["rollback_error"]["code"] == expected
            assert db.execute("SELECT id FROM Item").fetchall() == [("B",)]
            assert [e.target_id for e in manager.state.get_applied_wal_reverse("r")] == ["B"]
            assert manager.state.count_record_statuses("r") == {"COMPENSATED": 1}
        elif not refusal:
            assert (await manager.rollback_run("r")).state != RunState.ROLLED_BACK
            assert db.execute("SELECT id FROM Item").fetchall() == [("B",)]
            assert sorted(calls) == ["A", "B"]
        else:
            assert (await manager.rollback_run("r")).state == RunState.ROLLED_BACK
            assert db.execute("SELECT id FROM Item").fetchall() == []
            assert calls.count("A") == 1 and calls.count("B") == 2
        manager.state.close()


@pytest.mark.parametrize("case", ["legacy", "tamper"])
async def test_untrusted_historical_checkpoint(tmp_path, db, case):
    path = tmp_path / "ledger.db"
    endpoint = Endpoint(db, "success")
    store, mapping = seed(path, target=await endpoint.connector())
    if case == "legacy":
        with store.conn:
            store.conn.execute("UPDATE wal_entries SET status='COMPENSATED'")
        store.upsert_run(
            run_id="r", state=RunState.ROLLED_BACK, source_name="src", target_name="dst"
        )
    else:
        await MigrationRunner(store).rollback(
            run_id="r", target=await endpoint.connector(), mapping=mapping
        )
        with store.conn:
            store.conn.execute("UPDATE wal_entries SET target_id='other'")
    store.close()
    manager = ControlPlaneManager(state_db_path=path)
    assert manager.get_run_summary("r")["state"] == "FAILED"
    assert manager.list_runs()[0]["state"] == "FAILED"
    cert = AuditCertificateGenerator().generate(
        run_id="r", state_store=manager.state, ledger=manager.runner.ledger,
    )
    assert cert.run_state == RunState.FAILED and cert.wal_compensated_total == 0
    if case == "tamper":
        assert manager.state.list_run_record_crosswalk("r")[1][0]["status"] == "REVIEW_REQUIRED"
    assert manager.get_rollback_preflight("r")["rollback_error"]
    assert (await manager.rollback_run("r")).state != RunState.ROLLED_BACK
    assert len(endpoint.calls) == int(case == "tamper")
    manager.state.close()


@pytest.mark.parametrize("fault", ["silent", "exception", "wrong", "absent_patch"])
async def test_unverified_fallback(fault):
    class Target:
        async def compensate(self, entity, *, action, target_id, patch_fields):
            if fault == "exception":
                raise RuntimeError("404 NOT_FOUND metadata does not exist")
            if fault == "wrong":
                return compensation_request(entity, action, "B").with_evidence(
                    CompensationEvidence.VERIFIED
                )
            if fault == "absent_patch":
                return compensation_request(entity, action, target_id, patch_fields).with_evidence(
                    CompensationEvidence.ABSENT
                )

    patch = fault == "absent_patch"
    result = await call_compensate_batch(
        Target(),
        "Item",
        action="patch_null" if patch else "delete",
        target_ids=["A"],
        patch_fields_by_id={"A": {"parent": None}} if patch else None,
    )
    assert result.failed_errors == {"A": "UNCERTAIN"}


@pytest.mark.parametrize(
    "code, body",
    [
        (200, "bad"),
        (200, "{}"),
        (204, ""),
        (404, ""),
        (410, ""),
        (403, "not_found"),
        (200, '[{"id":"A","success":true,"errors":[{"message":"not_found"}]}]'),
        (200, '[{"id":"B","success":true}]'),
        (200, '[{"id":"A","success":true},{"id":"A","success":true}]'),
        (200, '[{"id":"B","id":"A","success":true}]'),
        (200, '[{"success":true}]'),
        (200, '[{"id":"A","success":false,"errors":[{"code":"NOT_FOUND"}]}]'),
    ],
)
async def test_batch_absence_and_correlation(db, code, body):
    calls = []

    def handler(request):
        calls.append(request.url.params["ids"])
        return httpx.Response(code, text=body)

    spec = YAMLConnectorSpec.model_validate(
        dict(
            system_name="dst",
            base_url="https://93.184.216.34",
            entities={"Item": {"batch_delete": {"path": "/items", "absent_codes": ["DELETED"]}}},
        )
    )
    target = YAMLSpecConnector(spec, inner_transport=httpx.MockTransport(handler))
    result = await call_compensate_batch(target, "Item", action="delete", target_ids=["A"])
    assert calls == ["A"] and result.failed_errors == {"A": "UNCERTAIN"}
    assert db.execute("SELECT id FROM Item").fetchall() == [("A",)]
    await target.aclose()


async def test_sql_postconditions(tmp_path, db):
    db.executescript("""
        INSERT INTO Item VALUES ('B','P');
        CREATE TRIGGER ignore_a BEFORE DELETE ON Item WHEN OLD.id='A'
        BEGIN SELECT RAISE(IGNORE); END;
        CREATE TRIGGER keep_parent AFTER UPDATE ON Item WHEN OLD.id='A'
        BEGIN UPDATE Item SET parent='P' WHERE id='A'; END;
    """)
    target = SQLConnector(f"sqlite:///{tmp_path / 'destination.db'}")
    ids = ["A", "B", "missing"]
    result = await call_compensate_batch(
        target,
        "Item",
        action="patch_null",
        target_ids=ids,
        patch_fields_by_id={tid: {"parent": None} for tid in ids},
    )
    assert result.succeeded_ids == ["B"]
    assert db.execute("SELECT * FROM Item ORDER BY id").fetchall() == [("A", "P"), ("B", None)]
    result = await call_compensate_batch(target, "Item", action="delete", target_ids=ids)
    assert result.failed_errors == {"A": "UNCERTAIN"}
    assert result.succeeded_ids == ["B", "missing"]
    assert db.execute("SELECT id FROM Item").fetchall() == [("A",)]
    target.close()


async def test_interrupted_after_verified_chunk(tmp_path, db):
    path = tmp_path / "ledger.db"
    calls = []

    def handler(request):
        tid = request.url.params["ids"]
        calls.append(tid)
        if tid == "A":
            raise asyncio.CancelledError
        db.execute("DELETE FROM Item WHERE id=?", (tid,))
        return httpx.Response(200, json=[{"id": tid, "success": True}])

    spec = YAMLConnectorSpec.model_validate(
        dict(
            system_name="dst",
            base_url="https://93.184.216.34",
            entities={"Item": {
                "fields": [{"name": "id", "field_type": "string"}],
                "batch_delete": {"path": "/items", "chunk_size": 1},
            }},
        )
    )
    target = YAMLSpecConnector(spec, inner_transport=httpx.MockTransport(handler))
    await target.discover_schema()
    store, mapping = seed(path, target=target)
    db.execute("INSERT INTO Item VALUES ('B',NULL)")
    store.append_wal(
        run_id="r", action=WALAction.CREATED, target_entity="Item", target_id="B", source_id="other"
    )
    with pytest.raises(asyncio.CancelledError):
        await MigrationRunner(store).rollback(run_id="r", target=target, mapping=mapping)
    store.close()
    store = StateStore(path)
    result = await MigrationRunner(store).rollback(run_id="r", target=target, mapping=mapping)
    assert result.state != RunState.ROLLED_BACK and calls == ["B", "A"]
    assert store.count_record_statuses("r") == {"COMPENSATED": 1}
    assert [r.target_id for r in store.get_applied_wal_reverse("r")] == ["A"]
    assert db.execute("SELECT id FROM Item").fetchall() == [("A",)]
    await target.aclose()
    store.close()


@pytest.mark.parametrize("side", ["input", "output"])
async def test_mcp_declared_schema(db, side):
    endpoint = Endpoint(db, "mcp_conflict")
    schema = {"type": "object", "required": ["confirmation"]}
    if side == "input":
        endpoint.tool.input_schema = schema
    else:
        endpoint.tool.output_schema = schema
    endpoint.reply = mcp.CallToolResult(structuredContent={"deletedId": "A"}, content=[])
    result = await call_compensate_batch(
        await endpoint.connector(), "Item", action="delete", target_ids=["A"],
    )
    assert not result.succeeded_ids and len(endpoint.calls) == int(side == "output")
    assert db.execute("SELECT id FROM Item").fetchall() == [("A",)]
