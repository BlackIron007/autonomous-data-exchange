"""HTTP write acknowledgement and destination identity across retries and restart."""

import json
import sqlite3
from contextlib import aclosing, closing

import httpx
import jmespath
import pyarrow as pa
import pytest

from gtadx.connectors.http_resilience import HTTPWritePolicy
from gtadx.connectors.odata import ODataConnector
from gtadx.connectors.openapi import OpenAPIConnector
from gtadx.connectors.sql import SQLConnector
from gtadx.connectors.yaml_spec import YAMLConnectorSpec, YAMLSpecConnector
from gtadx.engine.bulk_resilience import BulkDispatcher, BulkRetryPolicy
from gtadx.engine.runner import MigrationRunner
from gtadx.engine.state import RecordStatus, StateStore
from gtadx.hitl.gates import RunState
from gtadx.schema.ir import EntityMapping, FieldMapping, MappingSpec


def adapter(protocol, handler, client_key=False):
    transport = httpx.MockTransport(handler)
    if protocol == "openapi":
        return OpenAPIConnector(
            "https://example.com", allow_private_network=True, inner_transport=transport,
            write_policies={("parents", "insert"): HTTPWritePolicy(non_application_statuses={422})},
        )
    spec = YAMLConnectorSpec.from_yaml(f"""
system_name: test
base_url: https://example.com
allow_private_network: true
entities:
  parents:
    insert:
      method: POST
      path: /parents
      client_assigned_id: {client_key}
      write_policy: {{non_application_statuses: [422, 429]}}
    upsert: {{method: PUT, path: /parents, client_assigned_id: {client_key}}}
""")
    return YAMLSpecConnector(spec, inner_transport=transport)


@pytest.mark.parametrize(
    "protocol,code",
    [
        ("yaml", 500),
        ("yaml", 408),
        ("yaml", 202),
        ("yaml", 204),
        ("openapi", 202),
        ("openapi", 204),
    ],
)
async def test_parent_survives_without_false_mapping(tmp_path, monkeypatch, protocol, code):
    monkeypatch.setenv("GTADX_TEMP_DIR", str(tmp_path / "stage"))
    src, dst, ledger = (tmp_path / name for name in ("src", "dst", "ledger"))
    for path in (src, dst):
        with sqlite3.connect(path) as db:
            db.execute("CREATE TABLE parents(id TEXT PRIMARY KEY, label TEXT)")
            db.execute(
                "CREATE TABLE children(id TEXT PRIMARY KEY, ref TEXT REFERENCES parents(id))"
            )
            if path == src:
                db.execute("INSERT INTO parents VALUES ('1','A'), ('2','B')")
                db.execute("INSERT INTO children VALUES ('3','1')")
    calls = []

    def handler(request):
        label = json.loads(request.content)["label"]
        calls.append(label)
        if label == "B":
            if protocol == "yaml" and calls.count("B") == 1:
                return httpx.Response(429, headers={"Retry-After": "0"})
            return httpx.Response(422)
        with sqlite3.connect(dst) as db:
            db.execute("INSERT INTO parents VALUES ('901','A')")
        return httpx.Response(code)

    http = adapter(protocol, handler)

    class Target(SQLConnector):
        async def write_batch(self, entity, batch, *, mode, **kwargs):
            if entity == "parents":
                return await http.write_batch(entity, batch.sort_by("label"), mode=mode, **kwargs)
            calls.append("child")
            return await super().write_batch(entity, batch, mode=mode)

        async def compensate_batch(self, entity, **kwargs):
            calls.append("undo")
            return await super().compensate_batch(entity, **kwargs)

    target = Target(f"sqlite:///{dst}")
    http._catalog = await target.discover_schema()
    mapping = MappingSpec(
        entities=[
            EntityMapping(
                source_entity=name,
                target_entity=name,
                field_mappings=[
                    FieldMapping(source_field=c, target_field=c) for c in ("id", field)
                ],
            )
            for name, field in [("parents", "label"), ("children", "ref")]
        ]
    )
    args = dict(run_id="r", target=target, mapping=mapping)
    source = SQLConnector(f"sqlite:///{src}")
    try:
        with closing(StateStore(ledger)) as store:
            await MigrationRunner(store).run(source=source, auto_approve=True, **args)
        with closing(StateStore(ledger)) as store:
            runner = MigrationRunner(store)
            rb = await runner.rollback(**args, confirm_sequence_gaps=True)
            assert rb.error_message and rb.state != RunState.ROLLED_BACK
            assert store.lookup_target_ids_map("r", "parents") == {}
            assert store.get_record_status("r", "children", "3") == RecordStatus.BLOCKED_ON_PARENT
            assert store.unresolved_writes("r") == {("parents", "1")}
            assert dict(
                store.conn.execute("SELECT source_id,status FROM write_intents WHERE run_id='r'")
            ) == {"1": "SUCCEEDED" if code == 204 else "UNCERTAIN", "2": "REJECTED"}
            assert (await runner.run(source=source, auto_approve=True, **args)).error_message
        assert calls == (["A", "B", "B"] if protocol == "yaml" else ["A", "B"])
        with sqlite3.connect(dst) as db:
            assert dict(db.execute("SELECT * FROM parents")) == {"901": "A"}
            assert not list(db.execute("SELECT * FROM children"))
    finally:
        await http.aclose()


@pytest.mark.parametrize(
    "code,key,client,expected",
    [
        (202, "job", True, None),
        (204, None, False, None),
        (204, None, True, "7"),
        (200, None, False, None),
        (201, False, False, None),
        (201, " ", False, None),
        (201, ["invalid"], False, None),
        (201, 901, False, "901"),
    ],
)
async def test_yaml_upsert_identity(code, key, client, expected):
    def handler(request):
        return httpx.Response(code, json={"id": key} if key is not None else None)

    conn = adapter("yaml", handler, client)
    try:
        (result,) = await conn.upsert_batch(
            "parents",
            pa.table({"__source_id": ["1"], "id": ["7"], "key": ["ext"]}),
            external_id_field="key",
        )
        assert result.target_id == expected
        disputed = code == 202 or (key is not None and expected is None)
        assert result.status == ("UNCERTAIN" if disputed else "SUCCEEDED")
    finally:
        await conn.aclose()


async def test_no_payload_fallback_for_keyless_insert(tmp_path):
    path = tmp_path / "keyless.db"
    with sqlite3.connect(path) as db:
        db.execute("CREATE TABLE items(id TEXT, label TEXT)")
    sql = SQLConnector(f"sqlite:///{path}")
    batch = pa.table({"__source_id": ["1"], "id": ["7"], "label": ["A"]})
    (result,) = await sql.write_batch("items", batch, mode="insert")
    assert result.target_id is None


@pytest.mark.parametrize("code", [204, 500])
async def test_odata_changeset_identity_and_ambiguity(tmp_path, code):
    path = tmp_path / "schema.db"
    with sqlite3.connect(path) as db:
        db.execute("CREATE TABLE items(id TEXT PRIMARY KEY, label TEXT)")
    conn = ODataConnector(
        "https://example.com",
        batch_format="json",
        allow_private_network=True,
        enable_csrf_handshake=False,
        inner_transport=httpx.MockTransport(
            lambda request: httpx.Response(
                200, json={"responses": [{"id": "1", "status": code}, {"id": "2", "status": 204}]}
            )
        ),
    )
    conn._catalog = await SQLConnector(f"sqlite:///{path}").discover_schema()
    try:
        results = await conn.write_batch(
            "items", pa.table({"__source_id": ["1", "2"], "id": ["7", "8"]}), mode="insert"
        )
        expected = "SUCCEEDED" if code == 204 else "UNCERTAIN"
        assert [(r.status, r.target_id) for r in results] == [(expected, None)] * 2
    finally:
        await conn.aclose()


@pytest.mark.parametrize("mode", ["insert", "upsert"])
@pytest.mark.parametrize("code,body,expected", [
    (201, '{"result":{"key":8,"made":true}}', "CREATED"),
    (201, '{"id":7,"result":{"key":8,"made":true}}', None),
    (201, '{"created":false,"result":{"key":8,"made":true}}', None),
    (201, '{"result":{"key":8,"key":7,"made":true}}', None),
    (201, '{"result":{"key":8,"made":false,"made":true}}', None),
    (201, '{"result":{"key":8,"made":true},"success":false}', None),
    (201, '{"result":{"key":8,"made":true,"success":false}}', None),
    (201, '{"result":{"key":8,"made":true},"errors":["failed"]}', None),
    (201, '{"result":{"key":8,"made":true},"applied":false}', None),
    (201, '{"result":{"key":8,"made":"unknown"}}', None),
    (201, '{"result":{"key":8,"made":true},"x":1e999}', None),
    (201, '{"result":{"key":8,"made":true},"x":NaN}', None),
    (201, '{"result":{"key":8,"made":true},"x":{"a":1,"a":2}}', None),
    (201, '{"result":', None),
    (200, '{"result":{"key":8,"made":false},"created":false}', "UPDATED"),
    (409, '{"result":{"key":8,"made":true}}', None),
    (409, '{"success":false,"success":false}', None),
    (409, '{"created":false,"success":false}', "REJECTED"),
    (429, '{"result":{"made":true}}', None),
    (429, '{"result":{"key":8}}', None),
    (429, '{"applied":true}', None),
    (429, '{"success":', None),
    (401, '{"result":{"key":8,"made":true}}', None),
    (503, '{"result":{"key":8,"made":true}}', None),
])
async def test_yaml_creation_evidence(mode, code, body, expected):
    calls = []

    def reply(request):
        calls.append(request.method)
        return httpx.Response(code, content=body)

    spec = YAMLConnectorSpec.from_yaml("""
system_name: test
base_url: https://example.com
allow_private_network: true
supports_idempotency_key: true
entities:
  parents:
    insert: &operation
      method: POST
      path: /parents
      id_jmespath: result.key
      created_jmespath: result.made
      write_policy: {non_application_statuses: [401, 409, 429], guaranteed_keyed_replay: true}
    upsert:
      <<: *operation
      method: PUT
""")
    transport = httpx.MockTransport(reply)
    async with aclosing(YAMLSpecConnector(spec, inner_transport=transport)) as conn:
        dispatcher = BulkDispatcher(policy=BulkRetryPolicy(base_delay_seconds=0))
        result, = await dispatcher.dispatch_batch(
            run_id="r", entity="parents", connector=conn, mode=mode,
            batch=pa.table({"__source_id": ["89"], "budget": [42]}),
        )
    assert calls == ["POST" if mode == "insert" else "PUT"]
    if expected in ("CREATED", "UPDATED"):
        assert (result.status, result.target_id, result.effect) == ("SUCCEEDED", "8", expected)
    else:
        assert result.status == (expected or "UNCERTAIN")
        assert result.target_id is None and result.effect == "UNKNOWN"


@pytest.mark.parametrize("protocol", ["yaml", "openapi"])
@pytest.mark.parametrize("body", [
    '{"id":7,"success":false}', '{"id":7,"error":"failed"}', '{"id":7,"errors":[{}]}',
    '{"id":7,"created":false}', '{"id":7,"success":1}', '{"id":7,"applied":false}',
    '{"id":7,"created":null}', '{"id":7,"created":true,"created":true}', '{"id":',
])
async def test_negative_creation(protocol, body):
    async with aclosing(adapter(protocol, lambda req: httpx.Response(201, content=body))) as conn:
        if protocol == "openapi":
            conn._catalog = await SQLConnector("sqlite:///:memory:").discover_schema()
        result, = await conn.write_batch(
            "parents", pa.table({"__source_id": ["89"], "budget": [42]}), mode="insert",
        )
        assert result.status == "UNCERTAIN" and result.target_id is None
        assert not result.created_payload and result.effect == "UNKNOWN"


@pytest.mark.parametrize("code,body,expected", [
    (201, b"", "7"),
    (204, b"", "7"),
    (201, b'{"id":7}', "7"),
    (201, b'{"id":8}', None),
    (201, b'{"id":null}', None),
    (201, b'{"id":8,"id":7}', None),
])
async def test_client_assigned_creation(code, body, expected):
    conn = adapter("yaml", lambda _: httpx.Response(code, content=body), client_key=True)
    async with aclosing(conn):
        result, = await conn.write_batch(
            "parents", pa.table({"__source_id": ["89"], "id": [7]}), mode="insert",
        )
    assert result.target_id == expected
    assert result.status == ("SUCCEEDED" if expected else "UNCERTAIN")
    assert result.effect == ("CREATED" if expected and code == 201 else "UNKNOWN")


@pytest.mark.parametrize("protocol", ["odata", "yaml"])
@pytest.mark.parametrize("echo", [8, 7, "8", None])
async def test_nested_relationship_receipts(tmp_path, protocol, echo):
    path = tmp_path / "destination.db"
    with sqlite3.connect(path) as db:
        db.executescript("""
            CREATE TABLE P(id INTEGER PRIMARY KEY);
            CREATE TABLE C(id INTEGER PRIMARY KEY,p INTEGER REFERENCES P(id));
        """)
    catalog = await SQLConnector(f"sqlite:///{path}").discover_schema()
    calls = []

    def reply(request):
        calls.append(request.method)
        if protocol == "yaml":
            return httpx.Response(201, json={"result": {
                "key": len(calls), "p": echo if len(calls) == 1 else 8,
            }})
        return httpx.Response(200, json={"responses": [
            {"id": "1", "status": 201, "body": {"p": echo, "d": {"id": 1, "p": 8}}},
            {"id": "2", "status": 201, "body": {"d": {"id": 2, "p": 8}}},
        ]})

    transport = httpx.MockTransport(reply)
    if protocol == "yaml":
        spec = YAMLConnectorSpec.from_yaml("""
system_name: test
base_url: https://example.com
allow_private_network: true
entities:
  C:
    insert: {method: POST, path: /C, id_jmespath: result.key}
""")
        conn = YAMLSpecConnector(spec, inner_transport=transport)
        conn.seed_catalog(catalog)
    else:
        conn = ODataConnector(
            "https://example.com", batch_format="json", enable_csrf_handshake=False,
            allow_private_network=True, inner_transport=transport,
        )
        conn._catalog = catalog
    async with aclosing(conn):
        results = await BulkDispatcher().dispatch_batch(
            run_id="r", entity="C", connector=conn,
            batch=pa.table({"__source_id": ["33", "34"], "p": [8, 8]}),
        )
    assert calls == ["POST"] * (1 if protocol == "odata" else 2)
    assert results[0].status == ("SUCCEEDED" if echo == 8 else "UNCERTAIN")
    assert results[1].status == ("SUCCEEDED" if protocol == "yaml" or echo == 8 else "UNCERTAIN")


def receipt_spec(identity, created=None, client=False):
    return YAMLConnectorSpec.from_yaml(f"""
system_name: test
base_url: https://example.com
allow_private_network: true
supports_idempotency_key: true
entities:
  C:
    foreign_keys:
      - {{source_entity: C, source_field: p, target_entity: P, target_field: id}}
    insert: &write
      method: POST
      path: /C
      id_jmespath: {json.dumps(identity)}
      created_jmespath: {json.dumps(created)}
      client_assigned_id: {client}
      write_policy: {{non_application_statuses: [401, 409, 429], guaranteed_keyed_replay: true}}
    upsert: {{<<: *write, method: PUT}}
    patch: {{<<: *write, method: PATCH, path: "/C/{{id}}"}}
""")


async def selected_write(mode, identity, body, *, code=201, created=None, client=False, p=8):
    calls = []

    def reply(request):
        calls.append(request.method)
        return httpx.Response(code, json=body) if len(calls) == 1 else httpx.Response(204)

    spec = receipt_spec(identity, created, client)
    transport = httpx.MockTransport(reply)
    async with aclosing(YAMLSpecConnector(spec, inner_transport=transport)) as conn:
        row = {"__source_id": "33", "p": p}
        if client or mode == "patch":
            row["id"] = 1
        result, = await BulkDispatcher(policy=BulkRetryPolicy(base_delay_seconds=0)).dispatch_batch(
            run_id="r", entity="C", connector=conn, mode=mode, batch=pa.Table.from_pylist([row]),
        )
    assert calls == [{"insert": "POST", "upsert": "PUT", "patch": "PATCH"}[mode]]
    if result.status == "UNCERTAIN":
        assert result.target_id is None and result.effect == "UNKNOWN"
        assert result.evidence == "UNKNOWN" and not result.created_payload
    return result


@pytest.mark.parametrize("mode", ["insert", "upsert"])
@pytest.mark.parametrize("path,field", [
    ("result.key", "key"), ('result."key"', "key"), ('"result".key', "key"),
    ('result."record-id"', "record-id"), ('result."key name"', "key name"),
    (r'result."a\"b.c"', 'a"b.c'), ("result.items[0].key", "key"),
    ('result.items[0]."record-id"', "record-id"),
])
async def test_selected_resource(mode, path, field):
    resource = {field: 1, "p": 8}
    other = {field: 1, "success": False, "p": 7}
    body = {"result": {"items": [resource, other]} if "[" in path else resource, "other": other}
    assert jmespath.compile(path).search(body) == 1
    good = await selected_write(mode, path, body)
    assert (good.target_id, good.effect) == ("1", "CREATED" if mode == "insert" else "UNKNOWN")
    resource["success"] = False
    assert (await selected_write(mode, path, body)).status == "UNCERTAIN"


@pytest.mark.parametrize("mode", ["insert", "upsert", "patch"])
@pytest.mark.parametrize("extra", [
    {"id": 2}, {"id": None}, {"success": False}, {"applied": False}, {"error": "invalid"},
    {"created": True, "made": False}, {"made": None}, {"p": "8"}, {"p": 7}, {"p": None},
    {"key": None}, {"key": []},
])
async def test_selected_conflicts(mode, extra):
    body = {"result": {"key": 1, "made": mode != "patch", **extra}}
    result = await selected_write(
        mode, 'result."key"', body, code=200, created='result."made"', client=True,
    )
    assert result.status == "UNCERTAIN"


@pytest.mark.parametrize("mode", ["insert", "upsert", "patch"])
@pytest.mark.parametrize("identity,created,body", [
    ("id", 'result."new flag"', {"id": 1, "result": {"new flag": False, "success": False}}),
    ('result."key"', "made", {"made": False, "result": {"key": 1, "applied": False}}),
    ("result.items[0].key", None, {"result": {"success": False, "items": [{"key": 1}]}}),
    ("result.items[0].key", None, {"result": {"items": []}}),
    ('result."key"', None, {"result": None}),
])
async def test_selected_envelopes(mode, identity, created, body):
    result = await selected_write(mode, identity, body, code=200, created=created, client=True)
    assert result.status == "UNCERTAIN"


@pytest.mark.parametrize("mode", ["insert", "upsert", "patch"])
@pytest.mark.parametrize("code", [401, 409, 429, 503])
async def test_selected_refusal(mode, code):
    result = await selected_write(mode, 'detail."code"', {"detail": {"code": None}}, code=code)
    assert result.status == "UNCERTAIN"


@pytest.mark.parametrize("identity,created", [
    ("result.key || result.alternate", None), ("first.key || second.key", None),
    ("(first || second).key", None), ("result.items[*].key", None),
    ("to_string(result.key)", "made"), ("id", "first.made || second.made"),
    ("first.key", "second.made"), ("items[0].id", "items[1].made"),
    ("result.key", 'result."key"'), ("result.key", "result.key.made"),
    ("items[0].id", "items.made"), ("result.ids[0]", None),
])
def test_ambiguous_write_selectors(identity, created):
    jmespath.compile(identity)
    if created:
        jmespath.compile(created)
    spec = receipt_spec(identity, created)
    with pytest.raises(ValueError, match="receipt"):
        spec.compile_expressions()


@pytest.mark.parametrize("mode", ["insert", "upsert", "patch"])
async def test_selected_update(mode):
    result = await selected_write(
        mode, 'result.items[-1]."record-id"', {"result": {"items": [
            {"success": False}, {"record-id": 1, "p": None, "new flag": False},
        ]}}, code=200, created='result.items[-1]."new flag"', p=None,
    )
    assert (result.target_id, result.effect) == ("1", "UPDATED")


@pytest.mark.parametrize("mode", ["insert", "upsert"])
async def test_selected_optional_fields(mode):
    missing = await selected_write(mode, 'result."key"', {"result": {}}, client=True)
    assert missing.target_id == "1"
    unknown = await selected_write(mode, 'result."key"', {"result": {"key": 1}}, created="made")
    assert (unknown.target_id, unknown.effect) == ("1", "UNKNOWN")
    empty = await selected_write(mode, 'result."key"', None, code=204, client=True)
    assert (empty.target_id, empty.effect) == ("1", "UNKNOWN")
    absent = await selected_write(mode, 'result."key"', {"result": {"success": True}})
    assert absent.status == "UNCERTAIN"


@pytest.mark.parametrize("mode", ["insert", "upsert", "patch"])
async def test_selected_array(mode):
    result = await selected_write(
        mode, '[0]."key"', [{"key": 1, "made": False}], code=200, created="[0].made",
    )
    assert (result.target_id, result.effect) == ("1", "UPDATED")
    invalid = await selected_write(mode, '[0]."key"', [{"key": 1, "p": 7}], code=200)
    assert invalid.status == "UNCERTAIN"
    diagnostic = await selected_write(
        mode, 'detail."code"', [{"error": "busy"}, {"detail": {"code": 1}}], code=429,
    )
    assert diagnostic.status == "UNCERTAIN"


@pytest.mark.parametrize("mode", ["insert", "upsert", "patch"])
async def test_selected_creation_context(mode):
    result = await selected_write(
        mode, "id", {"id": 1, "meta": {"new flag": False}}, code=200, created='meta."new flag"',
    )
    assert (result.target_id, result.effect) == ("1", "UPDATED")
    disputed = await selected_write(
        mode, "id", {"detail": {"code": None}}, code=429, created='detail."code"',
    )
    assert disputed.status == "UNCERTAIN"


async def test_selected_patch_without_declared_relationships():
    spec = receipt_spec('result."key"')
    spec.entities["C"].foreign_keys.clear()
    transport = httpx.MockTransport(
        lambda _: httpx.Response(200, json={"result": {"key": 1, "p": 7}})
    )
    async with aclosing(YAMLSpecConnector(spec, inner_transport=transport)) as conn:
        result, = await conn.write_batch(
            "C", pa.table({"__source_id": ["33"], "id": [1], "p": [8]}), mode="patch",
        )
    assert result.status == "UNCERTAIN"
