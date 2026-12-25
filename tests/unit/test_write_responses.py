"""HTTP write acknowledgement and destination identity across retries and restart."""

import json
import sqlite3
from contextlib import closing

import httpx
import pyarrow as pa
import pytest

from gtadx.connectors.http_resilience import HTTPWritePolicy
from gtadx.connectors.odata import ODataConnector
from gtadx.connectors.openapi import OpenAPIConnector
from gtadx.connectors.sql import SQLConnector
from gtadx.connectors.yaml_spec import YAMLConnectorSpec, YAMLSpecConnector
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
        assert result.status == ("UNCERTAIN" if code == 202 else "SUCCEEDED")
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
