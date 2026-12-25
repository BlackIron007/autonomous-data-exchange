"""Exercise remote commits before ambiguous HTTP replies, then reopen the ledger."""

import json
import sqlite3
from contextlib import closing

import httpx
import pyarrow as pa
import pytest

from gtadx.connectors.graphql import GraphQLConnector
from gtadx.connectors.odata import ODataConnector
from gtadx.connectors.openapi import OpenAPIConnector
from gtadx.connectors.sql import SQLConnector
from gtadx.connectors.yaml_spec import YAMLConnectorSpec, YAMLSpecConnector
from gtadx.engine.runner import MigrationRunner
from gtadx.engine.state import StateStore
from gtadx.hitl.gates import GateName, RunState
from gtadx.schema.ir import EntityMapping, FieldMapping, MappingSpec


def odata_response(protocol, case):
    ids = {
        "reverse": ["2", "1"],
        "missing": ["2"],
        "duplicate": ["2", "2"],
        "unexpected": ["1", "3"],
        "extra": ["1", "2", "3"],
        "anonymous": [None, None],
    }[case]
    parts = [
        {"id": key, "status": 201, "body": {"id": f"90{key or i}"}} for i, key in enumerate(ids, 1)
    ]
    if protocol == "json":
        return httpx.Response(200, json={"responses": parts})
    body = "--batch\r\nContent-Type: multipart/mixed; boundary=changes\r\n\r\n"
    for part in parts:
        body += "--changes\r\nContent-Type: application/http\r\n"
        if part["id"]:
            body += f"Content-ID: {part['id']}\r\n"
        body += "\r\nHTTP/1.1 201 Created\r\nContent-Type: application/json\r\n\r\n"
        body += json.dumps(part["body"]) + "\r\n"
    return httpx.Response(
        200,
        text=body + "--changes--\r\n--batch--\r\n",
        headers={"Content-Type": "multipart/mixed; boundary=batch"},
    )


def connector(protocol, handler):
    kwargs = dict(allow_private_network=True, inner_transport=httpx.MockTransport(handler))
    url = "https://example.com"
    if protocol == "graphql":
        return GraphQLConnector(url, **kwargs)
    if protocol == "openapi":
        return OpenAPIConnector(url, **kwargs)
    if protocol == "yaml":
        return YAMLSpecConnector(
            YAMLConnectorSpec.from_yaml("""
system_name: test
base_url: https://example.com
allow_private_network: true
supports_idempotency_key: true
entities:
  parents:
    insert: {method: POST, path: /parents}
"""),
            inner_transport=kwargs["inner_transport"],
        )
    return ODataConnector(url, batch_format=protocol, enable_csrf_handshake=False, **kwargs)


@pytest.mark.parametrize(
    "protocol,case",
    [
        *(
            (p, c)
            for p in ("json", "multipart")
            for c in ("reverse", "missing", "duplicate", "extra", "anonymous", "unexpected")
        ),
        *(("graphql", c) for c in ("nested", "null", "absent", "empty", "contradiction")),
        ("graphql", "solo"),
        ("graphql", "receipt"),
        ("graphql", "validation_text"),
        *((p, "invalid_key") for p in ("openapi", "yaml", "json", "multipart", "graphql")),
        *((p, "limited") for p in ("openapi", "yaml", "json", "graphql")),
        ("json", "atomic"),
        ("json", "inner_throttle"),
        *((p, c) for p in ("yaml", "openapi") for c in (200, 404, 429)),
    ],
)
async def test_commit_before_reply(tmp_path, monkeypatch, protocol, case):
    monkeypatch.setenv("GTADX_TEMP_DIR", str(tmp_path / "stage"))
    src, dst, log = (tmp_path / n for n in ("src", "dst", "ledger"))
    redirect = protocol in ("yaml", "openapi")
    single = redirect or case in ("solo", "receipt", "limited", "invalid_key")
    for path in (src, dst):
        with sqlite3.connect(path) as db:
            db.execute("CREATE TABLE parents(id TEXT PRIMARY KEY,label TEXT)")
            db.execute("CREATE TABLE children(id TEXT PRIMARY KEY,ref TEXT REFERENCES parents(id))")
            if path == src:
                db.execute("INSERT INTO parents VALUES ('1','A')")
                db.execute("INSERT INTO children VALUES ('c1','1')")
                if not single:
                    db.execute("INSERT INTO parents VALUES ('2','B')")
                    db.execute("INSERT INTO children VALUES ('c2','2')")
    calls = []
    requests = []
    records = {"901": "A"} if single else {"901": "A", "902": "B"}

    def handler(request):
        calls.append(request.method)
        if request.method == "GET":
            return httpx.Response(case, json={"id": "receipt"}, headers={"Retry-After": "0"})
        requests.append((request.headers.get("Idempotency-Key"), request.content))
        with sqlite3.connect(dst) as db:
            if len(requests) > 1:
                db.execute("INSERT OR IGNORE INTO parents VALUES ('911','A')")
                return httpx.Response(201, json={"id": "911"})
            db.executemany("INSERT OR IGNORE INTO parents VALUES (?,?)", records.items())
        if case == "invalid_key":
            return httpx.Response(422, text="idempotency invalid")
        if case == "limited":
            return httpx.Response(429, headers={"Retry-After": "0"})
        if case == "inner_throttle":
            return httpx.Response(200, json={"responses": [
                {"id": "1", "status": 422}, {"id": "2", "status": 429},
            ]})
        if case == "atomic":
            return httpx.Response(422, text="changeset failed")
        if redirect:
            return httpx.Response(303, headers={"Location": "/receipt"})
        if protocol == "graphql":
            data = {"m1": {"parents": {"id": "902"}, "userErrors": []}}
            errors = []
            if case in ("receipt", "validation_text"):
                if single:
                    data.clear()
                msg = "Receipt generation failed" if single else "Invalid email"
                data["m0"] = {"parents": None, "userErrors": [{"field": "email", "message": msg}]}
            elif case == "solo":
                data = {"m0": None}
                errors = [{"message": "field error", "path": ["m0", "parents", "id"]}]
            elif case == "nested":
                errors = [{"message": "field error", "path": ["m0", "parents", "id"]}]
                data["m0"] = {"parents": {"id": "901"}}
            elif case == "null":
                data["m0"] = None
            elif case == "empty":
                data["m0"] = {"parents": None, "userErrors": []}
            elif case == "contradiction":
                data["m0"] = {"parents": {"id": "901"}, "userErrors": [{"message": "conflict"}]}
            return httpx.Response(200, json={"data": data, "errors": errors})
        return odata_response(protocol, case)

    http = connector(protocol, handler)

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
    catalog = await target.discover_schema()
    http._catalog = catalog
    mapping = MappingSpec(
        entities=[
            EntityMapping(
                source_entity=name,
                target_entity=name,
                field_mappings=[
                    FieldMapping(source_field=c, target_field=c) for c in ("id", field)
                ],
            )
            for name, field in (("parents", "label"), ("children", "ref"))
        ]
    )
    args = dict(run_id="r", target=target, mapping=mapping)
    source = SQLConnector(f"sqlite:///{src}")
    try:
        with closing(StateStore(log)) as store:
            await MigrationRunner(store).run(source=source, auto_approve=True, **args)
        assert len(requests) == 1 and all(requests[0])
        expected = {"2": "902"} if protocol == "graphql" and not single else {}
        if case == "reverse":
            expected = {"1": "901", "2": "902"}
        with closing(StateStore(log)) as store:
            runner = MigrationRunner(store)
            assert store.lookup_target_ids_map("r", "parents") == expected
            with sqlite3.connect(dst) as db:
                assert dict(db.execute("SELECT * FROM children")) == {
                    "c" + s: t for s, t in expected.items()
                }
            unresolved = {("parents", key[-1]) for key in records if key[-1] not in expected}
            assert store.unresolved_writes("r") == unresolved
            assert {
                entry.source_id
                for entry in store.get_applied_wal_reverse("r")
                if entry.action == "UNRESOLVED"
            } == {sid for _, sid in unresolved}
            if unresolved:
                assert (await runner.run(source=source, auto_approve=True, **args)).error_message
                runner.ledger.save_gate_artifact(
                    run_id="r",
                    gate=GateName.QUARANTINE_RESOLUTION,
                    artifact_hash="old",
                    artifact_payload={
                        "run_id": "r",
                        "proposals": [
                            {
                                "source_entity": "parents",
                                "target_entity": "parents",
                                "affected_source_ids": ["1"],
                                "error_signature": "old",
                                "target_field": "label",
                                "repair_sql": 'UPPER("label")',
                            }
                        ],
                    },
                )
                summary = await runner.self_healer.apply_repairs(
                    **args,
                    target_catalog=catalog,
                    state_store=store,
                    ledger=runner.ledger,
                    auto_approve=True,
                )
                assert summary["repaired_succeeded"] == 0
            rb = await runner.rollback(**args, confirm_sequence_gaps=True)
            assert (rb.state == RunState.ROLLED_BACK) == (not unresolved)
            with sqlite3.connect(dst) as db:
                assert dict(db.execute("SELECT * FROM parents")) == (records if unresolved else {})
            assert calls == ["POST"] + (["child"] if expected else []) + (
                [] if unresolved else ["undo", "undo"]
            )
    finally:
        await http.aclose()


@pytest.mark.parametrize("status", [303, 307, 308])
async def test_write_redirect_is_not_a_read_or_another_write(status):
    calls = []

    def handler(request):
        calls.append(request.method)
        if request.url.path == "/receipt":
            return httpx.Response(200, json={"id": "receipt"})
        return httpx.Response(status, headers={"Location": "/receipt"})

    conn = connector("yaml", handler)
    try:
        (result,) = await conn.write_batch(
            "parents", pa.table({"__source_id": ["s"]}), mode="insert"
        )
        assert calls == ["POST"]
        assert result.status == "UNCERTAIN" and result.target_id is None
        assert (await conn._request("GET", "/read")).status_code == 200
        assert calls == ["POST", "GET", "GET"]
    finally:
        await conn.aclose()


@pytest.mark.parametrize("status", [200, 400])
async def test_graphql_pre_execution_validation_rejection(status):
    def handler(request):
        return httpx.Response(
            status,
            json={
                "errors": [
                    {
                        "message": "Unknown field",
                        "extensions": {"code": "GRAPHQL_VALIDATION_FAILED"},
                    }
                ]
            },
        )

    conn = connector("graphql", handler)
    conn._catalog = object()
    try:
        results = await conn.write_batch(
            "parents", pa.table({"__source_id": ["1", "2"]}), mode="insert"
        )
        assert [r.status for r in results] == ["REJECTED", "REJECTED"]
    finally:
        await conn.aclose()


@pytest.mark.parametrize("identity", [None, "1", "2"])
async def test_single_json_identity(tmp_path, identity):
    reply = {"status": 201, "body": {"id": "901"}}
    if identity is not None:
        reply["id"] = identity
    conn = connector("json", lambda _: httpx.Response(200, json={"responses": [reply]}))
    path = tmp_path / "schema"
    with sqlite3.connect(path) as db:
        db.execute("CREATE TABLE parents(id TEXT PRIMARY KEY)")
    conn._catalog = await SQLConnector(f"sqlite:///{path}").discover_schema()
    try:
        (result,) = await conn.write_batch(
            "parents", pa.table({"__source_id": ["1"]}), mode="insert"
        )
        assert result.target_id == ("901" if identity != "2" else None)
        assert result.status == ("SUCCEEDED" if identity != "2" else "UNCERTAIN")
    finally:
        await conn.aclose()
