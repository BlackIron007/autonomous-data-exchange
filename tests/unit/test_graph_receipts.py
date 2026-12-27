"""Only verified graph-level rollback or complete subresponses resolve an atomic write."""

import json

import httpx
import pyarrow as pa
import pytest

from gtadx.connectors.base import BatchAtomicFailureError, WriteEffect, WriteEvidence
from gtadx.connectors.http_resilience import HTTPWritePolicy
from gtadx.connectors.odata import ODataConnector
from gtadx.connectors.yaml_spec import YAMLConnectorSpec, YAMLSpecConnector
from gtadx.engine.bulk_resilience import BulkDispatcher
from gtadx.schema.ir import EntityMapping, MappingSpec


@pytest.mark.parametrize("fmt", ["json", "multipart"])
@pytest.mark.parametrize(
    "case", ["outer", "omitted", "inner", "type", "selector", "refusal", "rate", "valid"],
)
async def test_atomic_patch_layers(fmt, case):
    calls = []
    body = {"id": "A1", "x": "007", "d": {"id": "A1", "x": "007"}}
    if case in {"outer", "omitted"}:
        body["x"] = "7"
    if case == "omitted":
        del body["d"]["x"]
    if case == "inner":
        body["d"]["x"] = "7"
    if case == "type":
        body["x"] = 7
    if case == "selector":
        body = {"d": {"id": "A2"}}
    if case == "refusal":
        body = {"x": "7", "d": {"error": "bad"}}

    def reply(request):
        calls.append(request.method)
        if case == "rate":
            return httpx.Response(429, json={"x": "7", "d": {"error": "bad"}})
        parts = [
            {"id": "2", "status": 409 if case == "refusal" else 204},
            {"id": "1", "status": 409 if case == "refusal" else 200, "body": body},
        ]
        if fmt == "json":
            return httpx.Response(200, json={"responses": parts})
        content = "".join(
            f"--b\r\nContent-Type: application/http\r\nContent-ID: {p['id']}\r\n\r\n"
            f"HTTP/1.1 {p['status']} Response\r\n\r\n"
            + (json.dumps(p["body"]) if "body" in p else "") + "\r\n"
            for p in parts
        )
        return httpx.Response(200, content=content + "--b--\r\n",
                              headers={"Content-Type": "multipart/mixed; boundary=b"})

    conn = ODataConnector(
        "https://example.com", batch_format=fmt, allow_private_network=True,
        enable_csrf_handshake=False, inner_transport=httpx.MockTransport(reply),
        write_policies={("A", "patch"): HTTPWritePolicy(non_application_statuses={429})},
    )
    seed = YAMLSpecConnector(spec())
    conn._catalog = await seed.discover_schema()
    await seed.aclose()
    try:
        results = await BulkDispatcher().dispatch_batch(
            run_id="r", connector=conn, entity="A", mode="patch", id_field="id",
            batch=pa.table({"__source_id": ["1", "2"], "id": ["A1", "A2"], "x": ["007", "007"]}),
        )
        assert calls == ["POST"]
        assert [r.status for r in results] == ["SUCCEEDED" if case == "valid" else "UNCERTAIN"] * 2
    finally:
        await conn.aclose()


async def submit(conn):
    catalog = conn._catalog or await conn.discover_schema()
    names = ["A", "B"]
    return await conn.write_atomic_graph_cluster(
        names,
        {e: pa.table({"__source_id": ["1"]}) for e in names},
        target_catalog=catalog,
        mapping=MappingSpec(
            entities=[
                EntityMapping(source_entity=e, target_entity=e, field_mappings=[]) for e in names
            ]
        ),
    )


def spec():
    return YAMLConnectorSpec.from_yaml("""
system_name: example
base_url: https://example.com
allow_private_network: true
composite_graph: {path: /graphs}
entities:
  A: {insert: {method: POST, path: /A}}
  B: {insert: {method: POST, path: /B}}
""")


@pytest.mark.parametrize(("code", "body", "expected"), [
    (201, {"id": "1", "d": {"id": "2"}}, "UNCERTAIN"),
    (201, {"d": {"id": "1", "odata.error": {"code": "x"}}}, "UNCERTAIN"),
    (201, {"success": False, "d": {"id": "1"}}, "UNCERTAIN"),
    (201, {"id": "1", "created": False}, "UNCERTAIN"),
    (400, {"created": True, "d": {"error": "bad"}}, "UNCERTAIN"),
    (400, {"id": "1", "d": {"error": "bad"}}, "UNCERTAIN"),
    (400, {"error": "bad", "d": {"id": "1"}}, "UNCERTAIN"),
    (400, {"error": {"code": "bad"}}, "REJECTED"),
    (201, {"d": {"id": "1"}}, "SUCCEEDED"),
    (201, {"id": "1", "d": {"id": "1"}}, "SUCCEEDED"),
])
async def test_standard_odata_evidence(code, body, expected):
    conn = ODataConnector(
        "https://example.com", allow_private_network=True, batch_format="json",
        enable_csrf_handshake=False, inner_transport=httpx.MockTransport(
            lambda req: httpx.Response(200, json={"responses": [
                {"id": "1", "status": code, "body": body},
            ]})
        ),
    )
    seed = YAMLSpecConnector(spec())
    conn._catalog = await seed.discover_schema()
    await seed.aclose()
    try:
        (row,) = await conn.write_batch("A", pa.table({"__source_id": ["a"]}), mode="insert")
        assert row.status == expected
        assert row.target_id == ("1" if expected == "SUCCEEDED" else None)
        effect = WriteEffect.CREATED if expected == "SUCCEEDED" else WriteEffect.UNKNOWN
        assert row.effect == effect
    finally:
        await conn.aclose()


@pytest.mark.parametrize("case", [
    "composite", "conflict", "envelope", "refused", "creation", "policy", "duplicate",
])
async def test_standard_changeset_evidence(case):
    code = 400 if case in {"refused", "creation"} else 201
    rows = [
        {"id": k, "status": code, "body": {"d": {"id": k, "region": "US"}}
         if code == 201 else {"error": "bad"}} for k in ("1", "2")
    ]
    envelope = {"responses": rows}
    if case == "conflict":
        rows[0]["body"]["region"] = "EU"
    if case == "envelope":
        envelope["error"] = {"code": "failed"}
    if case == "creation":
        rows[0]["body"]["region"] = "US"
    def reply(request):
        if case == "duplicate":
            return httpx.Response(200, content=(
                b'{"responses":[{"id":"1","status":201,'
                b'"body":{"id":"1","id":"3","region":"US"}},'
                b'{"id":"2","status":201,"body":{"id":"2","region":"US"}}]}'
            ))
        return httpx.Response(400 if case == "policy" else 200, json=envelope)

    conn = ODataConnector(
        "https://example.com", allow_private_network=True, batch_format="json",
        enable_csrf_handshake=False, inner_transport=httpx.MockTransport(reply),
        write_policies={("A", "insert"): HTTPWritePolicy(non_application_statuses={400})},
    )
    seed = YAMLSpecConnector(spec())
    conn._catalog = await seed.discover_schema()
    await seed.aclose()
    conn._catalog.entities["A"].key_fields = ["id", "region"]
    batch = pa.table({"__source_id": ["a", "b"]})
    try:
        if case == "refused":
            with pytest.raises(BatchAtomicFailureError) as exc:
                await conn.write_batch("A", batch, mode="insert")
            assert exc.value.evidence == WriteEvidence.NOT_APPLIED
        else:
            results = await conn.write_batch("A", batch, mode="insert")
            if case == "composite":
                assert [r.target_id for r in results] == ["id=1|region=US", "id=2|region=US"]
                assert all(r.effect == WriteEffect.CREATED for r in results)
            else:
                assert all(r.status == "UNCERTAIN" and r.target_id is None for r in results)
    finally:
        await conn.aclose()


@pytest.mark.parametrize(
    "case",
    [
        "wrong",
        "missing",
        "duplicate",
        "contradictory",
        "partial",
        "refused",
        "failed_body",
    ],
)
async def test_graph_envelope(case):
    items = [
        {"referenceId": f"ref_{e}_1", "httpStatusCode": 201, "body": {"id": e}} for e in ("B", "A")
    ]
    graph = {
        "graphId": "g0",
        "isSuccessful": True,
        "graphResponse": {"compositeResponse": items},
    }
    if case == "wrong":
        graph["graphId"] = "other"
    if case == "missing":
        del graph["isSuccessful"]
    if case == "failed_body":
        items[1]["body"]["success"] = False
    if case == "partial":
        items.pop()
    if case in ("refused", "contradictory", "duplicate"):
        graph["isSuccessful"] = False
        if case != "contradictory":
            items.clear()
    graphs = [graph, graph] if case == "duplicate" else [graph]
    conn = YAMLSpecConnector(
        spec(),
        inner_transport=httpx.MockTransport(
            lambda req: httpx.Response(200, json={"graphs": graphs})
        ),
    )
    try:
        rows = await submit(conn)
        expected = "REJECTED" if case == "refused" else "UNCERTAIN"
        assert {e: [r.status for r in rs] for e, rs in rows.items()} == {
            "A": [expected],
            "B": [expected],
        }
    finally:
        await conn.aclose()


@pytest.mark.parametrize("case", [
    "mime", "mime_identity", "mixed", "ambiguous", "conflict", "success",
])
async def test_changeset_outcome(case, monkeypatch):
    conn = ODataConnector(
        "https://example.com",
        allow_private_network=True,
        batch_format="multipart" if case.startswith("mime") else "json",
    )
    seed = YAMLSpecConnector(spec())
    conn._catalog = await seed.discover_schema()
    await seed.aclose()

    async def reply(*args, **kwargs):
        request = httpx.Request("POST", "https://example.com/$batch")
        if case.startswith("mime"):
            body = '{}' if case == "mime" else '{"id":"1","d":{"error":"failed"}}'
            return httpx.Response(
                200,
                request=request,
                headers={"Content-Type": "multipart/mixed; boundary=b"},
                text="--b\r\nContent-Type: application/http\r\n\r\n"
                f"HTTP/1.1 400 Bad Request\r\n\r\n{body}\r\n--b--\r\n",
            )
        items = [{"id": key, "status": 201, "body": {"id": key}} for key in ("2", "1")]
        if case == "mixed":
            items[0]["status"] = 400
        if case == "conflict":
            for item in items:
                item["status"] = 400
        if case == "ambiguous":
            items[1]["body"]["error"] = {"code": "failed"}
        return httpx.Response(200, request=request, json={"responses": items})

    monkeypatch.setattr(conn, "_send_batch_request", reply)
    try:
        rows = await submit(conn)
        expected = {"mime": "REJECTED", "success": "SUCCEEDED"}.get(case, "UNCERTAIN")
        assert [rows[e][0].status for e in ("A", "B")] == [expected, expected]
        if case == "success":
            assert [rows[e][0].target_id for e in ("A", "B")] == ["1", "2"]
    finally:
        await conn.aclose()
