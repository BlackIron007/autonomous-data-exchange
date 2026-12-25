"""Only verified graph-level rollback or complete subresponses resolve an atomic write."""

import httpx
import pyarrow as pa
import pytest

from gtadx.connectors.odata import ODataConnector
from gtadx.connectors.yaml_spec import YAMLConnectorSpec, YAMLSpecConnector
from gtadx.schema.ir import EntityMapping, MappingSpec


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


@pytest.mark.parametrize("case", ["mime", "mixed", "ambiguous", "conflict", "success"])
async def test_changeset_outcome(case, monkeypatch):
    conn = ODataConnector(
        "https://example.com",
        allow_private_network=True,
        batch_format="multipart" if case == "mime" else "json",
    )
    seed = YAMLSpecConnector(spec())
    conn._catalog = await seed.discover_schema()
    await seed.aclose()

    async def reply(*args, **kwargs):
        request = httpx.Request("POST", "https://example.com/$batch")
        if case == "mime":
            return httpx.Response(
                200,
                request=request,
                headers={"Content-Type": "multipart/mixed; boundary=b"},
                text="--b\r\nContent-Type: application/http\r\n\r\n"
                "HTTP/1.1 400 Bad Request\r\n\r\n{}\r\n--b--\r\n",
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
