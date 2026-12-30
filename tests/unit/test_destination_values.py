"""Lossless receipts, durable claims and previously checkpointed selectors."""

from contextlib import closing

import httpx
import mcp.types as mcp
import pyarrow as pa
import pytest
from test_graph_intent import group

from gtadx.connectors.base import WriteEffect, WriteOperationResult, compensation_request
from gtadx.connectors.file_export import FileExportConnector
from gtadx.connectors.graphql import GraphQLConnector
from gtadx.connectors.identity import (
    DestinationIdentity,
    compensation_scope,
    destination_identities,
)
from gtadx.connectors.mcp import MCPBridgeConnector
from gtadx.connectors.odata import ODataConnector
from gtadx.connectors.openapi import OpenAPIConnector
from gtadx.engine.state import StateStore, WALAction, WriteIntent
from gtadx.schema.ir import EntitySchema, FieldSchema, FieldType, SchemaCatalog


def contract(name="Item", kind="int64", resource="address"):
    return DestinationIdentity.from_schema(
        "test", EntitySchema(
            name=name, primary_key="id",
            fields=[FieldSchema(name="id", field_type=kind, max_length=4)],
        ), resource,
    )


def receipt(sid, key):
    return WriteOperationResult(
        source_id=sid, target_id=key, status="SUCCEEDED", effect=WriteEffect.CREATED,
    )


@pytest.mark.parametrize("bad", [
    "007", " 7", "7 ", "+7", "-0", "7.0", "7e0", "1_0", "\u0667", "0x7",
    "-9223372036854775809", "9223372036854775808", "1" * 4096,
])
def test_disputed_receipt_and_alias(tmp_path, bad):
    path = tmp_path / "ledger.db"
    with closing(StateStore(path)) as store:
        store.pin_destinations("r", {"Item": contract()})
        intent = WriteIntent("r", "Src", "Item", "migration", ("a", "b"))
        store.begin_write(intent)
        result = store.settle_write(
            intent, [receipt("a", bad), receipt("b", "8")], payloads={"a": {}, "b": {}},
            aliases={"a": ["a", "alias"], "b": ["b", "other"]},
        )
        assert [row.status for row in result] == ["UNCERTAIN", "SUCCEEDED"]
    with closing(StateStore(path)) as store:
        assert store.lookup_target_ids_map("r", "Src") == {"b": "8", "other": "8"}
        assert store.verified_parent_keys("r", "Src", "Item") == {"b": "8"}
        assert store.unresolved_writes("r") == {("Item", "a")}
        entries, blocked = store.rollback_preflight("r")
        assert blocked
        assert [(e.action, e.target_id) for e in entries] == [("CREATED", "8"), ("UNRESOLVED", "")]
        with compensation_scope(store.destinations("r")["Item"]):
            for action, fields in (("delete", None), ("patch_null", {"parent": None})):
                with pytest.raises(ValueError):
                    compensation_request("Item", action, bad, fields)


def test_scalar_and_structured_key_contracts():
    for key in ("0", "-7", "-9223372036854775808", "9223372036854775807"):
        assert contract().accepts(key)
    for bad in (None, 7, 7.0, True, {}, [], "", " "):
        assert not contract().accepts(bad)
    text = contract(kind="string")
    assert text.accepts("007") and text.accepts(" 7 ") and not text.accepts("00007")
    schema = EntitySchema(
        name="Line", primary_key="code", key_fields=["code", "seq"],
        fields=[FieldSchema(name="code", field_type="string"),
                FieldSchema(name="seq", field_type="int64")],
    )
    composite = DestinationIdentity.from_schema("odata", schema, "address")
    assert composite.accepts("code=007|seq=-1")
    for key in ("007", "seq=1|code=007", "code=007|seq=01", "code=x|seq=1|seq=2", "code=|seq=1"):
        assert not composite.accepts(key)
    export = FileExportConnector.compensation_schema(schema)
    assert DestinationIdentity.from_schema("file_export", export, "address").accepts("007")


@pytest.mark.parametrize("protocol", ["graphql", "mcp", "openapi", "odata"])
async def test_typed_adapter_receipts(tmp_path, protocol):
    calls = []

    class Session:
        async def list_tools(self):
            return mcp.ListToolsResult(tools=[mcp.Tool(
                name="Item", inputSchema={
                    "type": "object", "properties": {"id": {"type": "integer"}},
                },
            )])

        async def list_resources(self):
            return mcp.ListResourcesResult(resources=[])

        async def call_tool(self, name, arguments):
            calls.append(name)
            return mcp.CallToolResult(content=[mcp.TextContent(type="text", text='{"id":"007"}')])

    def respond(request):
        calls.append(request.method)
        if protocol == "graphql":
            return httpx.Response(200, json={"data": {"m0": {"item": {"id": "007"}}}})
        if protocol == "odata":
            return httpx.Response(200, json={"responses": [
                {"id": "1", "status": 201, "body": {"id": "007"}},
            ]})
        return httpx.Response(201, json={"id": "007"})

    url = "https://93.184.216.34"
    transport = httpx.MockTransport(respond)
    if protocol == "mcp":
        target = MCPBridgeConnector(session=Session())
        catalog = await target.discover_schema()
        assert not target.can_read_destination("Item")
    else:
        if protocol == "graphql":
            target = GraphQLConnector(url, inner_transport=transport)
        elif protocol == "odata":
            target = ODataConnector(
                url, inner_transport=transport, batch_format="json", enable_csrf_handshake=False,
            )
        else:
            target = OpenAPIConnector(url, inner_transport=transport)
        catalog = SchemaCatalog(system_name="dst", protocol=protocol, entities={
            "Item": EntitySchema(name="Item", primary_key="id", fields=[
                FieldSchema(name="id", field_type="int64", is_primary_key=True),
            ]),
        })
        target._catalog = catalog
    try:
        with closing(StateStore(tmp_path / "state.db")) as store:
            store.pin_destinations("r", destination_identities(target, catalog, {"Item"}))
            intent = WriteIntent("r", "Item", "Item", "migration", ("s",))
            store.begin_write(intent)
            response = await target.write_batch(
                "Item", pa.table({"__source_id": ["s"]}), mode="insert",
            )
            assert response[0].target_id == "007"
            checked = store.settle_write(intent, response, payloads={"s": {}}, aliases={})
            assert checked[0].status == "UNCERTAIN"
            assert not store.lookup_target_ids_map("r", "Item")
            assert store.rollback_preflight("r")[1]
            assert calls == (["Item"] if protocol == "mcp" else ["POST"])
    finally:
        if protocol != "mcp":
            await target.aclose()


def test_atomic_group_cannot_publish_even_valid_member(tmp_path):
    with closing(StateStore(tmp_path / "ledger.db")) as store:
        store.pin_destinations("r", {e: contract(e) for e in ("A", "B")})
        submitted = group()
        assert store.begin_group(submitted)
        settled = store.settle_group(submitted, {
            "A": [receipt("1", "7"), receipt("2", "8")],
            "B": [receipt("1", "8"), receipt("2", "007")],
        })
        assert all(r.status == "UNCERTAIN" for rows in settled.values() for r in rows)
        assert all(not store.lookup_target_ids_map("r", e) for e in ("A", "B"))
        assert [e.action for e in store.get_applied_wal_reverse("r")] == ["UNRESOLVED"] * 4


def test_validation_does_not_create_destructive_authority(tmp_path):
    schema = EntitySchema(name="Item", primary_key="id", fields=[
        FieldSchema(name="id", field_type=FieldType.INT64),
    ])
    catalog = SchemaCatalog(system_name="test", protocol="test", entities={"Item": schema})
    with closing(StateStore(tmp_path / "ledger.db")) as store:
        store.pin_destinations("r", destination_identities(object(), catalog, {"Item"}))
        checked = store.append_write_results("r", "Item", [receipt("a", "007"), receipt("b", "8")])
        assert [r.status for r in checked] == ["UNCERTAIN", "SUCCEEDED"]
        assert not any(e.address_binding for e in store.get_applied_wal_reverse("r"))
        assert store.rollback_preflight("r")[1]


@pytest.mark.parametrize("done", [False, True])
def test_legacy_bound_cycle_never_earns_credit(tmp_path, done):
    path = tmp_path / "ledger.db"
    with closing(StateStore(path)) as store:
        store.pin_destinations("r", {"Item": contract()})
        store.append_wal_bulk(run_id="r", entries=[
            (WALAction.CREATED, "Item", "007", "s", None),
            (WALAction.PATCH_CYCLE_FK, "Item", "007", "s", {"parent": "8"}),
        ])
        entries = store.get_applied_wal_reverse("r")
        assert all(e.address_binding for e in entries)
        if done:
            with store.conn:
                store.conn.executemany(
                    """UPDATE wal_entries SET status='COMPENSATED',undo_evidence='VERIFIED',
                       undo_binding=? WHERE id=?""",
                    [(e.undo_binding("VERIFIED"), e.id) for e in entries],
                )
    with closing(StateStore(path)) as store:
        assert store.rollback_preflight("r")[1]
        assert not list(store.verified_compensations("r"))
        assert len(store.get_applied_wal_reverse("r")) == (0 if done else 2)
