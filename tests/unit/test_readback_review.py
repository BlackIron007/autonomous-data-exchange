"""Destination pages must cover distinct published IDs. Place in tests/unit."""

import json
import sqlite3
from contextlib import aclosing, closing

import httpx
import pytest
from test_standard_relationships import mapping, root, run, setup  # noqa: F401

from gtadx.connectors.graphql import GraphQLConnector
from gtadx.hitl.gates import RunState


@pytest.mark.parametrize("pages", [("A", "B"), ("B", "A"), ("A",), ("A", "A"), ("B", "B")])
async def test_destination_readback(root, pages):  # noqa: F811
    setup(
        root,
        "CREATE TABLE Item(id INTEGER PRIMARY KEY, code TEXT);"
        "INSERT INTO Item VALUES (1,'first'),(2,'second');",
        "CREATE TABLE Item(id TEXT PRIMARY KEY, code TEXT);",
    )
    seen = []
    mutations = []

    def handler(request):
        body = json.loads(request.content)
        q = body["query"]
        if "__schema" in q:
            return httpx.Response(403, json={"errors": [{"message": "Introspection disabled"}]})
        with closing(sqlite3.connect(root / "dst.db")) as db, db:
            if "createItem" in q:
                mutations.append(q)
                assert q.count("createItem") == 2
                db.executemany("INSERT INTO Item VALUES (?,?)", [("A", "first"), ("B", "second")])
                return httpx.Response(
                    200,
                    json={
                        "data": {
                            f"m{i}": {"item": {"id": k}, "userErrors": []}
                            for i, k in enumerate(("A", "B"))
                        }
                    },
                )
            assert "items(" in q
            # A separate change after acknowledgement and before the first observation.
            # The destination remains static throughout all pages.
            if not seen:
                for key in {"A", "B"} - set(pages):
                    db.execute("DELETE FROM Item WHERE id=?", (key,))
            idx = int(body["variables"]["after"] or 0)
            key = pages[idx]
            db.row_factory = sqlite3.Row
            row = dict(db.execute("SELECT * FROM Item WHERE id=?", (key,)).fetchone())
            seen.append(key)
            return httpx.Response(
                200,
                json={
                    "data": {
                        "items": {
                            "nodes": [row],
                            "pageInfo": {
                                "hasNextPage": idx + 1 < len(pages),
                                "endCursor": str(idx + 1),
                            },
                        }
                    }
                },
            )

    target = GraphQLConnector(
        "https://93.184.216.34/graphql",
        sdl_text="""
        type Item { id: ID!, code: String! }
        type PageInfo { hasNextPage: Boolean!, endCursor: String }
        type ItemConnection { nodes: [Item!]!, pageInfo: PageInfo! }
        type Query { items(first: Int, after: String): ItemConnection! }
        input ItemInput { code: String! }
        type UserError { field: String, message: String }
        type ItemPayload { item: Item, userErrors: [UserError!]! }
        type Mutation { createItem(input: ItemInput!): ItemPayload! }
        """,
        inner_transport=httpx.MockTransport(handler),
    )
    async with aclosing(target):
        result = await run(root, target, mapping(Item={"code": "code"}))
    with closing(sqlite3.connect(root / "dst.db")) as db:
        actual = db.execute("SELECT id FROM Item ORDER BY id").fetchall()
    report = result.reconciliation
    print(pages, actual, seen, result.state, report)
    assert len(mutations) == 1 and result.succeeded_count == 2
    assert seen == list(pages) and actual == [(k,) for k in sorted(set(pages))]
    if len(set(pages)) == 2:
        assert report.passed and result.state == RunState.COMPLETED
    else:
        assert not report.passed and report.verification_status == "FAILED"
        assert result.state != RunState.COMPLETED
