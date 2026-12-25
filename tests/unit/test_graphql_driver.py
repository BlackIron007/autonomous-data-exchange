"""Unit tests for GraphQL driver: SDL fallback, QueryBudget, cost throttle, 200 OK errors."""

from __future__ import annotations

import json

import httpx
import pyarrow as pa
import pytest

from gtadx.connectors.graphql import GraphQLConnector, QueryBudget

_SDL = """
type Organization {
  id: ID!
  name: String!
  owner: User
}

type User {
  id: ID!
  email: String!
  org: Organization
}

type Query {
  users: [User!]!
}
"""


@pytest.mark.asyncio
async def test_graphql_sdl_fallback_depth_budget_and_cost_throttle() -> None:
    pauses: list[float] = []

    async def fake_sleep(sec: float) -> None:
        pauses.append(sec)

    async def handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content.decode("utf-8"))
        q = body["query"]
        if "__schema" in q:
            return httpx.Response(403, json={"errors": [{"message": "Introspection disabled"}]})
        return httpx.Response(
            200,
            json={
                "data": {
                    "users": {
                        "nodes": [{"id": "u1", "email": "a@example.com"}],
                        "pageInfo": {"hasNextPage": False, "endCursor": None},
                    }
                },
                "extensions": {
                    "cost": {
                        "throttleStatus": {
                            "currentlyAvailable": 20,
                            "restoreRate": 40,
                        }
                    }
                },
            },
        )

    conn = GraphQLConnector(
        "https://gql.example.com/graphql",
        sdl_text=_SDL,
        allow_private_network=True,
        inner_transport=httpx.MockTransport(handler),
        query_budget=QueryBudget(max_depth=2, max_fields=10, min_available_cost=100),
        sleep_fn=fake_sleep,
    )
    catalog = await conn.discover_schema()
    assert "User" in catalog.entities
    assert "Organization" in catalog.entities

    # Verify depth/cycle guard prevents infinite User -> org -> owner -> org recursion.
    selection = conn.build_selection_set("User")
    assert "org { id name }" in selection
    assert "owner" not in selection or selection.count("org") == 1

    batches = [b async for b in conn.read_batches("User")]
    assert len(batches) == 1
    assert batches[0].num_rows == 1
    assert len(pauses) == 1 and pauses[0] == pytest.approx(2.0)
    await conn.aclose()


@pytest.mark.asyncio
async def test_graphql_http_200_partial_errors_and_user_errors_quarantine() -> None:
    async def handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content.decode("utf-8"))
        if "__schema" in body["query"]:
            return httpx.Response(403, json={"errors": [{"message": "disabled"}]})
        return httpx.Response(
            200,
            json={
                "data": {
                    "m0": {"user": {"id": "g-101"}, "userErrors": []},
                    "m1": {
                        "user": None,
                        "userErrors": [
                            {"field": "email", "message": "Duplicate email", "code": "DUPLICATE"}
                        ],
                    },
                    "m2": None,
                },
                "errors": [
                    {"message": "Invalid input on m2", "path": ["m2"]},
                ],
            },
        )

    conn = GraphQLConnector(
        "https://gql.example.com/graphql",
        sdl_text=_SDL,
        allow_private_network=True,
        inner_transport=httpx.MockTransport(handler),
        non_application_codes={("User", "insert"): frozenset({"DUPLICATE"})},
    )
    batch = pa.table(
        {
            "__source_id": ["s1", "s2", "s3"],
            "email": ["ok@acme.com", "dup@acme.com", "bad"],
        }
    )
    results = await conn.write_batch("User", batch, mode="insert")
    by_sid = {r.source_id: r for r in results}
    assert by_sid["s1"].status == "SUCCEEDED"
    assert by_sid["s1"].target_id == "g-101"
    assert by_sid["s2"].status == "REJECTED"
    assert "Duplicate email" in (by_sid["s2"].error or "")
    # A resolver error with a path is not proof of non-application.
    assert by_sid["s3"].status == "UNCERTAIN"
    assert by_sid["s3"].target_id is None
    await conn.aclose()
