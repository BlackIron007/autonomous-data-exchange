"""Exercise two approved mappings through the full runner. Place in tests/unit."""

import json
import sqlite3
from contextlib import aclosing, closing

import httpx
import pytest
from test_standard_relationships import root, run, setup  # noqa: F401

from gtadx.connectors.yaml_spec import YAMLConnectorSpec, YAMLSpecConnector
from gtadx.engine.state import StateStore
from gtadx.hitl.gates import RunState
from gtadx.schema.ir import MappingSpec


@pytest.mark.parametrize("readable", [False, True])
@pytest.mark.parametrize("order", ["East", "West", "East,West", "West,East"])
@pytest.mark.parametrize("same_source_id", [False, True])
async def test_shared_target(root, readable, order, same_source_id):  # noqa: F811
    west_id = 1 if same_source_id else 2
    setup(
        root,
        "CREATE TABLE East(id INTEGER PRIMARY KEY, code TEXT);"
        "INSERT INTO East VALUES (1,'east');"
        "CREATE TABLE West(id INTEGER PRIMARY KEY, code TEXT);"
        f"INSERT INTO West VALUES ({west_id},'west');",
        "CREATE TABLE Item(id TEXT PRIMARY KEY, code TEXT);"
        "INSERT INTO Item VALUES ('Z','unrelated');",
    )
    sources = order.split(",")
    mapping = MappingSpec.model_validate(
        {
            "entities": [
                {
                    "source_entity": name,
                    "target_entity": "Item",
                    "field_mappings": [{"source_field": "code", "target_field": "code"}],
                }
                for name in sources
            ]
        }
    )
    entity = {
        "fields": [
            {"name": "id", "field_type": "string", "is_primary_key": True, "read_only": True},
            {"name": "code", "field_type": "string"},
        ],
        "insert": {"method": "POST", "path": "/Item"},
        "delete": {"method": "DELETE", "path": "/Item/{id}"},
    }
    if readable:
        entity["read"] = {"path": "/Item"}
    profile = YAMLConnectorSpec.model_validate(
        {
            "system_name": "fixture",
            "base_url": "https://93.184.216.34",
            "entities": {"Item": entity},
        }
    )
    posts = []
    identifiers = {"east": "A", "west": "B"}

    def handle(req):
        with closing(sqlite3.connect(root / "dst.db")) as db, db:
            assert req.url.path == "/Item"
            if req.method == "POST":
                code = json.loads(req.content)["code"]
                posts.append(code)
                key = identifiers[code]
                db.execute("INSERT INTO Item VALUES (?,?)", (key, code))
                return httpx.Response(201, json={"id": key})
            assert readable and req.method == "GET"
            db.row_factory = sqlite3.Row
            return httpx.Response(200, json=[dict(r) for r in db.execute("SELECT * FROM Item")])

    snapshots = []
    for attempt in range(2):
        async with aclosing(
            YAMLSpecConnector(profile, inner_transport=httpx.MockTransport(handle))
        ) as target:
            result = await run(root, target, mapping)
        with (
            closing(sqlite3.connect(root / "dst.db")) as db,
            closing(StateStore(root / "state.db")) as state,
        ):
            rows = db.execute("SELECT id,code FROM Item ORDER BY id").fetchall()
            intents = state.conn.execute(
                "SELECT source_entity,source_id,status FROM write_intents ORDER BY source_entity"
            ).fetchall()
            claims = [(e.action.value, e.target_id) for e in state.get_applied_wal_reverse("r")]
            recorded = state.get_run_state("r")
        report = result.reconciliation
        print(
            order,
            readable,
            same_source_id,
            attempt,
            posts,
            rows,
            [tuple(i) for i in intents],
            claims,
            recorded,
            result.succeeded_count,
            report and report.verification_status,
        )
        snapshots.append(
            (result, recorded, rows, posts.copy(), claims, [tuple(i) for i in intents])
        )
    expected = sorted(source.lower() for source in sources)
    for result, recorded, rows, submitted, claims, intents in snapshots:
        assert sorted(submitted) == expected
        assert rows == sorted([("Z", "unrelated")] + [(identifiers[c], c) for c in expected])
        assert sorted(claims) == sorted(("CREATED", identifiers[c]) for c in expected)
        assert intents == sorted(
            (s, str(west_id if s == "West" else 1), "SUCCEEDED") for s in sources
        )
        assert result.succeeded_count == len(expected)
        assert result.state == recorded == RunState.COMPLETED
        report = result.reconciliation
        assert report.passed == readable
        assert report.verification_status == ("VERIFIED" if readable else "UNAVAILABLE")
        assert len(report.entities) == len(expected)
        for item in report.entities:
            assert item.expected_target_rows == 1
            assert item.actual_target_rows == (1 if readable else None)
