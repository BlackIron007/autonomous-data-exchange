"""Independent Slice 4 checks. Place next to test_standard_relationships.py."""

import sqlite3
from contextlib import aclosing, closing

import httpx
import pytest
from test_standard_relationships import mapping, root, run, setup  # noqa: F401

from gtadx.connectors.yaml_spec import YAMLConnectorSpec, YAMLSpecConnector
from gtadx.engine.runner import MigrationRunner
from gtadx.engine.state import StateStore
from gtadx.hitl.gates import RunState


@pytest.mark.parametrize("readable", [True, False])
@pytest.mark.parametrize(
    "case,key,header,record,valid",
    [
        ("plain", "B", "sf__Created,sf__Id", "true,B", True),
        ("quoted-space", "A ", "sf__Created,sf__Id", 'true,"A "', True),
        ("space", "A ", "sf__Created,sf__Id", "true,A ", True),
        ("duplicate-id", "B", "sf__Created,sf__Id,sf__Id", "true,B,A", False),
        ("reversed-id", "B", "sf__Created,sf__Id,sf__Id", "true,A,B", False),
        ("duplicate-effect", "B", "sf__Created,sf__Created,sf__Id", "false,true,B", False),
        ("extra-cell", "B", "sf__Created,sf__Id", "true,A,B", False),
        ("open-quote", "B", "sf__Created,sf__Id", 'true,"A', False),
    ],
)
async def test_csv_receipt(root, readable, case, key, header, record, valid):  # noqa: F811
    setup(
        root,
        "CREATE TABLE Item(id INTEGER PRIMARY KEY, code TEXT);INSERT INTO Item VALUES (1,'fresh');",
        "CREATE TABLE Item(id TEXT PRIMARY KEY, code TEXT);INSERT INTO Item VALUES ('A','old');",
    )
    entity = {
        "fields": [
            {"name": "id", "field_type": "string", "is_primary_key": True, "read_only": True},
            {"name": "code", "field_type": "string"},
        ],
        "insert": {"method": "POST", "path": "/Item"},
        "delete": {"method": "DELETE", "path": "/Item/{id}"},
        "async_bulk_job": {
            "create_job_path": "/jobs",
            "upload_path_template": "/jobs/{job_id}/data",
            "close_path_template": "/jobs/{job_id}",
            "poll_path_template": "/jobs/{job_id}",
            "succeeded_results_path_template": "/jobs/{job_id}/ok",
            "failed_results_path_template": "/jobs/{job_id}/bad",
            "result_format": "csv",
            "result_created_field": "sf__Created",
            "poll_interval_seconds": 0,
        },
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
    deletes = []
    calls = []

    def handle(request):
        path = request.url.path
        calls.append((request.method, path))
        with closing(sqlite3.connect(root / "dst.db")) as db, db:
            if path == "/jobs":
                return httpx.Response(201, json={"id": "J"})
            if path == "/jobs/J/data":
                assert b"fresh" in request.content
                return httpx.Response(201)
            if path == "/jobs/J":
                if request.method == "PATCH":
                    db.execute("INSERT INTO Item VALUES (?,'fresh')", (key,))
                return httpx.Response(200, json={"state": "JobComplete"})
            if path == "/jobs/J/ok":
                return httpx.Response(
                    200,
                    text=f"code,{header}\r\nfresh,{record}\r\n",
                    headers={"Content-Type": "text/csv"},
                )
            if path == "/jobs/J/bad":
                return httpx.Response(
                    200, text="code,sf__Error\r\n", headers={"Content-Type": "text/csv"}
                )
            if path == "/Item" and request.method == "GET":
                db.row_factory = sqlite3.Row
                return httpx.Response(
                    200, json=[dict(row) for row in db.execute("SELECT * FROM Item")]
                )
            assert path.startswith("/Item/") and request.method == "DELETE"
            value = path[len("/Item/") :]
            deletes.append(value)
            db.execute("DELETE FROM Item WHERE id=?", (value,))
            return httpx.Response(204)

    def target():
        return YAMLSpecConnector(profile, inner_transport=httpx.MockTransport(handle))

    spec = mapping(Item={"code": "code"})
    async with aclosing(target()) as dest:
        f = await run(root, dest, spec)
    assert ("GET", "/jobs/J/ok") in calls, (calls, f)
    checks = []
    for _ in range(2):
        async with aclosing(target()) as dest:
            with closing(StateStore(root / "state.db")) as state:
                entries = state.get_applied_wal_reverse("r")
                pending = [(e.action.value, e.target_id) for e in entries]
                result = await MigrationRunner(state).rollback(
                    run_id="r", target=dest, mapping=spec
                )
        with closing(sqlite3.connect(root / "dst.db")) as db:
            rows = db.execute("SELECT * FROM Item ORDER BY id").fetchall()
        print(
            case,
            readable,
            f.state,
            f.reconciliation and f.reconciliation.passed,
            pending,
            deletes,
            result.state,
            rows,
        )
        checks.append((pending, deletes.copy(), result.state, rows))
    for i, (pending, requests, undo_state, rows) in enumerate(checks):
        assert ("A", "old") in rows, (rows, requests)
        if valid:
            assert pending == ([("CREATED", key)] if i == 0 else [])
            assert (
                requests == [key] and rows == [("A", "old")] and undo_state == RunState.ROLLED_BACK
            )
        else:
            assert rows == [("A", "old"), (key, "fresh")] and not requests
            assert len(pending) == 1 and pending[0][0] == "UNRESOLVED"
            assert not (f.reconciliation and f.reconciliation.passed)
            assert f.state == RunState.QUARANTINE_REVIEW and undo_state != RunState.ROLLED_BACK
