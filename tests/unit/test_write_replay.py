"""A transport retry must preserve the exact operation or have proof of refusal."""

import sqlite3
from contextlib import closing

import httpx
import pyarrow as pa
import pytest
import sqlalchemy as sa

from gtadx.connectors.base import (
    BatchAtomicFailureError,
    BatchRetryableError,
    WriteEffect,
    WriteEvidence,
    WriteOperationResult,
)
from gtadx.connectors.http_resilience import (
    HTTPWritePolicy,
    UpstreamNetworkError,
    request_with_transient_retry,
)
from gtadx.connectors.odata import ODataConnector
from gtadx.connectors.sql import SQLConnector
from gtadx.connectors.yaml_spec import YAMLConnectorSpec, YAMLSpecConnector
from gtadx.engine.bulk_resilience import BulkDispatcher, BulkRetryPolicy
from gtadx.engine.state import StateStore, WriteIntent


@pytest.mark.parametrize("code", [None, 204, 400, 422])
def test_unproven_rejection(code):
    result = WriteOperationResult(source_id="a", status="REJECTED", status_code=code)
    assert result.status == "UNCERTAIN"


def test_modified_settlement(tmp_path):
    refused = WriteOperationResult(
        source_id="a", status="REJECTED", evidence=WriteEvidence.NOT_APPLIED
    )
    assert refused.status == "REJECTED"
    copied = refused.model_copy(update={
        "target_id": "901", "effect": WriteEffect.CREATED, "evidence": WriteEvidence.UNKNOWN,
    })
    intent = WriteIntent("r", "items", "items", "migration", ("a",))
    path = tmp_path / "ledger"
    with closing(StateStore(path)) as store:
        store.begin_write(intent)
        (result,) = store.settle_write(intent, [copied], payloads={"a": {}}, aliases={})
        assert result.status == "UNCERTAIN" and result.target_id is None
        assert result.effect == WriteEffect.UNKNOWN
    with closing(StateStore(path)) as store:
        assert store.unresolved_writes("r") == {("items", "a")}
        assert store.get_applied_wal_reverse("r")[0].action == "UNRESOLVED"
        with pytest.raises(RuntimeError, match="prevents dispatch"):
            store.begin_write(intent)


async def test_modified_prefix_cannot_be_rejected_or_retried():
    calls = []

    class Adapter:
        async def write_batch(self, entity, batch, *, resume_offset=0, **kwargs):
            calls.append((batch.column("__source_id").to_pylist(), resume_offset))
            if not resume_offset:
                prefix = WriteOperationResult(source_id="a", status="SUCCEEDED", target_id="901")
                prefix.status = "REJECTED"
                raise BatchRetryableError(
                    "busy", completed_results=[prefix], evidence=WriteEvidence.NOT_APPLIED,
                    retry_after="0",
                )
            return [WriteOperationResult(source_id="b", status="SUCCEEDED", target_id="902")]

    results = await BulkDispatcher().dispatch_batch(
        run_id="r", connector=Adapter(), entity="items", batch=pa.table({"__source_id": ["a", "b"]})
    )
    assert calls == [(["a", "b"], 0), (["b"], 1)]
    assert [(r.status, r.target_id) for r in results] == [("UNCERTAIN", None), ("SUCCEEDED", "902")]


async def test_sql_constraint_refusal_and_post_execute_failure(tmp_path):
    path = tmp_path / "db"
    with sqlite3.connect(path) as db:
        db.execute("CREATE TABLE items(id INTEGER PRIMARY KEY, label TEXT UNIQUE)")
        db.execute("INSERT INTO items VALUES (900, 'taken')")
        db.execute("""CREATE TRIGGER fail_receipt AFTER INSERT ON items WHEN NEW.label='trigger'
                      BEGIN SELECT RAISE(FAIL, 'receipt failed'); END""")
    conn = SQLConnector(f"sqlite:///{path}")

    @sa.event.listens_for(conn._engine, "after_cursor_execute")
    def lose_receipt(connection, cursor, statement, parameters, context, executemany):
        if statement.startswith("INSERT"):
            raise RuntimeError("receipt lost")

    results = await conn.write_batch(
        "items",
        pa.table({"__source_id": ["a", "b", "c"], "label": ["taken", "new", "trigger"]}),
        mode="insert",
    )
    with sqlite3.connect(path) as db:
        assert dict(db.execute("SELECT * FROM items")) == {900: "taken", 901: "new", 902: "trigger"}
    assert [(r.status, r.evidence) for r in results] == [
        ("REJECTED", WriteEvidence.NOT_APPLIED),
        ("UNCERTAIN", WriteEvidence.UNKNOWN),
        ("UNCERTAIN", WriteEvidence.UNKNOWN),
    ]


@pytest.mark.parametrize("failure", ["atomic", "busy", "rows", "throttle", "prefix"])
async def test_exception_and_retry_flags_do_not_prove_refusal(failure):
    calls = []

    class Adapter:
        async def write_batch(self, entity, batch, **kwargs):
            calls.append(batch.num_rows)
            if failure == "atomic":
                raise BatchAtomicFailureError("atomic validation failed")
            if failure in {"rows", "throttle"}:
                return [
                    WriteOperationResult(
                        source_id=s,
                        status="REJECTED",
                        retryable=failure == "rows",
                        status_code=429 if failure == "throttle" else None,
                    )
                    for s in batch.column("__source_id").to_pylist()
                ]
            prefix = [WriteOperationResult(source_id="a", target_id="901", status="SUCCEEDED")]
            raise BatchRetryableError(
                "busy", completed_results=prefix if failure == "prefix" else []
            )

    results = await BulkDispatcher(policy=BulkRetryPolicy(max_retries=1)).dispatch_batch(
        run_id="r", connector=Adapter(), entity="items", batch=pa.table({"__source_id": ["a", "b"]})
    )
    assert calls == [2]
    assert results[0].target_id == ("901" if failure == "prefix" else None)
    assert all(r.status == "UNCERTAIN" for r in results[int(failure == "prefix") :])


@pytest.mark.parametrize(
    "failure", [httpx.ConnectError, httpx.ReadTimeout, httpx.RemoteProtocolError]
)
async def test_legacy_hint_and_key_cannot_enable_transport_replay(failure):
    calls = []

    def handler(request):
        calls.append(request.content)
        raise failure("lost response")

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        with pytest.raises(UpstreamNetworkError):
            await request_with_transient_retry(
                client,
                "POST",
                "https://example.com",
                headers={"Idempotency-Key": "k"},
                content=b"test",
                idempotent=True,
                backoff_delays=(),
            )
    assert calls == [b"test"]


@pytest.mark.parametrize("reply", ["forbidden", "challenge", "timeout"])
async def test_multipart_retry_requires_proof_and_preserves_body(reply):
    writes = []
    reads = []

    def handler(request):
        if request.method == "GET":
            reads.append(request.url)
            return httpx.Response(200, headers={"x-csrf-token": str(len(reads))})
        writes.append(
            (
                request.url,
                request.headers["Idempotency-Key"],
                request.headers["Content-Type"],
                request.content,
            )
        )
        if len(writes) == 1:
            if reply == "timeout":
                raise httpx.ReadTimeout("lost reply")
            headers = {"x-csrf-token": "Required"} if reply == "challenge" else {}
            return httpx.Response(403, text="CSRF token required", headers=headers)
        return httpx.Response(200)

    conn = ODataConnector(
        "https://example.com",
        allow_private_network=True,
        inner_transport=httpx.MockTransport(handler),
    )
    try:
        response = await conn._send_batch_request(
            [{"content_id": 1, "method": "POST", "url": "items", "body": {"label": "a"}}],
            idempotency_key="batch",
            policy=HTTPWritePolicy(guaranteed_keyed_replay=True),
        )
        assert len(reads) == (2 if reply == "challenge" else 1)
        if reply == "forbidden":
            assert len(writes) == 1 and response.status_code == 403
        else:
            assert len(writes) == 2 and writes[0] == writes[1] and response.status_code == 200
    finally:
        await conn.aclose()


async def test_guarantee_needs_key_and_refusals_are_strict():
    for bad in (202, 303, 408, 503, "429"):
        with pytest.raises(ValueError):
            HTTPWritePolicy(non_application_statuses=[bad])
    calls = []

    def handler(request):
        calls.append(request.content)
        return httpx.Response(503)

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        response = await request_with_transient_retry(
            client,
            "POST",
            "https://example.com",
            content=b"test",
            write_policy=HTTPWritePolicy(guaranteed_keyed_replay=True),
        )
    assert response.status_code == 503 and calls == [b"test"]


def job_connector(handler):
    spec = YAMLConnectorSpec.from_yaml("""
system_name: test
base_url: https://example.com
allow_private_network: true
supports_idempotency_key: true
entities:
  items:
    async_bulk_job:
      create_job_path: /jobs
      create_write_policy: {non_application_statuses: [429]}
      upload_path_template: /{job_id}/rows
      close_path_template: /{job_id}
      poll_path_template: /{job_id}
      succeeded_results_path_template: /{job_id}/success
      failed_results_path_template: /{job_id}/failure
""")
    return YAMLSpecConnector(spec, inner_transport=httpx.MockTransport(handler))


@pytest.mark.parametrize("body", [
    b"", b"invalid", b"{}", b'{"id":null}', b'{"id":true}', b'{"id":false}',
    b'{"id":""}', b'{"id":"  "}', b'{"id":[]}', b'{"id":{}}', b'{"id":1.2}',
    b'{"id":"../other"}', b'{"id":".."}', b'{"id":"?"}', b'{"id":"bad#id"}',
    b'{"id":"a%2Fb"}', b'{"id":" a "}', b'{"id":"a\\\\b"}',
])
async def test_invalid_job_identity_stops_at_creation(body):
    calls = []

    def handler(request):
        calls.append(request.method)
        return httpx.Response(201, content=body) if len(calls) == 1 else httpx.Response(429)

    conn = job_connector(handler)
    try:
        results = await BulkDispatcher().dispatch_batch(
            run_id="r", connector=conn, entity="items",
            batch=pa.table({"__source_id": ["a", "b"], "label": ["one", "two"]}),
        )
        assert calls == ["POST"]
        assert [r.status for r in results] == ["UNCERTAIN", "UNCERTAIN"]
    finally:
        await conn.aclose()


@pytest.mark.parametrize(("stage", "job_id"), [("PUT", "job"), ("PATCH", "job"), ("PUT", 0)])
async def test_bulk_throttle_after_create_cannot_restart_job(stage, job_id):
    calls = []

    def handler(request):
        calls.append((request.method, request.headers["Idempotency-Key"]))
        if request.method == "PUT":
            assert request.url.path == f"/{job_id}/rows"
        if request.method == stage:
            return httpx.Response(429, headers={"Retry-After": "0"})
        return httpx.Response(201, json={"id": job_id})

    conn = job_connector(handler)
    try:
        results = await BulkDispatcher().dispatch_batch(
            run_id="r",
            connector=conn,
            entity="items",
            batch=pa.table({"__source_id": ["a"], "label": ["one"]}),
        )
        assert [m for m, _ in calls] == ["POST", "PUT"] + (["PATCH"] if stage == "PATCH" else [])
        assert len(set(k for _, k in calls)) == len(calls)
        assert results[0].status == "UNCERTAIN"
    finally:
        await conn.aclose()


@pytest.mark.parametrize("first", [429, 503, "timeout"])
@pytest.mark.parametrize("second", [201, 422, "lost"])
async def test_declared_replay_is_exact_and_cannot_erase_uncertainty(tmp_path, first, second):
    db_path = tmp_path / "destination"
    with sqlite3.connect(db_path) as db:
        db.execute("CREATE TABLE items(id INTEGER PRIMARY KEY, request_key TEXT UNIQUE)")
    calls = []

    def handler(request):
        key = request.headers["Idempotency-Key"]
        calls.append((request.method, request.url, key, request.content))
        with sqlite3.connect(db_path) as db:
            db.execute("INSERT OR IGNORE INTO items(request_key) VALUES (?)", (key,))
            (row_id,) = db.execute("SELECT id FROM items WHERE request_key=?", (key,)).fetchone()
        if len(calls) == 2:
            if first == "timeout":
                raise httpx.ReadTimeout("lost reply")
            return httpx.Response(first, headers={"Retry-After": "0"})
        if len(calls) > 2 and second == "lost":
            raise httpx.ReadTimeout("lost replay")
        return httpx.Response(second if len(calls) == 3 else 201, json={"id": row_id})

    spec = YAMLConnectorSpec.from_yaml("""
system_name: test
base_url: https://example.com
allow_private_network: true
supports_idempotency_key: true
entities:
  items:
    insert:
      method: POST
      path: /items
      write_policy: {guaranteed_keyed_replay: true, non_application_statuses: [422]}
""")
    conn = YAMLSpecConnector(spec, inner_transport=httpx.MockTransport(handler))
    try:
        results = await BulkDispatcher().dispatch_batch(
            run_id="r",
            connector=conn,
            entity="items",
            batch=pa.table({"__source_id": ["a", "b"], "label": ["one", "two"]}),
        )
        assert len(calls) == (4 if second == "lost" else 3)
        assert all(request == calls[1] for request in calls[2:])
        assert calls[0][2] != calls[1][2] and calls[0][3] != calls[1][3]
        assert results[0].target_id == "1"
        assert results[1].status == ("SUCCEEDED" if second == 201 else "UNCERTAIN")
        assert results[1].target_id == ("2" if second == 201 else None)
        with sqlite3.connect(db_path) as db:
            assert db.execute("SELECT id FROM items ORDER BY id").fetchall() == [(1,), (2,)]
    finally:
        await conn.aclose()
