"""Undo must have durable evidence for every destination record it touches."""

import sqlite3

import httpx
import pyarrow as pa
import pytest

from gtadx.api.manager import ControlPlaneManager
from gtadx.connectors.base import CompensationEvidence, WriteOperationResult, compensation_request
from gtadx.connectors.identity import destination_identities
from gtadx.connectors.sql import SQLConnector
from gtadx.connectors.yaml_spec import YAMLConnectorSpec, YAMLSpecConnector
from gtadx.engine.bulk_resilience import BulkDispatcher, BulkRetryPolicy
from gtadx.engine.runner import MigrationRunner
from gtadx.engine.state import StateStore, WALAction
from gtadx.hitl.gates import RunState
from gtadx.schema.ir import EntityMapping, EntitySchema, FieldMapping, MappingSpec, SchemaCatalog


def mapping(*names):
    return MappingSpec(
        entities=[
            EntityMapping(
                source_entity=name,
                target_entity=name,
                field_mappings=[
                    FieldMapping(source_field=col, target_field=col) for col in ("id", "label")
                ],
            )
            for name in names
        ]
    )


class Destination(SQLConnector):
    """A real table with a configurable external-key route."""

    def __init__(self, path, route):
        super().__init__(f"sqlite:///{path}")
        self.route = route
        self.calls = []
        self.undo = []
        if route == "patch":
            self.upsert_batch = None

    async def discover_schema(self):
        catalog = await super().discover_schema()
        table = catalog.entities["items"]
        table.external_id_field = "id"
        table.supports_upsert = self.route != "patch"
        return catalog

    async def lookup_external_ids(self, entity, field, keys):
        # A miss is not evidence. The upsert still encounters an existing row.
        return {"a": "a"} if self.route == "patch" else {}

    async def upsert_batch(self, entity, batch, **kwargs):
        self.calls.append("upsert")
        results = []
        for row in batch.to_pylist():
            (result,) = await super().write_batch(
                entity,
                pa.Table.from_pylist([row]),
                mode="patch" if row["id"] == "a" else "insert",
            )
            if self.route in {"unknown", "missing"} and row["id"] == "a":
                result = WriteOperationResult(
                    source_id=result.source_id,
                    target_id=None if self.route == "missing" else result.target_id,
                    status="SUCCEEDED",
                    status_code=200,
                    created_payload={"created": True},
                )
            results.append(result)
        return results[::-1]

    async def write_batch(self, entity, batch, *, mode, **kwargs):
        self.calls.append(mode)
        kwargs.pop("idempotency_key", None)
        return await super().write_batch(entity, batch, mode=mode, **kwargs)

    async def compensate_batch(self, entity, **kwargs):
        self.undo.append((kwargs["action"], kwargs["target_ids"]))
        return await super().compensate_batch(entity, **kwargs)


@pytest.mark.asyncio
@pytest.mark.parametrize("route", ["upsert", "patch", "unknown", "missing", "create"])
async def test_real_mixed_writes_after_restart(tmp_path, route, monkeypatch):
    monkeypatch.setenv("GTADX_TEMP_DIR", str(tmp_path / "stage"))
    src = tmp_path / "source.db"
    dst = tmp_path / "dest.db"
    for path in (src, dst):
        with sqlite3.connect(path) as db:
            db.execute("CREATE TABLE items (id TEXT PRIMARY KEY, label TEXT)")
            if path == dst:
                db.execute("INSERT INTO items VALUES ('a', 'before')")
            else:
                db.execute("INSERT INTO items VALUES ('b', 'fresh')")
                if route != "create":
                    db.execute("INSERT INTO items VALUES ('a', 'changed')")
    target = Destination(dst, route)
    state_path = tmp_path / "ledger.db"
    store = StateStore(state_path)
    runner = MigrationRunner(store)
    spec = mapping("items")
    result = await runner.run(
        source=SQLConnector(f"sqlite:///{src}"),
        target=target,
        mapping=spec,
        run_id="mixed",
        auto_approve=True,
    )
    assert result.succeeded_count == (1 if route in {"create", "missing"} else 2)
    assert target.calls == (["patch", "insert"] if route == "patch" else ["upsert"])
    store.close()
    store = StateStore(state_path)
    rb = await MigrationRunner(store).rollback(run_id="mixed", target=target, mapping=spec)
    with sqlite3.connect(dst) as db:
        records = db.execute("SELECT * FROM items ORDER BY id").fetchall()
    if route == "create":
        assert records == [("a", "before")]
        assert target.undo == [("delete", ["b"])]
        assert rb.state == RunState.ROLLED_BACK
    else:
        assert records == [("a", "changed"), ("b", "fresh")]
        assert target.undo == []
        assert rb.state != RunState.ROLLED_BACK and rb.compensated_count == 0
        assert rb.failed_count == 2 and rb.error_message
        entries = store.get_applied_wal_reverse("mixed")
        assert {e.source_id: e.action.value for e in entries} == {
            "a": "UNKNOWN" if route in {"unknown", "missing"} else "UPDATED",
            "b": "CREATED",
        }
    store.close()


class Tree:
    def destination_address(self, schema):
        return "tree"

    async def discover_schema(self):
        return SchemaCatalog(system_name="tree", protocol="test", entities={
            name: EntitySchema(name=name, primary_key="id",
                               fields=[dict(name="id", field_type="string")])
            for name in self.records
        })

    def __init__(self):
        self.records = {"Parent": {"p"}, "Child": {"c", "d"}}
        self.calls = []
        self.fail = None

    async def compensate(self, entity, *, action, target_id, patch_fields=None):
        self.calls.append((action, target_id))
        request = compensation_request(entity, action, target_id, patch_fields)
        if self.fail == target_id:
            return request.with_evidence(CompensationEvidence.NOT_APPLIED)
        if action == "delete":
            self.records[entity].remove(target_id)
        return request.with_evidence(CompensationEvidence.VERIFIED)


@pytest.mark.asyncio
@pytest.mark.parametrize("legacy", [True, False])
async def test_legacy_insert_or_unowned_cycle_blocks_all_mutations(tmp_path, legacy):
    path = tmp_path / "old.db"
    with sqlite3.connect(path) as db:
        db.execute("""CREATE TABLE wal_entries (
            id INTEGER PRIMARY KEY, run_id TEXT, seq_no INTEGER, action TEXT, target_entity TEXT,
            target_id TEXT, source_id TEXT, patch_fields_json TEXT, status TEXT DEFAULT 'APPLIED'
        )""")
        if legacy:
            db.execute("""INSERT INTO wal_entries VALUES
                (1,'old',1,'INSERT','Parent','p','s','{}','APPLIED')""")
        db.execute("""INSERT INTO wal_entries VALUES
            (2,'old',2,'PATCH_CYCLE_FK','Child','c','sc','{"parent":"p"}','APPLIED')""")
    store = StateStore(path)
    store.upsert_run(run_id="old", source_name="src", target_name="dst", state=RunState.COMPLETED)
    target = Tree()
    rb = await MigrationRunner(store).rollback(
        run_id="old",
        target=target,
        mapping=mapping("Parent", "Child"),
    )
    assert target.calls == []
    assert target.records["Parent"] == {"p"}
    assert rb.state == RunState.COMPLETED and rb.error_message
    store.close()
    manager = ControlPlaneManager(state_db_path=path)
    pre = manager.get_rollback_preflight("old")
    assert pre["applied_wal_count"] == 1 + legacy
    detail = manager.get_run_summary("old")["rollback_error"]
    assert pre["rollback_error"] == detail
    assert detail["code"] == "ROLLBACK_BLOCKED"
    assert "review" in detail["suggested_fix"].lower()
    assert "retry" not in str(detail).lower()
    blocked = await manager.start_rollback_background("old", confirm_sequence_gaps=True)
    assert blocked["status"] == "ROLLBACK_BLOCKED" and blocked["rollback_error"] == detail
    assert "old" not in manager._background_tasks
    sync = await manager.rollback_run("old", confirm_sequence_gaps=True)
    assert sync.failed_count == pre["applied_wal_count"] and sync.error_message
    manager.state.close()


@pytest.mark.asyncio
async def test_pending_legacy_parent_blocks_even_verified_child_and_patch():
    store = StateStore()
    store.append_wal_bulk(
        run_id="r",
        entries=[
            (WALAction.INSERT, "Parent", "p", "p", None),
            (WALAction.CREATED, "Child", "c", "c", None),
            (WALAction.PATCH_CYCLE_FK, "Child", "c", "c", {"parent": "p"}),
        ],
    )
    target = Tree()
    result = await MigrationRunner(store).rollback(
        run_id="r",
        target=target,
        mapping=mapping("Parent", "Child"),
    )
    assert target.calls == [] and result.failed_count == 3
    assert store.get_applied_wal_reverse("r")[-1].action == WALAction.INSERT
    store.close()


@pytest.mark.asyncio
async def test_checkpointed_child_failure_holds_parent_until_resume(tmp_path):
    path = tmp_path / "resume.db"
    store = StateStore(path)
    target = Tree()
    store.pin_destinations("tree", destination_identities(
        target, await target.discover_schema(), set(target.records),
    ))
    store.append_wal_bulk(
        run_id="tree",
        entries=[
            (WALAction.CREATED, "Parent", "p", "p", None),
            (WALAction.CREATED, "Child", "c", "c", None),
            (WALAction.CREATED, "Child", "d", "d", None),
            (WALAction.PATCH_CYCLE_FK, "Parent", "p", "p", {"child": "c"}),
        ],
    )
    spec = mapping("Parent", "Child")
    target.fail = "p"
    first = await MigrationRunner(store).rollback(run_id="tree", target=target, mapping=spec)
    assert first.failed_count == 4 and target.calls == [("patch_null", "p")]
    target.fail = "c"
    second = await MigrationRunner(store).rollback(run_id="tree", target=target, mapping=spec)
    assert second.failed_count == 2
    assert target.records == {"Parent": {"p"}, "Child": {"c"}}
    store.close()
    target.fail = None
    target.calls.clear()
    store = StateStore(path)
    last = await MigrationRunner(store).rollback(run_id="tree", target=target, mapping=spec)
    assert last.state == RunState.ROLLED_BACK
    assert target.calls == [("delete", "c"), ("delete", "p")]
    assert target.records == {"Parent": set(), "Child": set()}
    store.close()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "constraint",
    [
        "PRIMARY KEY(id) ON CONFLICT REPLACE",
        "PRIMARY KEY(id) ON CONFLICT IGNORE",
        "PRIMARY KEY(id, label)",
    ],
)
async def test_sql_success_without_exact_creation_proof(tmp_path, constraint):
    path = tmp_path / "ambiguous.db"
    with sqlite3.connect(path) as db:
        db.execute(f"CREATE TABLE items (id TEXT, label TEXT, {constraint})")
        db.execute("INSERT INTO items VALUES ('a', 'existing')")
    target = Destination(path, "create")
    results = await target.write_batch(
        "items",
        pa.table({"__source_id": ["s"], "id": ["a"], "label": ["changed"]}),
        mode="insert",
    )
    store = StateStore()
    store.append_write_results("sql", "items", results)
    rb = await MigrationRunner(store).rollback(
        run_id="sql", target=target, mapping=mapping("items")
    )
    assert not target.undo and rb.failed_count == 1
    with sqlite3.connect(path) as db:
        assert db.execute("SELECT count(*) FROM items WHERE id = 'a'").fetchone()[0] >= 1
    store.close()


@pytest.mark.asyncio
async def test_atomic_graph_mixed_outcomes_block_all_deletes(tmp_path, monkeypatch):
    monkeypatch.setenv("GTADX_TEMP_DIR", str(tmp_path / "stage"))
    src = tmp_path / "graph-source.db"
    dst = tmp_path / "graph-dest.db"
    for path in (src, dst):
        with sqlite3.connect(path) as db:
            db.execute("CREATE TABLE A(id TEXT PRIMARY KEY, label TEXT NOT NULL REFERENCES B(id))")
            db.execute("CREATE TABLE B(id TEXT PRIMARY KEY, label TEXT NOT NULL REFERENCES A(id))")
            if path == src:
                db.execute("INSERT INTO A VALUES ('a', 'b')")
                db.execute("INSERT INTO B VALUES ('b', 'a')")
            else:
                db.execute("INSERT INTO B VALUES ('b', 'existing')")

    class Graph(SQLConnector):
        supports_atomic_graph = True

        def __init__(self, uri):
            super().__init__(uri)
            self.calls = []

        async def write_atomic_graph_cluster(self, entities, batches, **kwargs):
            self.calls.append("graph")
            return {
                e: await self.write_batch(e, batches[e], mode="insert" if e == "A" else "patch")
                for e in entities
            }

        async def compensate_batch(self, entity, **kwargs):
            self.calls.append("undo")
            return await super().compensate_batch(entity, **kwargs)

    target = Graph(f"sqlite:///{dst}")
    store = StateStore()
    runner = MigrationRunner(store)
    spec = mapping("A", "B")
    await runner.run(
        source=SQLConnector(f"sqlite:///{src}"),
        target=target,
        mapping=spec,
        run_id="graph",
        auto_approve=True,
    )
    rb = await runner.rollback(run_id="graph", target=target, mapping=spec)
    assert target.calls == ["graph"] and rb.failed_count == 2
    assert {e.action for e in store.get_applied_wal_reverse("graph")} == {
        WALAction.CREATED,
        WALAction.UPDATED,
    }
    with sqlite3.connect(dst) as db:
        assert db.execute("SELECT * FROM A").fetchall() == [("a", "b")]
        assert db.execute("SELECT * FROM B").fetchall() == [("b", "a")]
    store.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("exhaust", [False, True])
async def test_yaml_retry_does_not_reissue_acknowledged_upsert(exhaust):
    calls = []
    keys = []

    def handler(request):
        calls.append(request.url.path)
        keys.append(request.headers["Idempotency-Key"])
        if request.url.path == "/items/b" and (exhaust or calls.count("/items/b") == 1):
            return httpx.Response(429, headers={"Retry-After": "0"})
        return httpx.Response(
            200,
            json={
                "id": request.url.path[-1],
                "new": calls.count(request.url.path) == 1,
            },
        )

    spec = YAMLConnectorSpec.from_yaml("""
system_name: test
base_url: https://example.com
supports_idempotency_key: true
allow_private_network: true
entities:
  items:
    external_id_field: key
    upsert:
      method: PUT
      path: "/items/{external_id}"
      created_jmespath: new
      write_policy: {non_application_statuses: [429]}
""")
    conn = YAMLSpecConnector(spec, inner_transport=httpx.MockTransport(handler))
    try:
        dispatcher = BulkDispatcher(policy=BulkRetryPolicy(max_retries=1))
        results = await dispatcher.dispatch_batch(
            run_id="retry",
            connector=conn,
            entity="items",
            batch=pa.table({"__source_id": ["1", "2"], "key": ["a", "b"]}),
            mode="upsert",
            external_id_field="key",
        )
        assert calls == ["/items/a", "/items/b", "/items/b"]
        assert keys[0] != keys[1] == keys[2]
        assert len(results) == 2
        assert results[0].target_id == "a" and results[0].effect == "CREATED"
        if exhaust:
            assert results[1].source_id == "2" and results[1].status == "REJECTED"
        else:
            assert results[1].target_id == "b" and results[1].effect == "UPDATED"
    finally:
        await conn.aclose()


@pytest.mark.asyncio
async def test_async_retry_preserves_prior_job_and_blocks_uncorrelated_success(monkeypatch):
    monkeypatch.setattr("gtadx.connectors.yaml_spec._BULK_JOB_MAX_ROWS", 1)
    keys = []
    uploads = []

    def handler(request):
        path = request.url.path
        if request.method == "POST":
            keys.append(request.headers["Idempotency-Key"])
            if len(keys) == 2:
                return httpx.Response(429, headers={"Retry-After": "0"})
            return httpx.Response(201, json={"id": str(len(keys))})
        if request.method == "PUT":
            uploads.append(request.content.decode().splitlines()[-1])
            return httpx.Response(201)
        if path.endswith("/success"):
            row = "a,1,true" if path == "/1/success" else "x,2,true"
            return httpx.Response(200, text=f"key,id,new\n{row}\n")
        if path.endswith("/failure"):
            return httpx.Response(200, text="key,error\n")
        return httpx.Response(200, json={"state": "JobComplete"})

    spec = YAMLConnectorSpec.from_yaml("""
system_name: test
base_url: https://example.com
supports_idempotency_key: true
allow_private_network: true
entities:
  items:
    external_id_field: key
    async_bulk_job:
      create_job_path: /jobs
      create_write_policy: {non_application_statuses: [429]}
      create_job_body: {operation: upsert}
      upload_path_template: /{job_id}/rows
      close_path_template: /{job_id}
      poll_path_template: /{job_id}
      succeeded_results_path_template: /{job_id}/success
      failed_results_path_template: /{job_id}/failure
      result_id_field: id
      result_created_field: new
""")
    conn = YAMLSpecConnector(spec, inner_transport=httpx.MockTransport(handler))
    try:
        results = await BulkDispatcher().dispatch_batch(
            run_id="jobs",
            connector=conn,
            entity="items",
            batch=pa.table({"__source_id": ["s1", "s2"], "key": ["a", "b"]}),
            mode="upsert",
            external_id_field="key",
        )
        assert uploads == ["a", "b"] and keys[0] != keys[1] == keys[2]
        assert results[0].effect == "CREATED" and results[0].target_id == "1"
        assert results[1].status == "UNCERTAIN"
        assert results[1].effect == "UNKNOWN" and results[1].target_id is None
        store = StateStore()
        store.append_write_results("jobs", "items", results)
        rb = await MigrationRunner(store).rollback(
            run_id="jobs", target=conn, mapping=mapping("items")
        )
        assert rb.failed_count == 2 and rb.compensated_count == 0
        store.close()
    finally:
        await conn.aclose()
