"""Physical controls for source-scoped migration, recovery and compensation."""

import asyncio
import json
import sqlite3
from contextlib import closing

import pyarrow as pa
import pytest
from test_standard_relationships import root, run, setup  # noqa: F401

from gtadx.api.manager import ControlPlaneManager
from gtadx.connectors.base import (
    CredentialExpiredError,
    WriteDispatchError,
    WriteEffect,
    WriteOperationResult,
    uncertain_write,
)
from gtadx.connectors.file_export import FileExportConnector
from gtadx.connectors.http_resilience import UpstreamNetworkError
from gtadx.connectors.sql import SQLConnector
from gtadx.engine import runner
from gtadx.engine.certificate import AuditCertificateGenerator
from gtadx.engine.planner import MigrationPlan
from gtadx.engine.state import StateStore
from gtadx.hitl.gates import GateName, RunState, compute_artifact_hash
from gtadx.schema.ir import EntityMapping, FieldMapping, MappingSpec, SideEffectDescriptor

pytestmark = pytest.mark.asyncio
ROWS = [("A", "east"), ("B", "west"), ("Z", "unrelated")]


def mapped(source, target, **fields):
    return EntityMapping(
        source_entity=source,
        target_entity=target,
        field_mappings=[FieldMapping(source_field=s, target_field=t) for s, t in fields.items()],
    )


def prepare(path, order=("East", "West")):
    setup(
        path,
        "CREATE TABLE East(id INTEGER PRIMARY KEY,code TEXT);"
        "INSERT INTO East VALUES(1,'east');"
        "CREATE TABLE West(id INTEGER PRIMARY KEY,code TEXT);"
        "INSERT INTO West VALUES(1,'west');",
        "CREATE TABLE Item(id TEXT PRIMARY KEY,code TEXT);"
        "INSERT INTO Item VALUES('Z','unrelated');",
    )
    spec = MappingSpec(entities=[])
    for name in order:
        em = mapped(name, "Item", code="code")
        em.field_mappings.append(
            FieldMapping(
                source_field="code",
                target_field="id",
                transform_sql="CASE WHEN code='east' THEN 'A' ELSE 'B' END",
            )
        )
        spec.entities.append(em)
    return spec


def read(path, sql="SELECT id,code FROM Item ORDER BY id"):
    with closing(sqlite3.connect(path / "dst.db")) as db:
        return db.execute(sql).fetchall()


class Target(SQLConnector):
    def __init__(self, path, *, readable=True, fault=None):
        super().__init__(f"sqlite:///{path / 'dst.db'}")
        self.calls = []
        self.readable = readable
        self.fault = fault
        self.scans = 0
        self.probes = 0

    def can_read_destination(self, entity):
        return self.readable

    async def read_batches(self, *args, **kw):
        self.scans += 1
        async for batch in super().read_batches(*args, **kw):
            yield batch

    async def verify_records_exist(self, *args, **kw):
        self.probes += 1
        return await super().verify_records_exist(*args, **kw)

    async def write_batch(self, entity, batch, **kwargs):
        self.calls.append((entity, kwargs.get("idempotency_key")))
        if self.fault == "collision" and batch.column("code")[0].as_py() == "west":
            return [
                WriteOperationResult(
                    source_id="1",
                    status="SUCCEEDED",
                    effect=WriteEffect.CREATED,
                    target_id="A",
                )
            ]
        if self.fault == "update":
            (row,) = batch.to_pylist()
            with self._engine.begin() as conn:
                assert conn.exec_driver_sql(
                    "UPDATE Item SET code=? WHERE id=?", (row["code"], row["id"]),
                ).rowcount == 1
            return [
                WriteOperationResult(
                    source_id="1",
                    status="SUCCEEDED",
                    effect=WriteEffect.UPDATED,
                    target_id=row["id"],
                )
            ]
        results = await super().write_batch(entity, batch, mode=kwargs["mode"])
        if self.fault == "lost" and len(self.calls) == 1:
            return [uncertain_write("1")]
        return results


async def undo(path, target, spec):
    with closing(StateStore(path / "state.db")) as store:
        return await runner.MigrationRunner(store).rollback(run_id="r", target=target, mapping=spec)


@pytest.mark.parametrize("reverse", [True, False])
async def test_native_namespaces_and_undo(root, reverse):  # noqa: F811
    spec = prepare(root)
    if reverse:
        spec.entities.reverse()
    for i in range(2):
        with closing(Target(root)) as dst:
            result = await run(root, dst, spec)
            assert result.state == "COMPLETED" and result.reconciliation.passed
            assert result.reconciliation.execution_status == "COMPLETE"
            assert result.blast_radius.estimated_inserts == {"Item": 2}
            assert result.blast_radius.affected_entities == ["Item"]
            assert len(dst.calls) == (2 if not i else 0)
            assert dst.scans + dst.probes == 1
            assert read(root) == ROWS
    with closing(StateStore(root / "state.db")) as state:
        log = state.get_applied_wal_reverse("r")
        assert {(e.owner, e.source_id, e.target_id) for e in log} == {
            ("East", "1", "A"),
            ("West", "1", "B"),
        }
    for _ in range(2):
        with closing(Target(root)) as dst:
            assert (await undo(root, dst, spec)).state == "ROLLED_BACK"
            assert read(root) == ROWS[-1:]
        with closing(StateStore(root / "state.db")) as state:
            assert state.count_record_statuses("r") == {"COMPENSATED": 2}


@pytest.mark.parametrize("kind", ["drop_mapping", "drop_row", "drop_phase"])
@pytest.mark.parametrize("managed", [False, True])
async def test_independent_execution_barrier(root, monkeypatch, kind, managed):  # noqa: F811
    spec = prepare(root)
    original = MigrationPlan.bind
    transform = runner.DuckDBTransformer.transform_and_dedup

    def bind(self, mapping):
        phases = original(self, mapping)
        if kind == "drop_phase":
            return []
        if kind == "drop_mapping":
            phases[0].mappings.pop()
        return phases

    def project(self, **kwargs):
        result = transform(self, **kwargs)
        if kind == "drop_row" and kwargs["mapping"].source_entity == "West":
            return result.slice(0, 0)
        return result

    monkeypatch.setattr(MigrationPlan, "bind", bind)
    monkeypatch.setattr(runner.DuckDBTransformer, "transform_and_dedup", project)
    manager = ControlPlaneManager(state_db_path=root / "state.db")
    with (
        closing(manager.state),
        closing(SQLConnector(f"sqlite:///{root / 'src.db'}")) as src,
        closing(Target(root, readable=False)) as dst,
    ):
        if managed:

            async def described(*args, **kwargs):
                pass

            monkeypatch.setattr(manager, "_assert_conn_access", lambda *args: "default")
            monkeypatch.setattr(manager, "ensure_entities_described", described)
            monkeypatch.setattr(manager, "build_connector", {"src": src, "dst": dst}.__getitem__)
            result = await manager.start_or_resume_run(
                run_id="r",
                mapping=spec,
                source_conn_id="src",
                target_conn_id="dst",
                auto_approve=True,
            )
        else:
            result = await manager.runner.run(
                run_id="r",
                source=src,
                target=dst,
                mapping=spec,
                auto_approve=True,
            )
        assert result.state == RunState.FAILED
        assert result.succeeded_count == int(kind != "drop_phase")
        assert result.reconciliation.execution_status == "INCOMPLETE"
        assert result.reconciliation.verification_status == "UNAVAILABLE"
        assert not result.reconciliation.passed
        assert not dst.probes and not dst.scans
        assert read(root) == (ROWS[::2] if kind != "drop_phase" else ROWS[-1:])
        summary = manager.get_run_summary("r")
        assert summary["state"] == "FAILED"
        assert summary["failure_detail"]["code"] == "EXECUTION_INCOMPLETE"
        assert summary["reconciliation"]["execution_status"] == "INCOMPLETE"
        events = manager.list_run_events("r")
        assert not any(e.event_type == "RUN_COMPLETED" for e in events)
        assert events[-1].event_type == "RUN_FAILED"
        cert = AuditCertificateGenerator().generate(
            run_id="r",
            ledger=manager.runner.ledger,
            state_store=manager.state,
        )
        assert cert.run_state == "FAILED" and cert.reconciliation.execution_status == "INCOMPLETE"


@pytest.mark.parametrize("fault", ["collision", "update", "lost"])
async def test_competing_claims_and_independent_outcomes(root, fault):  # noqa: F811
    spec = prepare(root)
    if fault == "update":
        spec.entities[1].field_mappings = spec.entities[0].field_mappings
        with closing(sqlite3.connect(root / "src.db")) as db, db:
            db.execute("UPDATE West SET code='east'")
        with closing(sqlite3.connect(root / "dst.db")) as db, db:
            db.execute("INSERT INTO Item VALUES('A','prior')")
    for i in range(2):
        with closing(Target(root, fault=fault)) as dst:
            result = await run(root, dst, spec)
            assert len(dst.calls) == (0 if i else 2)
            if not i:
                assert dst.calls[0][1] != dst.calls[1][1]
            if fault == "update":
                assert result.state == "COMPLETED" and result.succeeded_count == 2
                assert read(root) == ROWS[::2]
            else:
                assert result.state == "QUARANTINE_REVIEW"
                assert result.succeeded_count == int(fault == "lost")
                assert read(root) == (ROWS if fault == "lost" else ROWS[::2])
    with closing(StateStore(root / "state.db")) as state:
        if fault == "collision":
            assert not state.conn.execute("SELECT 1 FROM key_map").fetchone()
            assert all(e.action == "UNRESOLVED" for e in state.get_applied_wal_reverse("r"))
    before = read(root)
    with closing(Target(root)) as dst:
        assert (await undo(root, dst, spec)).state != "ROLLED_BACK"
    assert before == read(root)


@pytest.mark.parametrize(
    "damage", ["none", "intent", "receipt", "mapping", "stage", "input", "trigger"],
)
async def test_resume_between_mappings(root, monkeypatch, damage):  # noqa: F811
    spec = prepare(root)
    if damage == "input":
        with closing(sqlite3.connect(root / "src.db")) as db, db:
            db.execute("ALTER TABLE West ADD COLUMN t TEXT DEFAULT 'stable'")
    state = StateStore(root / "state.db")
    settle = state.settle_write

    def stop(*args, **kw):
        settle(*args, **kw)
        raise asyncio.CancelledError

    monkeypatch.setattr(state, "settle_write", stop)
    with closing(Target(root)) as dst, pytest.raises(asyncio.CancelledError):
        await run(root, dst, spec, store=state)
    assert read(root) == ROWS[::2]
    if damage in ("intent", "receipt"):
        with closing(sqlite3.connect(root / "state.db")) as db, db:
            db.execute(
                "DELETE FROM write_intents" if damage == "intent" else "DELETE FROM wal_entries"
            )
    elif damage == "mapping":
        spec.entities.pop()
    elif damage == "stage":
        runner.get_run_stage_db_path("r").rename(root / "unavailable.duckdb")
    elif damage == "input":
        import duckdb

        with closing(duckdb.connect(str(runner.get_run_stage_db_path("r")))) as db:
            assert db.execute("SELECT t FROM clean_2").fetchone() == ("stable",)
            db.execute("UPDATE clean_2 SET code='changed'")
    elif damage == "trigger":
        # Some connectors provide a separate side-effect scan after discovery.
        async def new_trigger(self, entities=None):
            if entities is None:
                return []
            return [
                SideEffectDescriptor(
                    kind="trigger", name="NewTrigger", entity="Item", blocking=True,
                    severity="critical",
                ),
            ]

        monkeypatch.setattr(Target, "inspect_side_effects", new_trigger)
    for attempt in range(2):
        with closing(Target(root)) as dst:
            result = await run(root, dst, spec)
            if damage == "none":
                assert result.state == "COMPLETED" and read(root) == ROWS
                assert len(dst.calls) == 1 - attempt
            else:
                assert result.state == "QUARANTINE_REVIEW"
                assert not dst.calls and read(root) == ROWS[::2]


@pytest.mark.parametrize("reverse", [False, True])
async def test_empty_first_and_source_specific_totals(root, reverse):  # noqa: F811
    setup(
        root,
        "CREATE TABLE Empty(id INTEGER PRIMARY KEY,uid TEXT,n INTEGER);"
        "CREATE TABLE East(id INTEGER PRIMARY KEY,uid TEXT,n INTEGER);"
        "CREATE TABLE West(id INTEGER PRIMARY KEY,uid TEXT,n INTEGER);"
        "CREATE TABLE South(id INTEGER PRIMARY KEY,uid TEXT,n INTEGER);"
        "INSERT INTO East VALUES(1,'A',10),(2,'bad',-1);"
        "INSERT INTO West VALUES(1,'B',20); INSERT INTO South VALUES(1,'C',30);",
        "CREATE TABLE Item(id TEXT PRIMARY KEY,n INTEGER); INSERT INTO Item VALUES('Z',45);",
    )
    spec = MappingSpec(
        entities=[mapped(s, "Item", uid="id", n="n") for s in ("Empty", "East", "West", "South")]
    )
    for em in spec.entities:
        em.numeric_reconcile_fields = ["n"]
    spec.by_source("East").business_rules = [
        dict(rule_id="pos", entity="East", rule_text="positive", exclude_where_sql="n < 0"),
    ]
    spec.by_source("West").field_mappings[1].transform_sql = "n + 2"
    if reverse:
        spec.entities.reverse()
    for _ in range(2):
        with closing(Target(root)) as dst:
            result = await run(root, dst, spec)
            assert result.state == "COMPLETED" and result.reconciliation.passed
            assert result.succeeded_count == 3
            assert dst.scans == 1 and not dst.probes
            assert read(root, "SELECT * FROM Item ORDER BY id") == [
                ("A", 10),
                ("B", 22),
                ("C", 30),
                ("Z", 45),
            ]
            reports = {e.source_entity: e for e in result.reconciliation.entities}
            assert reports["Empty"].actual_target_rows == 0
            assert reports["East"].excluded_by_rule_count == 1
            assert reports["West"].target_numeric_sums == {"n": 22}


@pytest.mark.parametrize("ambiguous", [False, True])
async def test_source_parent_namespaces_alternates_and_aliases(root, ambiguous):  # noqa: F811
    west_key = "" if ambiguous else "REFERENCES West(alt)"
    setup(
        root,
        "CREATE TABLE East(id INTEGER PRIMARY KEY,label TEXT,alt TEXT);"
        "CREATE TABLE West(id INTEGER PRIMARY KEY,label TEXT,alt TEXT);"
        "INSERT INTO East VALUES(1,'Alpha','old'), (2,'Alpha','same');"
        "INSERT INTO West VALUES(1,'Beta','same');"
        "CREATE TABLE E(id INTEGER PRIMARY KEY,ref TEXT REFERENCES East(alt));"
        f"CREATE TABLE W(id INTEGER PRIMARY KEY,ref TEXT {west_key});"
        "INSERT INTO E VALUES(1,'same'); INSERT INTO W VALUES(1,'same');",
        "CREATE TABLE P(id INTEGER PRIMARY KEY, label TEXT, alt TEXT);"
        "CREATE TABLE C(id INTEGER PRIMARY KEY, ref INTEGER NOT NULL REFERENCES P(id));",
    )
    spec = MappingSpec(
        entities=[
            mapped("W", "C", ref="ref"),
            mapped("E", "C", ref="ref"),
            mapped("West", "P", label="label"),
            mapped("East", "P", label="label"),
        ]
    )
    spec.by_source("East").fuzzy_match_fields = ["label"]
    spec.by_source("East").included_cluster_ids = ["East:1"]
    for _ in range(2):
        with closing(Target(root)) as dst:
            result = await run(root, dst, spec)
            assert result.state == ("QUARANTINE_REVIEW" if ambiguous else "COMPLETED")
            assert result.blocked_count == int(ambiguous)
            assert read(root, "SELECT label FROM C JOIN P ON P.id=C.ref ORDER BY C.id") == (
                [("Alpha",)] if ambiguous else [("Beta",), ("Alpha",)]
            )
            with closing(StateStore(root / "state.db")) as store:
                keys = store.lookup_target_ids_map("r", "East")
                assert keys["1"] == keys["2"] != store.lookup_target_id("r", "West", "1")
                assert len(store.get_applied_wal_reverse("r")) == 4 - int(ambiguous)


async def test_cached_profile_restores_approved_alias_before_dispatch(root):  # noqa: F811
    spec = prepare(root)
    with closing(sqlite3.connect(root / "src.db")) as db, db:
        db.execute("INSERT INTO East VALUES(2,'east')")
    spec.by_source("East").fuzzy_match_fields = ["code"]
    spec.by_source("East").included_cluster_ids = ["East:1"]
    with (
        closing(StateStore(root / "profile.db")) as state,
        closing(SQLConnector(f"sqlite:///{root / 'src.db'}")) as src,
        closing(Target(root)) as dst,
    ):
        job = runner.MigrationRunner(state)
        for gate in (GateName.SCHEMA_APPROVAL, GateName.HYGIENE_APPROVAL):
            result = await job.run(run_id="r", source=src, target=dst, mapping=spec)
            assert result.paused_gate == gate
            job.approve_gate(run_id="r", gate=gate, approver="reviewer")
        assert result.merge_proposals and not dst.calls
    with closing(Target(root)) as dst:
        result = await run(root, dst, spec)
        assert result.state == "COMPLETED" and result.reconciliation.can_complete
        assert len(dst.calls) == 2 and read(root) == ROWS
    with closing(StateStore(root / "state.db")) as state:
        assert state.get_hygiene_lineage_map("r", "East") == {"1": "1", "2": "1"}
        assert state.lookup_target_ids_map("r", "East") == {"1": "A", "2": "A"}
        assert state.get_run_state("r") == "COMPLETED"
        with state.conn:
            state.conn.execute("DELETE FROM key_map WHERE is_canonical=0")
        assert state.get_run_state("r") == "FAILED"
    with closing(Target(root)) as dst:
        assert (await run(root, dst, spec)).state == "QUARANTINE_REVIEW"
        assert not dst.calls and read(root) == ROWS


def shared_cycle(path):
    setup(
        path,
        "CREATE TABLE East(id INTEGER PRIMARY KEY,uid TEXT,ref INTEGER REFERENCES East(id));"
        "CREATE TABLE West(id INTEGER PRIMARY KEY,uid TEXT,ref INTEGER REFERENCES West(id));"
        "INSERT INTO East VALUES(1,'A',1); INSERT INTO West VALUES(1,'B',1);",
        "CREATE TABLE Item(id TEXT PRIMARY KEY,ref TEXT REFERENCES Item(id));"
        "INSERT INTO Item VALUES('Z',NULL);",
    )
    return MappingSpec(entities=[mapped(s, "Item", uid="id", ref="ref") for s in ("East", "West")])


async def test_shared_pass_two_and_undo(root):  # noqa: F811
    spec = shared_cycle(root)
    for attempt in range(2):
        with closing(Target(root)) as dst:
            result = await run(root, dst, spec)
            assert result.state == "COMPLETED" and result.reconciliation.passed
            assert len(dst.calls) == (4 if not attempt else 0)
            assert read(root, "SELECT * FROM Item ORDER BY id") == [
                ("A", "A"),
                ("B", "B"),
                ("Z", None),
            ]
        with closing(StateStore(root / "state.db")) as store:
            assert [
                e.payload for e in store.list_events("r") if e.event_type == "PASS2_PATCHED"
            ] == [{"entity": "Item", "records_patched": 2, "by_source": {"East": 1, "West": 1}}]
            assert [(e.owner, e.action) for e in store.get_applied_wal_reverse("r")] == [
                ("West", "PATCH_CYCLE_FK"),
                ("East", "PATCH_CYCLE_FK"),
                ("West", "CREATED"),
                ("East", "CREATED"),
            ]
    with closing(Target(root)) as dst:
        assert (await undo(root, dst, spec)).state == "ROLLED_BACK"
    assert read(root, "SELECT * FROM Item") == [("Z", None)]


@pytest.mark.parametrize("omit", [False, True])
async def test_shared_gate_four_repair_and_dependent_replay(root, omit):  # noqa: F811
    setup(
        root,
        "CREATE TABLE East(id INTEGER PRIMARY KEY,budget REAL);"
        "CREATE TABLE West(id INTEGER PRIMARY KEY,budget REAL);"
        "INSERT INTO East VALUES(1,11); INSERT INTO West VALUES(1,-42);"
        "CREATE TABLE E(id INTEGER PRIMARY KEY,ref INTEGER REFERENCES East(id));"
        "CREATE TABLE W(id INTEGER PRIMARY KEY,ref INTEGER REFERENCES West(id));"
        "INSERT INTO E VALUES(1,1); INSERT INTO W VALUES(1,1);",
        "CREATE TABLE P(id INTEGER PRIMARY KEY, budget REAL CHECK(budget>=0));"
        "CREATE TABLE C(id INTEGER PRIMARY KEY, ref INTEGER NOT NULL REFERENCES P(id));",
    )
    spec = MappingSpec(
        entities=[
            mapped("E", "C", ref="ref"),
            mapped("W", "C", ref="ref"),
            mapped("West", "P", budget="budget"),
            mapped("East", "P", budget="budget"),
        ]
    )
    with closing(Target(root, readable=False)) as dst:
        result = await run(root, dst, spec)
        assert result.state == "QUARANTINE_REVIEW"
        assert result.quarantined_count == result.blocked_count == 1
        assert result.succeeded_count == 2
        with closing(StateStore(root / "state.db")) as state:
            engine = runner.MigrationRunner(state)
            opts = dict(run_id="r", target_catalog=await dst.discover_schema(), mapping=spec)
            plan = await engine.propose_self_heal(**opts)
            assert [p.source_entity for p in plan.proposals] == ["West"]
            engine.approve_gate(run_id="r", gate=GateName.QUARANTINE_RESOLUTION, approver="owner")
            if omit:
                with state.conn:
                    state.conn.execute("UPDATE execution_scopes SET inserted=0 WHERE source='East'")
            for attempt in range(2):
                out = await engine.apply_self_heal(**opts, target=dst)
                assert out["repaired_succeeded"] == 1 - attempt
                assert state.get_run_state("r") == ("FAILED" if omit else "COMPLETED")
                report = engine.ledger.current_verification("r")
                assert report["execution_status"] == ("INCOMPLETE" if omit else "COMPLETE")
                assert report["verification_status"] == "UNAVAILABLE"
                assert read(root, "SELECT budget FROM C JOIN P ON C.ref=P.id ORDER BY C.id") == [
                    (11,),
                    (42,),
                ]
            assert any(e.event_type == "RUN_COMPLETED" for e in state.list_events("r")) != omit
        assert (await undo(root, dst, spec)).state == "ROLLED_BACK"
        assert not read(root, "SELECT * FROM P") and not read(root, "SELECT * FROM C")


@pytest.mark.parametrize("lost", [False, True])
@pytest.mark.parametrize("wire", ["yaml", "odata"])
async def test_shared_atomic_graph_correspondence(root, lost, wire):  # noqa: F811
    import httpx

    from gtadx.connectors.odata import ODataConnector
    from gtadx.connectors.yaml_spec import YAMLConnectorSpec, YAMLSpecConnector

    setup(
        root,
        "CREATE TABLE East(id INTEGER PRIMARY KEY,uid TEXT,ref INTEGER REFERENCES East(id));"
        "CREATE TABLE West(id INTEGER PRIMARY KEY,uid TEXT,ref INTEGER REFERENCES West(id));"
        "INSERT INTO East VALUES(1,'A',1); INSERT INTO West VALUES(1,'B',1);",
        "CREATE TABLE Item(id TEXT PRIMARY KEY,ref TEXT NOT NULL REFERENCES Item(id));",
    )
    spec = MappingSpec(entities=[mapped(s, "Item", uid="id", ref="ref") for s in ("East", "West")])
    cfg = YAMLConnectorSpec.from_yaml("""
system_name: test
base_url: https://93.184.216.34
composite_graph: {path: /graphs}
entities:
  Item: {insert: {method: POST, path: /Item}}
""")
    calls = []

    def post(request):
        body = json.loads(request.content)
        if wire == "yaml":
            assert request.url.path == "/graphs"
            operations = body["graphs"][0]["compositeRequest"]
            assert len({o["referenceId"] for o in operations}) == 2
        else:
            assert request.url.path == "/$batch"
            operations = body["requests"]
            assert len({o["id"] for o in operations}) == 2
        calls.append(operations)
        receipts = []
        with closing(sqlite3.connect(root / "dst.db")) as db, db:
            for op in operations:
                key = op["body"]["id"]
                if wire == "yaml":
                    assert op["body"]["ref"] == "@{" + op["referenceId"] + ".id}"
                    receipts.append(
                        dict(referenceId=op["referenceId"], httpStatusCode=201, body={"id": key})
                    )
                else:
                    assert op["body"]["ref"] == "$" + op["id"]
                    receipts.append(dict(id=op["id"], status=201, body={"id": key}))
                db.execute("INSERT INTO Item VALUES (?,?)", (key, key))
        receipts.reverse()
        if lost:
            receipts.pop()
        if wire == "odata":
            return httpx.Response(200, json={"responses": receipts})
        return httpx.Response(
            200,
            json={
                "graphs": [
                    {
                        "graphId": "g0",
                        "isSuccessful": True,
                        "graphResponse": {"compositeResponse": receipts},
                    }
                ]
            },
        )

    for _ in range(2):
        transport = httpx.MockTransport(post)
        adapter = (
            YAMLSpecConnector(cfg, inner_transport=transport)
            if wire == "yaml"
            else (
                ODataConnector(
                    "https://93.184.216.34",
                    batch_format="json",
                    enable_csrf_handshake=False,
                    inner_transport=transport,
                )
            )
        )
        try:
            with closing(Target(root)) as dst:
                if wire == "odata":
                    adapter._catalog = await dst.discover_schema()
                dst.supports_atomic_graph = True
                dst.write_atomic_graph_cluster = adapter.write_atomic_graph_cluster
                result = await run(root, dst, spec)
                assert result.state == ("QUARANTINE_REVIEW" if lost else "COMPLETED")
                assert not dst.calls and len(calls) == 1
                assert read(root, "SELECT * FROM Item ORDER BY id") == [("A", "A"), ("B", "B")]
            with closing(StateStore(root / "state.db")) as state:
                assert state.lookup_target_id("r", "East", "1") == (None if lost else "A")
                assert state.lookup_target_id("r", "West", "1") == (None if lost else "B")
                assert bool(state.rollback_preflight("r")[1]) == lost
        finally:
            await adapter.aclose()


@pytest.mark.parametrize("explicit_id", [True, False])
async def test_file_export_hidden_keys(root, explicit_id):  # noqa: F811
    spec = prepare(root)
    if not explicit_id:
        for em in spec.entities:
            em.field_mappings.pop()
    with closing(Target(root)) as sql:
        catalog = await sql.discover_schema()
    with closing(FileExportConnector(catalog=catalog)) as target:
        for _ in range(2):
            result = await run(root, target, spec)
            assert result.state == "COMPLETED"
            assert [r.actual_target_rows for r in result.reconciliation.entities] == [1, 1]
            table = pa.concat_tables([chunk async for chunk in target.read_batches("Item")])
            assert set(table.column_names) == {"id", "code"}
            assert table.to_pylist() == [
                {"id": "A" if explicit_id else None, "code": "east"},
                {"id": "B" if explicit_id else None, "code": "west"},
            ]
        assert (await undo(root, target, spec)).state == "ROLLED_BACK"
        assert not [chunk async for chunk in target.read_batches("Item")]


async def test_shared_children_with_one_parent_and_ambiguous_deferred_input(root):  # noqa: F811
    setup(
        root,
        "CREATE TABLE Parent(id INTEGER PRIMARY KEY,uid TEXT);"
        "INSERT INTO Parent VALUES(1,'P');"
        "CREATE TABLE East(id INTEGER PRIMARY KEY,uid TEXT,p INTEGER REFERENCES Parent(id),r INT);"
        "CREATE TABLE West(id INTEGER PRIMARY KEY,uid TEXT,p INTEGER REFERENCES Parent(id),r INT);"
        "INSERT INTO East VALUES(1,'A',1,NULL); INSERT INTO West VALUES(1,'B',1,1);",
        "CREATE TABLE P(id TEXT PRIMARY KEY);"
        "CREATE TABLE C(id TEXT PRIMARY KEY,p TEXT NOT NULL REFERENCES P(id),"
        "r TEXT REFERENCES C(id));",
    )
    spec = MappingSpec(
        entities=[
            mapped("West", "C", uid="id", p="p", r="r"),
            mapped("East", "C", uid="id", p="p", r="r"),
            mapped("Parent", "P", uid="id"),
        ]
    )
    with closing(Target(root)) as dst:
        result = await run(root, dst, spec)
        assert result.state == "QUARANTINE_REVIEW" and result.blocked_count == 1
        assert read(root, "SELECT * FROM C") == [("A", "P", None)]
        assert [e for e, _ in dst.calls] == ["P", "C"]
        assert dst.probes == dst.scans == 1
        with closing(StateStore(root / "state.db")) as state:
            engine = runner.MigrationRunner(state)
            opts = dict(run_id="r", target_catalog=await dst.discover_schema(), mapping=spec)
            await engine.propose_self_heal(**opts)
            engine.approve_gate(run_id="r", gate=GateName.QUARANTINE_RESOLUTION, approver="owner")
            await engine.apply_self_heal(**opts, target=dst)
            assert state.get_run_state("r") == "QUARANTINE_REVIEW"
            assert read(root, "SELECT * FROM C") == [("A", "P", None)]
            assert len(dst.calls) == 2


@pytest.mark.parametrize("truncated", [False, True])
async def test_historical_completion_is_projected_and_archived(
    root, monkeypatch, truncated,  # noqa: F811
):
    """Model v3.38's two approvals, one unscoped receipt and a stale success event."""
    from gtadx.connectors.identity import fingerprint
    from gtadx.engine.events import RunEventType

    spec = prepare(root)
    original = MigrationPlan.bind

    def limited(self, mapping):
        phases = original(self, mapping)
        phases[0].mappings.pop()
        return phases

    with monkeypatch.context() as m, closing(Target(root, readable=False)) as target:
        m.setattr(MigrationPlan, "bind", limited)
        assert (await run(root, target, spec)).state == "FAILED"
    with closing(StateStore(root / "state.db")) as state:
        job = runner.MigrationRunner(state)
        ledger = job.ledger
        gate = GateName.EXECUTION_APPROVAL
        old_preview = ledger.get_gate_artifact("r", gate)["payload"]
        old_preview.update(affected_entities=["Item", "Item"], estimated_inserts={"Item": 1})
        ledger.save_gate_artifact(
            run_id="r", gate=gate, artifact_payload=old_preview,
            artifact_hash=compute_artifact_hash(old_preview),
        )
        job.approve_gate(run_id="r", gate=gate, approver="reviewer")
        report = ledger.get_reconciliation_report("r")
        for item in [report, *report["entities"]]:
            item.pop("execution_status")
        ledger.save_reconciliation_report(run_id="r", passed=False, report_payload=report)
        (entry,) = state.get_applied_wal_reverse("r")
        legacy = fingerprint(
            state.destinations("r")["Item"].binding,
            "r",
            entry.seq_no,
            entry.action.value,
            "Item",
            "A",
            "1",
            {},
        )
        with state.conn:
            state.conn.execute("DELETE FROM execution_scopes")
            state.conn.execute(
                "UPDATE wal_entries SET source_entity=NULL,address_binding=?", (legacy,)
            )
            state.conn.execute("UPDATE pipeline_runs SET state='COMPLETED',error_detail_json=NULL")
        state.append_event(
            run_id="r", event_type=RunEventType.PARITY_VERIFIED,
            payload={"state": "COMPLETED", "passed": False, "verification_status": "UNAVAILABLE"},
        )
        # Replay must also be safe after an exit between the two final events.
        projected = state.list_events("r")[-1].payload
        assert projected["execution_status"] == "INCOMPLETE" and projected["state"] == "FAILED"
        state.append_event(run_id="r", event_type=RunEventType.RUN_COMPLETED)
    manager = ControlPlaneManager(state_db_path=root / "state.db")
    with closing(manager.state) as state:
        assert state.get_run_state("r") == state.list_runs()[0]["state"] == "FAILED"
        assert manager.get_run_summary("r")["failure_detail"]["code"] == "EXECUTION_INCOMPLETE"
        assert not any(e.event_type == "RUN_COMPLETED" for e in manager.list_run_events("r"))
        assert manager.runner.ledger.get_reconciliation_report("r") == report
        assert state.conn.execute("SELECT state FROM pipeline_runs").fetchone()[0] == "COMPLETED"
        assert read(root) == ROWS[::2]
        if truncated:
            with state.conn:
                for table in ("write_intents", "record_states", "key_map", "wal_entries"):
                    state.conn.execute(f"DELETE FROM {table}")
                state.conn.execute("DELETE FROM run_events WHERE event_type='BATCH_PROGRESS'")
    if truncated:
        with closing(Target(root, readable=False)) as dst:
            assert (await run(root, dst, spec)).state == "QUARANTINE_REVIEW"
            assert not dst.calls and read(root) == ROWS[::2]
        return
    for attempt in range(2):
        with closing(Target(root, readable=False)) as dst:
            result = await run(root, dst, spec)
            assert result.state == "COMPLETED" and result.succeeded_count == 2
            assert len(dst.calls) == 1 - attempt and read(root) == ROWS
        with closing(StateStore(root / "state.db")) as state:
            saved = state.conn.execute("SELECT state,report_json FROM execution_history").fetchone()
            assert saved[0] == "COMPLETED" and json.loads(saved[1]) == report
            assert (
                state.conn.execute(
                    "SELECT count(*) FROM run_events WHERE event_type='RUN_COMPLETED'"
                ).fetchone()[0]
                == attempt + 2
            )
            assert (
                sum(e.event_type == "RUN_COMPLETED" for e in state.list_events("r")) == attempt + 1
            )
    with closing(Target(root, readable=False)) as dst:
        assert (await undo(root, dst, spec)).state == "ROLLED_BACK"
    assert read(root) == ROWS[-1:]


def crash_during_settlement(path, spec):
    import os

    class Interrupted(StateStore):
        def _publish_write(self, batch, *args, **kwargs):
            super()._publish_write(batch, *args, **kwargs)
            if batch.intent.source_entity == "West":
                os._exit(73)

    asyncio.run(run(path, Target(path), spec, store=Interrupted(path / "state.db")))


async def test_second_settlement_process_interruption(root):  # noqa: F811
    import multiprocessing

    spec = prepare(root)
    process = multiprocessing.get_context("spawn").Process(
        target=crash_during_settlement,
        args=(root, spec),
    )
    process.start()
    process.join(timeout=60)
    assert process.exitcode == 73
    for _ in range(2):
        with closing(Target(root)) as dst:
            assert (await run(root, dst, spec)).state == "QUARANTINE_REVIEW"
            assert not dst.calls
            assert (await undo(root, dst, spec)).state != "ROLLED_BACK"
            assert read(root) == ROWS
        with closing(StateStore(root / "state.db")) as state:
            assert dict(state.conn.execute("SELECT source_entity,status FROM write_intents")) == {
                "East": "SUCCEEDED",
                "West": "DISPATCHING",
            }
            assert state.lookup_target_ids_map("r", "West") == {}
            assert [e.owner for e in state.get_applied_wal_reverse("r")] == ["East"]


@pytest.mark.parametrize("damage", ["intent", "receipt", "publication", "record", "all_for_west"])
async def test_damaged_history_cannot_retry_or_undo(root, damage):  # noqa: F811
    spec = prepare(root)
    with closing(Target(root, readable=False)) as dst:
        assert (await run(root, dst, spec)).state == "COMPLETED"
    manager = ControlPlaneManager(state_db_path=root / "state.db")
    assert manager.get_run_summary("r")["state"] == "COMPLETED"
    with closing(sqlite3.connect(root / "state.db")) as db, db:
        for name, table in (
            ("receipt", "wal_entries"),
            ("publication", "key_map"),
            ("intent", "write_intents"),
            ("record", "record_states"),
        ):
            if damage in (name, "all_for_west"):
                column = "entity" if name == "record" else "source_entity"
                db.execute(f"DELETE FROM {table} WHERE {column}='West'")
    with closing(manager.state) as state:
        summary = manager.get_run_summary("r")
        assert summary["state"] == "FAILED"
        assert summary["reconciliation"]["execution_status"] == "INCOMPLETE"
        assert not any(e.event_type == "RUN_COMPLETED" for e in manager.list_run_events("r"))
        original = manager.runner.ledger.get_reconciliation_report("r")
        assert original["execution_status"] == "COMPLETE"
        assert read(root) == ROWS
    with closing(StateStore(root / "state.db")) as state:
        cert = AuditCertificateGenerator().generate(
            run_id="r", state_store=state, ledger=runner.MigrationRunner(state).ledger,
        )
        assert cert.run_state == "FAILED" and cert.current_report.execution_status == "INCOMPLETE"
    with closing(Target(root, readable=False)) as dst:
        assert (await run(root, dst, spec)).state == "QUARANTINE_REVIEW"
        assert not dst.calls
        assert (await undo(root, dst, spec)).state != "ROLLED_BACK"
        assert read(root) == ROWS


@pytest.mark.parametrize("fault", ["refused", "timeout", "network", "disconnect"])
async def test_independent_sibling_after_dispatch_error(root, fault):  # noqa: F811
    class Interrupted(Target):
        async def write_batch(self, entity, batch, **kwargs):
            if not self.calls:
                self.calls.append((entity, kwargs.get("idempotency_key")))
                if fault == "refused":
                    exc = WriteDispatchError("Batch refused")
                    exc.confirmed_rejected_ids = ("1",)
                    raise exc
                if fault == "network":
                    raise UpstreamNetworkError("No response")
                if fault == "disconnect":
                    raise ConnectionResetError
                raise TimeoutError
            return await super().write_batch(entity, batch, **kwargs)

    spec = prepare(root)
    with closing(Interrupted(root, readable=False)) as dst:
        result = await run(root, dst, spec)
        assert result.state == "QUARANTINE_REVIEW"
        assert result.quarantined_count == result.succeeded_count == 1
        assert result.reconciliation.execution_status == "HELD"
        assert len(dst.calls) == 2 and read(root) == ROWS[1:]
    with closing(Target(root, readable=False)) as dst:
        result = await run(root, dst, spec)
        if fault == "refused":
            assert result.state == "COMPLETED"
            assert len(dst.calls) == 1 and read(root) == ROWS
        else:
            assert result.state == "QUARANTINE_REVIEW"
            assert not dst.calls and read(root) == ROWS[1:]
            assert (await undo(root, dst, spec)).state != "ROLLED_BACK"


async def test_shared_session_expiry_still_pauses_dispatch(root):  # noqa: F811
    class Expired(Target):
        async def write_batch(self, entity, batch, **kwargs):
            self.calls.append(entity)
            exc = CredentialExpiredError()
            exc.confirmed_rejected_ids = ("1",)
            raise exc

    spec = prepare(root)
    with closing(Expired(root)) as dst, pytest.raises(CredentialExpiredError):
        await run(root, dst, spec)
    assert dst.calls == ["Item"] and read(root) == ROWS[-1:]
    with closing(StateStore(root / "state.db")) as state:
        assert state.get_run_state("r") == "FAILED"
        assert any(e.event_type == "CREDENTIAL_EXPIRED" for e in state.list_events("r"))
    with closing(Target(root)) as dst:
        assert (await run(root, dst, spec)).state == "COMPLETED"
        assert len(dst.calls) == 2 and read(root) == ROWS


@pytest.mark.parametrize("observed", [0, 1, 2, None])
async def test_key_probe_without_stream_never_attributes_partial_union(root, observed):  # noqa: F811
    class KeysOnly(Target):
        read_batches = None

        async def verify_records_exist(self, entity, target_ids):
            self.probes += 1
            assert entity == "Item" and set(target_ids) == {"A", "B"}
            return observed

    spec = prepare(root)
    with closing(KeysOnly(root)) as dst:
        result = await run(root, dst, spec)
        assert dst.probes == 1 and read(root) == ROWS
        report = result.reconciliation
        assert report.execution_status == "COMPLETE"
        assert report.verification_status == (
            "UNAVAILABLE" if observed is None else "VERIFIED" if observed == 2 else "FAILED"
        )
        assert result.state == ("COMPLETED" if observed in (None, 2) else "FAILED")
        expected = {0: 0, 2: 1}.get(observed)
        assert [e.actual_target_rows for e in report.entities] == [expected, expected]


async def test_competing_creation_across_reopen(root, monkeypatch):  # noqa: F811
    spec = prepare(root)
    state = StateStore(root / "state.db")
    settle = state.settle_write

    def interrupt(*args, **kwargs):
        settle(*args, **kwargs)
        raise asyncio.CancelledError

    monkeypatch.setattr(state, "settle_write", interrupt)
    with closing(Target(root)) as dst, pytest.raises(asyncio.CancelledError):
        await run(root, dst, spec, store=state)
    with closing(Target(root, fault="collision")) as dst:
        result = await run(root, dst, spec)
        assert result.state == "QUARANTINE_REVIEW" and not result.succeeded_count
        assert len(dst.calls) == 1 and read(root) == ROWS[::2]
    with closing(StateStore(root / "state.db")) as state:
        assert not state.conn.execute("SELECT 1 FROM key_map").fetchone()
        assert state.count_record_statuses("r") == {"QUARANTINED": 2}
        assert {e.owner for e in state.get_applied_wal_reverse("r")} == {"East", "West"}
    with closing(Target(root)) as dst:
        assert (await undo(root, dst, spec)).state != "ROLLED_BACK"
        assert read(root) == ROWS[::2]


@pytest.mark.parametrize("missing", ["phase", "patch", "row"])
async def test_shared_deferred_work_requires_coverage(root, monkeypatch, missing):  # noqa: F811
    spec = shared_cycle(root)
    bind = MigrationPlan.bind
    patch = runner.execute_patches

    def omit_phase(self, mapping):
        phases = bind(self, mapping)
        if missing == "phase":
            return [phase for phase in phases if phase.mode != "patch"]
        if missing == "patch":
            phases[-1].mappings.pop()
        return phases

    async def omit_row(**kwargs):
        if missing == "row" and kwargs["src"] == "West":
            return 0
        return await patch(**kwargs)

    with monkeypatch.context() as m, closing(Target(root, readable=False)) as dst:
        m.setattr(MigrationPlan, "bind", omit_phase)
        m.setattr(runner, "execute_patches", omit_row)
        result = await run(root, dst, spec)
        assert result.state == "FAILED" and result.succeeded_count == 2
        assert result.reconciliation.execution_status == "INCOMPLETE"
        assert result.reconciliation.verification_status == "UNAVAILABLE"
        assert read(root, "SELECT ref FROM Item WHERE id='B'") == [(None,)]
    with closing(Target(root, readable=False)) as dst:
        assert (await run(root, dst, spec)).state == "COMPLETED"
        assert len(dst.calls) == (2 if missing == "phase" else 1)
    assert read(root, "SELECT * FROM Item ORDER BY id") == [("A", "A"), ("B", "B"), ("Z", None)]


async def test_restart_requires_fresh_mapping_visits(root, monkeypatch):  # noqa: F811
    spec = prepare(root)
    with closing(Target(root, readable=False)) as dst:
        assert (await run(root, dst, spec)).state == "COMPLETED"
        assert len(dst.calls) == 2
    bind = MigrationPlan.bind

    def omit(self, mapping):
        phases = bind(self, mapping)
        phases[0].mappings.pop()
        return phases

    with monkeypatch.context() as m, closing(Target(root, readable=False)) as dst:
        m.setattr(MigrationPlan, "bind", omit)
        result = await run(root, dst, spec)
        assert result.state == "FAILED" and not dst.calls
        assert result.reconciliation.execution_status == "INCOMPLETE"
        assert read(root) == ROWS
        with closing(StateStore(root / "state.db")) as store:
            assert store.list_events("r")[-1].event_type == "RUN_FAILED"
            assert all(e.event_type != "RUN_COMPLETED" for e in store.list_events("r"))
            assert store.get_run_failure_detail("r")["code"] == "EXECUTION_INCOMPLETE"
    with closing(Target(root, readable=False)) as dst:
        assert (await run(root, dst, spec)).state == "COMPLETED"
        assert not dst.calls


@pytest.mark.parametrize("duplicate", [True, False])
async def test_graphql_reopened_shared_destination_pages(root, duplicate):  # noqa: F811
    from contextlib import aclosing

    import httpx

    from gtadx.connectors.graphql import GraphQLConnector

    spec = prepare(root)
    for em in spec.entities:
        em.field_mappings.pop()
    creates = []
    pages = []
    keys = ["Z", "A" if duplicate else "B", "A"]

    def handle(request):
        body = json.loads(request.content)
        query = body["query"]
        if "__schema" in query:
            return httpx.Response(403, json={"errors": [{"message": "Use the local schema"}]})
        with closing(sqlite3.connect(root / "dst.db")) as db, db:
            if "createItem" in query:
                assert query.count("createItem") == 1
                (code,) = [label for label in ("east", "west") if f'"{label}"' in query]
                creates.append(code)
                key = {"east": "A", "west": "B"}[code]
                db.execute("INSERT INTO Item VALUES (?,?)", (key, code))
                data = {"m0": {"item": {"id": key}, "userErrors": []}}
            else:
                assert "items(" in query
                idx = int(body["variables"]["after"] or 0)
                key = keys[idx]
                pages.append(key)
                db.row_factory = sqlite3.Row
                row = db.execute("SELECT * FROM Item WHERE id=?", (key,)).fetchone()
                data = {
                    "items": {
                        "nodes": [dict(row)],
                        "pageInfo": {
                            "hasNextPage": idx + 1 < len(keys),
                            "endCursor": str(idx + 1),
                        },
                    }
                }
            return httpx.Response(200, json={"data": data})

    for _ in range(2):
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
            inner_transport=httpx.MockTransport(handle),
        )
        async with aclosing(target):
            result = await run(root, target, spec)
            assert result.state == ("FAILED" if duplicate else "COMPLETED")
            assert result.succeeded_count == 2 and read(root) == ROWS
            assert result.reconciliation.execution_status == "COMPLETE"
            assert result.reconciliation.verification_status == (
                "FAILED" if duplicate else "VERIFIED"
            )
            assert all(
                r.repeated_destination_ids == duplicate for r in result.reconciliation.entities
            )
    assert creates == ["east", "west"]
    assert pages == keys * 2
