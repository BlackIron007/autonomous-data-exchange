"""Bulk stream boundaries, independently observed keys and historical evidence."""

import csv
import json
import multiprocessing
import os
import re
import sqlite3
from contextlib import aclosing, closing

import httpx
import pyarrow as pa
import pytest
import test_readback_review
from test_readback_review import root  # noqa: F401
from test_response_correlation import connector
from test_yaml_undo_key import MAPPING, Service

from gtadx.api.manager import ControlPlaneManager
from gtadx.connectors.identity import DestinationIdentity
from gtadx.connectors.yaml_spec import _parse_bulk_result_stream
from gtadx.engine.certificate import AuditCertificateGenerator
from gtadx.engine.reconcile import ParityReconciler
from gtadx.engine.state import RecordStatus, StateStore, WriteIntent
from gtadx.hitl.ledger import HITLLedger
from gtadx.schema.ir import (
    EntityMapping,
    EntitySchema,
    FieldSchema,
    ForeignKeyEdge,
    MappingSpec,
    SchemaCatalog,
)


@pytest.mark.parametrize("data", [
    b"code,code,id\nx,y,z", b"id,error,error\nx,y,z", b"id,,code\nx,y,z",
    b"code,id\nx", b"code,id\nx,y\nz", b"code,id\nx,y\n\n", b"code,id\nx,\xff",
    b'code,id\nx,"broken', b'code,id\nx,a"b', b'code,id\nx,"a"x', b"id,id\n",
])
def test_structurally_invalid_csv(data):
    with pytest.raises((ValueError, csv.Error)):
        _parse_bulk_result_stream(httpx.Response(200, content=data), "csv")


@pytest.mark.parametrize("newline", ["\r\n", "\n"])
def test_lossless_fields(newline):
    data = f'code,id,empty{newline}"one,""two""{newline}three",  A  ,{newline}'
    assert _parse_bulk_result_stream(httpx.Response(200, text=data), "csv") == [
        {"code": f'one,"two"{newline}three', "id": "  A  ", "empty": ""}
    ]
    for empty in ("", newline, f"code,id{newline}"):
        assert _parse_bulk_result_stream(httpx.Response(200, text=empty), "csv") == []


@pytest.mark.parametrize("status", ["Failed", "JobComplete"])
@pytest.mark.parametrize("bad", [
    b"label,error,error\n", b"label,error\nx", b"label,error\nx,\xff", b"unrelated\n",
    b"label,error\nx,invalid\n",
])
async def test_failed_stream_cannot_authorize_success(status, bad):
    mutations = []

    def respond(request):
        if request.method != "GET":
            mutations.append(request.method)
            return httpx.Response(201, json={"id": "job"})
        if request.url.path.endswith("/failure"):
            return httpx.Response(200, content=bad)
        if request.url.path.endswith("/success"):
            return httpx.Response(200, text="label,destination,made\nx,1,true\n")
        return httpx.Response(200, json={"state": status})

    async with aclosing(connector("job", respond)) as target:
        batch = pa.table({"__source_id": ["1"], "label": ["x"]})
        result, = await target.write_batch("parents", batch, mode="insert")
        assert result.status == "UNCERTAIN" and result.target_id is None
        assert mutations == ["POST", "PUT", "PATCH"]


def _interrupt_settlement(path, results):
    class InterruptedStore(StateStore):
        def _publish_write(self, *args, **kwargs):
            super()._publish_write(*args, **kwargs)
            os._exit(72)

    store = InterruptedStore(path)
    store.settle_write(
        WriteIntent("r", "parents", "parents", "migration", ("1", "2")),
        results, payloads={"1": {}, "2": {}}, aliases={},
    )


async def test_mixed_chunks_and_interrupted_settlement(tmp_path, monkeypatch):
    monkeypatch.setattr("gtadx.connectors.yaml_spec._BULK_JOB_MAX_ROWS", 1)
    path = tmp_path / "ledger.db"
    intent = WriteIntent("r", "parents", "parents", "migration", ("1", "2"))
    with closing(StateStore(path)) as state:
        state.begin_write(intent)
    with closing(sqlite3.connect(tmp_path / "dest.db", isolation_level=None)) as db:
        db.execute("CREATE TABLE dest(id TEXT PRIMARY KEY)")
        db.execute("INSERT INTO dest VALUES ('A')")
        jobs = []

        def respond(request):
            if request.method == "POST":
                jobs.append(str(len(jobs) + 1))
                return httpx.Response(201, json={"id": jobs[-1]})
            if request.method == "PUT":
                return httpx.Response(201)
            if request.method == "PATCH":
                db.execute("INSERT INTO dest VALUES (?)", ("B" if len(jobs) == 1 else "A ",))
                return httpx.Response(200)
            if request.url.path.endswith("/failure"):
                return httpx.Response(200, text="label,error\n")
            if request.url.path.endswith("/success"):
                value = b"x,B,true" if len(jobs) == 1 else b"y,A\xff,true"
                return httpx.Response(200, content=b"label,destination,made\n" + value)
            return httpx.Response(200, json={"state": "JobComplete"})

        async with aclosing(connector("job", respond)) as target:
            batch = pa.table({"__source_id": ["1", "2"], "label": ["x", "y"]})
            results = await target.write_batch("parents", batch, mode="insert")
        assert [r.status for r in results] == ["SUCCEEDED", "UNCERTAIN"]
        assert jobs == ["1", "2"]
        proc = multiprocessing.get_context("spawn").Process(
            target=_interrupt_settlement, args=(path, results),
        )
        proc.start()
        proc.join(30)
        assert proc.exitcode == 72
        with closing(StateStore(path)) as state:
            assert state.dispatching_count("r") == 2
            assert not state.get_applied_wal_reverse("r")
            assert state.rollback_preflight("r")[1]
            with pytest.raises(RuntimeError, match="prevents dispatch"):
                state.begin_write(intent)
        assert db.execute("SELECT * FROM dest ORDER BY id").fetchall() == [
            ("A",), ("A ",), ("B",),
        ]


@pytest.mark.parametrize("pages", [
    [["A", "A", "A "]], [["A "], ["A"], ["A"]], [["A", "A"]], [["A ", "other"], ["A"]],
])
@pytest.mark.parametrize("shared", [True, False])
@pytest.mark.parametrize("probe", [True, False])
async def test_numeric_and_relationship_scope(tmp_path, monkeypatch, pages, shared, probe):
    monkeypatch.setenv("GTADX_TEMP_DIR", str(tmp_path / "stage"))
    schema = EntitySchema(
        name="Item", primary_key="id",
        fields=[FieldSchema(name="id", field_type="string", is_primary_key=True)],
        foreign_keys=[ForeignKeyEdge(
            source_entity="Item", target_entity="Item", source_field="ref", target_field="id",
        )],
    )
    catalog = SchemaCatalog(system_name="test", protocol="fixture", entities={"Item": schema})
    sources = {"one": ["A"], "two": ["A "]} if shared else {"one": ["A", "A "]}
    mapping = MappingSpec(entities=[
        EntityMapping(source_entity=s, target_entity="Item", field_mappings=[],
                      numeric_reconcile_fields=["amount"]) for s in sources
    ])

    class Pages:
        async def read_batches(self, entity, *, batch_size):
            seen = set()
            for page in pages:
                rows = []
                for key in page:
                    rows.append({"id": key, "amount": 10 if key not in seen else 99,
                                 "ref": "A " if key not in seen else "missing"})
                    seen.add(key)
                yield pa.Table.from_pylist(rows)

    class ProbedPages(Pages):
        async def verify_records_exist(self, entity, target_ids):
            return len(target_ids)

    with closing(StateStore(tmp_path / "log.db")) as store:
        for source, keys in sources.items():
            for key in keys:
                store.set_record_state(run_id="r", entity=source, source_id=key,
                                       target_id=key, status=RecordStatus.SUCCEEDED)
        store.set_record_state(run_id="r", entity="one", source_id="alias",
                               target_id="A", status=RecordStatus.SUCCEEDED)
        ledger = HITLLedger(store.conn)
        report = await ParityReconciler().reconcile(
            run_id="r", mapping=mapping, target_catalog=catalog,
            target_connector=ProbedPages() if probe else Pages(),
            expected_source_tables={}, raw_source_counts={
                s: len(keys) + int(s == "one") for s, keys in sources.items()
            }, merged_duplicate_counts={"one": 1}, quarantined_or_blocked_counts={},
            expected_numeric_sums={s: {"amount": 10 * len(keys)} for s, keys in sources.items()},
            ledger=ledger, state_store=store,
        )
        assert ledger.current_verification("r") == report.model_dump(mode="json")
        observed = [key for page in pages for key in page if key != "other"]
        assert sum(e.actual_target_rows for e in report.entities) == len(set(observed))
        if len(observed) > len(set(observed)):
            assert not report.passed and report.verification_status == "FAILED"
            assert all(e.repeated_destination_ids for e in report.entities)
            assert all(
                not e.target_numeric_sums and not e.orphaned_fk_count for e in report.entities
            )
        else:
            assert report.passed
            old = report.model_dump(mode="json", exclude={"coverage_version"})
            ledger.save_reconciliation_report(run_id="r", passed=True, report_payload=old)
            assert ledger.current_verification("r")["verification_status"] == "UNAVAILABLE"
            assert ledger.get_reconciliation_report("r") == old


@pytest.mark.parametrize("undone", [False, True])
async def test_unversioned_yaml_authority(tmp_path, monkeypatch, undone):
    monkeypatch.setenv("GTADX_TEMP_DIR", str(tmp_path / "stage"))
    service = Service(tmp_path, "single", True, 8)
    assert (await service.migrate()).reconciliation.passed
    if undone:
        assert (await service.run()).state == "ROLLED_BACK"
    path = tmp_path / "ledger.db"
    with closing(StateStore(path)) as state, state.conn:
        contract = json.loads(state.conn.execute(
            "SELECT contract FROM destination_identities"
        ).fetchone()[0])
        del contract["strict_receipts"]
        state.conn.execute("UPDATE destination_identities SET contract=?", (json.dumps(contract),))
    service.calls.clear()
    before = service.rows()
    for _ in range(2):
        manager = ControlPlaneManager(state_db_path=path)
        with closing(manager.state):
            assert manager.get_run_summary("r")["rollback_error"]
            assert (await manager.rollback_run("r")).error_message
            async with aclosing(service.connector()) as target:
                assert (await manager.runner.rollback(
                    run_id="r", target=target, mapping=MAPPING,
                )).state != "ROLLED_BACK"
            cert = AuditCertificateGenerator().generate(
                run_id="r", state_store=manager.state, ledger=manager.runner.ledger,
            )
            assert cert.wal_compensated_total == 0 and cert.reconciliation is None
            assert not manager.state.verified_parent_keys("r", "Item", "Item")
    assert service.rows() == before and service.calls == []


async def test_reopened_graphql_report(root):  # noqa: F811
    await test_readback_review.test_destination_readback(root, ("A", "A"))
    manager = ControlPlaneManager(state_db_path=root / "state.db")
    with closing(manager.state):
        summary = manager.get_run_summary("r")
        report = summary["reconciliation"]
        assert summary["state"] == report["verification_status"] == "FAILED"
        assert report["entities"][0]["actual_target_rows"] == 1
        assert report["entities"][0]["repeated_destination_ids"]
        event = next(e for e in manager.state.list_events("r") if e.event_type == "PARITY_VERIFIED")
        assert not event.payload["passed"] and event.payload["verification_status"] == "FAILED"
        generator = AuditCertificateGenerator()
        cert = generator.generate(
            run_id="r", state_store=manager.state, ledger=manager.runner.ledger,
        )
        html = re.sub("<style>.*?</style>", "", generator.render_html(cert), flags=re.S)
        assert "Review Required" in html and "100%" not in html
        assert generator.render_pdf(cert).startswith(b"%PDF")


@pytest.mark.parametrize("protocol,verified", [("graphql", False), ("sql", True)])
def test_prior_coverage_contract(tmp_path, protocol, verified):
    with closing(StateStore(tmp_path / "log.db")) as store:
        ledger = HITLLedger(store.conn)
        contract = DestinationIdentity(
            protocol=protocol, entity="Item", keys=(("id", "string", None),), resource="test",
        )
        store.pin_destinations("r", {"Item": contract})
        old = {
            "passed": True, "verification_status": "VERIFIED", "entities": [{
                "target_entity": "Item", "actual_target_rows": 2,
                "passed": True, "verification_status": "VERIFIED",
            }],
        }
        ledger.save_reconciliation_report(run_id="r", passed=True, report_payload=old)
        assert ledger.current_verification("r")["passed"] == verified
        assert ledger.get_reconciliation_report("r") == old
