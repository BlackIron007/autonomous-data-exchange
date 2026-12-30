"""Check physical destination effects independently of receipts and ledger state."""

import base64
import json
import re
import sqlite3
import zlib

import httpx
import pytest

from gtadx.api.manager import ControlPlaneManager
from gtadx.connectors.sql import SQLConnector
from gtadx.connectors.yaml_spec import YAMLConnectorSpec, YAMLSpecConnector
from gtadx.engine.certificate import AuditCertificateGenerator
from gtadx.engine.runner import MigrationRunner
from gtadx.engine.state import StateStore
from gtadx.hitl.gates import RunState
from gtadx.schema.ir import EntityMapping, FieldMapping, MappingSpec

MAPPING = MappingSpec(entities=[EntityMapping(
    source_entity="Item", target_entity="Item",
    field_mappings=[FieldMapping(source_field="code", target_field="code")],
)])


class Service:
    def __init__(self, path, mode, read, key, persist=True):
        self.path = path
        self.mode = mode
        self.key = key
        self.persist = persist
        self.calls = []
        entity = {
            "fields": [
                {"name": "id", "field_type": "int64", "is_primary_key": True, "writable": False},
                {"name": "code", "field_type": "string"},
            ],
            "insert": {"method": "POST", "path": "/Item"},
            "delete": {"method": "DELETE", "path": "/Item/{id}"},
            "patch": {"method": "PATCH", "path": "/Item/{id}"},
        }
        if read:
            entity["read"] = {"path": "/Item"}
        if mode != "single":
            entity["batch_delete"] = {"path": "/bulk"}
        self.spec = YAMLConnectorSpec.model_validate({
            "system_name": "dst", "base_url": "https://93.184.216.34", "entities": {"Item": entity},
        })

    def connector(self):
        return YAMLSpecConnector(self.spec, inner_transport=httpx.MockTransport(self.respond))

    def execute(self, sql, args=()):
        db = sqlite3.connect(self.path / "dest.db", isolation_level=None)
        try:
            return db.execute(sql, args).fetchall()
        finally:
            db.close()

    def rows(self):
        return self.execute("SELECT * FROM Item ORDER BY id")

    def respond(self, request):
        self.calls.append((request.method, request.url.raw_path.decode()))
        if request.method == "POST":
            if self.persist:
                code = json.loads(request.content)["code"]
                self.execute("INSERT INTO Item(code) VALUES (?)", (code,))
            if isinstance(self.key, bytes):
                return httpx.Response(201, content=self.key)
            return httpx.Response(201, json={"id": self.key})
        if request.method == "GET":
            return httpx.Response(200, json=[dict(id=i, code=c) for i, c in self.rows()])
        assert request.method == "DELETE"
        if request.url.path == "/bulk":
            if self.mode == "fallback":
                return httpx.Response(405)
            ids = request.url.params["ids"].split(",")
            for key in ids:
                self.execute("DELETE FROM Item WHERE id=?", (int(key),))
            return httpx.Response(200, json=[dict(id=k, success=True) for k in ids])
        self.execute("DELETE FROM Item WHERE id=?", (int(request.url.path.split("/")[-1]),))
        return httpx.Response(204)

    async def migrate(self):
        self.execute("CREATE TABLE Item(id INTEGER PRIMARY KEY, code TEXT)")
        self.execute("INSERT INTO Item VALUES (7,'old')")
        src = self.path / "src.db"
        with sqlite3.connect(src) as db:
            db.execute("CREATE TABLE Item(id TEXT PRIMARY KEY, code TEXT)")
            db.execute("INSERT INTO Item VALUES ('s','fresh')")
        db.close()
        source = SQLConnector(f"sqlite:///{src}")
        return await self.run(source)

    async def run(self, source=None):
        store = StateStore(self.path / "ledger.db")
        target = self.connector()
        runner = MigrationRunner(store)
        try:
            if source:
                return await runner.run(
                    run_id="r", source=source, target=target, mapping=MAPPING, auto_approve=True,
                )
            return await runner.rollback(run_id="r", target=target, mapping=MAPPING)
        finally:
            store.close()
            await target.aclose()
            if source:
                source.close()


@pytest.mark.parametrize("mode", ["single", "batch", "fallback"])
@pytest.mark.parametrize("read", [True, False])
@pytest.mark.parametrize("key", ["007", "8"])
async def test_integer_receipt(tmp_path, monkeypatch, mode, read, key):
    monkeypatch.setenv("GTADX_TEMP_DIR", str(tmp_path / "stage"))
    service = Service(tmp_path, mode, read, key)
    result = await service.migrate()
    before = service.rows()
    assert before == [(7, "old"), (8, "fresh")]
    if key == "8":
        assert result.reconciliation.passed == read
        assert result.reconciliation.entities[0].actual_target_rows == (1 if read else None)
    undo = await service.run()
    calls = service.calls.copy()
    retry = await service.run()
    store = StateStore(tmp_path / "ledger.db")
    assert retry.state == store.get_run_state("r")
    verified = list(store.verified_compensations("r"))
    pending = store.get_applied_wal_reverse("r")
    store.close()
    print(mode, read, key, result.state, result.reconciliation.passed, service.calls,
          service.rows(), undo.state, retry.state)
    assert service.calls == calls
    mutations = [path for method, path in calls if method in ("DELETE", "PATCH")]
    if key == "007":
        assert service.rows() == before and not mutations
        assert not verified and undo.state != RunState.ROLLED_BACK
        assert len(pending) == 1 and pending[0].action.value == "UNRESOLVED"
        assert result.state == RunState.QUARANTINE_REVIEW and not result.reconciliation.passed
    else:
        assert service.rows() == [(7, "old")] and len(verified) == 1 and not pending
        assert undo.state == retry.state == RunState.ROLLED_BACK
        assert mutations == {
            "single": ["/Item/8"], "batch": ["/bulk?ids=8"],
            "fallback": ["/bulk?ids=8", "/Item/8"],
        }[mode]


async def test_write_only_acknowledgement(tmp_path, monkeypatch):
    monkeypatch.setenv("GTADX_TEMP_DIR", str(tmp_path / "stage"))
    service = Service(tmp_path, "single", False, 8, persist=False)
    result = await service.migrate()
    report = result.reconciliation
    item = report.entities[0]
    print(result.state, item.expected_target_rows, item.actual_target_rows, report.passed,
          service.calls, service.rows())
    assert service.calls == [("POST", "/Item")] and service.rows() == [(7, "old")]
    assert item.expected_target_rows == 1 and item.actual_target_rows is None
    assert not report.passed and not item.passed
    assert result.state == RunState.COMPLETED and result.succeeded_count == 1
    assert report.verification_status == item.verification_status == "UNAVAILABLE"
    manager = ControlPlaneManager(state_db_path=tmp_path / "ledger.db")
    try:
        summary = manager.get_run_summary("r")
        assert summary["reconciliation"] == report.model_dump(mode="json")
        event = next(e for e in manager.state.list_events("r") if e.event_type == "PARITY_VERIFIED")
        assert not event.payload["passed"] and event.payload["verification_status"] == "UNAVAILABLE"
        generator = AuditCertificateGenerator()
        cert = generator.generate(
            run_id="r", state_store=manager.state, ledger=manager.runner.ledger,
        )
        html = generator.render_html(cert)
        assert "Verification Unavailable" in html and "Writes Acknowledged" in html
        assert "100%" not in re.sub("<style>.*?</style>", "", html, flags=re.S)
        pdf = generator.render_pdf(cert)
        pages = b"".join(
            zlib.decompress(base64.a85decode(data, adobe=True))
            for data in re.findall(rb"stream\r?\n(.*?~>)", pdf, re.S)
        )
        assert b"Verification Unavailable" in pages and b"100%" not in pages
    finally:
        manager.state.close()


@pytest.mark.parametrize("raw", [b'{"id":-0}', b'{"id":7.0}', b'{"id":true}', b'{"id":7,"id":8}'])
async def test_invalid_wire_receipt(tmp_path, monkeypatch, raw):
    monkeypatch.setenv("GTADX_TEMP_DIR", str(tmp_path / "stage"))
    service = Service(tmp_path, "fallback", False, raw)
    assert (await service.migrate()).state == RunState.QUARANTINE_REVIEW
    assert (await service.run()).state != RunState.ROLLED_BACK
    assert service.calls == [("POST", "/Item")]
    assert service.rows() == [(7, "old"), (8, "fresh")]


async def test_direct_adapter_guards(tmp_path):
    service = Service(tmp_path, "fallback", False, 8)
    target = service.connector()
    try:
        assert await target.verify_records_exist("Item", ["8"]) is None
        with pytest.raises(ValueError):
            await target.compensate("Item", action="delete", target_id="007")
        with pytest.raises(ValueError):
            await target.compensate_batch("Item", action="delete", target_ids=["8", "007"])
        with pytest.raises(ValueError):
            await target.compensate(
                "Item", action="patch_null", target_id="007", patch_fields={"parent": None},
            )
        assert not service.calls
    finally:
        await target.aclose()


async def test_readable_missing_record_does_not_revoke_valid_creation(tmp_path, monkeypatch):
    monkeypatch.setenv("GTADX_TEMP_DIR", str(tmp_path / "stage"))
    service = Service(tmp_path, "single", True, 8, persist=False)
    result = await service.migrate()
    assert result.state == RunState.FAILED
    assert result.reconciliation.entities[0].actual_target_rows == 0
    assert result.reconciliation.verification_status == "FAILED"
    assert service.rows() == [(7, "old")]
    assert (await service.run()).state == RunState.ROLLED_BACK
    assert service.calls == [("POST", "/Item"), ("GET", "/Item"), ("DELETE", "/Item/8")]
    assert service.rows() == [(7, "old")]


async def test_key_type_drift_requires_original_contract(tmp_path, monkeypatch):
    monkeypatch.setenv("GTADX_TEMP_DIR", str(tmp_path / "stage"))
    service = Service(tmp_path, "fallback", True, 8)
    await service.migrate()
    original = service.spec
    service.spec = original.model_copy(deep=True)
    service.spec.entities["Item"].fields[0].field_type = "string"
    assert (await service.run()).state != RunState.ROLLED_BACK
    assert service.rows() == [(7, "old"), (8, "fresh")]
    assert service.calls == [("POST", "/Item"), ("GET", "/Item")]
    service.spec = original
    assert (await service.run()).state == RunState.ROLLED_BACK
    assert service.rows() == [(7, "old")]
