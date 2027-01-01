"""A lost observation on one destination must not erase another's new mismatch.

Run from tests/unit alongside test_numeric_history.py. Uses only temporary SQLite data.
"""

import sqlite3
from contextlib import closing

import pytest
from test_financial import pdf_text
from test_numeric_history import NoSource, Observer
from test_shared_execution import Target
from test_standard_relationships import root, run, setup  # noqa: F401

from gtadx.api.manager import ControlPlaneManager
from gtadx.auth.vault import MemoryVault
from gtadx.schema.ir import MappingSpec


def amounts(path):
    with closing(sqlite3.connect(path / "dst.db")) as db:
        return db.execute(
            "SELECT amount FROM Invoice UNION ALL SELECT amount FROM Payment"
        ).fetchall()


@pytest.mark.parametrize("phase", ["report", "next_recheck"])
@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize("loss", ["none", "table", "field"])
async def test_new_failure_survives_partial_read(root, reverse, loss, phase):  # noqa: F811
    pairs = [("East", "Invoice"), ("West", "Payment")]
    if reverse:
        pairs.reverse()
    setup(
        root,
        "".join(
            f"CREATE TABLE {src}(id INTEGER PRIMARY KEY,uid TEXT,amt TEXT);"
            f"INSERT INTO {src} VALUES(1,'A','10.00');"
            for src, _ in pairs
        ),
        "".join(f"CREATE TABLE {dst}(id TEXT PRIMARY KEY,amount TEXT);" for _, dst in pairs),
    )
    spec = MappingSpec.model_validate(
        {
            "entities": [
                {
                    "source_entity": src,
                    "target_entity": dst,
                    "field_mappings": [
                        {"source_field": "uid", "target_field": "id"},
                        {"source_field": "amt", "target_field": "amount"},
                    ],
                    "numeric_reconcile_fields": ["amount"],
                }
                for src, dst in pairs
            ]
        }
    )
    with closing(Target(root)) as dst:
        assert (await run(root, dst, spec)).reconciliation.passed
    source = NoSource()
    with closing(sqlite3.connect(root / "dst.db")) as db, db:
        db.execute("UPDATE Invoice SET amount='10.01'")
    with closing(Observer(root)) as dst:
        prior = (await run(root, dst, spec, source=source)).reconciliation
        assert {e.source_entity: e.verification_status for e in prior.entities} == {
            "East": "FAILED",
            "West": "VERIFIED",
        }
        assert dst.mutations == 0

    seen = []

    class Partial(Observer):
        def can_read_destination(self, entity):
            return loss != "table" or entity != "Invoice"

        async def discover_schema(self):
            catalog = await super().discover_schema()
            if loss == "field":
                catalog.entities["Invoice"].get_field("amount").readable = False
            return catalog

        async def read_batches(self, entity, **kwargs):
            async for batch in super().read_batches(entity, **kwargs):
                if entity == "Payment":
                    seen.extend(batch.column("amount").to_pylist())
                yield batch

    with closing(sqlite3.connect(root / "dst.db")) as db, db:
        db.execute("UPDATE Payment SET amount='10.02'")
    with closing(Partial(root)) as dst:
        latest = (await run(root, dst, spec, source=source)).reconciliation
        assert dst.mutations == source.calls == 0
    assert seen == ["10.02"]
    assert amounts(root) == [("10.01",), ("10.02",)]
    if phase == "report":
        with closing(
            ControlPlaneManager(
                state_db_path=root / "state.db",
                vault=MemoryVault(),
            )
        ) as manager:
            current = manager.get_run_summary("r")["reconciliation"]
            cert, html = manager.generate_certificate("r")
            pdf = pdf_text(manager.cert_gen.render_pdf(cert))
            reports = [
                latest.model_dump(mode="json"),
                current,
                cert.reconciliation.model_dump(mode="json"),
            ]
            rows = [{e["source_entity"]: e for e in rep["entities"]} for rep in reports]
            for report in reports:
                assert report["verification_status"] == "FAILED"
            observed = [
                (
                    r["East"]["verification_status"],
                    r["West"]["verification_status"],
                    r["West"]["target_numeric_sums"].get("amount"),
                )
                for r in rows
            ]
            assert observed == [("FAILED", "FAILED", "10.02")] * 3, (
                observed,
                "10.02" in html,
                "10.02" in pdf,
            )
            assert latest.report_revision != prior.report_revision
            assert all(rep["report_revision"] == latest.report_revision for rep in reports)
            assert "10.02" in html and "10.02" in pdf
            events = [
                event
                for event in manager.state.list_events("r")
                if event.event_type in ("PARITY_VERIFIED", "RUN_FAILED", "RUN_COMPLETED")
            ]
            assert [e.event_type for e in events] == ["PARITY_VERIFIED", "RUN_FAILED"]
            assert all(e.payload["report_revision"] == latest.report_revision for e in events)
        return

    # Resolve Invoice while Payment cannot be read. Its known failure must survive.
    class MissingPayment(Observer):
        def can_read_destination(self, entity):
            return entity != "Payment"

    with closing(sqlite3.connect(root / "dst.db")) as db, db:
        db.execute("UPDATE Invoice SET amount='10.00'")
    with closing(MissingPayment(root)) as dst:
        again = await run(root, dst, spec, source=source)
        assert again.state == "FAILED", (again.state, again.reconciliation.verification_status)
        assert again.reconciliation.verification_status == "FAILED"
        assert dst.mutations == source.calls == 0
