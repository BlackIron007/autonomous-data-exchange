"""A currency discrepancy must survive loss of access with or without a unitless fee."""

import sqlite3
from contextlib import closing

import pytest
from test_financial import mapping
from test_numeric_history import Observer, audit, terminal
from test_shared_execution import Target, read
from test_standard_relationships import root, run, setup  # noqa: F401

from gtadx.api.manager import ControlPlaneManager
from gtadx.auth.vault import MemoryVault
from gtadx.connectors.sql import SQLConnector
from gtadx.engine.state import StateStore
from gtadx.schema.ir import FieldMapping, FinancialControl


@pytest.mark.parametrize("unitless", [True, False], ids=["mixed", "currency_only"])
@pytest.mark.parametrize("fixed", [False, True], ids=["column", "fixed"])
@pytest.mark.parametrize("loss", ["table", "column", "catalog"])
async def test_currency_recheck(root, unitless, fixed, loss):  # noqa: F811
    setup(
        root,
        "CREATE TABLE East(id INTEGER PRIMARY KEY, uid TEXT, amt TEXT, cc TEXT, fee TEXT);"
        "INSERT INTO East VALUES(1,'A','10.00','USD','0.01');",
        "CREATE TABLE Item(id TEXT PRIMARY KEY, amount TEXT, currency TEXT, fee TEXT);"
        "INSERT INTO Item VALUES('Z','8.35','JPY','0.00');",
    )
    spec = mapping()
    em = spec.entities[0]
    em.field_mappings.append(FieldMapping(source_field="fee", target_field="fee"))
    if unitless:
        em.numeric_reconcile_fields = ["fee"]
    if fixed:
        em.financial_controls = [
            FinancialControl(amount_field="amount", fixed_currency="USD", precision=30, scale=2)
        ]
    with closing(Target(root)) as dst:
        assert (await run(root, dst, spec)).reconciliation.passed

    class Source(SQLConnector):
        touches = 0

        async def discover_schema(self):
            self.touches += 1
            return await super().discover_schema()

        async def read_batches(self, *args, **kwargs):
            self.touches += 1
            async for batch in super().read_batches(*args, **kwargs):
                yield batch

    class Limited(Observer):
        def can_read_destination(self, entity):
            return loss != "table"

        async def discover_schema(self):
            cat = await super().discover_schema()
            if loss == "catalog":
                cat.entities["Item"].get_field("amount").readable = False
            return cat

        async def read_batches(self, *args, **kwargs):
            async for batch in super().read_batches(*args, **kwargs):
                yield batch.drop(["amount"]) if loss == "column" else batch

    def set_amount(value):
        with closing(sqlite3.connect(root / "dst.db")) as db, db:
            db.execute("UPDATE Item SET amount=? WHERE id='A'", (value,))

    with closing(StateStore(root / "state.db")) as state:
        baseline = audit(state.conn)
    with closing(Source(f"sqlite:///{root / 'src.db'}")) as src:
        set_amount("10.02")
        with closing(Observer(root)) as dst:
            first = await run(root, dst, spec, source=src)
            assert first.state == "FAILED" and dst.mutations == 0
            origin = first.reconciliation.report_revision
            assert first.reconciliation.entities[0].financial_checks[0].mismatch_count == 1
        for _ in range(2):
            with closing(Limited(root)) as dst:
                partial = await run(root, dst, spec, source=src)
                assert dst.mutations == 0
            assert read(root, "SELECT id,amount FROM Item ORDER BY id") == [
                ("A", "10.02"),
                ("Z", "8.35"),
            ]
            report = partial.reconciliation
            assert report and partial.state == "FAILED", (
                partial.state,
                report and report.verification_status,
                src.touches,
            )
            assert report.execution_status == "COMPLETE"
            assert report.verification_status == "FAILED" and not report.passed
            entity = report.entities[0]
            control = entity.financial_checks[0]
            assert control.verification_status == "FAILED"
            assert all(b.observed_sum is None for b in control.buckets)
            assert any(
                i.kind == "financial" and i.field == "amount" and i.retained_from == origin
                for i in entity.check_issues
            )
            with closing(
                ControlPlaneManager(
                    state_db_path=root / "state.db",
                    vault=MemoryVault(),
                )
            ) as manager:
                current = manager.get_run_summary("r")["reconciliation"]
                cert, html = manager.generate_certificate("r")
                assert current == report.model_dump(mode="json")
                assert cert.reconciliation.model_dump(mode="json") == current
                assert origin in html and "100% Match" not in html
                assert audit(manager.state.conn) == baseline
                parity, end = terminal(manager.state)
                assert end.event_type == "RUN_FAILED"
                assert parity.payload["report_revision"] == report.report_revision
        set_amount("10.00")
        with closing(Observer(root)) as dst:
            recovered = await run(root, dst, spec, source=src)
            assert recovered.reconciliation.passed and dst.mutations == 0
        with closing(Limited(root)) as dst:
            gap = await run(root, dst, spec, source=src)
            assert gap.reconciliation.verification_status == "UNAVAILABLE"
            assert not gap.reconciliation.passed and dst.mutations == 0
        assert src.touches == 0
