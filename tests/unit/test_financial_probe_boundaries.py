"""Only independent, undisputed field observations can contradict a settlement."""

import asyncio
import json
import sqlite3
from contextlib import aclosing, closing

import httpx
import pytest
from test_financial import mapping, prepare
from test_financial_key_evidence import disputed
from test_financial_recheck import ReadOnly, initial, unresolved
from test_numeric_history import NoSource, terminal
from test_partial_verification import change
from test_shared_execution import read
from test_standard_relationships import root, run  # noqa: F401

from gtadx.connectors.identity import (
    DestinationCoverage,
    DuplicateObservationError,
    track_probe_repeats,
)
from gtadx.connectors.yaml_spec import YAMLConnectorSpec, YAMLSpecConnector
from gtadx.engine.state import StateStore
from gtadx.schema.ir import FinancialControl


def test_probe_dispute_is_private_and_scoped():
    scope = DestinationCoverage(["private-key", "other"])
    with track_probe_repeats() as repeats:
        for key in ["private-key", "other", "unrelated", "private-key", "unrelated"]:
            scope.observe(key)
        with pytest.raises(DuplicateObservationError) as raised:
            scope.count()
    scope.observe("other")
    error = raised.value
    assert error.distinct == 2 and repeats == {"private-key"}
    assert "private-key" not in repr((error, error.args, vars(error)))


async def test_concurrent_probes_keep_separate_disputes():
    async def observe(key):
        scope = DestinationCoverage(["A", "B"])
        with track_probe_repeats() as repeats:
            scope.observe(key)
            await asyncio.sleep(0)
            scope.observe(key)
        return repeats

    assert await asyncio.gather(observe("A"), observe("B")) == [{"A"}, {"B"}]


def paginated_item(path, writes, requests, respond_page, *, recheck):
    fields = ["id", "amount", "currency"]
    cfg = YAMLConnectorSpec.model_validate(dict(
        system_name="Item", base_url="https://93.184.216.34",
        entities={"Item": dict(
            fields=[dict(name=f, field_type="string", is_primary_key=f == "id") for f in fields],
            insert=dict(method="POST", path="/Item"),
            read=dict(
                path="/Item", query_param="q", query_template="SELECT {fields} FROM {entity}",
                items_jmespath="rows", next_cursor_jmespath="next",
            ),
        )},
    ))

    def respond(req):
        assert req.url.path == "/Item"
        if req.method == "POST":
            assert not recheck
            row = json.loads(req.content)
            writes.append(row["id"])
            with closing(sqlite3.connect(path / "dst.db")) as db, db:
                db.execute("INSERT INTO Item VALUES(?,?,?)", tuple(row[f] for f in fields))
            return httpx.Response(201, json=row)
        assert req.method == "GET"
        query = req.url.params["q"]
        probe = query.startswith("SELECT id FROM Item WHERE id IN (")
        if not probe:
            assert query == "SELECT id, amount, currency FROM Item"
        page = req.url.params.get("cursor")
        requests.append((probe, page))
        stored = read(path, "SELECT * FROM Item ORDER BY id DESC")
        rows = [dict(zip(fields, row, strict=True)) for row in stored]
        return respond_page(probe, page, rows)

    return YAMLSpecConnector(cfg, inner_transport=httpx.MockTransport(respond))


@pytest.mark.parametrize(("wrong", "failure"), [
    ("A", None), ("B", None), ("C", None), (None, "denied"),
    ("A", "interrupted"), ("C", "interrupted"),
])
async def test_paginated_probe_and_scan(root, wrong, failure):  # noqa: F811
    prepare(root, [(key, "10.00", "USD") for key in "ABC"])
    writes = []
    requests = []

    def respond_page(probe, page, rows):
        if recheck:
            return httpx.Response(200, json={"rows": [{"id": row["id"]} for row in rows]})
        if probe:
            if page == "stop":
                raise TimeoutError
            if page:
                return httpx.Response(200, json={
                    "rows": [{"id": "A"}], "next": "stop" if failure == "interrupted" else None,
                })
            # Even unsolicited amounts in the key response cannot establish drift.
            return httpx.Response(200, json={
                "rows": [{"id": r["id"], "amount": "0.00"} for r in rows], "next": "late",
            })
        if failure == "denied":
            return httpx.Response(403)
        if page:
            return httpx.Response(200, json={"rows": [r for r in rows if r["id"] == "B"]})
        for row in rows:
            if row["id"] == wrong:
                row["amount"] = "10.02"
        return httpx.Response(200, json={"rows": rows[::-1], "next": "late"})

    source = NoSource()
    for recheck in (False, True):
        requests.clear()
        target = paginated_item(root, writes, requests, respond_page, recheck=recheck)
        async with aclosing(target) as dst:
            result = await run(root, dst, mapping(), source=source if recheck else None)
        report = result.reconciliation
        assert report.execution_status == "COMPLETE"
        entity, = report.entities
        assert sorted(writes) == list("ABC") and not source.calls
        if not recheck:
            probe_pages = [None, "late"] + (["stop"] if failure == "interrupted" else [])
            scan_pages = [None] if failure == "denied" else [None, "late"]
            assert requests == [(True, p) for p in probe_pages] + [(False, p) for p in scan_pages]
            assert entity.repeated_destination_ids and entity.actual_target_rows == 3
            disputed(entity, *(["amount"] if wrong == "C" else []))
            assert entity.financial_checks[0].buckets[0].expected_sum == "30.00"
            origin = report.report_revision
        else:
            assert requests == [(True, None), (False, None)]
            if wrong == "C":
                unresolved(entity, origin)
            else:
                assert report.verification_status == "UNAVAILABLE"


@pytest.mark.parametrize("fixed", [False, True], ids=["mapped", "fixed"])
async def test_independent_disputes_across_reopens(root, fixed):  # noqa: F811
    prepare(root, [(key, "10.00", "USD") for key in "ABC"])
    spec = mapping()
    if fixed:
        spec.entities[0].financial_controls = [
            FinancialControl(amount_field="amount", fixed_currency="USD", precision=30, scale=2)
        ]
    writes = []
    source = NoSource()

    async def visit(mode, verdict):
        def page(probe, cursor, rows):
            if mode == "disputed":
                if cursor:
                    key = "A" if probe else "B"
                    rows = [r for r in rows if r["id"] == key]
                # Neither apparent error may establish a financial failure.
                for row in rows:
                    if row["id"] in ("A", "B"):
                        row["amount"] = "9.98"
            if probe or mode == "hidden":
                rows = [{"id": r["id"]} for r in rows]
            more = mode == "disputed" and not cursor
            return httpx.Response(200, json={"rows": rows, "next": "late" if more else None})

        requests = []
        recheck = bool(writes)
        target = paginated_item(root, writes, requests, page, recheck=recheck)
        async with aclosing(target):
            result = await run(root, target, spec, source=source if recheck else None)
        pages = [None, "late"] if mode == "disputed" else [None]
        assert requests == [(probe, p) for probe in (True, False) for p in pages]
        assert sorted(writes) == list("ABC") and source.calls == 0
        report = result.reconciliation
        assert report.execution_status == "COMPLETE" and report.verification_status == verdict
        assert report.passed == (verdict == "VERIFIED")
        with closing(StateStore(root / "state.db")) as store:
            parity, end = terminal(store)
            assert end.event_type == ("RUN_FAILED" if verdict == "FAILED" else "RUN_COMPLETED")
            assert end.payload["report_revision"] == parity.payload["report_revision"] == (
                report.report_revision
            )
        entity, = report.entities
        assert entity.actual_target_rows == 3
        assert entity.repeated_destination_ids == (mode == "disputed")
        return report

    coverage_only = await visit("disputed", "FAILED")
    disputed(coverage_only.entities[0])
    await visit("hidden", "UNAVAILABLE")
    change(root, "UPDATE Item SET amount='10.02' WHERE id='C'")
    changed = await visit("disputed", "FAILED")
    disputed(changed.entities[0], "amount")
    for _ in range(2):
        gap = await visit("hidden", "FAILED")
        unresolved(gap.entities[0], changed.report_revision)
        assert read(root, "SELECT * FROM Item ORDER BY id") == [
            ("A", "10.00", "USD"), ("B", "10.00", "USD"),
            ("C", "10.02", "USD"), ("Z", "9.99", "XYZ"),
        ]
    fresh = await visit("full", "FAILED")
    assert fresh.entities[0].financial_checks[0].mismatch_count == 1
    change(root, "UPDATE Item SET amount='10.00', currency='EUR' WHERE id='C'")
    await visit("full", "VERIFIED" if fixed else "FAILED")
    change(root, "UPDATE Item SET currency='USD' WHERE id='C'")
    await visit("full", "VERIFIED")


@pytest.mark.parametrize("shared", [False, True])
async def test_unattributed_probe_cannot_authorize_a_pair(root, shared):  # noqa: F811
    names = ("East", "West") if shared else ("East",)
    rows = {name: [(name, "10.00", "USD")] for name in names}
    prepare(root, rows, names=names)
    spec = mapping(names)
    await initial(root, spec)
    change(root, "UPDATE Item SET amount='10.02' WHERE id='East'")

    class Unknown(ReadOnly):
        async def verify_records_exist(self, entity, target_ids):
            self.probes += 1
            raise DuplicateObservationError(len(target_ids))

        async def read_batches(self, *args, **kwargs):
            async for batch in super().read_batches(*args, **kwargs):
                yield batch
            raise TimeoutError

    source = NoSource()
    with closing(Unknown(root)) as dst:
        report = (await run(root, dst, spec, source=source)).reconciliation
        assert dst.probes == 1 and dst.scans == int(shared)
        assert dst.mutations == source.calls == 0
    for entity in report.entities:
        disputed(entity)
        assert entity.repeated_destination_ids
        assert entity.actual_target_rows == (None if shared else 1)
