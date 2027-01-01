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
from test_numeric_history import NoSource
from test_partial_verification import change
from test_shared_execution import read
from test_standard_relationships import root, run  # noqa: F401

from gtadx.connectors.identity import (
    DestinationCoverage,
    DuplicateObservationError,
    track_probe_repeats,
)
from gtadx.connectors.yaml_spec import YAMLConnectorSpec, YAMLSpecConnector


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


@pytest.mark.parametrize(("wrong", "failure"), [
    ("A", None), ("B", None), ("C", None), (None, "denied"),
    ("A", "interrupted"), ("C", "interrupted"),
])
async def test_paginated_probe_and_scan(root, wrong, failure):  # noqa: F811
    prepare(root, [(key, "10.00", "USD") for key in "ABC"])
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
    writes = []
    requests = []

    def respond(req):
        assert req.url.path == "/Item"
        if req.method == "POST":
            assert not recheck
            row = json.loads(req.content)
            writes.append(row["id"])
            with closing(sqlite3.connect(root / "dst.db")) as db, db:
                db.execute("INSERT INTO Item VALUES(?,?,?)", tuple(row[f] for f in fields))
            return httpx.Response(201, json=row)
        assert req.method == "GET"
        query = req.url.params["q"]
        probe = query.startswith("SELECT id FROM Item WHERE id IN (")
        if not probe:
            assert query == "SELECT id, amount, currency FROM Item"
        page = req.url.params.get("cursor")
        requests.append((probe, page))
        stored = read(root, "SELECT * FROM Item ORDER BY id DESC")
        rows = [dict(zip(fields, row, strict=True)) for row in stored]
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
        target = YAMLSpecConnector(cfg, inner_transport=httpx.MockTransport(respond))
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
