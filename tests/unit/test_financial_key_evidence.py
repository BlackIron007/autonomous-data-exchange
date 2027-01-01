"""Financial contradictions require an unambiguous pair in the final scan."""

from contextlib import closing

import pyarrow as pa
import pytest
from test_financial import mapping, prepare, snapshot
from test_financial_recheck import ReadOnly, initial, unresolved
from test_numeric_history import NoSource
from test_partial_verification import change, verify
from test_shared_execution import Target
from test_standard_relationships import root, run  # noqa: F401

from gtadx.engine.state import StateStore
from gtadx.schema.ir import FinancialControl


def disputed(entity, *failed):
    issues = {i.field: i for i in entity.check_issues if i.kind == "financial"}
    assert any(i.kind == "coverage" and i.observation == "FAILED" for i in entity.check_issues)
    assert not entity.passed and entity.verification_status == "FAILED"
    for check in entity.financial_checks:
        issue = issues[check.amount_field]
        if check.amount_field in failed:
            assert issue.observation == "FAILED" and issue.retained_from is None
        else:
            assert issue.observation == "UNAVAILABLE"
        assert check.observed_count is check.mismatch_count is None
        assert all(b.observed_count is b.observed_sum is None for b in check.buckets)
    assert not entity.target_numeric_sums


@pytest.mark.parametrize("size", [1, 2, 4])
@pytest.mark.parametrize("wrong_first", [True, False])
async def test_late_duplicate_retracts_only_its_own_observation(root, size, wrong_first):  # noqa: F811
    prepare(root, [(key, "10.00", "USD") for key in "AB"])
    spec = mapping()
    repeated, other = "B", "A"

    class Conflict:
        async def read_batches(self, *args, **kwargs):
            async for batch in super().read_batches(*args, **kwargs):
                ids = batch["id"].to_pylist()
                pair = batch.slice(ids.index(repeated), 1)
                copy = pair.set_column(
                    pair.schema.get_field_index("amount"), "amount", pa.array(["9.99"]),
                )
                first, last = (copy, pair) if wrong_first else (pair, copy)
                rows = pa.concat_tables([
                    first, batch.slice(ids.index(other), 1), batch.slice(ids.index("Z"), 1), last,
                ])
                for start in range(0, len(rows), size):
                    yield rows.slice(start, size)

    class Transfer(Conflict, Target):
        pass

    class Recheck(Conflict, ReadOnly):
        pass

    with closing(Transfer(root)) as dst:
        result = await run(root, dst, spec)
        assert result.state == "FAILED" and len(dst.calls) == 1
        entity, = result.reconciliation.entities
        disputed(entity)
        assert "Amount differs." not in entity.financial_checks[0].reasons
    gap = await verify(root, spec, observer=ReadOnly, fields=["amount"])
    assert gap.verification_status == "UNAVAILABLE"

    change(root, "UPDATE Item SET amount='10.02' WHERE id='A'")
    first = await verify(root, spec, observer=Recheck)
    disputed(first.entities[0], "amount")
    assert "Amount differs." in first.entities[0].financial_checks[0].reasons
    repeated, other = other, repeated
    next_scan = await verify(root, spec, observer=Recheck)
    disputed(next_scan.entities[0])
    unresolved(next_scan.entities[0], first.report_revision)
    assert "Amount differs." not in next_scan.entities[0].financial_checks[0].reasons
    assert snapshot(root) == {"A": ("10.02", "USD"), "B": ("10.00", "USD")}
    change(root, "UPDATE Item SET amount='10.00' WHERE id='A'")
    assert (await verify(root, spec, observer=ReadOnly)).passed
    gap = await verify(root, spec, observer=ReadOnly, fields=["amount"])
    assert gap.verification_status == "UNAVAILABLE"


class Repeated(ReadOnly):
    keys = "A"

    async def read_batches(self, *args, **kwargs):
        async for batch in super().read_batches(*args, **kwargs):
            yield batch
            for key in self.keys:
                yield batch.slice(batch["id"].to_pylist().index(key), 1)


async def test_independent_fields_and_offsetting_changes(root):  # noqa: F811
    prepare(root, [(key, "-10.00", "USD") for key in "ABC"])
    change(root, "ALTER TABLE Item ADD fee TEXT; ALTER TABLE Item ADD quantity TEXT")
    spec = mapping()
    em = spec.entities[0]
    for field in ("fee", "quantity"):
        em.field_mappings.append(em.field_mappings[1].model_copy(update={"target_field": field}))
    em.financial_controls.append(FinancialControl(
        amount_field="fee", fixed_currency="USD", precision=20, scale=3,
    ))
    em.numeric_reconcile_fields = ["quantity"]
    await initial(root, spec)
    change(root, "UPDATE Item SET currency='EUR' WHERE id='B'")
    first = await verify(root, spec, observer=Repeated)
    disputed(first.entities[0], "amount")
    amount, fee = first.entities[0].financial_checks
    assert "Currency differs or is invalid." in amount.reasons
    assert "Amount differs." not in amount.reasons
    assert [(b.currency, b.expected_sum) for b in amount.buckets] == [("USD", "-30.00")]
    assert fee.fixed_currency == "USD" and fee.buckets[0].expected_sum == "-30.000"
    change(root, "UPDATE Item SET currency='USD',fee='-9.999' WHERE id='B';"
                 "UPDATE Item SET fee='-10.001' WHERE id='C'")
    second = await verify(root, spec, observer=Repeated)
    disputed(second.entities[0], "fee")
    unresolved(second.entities[0], first.report_revision)
    third = await verify(root, spec, observer=ReadOnly, fields=["fee"])
    unresolved(third.entities[0], second.report_revision, "fee")
    assert third.entities[0].financial_checks[0].verification_status == "VERIFIED"
    full = await verify(root, spec, observer=ReadOnly)
    fee = full.entities[0].financial_checks[1]
    assert fee.mismatch_count == 2 and fee.verification_status == "FAILED"
    assert fee.buckets[0].expected_sum == fee.buckets[0].observed_sum == "-30.000"


@pytest.mark.parametrize("timeout", [False, True])
async def test_two_repeats_in_a_shared_scan(root, timeout):  # noqa: F811
    names = ("East", "West")
    prepare(root, {
        "East": [(key, "10.00", "USD") for key in "ABC"],
        "West": [("D", "10.00", "USD")],
    }, names=names)
    spec = mapping(names)
    await initial(root, spec)
    change(root, "UPDATE Item SET amount='10.01' WHERE id='C'")

    class Pages(Repeated):
        keys = "AB"

        async def read_batches(self, *args, **kwargs):
            async for batch in super().read_batches(*args, **kwargs):
                yield batch
            if timeout:
                raise TimeoutError

    first = await verify(root, spec, observer=Pages, shared=True)
    east, west = first.entities
    disputed(east, "amount")
    assert west.verification_status == ("UNAVAILABLE" if timeout else "VERIFIED")
    assert not west.repeated_destination_ids
    assert west.financial_checks[0].buckets[0].observed_sum == (None if timeout else "10.00")
    gap = await verify(root, spec, observer=ReadOnly, shared=True, fields=["amount"])
    unresolved(gap.entities[0], first.report_revision)
    assert gap.entities[1].verification_status == "UNAVAILABLE"


@pytest.mark.parametrize("empty", [False, True])
async def test_probe_and_scan_disagree(root, empty):  # noqa: F811
    prepare(root, [(key, "10.00", "USD") for key in "AB"])
    spec = mapping()
    await initial(root, spec)
    change(root, "UPDATE Item SET amount='10.02' WHERE id='B'")

    class Pages(ReadOnly):
        async def verify_records_exist(self, *args, **kwargs):
            assert await super().verify_records_exist(*args, **kwargs) == 2
            return 2 if empty else 1

        async def read_batches(self, *args, **kwargs):
            async for batch in super().read_batches(*args, **kwargs):
                if not empty:
                    yield batch

    report = await verify(root, spec, observer=Pages)
    entity, = report.entities
    assert entity.actual_target_rows == (0 if empty else 2)
    disputed(entity, *([] if empty else ["amount"]))
    gap = await verify(root, spec, observer=ReadOnly, fields=["amount"])
    if empty:
        assert gap.verification_status == "UNAVAILABLE"
    else:
        unresolved(gap.entities[0], report.report_revision)


@pytest.mark.parametrize("archived", [False, True])
@pytest.mark.parametrize("confirmed", [False, True])
async def test_legacy_coverage_failure(root, confirmed, archived):  # noqa: F811
    prepare(root, [(key, "10.00", "USD") for key in "AB"])
    spec = mapping()
    await initial(root, spec)
    old_gap = await verify(root, spec, observer=ReadOnly, fields=["amount"])
    old_gap.entities[0].check_issues.clear()
    old_gap.report_revision = "gap"
    # Keep an old-style coverage failure with no per-control issues or measurements.
    ambiguous = await verify(root, spec, observer=Repeated)
    ambiguous.entities[0].check_issues.clear()
    ambiguous.entities[0].notes = ["Amount differs."]
    ambiguous.report_revision = "ambiguous"
    if confirmed:
        change(root, "UPDATE Item SET amount='10.02' WHERE id='A'")
        trusted = await verify(root, spec, observer=ReadOnly)
    with closing(StateStore(root / "state.db")) as state:
        ambiguous.save(state.ledger)
        if archived:
            old_gap.save(state.ledger)
    with closing(ReadOnly(root, fields=["amount"])) as dst:
        source = NoSource()
        gap = (await run(root, dst, spec, source=source)).reconciliation
        assert dst.mutations == source.calls == 0
    if confirmed:
        unresolved(gap.entities[0], trusted.report_revision)
    else:
        assert gap.verification_status == "UNAVAILABLE"
        assert not any(i.retained_from for i in gap.entities[0].check_issues)
