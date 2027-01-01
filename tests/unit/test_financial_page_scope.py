"""A disputed page must not hide a different, uniquely observed financial pair."""

from contextlib import closing

import pytest
from test_financial import mapping, prepare
from test_financial_recheck import ReadOnly, initial, unresolved
from test_partial_verification import change, verify
from test_shared_execution import read
from test_standard_relationships import root  # noqa: F401

from gtadx.api.manager import ControlPlaneManager
from gtadx.auth.vault import MemoryVault
from gtadx.schema.ir import FinancialControl


@pytest.mark.parametrize("fixed", [False, True], ids=["mapped", "fixed"])
@pytest.mark.parametrize("reverse", [False, True], ids=["a_first", "b_first"])
@pytest.mark.parametrize(
    "mode",
    ["normal", "repeat", "conflict", "short", "deleted", "unkeyed", "timeout", "only_conflict"],
)
async def test_independent_pair(root, mode, reverse, fixed):  # noqa: F811
    prepare(root, [("A", "10.00", "USD"), ("B", "10.00", "USD")])
    spec = mapping()
    if fixed:
        spec.entities[0].financial_controls = [
            FinancialControl(amount_field="amount", fixed_currency="USD", precision=30, scale=2)
        ]
    await initial(root, spec)
    wrong_b = mode != "only_conflict"
    if wrong_b:
        change(root, "UPDATE Item SET amount='10.02' WHERE id='B'")
    if mode == "deleted":
        change(root, "DELETE FROM Item WHERE id='A'")
    observed_b = []
    counts = []

    class Pages(ReadOnly):
        async def verify_records_exist(self, *args, **kwargs):
            result = await super().verify_records_exist(*args, **kwargs)
            counts.append(result)
            return result

        async def read_batches(self, *args, **kwargs):
            async for batch in super().read_batches(*args, **kwargs):
                for key in ["B", "A"] if reverse else ["A", "B"]:
                    if key == "A" and mode in {"short", "deleted"}:
                        continue
                    row = batch.slice(batch["id"].to_pylist().index(key), 1)
                    if key == "A":
                        if mode == "repeat":
                            yield row
                        if mode in {"conflict", "only_conflict"}:
                            yield row.set_column(
                                row.schema.get_field_index("amount"),
                                "amount",
                                batch["amount"].slice(batch["id"].to_pylist().index("Z"), 1),
                            )
                        if mode == "unkeyed":
                            yield row.drop(["id"])
                            continue
                    else:
                        observed_b.append(row["amount"][0].as_py())
                    yield row
            if mode == "timeout":
                raise TimeoutError()

    first = await verify(root, spec, observer=Pages)
    assert counts == [1 if mode == "deleted" else 2]
    assert observed_b == ["10.02" if wrong_b else "10.00"]
    assert first.verification_status == "FAILED"
    entity = first.entities[0]
    issues = {(i.kind, i.observation) for i in entity.check_issues}
    if mode in {"repeat", "conflict", "only_conflict", "short", "deleted"}:
        assert ("coverage", "FAILED") in issues
    if mode != "normal":
        assert all(b.observed_sum is None for b in entity.financial_checks[0].buckets)
    if mode == "deleted":
        change(root, "INSERT INTO Item VALUES('A','10.00','USD')")
    gaps = []
    for _ in range(2):
        gap = await verify(root, spec, fields=["amount"], observer=ReadOnly)
        gaps.append(gap)
        with closing(
            ControlPlaneManager(state_db_path=root / "state.db", vault=MemoryVault())
        ) as manager:
            summary = manager.get_run_summary("r")["reconciliation"]
            cert, html = manager.generate_certificate("r")
            assert (
                cert.reconciliation.model_dump(mode="json")
                == summary
                == gap.model_dump(mode="json")
            )
            assert "100% Match" not in html
    assert read(root, "SELECT id, amount FROM Item ORDER BY id") == [
        ("A", "10.00"),
        ("B", "10.02" if wrong_b else "10.00"),
        ("Z", "9.99"),
    ]
    fresh = await verify(root, spec, observer=ReadOnly)
    assert fresh.verification_status == ("FAILED" if wrong_b else "VERIFIED")
    change(root, "UPDATE Item SET amount='10.00' WHERE id='B'")
    assert (await verify(root, spec, observer=ReadOnly)).passed
    for gap in gaps:
        if wrong_b:
            assert gap.verification_status == "FAILED", (mode, issues, gap.verification_status)
            unresolved(gap.entities[0], first.report_revision)
        else:
            assert gap.verification_status == "UNAVAILABLE"
            assert not any(i.retained_from for i in gap.entities[0].check_issues)
    assert (("financial", "FAILED") in issues) == wrong_b
