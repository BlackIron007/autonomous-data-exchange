"""Measure initial migration and reopen in one fresh process.

Set PYTHONPATH to the selected revision's src. Pass --exact on revisions
supporting financial controls. Run --trace separately from timing.
"""

import argparse
import asyncio
import json
import os
import sqlite3
import tempfile
import time
import tracemalloc
from contextlib import closing
from pathlib import Path

from benchmark_shared_execution import Counted, Ledger

from gtadx.engine import runner
from gtadx.schema.ir import MappingSpec


class Destination(Counted):
    def __init__(self, uri):
        super().__init__(uri)
        self.sizes = []

    async def write_batch(self, entity, batch, **kwargs):
        self.sizes.append(batch.num_rows)
        return await super().write_batch(entity, batch, **kwargs)


def fixture(root, n, exact):
    mappings = []
    with (
        closing(sqlite3.connect(root / "src.db")) as src,
        src,
        closing(sqlite3.connect(root / "dst.db")) as dst,
        dst,
    ):
        dst.executescript(
            "CREATE TABLE Item(id TEXT PRIMARY KEY,amount TEXT,currency TEXT);"
            "INSERT INTO Item VALUES('Z','9.99','XYZ');"
        )
        for name in ("East", "West"):
            src.execute(f"CREATE TABLE {name}(id INTEGER PRIMARY KEY,uid TEXT,amt TEXT,cc TEXT)")
            src.executemany(
                f"INSERT INTO {name} VALUES (?,?,?,?)",
                ((i, name[0] + str(i), "1.25", "EUR" if i % 2 else "USD") for i in range(n)),
            )
            mapping = dict(
                source_entity=name,
                target_entity="Item",
                field_mappings=[
                    dict(source_field=k, target_field=v)
                    for k, v in (("uid", "id"), ("amt", "amount"), ("cc", "currency"))
                ],
            )
            if exact:
                mapping["financial_controls"] = [
                    dict(amount_field="amount", currency_field="currency", precision=30, scale=2)
                ]
            else:
                mapping["numeric_reconcile_fields"] = ["amount"]
            mappings.append(mapping)
    spec = MappingSpec.model_validate(dict(entities=mappings))
    if exact:
        assert all(em.financial_controls for em in spec.entities)
    return spec


async def measure(root, n, exact, trace):
    os.environ["GTADX_TEMP_DIR"] = str(root / "stage")
    spec = fixture(root, n, exact)
    for restart in (False, True):
        with (
            closing(Ledger(root / "run.db")) as state,
            closing(Counted(f"sqlite:///{root / 'src.db'}")) as source,
            closing(Destination(f"sqlite:///{root / 'dst.db'}")) as target,
        ):
            if trace:
                tracemalloc.start()
            start = time.perf_counter()
            result = await runner.MigrationRunner(state).run(
                run_id="r",
                source=source,
                target=target,
                mapping=spec,
                auto_approve=True,
            )
            elapsed = time.perf_counter() - start
            peak = tracemalloc.get_traced_memory()[1] if trace else None
            if trace:
                tracemalloc.stop()
            assert result.state == "COMPLETED" and result.reconciliation.passed
            assert target.sent == (0 if restart else n * 2)
            assert state.begins == state.settled == len(target.sizes)
            assert target.scans == 1 and target.probes == 0
            assert source.scans == (0 if restart else 2)
            with closing(sqlite3.connect(root / "dst.db")) as physical:
                physical.execute("ATTACH DATABASE ? AS source", (str(root / "src.db"),))
                assert physical.execute("SELECT COUNT(*) FROM Item").fetchone()[0] == n * 2 + 1
                assert physical.execute("SELECT * FROM Item WHERE id='Z'").fetchone() == (
                    "Z",
                    "9.99",
                    "XYZ",
                )
                for entity in result.reconciliation.entities:
                    name = entity.source_entity
                    assert name in ("East", "West")
                    assert (
                        physical.execute(
                            f"SELECT COUNT(*) FROM source.{name} s JOIN Item i "
                            "ON s.uid=i.id AND s.amt=i.amount AND s.cc=i.currency"
                        ).fetchone()[0]
                        == n
                    )
                    if exact:
                        buckets = entity.financial_checks[0].buckets
                        assert {
                            b.currency: int(b.observed_sum.replace(".", "")) for b in buckets
                        } == {
                            "EUR": n // 2 * 125,
                            "USD": (n - n // 2) * 125,
                        }
            print(
                json.dumps(
                    dict(
                        module=str(Path(runner.__file__).resolve()),
                        exact=exact,
                        restart=restart,
                        seconds=round(elapsed, 4),
                        peak=peak,
                        batches=target.sizes,
                        scans=target.scans,
                        source_scans=source.scans,
                        rows=n * 2 + 1,
                        ledger=sum(f.stat().st_size for f in root.glob("run.db*")),
                        stage=sum(f.stat().st_size for f in (root / "stage").rglob("*.duckdb")),
                    )
                ),
                flush=True,
            )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--exact", action="store_true")
    parser.add_argument("--trace", action="store_true")
    parser.add_argument("--rows", type=int, default=6001)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as folder:
        asyncio.run(measure(Path(folder), args.rows, args.exact, args.trace))
