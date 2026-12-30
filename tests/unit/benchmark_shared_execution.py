"""Fresh-process native SQL measurements for shared execution and complete controls.

Run with the chosen revision's src directory on PYTHONPATH. Supply a case (single,
same, shared, restart or mixed) and rows per source. Use --split to execute two
independent runs against the same destination and --trace for a separate peak
Python allocation measurement. Fixture generation is outside the timing window.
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

from gtadx.connectors.sql import SQLConnector
from gtadx.engine import runner
from gtadx.engine.state import StateStore
from gtadx.schema.ir import MappingSpec


class Ledger(StateStore):
    begins = settled = 0
    stop = False

    def begin_write(self, *args, **kwargs):
        self.begins += 1
        return super().begin_write(*args, **kwargs)

    def settle_write(self, *args, **kwargs):
        self.settled += 1
        result = super().settle_write(*args, **kwargs)
        if self.stop:
            raise asyncio.CancelledError
        return result


class Counted(SQLConnector):
    writes = sent = scans = probes = 0

    async def write_batch(self, entity, batch, **kwargs):
        self.writes += 1
        self.sent += batch.num_rows
        return await super().write_batch(entity, batch, mode=kwargs["mode"])

    async def read_batches(self, *args, **kwargs):
        self.scans += 1
        async for batch in super().read_batches(*args, **kwargs):
            yield batch

    async def verify_records_exist(self, *args, **kwargs):
        self.probes += 1
        return await super().verify_records_exist(*args, **kwargs)


def fixture(root, case, n):
    names = ["East"] if case == "single" else ["East", "West"]
    if case == "mixed":
        names = ["P", "C"]
    maps = []
    with (
        closing(sqlite3.connect(root / "src.db")) as src,
        src,
        closing(sqlite3.connect(root / "dst.db")) as dst,
        dst,
    ):
        dst.executescript(
            "CREATE TABLE Item(id TEXT PRIMARY KEY, label TEXT);"
            "INSERT INTO Item VALUES ('Z','unrelated');"
        )
        if case == "mixed":
            src.executescript(
                "CREATE TABLE P(id INTEGER PRIMARY KEY,label TEXT);"
                "INSERT INTO P VALUES(1,'Twin'),(2,'Twin'),(3,'Other');"
                "CREATE TABLE C(id INTEGER PRIMARY KEY,ref INTEGER REFERENCES P(id));"
            )
            dst.executescript(
                "CREATE TABLE P(id INTEGER PRIMARY KEY, label TEXT);"
                "CREATE TABLE C(id INTEGER PRIMARY KEY,ref INTEGER REFERENCES P(id));"
            )
            src.executemany(
                "INSERT INTO C VALUES(?,?)", ((i, 99 if i % 5 == 0 else 2) for i in range(1, n + 1))
            )
            for name, column in zip(names, ("label", "ref"), strict=True):
                maps.append(
                    dict(
                        source_entity=name,
                        target_entity=name,
                        field_mappings=[
                            dict(source_field=f, target_field=f) for f in ("id", column)
                        ],
                    )
                )
            maps[0]["fuzzy_match_fields"] = ["label"]
            maps[1]["business_rules"] = [
                dict(
                    rule_id="skip",
                    entity="C",
                    rule_text="skip tenth",
                    exclude_where_sql="id % 10 = 0",
                )
            ]
        else:
            for index, name in enumerate(names):
                src.execute(f"CREATE TABLE {name}(id INTEGER PRIMARY KEY, uid TEXT, label TEXT)")
                offset = index * n if case == "shared" else 0
                src.executemany(
                    f"INSERT INTO {name} VALUES(?,?,?)",
                    ((i + offset, name[0] + str(i), str(i)) for i in range(n)),
                )
                maps.append(
                    dict(
                        source_entity=name,
                        target_entity="Item",
                        field_mappings=[
                            dict(source_field="uid", target_field="id"),
                            dict(source_field="label", target_field="label"),
                        ],
                    )
                )
    return MappingSpec.model_validate(dict(entities=maps))


async def measure(root, case, n, split, trace):
    os.environ["GTADX_TEMP_DIR"] = str(root / "stage")
    spec = fixture(root, case, n)
    runs = [("r", spec)]
    if split:
        runs = [(e.source_entity, MappingSpec(entities=[e])) for e in spec.entities]
    path = root / "ledger.db"

    async def execute(store, source, target, work):
        return [
            await runner.MigrationRunner(store).run(
                run_id=rid,
                source=source,
                target=target,
                mapping=m,
                auto_approve=True,
            )
            for rid, m in work
        ]

    def source_db():
        return SQLConnector(f"sqlite:///{root / 'src.db'}")

    def target_db():
        return Counted(f"sqlite:///{root / 'dst.db'}")

    if case == "restart":
        with (
            closing(Ledger(path)) as state,
            closing(source_db()) as src,
            closing(target_db()) as dst,
        ):
            state.stop = True
            try:
                await execute(state, src, dst, runs[:1])
            except asyncio.CancelledError:
                assert dst.sent == n and state.settled == 1
            else:
                raise AssertionError("Expected an interruption")

    with closing(Ledger(path)) as state, closing(source_db()) as src, closing(target_db()) as dst:
        if trace:
            tracemalloc.start()
        start = time.perf_counter()
        results = await execute(state, src, dst, runs)
        elapsed = time.perf_counter() - start
        peak = tracemalloc.get_traced_memory()[1] if trace else None
        if trace:
            tracemalloc.stop()
        with closing(sqlite3.connect(root / "dst.db")) as db:
            if case == "mixed":
                counts = [
                    db.execute("SELECT count(*) FROM P").fetchone()[0],
                    db.execute("SELECT count(*) FROM C JOIN P ON P.id=C.ref").fetchone()[0],
                ]
                assert counts == [2, n * 4 // 5] and results[0].blocked_count == n // 10
                assert results[0].state == "QUARANTINE_REVIEW"
                assert db.execute("SELECT count(*) FROM C").fetchone()[0] == counts[1]
                assert dst.sent == sum(counts)
                assert state.lookup_target_id("r", "P", "2") == "1"
            else:
                counts = [db.execute("SELECT count(*) FROM Item").fetchone()[0]]
                assert db.execute("SELECT label FROM Item WHERE id='Z'").fetchone() == (
                    "unrelated",
                )
                if split or case == "single" or hasattr(runner, "execution"):
                    assert counts == [len(spec.entities) * n + 1]
                    assert all(r.state == "COMPLETED" for r in results), results[0].state
                    assert dst.sent == n * (len(spec.entities) - int(case == "restart"))
                else:
                    assert counts == [n + 1] and results[0].state == "FAILED"
        print(
            json.dumps(
                dict(
                    case=case,
                    split=split,
                    n=n,
                    trace=trace,
                    seconds=round(elapsed, 4),
                    counts=counts,
                    sent=dst.sent,
                    dispatches=dst.writes,
                    scans=dst.scans,
                    probes=dst.probes,
                    begins=state.begins,
                    settled=state.settled,
                    peak=peak,
                    states=[r.state for r in results],
                    stage=sum(f.stat().st_size for f in (root / "stage").rglob("*.duckdb")),
                    ledger=path.stat().st_size,
                    module=str(Path(runner.__file__).resolve()),
                )
            )
        )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("case", choices=["single", "same", "shared", "restart", "mixed"])
    parser.add_argument("rows", type=int)
    parser.add_argument("--split", action="store_true")
    parser.add_argument("--trace", action="store_true")
    args = parser.parse_args()
    if args.split and args.case in ("mixed", "single"):
        parser.error("Choose a two-source case for the complete-work control.")
    if args.rows < 1 or (args.case == "mixed" and args.rows % 10):
        parser.error("Supply a positive size, divisible by ten for mixed inputs.")
    if args.case == "restart" and args.rows > 10_000:
        parser.error("The restart control interrupts after one full source batch.")
    with tempfile.TemporaryDirectory() as folder:
        asyncio.run(measure(Path(folder), args.case, args.rows, args.split, args.trace))
