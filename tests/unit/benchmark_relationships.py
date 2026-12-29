"""Run with uv run python tests/unit/benchmark_relationships.py [count] [chunk] [--no-trace]."""

import asyncio
import os
import sqlite3
import sys
import time
import tracemalloc
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory

from test_standard_relationships import Destination, mapping, run, setup

from gtadx.connectors.sql import SQLConnector
from gtadx.engine import runner
from gtadx.engine.state import StateStore
from gtadx.hitl.gates import RunState


class ChunkedSource(SQLConnector):
    async def read_batches(self, entity, **kwargs):
        kwargs["batch_size"] = self.chunk_size
        async for batch in super().read_batches(entity, **kwargs):
            yield batch


class CountedDestination(Destination):
    async def write_batch(self, entity, batch, **kwargs):
        self.calls.append((entity, batch.num_rows))
        return await SQLConnector.write_batch(self, entity, batch, mode=kwargs["mode"])


async def benchmark(root, count, chunk):
    os.environ["GTADX_TEMP_DIR"] = str(root / "stage")
    setup(
        root,
        """
        CREATE TABLE P(id TEXT PRIMARY KEY,uid TEXT,code TEXT);
        CREATE TABLE Q(id TEXT PRIMARY KEY,uid TEXT);
        CREATE TABLE C(id TEXT PRIMARY KEY,p TEXT REFERENCES P(id),alt TEXT REFERENCES P(code),
                       also TEXT REFERENCES P(code),q TEXT REFERENCES Q(id));
    """,
        """
        CREATE TABLE P(id TEXT PRIMARY KEY);
        CREATE TABLE Q(id TEXT PRIMARY KEY);
        CREATE TABLE C(id TEXT PRIMARY KEY,p TEXT REFERENCES P(id),alt TEXT REFERENCES P(id),
                       also TEXT REFERENCES P(id),q TEXT REFERENCES Q(id));
    """,
    )
    with closing(sqlite3.connect(root / "src.db")) as db, db:
        db.executemany(
            "INSERT INTO P VALUES(?,?,?)", ((str(i), f"P{i}", f"A{i}") for i in range(250))
        )
        db.executemany("INSERT INTO Q VALUES(?,?)", ((str(i), f"Q{i}") for i in range(250)))
        db.executemany(
            "INSERT INTO C VALUES(?,?,?,?,?)",
            (
                (str(i), str(i % 250), f"A{i % 250}", f"A{i % 250}", str(i % 250))
                for i in range(count)
            ),
        )
    spec = mapping(
        P={"uid": "id"}, Q={"uid": "id"}, C={s: s for s in ("id", "p", "alt", "also", "q")}
    )
    dst = CountedDestination(root)
    source = ChunkedSource(f"sqlite:///{root / 'src.db'}")
    source.chunk_size = chunk
    store = StateStore(root / "state.db")
    reads = 0

    def count_reads(sql):
        nonlocal reads
        if sql.lstrip().upper().startswith(("SELECT", "WITH")) and any(
            t in sql
            for t in ("key_map", "hygiene_lineage", "record_states", "wal_entries", "write_intents")
        ):
            reads += 1

    store.conn.set_trace_callback(count_reads)
    trace = "--no-trace" not in sys.argv
    if trace:
        tracemalloc.start()
    start = time.perf_counter()
    result = await run(root, dst, spec, source=source, store=store)
    elapsed = time.perf_counter() - start
    peak = f"{tracemalloc.get_traced_memory()[1] / 2**20:.1f} MiB" if trace else "untraced"
    if trace:
        tracemalloc.stop()
    assert result.state == RunState.COMPLETED
    assert dst.read("""SELECT COUNT(*) FROM C JOIN P ON C.p=P.id
        AND C.alt=P.id AND C.also=P.id JOIN Q ON Q.id=C.q
        WHERE P.id='P'||(C.id%250) AND Q.id='Q'||(C.id%250)""") == [(count,)]
    dst._engine.dispose()
    source._engine.dispose()
    print(
        f"{count=} {chunk=} {elapsed=:.3f}s {(count + 500) / elapsed:.1f} rows/s "
        f"{peak} {reads=} {dst.calls=} verified={count}"
    )


if __name__ == "__main__":
    print(runner.__file__, SQLConnector.__module__, sys.modules[SQLConnector.__module__].__file__)
    with TemporaryDirectory() as folder:
        count = int(sys.argv[1]) if len(sys.argv) > 1 else 10001
        chunk = int(sys.argv[2]) if len(sys.argv) > 2 else 10000
        asyncio.run(benchmark(Path(folder), count, chunk))
