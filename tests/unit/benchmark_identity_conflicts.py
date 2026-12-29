"""Run with uv run python tests/unit/benchmark_identity_conflicts.py."""

import asyncio
import os
import sqlite3
import time
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory

from benchmark_relationships import ChunkedSource, CountedDestination
from test_source_identity import DEST, SOURCE, spec
from test_standard_relationships import run, setup

from gtadx.engine import runner
from gtadx.engine.state import StateStore
from gtadx.hitl.gates import RunState


async def benchmark(root, count=10_001):
    # Simulate an export without an enforced uniqueness constraint. The SQL
    # catalog still identifies id as its scalar primary. Both halves span batches.
    setup(root, SOURCE.replace("C(id TEXT PRIMARY KEY", "C(id TEXT"), DEST)
    with closing(sqlite3.connect(root / "src.db")) as db, db:
        db.executemany("INSERT INTO P VALUES(?,?)", [("7", "A"), ("8", "H")])
        for ref in (7, 8):
            db.executemany("INSERT INTO C VALUES(?,?)", ((str(i), ref) for i in range(count)))
            if ref == 7:
                db.execute("INSERT INTO C VALUES('good',7)")
    dst = CountedDestination(root)
    src = ChunkedSource(f"sqlite:///{root / 'src.db'}")
    src.chunk_size = 1000
    state = StateStore(root / "state.db")
    reads = 0

    def count_reads(sql):
        nonlocal reads
        if sql.lstrip().upper().startswith(("SELECT", "WITH")):
            reads += 1

    state.conn.set_trace_callback(count_reads)
    start = time.perf_counter()
    try:
        result = await run(root, dst, spec(), src, state)
        elapsed = time.perf_counter() - start
        assert result.state == RunState.QUARANTINE_REVIEW
        assert result.blocked_count == 2 * count and not result.reconciliation.passed
        assert dst.read("SELECT C.id,P.id FROM C JOIN P ON C.ref=P.id") == [("good", "A")]
        assert dst.calls == [("P", 2), ("C", 1)]
        assert reads < 150
        with closing(StateStore(root / "state.db")) as ledger:
            assert ledger.verified_parent_keys("r", "C", "C") == {"good": "good"}
            assert ledger.conn.execute("SELECT COUNT(*) FROM write_intents").fetchone()[0] == 3
            assert len(ledger.get_applied_wal_reverse("r")) == 3
            assert (
                ledger.conn.execute(
                    "SELECT COUNT(*) FROM record_states WHERE entity='C' "
                    "AND status='BLOCKED_ON_PARENT' AND payload_json='{}'"
                ).fetchone()[0]
                == count
            )
            assert ledger.count_record_statuses("r")["BLOCKED_ON_PARENT"] == 2 * count
        print(f"{count=} {elapsed=:.3f}s {reads=} {dst.calls=} {result.blocked_count=}")
    finally:
        dst._engine.dispose()
        src._engine.dispose()


if __name__ == "__main__":
    print(runner.__file__, ChunkedSource.__mro__[1].__module__)
    with TemporaryDirectory() as folder:
        os.environ["GTADX_TEMP_DIR"] = str(Path(folder) / "stage")
        asyncio.run(benchmark(Path(folder)))
