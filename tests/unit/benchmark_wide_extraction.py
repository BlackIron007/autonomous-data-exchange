"""Run with uv run python tests/unit/benchmark_wide_extraction.py."""

import asyncio
import os
import time
import tracemalloc
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory

import duckdb
import httpx
from benchmark_relationships import CountedDestination
from test_repeated_source_identity import JOIN, WIDE
from test_source_evidence import plan, reader
from test_standard_relationships import run

from gtadx.engine.runner import get_run_stage_db_path
from gtadx.engine.state import StateStore
from gtadx.hitl.gates import RunState


async def benchmark(root, overlap, count=256):
    os.environ["GTADX_TEMP_DIR"] = str(root / "stage")
    requests = []
    chunks = []

    def handle(request):
        path = request.url.path
        requests.append(path)
        if path == "/P":
            chunks.append(request.url.params["q"])
            rows = []
            for i in range(count):
                if len(chunks) == 1:
                    rows.extend([
                        dict(id=f"x{i}", uid=f"X{i}", code=2 * count + i),
                        dict(id=f"z{i}", uid=f"Z{i}", code=2 * i),
                        dict(id=f"w{i}", uid=f"W{i}", code=2 * i + 1),
                    ])
                else:
                    x = dict(id=f"x{i}", code=2 * i) if overlap else dict(id=f"x{i}")
                    rows.extend([x, dict(id=f"z{i}"), dict(id=f"w{i}")])
        elif path == "/C":
            rows = [dict(id=f"c{i}", ref=i) for i in range(2 * count)]
        else:
            rows = [dict(id=f"d{i}", ref=f"c{i}") for i in range(2 * count)]
        return httpx.Response(200, json=rows)

    source = await reader(root, "yaml", handle, ddl=WIDE)
    dst = CountedDestination(root)
    tracemalloc.start()
    start = time.perf_counter()
    try:
        result = await run(root, dst, plan(), source)
        elapsed = time.perf_counter() - start
        peak = tracemalloc.get_traced_memory()[1] / 2**20
        tracemalloc.stop()
        assert sorted(requests) == ["/C", "/D", "/P", "/P"]
        assert "code" in chunks[0] and "code" not in chunks[1]
        assert result.state == (RunState.QUARANTINE_REVIEW if overlap else RunState.COMPLETED)
        assert result.reconciliation.passed == (not overlap)
        assert result.blocked_count == (3 * count if overlap else 0)
        expected = [(f"c{2*i+1}", f"W{i}", f"d{2*i+1}") for i in range(count)]
        if not overlap:
            expected.extend((f"c{2*i}", f"Z{i}", f"d{2*i}") for i in range(count))
        assert dst.read(JOIN) == sorted(expected)
        with closing(StateStore(root / "state.db")) as state:
            assert len(state.get_applied_wal_reverse("r")) == (4 if overlap else 7) * count
        path = Path(get_run_stage_db_path("r"))
        with duckdb.connect(str(path), read_only=True) as stage:
            assert stage.execute("SELECT count(*) FROM raw_1").fetchone() == (3 * count,)
            vetoes = stage.execute("SELECT count(*) FROM competing_1").fetchone()[0]
            assert vetoes == (2 * count if overlap else 0)
        print(
            f"{overlap=} {elapsed=:.3f}s peak={peak:.1f} MiB stage={path.stat().st_size} bytes "
            f"{vetoes=} requests={len(requests)} parent={len(chunks)} joins={len(expected)} "
            f"blocked={result.blocked_count} {dst.calls=}"
        )
    finally:
        tracemalloc.stop()
        await source.aclose()
        dst._engine.dispose()


if __name__ == "__main__":
    for overlap in (False, True):
        with TemporaryDirectory() as folder:
            asyncio.run(benchmark(Path(folder), overlap))
