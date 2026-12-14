"""Configured DuckDB factory enforcing container memory, thread, and spill caps."""

from __future__ import annotations

from pathlib import Path

import duckdb

from gtadx.config import RuntimeSettings


def open_duckdb(
    database: str | Path = ":memory:",
    *,
    read_only: bool = False,
    settings: RuntimeSettings | None = None,
) -> duckdb.DuckDBPyConnection:
    """Open a DuckDB connection configured with memory, thread, and spill bounds."""
    cfg = settings or RuntimeSettings.from_env()
    spill_dir = cfg.duckdb_spill_dir
    spill_dir.mkdir(parents=True, exist_ok=True)
    spill_sql_path = spill_dir.resolve().as_posix().replace("'", "''")

    con = duckdb.connect(str(database), read_only=read_only)
    try:
        con.execute(f"SET memory_limit = '{cfg.duckdb_memory_limit}';")
        con.execute(f"SET threads = {int(cfg.duckdb_threads)};")
        con.execute(f"SET temp_directory = '{spill_sql_path}';")
        con.execute("SET TimeZone = 'UTC';")
    except Exception:
        con.close()
        raise
    return con
