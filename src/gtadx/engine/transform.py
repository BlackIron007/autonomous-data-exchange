"""DuckDB vectorized mapping projection, natural-key dedup, and parent-ID batch sorting."""

from __future__ import annotations

import duckdb
import pyarrow as pa

from gtadx.schema.ir import EntityMapping, EntitySchema, SequenceStrategy


class DuckDBTransformer:
    """Transforms Arrow batches using embedded DuckDB SQL with zero Python row loops."""

    def transform_and_dedup(
        self,
        *,
        source_table: pa.Table,
        source_pk: str,
        mapping: EntityMapping,
        target_schema: EntitySchema,
        parent_sort_field: str | None = None,
    ) -> pa.Table:
        """Apply field mappings, drop read-only auto-numbers, dedup on match_keys, and sort."""
        if source_table.num_rows == 0:
            return source_table

        auto_readonly = {
            f.name
            for f in target_schema.fields
            if f.is_auto_number and mapping.sequence_strategy == SequenceStrategy.READ_ONLY_SKIP
        }

        select_exprs: list[str] = [f'CAST("{source_pk}" AS VARCHAR) AS "__source_id"']
        projected_targets: list[str] = []
        for fm in mapping.field_mappings:
            if fm.target_field in auto_readonly:
                continue
            projected_targets.append(fm.target_field)
            if fm.transform_sql:
                select_exprs.append(f'({fm.transform_sql}) AS "{fm.target_field}"')
            else:
                select_exprs.append(f'"{fm.source_field}" AS "{fm.target_field}"')

        con = duckdb.connect(":memory:")
        try:
            con.register("raw_src", source_table)
            proj_sql = f"SELECT {', '.join(select_exprs)} FROM raw_src"

            if mapping.match_keys:
                valid_keys = [k for k in mapping.match_keys if k in projected_targets]
            else:
                valid_keys = []

            if valid_keys:
                partition_expr = ", ".join(f'"{k}"' for k in valid_keys)
                dedup_sql = f"""
                    WITH projected AS ({proj_sql}),
                    ranked AS (
                        SELECT *,
                               ROW_NUMBER() OVER (
                                   PARTITION BY {partition_expr}
                                   ORDER BY "__source_id" ASC
                               ) AS __rn
                        FROM projected
                    )
                    SELECT * EXCLUDE (__rn)
                    FROM ranked
                    WHERE __rn = 1
                """
            else:
                dedup_sql = proj_sql

            if parent_sort_field and parent_sort_field in projected_targets:
                final_sql = (
                    f"SELECT * FROM ({dedup_sql}) "
                    f'ORDER BY "{parent_sort_field}" ASC NULLS LAST, "__source_id" ASC'
                )
            else:
                final_sql = f'SELECT * FROM ({dedup_sql}) ORDER BY "__source_id" ASC'

            return con.sql(final_sql).to_arrow_table()
        finally:
            con.close()
