"""File Export target connector (.xlsx / .csv) with DuckDB staging & formula sanitization."""

from __future__ import annotations

import asyncio
import csv
import io
import re
import shutil
import tempfile
import threading
import zipfile
from collections.abc import AsyncIterator
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Literal

import duckdb
import openpyxl
import pyarrow as pa
from openpyxl.cell import WriteOnlyCell

from gtadx.config import RuntimeSettings
from gtadx.connectors.base import (
    CompensationEvidence,
    CompensationReceipt,
    WriteEffect,
    WriteEvidence,
    WriteOperationResult,
    compensation_request,
    destination_id,
    uncertain_write,
)
from gtadx.connectors.identity import fingerprint
from gtadx.engine.duckdb_config import open_duckdb
from gtadx.schema.ir import (
    EntitySchema,
    FieldSchema,
    FieldType,
    SchemaCatalog,
    SideEffectDescriptor,
)

_FORMULA_PREFIXES = ("=", "+", "-", "@")
_SIGNED_FINITE_NUMBER_RE = re.compile(r"^\s*-\d+(?:\.\d+)?\s*$")
_EXCEL_MAX_DATA_ROWS = 1_048_575
_EXPORT_CHUNK_SIZE = 10_000


def sanitize_formula_cell(val: Any) -> Any:
    """Escape spreadsheet formula prefixes (=, +, -, @) while preserving numeric types/literals."""
    if isinstance(val, str) and val.lstrip("\t\r\n ").startswith(_FORMULA_PREFIXES):
        if val.lstrip("\t\r\n ").startswith("-") and _SIGNED_FINITE_NUMBER_RE.match(val):
            return val
        return f"'{val}"
    return val


def _quote_ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _safe_filename_stem(name: str, default: str = "export") -> str:
    cleaned = re.sub(r"[^A-Za-z0-9_.-]+", "_", name).strip("._")
    return cleaned or default


def _build_write_only_row(ws: Any, values: list[Any]) -> list[Any]:
    """Build WriteOnlyCell-protected row values (never writing literal ' prefixes)."""
    cells: list[Any] = []
    for val in values:
        if isinstance(val, datetime) and val.tzinfo is not None:
            val = val.astimezone(UTC).replace(tzinfo=None)
        if isinstance(val, str):
            stripped = val.lstrip("\t\r\n ")
            needs_text = stripped.startswith(("=", "+", "-", "@")) or val.startswith(
                ("\t", "\r", "\n")
            )
            if needs_text and not (
                stripped.startswith("-") and _SIGNED_FINITE_NUMBER_RE.match(val)
            ):
                cell = WriteOnlyCell(ws, value=val)
                cell.data_type = "s"
                cell.number_format = "@"
                if stripped.startswith(("=", "+", "-", "@")):
                    cell.quotePrefix = True
                cells.append(cell)
                continue
        cells.append(val)
    return cells


def _write_xlsx_row_safe(ws: Any, values: list[Any]) -> None:
    """Write an .xlsx row preserving raw strings via OOXML text metadata (zero literal ' prefix)."""
    if getattr(ws, "_is_write_only", False) or type(ws).__name__ == "WriteOnlyWorksheet":
        ws.append(_build_write_only_row(ws, values))
        return
    ws.append(values)
    row_idx = ws.max_row
    for col_idx, val in enumerate(values, start=1):
        if not isinstance(val, str):
            continue
        stripped = val.lstrip("\t\r\n ")
        needs_text = stripped.startswith(("=", "+", "-", "@")) or val.startswith(("\t", "\r", "\n"))
        if not needs_text:
            continue
        if stripped.startswith("-") and _SIGNED_FINITE_NUMBER_RE.match(val):
            continue
        cell = ws.cell(row=row_idx, column=col_idx)
        cell.value = val
        cell.data_type = "s"
        cell.number_format = "@"
        if stripped.startswith(("=", "+", "-", "@")):
            cell.quotePrefix = True


def _field_type_to_duckdb(ft: FieldType) -> str:
    return {
        FieldType.STRING: "VARCHAR",
        FieldType.INT64: "BIGINT",
        FieldType.FLOAT64: "DOUBLE",
        FieldType.BOOLEAN: "BOOLEAN",
        FieldType.TIMESTAMP_UTC: "TIMESTAMPTZ",
        FieldType.DATE: "DATE",
        FieldType.JSON: "VARCHAR",
        FieldType.BINARY: "BLOB",
    }.get(ft, "VARCHAR")


def _arrow_type_to_duckdb(dt: pa.DataType) -> str:
    if pa.types.is_boolean(dt):
        return "BOOLEAN"
    if pa.types.is_integer(dt):
        return "BIGINT"
    if pa.types.is_floating(dt) or pa.types.is_decimal(dt):
        return "DOUBLE"
    if pa.types.is_timestamp(dt):
        return "TIMESTAMPTZ"
    if pa.types.is_date(dt):
        return "DATE"
    if pa.types.is_binary(dt) or pa.types.is_large_binary(dt):
        return "BLOB"
    return "VARCHAR"


def _unique_excel_sheet_name(raw_name: str, used: set[str], *, part: int = 1) -> str:
    """Sanitize and deduplicate Excel sheet names to <= 31 characters cleanly."""
    cleaned = re.sub(r"[\[\]:*?/\\]", "_", raw_name).strip() or "Sheet"
    if part > 1:
        part_suffix = f"_p{part}"
        base = f"{cleaned[: max(1, 31 - len(part_suffix))]}{part_suffix}"
    else:
        base = cleaned[:31]
    used_lower = {u.lower() for u in used}
    candidate = base
    idx = 2
    while candidate.lower() in used_lower:
        suffix = f"_{idx}"
        candidate = f"{base[: 31 - len(suffix)]}{suffix}"
        idx += 1
    used.add(candidate)
    return candidate


_safe_sheet_title = _unique_excel_sheet_name


class FileExportConnector:
    """Target ProtocolConnector backed by DuckDB staging that exports sanitized .xlsx or .csv."""

    protocol: str = "file_export"

    def __init__(
        self,
        *,
        system_name: str = "file_export",
        export_format: Literal["xlsx", "csv"] = "xlsx",
        catalog: SchemaCatalog | None = None,
    ) -> None:
        self.system_name = system_name
        self.export_format: Literal["xlsx", "csv"] = export_format
        cfg = RuntimeSettings.from_env()
        cfg.temp_dir.mkdir(parents=True, exist_ok=True)
        self._staging_dir = Path(tempfile.mkdtemp(prefix="gtadx_export_", dir=cfg.temp_dir))
        self._db_path = self._staging_dir / "staging.duckdb"
        self._table_map: dict[str, str] = {}
        self._created_tables: set[str] = set()
        self._written_entities: set[str] = set()
        self._row_seq = 0
        self._generation = 0
        self._lock = threading.RLock()
        self._catalog = SchemaCatalog(system_name=system_name, protocol="file_export", entities={})
        if catalog is not None:
            try:
                self.configure_schema(catalog)
            except Exception:
                self.close()
                raise

    def _safe_table_name(self, entity_name: str, idx: int) -> str:
        slug = re.sub(r"[^A-Za-z0-9_]", "_", entity_name).strip("_") or f"entity_{idx}"
        return f"exp_{idx}_{slug}"

    def _clone_entity_for_export(self, ent: EntitySchema) -> EntitySchema:
        fields = [
            f.model_copy(
                deep=True,
                update={"read_only": False, "is_auto_number": False},
            )
            for f in ent.fields
            if f.name != "__row_id"
        ]
        fks = [
            fk.model_copy(deep=True)
            for fk in ent.foreign_keys
            if fk.source_field != "__row_id" and fk.target_field != "__row_id"
        ]
        return EntitySchema(
            name=ent.name,
            primary_key=ent.primary_key,
            key_fields=list(ent.key_fields),
            natural_keys=list(ent.natural_keys),
            external_id_field=ent.external_id_field,
            soft_delete_field=ent.soft_delete_field,
            fields=fields,
            foreign_keys=fks,
            side_effects=[],
            supports_patch=True,
            supports_delete=True,
            supports_upsert=False,
            is_described=ent.is_described,
        )

    def configure_schema(self, catalog: SchemaCatalog) -> SchemaCatalog:
        """Initialize target schema metadata in memory; defer DuckDB DDL until first write_batch."""
        self._generation += 1
        self._written_entities.clear()
        self._created_tables.clear()
        self._table_map.clear()
        for p in (self._db_path, Path(f"{self._db_path}.wal")):
            p.unlink(missing_ok=True)
        cloned_entities: dict[str, EntitySchema] = {}
        for idx, (ent_name, ent) in enumerate(catalog.entities.items(), start=1):
            cloned = self._clone_entity_for_export(ent)
            cloned_entities[ent_name] = cloned
            self._table_map[ent_name] = self._safe_table_name(ent_name, idx)

        self._catalog = SchemaCatalog(
            system_name=self.system_name,
            protocol="file_export",
            entities=cloned_entities,
        )
        return self._catalog.model_copy(deep=True)

    def sync_entities(self, entities: dict[str, EntitySchema]) -> None:
        """Update schemas for newly hydrated entities cleanly without eager DuckDB DDL."""
        if not entities:
            return
        next_idx = len(self._catalog.entities) + 1
        to_drop: list[str] = []
        for ent_name, ent in entities.items():
            cloned = self._clone_entity_for_export(ent)
            self._catalog.entities[ent_name] = cloned
            if ent_name not in self._table_map:
                self._table_map[ent_name] = self._safe_table_name(ent_name, next_idx)
                next_idx += 1
            duck_table = self._table_map[ent_name]
            if ent_name not in self._written_entities and duck_table in self._created_tables:
                self._created_tables.discard(duck_table)
                to_drop.append(duck_table)
        if to_drop and self._db_path.exists():
            con = open_duckdb(self._db_path)
            try:
                for dt in to_drop:
                    con.execute(f"DROP TABLE IF EXISTS {_quote_ident(dt)}")
            finally:
                con.close()

    def configure_from_source(self, source_catalog: SchemaCatalog) -> SchemaCatalog:
        """Clone source catalog entities into writable file_export target schemas."""
        return self.configure_schema(source_catalog)

    def _ensure_duckdb_table_exists(
        self,
        con: duckdb.DuckDBPyConnection,
        entity_name: str,
        entity_schema: EntitySchema,
    ) -> str:
        """Lazily create the target DuckDB staging table only when data is written."""
        duck_table = self._table_map.get(entity_name)
        if duck_table is None:
            duck_table = self._safe_table_name(entity_name, len(self._table_map) + 1)
            self._table_map[entity_name] = duck_table
        if duck_table in self._created_tables:
            return duck_table
        col_defs = [
            '"__source_id" VARCHAR',
            '"__target_id" VARCHAR',
        ]
        seen = {"__source_id", "__target_id"}
        for fld in entity_schema.fields:
            if fld.name in seen:
                continue
            seen.add(fld.name)
            col_defs.append(f"{_quote_ident(fld.name)} {_field_type_to_duckdb(fld.field_type)}")
        con.execute(
            f"CREATE TABLE IF NOT EXISTS {_quote_ident(duck_table)} ({', '.join(col_defs)})"
        )
        self._created_tables.add(duck_table)
        return duck_table

    def _ensure_duckdb_columns(
        self, con: duckdb.DuckDBPyConnection, duck_table: str, batch: pa.Table
    ) -> list[str]:
        info_rows = con.execute(f"PRAGMA table_info({_quote_ident(duck_table)})").fetchall()
        existing_cols = [str(r[1]) for r in info_rows]
        existing_types = {str(r[1]): str(r[2]).upper() for r in info_rows}
        existing_set = set(existing_cols)
        row_cnt_rows = con.execute(f"SELECT COUNT(*) FROM {_quote_ident(duck_table)}").fetchall()
        row_cnt_row = row_cnt_rows[0] if row_cnt_rows else None
        is_empty = (int(row_cnt_row[0]) if row_cnt_row else 0) == 0
        for field in batch.schema:
            if field.name in {"__source_id", "__target_id", "__row_id"}:
                continue
            duck_type = _arrow_type_to_duckdb(field.type)
            if field.name not in existing_set:
                con.execute(
                    f"ALTER TABLE {_quote_ident(duck_table)} "
                    f"ADD COLUMN {_quote_ident(field.name)} {duck_type}"
                )
                existing_cols.append(field.name)
                existing_set.add(field.name)
            elif (
                is_empty
                and existing_types.get(field.name) == "VARCHAR"
                and duck_type in {"BIGINT", "DOUBLE"}
            ):
                con.execute(
                    f"ALTER TABLE {_quote_ident(duck_table)} "
                    f"ALTER COLUMN {_quote_ident(field.name)} TYPE {duck_type}"
                )
        return existing_cols

    def row_count(self, entity: str) -> int | None:
        duck_table = self._table_map.get(entity)
        if (
            duck_table is None
            or duck_table not in self._created_tables
            or not self._db_path.exists()
        ):
            return 0 if entity in self._catalog.entities else None
        con = open_duckdb(self._db_path, read_only=True)
        try:
            rows_cnt = con.execute(f"SELECT COUNT(*) FROM {_quote_ident(duck_table)}").fetchall()
            row = rows_cnt[0] if rows_cnt else None
            return int(row[0]) if row else 0
        finally:
            con.close()

    @staticmethod
    def compensation_schema(schema: EntitySchema) -> EntitySchema:
        # Export always indexes the complete publication in a hidden VARCHAR,
        # including when the upload's synthetic row number was omitted.
        return EntitySchema(
            name=schema.name, primary_key="__target_id",
            fields=[FieldSchema(name="__target_id", field_type=FieldType.STRING)],
        )

    def destination_address(self, schema: EntitySchema) -> str:
        return fingerprint(
            self._db_path, self._generation, self._table_map.get(schema.name),
            schema.effective_key_fields(),
        )

    async def discover_schema(self) -> SchemaCatalog:
        return self._catalog.model_copy(deep=True)

    async def inspect_side_effects(self) -> list[SideEffectDescriptor]:
        return []

    verification_key = "__target_id"

    def read_verification_batches(self, entity: str, *, batch_size: int) -> AsyncIterator[pa.Table]:
        """Expose the hidden physical selector exclusively to the reconciliation stream."""
        return self.read_batches(entity, batch_size=batch_size, _verification=True)

    async def read_batches(
        self,
        entity: str,
        *,
        batch_size: int = 1000,
        max_rows: int | None = None,
        _verification: bool = False,
    ) -> AsyncIterator[pa.Table]:
        if entity not in self._catalog.entities:
            raise KeyError(f"Entity {entity!r} not found in file_export {self.system_name!r}")
        duck_table = self._table_map.get(entity)
        if (
            duck_table is None
            or duck_table not in self._created_tables
            or not self._db_path.exists()
        ):
            return

        cap = max(1, int(max_rows)) if max_rows is not None else None
        yielded = 0
        last_rowid = -1
        offset = 0
        while True:
            step = min(batch_size, cap - yielded) if cap is not None else batch_size
            if step <= 0:
                return
            con = open_duckdb(self._db_path, read_only=True)
            try:
                info_rows = con.execute(f"PRAGMA table_info({_quote_ident(duck_table)})").fetchall()
                all_names = [str(r[1]) for r in info_rows]
                user_cols = [
                    c for c in all_names if c not in {"__source_id", "__target_id", "__row_id"}
                ]
                if _verification:
                    user_cols.append(self.verification_key)
                if not user_cols:
                    return
                select_sql = ", ".join(_quote_ident(c) for c in user_cols)
                has_user_rowid = any(c.lower() == "rowid" for c in all_names)
                if not has_user_rowid:
                    tbl_with_rid = con.sql(
                        f'SELECT rowid AS "__duck_rid", {select_sql} '
                        f"FROM {_quote_ident(duck_table)} "
                        "WHERE rowid > ? ORDER BY rowid LIMIT ?",
                        params=[last_rowid, step],
                    ).to_arrow_table()
                    if tbl_with_rid.num_rows > 0:
                        last_rowid = int(tbl_with_rid.column("__duck_rid")[-1].as_py())
                    tbl = tbl_with_rid.drop(["__duck_rid"])
                else:
                    tbl = con.sql(
                        f"SELECT {select_sql} FROM {_quote_ident(duck_table)} LIMIT ? OFFSET ?",
                        params=[step, offset],
                    ).to_arrow_table()
            finally:
                con.close()

            if tbl.num_rows == 0:
                break
            yield tbl
            yielded += tbl.num_rows
            if cap is not None and yielded >= cap:
                break
            if tbl.num_rows < step:
                break
            offset += tbl.num_rows

    def _validate_and_coerce_row(
        self, entity_schema: EntitySchema, row: dict[str, Any], present_cols: set[str]
    ) -> tuple[dict[str, Any] | None, str | None]:
        cleaned = dict(row)
        for fld in entity_schema.fields:
            if fld.name == "__row_id":
                continue
            val = cleaned.get(fld.name)
            if (
                not fld.nullable
                and val is None
                and (fld.name != entity_schema.primary_key or fld.name in present_cols)
            ):
                return None, f"Validation failed: field {fld.name!r} cannot be null"
            if val is None:
                continue
            if fld.field_type == FieldType.INT64:
                try:
                    cleaned[fld.name] = int(val)
                except (ValueError, TypeError):
                    return None, f"Invalid integer value for {fld.name!r}: {val!r}"
            elif fld.field_type == FieldType.FLOAT64:
                try:
                    cleaned[fld.name] = float(val)
                except (ValueError, TypeError):
                    return None, f"Invalid numeric value for {fld.name!r}: {val!r}"
        return cleaned, None

    def _write_batch_sync(
        self,
        entity: str,
        batch: pa.Table,
        *,
        mode: Literal["insert", "patch"],
        id_field: str = "id",
        source_id_field: str = "__source_id",
    ) -> list[WriteOperationResult]:
        if entity not in self._catalog.entities:
            raise KeyError(f"Entity {entity!r} not found in file_export {self.system_name!r}")
        entity_schema = self._catalog.entities[entity]
        results: list[WriteOperationResult] = []
        n_rows = batch.num_rows
        with self._lock:
            self._written_entities.add(entity)
            if n_rows == 0:
                return results
            duck_table = self._table_map[entity]
            present_cols = set(batch.column_names)
            con = open_duckdb(self._db_path)
        try:
            duck_table = self._ensure_duckdb_table_exists(con, entity, entity_schema)
            table_cols = self._ensure_duckdb_columns(con, duck_table, batch)
            table_col_set = set(table_cols)

            if mode == "insert":
                col_lists = {c: batch.column(c).to_pylist() for c in batch.column_names}
                src_col = col_lists.get(source_id_field) or col_lists.get(id_field)
                pk_col = col_lists.get(id_field)
                # Fast vectorized check for which columns even require per-row checks
                schema_fields = [f for f in entity_schema.fields if f.name != "__row_id"]
                check_fields = []
                for fld in schema_fields:
                    arr = batch.column(fld.name) if fld.name in present_cols else None
                    needs_nn = (
                        not fld.nullable
                        and (fld.name != entity_schema.primary_key or fld.name in present_cols)
                        and (arr is None or arr.null_count > 0)
                    )
                    needs_cast = arr is not None and (
                        (fld.field_type == FieldType.INT64 and not pa.types.is_integer(arr.type))
                        or (
                            fld.field_type == FieldType.FLOAT64
                            and not (
                                pa.types.is_integer(arr.type) or pa.types.is_floating(arr.type)
                            )
                        )
                    )
                    if needs_nn or needs_cast:
                        check_fields.append(fld)

                user_cols = [
                    c
                    for c in batch.column_names
                    if c in table_col_set and c not in {"__source_id", "__target_id", "__row_id"}
                ]
                valid_indices: list[int] = []
                valid_src_ids: list[str] = []
                valid_target_ids: list[str] = []
                cast_overrides: dict[str, dict[int, Any]] = {}

                for i in range(n_rows):
                    src_id = (
                        str(src_col[i]) if src_col is not None and src_col[i] is not None else ""
                    )
                    err: str | None = None
                    for fld in check_fields:
                        val = col_lists[fld.name][i] if fld.name in col_lists else None
                        if (
                            not fld.nullable
                            and val is None
                            and (fld.name != entity_schema.primary_key or fld.name in present_cols)
                        ):
                            err = f"Validation failed: field {fld.name!r} cannot be null"
                            break
                        if val is None:
                            continue
                        if fld.field_type == FieldType.INT64:
                            try:
                                cast_overrides.setdefault(fld.name, {})[i] = int(val)
                            except (ValueError, TypeError):
                                err = f"Invalid integer value for {fld.name!r}: {val!r}"
                                break
                        elif fld.field_type == FieldType.FLOAT64:
                            try:
                                cast_overrides.setdefault(fld.name, {})[i] = float(val)
                            except (ValueError, TypeError):
                                err = f"Invalid numeric value for {fld.name!r}: {val!r}"
                                break

                    if err is not None:
                        results.append(
                            WriteOperationResult(
                                source_id=src_id,
                                status="REJECTED",
                                evidence=WriteEvidence.NOT_APPLIED,
                                error=err,
                            )
                        )
                        continue

                    self._row_seq += 1
                    raw_pk = pk_col[i] if pk_col is not None else None
                    if id_field in cast_overrides and i in cast_overrides[id_field]:
                        raw_pk = cast_overrides[id_field][i]
                    target_id = (
                        str(raw_pk)
                        if raw_pk is not None and str(raw_pk) != ""
                        else f"exp-{self._row_seq}"
                    )
                    valid_indices.append(i)
                    valid_src_ids.append(src_id)
                    valid_target_ids.append(target_id)
                    results.append(
                        WriteOperationResult(
                            source_id=src_id,
                            target_id=target_id,
                            effect=WriteEffect.CREATED,
                            status="SUCCEEDED",
                        )
                    )

                if valid_indices:
                    stage_arrays: dict[str, pa.Array] = {
                        "__source_id": pa.array(valid_src_ids, type=pa.string()),
                        "__target_id": pa.array(valid_target_ids, type=pa.string()),
                    }
                    all_valid = len(valid_indices) == n_rows
                    idx_arr = pa.array(valid_indices, type=pa.int64()) if not all_valid else None
                    for uc in user_cols:
                        if uc in cast_overrides:
                            vals = [
                                cast_overrides[uc].get(idx, col_lists[uc][idx])
                                for idx in valid_indices
                            ]
                            fld_match = next((f for f in schema_fields if f.name == uc), None)
                            arr_type = (
                                pa.int64()
                                if fld_match and fld_match.field_type == FieldType.INT64
                                else (
                                    pa.float64()
                                    if fld_match and fld_match.field_type == FieldType.FLOAT64
                                    else None
                                )
                            )
                            stage_arrays[uc] = pa.array(vals, type=arr_type)
                        else:
                            col_arr = batch.column(uc)
                            stage_arrays[uc] = col_arr if all_valid else col_arr.take(idx_arr)
                    insert_cols = ["__source_id", "__target_id", *user_cols]
                    col_sql = ", ".join(_quote_ident(c) for c in insert_cols)
                    tbl_ident = _quote_ident(duck_table)
                    stage_tbl = pa.table(stage_arrays)
                    con.register("_m7_fe_insert", stage_tbl)
                    try:
                        con.execute(
                            f"INSERT INTO {tbl_ident} ({col_sql}) "
                            f"SELECT {col_sql} FROM _m7_fe_insert"
                        )
                    finally:
                        con.unregister("_m7_fe_insert")
                return results

            # Pass-2 PATCH mode
            rows = batch.to_pylist()
            for row in rows:
                src_id = str(row.pop(source_id_field, row.get(id_field, "")))
                row.pop("__row_id", None)
                lookup_id = destination_id(row.pop(id_field, None))
                if not lookup_id or not row or not row.keys() <= table_col_set - {
                    "__source_id", "__target_id",
                }:
                    results.append(WriteOperationResult(
                        source_id=src_id, status="REJECTED", evidence=WriteEvidence.NOT_APPLIED,
                        error="Invalid export patch selector or fields",
                    ))
                    continue
                set_sql = ", ".join(f"{_quote_ident(c)} = ?" for c in row)
                changed = con.execute(
                    f'UPDATE {_quote_ident(duck_table)} SET {set_sql} WHERE "__target_id" = ?',
                    [*row.values(), lookup_id],
                ).fetchone()
                if changed != (1,):
                    results.append(uncertain_write(src_id))
                    continue
                results.append(
                    WriteOperationResult(
                        source_id=src_id,
                        target_id=lookup_id,
                        effect=WriteEffect.UPDATED,
                        status="SUCCEEDED",
                    )
                )
        finally:
            con.close()

        return results

    async def write_batch(
        self,
        entity: str,
        batch: pa.Table,
        *,
        mode: Literal["insert", "patch"],
        id_field: str = "id",
        source_id_field: str = "__source_id",
    ) -> list[WriteOperationResult]:
        return await asyncio.to_thread(
            self._write_batch_sync,
            entity,
            batch,
            mode=mode,
            id_field=id_field,
            source_id_field=source_id_field,
        )

    def _compensate_sync(
        self,
        entity: str,
        *,
        action: Literal["delete", "patch_null"],
        target_id: str,
        patch_fields: dict[str, Any] | None = None,
    ) -> CompensationReceipt:
        request = compensation_request(entity, action, target_id, patch_fields)
        unsupported = request.with_evidence(CompensationEvidence.UNSUPPORTED)
        if entity not in self._catalog.entities:
            return unsupported
        with self._lock:
            duck_table = self._table_map.get(entity)
            if (
                duck_table is None
                or duck_table not in self._created_tables
                or not self._db_path.exists()
            ):
                return unsupported
            con = open_duckdb(self._db_path)
            try:
                info_rows = con.execute(f"PRAGMA table_info({_quote_ident(duck_table)})").fetchall()
                table_cols = {str(r[1]) for r in info_rows}
                where_sql = '"__target_id" = ?'
                where_params = [str(target_id)]
                matches = con.execute(
                    f"SELECT count(*) FROM {_quote_ident(duck_table)} WHERE {where_sql}",
                    where_params,
                ).fetchone()
                if matches and matches[0] > 1:
                    raise ValueError("Ambiguous export target ID. Review duplicate keys.")

                if action == "delete":
                    if matches == (0,):
                        return request.with_evidence(CompensationEvidence.ABSENT)
                    con.execute(
                        f"DELETE FROM {_quote_ident(duck_table)} WHERE {where_sql}",
                        where_params,
                    )
                elif action == "patch_null" and patch_fields:
                    valid_cols = [c for c in patch_fields if c in table_cols]
                    if matches != (1,) or len(valid_cols) != len(patch_fields):
                        return unsupported
                    if "__target_id" in valid_cols:
                        return unsupported
                    if valid_cols:
                        set_sql = ", ".join(f"{_quote_ident(c)} = NULL" for c in valid_cols)
                        con.execute(
                            f"UPDATE {_quote_ident(duck_table)} SET {set_sql} WHERE {where_sql}",
                            where_params,
                        )
                return request.with_evidence(CompensationEvidence.VERIFIED)
            finally:
                con.close()

    async def compensate(
        self,
        entity: str,
        *,
        action: Literal["delete", "patch_null"],
        target_id: str,
        patch_fields: dict[str, Any] | None = None,
    ) -> CompensationReceipt:
        return await asyncio.to_thread(
            self._compensate_sync,
            entity,
            action=action,
            target_id=target_id,
            patch_fields=patch_fields,
        )

    def _read_entity_rows_for_export(self, entity: str) -> tuple[list[str], list[dict[str, Any]]]:
        duck_table = self._table_map.get(entity)
        if (
            duck_table is None
            or duck_table not in self._created_tables
            or not self._db_path.exists()
        ):
            ent = self._catalog.entities[entity]
            return [f.name for f in ent.fields if f.name != "__row_id"], []

        con = open_duckdb(self._db_path, read_only=True)
        try:
            info_rows = con.execute(f"PRAGMA table_info({_quote_ident(duck_table)})").fetchall()
            cols = [
                str(r[1])
                for r in info_rows
                if str(r[1]) not in {"__source_id", "__target_id", "__row_id"}
            ]
            if not cols:
                return [], []
            select_sql = ", ".join(_quote_ident(c) for c in cols)
            tbl = con.sql(f"SELECT {select_sql} FROM {_quote_ident(duck_table)}").to_arrow_table()
            return cols, tbl.to_pylist()
        finally:
            con.close()

    def _entity_export_columns(
        self, con: duckdb.DuckDBPyConnection | None, entity: str
    ) -> list[str]:
        duck_table = self._table_map.get(entity)
        if duck_table is None or duck_table not in self._created_tables or con is None:
            ent = self._catalog.entities[entity]
            return [f.name for f in ent.fields if f.name != "__row_id"]
        info_rows = con.execute(f"PRAGMA table_info({_quote_ident(duck_table)})").fetchall()
        return [
            str(r[1])
            for r in info_rows
            if str(r[1]) not in {"__source_id", "__target_id", "__row_id"}
        ]

    def _iter_entity_export_batches(
        self,
        con: duckdb.DuckDBPyConnection | None,
        entity: str,
        cols: list[str],
        *,
        chunk_size: int = _EXPORT_CHUNK_SIZE,
    ):
        duck_table = self._table_map.get(entity)
        if (
            duck_table is None
            or duck_table not in self._created_tables
            or con is None
            or not cols
        ):
            return
        select_sql = ", ".join(_quote_ident(c) for c in cols)
        rel = con.sql(f"SELECT {select_sql} FROM {_quote_ident(duck_table)}")
        reader = (
            rel.to_arrow_reader(batch_size=chunk_size)
            if hasattr(rel, "to_arrow_reader")
            else rel.fetch_record_batch(chunk_size)
        )
        yield from reader

    async def export_bytes_async(
        self,
        fmt: Literal["xlsx", "csv"] | None = None,
        *,
        entity: str | None = None,
    ) -> tuple[bytes, str, str]:
        """Run CPU/disk export generation in a worker thread without blocking the event loop."""
        return await asyncio.to_thread(self.export_bytes, fmt, entity=entity)

    def export_bytes(
        self,
        fmt: Literal["xlsx", "csv"] | None = None,
        *,
        entity: str | None = None,
    ) -> tuple[bytes, str, str]:
        """Serialize staged target tables via streaming .xlsx (write_only=True) or chunked .csv."""
        with self._lock:
            return self._export_bytes_unlocked(fmt, entity=entity)

    def _export_bytes_unlocked(
        self,
        fmt: Literal["xlsx", "csv"] | None = None,
        *,
        entity: str | None = None,
    ) -> tuple[bytes, str, str]:
        chosen_fmt: Literal["xlsx", "csv"] = fmt or self.export_format
        if entity is not None:
            if entity not in self._catalog.entities:
                raise KeyError(f"Entity {entity!r} not found in file_export {self.system_name!r}")
            entity_names = [entity]
        else:
            if self._written_entities:
                entity_names = [e for e in self._catalog.entities if e in self._written_entities]
            else:
                entity_names = list(self._catalog.entities.keys())

        con = open_duckdb(self._db_path, read_only=True) if self._db_path.exists() else None
        try:
            if chosen_fmt == "xlsx":
                wb = openpyxl.Workbook(write_only=True)
                used_titles: set[str] = set()
                if not entity_names:
                    wb.create_sheet(title="Export")
                else:
                    for ent_name in entity_names:
                        cols = self._entity_export_columns(con, ent_name)
                        part_num = 1
                        ws = wb.create_sheet(
                            title=_unique_excel_sheet_name(ent_name, used_titles, part=part_num)
                        )
                        rows_in_sheet = 0
                        if cols:
                            ws.append(_build_write_only_row(ws, list(cols)))
                            for batch in self._iter_entity_export_batches(con, ent_name, cols):
                                col_arrays = [batch.column(i).to_pylist() for i in range(len(cols))]
                                for r_idx in range(batch.num_rows):
                                    if rows_in_sheet >= _EXCEL_MAX_DATA_ROWS:
                                        part_num += 1
                                        ws = wb.create_sheet(
                                            title=_unique_excel_sheet_name(
                                                ent_name, used_titles, part=part_num
                                            )
                                        )
                                        ws.append(_build_write_only_row(ws, list(cols)))
                                        rows_in_sheet = 0
                                    out_row = [col_arrays[c_i][r_idx] for c_i in range(len(cols))]
                                    ws.append(_build_write_only_row(ws, out_row))
                                    rows_in_sheet += 1

                with tempfile.SpooledTemporaryFile(max_size=16 * 1024 * 1024) as spooled:
                    wb.save(spooled)
                    spooled.seek(0)
                    data = spooled.read()
                wb.close()
                return (
                    data,
                    "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                    f"{_safe_filename_stem(self.system_name)}.xlsx",
                )

            # Streaming CSV export (single CSV for 1 entity, streaming ZIP for multiple entities)
            if len(entity_names) <= 1:
                target_ent = entity_names[0] if entity_names else "export"
                with tempfile.SpooledTemporaryFile(max_size=16 * 1024 * 1024) as spooled:
                    tw = io.TextIOWrapper(spooled, encoding="utf-8", newline="")
                    writer = csv.writer(tw)
                    if entity_names:
                        cols = self._entity_export_columns(con, target_ent)
                        if cols:
                            writer.writerow([sanitize_formula_cell(c) for c in cols])
                            for batch in self._iter_entity_export_batches(con, target_ent, cols):
                                col_arrays = [batch.column(i).to_pylist() for i in range(len(cols))]
                                for r_idx in range(batch.num_rows):
                                    writer.writerow(
                                        [
                                            sanitize_formula_cell(col_arrays[c_i][r_idx])
                                            for c_i in range(len(cols))
                                        ]
                                    )
                    tw.flush()
                    tw.detach()
                    spooled.seek(0)
                    csv_bytes = spooled.read()
                return (
                    csv_bytes,
                    "text/csv; charset=utf-8",
                    f"{_safe_filename_stem(target_ent)}.csv",
                )

            with tempfile.SpooledTemporaryFile(max_size=16 * 1024 * 1024) as spooled_zip:
                used_zip_names: set[str] = set()
                with zipfile.ZipFile(spooled_zip, mode="w", compression=zipfile.ZIP_DEFLATED) as zf:
                    for ent_name in entity_names:
                        stem = _safe_filename_stem(ent_name, default="sheet")
                        candidate = f"{stem}.csv"
                        idx = 2
                        while candidate in used_zip_names:
                            candidate = f"{stem}_{idx}.csv"
                            idx += 1
                        used_zip_names.add(candidate)

                        cols = self._entity_export_columns(con, ent_name)
                        with zf.open(candidate, mode="w") as zentry:
                            tw = io.TextIOWrapper(zentry, encoding="utf-8", newline="")
                            writer = csv.writer(tw)
                            if cols:
                                writer.writerow([sanitize_formula_cell(c) for c in cols])
                                for batch in self._iter_entity_export_batches(con, ent_name, cols):
                                    col_arrays = [
                                        batch.column(i).to_pylist() for i in range(len(cols))
                                    ]
                                    for r_idx in range(batch.num_rows):
                                        writer.writerow(
                                            [
                                                sanitize_formula_cell(col_arrays[c_i][r_idx])
                                                for c_i in range(len(cols))
                                            ]
                                        )
                            tw.flush()
                            tw.detach()
                spooled_zip.seek(0)
                zip_bytes = spooled_zip.read()
            return (
                zip_bytes,
                "application/zip",
                f"{_safe_filename_stem(self.system_name)}.zip",
            )
        finally:
            if con is not None:
                con.close()

    def close(self) -> None:
        """Delete the ephemeral DuckDB staging directory cleanly."""
        shutil.rmtree(self._staging_dir, ignore_errors=True)
