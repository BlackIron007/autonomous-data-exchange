"""File Export target connector (.xlsx / .csv) with DuckDB staging & formula sanitization."""

from __future__ import annotations

import csv
import io
import re
import shutil
import tempfile
import zipfile
from collections.abc import AsyncIterator
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Literal

import duckdb
import openpyxl
import pyarrow as pa

from gtadx.config import RuntimeSettings
from gtadx.connectors.base import WriteOperationResult
from gtadx.engine.duckdb_config import open_duckdb
from gtadx.schema.ir import (
    EntitySchema,
    FieldType,
    SchemaCatalog,
    SideEffectDescriptor,
)

_FORMULA_PREFIXES = ("=", "+", "-", "@")
_SIGNED_FINITE_NUMBER_RE = re.compile(r"^\s*-\d+(?:\.\d+)?\s*$")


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


def _write_xlsx_row_safe(ws: Any, values: list[Any]) -> None:
    """Write an .xlsx row preserving raw strings via OOXML text metadata (zero literal ' prefix)."""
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


def _unique_excel_sheet_name(raw_name: str, used: set[str]) -> str:
    """Sanitize and deduplicate Excel sheet names to <= 31 characters cleanly."""
    cleaned = re.sub(r"[\[\]:*?/\\]", "_", raw_name).strip() or "Sheet"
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
        self._written_entities: set[str] = set()
        self._row_seq = 0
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
        """Initialize target schema and empty DuckDB staging tables from an explicit catalog."""
        self._written_entities.clear()
        cloned_entities: dict[str, EntitySchema] = {}
        con = open_duckdb(self._db_path)
        try:
            for idx, (ent_name, ent) in enumerate(catalog.entities.items(), start=1):
                cloned = self._clone_entity_for_export(ent)
                cloned_entities[ent_name] = cloned
                self._create_or_replace_duckdb_table(ent_name, cloned, idx, con=con)
        finally:
            con.close()

        self._catalog = SchemaCatalog(
            system_name=self.system_name,
            protocol="file_export",
            entities=cloned_entities,
        )
        return self._catalog.model_copy(deep=True)

    def sync_entities(self, entities: dict[str, EntitySchema]) -> None:
        """Update schemas for newly hydrated entities cleanly without disturbing siblings."""
        if not entities:
            return
        next_idx = len(self._catalog.entities) + 1
        con = open_duckdb(self._db_path)
        try:
            for ent_name, ent in entities.items():
                cloned = self._clone_entity_for_export(ent)
                self._catalog.entities[ent_name] = cloned
                if ent_name not in self._written_entities:
                    self._create_or_replace_duckdb_table(ent_name, cloned, next_idx, con=con)
                    next_idx += 1
        finally:
            con.close()

    def configure_from_source(self, source_catalog: SchemaCatalog) -> SchemaCatalog:
        """Clone source catalog entities into writable file_export target schemas."""
        return self.configure_schema(source_catalog)

    def _create_or_replace_duckdb_table(
        self,
        entity_name: str,
        entity_schema: EntitySchema,
        idx: int,
        *,
        con: duckdb.DuckDBPyConnection | None = None,
    ) -> None:
        duck_table = self._table_map.get(entity_name) or self._safe_table_name(entity_name, idx)
        self._table_map[entity_name] = duck_table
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

        owns_con = con is None
        conn = con or open_duckdb(self._db_path)
        try:
            conn.execute(
                f"CREATE OR REPLACE TABLE {_quote_ident(duck_table)} ({', '.join(col_defs)})"
            )
        finally:
            if owns_con:
                conn.close()

    def _ensure_duckdb_columns(
        self, con: duckdb.DuckDBPyConnection, duck_table: str, batch: pa.Table
    ) -> list[str]:
        info_rows = con.execute(f"PRAGMA table_info({_quote_ident(duck_table)})").fetchall()
        existing_cols = [str(r[1]) for r in info_rows]
        existing_types = {str(r[1]): str(r[2]).upper() for r in info_rows}
        existing_set = set(existing_cols)
        row_cnt_row = con.execute(f"SELECT COUNT(*) FROM {_quote_ident(duck_table)}").fetchone()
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
        if duck_table is None or not self._db_path.exists():
            return 0 if entity in self._catalog.entities else None
        con = open_duckdb(self._db_path, read_only=True)
        try:
            row = con.execute(f"SELECT COUNT(*) FROM {_quote_ident(duck_table)}").fetchone()
            return int(row[0]) if row else 0
        finally:
            con.close()

    async def discover_schema(self) -> SchemaCatalog:
        return self._catalog.model_copy(deep=True)

    async def inspect_side_effects(self) -> list[SideEffectDescriptor]:
        return []

    async def read_batches(
        self,
        entity: str,
        *,
        batch_size: int = 1000,
        max_rows: int | None = None,
    ) -> AsyncIterator[pa.Table]:
        if entity not in self._catalog.entities:
            raise KeyError(f"Entity {entity!r} not found in file_export {self.system_name!r}")
        duck_table = self._table_map.get(entity)
        if duck_table is None or not self._db_path.exists():
            return

        offset = 0
        cap = max(1, int(max_rows)) if max_rows is not None else None
        yielded = 0
        while True:
            step = min(batch_size, cap - yielded) if cap is not None else batch_size
            if step <= 0:
                return
            con = open_duckdb(self._db_path, read_only=True)
            try:
                info_rows = con.execute(f"PRAGMA table_info({_quote_ident(duck_table)})").fetchall()
                user_cols = [
                    str(r[1])
                    for r in info_rows
                    if str(r[1]) not in {"__source_id", "__target_id", "__row_id"}
                ]
                if not user_cols:
                    return
                select_sql = ", ".join(_quote_ident(c) for c in user_cols)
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

    async def write_batch(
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
        duck_table = self._table_map[entity]
        self._written_entities.add(entity)
        rows = batch.to_pylist()
        present_cols = set(batch.column_names)
        results: list[WriteOperationResult] = []

        con = open_duckdb(self._db_path)
        try:
            table_cols = self._ensure_duckdb_columns(con, duck_table, batch)
            table_col_set = set(table_cols)

            for row in rows:
                src_id = str(row.pop(source_id_field, row.get(id_field, "")))
                row.pop("__row_id", None)

                if mode == "insert":
                    coerced, err = self._validate_and_coerce_row(entity_schema, row, present_cols)
                    if err is not None or coerced is None:
                        results.append(
                            WriteOperationResult(
                                source_id=src_id,
                                status="REJECTED",
                                error=err or "Row validation failed",
                            )
                        )
                        continue

                    self._row_seq += 1
                    raw_pk = coerced.get(id_field)
                    target_id = (
                        str(raw_pk)
                        if raw_pk is not None and str(raw_pk) != ""
                        else (src_id or f"exp-{self._row_seq}")
                    )

                    insert_cols = ["__source_id", "__target_id"] + [
                        c
                        for c in coerced
                        if c in table_col_set and c not in {"__source_id", "__target_id"}
                    ]
                    insert_vals = [src_id, target_id] + [coerced[c] for c in insert_cols[2:]]
                    placeholders = ", ".join("?" for _ in insert_cols)
                    col_sql = ", ".join(_quote_ident(c) for c in insert_cols)
                    tbl_ident = _quote_ident(duck_table)
                    con.execute(
                        f"INSERT INTO {tbl_ident} ({col_sql}) VALUES ({placeholders})",
                        insert_vals,
                    )
                    results.append(
                        WriteOperationResult(
                            source_id=src_id,
                            target_id=target_id,
                            status="SUCCEEDED",
                            created_payload=coerced,
                        )
                    )
                else:
                    raw_target_id = row.pop(id_field, None)
                    lookup_id = str(raw_target_id) if raw_target_id is not None else src_id
                    update_cols = [
                        c
                        for c in row
                        if c in table_col_set and c not in {"__source_id", "__target_id"}
                    ]
                    if update_cols:
                        set_sql = ", ".join(f"{_quote_ident(c)} = ?" for c in update_cols)
                        params = [row[c] for c in update_cols]
                        if id_field in table_col_set:
                            where_sql = (
                                f'"__target_id" = ? OR "__source_id" = ? '
                                f"OR CAST({_quote_ident(id_field)} AS VARCHAR) = ?"
                            )
                            params.extend([lookup_id, src_id, lookup_id])
                        else:
                            where_sql = '"__target_id" = ? OR "__source_id" = ?'
                            params.extend([lookup_id, src_id])
                        con.execute(
                            f"UPDATE {_quote_ident(duck_table)} SET {set_sql} WHERE {where_sql}",
                            params,
                        )
                    results.append(
                        WriteOperationResult(
                            source_id=src_id,
                            target_id=lookup_id,
                            status="SUCCEEDED",
                            created_payload=row,
                        )
                    )
        finally:
            con.close()

        return results

    async def compensate(
        self,
        entity: str,
        *,
        action: Literal["delete", "patch_null"],
        target_id: str,
        patch_fields: dict[str, Any] | None = None,
    ) -> None:
        if entity not in self._catalog.entities:
            return
        duck_table = self._table_map.get(entity)
        if duck_table is None or not self._db_path.exists():
            return
        pk_col = self._catalog.entities[entity].primary_key

        con = open_duckdb(self._db_path)
        try:
            info_rows = con.execute(f"PRAGMA table_info({_quote_ident(duck_table)})").fetchall()
            table_cols = {str(r[1]) for r in info_rows}
            if pk_col in table_cols and pk_col not in {"__source_id", "__target_id", "__row_id"}:
                where_sql = (
                    f'"__target_id" = ? OR "__source_id" = ? '
                    f"OR CAST({_quote_ident(pk_col)} AS VARCHAR) = ?"
                )
                where_params: list[Any] = [str(target_id), str(target_id), str(target_id)]
            else:
                where_sql = '"__target_id" = ? OR "__source_id" = ?'
                where_params = [str(target_id), str(target_id)]

            if action == "delete":
                con.execute(
                    f"DELETE FROM {_quote_ident(duck_table)} WHERE {where_sql}",
                    where_params,
                )
            elif action == "patch_null" and patch_fields:
                valid_cols = [c for c in patch_fields if c in table_cols]
                if valid_cols:
                    set_sql = ", ".join(f"{_quote_ident(c)} = NULL" for c in valid_cols)
                    con.execute(
                        f"UPDATE {_quote_ident(duck_table)} SET {set_sql} WHERE {where_sql}",
                        where_params,
                    )
        finally:
            con.close()

    def _read_entity_rows_for_export(self, entity: str) -> tuple[list[str], list[dict[str, Any]]]:
        duck_table = self._table_map.get(entity)
        if duck_table is None or not self._db_path.exists():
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

    def export_bytes(
        self,
        fmt: Literal["xlsx", "csv"] | None = None,
        *,
        entity: str | None = None,
    ) -> tuple[bytes, str, str]:
        """Serialize staged target tables to formula-sanitized .xlsx or .csv bytes."""
        chosen_fmt: Literal["xlsx", "csv"] = fmt or self.export_format
        if entity is not None:
            if entity not in self._catalog.entities:
                raise KeyError(f"Entity {entity!r} not found in file_export {self.system_name!r}")
            entity_names = [entity]
        else:
            if self._written_entities:
                entity_names = [
                    e for e in self._catalog.entities if e in self._written_entities
                ]
            else:
                entity_names = list(self._catalog.entities.keys())

        if chosen_fmt == "xlsx":
            wb = openpyxl.Workbook()
            # Remove default sheet once we add entity sheets
            default_ws = wb.active
            used_titles: set[str] = set()
            if not entity_names:
                default_ws.title = "Export"
            else:
                wb.remove(default_ws)
                for ent_name in entity_names:
                    cols, rows = self._read_entity_rows_for_export(ent_name)
                    ws = wb.create_sheet(title=_unique_excel_sheet_name(ent_name, used_titles))
                    if cols:
                        _write_xlsx_row_safe(ws, list(cols))
                        for row in rows:
                            out_row: list[Any] = []
                            for c in cols:
                                val = row.get(c)
                                if isinstance(val, datetime) and val.tzinfo is not None:
                                    val = val.astimezone(UTC).replace(tzinfo=None)
                                out_row.append(val)
                            _write_xlsx_row_safe(ws, out_row)
            buf = io.BytesIO()
            wb.save(buf)
            return (
                buf.getvalue(),
                "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                f"{_safe_filename_stem(self.system_name)}.xlsx",
            )

        # CSV export (single CSV for 1 entity, ZIP of CSVs for multiple entities)
        if len(entity_names) <= 1:
            target_ent = entity_names[0] if entity_names else "export"
            cols, rows = self._read_entity_rows_for_export(target_ent) if entity_names else ([], [])
            sbuf = io.StringIO()
            writer = csv.writer(sbuf)
            if cols:
                writer.writerow([sanitize_formula_cell(c) for c in cols])
                for row in rows:
                    writer.writerow([sanitize_formula_cell(row.get(c)) for c in cols])
            return (
                sbuf.getvalue().encode("utf-8"),
                "text/csv; charset=utf-8",
                f"{_safe_filename_stem(target_ent)}.csv",
            )

        zbuf = io.BytesIO()
        used_zip_names: set[str] = set()
        with zipfile.ZipFile(zbuf, mode="w", compression=zipfile.ZIP_DEFLATED) as zf:
            for ent_name in entity_names:
                cols, rows = self._read_entity_rows_for_export(ent_name)
                sbuf = io.StringIO()
                writer = csv.writer(sbuf)
                if cols:
                    writer.writerow([sanitize_formula_cell(c) for c in cols])
                    for row in rows:
                        writer.writerow([sanitize_formula_cell(row.get(c)) for c in cols])
                stem = _safe_filename_stem(ent_name, default="sheet")
                candidate = f"{stem}.csv"
                idx = 2
                while candidate in used_zip_names:
                    candidate = f"{stem}_{idx}.csv"
                    idx += 1
                used_zip_names.add(candidate)
                zf.writestr(candidate, sbuf.getvalue().encode("utf-8"))
        return (
            zbuf.getvalue(),
            "application/zip",
            f"{_safe_filename_stem(self.system_name)}.zip",
        )

    def close(self) -> None:
        """Delete the ephemeral DuckDB staging directory cleanly."""
        shutil.rmtree(self._staging_dir, ignore_errors=True)
