"""Device File Upload Connector (Excel .xlsx/.xls, CSV/TSV, Parquet) with ZDR DuckDB staging."""

from __future__ import annotations

import csv
import io
import re
import shutil
import tempfile
import xml.etree.ElementTree as ET
import zipfile
from collections.abc import AsyncIterator
from datetime import date, datetime
from pathlib import Path
from typing import Any, Literal

import openpyxl
import pyarrow as pa
import pyarrow.parquet as pq
import xlrd
from pydantic import BaseModel

from gtadx.config import RuntimeSettings
from gtadx.connectors.base import WriteOperationResult
from gtadx.engine.duckdb_config import open_duckdb
from gtadx.schema.ir import (
    EntitySchema,
    FieldSchema,
    FieldType,
    ForeignKeyEdge,
    SchemaCatalog,
    SideEffectDescriptor,
)

_EXCEL_ERRORS = {
    "#N/A",
    "#REF!",
    "#DIV/0!",
    "#VALUE!",
    "#NAME?",
    "#NUM!",
    "#NULL!",
    "#GETTING_DATA",
}
_LEADING_ZERO_RE = re.compile(r"^0[0-9]+$")
_INT_RE = re.compile(r"^-?[1-9][0-9]*$|^0$")
_FLOAT_RE = re.compile(r"^-?(?:[0-9]+\.[0-9]+|[0-9]+e[+-]?[0-9]+)$", re.IGNORECASE)


class FileUploadOptions(BaseModel):
    """Ingestion configuration for uploaded spreadsheet/flat files."""

    header_row: int = 1
    auto_detect_header: bool = True
    skip_footer_rows: int = 0
    sheet_names: list[str] | None = None
    delimiter: str | None = None
    sync_mode: Literal["full", "incremental"] = "full"
    watermark_column: str | None = None
    max_upload_bytes: int = 50 * 1024 * 1024


def _decode_text_bytes(payload: bytes) -> tuple[str, str]:
    """Decode text payload across UTF-8 BOM, UTF-16 BOM, UTF-8, cp1252, and Latin-1."""
    if payload.startswith(b"\xef\xbb\xbf"):
        return payload.decode("utf-8-sig").lstrip("\ufeff"), "utf-8-sig"
    if payload.startswith((b"\xff\xfe", b"\xfe\xff")):
        return payload.decode("utf-16").lstrip("\ufeff"), "utf-16"
    for enc in ("utf-8", "cp1252", "latin-1"):
        try:
            text = payload.decode(enc)
            return text.lstrip("\ufeff"), enc
        except UnicodeDecodeError:
            continue
    return payload.decode("latin-1", errors="replace").lstrip("\ufeff"), "latin-1"


def _sniff_delimiter(text: str, ext: str, explicit_delim: str | None) -> str:
    """Detect CSV/TSV delimiter (comma, semicolon, tab, pipe) reliably even with leading banners."""
    if explicit_delim:
        return explicit_delim
    if ext == ".tsv":
        return "\t"
    non_empty_lines = [ln for ln in text.splitlines() if ln.strip()][:20]
    if not non_empty_lines:
        return ","

    candidates = [",", ";", "\t", "|"]
    best_delim = ","
    best_score = -1.0
    for delim in candidates:
        counts = [ln.count(delim) for ln in non_empty_lines if delim in ln]
        if not counts:
            continue
        # Count rows with consistent delimiter splits across body rows
        freq: dict[int, int] = {}
        for c in counts:
            freq[c] = freq.get(c, 0) + 1
        top_count, top_hits = max(freq.items(), key=lambda kv: (kv[1], kv[0]))
        score = (top_hits * 10.0) + min(top_count, 20)
        if score > best_score:
            best_score = score
            best_delim = delim

    if best_score > 0:
        return best_delim
    try:
        dialect = csv.Sniffer().sniff("\n".join(non_empty_lines), delimiters=",;\t|")
        return dialect.delimiter
    except csv.Error:
        return ","


def _looks_like_text_header_row(row: list[Any]) -> bool:
    non_empty = [c for c in row if c is not None and str(c).strip() != ""]
    if len(non_empty) < 2:
        return False
    text_cells = 0
    for cell in non_empty:
        if isinstance(cell, (datetime, date)):
            continue
        s = str(cell).strip()
        if not _INT_RE.match(s) and not _FLOAT_RE.match(s):
            text_cells += 1
    return text_cells >= max(1, (len(non_empty) + 1) // 2)


def _detect_header_row_idx(
    rows: list[list[Any]], *, requested_header_row: int, auto_detect: bool
) -> int:
    """Find 0-based header row index, skipping blank lines and single-cell report banners."""
    if not auto_detect or requested_header_row > 1 or not rows:
        return max(0, requested_header_row - 1)
    scan_limit = min(15, len(rows))
    widths = [
        len([c for c in rows[i] if c is not None and str(c).strip() != ""])
        for i in range(scan_limit)
    ]
    max_width = max(widths) if widths else 0
    if max_width <= 1:
        return 0
    # Preserve row 0 whenever row 0 is already a proper multi-column header table row
    if widths[0] >= max(2, max_width - 1) and _looks_like_text_header_row(rows[0]):
        return 0
    for idx in range(scan_limit):
        if widths[idx] >= max(2, max_width - 1) and _looks_like_text_header_row(rows[idx]):
            return idx
    for idx in range(scan_limit):
        if widths[idx] >= 2:
            return idx
    return 0


def _tokenize_name(name: str) -> list[str]:
    spaced = re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", name).lower()
    return [tok for tok in re.split(r"[^a-z0-9]+", spaced) if tok]


_CONTROL_CHARS_RE = re.compile(r"[\x00-\x1f\x7f]")


def _sanitize_headers(raw_headers: list[Any]) -> list[str]:
    """Trim BOM/whitespace, strip control chars, fill blanks, and disambiguate duplicates."""
    seen: dict[str, int] = {}
    cleaned: list[str] = []
    for idx, raw in enumerate(raw_headers, start=1):
        raw_str = "" if raw is None else str(raw).replace("\ufeff", "")
        base = _CONTROL_CHARS_RE.sub("", raw_str).strip()
        if not base:
            base = f"column_{idx}"
        count = seen.get(base, 0) + 1
        seen[base] = count
        cleaned.append(base if count == 1 else f"{base}_{count}")
    return cleaned


def _normalize_cell(val: Any, *, preserve_str: bool = False) -> tuple[Any, bool]:
    """Normalize Excel formula errors and optional string ID preservation."""
    if val is None:
        return None, False
    if isinstance(val, str):
        stripped = val.strip()
        if stripped.upper() in _EXCEL_ERRORS:
            return None, True
        return val, False
    if preserve_str and isinstance(val, float) and val.is_integer():
        return str(int(val)), False
    if preserve_str:
        return str(val), False
    return val, False


def _infer_column_type(
    values: list[Any], *, force_string: bool = False
) -> FieldType:
    """Infer FieldType while protecting leading-zero numeric IDs from int/float coercion."""
    if force_string:
        return FieldType.STRING
    non_null = [v for v in values if v is not None and v != ""]
    if not non_null:
        return FieldType.STRING

    has_str = any(isinstance(v, str) for v in non_null)
    if any(isinstance(v, str) and _LEADING_ZERO_RE.match(v.strip()) for v in non_null):
        return FieldType.STRING
    if all(isinstance(v, bool) for v in non_null):
        return FieldType.BOOLEAN
    if all(isinstance(v, datetime) for v in non_null):
        return FieldType.TIMESTAMP_UTC
    if all(isinstance(v, date) and not isinstance(v, datetime) for v in non_null):
        return FieldType.DATE
    if all(isinstance(v, int) and not isinstance(v, bool) for v in non_null):
        return FieldType.INT64
    if all(isinstance(v, (int, float)) and not isinstance(v, bool) for v in non_null):
        return FieldType.FLOAT64

    if has_str:
        svals = [str(v).strip() for v in non_null]
        if any(_LEADING_ZERO_RE.match(s) for s in svals):
            return FieldType.STRING
        if all(s.lower() in {"true", "false"} for s in svals):
            return FieldType.BOOLEAN
        if all(_INT_RE.match(s) for s in svals):
            return FieldType.INT64
        if all(_INT_RE.match(s) or _FLOAT_RE.match(s) for s in svals):
            return FieldType.FLOAT64
    return FieldType.STRING


def _coerce_column(values: list[Any], field_type: FieldType) -> list[Any]:
    out: list[Any] = []
    for v in values:
        if v is None or v == "":
            out.append(None)
            continue
        try:
            if field_type == FieldType.STRING:
                if isinstance(v, float) and v.is_integer():
                    out.append(str(int(v)))
                else:
                    out.append(str(v))
            elif field_type == FieldType.INT64:
                out.append(int(float(v)) if isinstance(v, str) else int(v))
            elif field_type == FieldType.FLOAT64:
                out.append(float(v))
            elif field_type == FieldType.BOOLEAN:
                if isinstance(v, bool):
                    out.append(v)
                else:
                    out.append(str(v).strip().lower() in {"1", "true", "yes"})
            elif field_type == FieldType.TIMESTAMP_UTC:
                out.append(v if isinstance(v, datetime) else datetime.fromisoformat(str(v)))
            elif field_type == FieldType.DATE:
                if isinstance(v, datetime):
                    out.append(v.date())
                elif isinstance(v, date):
                    out.append(v)
                else:
                    out.append(date.fromisoformat(str(v)))
            else:
                out.append(str(v))
        except (ValueError, TypeError):
            out.append(str(v) if field_type == FieldType.STRING else None)
    return out


def _arrow_type(ft: FieldType) -> pa.DataType:
    return {
        FieldType.STRING: pa.string(),
        FieldType.INT64: pa.int64(),
        FieldType.FLOAT64: pa.float64(),
        FieldType.BOOLEAN: pa.bool_(),
        FieldType.TIMESTAMP_UTC: pa.timestamp("us", tz="UTC"),
        FieldType.DATE: pa.date32(),
        FieldType.JSON: pa.string(),
        FieldType.BINARY: pa.binary(),
    }.get(ft, pa.string())


class FileUploadConnector:
    """ProtocolConnector backed by an ephemeral Zero-Data-Retention DuckDB staging database."""

    def __init__(
        self,
        *,
        filename: str,
        payload: bytes,
        system_name: str = "file_upload",
        options: FileUploadOptions | None = None,
    ) -> None:
        self.filename = filename
        self.system_name = system_name
        self.options = options or FileUploadOptions()
        if len(payload) > self.options.max_upload_bytes:
            raise ValueError(
                f"Upload {filename!r} ({len(payload)} bytes) exceeds max_upload_bytes "
                f"({self.options.max_upload_bytes})"
            )
        cfg = RuntimeSettings.from_env()
        cfg.temp_dir.mkdir(parents=True, exist_ok=True)
        self._staging_dir = Path(tempfile.mkdtemp(prefix="gtadx_upload_", dir=cfg.temp_dir))
        self._db_path = self._staging_dir / "staging.duckdb"
        self._table_map: dict[str, str] = {}
        self._diagnostics: dict[str, Any] = {
            "filename": filename,
            "formula_errors_coerced": 0,
            "sheets": {},
            "detected_header_row": self.options.header_row,
            "detected_delimiter": self.options.delimiter,
            "detected_encoding": None,
            "sync_mode": self.options.sync_mode,
            "watermark_column": self.options.watermark_column,
        }
        try:
            self._catalog: SchemaCatalog = self._ingest(filename, payload)
        except Exception:
            self.close()
            raise

    def _safe_table_name(self, entity_name: str, idx: int) -> str:
        slug = re.sub(r"[^A-Za-z0-9_]", "_", entity_name).strip("_") or f"sheet_{idx}"
        return f"stg_{idx}_{slug}"

    def _stage_rows(
        self,
        *,
        entity_name: str,
        headers: list[str],
        raw_rows: list[list[Any]],
        force_text_cols: set[int] | None = None,
        idx: int,
    ) -> EntitySchema:
        force_cols = force_text_cols or set()
        col_values: list[list[Any]] = [[] for _ in headers]
        formula_errs = 0
        for row in raw_rows:
            for c_idx in range(len(headers)):
                raw_val = row[c_idx] if c_idx < len(row) else None
                norm_val, was_err = _normalize_cell(raw_val, preserve_str=c_idx in force_cols)
                if was_err:
                    formula_errs += 1
                col_values[c_idx].append(norm_val)

        self._diagnostics["formula_errors_coerced"] += formula_errs

        field_types: list[FieldType] = [
            _infer_column_type(col_values[i], force_string=i in force_cols)
            for i in range(len(headers))
        ]
        arrays: dict[str, pa.Array] = {}
        fields: list[FieldSchema] = []

        # Determine candidate PK (prefer non-null unique *_id / *_pk / id column)
        pk_name: str | None = None
        for i, h in enumerate(headers):
            vals = col_values[i]
            non_null = [v for v in vals if v is not None and v != ""]
            low = h.lower()
            is_id_name = bool(re.search(r"(?:^|[\s_\-])(?:id|pk|code|key)$", low))
            if (
                is_id_name
                and len(non_null) == len(raw_rows)
                and len(set(non_null)) == len(raw_rows)
            ):
                pk_name = h
                break

        needs_synthetic_pk = pk_name is None
        if needs_synthetic_pk:
            pk_name = "__row_id"
            row_ids = list(range(1, len(raw_rows) + 1))
            arrays["__row_id"] = pa.array(row_ids, type=pa.int64())
            fields.append(
                FieldSchema(
                    name="__row_id",
                    field_type=FieldType.INT64,
                    nullable=False,
                    is_primary_key=True,
                    read_only=True,
                )
            )

        for i, h in enumerate(headers):
            ft = field_types[i]
            coerced = _coerce_column(col_values[i], ft)
            # If coercion turned non-null text mixed values into None, fall back cleanly to STRING
            if ft != FieldType.STRING and any(
                orig is not None and orig != "" and c is None
                for orig, c in zip(col_values[i], coerced, strict=False)
            ):
                ft = FieldType.STRING
                coerced = _coerce_column(col_values[i], FieldType.STRING)

            arrays[h] = pa.array(coerced, type=_arrow_type(ft))
            nullable = any(v is None for v in coerced)
            is_pk = h == pk_name
            fields.append(
                FieldSchema(
                    name=h,
                    field_type=ft,
                    nullable=False if is_pk else nullable,
                    is_primary_key=is_pk,
                    is_natural_key=is_pk and not needs_synthetic_pk,
                )
            )

        table = pa.table(arrays)
        duck_table = self._safe_table_name(entity_name, idx)
        self._table_map[entity_name] = duck_table
        con = open_duckdb(self._db_path)
        try:
            con.register("_upload_arrow", table)
            con.execute(f'CREATE OR REPLACE TABLE "{duck_table}" AS SELECT * FROM _upload_arrow')
        finally:
            con.close()

        self._diagnostics["sheets"][entity_name] = {
            "row_count": len(raw_rows),
            "columns": headers,
            "formula_errors_coerced": formula_errs,
            "primary_key": pk_name,
        }
        return EntitySchema(
            name=entity_name,
            primary_key=pk_name,
            natural_keys=[pk_name] if not needs_synthetic_pk else [],
            fields=fields,
            supports_patch=False,
            supports_delete=False,
            supports_upsert=False,
        )

    def _ingest(self, filename: str, payload: bytes) -> SchemaCatalog:
        ext = Path(filename).suffix.lower()
        entities: dict[str, EntitySchema] = {}
        footer_skip = max(0, self.options.skip_footer_rows)

        if ext in {".xlsx", ".xlsm"}:
            try:
                wb = openpyxl.load_workbook(io.BytesIO(payload), read_only=True, data_only=True)
            except (
                zipfile.BadZipFile,
                KeyError,
                OSError,
                EOFError,
                ET.ParseError,
                ValueError,
            ) as exc:
                raise ValueError(
                    f"Could not read {Path(filename).name!r} as a valid Excel workbook. "
                    "Please confirm the file is a valid .xlsx or .xlsm file and not corrupted."
                ) from exc
            try:
                allowed = set(self.options.sheet_names) if self.options.sheet_names else None
                for s_idx, sheet_name in enumerate(wb.sheetnames, start=1):
                    if allowed is not None and sheet_name not in allowed:
                        continue
                    ws = wb[sheet_name]
                    raw_all_rows: list[list[Any]] = []
                    raw_cells_rows: list[list[Any]] = []
                    for row_cells in ws.iter_rows(values_only=False):
                        cell_list = list(row_cells)
                        raw_cells_rows.append(cell_list)
                        raw_all_rows.append([cell.value for cell in cell_list])
                    sheet_h_idx = _detect_header_row_idx(
                        raw_all_rows,
                        requested_header_row=self.options.header_row,
                        auto_detect=self.options.auto_detect_header,
                    )
                    if s_idx == 1 or len(entities) == 0:
                        self._diagnostics["detected_header_row"] = sheet_h_idx + 1
                    force_text_cols: set[int] = set()
                    for r_num, cell_list in enumerate(raw_cells_rows):
                        for c_num, cell in enumerate(cell_list):
                            if cell.number_format == "@" and r_num > sheet_h_idx:
                                force_text_cols.add(c_num)
                            if (
                                r_num > sheet_h_idx
                                and isinstance(cell.value, str)
                                and _LEADING_ZERO_RE.match(cell.value.strip())
                            ):
                                force_text_cols.add(c_num)
                    if sheet_h_idx >= len(raw_all_rows):
                        continue
                    headers = _sanitize_headers(raw_all_rows[sheet_h_idx])
                    body = raw_all_rows[sheet_h_idx + 1 :]
                    if footer_skip > 0:
                        body = body[:-footer_skip] if footer_skip < len(body) else []
                    body = [
                        r for r in body if any(v is not None and str(v).strip() != "" for v in r)
                    ]
                    entities[sheet_name] = self._stage_rows(
                        entity_name=sheet_name,
                        headers=headers,
                        raw_rows=body,
                        force_text_cols=force_text_cols,
                        idx=s_idx,
                    )
                    self._diagnostics["sheets"][sheet_name]["header_row"] = sheet_h_idx + 1
            except (zipfile.BadZipFile, KeyError, OSError, EOFError, ET.ParseError) as exc:
                raise ValueError(
                    f"Could not read {Path(filename).name!r} as a valid Excel workbook. "
                    "Please confirm the file is not corrupted."
                ) from exc
            finally:
                wb.close()

        elif ext == ".xls":
            try:
                book = xlrd.open_workbook(file_contents=payload)
            except (xlrd.XLRDError, ValueError, OSError, EOFError) as exc:
                raise ValueError(
                    f"Could not read {Path(filename).name!r} as a valid legacy Excel (.xls) file."
                ) from exc
            allowed = set(self.options.sheet_names) if self.options.sheet_names else None
            for s_idx in range(book.nsheets):
                sh = book.sheet_by_index(s_idx)
                if allowed is not None and sh.name not in allowed:
                    continue
                xls_preview = [sh.row_values(r) for r in range(min(15, sh.nrows))]
                sheet_h_idx = _detect_header_row_idx(
                    xls_preview,
                    requested_header_row=self.options.header_row,
                    auto_detect=self.options.auto_detect_header,
                )
                if s_idx == 0 or len(entities) == 0:
                    self._diagnostics["detected_header_row"] = sheet_h_idx + 1
                if sheet_h_idx >= sh.nrows:
                    continue
                headers = _sanitize_headers(sh.row_values(sheet_h_idx))
                end_row = sh.nrows - footer_skip if footer_skip > 0 else sh.nrows
                body: list[list[Any]] = []
                force_text_cols = set()
                for r in range(sheet_h_idx + 1, max(sheet_h_idx + 1, end_row)):
                    row_vals = []
                    for c in range(sh.ncols):
                        ctype = sh.cell_type(r, c)
                        val = sh.cell_value(r, c)
                        if ctype == xlrd.XL_CELL_DATE:
                            val = xlrd.xldate_as_datetime(val, book.datemode)
                        elif ctype == xlrd.XL_CELL_ERROR:
                            val = "#VALUE!"
                        elif (
                            ctype == xlrd.XL_CELL_TEXT
                            and _LEADING_ZERO_RE.match(str(val).strip())
                        ):
                            force_text_cols.add(c)
                        row_vals.append(val)
                    if any(v is not None and str(v).strip() != "" for v in row_vals):
                        body.append(row_vals)
                entities[sh.name] = self._stage_rows(
                    entity_name=sh.name,
                    headers=headers,
                    raw_rows=body,
                    force_text_cols=force_text_cols,
                    idx=s_idx + 1,
                )
                self._diagnostics["sheets"][sh.name]["header_row"] = sheet_h_idx + 1

        elif ext in {".csv", ".tsv", ".txt"}:
            text, encoding_used = _decode_text_bytes(payload)
            delim = _sniff_delimiter(text, ext, self.options.delimiter)
            self._diagnostics["detected_encoding"] = encoding_used
            self._diagnostics["detected_delimiter"] = delim
            parsed_rows = list(csv.reader(io.StringIO(text), delimiter=delim))
            csv_h_idx = _detect_header_row_idx(
                parsed_rows,
                requested_header_row=self.options.header_row,
                auto_detect=self.options.auto_detect_header,
            )
            self._diagnostics["detected_header_row"] = csv_h_idx + 1
            if csv_h_idx < len(parsed_rows):
                headers = _sanitize_headers(parsed_rows[csv_h_idx])
                body = parsed_rows[csv_h_idx + 1 :]
                if footer_skip > 0:
                    body = body[:-footer_skip] if footer_skip < len(body) else []
                body = [r for r in body if any(str(v).strip() != "" for v in r)]
                entity_name = Path(filename).stem or "uploaded_csv"
                entities[entity_name] = self._stage_rows(
                    entity_name=entity_name,
                    headers=headers,
                    raw_rows=body,
                    idx=1,
                )
                self._diagnostics["sheets"][entity_name]["header_row"] = csv_h_idx + 1

        elif ext == ".parquet":
            try:
                table = pq.read_table(io.BytesIO(payload))
            except (pa.ArrowInvalid, pa.ArrowIOError, OSError, ValueError) as exc:
                raise ValueError(
                    f"Could not read {Path(filename).name!r} as a valid Parquet file."
                ) from exc
            entity_name = Path(filename).stem or "uploaded_parquet"
            raw_dicts = table.to_pylist()
            headers = _sanitize_headers(table.column_names)
            raw_rows = [[row.get(col) for col in table.column_names] for row in raw_dicts]
            entities[entity_name] = self._stage_rows(
                entity_name=entity_name,
                headers=headers,
                raw_rows=raw_rows,
                idx=1,
            )
        else:
            raise ValueError(
                f"Unsupported file extension {ext!r}; supported formats: "
                ".xlsx, .xlsm, .xls, .csv, .tsv, .parquet"
            )

        if not entities:
            raise ValueError(f"No readable sheets or header rows found in {filename!r}")

        self._infer_cross_sheet_fks(entities)
        return SchemaCatalog(
            system_name=self.system_name, protocol="file_upload", entities=entities
        )

    @staticmethod
    def _infer_cross_sheet_fks(entities: dict[str, EntitySchema]) -> None:
        if len(entities) <= 1:
            return
        pk_lookup: list[tuple[str, str, set[str]]] = []
        for ent_name, ent in entities.items():
            if ent.primary_key == "__row_id":
                continue
            tokens = set(_tokenize_name(ent_name))
            pk_lookup.append((ent_name, ent.primary_key, tokens))

        for src_name, src_ent in entities.items():
            existing = {(fk.source_field, fk.target_entity) for fk in src_ent.foreign_keys}
            for fld in src_ent.fields:
                if fld.is_primary_key:
                    continue
                f_low = fld.name.lower()
                f_tokens = set(_tokenize_name(fld.name))
                for tgt_name, tgt_pk, tgt_tokens in pk_lookup:
                    if tgt_name == src_name:
                        continue
                    same_pk = f_low == tgt_pk.lower()
                    token_fk = bool(tgt_tokens & f_tokens) and bool(
                        f_tokens & {"id", "pk", "code", "key", "ref", "fk"}
                    )
                    if (same_pk or token_fk) and (fld.name, tgt_name) not in existing:
                        src_ent.foreign_keys.append(
                            ForeignKeyEdge(
                                source_entity=src_name,
                                source_field=fld.name,
                                target_entity=tgt_name,
                                target_field=tgt_pk,
                                nullable=True,
                            )
                        )
                        existing.add((fld.name, tgt_name))

    def diagnostics(self) -> dict[str, Any]:
        """Return safe structural diagnostics for the staged upload (no raw rows)."""
        return dict(self._diagnostics)

    async def discover_schema(self) -> SchemaCatalog:
        return self._catalog.model_copy(deep=True)

    async def inspect_side_effects(self) -> list[SideEffectDescriptor]:
        effects: list[SideEffectDescriptor] = []
        if self._diagnostics["formula_errors_coerced"] > 0:
            effects.append(
                SideEffectDescriptor(
                    kind="validation_rule",
                    name="excel_formula_errors_coerced",
                    entity=self.filename,
                    blocking=False,
                    severity="medium",
                    description=(
                        f"{self._diagnostics['formula_errors_coerced']} Excel formula error "
                        "cell(s) coerced cleanly to NULL during staging."
                    ),
                )
            )
        return effects

    async def read_batches(
        self,
        entity: str,
        *,
        batch_size: int = 1000,
        watermark_column: str | None = None,
        since_value: Any = None,
        max_rows: int | None = None,
    ) -> AsyncIterator[pa.Table]:
        duck_table = self._table_map.get(entity)
        if duck_table is None:
            raise KeyError(f"Entity {entity!r} not found in upload {self.filename!r}")
        wm_col = watermark_column or (
            self.options.watermark_column if self.options.sync_mode == "incremental" else None
        )
        if wm_col and since_value is not None:
            valid_fields = {f.name for f in self._catalog.entities[entity].fields}
            if wm_col not in valid_fields:
                raise ValueError(f"Unknown watermark column {wm_col!r} for entity {entity!r}")
        offset = 0
        cap = max(1, int(max_rows)) if max_rows is not None else None
        yielded = 0
        while True:
            step = min(batch_size, cap - yielded) if cap is not None else batch_size
            if step <= 0:
                break
            con = open_duckdb(self._db_path, read_only=True)
            try:
                if wm_col and since_value is not None:
                    safe_col = wm_col.replace('"', '""')
                    tbl = con.sql(
                        f'SELECT * FROM "{duck_table}" WHERE "{safe_col}" > ? '
                        "LIMIT ? OFFSET ?",
                        params=[since_value, step, offset],
                    ).to_arrow_table()
                else:
                    tbl = con.sql(
                        f'SELECT * FROM "{duck_table}" LIMIT ? OFFSET ?',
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

    def sample_rows(self, entity: str, *, limit: int = 10) -> list[dict[str, Any]]:
        """Read up to `limit` sample rows directly from staged DuckDB."""
        duck_table = self._table_map.get(entity)
        if duck_table is None:
            raise KeyError(f"Entity {entity!r} not found in upload {self.filename!r}")
        con = open_duckdb(self._db_path, read_only=True)
        try:
            tbl = con.sql(
                f'SELECT * FROM "{duck_table}" LIMIT ?',
                params=[max(1, limit)],
            ).to_arrow_table()
            return tbl.to_pylist()
        finally:
            con.close()

    async def write_batch(
        self,
        entity: str,
        batch: pa.Table,
        *,
        mode: Literal["insert", "patch"],
        id_field: str = "id",
        source_id_field: str = "__source_id",
    ) -> list[WriteOperationResult]:
        raise NotImplementedError("FileUploadConnector is a source ingestion connector only")

    async def compensate(
        self,
        entity: str,
        *,
        action: Literal["delete", "patch_null"],
        target_id: str,
        patch_fields: dict[str, Any] | None = None,
    ) -> None:
        raise NotImplementedError("FileUploadConnector does not support target compensation")

    def close(self) -> None:
        """Delete the ephemeral ZDR DuckDB staging directory cleanly."""
        shutil.rmtree(self._staging_dir, ignore_errors=True)
