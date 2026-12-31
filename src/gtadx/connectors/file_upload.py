"""Device File Upload Connector (Excel .xlsx/.xls, CSV/TSV, Parquet) with ZDR DuckDB staging."""

from __future__ import annotations

import asyncio
import codecs
import csv
import io
import re
import shutil
import tempfile
import threading
import xml.etree.ElementTree as ET
import zipfile
from collections.abc import AsyncIterator
from datetime import date, datetime
from pathlib import Path
from typing import Any, Literal

import duckdb
import openpyxl
import pyarrow as pa
import xlrd
from pydantic import BaseModel

from gtadx.config import RuntimeSettings
from gtadx.connectors.base import WriteOperationResult
from gtadx.engine.duckdb_config import open_duckdb
from gtadx.schema.arrow_codec import exact_text, source_identities, source_scalar
from gtadx.schema.ir import (
    EntitySchema,
    FieldSchema,
    FieldType,
    ForeignKeyEdge,
    SchemaCatalog,
    SideEffectDescriptor,
)
from gtadx.strict_json import exact_fields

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


def _infer_column_type(values: list[Any], *, force_string: bool = False) -> FieldType:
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
                number = int(v)
                out.append(number if -(1 << 63) <= number < (1 << 63) else None)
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
        self._invalid: dict[str, dict[str, str]] = {}
        self._lexical: dict[str, dict[str, str]] = {}
        self._lock = threading.RLock()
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

        masks = self._invalid[entity_name] = {}
        lexical = self._lexical[entity_name] = {}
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
            # Keep the identity loss mask independent from financial reads.
            invalid = []
            for row, value in zip(raw_rows, coerced, strict=True):
                raw = row[i] if i < len(row) else None
                invalid.append(raw is not None and (
                    value is None or source_scalar(raw, arrays[h].type) != value
                ))
            if any(invalid):
                marker = f"__gtadx_loss_{i}"
                if marker in {h.lower() for h in headers}:
                    raise ValueError("Reserved upload metadata column")
                masks[h] = marker
                arrays[marker] = pa.array(invalid)
                # Numeric inference can lose the exact text in a mixed column.
                # Only original text and integers can supply that evidence.
                if ft != FieldType.STRING and any(
                    lost and type(row[i]) in (str, int)
                    for lost, row in zip(invalid, raw_rows, strict=True)
                ):
                    hidden = f"__gtadx_lexical_{i}"
                    if hidden in {name.lower() for name in headers}:
                        raise ValueError("Reserved upload metadata column")
                    lexical[h] = hidden
                    arrays[hidden] = pa.array([
                        exact_text(row[i]) if value is not None else None
                        for row, value in zip(raw_rows, col_values[i], strict=True)
                    ], type=pa.string())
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
                        elif ctype == xlrd.XL_CELL_BOOLEAN:
                            val = bool(val)
                        elif ctype == xlrd.XL_CELL_TEXT and _LEADING_ZERO_RE.match(
                            str(val).strip()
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
            self._ingest_csv_duckdb(filename, payload, ext, entities, footer_skip=footer_skip)

        elif ext == ".parquet":
            self._ingest_parquet_duckdb(filename, payload, entities, footer_skip=footer_skip)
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

    def _ingest_csv_duckdb(
        self,
        filename: str,
        payload: bytes,
        ext: str,
        entities: dict[str, EntitySchema],
        *,
        footer_skip: int,
    ) -> None:
        """Stream CSV/TSV bytes straight into DuckDB via read_csv without Python row buffering."""
        sample_limit = min(len(payload), 131_072)
        sample_text, encoding_used = _decode_text_bytes(payload[:sample_limit])
        delim = _sniff_delimiter(sample_text, ext, self.options.delimiter)
        self._diagnostics["detected_encoding"] = encoding_used
        self._diagnostics["detected_delimiter"] = delim

        preview_rows = list(csv.reader(io.StringIO(sample_text), delimiter=delim))[:20]
        csv_h_idx = _detect_header_row_idx(
            preview_rows,
            requested_header_row=self.options.header_row,
            auto_detect=self.options.auto_detect_header,
        )
        self._diagnostics["detected_header_row"] = csv_h_idx + 1
        if csv_h_idx >= len(preview_rows):
            return

        raw_headers = preview_rows[csv_h_idx]
        headers = _sanitize_headers(raw_headers)
        entity_name = Path(filename).stem or "uploaded_csv"

        header_buf = io.StringIO()
        csv.writer(header_buf, delimiter=delim, lineterminator="\n").writerow(headers)
        clean_header_bytes = header_buf.getvalue().encode("utf-8")

        tmp_csv = self._staging_dir / "ingest_source.csv"
        has_body_data = False
        if encoding_used in {"utf-8", "utf-8-sig"}:
            bom_offset = 3 if payload.startswith(b"\xef\xbb\xbf") else 0
            # Locate end of header line csv_h_idx using csv.reader on UTF-8 prefix if needed
            pos = bom_offset
            for _ in range(csv_h_idx + 1):
                nl_idx = payload.find(b"\n", pos)
                if nl_idx == -1:
                    pos = len(payload)
                    break
                pos = nl_idx + 1
            remaining_view = memoryview(payload)[pos:]
            has_body_data = len(remaining_view) > 0 and any(
                b not in b" \t\r\n" for b in payload[pos : min(len(payload), pos + 4096)]
            )
            if has_body_data:
                with tmp_csv.open("wb") as fout:
                    fout.write(clean_header_bytes)
                    chunk_bytes = 4 * 1024 * 1024
                    for start in range(0, len(remaining_view), chunk_bytes):
                        fout.write(remaining_view[start : start + chunk_bytes])
        else:
            # Incremental streaming transcode to UTF-8 temp file without full string decode
            py_enc = "utf-16" if encoding_used == "utf-16" else encoding_used
            decoder = codecs.getincrementaldecoder(py_enc)(errors="replace")
            bom_skip = 2 if payload.startswith((b"\xff\xfe", b"\xfe\xff")) else 0
            raw_buf = memoryview(payload)[bom_skip:]
            newline_target = csv_h_idx + 1
            skipped = 0
            carry = ""
            with tmp_csv.open("wb") as fout:
                fout.write(clean_header_bytes)
                chunk_bytes = 1024 * 1024
                for start in range(0, len(raw_buf), chunk_bytes):
                    piece = bytes(raw_buf[start : start + chunk_bytes])
                    is_final = start + chunk_bytes >= len(raw_buf)
                    txt = carry + decoder.decode(piece, final=is_final)
                    carry = ""
                    if skipped < newline_target:
                        lines = txt.splitlines(keepends=True)
                        for idx_l, ln in enumerate(lines):
                            if not ln.endswith(("\n", "\r")) and not is_final:
                                carry = "".join(lines[idx_l:])
                                break
                            skipped += 1
                            if skipped == newline_target:
                                rest = "".join(lines[idx_l + 1 :])
                                if rest:
                                    if rest.strip():
                                        has_body_data = True
                                    fout.write(rest.encode("utf-8"))
                                break
                    else:
                        if txt:
                            if not has_body_data and txt.strip():
                                has_body_data = True
                            fout.write(txt.encode("utf-8"))

        if not has_body_data:
            entities[entity_name] = self._stage_rows(
                entity_name=entity_name,
                headers=headers,
                raw_rows=[],
                idx=1,
            )
            self._diagnostics["sheets"][entity_name]["header_row"] = csv_h_idx + 1
            return

        con = open_duckdb(self._db_path)
        try:
            raw_tbl = "_m7_raw_csv"
            con.execute(
                f'CREATE OR REPLACE TABLE "{raw_tbl}" AS '
                "SELECT * FROM read_csv(?, header=True, sep=?, quote='\"', escape='\"', "
                "all_varchar=True, force_not_null=?, null_padding=True, strict_mode=False, "
                "normalize_names=False)",
                [str(tmp_csv), delim, headers],
            )
            entities[entity_name] = self._finalize_duckdb_table(
                con=con,
                raw_table=raw_tbl,
                entity_name=entity_name,
                headers=headers,
                idx=1,
                footer_skip=footer_skip,
            )
            self._diagnostics["sheets"][entity_name]["header_row"] = csv_h_idx + 1
        finally:
            con.execute('DROP TABLE IF EXISTS "_m7_raw_csv"')
            con.close()
            tmp_csv.unlink(missing_ok=True)

    def _ingest_parquet_duckdb(
        self,
        filename: str,
        payload: bytes,
        entities: dict[str, EntitySchema],
        *,
        footer_skip: int,
    ) -> None:
        """Ingest Parquet payload directly through DuckDB read_parquet without Python buffering."""
        tmp_pq = self._staging_dir / "ingest_source.parquet"
        entity_name = Path(filename).stem or "uploaded_parquet"
        con: duckdb.DuckDBPyConnection | None = None
        try:
            with tmp_pq.open("wb") as fout:
                fout.write(payload)
            con = open_duckdb(self._db_path)
            try:
                raw_tbl = "_m7_raw_pq"
                con.execute(
                    f'CREATE OR REPLACE TABLE "{raw_tbl}" AS SELECT * FROM read_parquet(?)',
                    [str(tmp_pq)],
                )
            except duckdb.Error as exc:
                raise ValueError(
                    f"Could not read {Path(filename).name!r} as a valid Parquet file."
                ) from exc
            info_rows = con.execute(f'PRAGMA table_info("{raw_tbl}")').fetchall()
            raw_cols = [str(r[1]) for r in info_rows]
            orig_types = {str(r[1]): str(r[2]).upper() for r in info_rows}
            headers = _sanitize_headers(raw_cols)
            if headers != raw_cols:
                rename_sql = ", ".join(
                    f'"{rc.replace(chr(34), chr(34) * 2)}" AS "{hc.replace(chr(34), chr(34) * 2)}"'
                    for rc, hc in zip(raw_cols, headers, strict=True)
                )
                con.execute(
                    f'CREATE OR REPLACE TABLE "_m7_raw_pq2" AS SELECT {rename_sql} FROM "{raw_tbl}"'
                )
                con.execute(f'DROP TABLE "{raw_tbl}"')
                con.execute('ALTER TABLE "_m7_raw_pq2" RENAME TO "_m7_raw_pq"')
                orig_types = {hc: orig_types[rc] for rc, hc in zip(raw_cols, headers, strict=True)}
            entities[entity_name] = self._finalize_duckdb_table(
                con=con,
                raw_table=raw_tbl,
                entity_name=entity_name,
                headers=headers,
                idx=1,
                footer_skip=footer_skip,
                orig_types=orig_types,
            )
        finally:
            if con is not None:
                con.execute('DROP TABLE IF EXISTS "_m7_raw_pq"')
                con.close()
            tmp_pq.unlink(missing_ok=True)

    def _finalize_duckdb_table(
        self,
        *,
        con: duckdb.DuckDBPyConnection,
        raw_table: str,
        entity_name: str,
        headers: list[str],
        idx: int,
        footer_skip: int,
        orig_types: dict[str, str] | None = None,
    ) -> EntitySchema:
        """Profile column types, guard leading zeros, assign PK, and finalize DuckDB table."""

        def _q(name: str) -> str:
            return f'"{name.replace(chr(34), chr(34) * 2)}"'

        raw_info = con.execute(f"PRAGMA table_info({_q(raw_table)})").fetchall()
        actual_cols = [str(r[1]) for r in raw_info]
        # Align active columns to headers present in table (positional rename fallback)
        if actual_cols == headers:
            col_pairs = [(c, c) for c in headers]
        elif orig_types and len(actual_cols) >= len(headers):
            col_pairs = [(c, c) for c in actual_cols[: len(headers)]]
        elif len(actual_cols) >= len(headers):
            col_pairs = list(zip(actual_cols[: len(headers)], headers, strict=True))
        else:
            col_pairs = [(c, c) for c in actual_cols]
        cols = [tgt for _src, tgt in col_pairs]

        # Drop trailing footer_skip raw rows, then drop completely empty rows
        if footer_skip > 0:
            total_raw_rows = con.execute(f"SELECT COUNT(*) FROM {_q(raw_table)}").fetchall()
            total_raw = int(total_raw_rows[0][0]) if total_raw_rows else 0
            keep_n = max(0, total_raw - footer_skip)
            con.execute(
                f"CREATE OR REPLACE TEMP TABLE _m7_f1 AS "
                f"SELECT * EXCLUDE (__rn) FROM "
                f"(SELECT *, ROW_NUMBER() OVER () AS __rn FROM {_q(raw_table)}) "
                f"WHERE __rn <= {keep_n}"
            )
            work_tbl = "_m7_f1"
        else:
            work_tbl = raw_table

        if col_pairs:
            non_empty_pred = " OR ".join(
                f"({_q(src)} IS NOT NULL AND TRIM(CAST({_q(src)} AS VARCHAR)) <> '')"
                for src, _tgt in col_pairs
            )
            con.execute(
                f"CREATE OR REPLACE TEMP TABLE _m7_f2 AS "
                f"SELECT * FROM {_q(work_tbl)} WHERE {non_empty_pred}"
            )
        else:
            con.execute(
                f"CREATE OR REPLACE TEMP TABLE _m7_f2 AS SELECT * FROM {_q(work_tbl)} WHERE FALSE"
            )

        err_literals = ", ".join(f"'{e}'" for e in sorted(_EXCEL_ERRORS))
        err_sum_exprs = [
            f"SUM(CASE WHEN UPPER(TRIM(CAST({_q(src)} AS VARCHAR))) "
            f"IN ({err_literals}) THEN 1 ELSE 0 END)"
            for src, _tgt in col_pairs
        ]
        err_rows = (
            con.execute(f"SELECT {' + '.join(err_sum_exprs)} FROM _m7_f2").fetchall()
            if col_pairs
            else [(0,)]
        )
        err_row = err_rows[0] if err_rows else (0,)
        formula_errs = int(err_row[0] or 0) if err_row else 0
        self._diagnostics["formula_errors_coerced"] += formula_errs

        clean_proj = [
            f"CASE WHEN UPPER(TRIM(CAST({_q(src)} AS VARCHAR))) IN ({err_literals}) "
            f"THEN NULL ELSE {_q(src)} END AS {_q(tgt)}"
            if (not orig_types or "VARCHAR" in orig_types.get(tgt, "VARCHAR"))
            else f"{_q(src)} AS {_q(tgt)}"
            for src, tgt in col_pairs
        ]
        masks = self._invalid[entity_name] = {}
        for i, (src, tgt) in enumerate(col_pairs):
            if (orig_types or {}).get(tgt, "VARCHAR") != "VARCHAR":
                continue
            marker = f"__gtadx_loss_{i}"
            if marker in {c.lower() for c in cols}:
                raise ValueError("Reserved upload metadata column")
            masks[tgt] = marker
            clean_proj.append(
                f"COALESCE(UPPER(TRIM({_q(src)})) IN ({err_literals}) OR {_q(src)} = '', "
                f"FALSE) AS {_q(marker)}"
            )
        if clean_proj:
            con.execute(
                f"CREATE OR REPLACE TEMP TABLE _m7_clean AS "
                f"SELECT {', '.join(clean_proj)} FROM _m7_f2"
            )
        else:
            con.execute("CREATE OR REPLACE TEMP TABLE _m7_clean AS SELECT * FROM _m7_f2")

        total_rows_res = con.execute("SELECT COUNT(*) FROM _m7_clean").fetchall()
        total_rows = int(total_rows_res[0][0]) if total_rows_res else 0
        pk_candidates: set[str] = set()
        for c in cols:
            if re.search(r"(?:^|[\s_\-])(?:id|pk|code|key)$", c.lower()):
                pk_candidates.add(c)

        agg_parts: list[str] = []
        for i, c in enumerate(cols):
            cq = _q(c)
            vs = f"TRIM(CAST({cq} AS VARCHAR))"
            ne = f"({cq} IS NOT NULL AND {vs} <> '')"
            agg_parts.append(f"SUM(CASE WHEN {ne} THEN 1 ELSE 0 END) AS c{i}_ne")
            agg_parts.append(
                f"SUM(CASE WHEN {ne} AND regexp_matches({vs}, '^0[0-9]+$') "
                "THEN 1 ELSE 0 END) AS c{i}_lz".format(i=i)
            )
            agg_parts.append(
                f"SUM(CASE WHEN {ne} AND regexp_matches(LOWER({vs}), '^(true|false)$') "
                f"THEN 1 ELSE 0 END) AS c{i}_bool"
            )
            agg_parts.append(
                f"SUM(CASE WHEN {ne} AND regexp_matches({vs}, '^-?(?:[1-9][0-9]*|0)$') "
                f"AND TRY_CAST({vs} AS BIGINT) IS NOT NULL THEN 1 ELSE 0 END) AS c{i}_int"
            )
            agg_parts.append(
                f"SUM(CASE WHEN {ne} AND ("
                f"regexp_matches({vs}, '^-?(?:[1-9][0-9]*|0)$') OR "
                f"regexp_matches({vs}, '^-?(?:[0-9]+\\.[0-9]+|[0-9]+e[+-]?[0-9]+)$', 'i')"
                f") AND TRY_CAST({vs} AS DOUBLE) IS NOT NULL THEN 1 ELSE 0 END) AS c{i}_flt"
            )
            if c in pk_candidates:
                agg_parts.append(f"COUNT(DISTINCT NULLIF({vs}, '')) AS c{i}_dist")
            else:
                agg_parts.append(f"0 AS c{i}_dist")

        stats_rows = (
            con.execute(f"SELECT {', '.join(agg_parts)} FROM _m7_clean").fetchall()
            if cols and total_rows > 0
            else []
        )
        stats_row = stats_rows[0] if stats_rows else ()

        field_types: list[FieldType] = []
        non_empty_counts: list[int] = []
        distinct_counts: list[int] = []
        for i, c in enumerate(cols):
            base = i * 6
            ne_cnt = int(stats_row[base] or 0) if stats_row else 0
            lz_cnt = int(stats_row[base + 1] or 0) if stats_row else 0
            bool_cnt = int(stats_row[base + 2] or 0) if stats_row else 0
            int_cnt = int(stats_row[base + 3] or 0) if stats_row else 0
            flt_cnt = int(stats_row[base + 4] or 0) if stats_row else 0
            dist_cnt = int(stats_row[base + 5] or 0) if stats_row else 0
            non_empty_counts.append(ne_cnt)
            distinct_counts.append(dist_cnt)

            dtype = (orig_types or {}).get(c, "VARCHAR")
            if lz_cnt > 0:
                field_types.append(FieldType.STRING)
            elif dtype != "VARCHAR":
                if "BOOL" in dtype:
                    field_types.append(FieldType.BOOLEAN)
                elif "BIGINT" in dtype or "INT" in dtype or "HUGEINT" in dtype:
                    field_types.append(FieldType.INT64)
                elif "DOUBLE" in dtype or "FLOAT" in dtype or "DECIMAL" in dtype:
                    field_types.append(FieldType.FLOAT64)
                elif "TIMESTAMP" in dtype:
                    field_types.append(FieldType.TIMESTAMP_UTC)
                elif "DATE" in dtype:
                    field_types.append(FieldType.DATE)
                else:
                    field_types.append(FieldType.STRING)
            elif ne_cnt == 0:
                field_types.append(FieldType.STRING)
            elif bool_cnt == ne_cnt:
                field_types.append(FieldType.BOOLEAN)
            elif int_cnt == ne_cnt:
                field_types.append(FieldType.INT64)
            elif flt_cnt == ne_cnt:
                field_types.append(FieldType.FLOAT64)
            else:
                field_types.append(FieldType.STRING)

        pk_name: str | None = None
        if total_rows > 0:
            for i, c in enumerate(cols):
                if (
                    c in pk_candidates
                    and non_empty_counts[i] == total_rows
                    and distinct_counts[i] == total_rows
                ):
                    pk_name = c
                    break
        needs_synthetic_pk = pk_name is None
        if needs_synthetic_pk:
            pk_name = "__row_id"

        cast_exprs: list[str] = []
        lexical = self._lexical[entity_name] = {}
        fields: list[FieldSchema] = []
        if needs_synthetic_pk:
            cast_exprs.append('CAST(ROW_NUMBER() OVER () AS BIGINT) AS "__row_id"')
            fields.append(
                FieldSchema(
                    name="__row_id",
                    field_type=FieldType.INT64,
                    nullable=False,
                    is_primary_key=True,
                    read_only=True,
                )
            )

        for i, (c, ft) in enumerate(zip(cols, field_types, strict=True)):
            cq = _q(c)
            dtype = (orig_types or {}).get(c, "VARCHAR")
            if dtype == "VARCHAR" and ft in (FieldType.FLOAT64, FieldType.INT64):
                # Discovery precedes mapping. A later exact read must still have
                # the original CSV spelling, including excess decimal places.
                hidden = f"__gtadx_lexical_{i}"
                if hidden in {col.lower() for col in cols}:
                    raise ValueError("Reserved upload metadata column")
                lexical[c] = hidden
                cast_exprs.append(f"{cq} AS {_q(hidden)}")
            if c in masks:
                marker = _q(masks[c])
                if ft == FieldType.INT64:
                    cast_exprs.append(
                        f"{marker} OR ({cq} IS DISTINCT FROM "
                        f"CAST(TRY_CAST({cq} AS BIGINT) AS VARCHAR)) AS {marker}"
                    )
                else:
                    cast_exprs.append(marker)
            if dtype != "VARCHAR" and not (ft == FieldType.STRING and dtype != "VARCHAR"):
                cast_exprs.append(cq)
            elif ft == FieldType.INT64:
                cast_exprs.append(
                    f"TRY_CAST(NULLIF(TRIM(CAST({cq} AS VARCHAR)), '') AS BIGINT) AS {cq}"
                )
            elif ft == FieldType.FLOAT64:
                cast_exprs.append(
                    f"TRY_CAST(NULLIF(TRIM(CAST({cq} AS VARCHAR)), '') AS DOUBLE) AS {cq}"
                )
            elif ft == FieldType.BOOLEAN:
                cast_exprs.append(
                    f"CASE WHEN {cq} IS NULL OR TRIM(CAST({cq} AS VARCHAR)) = '' THEN NULL "
                    f"ELSE LOWER(TRIM(CAST({cq} AS VARCHAR))) IN ('1', 'true', 'yes') END AS {cq}"
                )
            else:
                cast_exprs.append(f"NULLIF(CAST({cq} AS VARCHAR), '') AS {cq}")

            is_pk = c == pk_name
            nullable = non_empty_counts[i] < total_rows
            fields.append(
                FieldSchema(
                    name=c,
                    field_type=ft,
                    nullable=False if is_pk else nullable,
                    is_primary_key=is_pk,
                    is_natural_key=is_pk and not needs_synthetic_pk,
                )
            )

        duck_table = self._safe_table_name(entity_name, idx)
        self._table_map[entity_name] = duck_table
        con.execute(
            f"CREATE OR REPLACE TABLE {_q(duck_table)} AS "
            f"SELECT {', '.join(cast_exprs)} FROM _m7_clean"
        )
        for tmp_t in ("_m7_f1", "_m7_f2", "_m7_clean"):
            con.execute(f"DROP TABLE IF EXISTS {tmp_t}")

        self._diagnostics["sheets"][entity_name] = {
            "row_count": total_rows,
            "columns": cols,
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
        columns: list[str] | None = None,
    ) -> AsyncIterator[pa.Table]:
        duck_table = self._table_map.get(entity)
        if duck_table is None:
            raise KeyError(f"Entity {entity!r} not found in upload {self.filename!r}")
        wm_col = watermark_column or (
            self.options.watermark_column if self.options.sync_mode == "incremental" else None
        )
        valid_fields = {f.name for f in self._catalog.entities[entity].fields}
        if wm_col and since_value is not None and wm_col not in valid_fields:
            raise ValueError(f"Unknown watermark column {wm_col!r} for entity {entity!r}")
        proj_cols = [c for c in columns if c in valid_fields] if columns else []
        selected = proj_cols or [f.name for f in self._catalog.entities[entity].fields]
        exact = exact_fields.get()
        identities = set(source_identities.get() or ()) | exact
        lexical = self._lexical.get(entity, {})
        masks = {
            k: v for k, v in self._invalid[entity].items()
            if k in identities and k in selected and not (k in exact and k in lexical)
        }
        select_expr = ", ".join(
            (f'"{lexical[c]}" AS ' if c in exact and c in lexical else "")
            + f'"{c.replace(chr(34), chr(34) * 2)}"' for c in [*selected, *masks.values()]
        )
        cap = max(1, int(max_rows)) if max_rows is not None else None
        yielded = 0
        last_rowid = -1
        offset = 0
        has_user_rowid = any(f.lower() == "rowid" for f in valid_fields)
        while True:
            step = min(batch_size, cap - yielded) if cap is not None else batch_size
            if step <= 0:
                break

            def _fetch_chunk(
                cur_step: int = step,
                cur_last_rowid: int = last_rowid,
                cur_offset: int = offset,
            ) -> tuple[pa.Table, int]:
                next_last_rowid = cur_last_rowid
                with self._lock:
                    con = open_duckdb(self._db_path, read_only=True)
                    try:
                        if wm_col and since_value is not None:
                            safe_col = wm_col.replace('"', '""')
                            if not has_user_rowid:
                                tbl_rid = con.sql(
                                    f'SELECT rowid AS "__duck_rid", {select_expr} '
                                    f'FROM "{duck_table}" '
                                    f'WHERE "{safe_col}" > ? AND rowid > ? '
                                    "ORDER BY rowid LIMIT ?",
                                    params=[since_value, cur_last_rowid, cur_step],
                                ).to_arrow_table()
                                if tbl_rid.num_rows > 0:
                                    next_last_rowid = int(tbl_rid.column("__duck_rid")[-1].as_py())
                                chunk_tbl = tbl_rid.drop(["__duck_rid"])
                            else:
                                chunk_tbl = con.sql(
                                    f'SELECT {select_expr} FROM "{duck_table}" '
                                    f'WHERE "{safe_col}" > ? '
                                    "LIMIT ? OFFSET ?",
                                    params=[since_value, cur_step, cur_offset],
                                ).to_arrow_table()
                        elif not has_user_rowid:
                            tbl_rid = con.sql(
                                f'SELECT rowid AS "__duck_rid", {select_expr} FROM "{duck_table}" '
                                "WHERE rowid > ? ORDER BY rowid LIMIT ?",
                                params=[cur_last_rowid, cur_step],
                            ).to_arrow_table()
                            if tbl_rid.num_rows > 0:
                                next_last_rowid = int(tbl_rid.column("__duck_rid")[-1].as_py())
                            chunk_tbl = tbl_rid.drop(["__duck_rid"])
                        else:
                            chunk_tbl = con.sql(
                                f'SELECT {select_expr} FROM "{duck_table}" LIMIT ? OFFSET ?',
                                params=[cur_step, cur_offset],
                            ).to_arrow_table()
                    finally:
                        con.close()
                return chunk_tbl, next_last_rowid

            tbl, last_rowid = await asyncio.to_thread(_fetch_chunk)

            if tbl.num_rows == 0:
                break
            if masks:
                metadata = {
                    b"gtadx.invalid." + k.encode(): (
                        tbl[v].combine_chunks().buffers()[1].to_pybytes()
                    )
                    for k, v in masks.items()
                }
                tbl = tbl.select(selected).replace_schema_metadata(metadata)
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
        with self._lock:
            con = open_duckdb(self._db_path, read_only=True)
            try:
                tbl = con.sql(
                    f'SELECT * FROM "{duck_table}" LIMIT ?',
                    params=[max(1, limit)],
                ).to_arrow_table()
                visible = [f.name for f in self._catalog.entities[entity].fields]
                return tbl.select(visible).to_pylist()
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
