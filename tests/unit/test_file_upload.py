"""Unit tests for FileUploadConnector (.xlsx, .csv, .parquet, leading zeros & ZDR cleanup)."""

from __future__ import annotations

import io
from pathlib import Path

import openpyxl
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from gtadx.connectors.file_upload import FileUploadConnector, FileUploadOptions
from gtadx.schema.ir import FieldType


def _build_enterprise_xlsx() -> bytes:
    wb = openpyxl.Workbook()
    ws_dept = wb.active
    assert ws_dept is not None
    ws_dept.title = "Departments"
    ws_dept.append(["CONFIDENTIAL SAP EXPORT — Q4"])  # row 1 banner
    ws_dept.append(["Generated 2026-12-04"])  # row 2 banner
    ws_dept.append(["DEPT_PK", "Name", "Name", None, "BUDGET"])  # row 3 header
    ws_dept.append(["0001042", "Finance", "FIN", "HQ", 250000])
    ws_dept.append(["0001043", "Engineering", "ENG", "BLR", "#REF!"])
    ws_dept.append(["TOTAL", "", "", "", 250000])  # footer row
    ws_dept["A4"].number_format = "@"
    ws_dept["A5"].number_format = "@"

    ws_emp = wb.create_sheet("Employees")
    ws_emp.append(["CONFIDENTIAL EMP EXPORT"])
    ws_emp.append(["Meta"])
    ws_emp.append(["EMP_ID", "DEPT_PK", "FULL_NAME"])
    ws_emp.append(["E-10", "0001042", "Ananya Sharma"])
    ws_emp.append(["E-20", "0001043", "#N/A"])
    ws_emp.append(["FOOTER", "", ""])
    ws_emp["B4"].number_format = "@"
    ws_emp["B5"].number_format = "@"

    buf = io.BytesIO()
    wb.save(buf)
    return buf.getvalue()


@pytest.mark.asyncio
async def test_xlsx_banner_footer_leading_zeros_formula_errors_fk_and_cleanup() -> None:
    payload = _build_enterprise_xlsx()
    conn = FileUploadConnector(
        filename="erp_export.xlsx",
        payload=payload,
        options=FileUploadOptions(header_row=3, skip_footer_rows=1),
    )
    staging_dir = Path(conn._staging_dir)
    assert staging_dir.exists()

    try:
        catalog = await conn.discover_schema()
        assert "Departments" in catalog.entities
        assert "Employees" in catalog.entities

        dept_ent = catalog.entities["Departments"]
        pk_field = dept_ent.get_field("DEPT_PK")
        assert pk_field is not None
        assert pk_field.field_type == FieldType.STRING
        assert [f.name for f in dept_ent.fields] == [
            "DEPT_PK",
            "Name",
            "Name_2",
            "column_4",
            "BUDGET",
        ]

        emp_ent = catalog.entities["Employees"]
        assert any(
            fk.source_field == "DEPT_PK" and fk.target_entity == "Departments"
            for fk in emp_ent.foreign_keys
        )

        rows: list[dict] = []
        async for batch in conn.read_batches("Departments"):
            rows.extend(batch.to_pylist())
        assert rows[0]["DEPT_PK"] == "0001042"
        assert rows[1]["DEPT_PK"] == "0001043"
        assert rows[1]["BUDGET"] is None
        assert conn.diagnostics()["formula_errors_coerced"] == 2
    finally:
        conn.close()

    assert not staging_dir.exists()


@pytest.mark.asyncio
async def test_csv_leading_zeros_incremental_watermark_and_parquet() -> None:
    csv_bytes = (
        "\ufeffZIP_CODE,UPDATED_AT,AMOUNT\n"
        "07030,2026-01-01,100.5\n"
        "02138,2026-06-15,250.0\n"
    ).encode("utf-8")

    csv_conn = FileUploadConnector(
        filename="vendors.csv",
        payload=csv_bytes,
        options=FileUploadOptions(sync_mode="incremental", watermark_column="UPDATED_AT"),
    )
    try:
        cat = await csv_conn.discover_schema()
        zip_fld = cat.entities["vendors"].get_field("ZIP_CODE")
        assert zip_fld is not None
        assert zip_fld.field_type == FieldType.STRING

        inc_rows: list[dict] = []
        async for batch in csv_conn.read_batches("vendors", since_value="2026-02-01"):
            inc_rows.extend(batch.to_pylist())
        assert len(inc_rows) == 1
        assert inc_rows[0]["ZIP_CODE"] == "02138"
    finally:
        csv_conn.close()

    tbl = pa.table({"id": ["A1", "A2"], "score": [10, 20]})
    pbuf = io.BytesIO()
    pq.write_table(tbl, pbuf)
    pq_conn = FileUploadConnector(filename="scores.parquet", payload=pbuf.getvalue())
    try:
        pcat = await pq_conn.discover_schema()
        assert pcat.entities["scores"].primary_key == "id"
        assert len(pq_conn.sample_rows("scores", limit=5)) == 2
    finally:
        pq_conn.close()

    with pytest.raises(ValueError, match="exceeds max_upload_bytes"):
        FileUploadConnector(
            filename="big.csv",
            payload=csv_bytes,
            options=FileUploadOptions(max_upload_bytes=10),
        )
