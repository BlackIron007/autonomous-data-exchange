"""Unit tests for Compile-Once AI Schema Mapper and declarative YAML Async Bulk Jobs."""

from __future__ import annotations

import json

import httpx
import pyarrow as pa
import pytest

from gtadx.connectors.yaml_spec import YAMLConnectorSpec, YAMLSpecConnector
from gtadx.schema.ai_mapper import AIMetadataCompiler, validate_safe_scalar_sql
from gtadx.schema.ir import EntitySchema, FieldSchema, FieldType, SchemaCatalog


@pytest.mark.asyncio
async def test_ai_mapper_compile_once_safety_and_redaction() -> None:
    src_cat = SchemaCatalog(
        system_name="legacy",
        protocol="sql",
        entities={
            "src_depts": EntitySchema(
                name="src_depts",
                primary_key="dept_pk",
                fields=[
                    FieldSchema(name="dept_pk", field_type=FieldType.INT64, is_primary_key=True),
                    FieldSchema(name="dept_title", field_type=FieldType.STRING),
                    FieldSchema(
                        name="contact_mail",
                        field_type=FieldType.STRING,
                        semantic_hint="email",
                    ),
                ],
            )
        },
    )
    tgt_cat = SchemaCatalog(
        system_name="target",
        protocol="openapi3",
        entities={
            "departments": EntitySchema(
                name="departments",
                primary_key="id",
                natural_keys=["name"],
                fields=[
                    FieldSchema(
                        name="id", field_type=FieldType.INT64, is_primary_key=True, read_only=True
                    ),
                    FieldSchema(name="name", field_type=FieldType.STRING),
                    FieldSchema(
                        name="email",
                        field_type=FieldType.STRING,
                        semantic_hint="email",
                    ),
                ],
            )
        },
    )

    compiler = AIMetadataCompiler(confidence_threshold=0.85)
    # >3 sample rows must fail fast
    with pytest.raises(ValueError, match="maximum 3"):
        await compiler.compile_mapping(
            source_catalog=src_cat,
            target_catalog=tgt_cat,
            sample_rows_by_entity={"src_depts": [{"a": 1}, {"a": 2}, {"a": 3}, {"a": 4}]},
        )

    compiled = await compiler.compile_mapping(
        source_catalog=src_cat,
        target_catalog=tgt_cat,
        sample_rows_by_entity={
            "src_depts": [
                {"dept_pk": 1, "dept_title": "Eng", "api_key": "secret-123"},
            ]
        },
    )
    assert compiled.llm_tokens_at_runtime == 0
    mapping = compiled.mapping_spec.by_source("src_depts")
    assert mapping is not None
    assert mapping.target_entity == "departments"
    mapped_pairs = {(fm.source_field, fm.target_field) for fm in mapping.field_mappings}
    assert ("contact_mail", "email") in mapped_pairs
    assert ("dept_title", "name") in mapped_pairs

    with pytest.raises(ValueError, match="Unsafe"):
        validate_safe_scalar_sql("SELECT * FROM read_csv_auto('/etc/passwd')")


@pytest.mark.asyncio
async def test_yaml_spec_async_bulk_job_lifecycle() -> None:
    spec = YAMLConnectorSpec.from_yaml(
        """
version: "1.0"
system_name: bulk_saas
base_url: https://bulk.example.com
allow_private_network: true
entities:
  accounts:
    primary_key: id
    external_id_field: ext_id
    fields:
      - name: id
        field_type: string
        is_primary_key: true
      - name: ext_id
        field_type: string
      - name: name
        field_type: string
    async_bulk_job:
      create_job_path: /jobs/ingest
      create_job_body:
        object: Account
        operation: upsert
      upload_path_template: /jobs/ingest/{job_id}/batches
      upload_format: csv
      close_path_template: /jobs/ingest/{job_id}
      poll_path_template: /jobs/ingest/{job_id}
      succeeded_results_path_template: /jobs/ingest/{job_id}/successfulResults
      failed_results_path_template: /jobs/ingest/{job_id}/failedResults
      result_format: csv
      result_id_field: sf__Id
      result_created_field: made
      result_error_field: sf__Error
      poll_interval_seconds: 0.01
"""
    )

    poll_count = 0
    uploaded_csv = ""

    async def handler(request: httpx.Request) -> httpx.Response:
        nonlocal poll_count, uploaded_csv
        if request.method == "POST" and request.url.path == "/jobs/ingest":
            return httpx.Response(201, json={"id": "job-77", "state": "Open"})
        if request.method == "PUT" and request.url.path == "/jobs/ingest/job-77/batches":
            uploaded_csv = request.content.decode("utf-8")
            return httpx.Response(201)
        if request.method == "PATCH" and request.url.path == "/jobs/ingest/job-77":
            assert json.loads(request.content)["state"] == "UploadComplete"
            return httpx.Response(200, json={"id": "job-77", "state": "UploadComplete"})
        if request.method == "GET" and request.url.path == "/jobs/ingest/job-77":
            poll_count += 1
            state = "InProgress" if poll_count == 1 else "JobComplete"
            return httpx.Response(200, json={"id": "job-77", "state": state})
        if request.method == "GET" and request.url.path == "/jobs/ingest/job-77/successfulResults":
            return httpx.Response(200, text=(
                "sf__Id,ext_id,name,made\n001xx3,EXT-3,Other,false\n"
                "001xx1,EXT-1,Acme,true\n001xx4,EXT-4,Missing,\n001xx5,EXT-5,Invalid,yes\n"
            ))
        if request.method == "GET" and request.url.path == "/jobs/ingest/job-77/failedResults":
            return httpx.Response(
                200,
                text="sf__Error,ext_id,name\nDUPLICATE_VALUE,EXT-2,BadDup\n",
            )
        return httpx.Response(404)

    async def noop_sleep(_: float) -> None:
        return None

    conn = YAMLSpecConnector(
        spec,
        inner_transport=httpx.MockTransport(handler),
        sleep_fn=noop_sleep,
    )
    batch = pa.table(
        {
            "__source_id": ["s1", "s2", "s3", "s4", "s5"],
            "ext_id": ["EXT-1", "EXT-2", "EXT-3", "EXT-4", "EXT-5"],
            "name": ["Acme", "BadDup", "Other", "Missing", "Invalid"],
        }
    )
    results = await conn.upsert_batch("accounts", batch, external_id_field="ext_id")
    assert "EXT-1,Acme" in uploaded_csv
    assert poll_count == 2
    by_sid = {r.source_id: r for r in results}
    assert by_sid["s1"].status == "SUCCEEDED"
    assert by_sid["s1"].target_id == "001xx1"
    assert by_sid["s2"].status == "REJECTED"
    assert "DUPLICATE_VALUE" in (by_sid["s2"].error or "")
    assert by_sid["s1"].effect == "CREATED"
    assert by_sid["s3"].target_id == "001xx3" and by_sid["s3"].effect == "UPDATED"
    assert by_sid["s4"].effect == by_sid["s5"].effect == "UNKNOWN"
    await conn.aclose()
