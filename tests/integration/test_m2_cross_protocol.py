"""Milestone 2 end-to-end integration test: Compile-Once YAML REST -> OData V4 $batch."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import httpx
import pytest

from gtadx.connectors.http_resilience import HTTPWritePolicy
from gtadx.connectors.odata import ODataConnector
from gtadx.connectors.yaml_spec import (
    EndpointOpSpec,
    YAMLConnectorSpec,
    YAMLEntitySpec,
    YAMLSpecConnector,
)
from gtadx.engine.bulk_resilience import BulkDispatcher
from gtadx.engine.runner import MigrationRunner
from gtadx.engine.state import RecordStatus, StateStore
from gtadx.hitl.gates import RunState
from gtadx.schema.ai_mapper import AIMetadataCompiler
from gtadx.schema.ir import FieldSchema, FieldType

_ODATA_TARGET_CSDL = b"""<?xml version="1.0" encoding="utf-8"?>
<edmx:Edmx Version="4.0" xmlns:edmx="http://docs.oasis-open.org/odata/ns/edmx">
  <edmx:DataServices>
    <Schema Namespace="TargetCRM" xmlns="http://docs.oasis-open.org/odata/ns/edm">
      <EntityType Name="Account">
        <Key><PropertyRef Name="id" /></Key>
        <Property Name="id" Type="Edm.String" Nullable="false">
          <Annotation Term="Org.OData.Core.V1.Computed" Bool="true" />
        </Property>
        <Property Name="name" Type="Edm.String" Nullable="false" />
        <Property Name="email" Type="Edm.String" Nullable="true" />
        <Property Name="revenue" Type="Edm.Double" Nullable="false" />
      </EntityType>
      <EntityContainer Name="Container">
        <EntitySet Name="Accounts" EntityType="TargetCRM.Account" />
      </EntityContainer>
    </Schema>
  </edmx:DataServices>
</edmx:Edmx>
"""


@pytest.mark.asyncio
async def test_m2_yaml_source_to_odata_batch_with_ai_mapper_and_rollback(tmp_path: Path) -> None:
    # 1. Mock undocumented homegrown REST source (cursor-paginated)
    async def src_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/v1/clients":
            cursor = request.url.params.get("cursor")
            if not cursor:
                return httpx.Response(
                    200,
                    json={
                        "data": [
                            {
                                "client_id": "c1",
                                "client_name": "  Northwind Traders ",
                                "client_email": "Ops@Northwind.com",
                                "annual_rev": 150000.0,
                            },
                            {
                                "client_id": "c2",
                                "client_name": "FORBIDDEN Shell",
                                "client_email": "bad@shell.com",
                                "annual_rev": 1000.0,
                            },
                        ],
                        "next": "page2",
                    },
                )
            return httpx.Response(
                200,
                json={
                    "data": [
                        {
                            "client_id": "c3",
                            "client_name": "Contoso Ltd",
                            "client_email": "hello@contoso.com",
                            "annual_rev": 250000.0,
                        }
                    ],
                    "next": None,
                },
            )
        return httpx.Response(404)

    yaml_spec = YAMLConnectorSpec(
        system_name="homegrown_rest",
        base_url="https://src.example.com",
        allow_private_network=True,
        entities={
            "clients": YAMLEntitySpec(
                name="clients",
                primary_key="client_id",
                fields=[
                    FieldSchema(name="client_id", field_type=FieldType.STRING, is_primary_key=True),
                    FieldSchema(name="client_name", field_type=FieldType.STRING),
                    FieldSchema(
                        name="client_email", field_type=FieldType.STRING, semantic_hint="email"
                    ),
                    FieldSchema(name="annual_rev", field_type=FieldType.FLOAT64),
                ],
                read=EndpointOpSpec(
                    method="GET",
                    path="/v1/clients",
                    items_jmespath="data",
                    next_cursor_jmespath="next",
                ),
            )
        },
    )
    source = YAMLSpecConnector(yaml_spec, inner_transport=httpx.MockTransport(src_handler))

    # 2. Mock SAP/Dynamics OData V4 target with CSRF, 429 Retry-After, $batch bisection & DELETE
    odata_store: dict[str, dict[str, Any]] = {}
    seq = 100
    hit_429 = False

    async def tgt_handler(request: httpx.Request) -> httpx.Response:
        nonlocal seq, hit_429
        if request.url.path.endswith("/$metadata"):
            hdrs = {}
            if request.headers.get("x-csrf-token") == "fetch":
                hdrs["x-csrf-token"] = "sap-csrf-1"
            return httpx.Response(200, content=_ODATA_TARGET_CSDL, headers=hdrs)

        if request.url.path.endswith("/Accounts") and request.method == "GET":
            return httpx.Response(200, json={"value": list(odata_store.values())})

        if "/Accounts(" in request.url.path and request.method == "DELETE":
            key_val = request.url.path.split("(")[1].rstrip(")").strip("'")
            odata_store.pop(key_val, None)
            return httpx.Response(204)

        if request.url.path.endswith("/$batch"):
            assert request.headers.get("x-csrf-token") == "sap-csrf-1"
            if not hit_429:
                hit_429 = True
                return httpx.Response(429, headers={"Retry-After": "1"})

            # Extract JSON bodies directly from raw CRLF multipart request lines
            body_text = request.content.decode("utf-8")
            ops_json = [
                json.loads(line)
                for line in body_text.split("\r\n")
                if line.startswith("{")
            ]
            if any("FORBIDDEN" in str(op.get("name", "")) for op in ops_json):
                resp_body = (
                    b"--rb\r\nContent-Type: application/http\r\n\r\n"
                    b"HTTP/1.1 422 Unprocessable Entity\r\nContent-Type: application/json\r\n\r\n"
                    b'{"error":"ValidationRule blocked FORBIDDEN account"}\r\n'
                    b"--rb--\r\n"
                )
                return httpx.Response(
                    200,
                    content=resp_body,
                    headers={"Content-Type": "multipart/mixed; boundary=rb"},
                )

            resp_chunks: list[str] = []
            for idx, op in enumerate(ops_json, start=1):
                seq += 1
                tid = f"acc-{seq}"
                rec = {"id": tid, **op}
                odata_store[tid] = rec
                resp_chunks.append(
                    f"--rb\r\nContent-Type: application/http\r\nContent-ID: {idx}\r\n\r\n"
                    "HTTP/1.1 201 Created\r\nContent-Type: application/json\r\n\r\n"
                    + json.dumps(rec)
                    + "\r\n"
                )
            resp_chunks.append("--rb--\r\n")
            return httpx.Response(
                200,
                content="".join(resp_chunks).encode("utf-8"),
                headers={"Content-Type": "multipart/mixed; boundary=rb"},
            )
        return httpx.Response(404)

    target = ODataConnector(
        "https://odata.example.com/sap",
        allow_private_network=True,
        inner_transport=httpx.MockTransport(tgt_handler),
        write_policies={("Accounts", "insert"): HTTPWritePolicy(non_application_statuses={429})},
    )

    # 3. Compile mapping via metadata-only AI mapper (0 runtime LLM tokens!)
    src_cat = await source.discover_schema()
    tgt_cat = await target.discover_schema()
    compiled = await AIMetadataCompiler().compile_mapping(
        source_catalog=src_cat,
        target_catalog=tgt_cat,
        sample_rows_by_entity={
            "clients": [
                {"client_id": "x", "client_name": "Sample Co", "client_email": "a@b.com"}
            ]
        },
    )
    # Include numeric field mapping for parity reconciliation
    mapping = compiled.mapping_spec
    mapping.entities[0].numeric_reconcile_fields = ["revenue"]
    # Ensure annual_rev -> revenue is mapped deterministically even if heuristic scored <0.45
    if not any(fm.target_field == "revenue" for fm in mapping.entities[0].field_mappings):
        from gtadx.schema.ir import FieldMapping

        mapping.entities[0].field_mappings.append(
            FieldMapping(source_field="annual_rev", target_field="revenue")
        )

    async def noop_sleep(_: float) -> None:
        return None

    store = StateStore(tmp_path / "m2_state.sqlite")
    runner = MigrationRunner(store, dispatcher=BulkDispatcher(sleep_fn=noop_sleep))

    try:
        res = await runner.run(
            source=source,
            target=target,
            mapping=mapping,
            run_id="m2-cross-proto",
            auto_approve=True,
        )
        assert res.state == RunState.QUARANTINE_REVIEW
        assert res.succeeded_count == 2  # c1 and c3 succeeded via bisection!
        assert res.quarantined_count == 1  # c2 isolated!
        assert res.reconciliation is not None and res.reconciliation.passed is True
        assert (
            store.get_record_status("m2-cross-proto", "clients", "c2") == RecordStatus.QUARANTINED
        )
        assert len(odata_store) == 2

        # Rollback cleanly deletes acc-101 & acc-102 from OData target
        rb = await runner.rollback(
            run_id="m2-cross-proto",
            target=target,
            mapping=mapping,
            confirm_sequence_gaps=True,
        )
        assert rb.state == RunState.ROLLED_BACK
        assert len(odata_store) == 0
    finally:
        await source.aclose()
        await target.aclose()
        store.close()
