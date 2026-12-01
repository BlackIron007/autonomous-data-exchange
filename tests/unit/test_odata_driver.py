"""Unit tests for OData V2/V4 lxml CSDL parser, CSRF handshake, and $batch."""

from __future__ import annotations

import json

import httpx
import pyarrow as pa
import pytest

from gtadx.connectors.base import BatchAtomicFailureError
from gtadx.connectors.odata import (
    ODataConnector,
    build_multipart_batch,
    normalize_odata_value,
    parse_csdl_metadata,
)
from gtadx.engine.bulk_resilience import BulkDispatcher
from gtadx.schema.ir import EntitySchema, FieldType

_V4_CSDL = b"""<?xml version="1.0" encoding="utf-8"?>
<edmx:Edmx Version="4.0" xmlns:edmx="http://docs.oasis-open.org/odata/ns/edmx">
  <edmx:Reference Uri="/$ref/Org.OData.Core.V1.xml" />
  <edmx:DataServices>
    <Schema Namespace="ERP" xmlns="http://docs.oasis-open.org/odata/ns/edm">
      <EntityType Name="Company">
        <Key><PropertyRef Name="CompanyCode" /></Key>
        <Property Name="CompanyCode" Type="Edm.String" Nullable="false" />
        <Property Name="Name" Type="Edm.String" Nullable="false" />
      </EntityType>
      <EntityType Name="JournalEntry">
        <Key>
          <PropertyRef Name="CompanyCode" />
          <PropertyRef Name="FiscalYear" />
          <PropertyRef Name="DocNo" />
        </Key>
        <Property Name="CompanyCode" Type="Edm.String" Nullable="false" />
        <Property Name="FiscalYear" Type="Edm.Int32" Nullable="false" />
        <Property Name="DocNo" Type="Edm.String" Nullable="false">
          <Annotation Term="Org.OData.Core.V1.Computed" Bool="true" />
        </Property>
        <Property Name="PostedAt" Type="Edm.DateTimeOffset" Nullable="true" />
        <NavigationProperty Name="Company" Type="ERP.Company">
          <ReferentialConstraint Property="CompanyCode" ReferencedProperty="CompanyCode" />
        </NavigationProperty>
      </EntityType>
      <EntityContainer Name="Container">
        <EntitySet Name="Companies" EntityType="ERP.Company" />
        <EntitySet Name="JournalEntries" EntityType="ERP.JournalEntry">
          <NavigationPropertyBinding Path="Company" Target="Companies" />
        </EntitySet>
      </EntityContainer>
    </Schema>
  </edmx:DataServices>
</edmx:Edmx>
"""

_V2_CSDL = b"""<?xml version="1.0" encoding="utf-8"?>
<edmx:Edmx Version="1.0" xmlns:edmx="http://schemas.microsoft.com/ado/2007/06/edmx">
  <edmx:DataServices m:DataServiceVersion="2.0"
      xmlns:m="http://schemas.microsoft.com/ado/2007/08/dataservices/metadata">
    <Schema Namespace="SAP" xmlns="http://schemas.microsoft.com/ado/2008/09/edm">
      <EntityType Name="Account">
        <Key><PropertyRef Name="AccountId" /></Key>
        <Property Name="AccountId" Type="Edm.String" Nullable="false" />
      </EntityType>
      <EntityType Name="Contact">
        <Key><PropertyRef Name="ContactId" /></Key>
        <Property Name="ContactId" Type="Edm.String" Nullable="false" />
        <Property Name="AccountId" Type="Edm.String" Nullable="false" />
        <NavigationProperty Name="ToAccount" Relationship="SAP.AccountContact"
            FromRole="Contact" ToRole="Account" />
      </EntityType>
      <Association Name="AccountContact">
        <End Type="SAP.Account" Role="Account" Multiplicity="1" />
        <End Type="SAP.Contact" Role="Contact" Multiplicity="*" />
        <ReferentialConstraint>
          <Principal Role="Account"><PropertyRef Name="AccountId" /></Principal>
          <Dependent Role="Contact"><PropertyRef Name="AccountId" /></Dependent>
        </ReferentialConstraint>
      </Association>
      <EntityContainer Name="SAPEntities">
        <EntitySet Name="Accounts" EntityType="SAP.Account" />
        <EntitySet Name="Contacts" EntityType="SAP.Contact" />
        <AssociationSet Name="AccountContacts" Association="SAP.AccountContact">
          <End Role="Account" EntitySet="Accounts" />
          <End Role="Contact" EntitySet="Contacts" />
        </AssociationSet>
      </EntityContainer>
    </Schema>
  </edmx:DataServices>
</edmx:Edmx>
"""


def test_csdl_v4_composite_keys_and_v2_associations() -> None:
    cat_v4 = parse_csdl_metadata(_V4_CSDL, system_name="s4hana")
    je = cat_v4.entities["JournalEntries"]
    assert je.effective_key_fields() == ["CompanyCode", "FiscalYear", "DocNo"]
    assert je.get_field("DocNo") is not None and je.get_field("DocNo").is_auto_number
    assert je.foreign_keys[0].target_entity == "Companies"
    assert (
        EntitySchema.encode_key(
            {"CompanyCode": "1000", "FiscalYear": 2026, "DocNo": "001"},
            je.effective_key_fields(),
        )
        == "CompanyCode=1000|FiscalYear=2026|DocNo=001"
    )
    assert normalize_odata_value("/Date(1700000000000)/", FieldType.TIMESTAMP_UTC) == (
        "2023-11-14T22:13:20+00:00"
    )

    cat_v2 = parse_csdl_metadata(_V2_CSDL, system_name="sap_v2")
    contacts = cat_v2.entities["Contacts"]
    assert len(contacts.foreign_keys) == 1
    assert contacts.foreign_keys[0].target_entity == "Accounts"
    assert contacts.foreign_keys[0].source_field == "AccountId"


def test_multipart_batch_uses_strict_crlf_and_content_id() -> None:
    ct, raw = build_multipart_batch(
        [
            {"content_id": 1, "method": "POST", "url": "Companies", "body": {"Name": "Acme"}},
            {
                "content_id": 2,
                "method": "POST",
                "url": "$1/JournalEntries",
                "body": {"FiscalYear": 2026},
            },
        ],
        batch_boundary="batch_abc",
        changeset_boundary="changeset_xyz",
    )
    assert ct == "multipart/mixed; boundary=batch_abc"
    decoded = raw.decode("utf-8")
    assert "\r\nContent-ID: 1\r\n" in decoded
    assert "\r\nPOST $1/JournalEntries HTTP/1.1\r\n" in decoded
    # Verify no bare LF exists outside CRLF pairs
    assert "\n" not in decoded.replace("\r\n", "")


@pytest.mark.asyncio
async def test_odata_sap_csrf_handshake_and_changeset_bisection() -> None:
    seen_csrf: list[str | None] = []
    seen_idem_keys: list[str | None] = []
    batch_calls = 0

    async def handler(request: httpx.Request) -> httpx.Response:
        nonlocal batch_calls
        if request.url.path.endswith("/$metadata"):
            if request.headers.get("x-csrf-token") == "fetch":
                return httpx.Response(
                    200,
                    content=_V4_CSDL,
                    headers={
                        "x-csrf-token": "csrf-tok-999",
                        "Set-Cookie": "SAP_SESSION=abc; Path=/",
                    },
                )
            return httpx.Response(200, content=_V4_CSDL)

        if request.url.path.endswith("/$ref/Org.OData.Core.V1.xml"):
            return httpx.Response(200, content=b"<Edmx />")

        if request.url.path.endswith("/$batch"):
            batch_calls += 1
            seen_csrf.append(request.headers.get("x-csrf-token"))
            seen_idem_keys.append(request.headers.get("Idempotency-Key"))
            body_text = request.content.decode("utf-8")
            # Reject atomic batch if it contains poisoned "BAD_CO"
            if "BAD_CO" in body_text:
                # If multiple items in changeset, return partial atomic failure
                if body_text.count("POST Companies") > 1:
                    resp_body = (
                        b"--resp_b\r\n"
                        b"Content-Type: application/http\r\n\r\n"
                        b"HTTP/1.1 422 Unprocessable Entity\r\n"
                        b"Content-Type: application/json\r\n\r\n"
                        b'{"error":"Atomic changeset rolled back due to BAD_CO"}\r\n'
                        b"--resp_b--\r\n"
                    )
                    return httpx.Response(
                        200,
                        content=resp_body,
                        headers={"Content-Type": "multipart/mixed; boundary=resp_b"},
                    )
                resp_body = (
                    b"--resp_b\r\n"
                    b"Content-Type: application/http\r\n\r\n"
                    b"HTTP/1.1 422 Unprocessable Entity\r\n"
                    b"Content-Type: application/json\r\n\r\n"
                    b'{"error":"Invalid CompanyCode BAD_CO"}\r\n'
                    b"--resp_b--\r\n"
                )
                return httpx.Response(
                    200,
                    content=resp_body,
                    headers={"Content-Type": "multipart/mixed; boundary=resp_b"},
                )

            # Valid single or multi-item changeset
            code = "1000" if "1000" in body_text else "2000"
            resp_body = (
                "--resp_b\r\n"
                "Content-Type: application/http\r\n\r\n"
                "HTTP/1.1 201 Created\r\n"
                "Content-Type: application/json\r\n\r\n"
                + json.dumps({"CompanyCode": code, "Name": "Valid"})
                + "\r\n--resp_b--\r\n"
            ).encode()
            return httpx.Response(
                200,
                content=resp_body,
                headers={"Content-Type": "multipart/mixed; boundary=resp_b"},
            )
        return httpx.Response(404)

    conn = ODataConnector(
        "https://sap.example.com/odata",
        allow_private_network=True,
        inner_transport=httpx.MockTransport(handler),
        enable_csrf_handshake=True,
    )
    await conn.discover_schema()

    batch = pa.table(
        {
            "__source_id": ["s1", "s2"],
            "CompanyCode": ["1000", "BAD_CO"],
            "Name": ["Acme US", "Bad Corp"],
        }
    )

    with pytest.raises(BatchAtomicFailureError):
        await conn.write_batch("Companies", batch, mode="insert", id_field="CompanyCode")

    # Drive through BulkDispatcher -> bisects 2-row batch into 1+1 with distinct keys.
    async def noop_sleep(_: float) -> None:
        return None

    dispatcher = BulkDispatcher(sleep_fn=noop_sleep)
    results = await dispatcher.dispatch_batch(
        run_id="run-odata-1",
        connector=conn,
        entity="Companies",
        batch=batch,
        mode="insert",
        id_field="CompanyCode",
    )
    assert conn.csrf_fetch_count == 1
    assert all(tok == "csrf-tok-999" for tok in seen_csrf)
    # 1 initial 2-row key + 2 bisected 1-row keys = 3 unique keys
    assert len(set(dispatcher.minted_keys)) == 3
    by_sid = {r.source_id: r for r in results}
    assert by_sid["s1"].status == "SUCCEEDED"
    assert by_sid["s1"].target_id == "1000"
    assert by_sid["s2"].status == "REJECTED"
    await conn.aclose()
