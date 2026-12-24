"""Unit tests for parameterized enterprise profiles, Composite Graph, and SF CLI import."""

from __future__ import annotations

import json
from pathlib import Path

import httpx
import pyarrow as pa
import pytest

from gtadx.auth.broker import ConnectionBroker
from gtadx.auth.vault import EncryptedEnvelopeVault
from gtadx.connectors.yaml_spec import YAMLSpecConnector
from gtadx.engine.planner import CycleBreakingPlanner
from gtadx.profiles.loader import list_profiles, load_profile_template, load_yaml_profile_spec
from gtadx.schema.ir import EntityMapping, FieldMapping, MappingSpec


def test_parameterized_profiles_and_sf_cli_session_import(tmp_path: Path) -> None:
    names = {p["name"] for p in list_profiles()}
    assert {"salesforce_bulk_v2", "salesforce_composite_graph", "sap_s4hana_odata_v4"} <= names

    sap_rendered = load_profile_template(
        "sap_s4hana_odata_v4",
        base_url="https://my-sap.example.com/sap/opu/odata4/sap",
        auth_profile="sap_prod",
        api_version="v4",
        extra_vars={"sap_client": "200"},
    )
    assert sap_rendered["base_url"] == "https://my-sap.example.com/sap/opu/odata4/sap"
    assert sap_rendered["odata"]["sap_client"] == "200"

    vault = EncryptedEnvelopeVault(tmp_path / "vault.enc", master_key="test-master")
    broker = ConnectionBroker(vault, session_db_path=tmp_path / "sess.sqlite")
    sf_rec = broker.import_sf_cli_session(
        profile_name="sf_sandbox",
        sf_org_display_json=json.dumps(
            {
                "status": 0,
                "result": {
                    "id": "00D000000000001",
                    "accessToken": "00D!super_secret_token",
                    "instanceUrl": "https://acme.sandbox.my.salesforce.com/",
                    "username": "admin@acme.test",
                },
            }
        ),
        api_version="v62.0",
    )
    assert sf_rec.extra["instance_url"] == "https://acme.sandbox.my.salesforce.com"
    assert sf_rec.extra["api_version"] == "v62.0"
    broker.close()


@pytest.mark.asyncio
async def test_salesforce_composite_graph_profile_resolves_required_cycle(tmp_path: Path) -> None:
    captured_payload: dict[str, object] = {}

    async def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/services/data/v62.0/composite/graph":
            captured_payload.update(json.loads(request.content.decode("utf-8")))
            return httpx.Response(
                200,
                json={
                    "graphs": [
                        {
                            "graphId": "g0",
                            "isSuccessful": True,
                            "graphResponse": {
                                "compositeResponse": [
                                    {
                                        "referenceId": "ref_Account_a1",
                                        "httpStatusCode": 201,
                                        "body": {"id": "001SF1"},
                                    },
                                    {
                                        "referenceId": "ref_Contact_c1",
                                        "httpStatusCode": 201,
                                        "body": {"id": "003SF1"},
                                    },
                                ]
                            },
                        }
                    ]
                },
            )
        return httpx.Response(404)

    spec = load_yaml_profile_spec(
        "salesforce_composite_graph",
        base_url="https://acme.sandbox.my.salesforce.com",
        api_version="v62.0",
        allow_private_network=True,
    )
    conn = YAMLSpecConnector(spec, inner_transport=httpx.MockTransport(handler))
    catalog = await conn.discover_schema()
    assert conn.supports_atomic_graph is True

    plan = CycleBreakingPlanner().build_plan(
        catalog,
        ["Account", "Contact"],
        supports_atomic_graph=conn.supports_atomic_graph,
    )
    assert plan.phases[0].mode == "atomic_graph"

    mapping = MappingSpec(
        entities=[
            EntityMapping(
                source_entity="src_acc",
                target_entity="Account",
                field_mappings=[
                    FieldMapping(source_field="name", target_field="Name"),
                    FieldMapping(source_field="pri_c", target_field="Primary_Contact__c"),
                ],
            ),
            EntityMapping(
                source_entity="src_con",
                target_entity="Contact",
                field_mappings=[
                    FieldMapping(source_field="lname", target_field="LastName"),
                    FieldMapping(source_field="acc_id", target_field="AccountId"),
                ],
            ),
        ]
    )
    cluster_batches = {
        "Account": pa.table(
            {"__source_id": ["a1"], "Name": ["Acme"], "Primary_Contact__c": ["c1"]}
        ),
        "Contact": pa.table({"__source_id": ["c1"], "LastName": ["Doe"], "AccountId": ["a1"]}),
    }
    res = await conn.write_atomic_graph_cluster(
        ["Account", "Contact"],
        cluster_batches,
        target_catalog=catalog,
        mapping=mapping,
    )
    reqs = captured_payload["graphs"][0]["compositeRequest"]  # type: ignore[index]
    assert reqs[0]["body"]["Primary_Contact__c"] == "@{ref_Contact_c1.id}"
    assert reqs[1]["body"]["AccountId"] == "@{ref_Account_a1.id}"
    assert res["Account"][0].target_id == "001SF1"
    assert res["Contact"][0].target_id == "003SF1"
    assert res["Contact"][0].effect == res["Account"][0].effect == "CREATED"
    await conn.aclose()
