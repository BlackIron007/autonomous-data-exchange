"""Exercise the production HTTP adapters using a synthetic in-process destination."""

import json
import sqlite3
from contextlib import aclosing, closing

import httpx
import pytest
from test_financial import mapping, prepare
from test_financial_recheck import unresolved
from test_numeric_history import NoSource, audit, terminal
from test_partial_verification import change
from test_shared_execution import read
from test_standard_relationships import root, run  # noqa: F401

from gtadx.api.manager import ControlPlaneManager
from gtadx.auth.vault import MemoryVault
from gtadx.connectors.odata import ODataConnector
from gtadx.connectors.openapi import OpenAPIConnector
from gtadx.connectors.yaml_spec import YAMLConnectorSpec, YAMLSpecConnector
from gtadx.engine.state import StateStore


@pytest.mark.parametrize("api", ["yaml", "openapi", "odata"])
@pytest.mark.parametrize("mode", ["both", "probe", "scan", "clean_b", "normal", "contested_a"])
async def test_financial_probe_scope(root, api, mode):  # noqa: F811
    prepare(root, [("A", "10.00", "USD"), ("B", "10.00", "USD")])
    spec = mapping()
    wrong_b = mode not in {"clean_b", "contested_a"}
    fields = ["id", "amount", "currency"]
    address = "https://93.184.216.34"
    item = {
        "type": "object",
        "x-primary-key": "id",
        "properties": {f: {"type": "string"} for f in fields},
    }
    body = {"content": {"application/json": {"schema": {"$ref": "#/components/schemas/Item"}}}}
    contract = {
        "openapi": "3.0.3",
        "components": {"schemas": {"Item": item}},
        "paths": {"/Item": {"post": {"requestBody": body}, "get": {"responses": {}}}},
    }
    cfg = YAMLConnectorSpec.model_validate(
        dict(
            system_name="Item",
            base_url=address,
            entities={
                "Item": dict(
                    fields=[
                        dict(name=f, field_type="string", is_primary_key=f == "id") for f in fields
                    ],
                    insert=dict(method="POST", path="/Item"),
                    read=dict(path="/Item"),
                )
            },
        )
    )
    xml = b"""<edmx:Edmx xmlns:edmx="http://docs.oasis-open.org/odata/ns/edmx" Version="4.0">
      <edmx:DataServices><Schema xmlns="http://docs.oasis-open.org/odata/ns/edm" Namespace="Test">
        <EntityType Name="Payment"><Key><PropertyRef Name="id"/></Key>
          <Property Name="id" Type="Edm.String" Nullable="false"/>
          <Property Name="amount" Type="Edm.String"/>
          <Property Name="currency" Type="Edm.String"/>
        </EntityType>
        <EntityContainer Name="Store"><EntitySet Name="Item" EntityType="Test.Payment"/>
        </EntityContainer>
      </Schema></edmx:DataServices></edmx:Edmx>"""
    writes = []
    pages = []

    def respond(req):
        if req.url.path == "/openapi.json":
            assert api == "openapi" and req.method == "GET"
            return httpx.Response(200, json=contract)
        if req.url.path == "/$metadata":
            assert api == "odata" and req.method == "GET"
            return httpx.Response(200, content=xml)
        if req.url.path == "/$batch":
            assert api == "odata" and visit == 0 and req.method == "POST"
            replies = []
            with closing(sqlite3.connect(root / "dst.db")) as db, db:
                for op in json.loads(req.content)["requests"]:
                    assert op["method"] == "POST"
                    data = op["body"]
                    writes.append(data["id"])
                    db.execute("INSERT INTO Item VALUES(?,?,?)", tuple(data[f] for f in fields))
                    replies.append({"id": op["id"], "status": 201, "body": data})
            return httpx.Response(200, json={"responses": replies})
        assert req.url.path == "/Item"
        if req.method == "POST":
            assert visit == 0
            data = json.loads(req.content)
            writes.append(data["id"])
            with closing(sqlite3.connect(root / "dst.db")) as db, db:
                db.execute("INSERT INTO Item VALUES(?,?,?)", tuple(data[f] for f in fields))
            return httpx.Response(201, json=data)
        assert req.method == "GET"
        stored = read(root, "SELECT id,amount,currency FROM Item ORDER BY id")
        rows = [dict(zip(fields, row, strict=True)) for row in stored]
        if visit == 1 and (
            mode in ("both", "clean_b")
            or (mode in {"probe", "contested_a"} and not pages)
            or (mode == "scan" and pages)
        ):
            rows.append({**rows[0], "amount": "9.98"})
        if visit == 1 and mode == "contested_a" and pages:
            # A was repeated by the key probe. The field response alone would blame A.
            rows[0]["amount"] = "9.98"
        if visit in (2, 3):
            for row in rows:
                row.pop("amount")
        if (api == "odata" and "$select" in req.url.params) or (
            mode in {"probe", "contested_a"} and visit == 1 and not pages
        ):
            rows = [{"id": row["id"]} for row in rows]
        pages.append([(row["id"], row.get("amount")) for row in rows])
        return httpx.Response(200, json={"value": rows} if api == "odata" else rows)

    source = NoSource()
    reports = []
    terminal_events = []
    for visit in range(6):
        if visit == 1 and wrong_b:
            change(root, "UPDATE Item SET amount='10.02' WHERE id='B'")
        if visit == 5:
            change(root, "UPDATE Item SET amount='10.00' WHERE id='B'")
        pages.clear()
        transport = httpx.MockTransport(respond)
        target = (
            YAMLSpecConnector(cfg, inner_transport=transport)
            if api == "yaml"
            else OpenAPIConnector(address, inner_transport=transport)
            if api == "openapi"
            else ODataConnector(
                address, batch_format="json", enable_csrf_handshake=False, inner_transport=transport
            )
        )
        async with aclosing(target):
            outcome = await run(root, target, spec, source=source if visit else None)
        report = outcome.reconciliation
        assert report is not None, outcome
        reports.append(report)
        assert sorted(writes) == ["A", "B"] and not source.calls
        with closing(StateStore(root / "state.db")) as state:
            if visit == 0:
                original = audit(state.conn)
            assert audit(state.conn) == original
            _, end = terminal(state)
            terminal_events.append(end.event_type)
            assert end.payload["report_revision"] == report.report_revision
        with closing(
            ControlPlaneManager(state_db_path=root / "state.db", vault=MemoryVault())
        ) as mgr:
            summary = mgr.get_run_summary("r")["reconciliation"]
            cert, _ = mgr.generate_certificate("r")
            assert (
                summary
                == report.model_dump(mode="json")
                == cert.reconciliation.model_dump(mode="json")
            )
        if visit == 1 and mode != "normal":
            assert report.entities[0].repeated_destination_ids
            for check in report.entities[0].financial_checks:
                assert all(b.observed_sum is None for b in check.buckets)
        if visit in (1, 2, 3):
            actual = read(root, "SELECT amount FROM Item WHERE id='B'")
            assert actual == [("10.02" if wrong_b else "10.00",)]
        if visit == 1:
            assert 1 <= len(pages) <= 2
            assert all(sum(k == "B" for k, _ in page) == 1 for page in pages)
        assert report.execution_status == "COMPLETE"
    assert reports[0].passed and reports[5].passed
    assert reports[1].verification_status == "FAILED"
    if not wrong_b:
        assert reports[4].passed
        assert all(r.verification_status == "UNAVAILABLE" for r in reports[2:4])
    else:
        assert reports[4].verification_status == "FAILED"
        for r in reports[2:4]:
            assert r.verification_status == "FAILED"
            unresolved(r.entities[0], reports[1].report_revision)
    first = reports[1].entities[0]
    (issue,) = [i for i in first.check_issues if i.kind == "financial"]
    assert issue.observation == ("FAILED" if wrong_b else "UNAVAILABLE")
    assert terminal_events[2:4] == ["RUN_FAILED" if wrong_b else "RUN_COMPLETED"] * 2
    assert read(root, "SELECT id,amount FROM Item ORDER BY id") == [
        ("A", "10.00"),
        ("B", "10.00"),
        ("Z", "9.99"),
    ]
