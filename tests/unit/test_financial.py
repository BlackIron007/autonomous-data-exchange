"""Physical amount checks across dispatch, durable publication and observation."""

import asyncio
import base64
import hashlib
import json
import re
import sqlite3
import zlib
from contextlib import aclosing, closing
from decimal import localcontext

import httpx
import pyarrow as pa
import pytest
from fastapi.testclient import TestClient
from test_shared_execution import Target, read, undo
from test_standard_relationships import root, run, setup  # noqa: F401

from gtadx.api.app import create_control_plane_app
from gtadx.api.manager import ControlPlaneManager
from gtadx.connectors.yaml_spec import YAMLConnectorSpec, YAMLSpecConnector
from gtadx.engine.financial import minor_units, render
from gtadx.engine.runner import MigrationRunner
from gtadx.engine.state import StateStore
from gtadx.hitl.gates import GateName
from gtadx.schema.ir import EntityMapping, FinancialControl, MappingSpec, normalize_field_type


def mapping(names=("East",), scale=2, precision=30):
    return MappingSpec.model_validate(
        dict(
            entities=[
                dict(
                    source_entity=name,
                    target_entity="Item",
                    field_mappings=[
                        dict(source_field=s, target_field=t)
                        for s, t in (("uid", "id"), ("amt", "amount"), ("cc", "currency"))
                    ],
                    financial_controls=[
                        dict(
                            amount_field="amount",
                            currency_field="currency",
                            precision=precision,
                            scale=scale,
                        )
                    ],
                )
                for name in names
            ]
        )
    )


def prepare(root, rows, *, names=("East",), constraint=""):  # noqa: F811
    setup(
        root,
        "".join(
            f"CREATE TABLE {name}(id INTEGER PRIMARY KEY,uid TEXT,amt TEXT,cc TEXT);"
            for name in names
        ),
        f"CREATE TABLE Item(id TEXT PRIMARY KEY,amount TEXT,currency TEXT{constraint});"
        "INSERT INTO Item VALUES('Z','9.99','XYZ');",
    )
    with closing(sqlite3.connect(root / "src.db")) as db, db:
        for name in names:
            db.executemany(
                f"INSERT INTO {name}(uid,amt,cc) VALUES(?,?,?)",
                rows[name] if isinstance(rows, dict) else rows,
            )


def check(result):
    return result.reconciliation.entities[0].financial_checks[0]


def snapshot(root):  # noqa: F811
    rows = read(root, "SELECT id,amount,currency FROM Item ORDER BY id")
    assert ("Z", "9.99", "XYZ") in rows
    return {k: (a, c) for k, a, c in rows if k != "Z"}


@pytest.mark.parametrize(
    "patch",
    [
        dict(precision=0),
        dict(precision=39),
        dict(scale=31),
        dict(scale=True),
        dict(scale="2"),
        dict(currency_field=None),
        dict(fixed_currency="USD"),
        dict(currency_field=None, fixed_currency="eur"),
        dict(currency_field="amount"),
        dict(amount_field="typo"),
        dict(currency_field="missing"),
        dict(curency_field="cc"),
    ],
)
def test_policy_errors(patch):
    entity = mapping().entities[0].model_dump()
    entity["financial_controls"][0].update(patch)
    with pytest.raises(ValueError):
        EntityMapping.model_validate(entity)


def test_nonfinancial_serialization_and_bounded_arithmetic():
    entity = mapping().entities[0].model_dump()
    controls = entity.pop("financial_controls")
    assert EntityMapping.model_validate(entity).model_dump() == entity
    for edit in [
        {"financial_controls": controls * 2},
        {"financial_controls": controls, "numeric_reconcile_fields": ["amount"]},
    ]:
        with pytest.raises(ValueError):
            EntityMapping.model_validate({**entity, **edit})
    control = FinancialControl(amount_field="v", fixed_currency="JPY", precision=38, scale=0)
    with localcontext() as ctx:
        ctx.prec = 2
        assert minor_units("9" * 38, control) == 10**38 - 1
        with pytest.raises(ValueError):
            minor_units(10**38, control)
        assert render(10**38 + 1, 3) == "1" + "0" * 35 + ".001"


@pytest.mark.parametrize(
    ("initial", "changed", "scale", "wrong"),
    [
        ([("9007199254740992.00", "USD")], [("9007199254740992.01", "USD")], 2, 1),
        ([("1.00000000", "USD")], [("1.00000001", "USD")], 8, 1),
        ([("10.01", "USD"), ("19.99", "USD")], [("10.02", "USD"), ("19.98", "USD")], 2, 2),
        ([("1.00", "EUR"), ("1.00", "USD")], [("1.00", "USD"), ("1.00", "EUR")], 2, 2),
        ([("0.00", "EUR")], [(None, "EUR")], 2, 1),
        ([("0.00", "EUR")], [("0.00", None)], 2, 1),
        ([("0.00", "EUR")], [("0.001", "EUR")], 2, 1),
    ],
)
async def test_post_settlement_drift(root, initial, changed, scale, wrong):  # noqa: F811
    spec = mapping(scale=scale)
    prepare(root, [(str(i), *pair) for i, pair in enumerate(initial)])
    with closing(Target(root)) as target:
        first = await run(root, target, spec)
        assert first.state == "COMPLETED" and check(first).verification_status == "VERIFIED"
    with closing(sqlite3.connect(root / "dst.db")) as db, db:
        db.executemany(
            "UPDATE Item SET amount=?, currency=? WHERE id=?",
            [(*pair, str(i)) for i, pair in enumerate(changed)],
        )
    with closing(Target(root)) as target:
        result = await run(root, target, spec)
        assert result.state == "FAILED" and result.reconciliation.execution_status == "COMPLETE"
        assert check(result).verification_status == "FAILED"
        assert check(result).mismatch_count == wrong
        assert not target.calls and list(snapshot(root).values()) == changed
        if wrong == 2:
            assert all(
                b.expected_sum == b.observed_sum and b.expected_count == b.observed_count
                for b in check(result).buckets
            )


async def test_invalid_cells_are_never_sent(root):  # noqa: F811
    bad = [None, "", " ", "1,23", "NaN", "Infinity", "1e2", "1.001", "100", "0" * 129]
    rows = [(str(i), a, "USD") for i, a in enumerate(bad)]
    rows.extend([("X", "1", None), ("Y", "1", "GbP"), ("A", "-0.000", "GBP")])
    prepare(root, rows)
    with closing(Target(root)) as dst:
        for _ in range(2):
            result = await run(root, dst, mapping(precision=4))
            assert result.state == "QUARANTINE_REVIEW"
            assert result.blocked_count == len(rows) - 1
            assert check(result).verification_status == "FAILED"
            assert snapshot(root) == {"A": ("0.00", "GBP")}
        assert len(dst.calls) == 1


@pytest.mark.parametrize("reverse", [True, False])
async def test_shared_scopes_and_independent_minor_unit_oracle(root, reverse):  # noqa: F811
    names = ("West", "East", "Empty") if reverse else ("East", "West", "Empty")
    rows = {
        "East": [
            ("A", "0.1", "USD"),
            ("B", "0.2", "USD"),
            ("C", "-0.05", "USD"),
            ("D", "0", "USD"),
            ("skip", "1.00", "USD"),
        ],
        "West": [("E", "17", "JPY")],
        "Empty": [],
    }
    prepare(root, rows, names=names)
    spec = mapping(names)
    spec.by_source("West").financial_controls = [
        FinancialControl(amount_field="amount", precision=3, scale=0, fixed_currency="JPY")
    ]
    spec.by_source("East").business_rules = [
        dict(
            rule_id="omit",
            entity="East",
            rule_text="omit",
            exclude_where_sql="uid='skip'",
        )
    ]
    with closing(Target(root)) as dst:
        for attempt in range(2):
            result = await run(root, dst, spec)
            assert result.state == "COMPLETED"
            assert len(dst.calls) == 2 and dst.scans == attempt + 1
            checks = {
                e.source_entity: e.financial_checks[0] for e in result.reconciliation.entities
            }
            assert checks["East"].buckets[0].expected_sum == "0.25"
            assert checks["West"].buckets[0].observed_sum == "17"
            assert checks["Empty"].buckets == [] and checks["Empty"].observed_count == 0
            actual = snapshot(root)
            assert actual.pop("E") == ("17", "JPY")
            cents = {k: int(a.replace(".", "")) for k, (a, c) in actual.items() if c == "USD"}
            assert cents == {"A": 10, "B": 20, "C": -5, "D": 0}
            assert sum(cents.values()) == 25
        assert (await undo(root, dst, spec)).state == "ROLLED_BACK"
        assert not snapshot(root)


@pytest.mark.parametrize("n", [5000, 5001])
async def test_reopen_after_commit_before_report(root, n):  # noqa: F811
    class Stop(StateStore):
        def settle_write(self, *args, **kwargs):
            super().settle_write(*args, **kwargs)
            raise asyncio.CancelledError

    prepare(root, [(str(i), "1.002", "KWD") for i in range(n)])
    spec = mapping(scale=3, precision=4)
    with closing(Target(root)) as dst, pytest.raises(asyncio.CancelledError):
        await run(root, dst, spec, store=Stop(root / "state.db"))
    assert len(snapshot(root)) == n
    with closing(Target(root)) as dst:
        for _ in range(2):
            result = await run(root, dst, spec)
            assert result.state == "COMPLETED" and not dst.calls
            bucket = check(result).buckets[0]
            assert bucket.expected_sum == bucket.observed_sum
            assert int(bucket.observed_sum.replace(".", "")) == n * 1002


@pytest.mark.parametrize("mode", ["id", "write", "float", "omitted", "later", "duplicate"])
async def test_observation_strength_and_page_drift(root, mode):  # noqa: F811
    class Pages(Target):
        async def read_batches(self, *args, **kwargs):
            if mode == "id":
                raise NotImplementedError
            yield pa.table({"id": [], "amount": []})
            for key, (value, currency) in snapshot(root).items():
                row = {"id": key, "amount": value, "currency": currency}
                if key == "B":
                    if mode == "omitted":
                        del row["currency"]
                    if mode == "float":
                        row["amount"] = 1.0
                    if mode == "later":
                        row["amount"] = "1.00001"
                    row = dict(reversed(row.items()))
                yield pa.Table.from_pylist([row])
            if mode == "duplicate":
                yield pa.Table.from_pylist([row])

    prepare(root, [("A", "1", "GBP"), ("B", "1", "USD")])
    with closing(Pages(root, readable=mode != "write")) as target:
        result = await run(root, target, mapping())
        e = result.reconciliation.entities[0]
        assert e.actual_target_rows == (None if mode == "write" else 2)
        if mode in {"duplicate", "later"}:
            assert result.state == "FAILED" and check(result).verification_status == "FAILED"
        else:
            assert result.state == "COMPLETED" and not result.reconciliation.passed
            assert check(result).verification_status == "UNAVAILABLE"
        assert all(b.observed_sum is None for b in check(result).buckets)


@pytest.mark.parametrize("mode", ["exact", "changed", "write", "missing", "exponent"])
async def test_http_numeric_tokens_and_independent_sql_storage(root, mode):  # noqa: F811
    setup(
        root,
        "",
        "CREATE TABLE Item(id TEXT PRIMARY KEY,amount TEXT,currency TEXT);"
        "INSERT INTO Item VALUES('Z','9.99','XYZ');",
    )
    writes = []

    def connector(name, fields, transport, readable=True):
        config = dict(
            fields=[dict(name="id", field_type="string", is_primary_key=True)]
            + [
                dict(name=field, field_type=normalize_field_type(kind))
                for field, kind in fields.items()
            ],
            insert=dict(method="POST", path="/rows"),
        )
        if readable:
            config["read"] = dict(path="/rows")
        profile = YAMLConnectorSpec.model_validate(
            dict(
                system_name=name,
                base_url="https://93.184.216.34",
                entities={name: config},
            )
        )
        return YAMLSpecConnector(profile, inner_transport=httpx.MockTransport(transport))

    def source(req):
        assert req.method == "GET"
        value = "1.0e2" if mode == "exponent" else "9007199254740992.01"
        return httpx.Response(
            200, content=('[{"id":"1","uid":"A","amt":' + value + ',"cc":"USD"}]')
        )

    def destination(req):
        if req.method == "POST":
            payload = json.loads(req.content)
            assert payload["amount"] == "9007199254740992.01"
            writes.append(payload["id"])
            with closing(sqlite3.connect(root / "dst.db")) as db, db:
                db.execute(
                    "INSERT INTO Item VALUES(?,?,?)",
                    (
                        payload["id"],
                        "9007199254740992.02" if mode == "changed" else payload["amount"],
                        payload["currency"],
                    ),
                )
            return httpx.Response(201, json=payload)
        assert req.method == "GET" and mode != "write"
        records = []
        for k, value, unit in read(root, "SELECT * FROM Item ORDER BY id DESC"):
            token = "" if mode == "missing" else ',"amount":' + value
            records.append('{"id":"' + k + '","currency":"' + unit + '"' + token + "}")
        return httpx.Response(200, content="[" + ",".join(records) + "]")

    for _ in range(2):
        async with (
            aclosing(
                connector("East", {"uid": "string", "amt": "decimal", "cc": "string"}, source)
            ) as src,
            aclosing(
                connector(
                    "Item", {"amount": "string", "currency": "string"}, destination, mode != "write"
                )
            ) as dst,
        ):
            result = await run(root, dst, mapping(), source=src)
            if mode == "exponent":
                assert result.blocked_count == 1 and not writes and not snapshot(root)
                continue
            assert writes == ["A"]
            assert snapshot(root)["A"][0].endswith("02" if mode == "changed" else "01")
            expected = {"changed": "FAILED", "exact": "VERIFIED"}.get(mode, "UNAVAILABLE")
            assert check(result).verification_status == expected
            assert result.state == ("FAILED" if mode == "changed" else "COMPLETED")
            assert check(result).buckets[0].observed_sum == (
                snapshot(root)["A"][0] if mode in ("changed", "exact") else None
            )


@pytest.mark.parametrize("damage", ["unit", "scale", "remove", "payload", "receipt"])
async def test_policy_and_evidence_are_frozen(root, damage):  # noqa: F811
    prepare(root, [("A", "1", "USD")])
    spec = mapping()
    with closing(Target(root)) as dst:
        assert (await run(root, dst, spec)).state == "COMPLETED"
        with closing(StateStore(root / "state.db")) as store:
            ledger = MigrationRunner(store).ledger
            before = ledger.get_reconciliation_report("r")
            assert store.get_run_state("r") == "COMPLETED"
            if damage in {"receipt", "payload"}:
                with closing(sqlite3.connect(root / "state.db")) as other, other:
                    if damage == "receipt":
                        other.execute("DELETE FROM write_intents")
                    else:
                        other.execute("UPDATE record_states SET payload_json='{}'")
                assert store.get_run_state("r") == "FAILED"
                current = ledger.current_verification("r")
                assert not current["passed"] and current["verification_status"] == "UNAVAILABLE"
            else:
                controls = spec.entities[0].financial_controls
                if damage == "remove":
                    controls.clear()
                else:
                    patch = (
                        dict(scale=3)
                        if damage == "scale"
                        else dict(
                            currency_field=None,
                            fixed_currency="USD",
                        )
                    )
                    controls[0] = controls[0].model_copy(update=patch)
            result = await run(root, dst, spec)
            assert result.state == "QUARANTINE_REVIEW"
            assert ledger.get_reconciliation_report("r") == before
            assert len(dst.calls) == 1 and snapshot(root) == {"A": ("1.00", "USD")}


async def test_interrupted_dispatch_never_replays(root):  # noqa: F811
    class Lost(Target):
        async def write_batch(self, *args, **kwargs):
            await super().write_batch(*args, **kwargs)
            raise asyncio.CancelledError

    prepare(root, [("A", "1", "USD")])
    with closing(Lost(root)) as dst, pytest.raises(asyncio.CancelledError):
        await run(root, dst, mapping())
    with closing(Target(root)) as dst:
        assert (await run(root, dst, mapping())).state == "QUARANTINE_REVIEW"
        assert not dst.calls and snapshot(root) == {"A": ("1.00", "USD")}


def pdf_text(pdf):
    # Decode ReportLab's native page content streams independently of the renderer.
    return b" ".join(
        zlib.decompress(base64.a85decode(stream.strip(), adobe=True))
        for stream in re.findall(rb"\bstream\r?\n(.*?)endstream", pdf, flags=re.S)
    ).decode("latin1")


def test_api_approval_event_and_sealed_reports(root, monkeypatch):  # noqa: F811
    monkeypatch.delenv("GTADX_API_TOKEN", raising=False)
    monkeypatch.setenv("GTADX_LLM_PROVIDER", "deterministic")
    prepare(root, [("private-row-key", "-9007199254740992.01", "USD")])
    mgr = ControlPlaneManager(state_db_path=root / "control.db")
    with TestClient(create_control_plane_app(mgr)) as client:
        for name in ("src", "dst"):
            assert (
                client.post(
                    "/connections",
                    json=dict(
                        conn_id=name,
                        protocol="sql",
                        endpoint_url=f"sqlite:///{root / (name + '.db')}",
                    ),
                ).status_code
                == 200
            )
        spec = mapping().model_dump()
        controls = spec["entities"][0].pop("financial_controls")
        created = client.post(
            "/runs",
            json=dict(
                source_conn_id="src",
                target_conn_id="dst",
                run_id="r",
                mapping=spec,
            ),
        )
        assert created.json()["state"] == "AWAITING_SCHEMA_APPROVAL"
        gate = "/runs/r/gates/schema_approval"
        previous = client.get(gate).json()["artifact_hash"]
        spec["entities"][0]["financial_controls"] = controls
        preview = client.post(
            "/mappings/preview",
            json=dict(
                source_conn_id="src",
                target_conn_id="dst",
                entity_mapping=spec["entities"][0],
                sample_rows=[
                    {"id": i, "uid": str(i), "amt": value, "cc": "USD"}
                    for i, value in enumerate(["9007199254740992.1", "1.001", None, 1.0])
                ],
            ),
        ).json()["rows"]
        assert preview[0]["target_row"]["amount"] == "9007199254740992.10"
        for row in preview[1:]:
            assert row["target_row"]["amount"] is None
            assert row["cell_warnings"]["amount"][0]["code"] == "invalid_financial_value"
        edited = client.put("/mappings/working", json=dict(mapping=spec, run_id="r"))
        assert edited.json()["mapping"] == spec
        current = client.get(gate).json()
        assert current["artifact_hash"] == edited.json()["gate1_artifact_hash"] != previous
        assert current["payload"]["mapping"]["entities"][0]["financial_controls"] == controls
        for name in ("schema_approval", "hygiene_approval", "execution_approval"):
            artifact = client.get("/runs/r/gates/" + name).json()
            assert (
                client.post(
                    "/runs/r/approve",
                    json=dict(
                        gate=name,
                        approver="operator",
                        expected_artifact_hash=artifact["artifact_hash"],
                    ),
                ).status_code
                == 200
            )
            assert client.post("/runs/r/resume", json={}).status_code == 200
        summary = client.get("/runs/r").json()
        assert summary["state"] == "COMPLETED" and summary["reconciliation"]["passed"]
        report = summary["reconciliation"]
        checks = report["entities"][0]["financial_checks"]
        events = client.get("/runs/r/events").json()
        parity = next(e["payload"] for e in events if e["event_type"] == "PARITY_VERIFIED")
        assert parity["financial_checks"]["East"] == checks
        url = "/runs/r/certificate"
        certificate = client.get(url).json()
        seal = certificate.pop("certificate_sha256")
        certificate.pop("generated_at_utc")
        assert (
            hashlib.sha256(
                json.dumps(
                    certificate,
                    sort_keys=True,
                    separators=(",", ":"),
                ).encode()
            ).hexdigest()
            == seal
        )
        assert certificate["reconciliation"] == report
        for content in (
            json.dumps(certificate),
            client.get(url + "?format=html").text,
            pdf_text(client.get(url + "?format=pdf").content),
        ):
            assert "-9007199254740992.01" in content and "USD" in content
            assert "private-row-key" not in content and "XYZ" not in content
        assert client.put("/mappings/working", json=dict(mapping=spec, run_id="r")).is_error
    assert snapshot(root) == {"private-row-key": ("-9007199254740992.01", "USD")}


@pytest.mark.parametrize("reject", [False, True])
async def test_atomic_storage_and_resume(root, reject):  # noqa: F811
    setup(
        root,
        "CREATE TABLE East(id INTEGER PRIMARY KEY,uid TEXT,amt TEXT,cc TEXT,"
        "ref INTEGER REFERENCES East(id));"
        "INSERT INTO East VALUES (1,'A','9007199254740992.01','USD',1);",
        "CREATE TABLE Item(id TEXT PRIMARY KEY,amount TEXT,currency TEXT,"
        "ref TEXT NOT NULL REFERENCES Item(id));"
        "INSERT INTO Item VALUES('Z','9.99','XYZ','Z');",
    )
    spec = mapping().model_dump()
    spec["entities"][0]["field_mappings"].append(dict(source_field="ref", target_field="ref"))
    spec = MappingSpec.model_validate(spec)
    cfg = YAMLConnectorSpec.from_yaml("""
system_name: fixture
base_url: https://93.184.216.34
composite_graph: {path: /graphs}
entities:
  Item: {insert: {method: POST, path: /Item}}
""")
    calls = []

    def post(request):
        (op,) = json.loads(request.content)["graphs"][0]["compositeRequest"]
        member = op["body"]
        calls.append(member["id"])
        if not reject:
            with closing(sqlite3.connect(root / "dst.db")) as db, db:
                db.execute(
                    "INSERT INTO Item VALUES(?,?,?,?)",
                    (member["id"], member["amount"], member["currency"], member["id"]),
                )
        return httpx.Response(
            200,
            json={
                "graphs": [
                    {
                        "graphId": "g0",
                        "isSuccessful": not reject,
                        "graphResponse": {
                            "compositeResponse": [
                                dict(
                                    referenceId=op["referenceId"],
                                    httpStatusCode=400 if reject else 201,
                                    body={} if reject else {"id": member["id"]},
                                )
                            ],
                        },
                    }
                ]
            },
        )

    for attempt in range(2):
        async with aclosing(
            YAMLSpecConnector(cfg, inner_transport=httpx.MockTransport(post))
        ) as api:
            with closing(Target(root)) as dst:
                dst.supports_atomic_graph = True
                dst.write_atomic_graph_cluster = api.write_atomic_graph_cluster
                result = await run(root, dst, spec)
                # Only a confirmed atomic refusal is eligible for an explicit retry.
                assert calls == ["A"] * (attempt + 1 if reject else 1) and not dst.calls
                if reject:
                    assert result.state == "QUARANTINE_REVIEW" and not snapshot(root)
                    if result.reconciliation:
                        assert not check(result).buckets
                else:
                    assert result.state == "COMPLETED" and snapshot(root) == {
                        "A": ("9007199254740992.01", "USD"),
                    }
                    assert check(result).buckets[0].observed_sum == "9007199254740992.01"


@pytest.mark.parametrize(
    ("field", "replacement", "succeeds"),
    [
        ("amount", "9007199254740992.01", True),
        ("currency", "CAD", True),
        ("amount", "1.00", False),
    ],
)
async def test_gate_four_replaces_only_settled_values(
    root,  # noqa: F811
    monkeypatch,
    field,
    replacement,
    succeeds,
):
    prepare(
        root,
        [("A", "1.00", "USD"), ("B", "0.10", "CAD")],
        constraint=", CHECK(amount!='1.00' OR currency!='USD')",
    )
    spec = mapping()
    with closing(Target(root)) as dst:
        result = await run(root, dst, spec)
        assert result.state == "QUARANTINE_REVIEW"
        assert check(result).expected_count == 1 and snapshot(root) == {"B": ("0.10", "CAD")}

    def repair(**kwargs):
        return dict(target_field=field, repair_sql=f"'{replacement}'", rationale="Correction")

    monkeypatch.setattr("gtadx.engine.self_heal._synthesize_deterministic_repair", repair)
    for attempt in range(2):
        with closing(Target(root)) as dst, closing(StateStore(root / "state.db")) as state:
            engine = MigrationRunner(state)
            options = dict(run_id="r", mapping=spec, target_catalog=await dst.discover_schema())
            if not attempt:
                plan = await engine.propose_self_heal(**options)
                assert len(plan.proposals) == 1
                engine.approve_gate(
                    run_id="r", gate=GateName.QUARANTINE_RESOLUTION, approver="operator"
                )
            await engine.apply_self_heal(**options, target=dst)
            assert len(dst.calls) == 1 - attempt
            if succeeds:
                assert state.get_run_state("r") == "COMPLETED"
                report = engine.ledger.current_verification("r")
                assert report["passed"]
                buckets = report["entities"][0]["financial_checks"][0]["buckets"]
                sums = {b["currency"]: b["observed_sum"] for b in buckets}
                assert sums == (
                    {"CAD": "1.10"}
                    if field == "currency"
                    else {"CAD": "0.10", "USD": "9007199254740992.01"}
                )
                assert snapshot(root)["A"] == (
                    ("1.00", "CAD") if field == "currency" else (replacement, "USD")
                )
                assert (
                    state.conn.execute("SELECT COUNT(*) FROM financial_snapshots").fetchone()[0]
                    >= 2
                )
            else:
                assert state.get_run_state("r") == "QUARANTINE_REVIEW"
                assert "A" not in snapshot(root)

    if succeeds:
        with closing(StateStore(root / "state.db")) as state:
            ledger = MigrationRunner(state).ledger
            submitted = snapshot(root)
            assert ledger.current_verification("r")["passed"]
            with state.conn:
                state.conn.execute(
                    "DELETE FROM hitl_decisions WHERE gate=?", (GateName.QUARANTINE_RESOLUTION,)
                )
            assert ledger.current_verification("r")["verification_status"] == "UNAVAILABLE"
            assert ledger.get_reconciliation_report("r")["passed"]
            assert snapshot(root) == submitted


async def test_quoted_fields_exact_picklist_and_widened_sum(root):  # noqa: F811
    setup(
        root,
        "CREATE TABLE East(id INTEGER PRIMARY KEY,uid TEXT,amt TEXT,cc TEXT);"
        "INSERT INTO East VALUES (1,'A','9.99','usd'),(2,'B','9.99','usd');",
        'CREATE TABLE Item(id TEXT PRIMARY KEY,"gross""value" TEXT,currency TEXT,net TEXT);',
    )
    entity = mapping(precision=3).model_dump()["entities"][0]
    entity["field_mappings"][1]["target_field"] = 'gross"value'
    entity["field_mappings"][2].update(mapping_kind="picklist", picklist_map={"usd": "USD"})
    entity["field_mappings"].append(
        dict(
            source_field="amt",
            target_field="net",
            mapping_kind="picklist",
            picklist_map={"9.99": "1.002"},
        )
    )
    entity["financial_controls"][0]["amount_field"] = 'gross"value'
    entity["financial_controls"].append(
        dict(amount_field="net", precision=4, scale=3, fixed_currency="KWD")
    )
    spec = MappingSpec.model_validate(dict(entities=[entity]))
    with closing(Target(root)) as dst:
        result = await run(root, dst, spec)
        assert result.state == "COMPLETED"
        checks = result.reconciliation.entities[0].financial_checks
        assert [c.buckets[0].observed_sum for c in checks] == ["19.98", "2.004"]
        assert read(root, "SELECT * FROM Item ORDER BY id") == [
            (key, "9.99", "USD", "1.002") for key in ("A", "B")
        ]


async def test_uploaded_decimal_text_is_preserved_before_inference(root):  # noqa: F811
    from gtadx.connectors.file_upload import FileUploadConnector

    prepare(root, [])
    payload = b"id,uid,amt,cc\n1,A,9007199254740992.01,USD\n2,B,1.001,USD\n"
    with (
        closing(FileUploadConnector(filename="East.csv", payload=payload)) as src,
        closing(Target(root)) as dst,
    ):
        (name,) = (await src.discover_schema()).entities
        result = await run(root, dst, mapping((name,)), source=src)
        assert result.blocked_count == 1
        assert snapshot(root) == {"A": ("9007199254740992.01", "USD")}


@pytest.mark.parametrize("lossy", ["source", "target"])
async def test_native_float_never_becomes_approved_text(root, lossy):  # noqa: F811
    src = "REAL" if lossy == "source" else "TEXT"
    tgt = "REAL" if lossy == "target" else "TEXT"
    setup(
        root,
        f"CREATE TABLE East(id INTEGER PRIMARY KEY,uid TEXT,amt {src},cc TEXT);"
        "INSERT INTO East VALUES (1,'A','9007199254740992.01','USD');",
        f"CREATE TABLE Item(id TEXT PRIMARY KEY,amount {tgt},currency TEXT);",
    )
    with closing(Target(root)) as dst:
        if lossy == "target":
            with pytest.raises(ValueError, match="text fields"):
                await run(root, dst, mapping())
        else:
            assert (await run(root, dst, mapping())).blocked_count == 1
        assert not dst.calls and not read(root, "SELECT * FROM Item")


@pytest.mark.parametrize(
    "mode",
    [
        "interrupted",
        "wrong_then_interrupted",
        "timeout",
        "wrong_then_timeout",
        "case",
        "name_change",
    ],
)
async def test_partial_stream_and_exact_field_names(root, mode):  # noqa: F811
    class Pages(Target):
        async def read_batches(self, *args, **kw):
            stored = snapshot(root)
            for key, (value, unit) in stored.items():
                row = {"id": key, "currency": unit}
                name = "AMOUNT" if mode == "case" else "amount"
                row[name] = "1.01" if mode.startswith("wrong_then") else value
                if mode == "name_change":
                    row["irrelevant_" + key] = key
                yield pa.Table.from_pylist([row])
                if "interrupted" in mode:
                    raise NotImplementedError("Page fields unavailable")
                if "timeout" in mode:
                    raise TimeoutError("Page response unavailable")

    prepare(root, [("A", "1.00", "USD"), ("B", "1.00", "USD")])
    with closing(Pages(root)) as dst:
        result = await run(root, dst, mapping())
        required = {
            "interrupted": "UNAVAILABLE",
            "wrong_then_interrupted": "FAILED",
            "timeout": "UNAVAILABLE",
            "wrong_then_timeout": "FAILED",
            "case": "UNAVAILABLE",
            "name_change": "VERIFIED",
        }[mode]
        assert check(result).verification_status == required
        assert result.reconciliation.verification_status == required
        if "interrupted" in mode or "timeout" in mode:
            assert all(b.observed_sum is None for b in check(result).buckets)
        assert len(dst.calls) == 1


async def test_update_and_alias_are_counted_once(root):  # noqa: F811
    from gtadx.connectors.base import WriteEffect, WriteOperationResult

    class Upsert(Target):
        async def discover_schema(self):
            catalog = await super().discover_schema()
            catalog.entities["Item"].supports_upsert = True
            catalog.entities["Item"].external_id_field = "id"
            return catalog

        async def upsert_batch(self, entity, batch, **kw):
            self.calls.append(batch.num_rows)
            (row,) = batch.to_pylist()
            with closing(sqlite3.connect(root / "dst.db")) as db, db:
                assert (
                    db.execute(
                        "UPDATE Item SET amount=?,currency=? WHERE id=?",
                        (row["amount"], row["currency"], row["id"]),
                    ).rowcount
                    == 1
                )
            return [
                WriteOperationResult(
                    source_id=row["__source_id"],
                    target_id=row["id"],
                    status="SUCCEEDED",
                    effect=WriteEffect.UPDATED,
                )
            ]

    prepare(root, [("A", "2.00", "GBP"), ("A", "2.00", "GBP")])
    with closing(sqlite3.connect(root / "dst.db")) as db, db:
        db.execute("INSERT INTO Item VALUES ('A','5.00','EUR')")
    spec = mapping()
    spec.entities[0].fuzzy_match_fields = ["uid"]
    spec.entities[0].included_cluster_ids = ["East:1"]
    with closing(Upsert(root)) as dst:
        for _ in range(2):
            result = await run(root, dst, spec)
            assert result.state == "COMPLETED"
            assert check(result).observed_count == check(result).expected_count == 1
            assert check(result).buckets[0].observed_sum == "2.00"
            assert result.reconciliation.entities[0].merged_duplicates_count == 1
            assert dst.calls == [1]
            assert snapshot(root) == {"A": ("2.00", "GBP")}
        with closing(StateStore(root / "state.db")) as state:
            assert state.rollback_preflight("r")[1]


async def test_cycle_patch_has_no_second_amount(root):  # noqa: F811
    setup(
        root,
        "CREATE TABLE East(id INTEGER PRIMARY KEY,uid TEXT,amt TEXT,cc TEXT,"
        "ref INTEGER REFERENCES East(id));"
        "INSERT INTO East VALUES (1,'A','1.23','EUR',1);",
        "CREATE TABLE Item(id TEXT PRIMARY KEY,amount TEXT,currency TEXT,"
        "ref TEXT REFERENCES Item(id));INSERT INTO Item VALUES('Z','9.99','XYZ',NULL);",
    )
    spec = mapping().model_dump()
    spec["entities"][0]["field_mappings"].append(dict(source_field="ref", target_field="ref"))
    spec = MappingSpec.model_validate(spec)
    with closing(Target(root)) as dst:
        for _ in range(2):
            result = await run(root, dst, spec)
            assert result.state == "COMPLETED" and check(result).expected_count == 1
            assert len(dst.calls) == 2 and check(result).buckets[0].observed_sum == "1.23"
            assert read(root, "SELECT ref FROM Item WHERE id='A'") == [("A",)]
        assert (await undo(root, dst, spec)).state == "ROLLED_BACK"
        assert not snapshot(root)


@pytest.mark.parametrize("change", ["scale", "input", "picklist", "remove"])
async def test_unapproved_resume_does_not_replace_policy(root, change):  # noqa: F811
    from gtadx.connectors.sql import SQLConnector

    prepare(root, [("A", "1.00", "USD")])
    with closing(sqlite3.connect(root / "src.db")) as db, db:
        db.execute("ALTER TABLE East ADD COLUMN other TEXT")
        db.execute("UPDATE East SET other='999.00'")
    proposed = mapping(scale=3 if change == "scale" else 2)
    amount = proposed.entities[0].field_mappings[1]
    if change == "input":
        amount.source_field = "other"
    if change == "picklist":
        amount.mapping_kind = "picklist"
        amount.picklist_map = {"1.00": "999.00"}
    if change == "remove":
        proposed.entities[0].financial_controls = []
    with (
        closing(StateStore(root / "state.db")) as state,
        closing(SQLConnector(f"sqlite:///{root / 'src.db'}")) as src,
        closing(Target(root)) as dst,
    ):
        runner = MigrationRunner(state)
        first = await runner.run(run_id="r", source=src, target=dst, mapping=mapping())
        assert first.paused_gate == GateName.SCHEMA_APPROVAL
        runner.approve_gate(run_id="r", gate=GateName.SCHEMA_APPROVAL, approver="owner")
        result = await runner.run(
            run_id="r",
            source=src,
            target=dst,
            mapping=proposed,
            auto_approve=True,
        )
        assert result.state == "QUARANTINE_REVIEW" and not dst.calls and not snapshot(root)
        gate = runner.ledger.get_gate_artifact("r", GateName.SCHEMA_APPROVAL)
        assert gate["artifact_hash"] == first.paused_artifact_hash


async def test_mixed_checks_and_long_paginated_report(root):  # noqa: F811
    from gtadx.engine.certificate import AuditCertificateGenerator

    name = "net<" + "custom" * 35 + ">"
    units = ["A" + chr(65 + i // 26) + chr(65 + i % 26) for i in range(120)]
    rows = [(str(i), "-9007199254740992.01", unit) for i, unit in enumerate(units)]
    prepare(root, rows)
    with closing(sqlite3.connect(root / "dst.db")) as db, db:
        db.execute(f'ALTER TABLE Item ADD COLUMN "{name}" TEXT')
        db.execute("ALTER TABLE Item ADD COLUMN missing TEXT")
    entity = mapping().entities[0].model_dump()
    for field in (name, "missing"):
        entity["field_mappings"].append(dict(source_field="amt", target_field=field))
        entity["financial_controls"].append(
            dict(amount_field=field, precision=30, scale=2, fixed_currency="EUR"),
        )
    spec = MappingSpec.model_validate(dict(entities=[entity]))

    class Redacted(Target):
        async def read_batches(self, *args, **kwargs):
            async for page in super().read_batches(*args, **kwargs):
                yield page.drop(["missing"])

    with closing(Redacted(root)) as dst:
        first = await run(root, dst, spec)
        assert first.reconciliation.verification_status == "UNAVAILABLE"
        with closing(sqlite3.connect(root / "dst.db")) as db, db:
            db.execute(f'UPDATE Item SET "{name}"=? WHERE id=?', ("-9007199254740992.02", "0"))
        result = await run(root, dst, spec)
        assert result.state == "FAILED" and len(dst.calls) == 1
        assert [
            c.verification_status for c in result.reconciliation.entities[0].financial_checks
        ] == [
            "VERIFIED",
            "FAILED",
            "UNAVAILABLE",
        ]
        assert snapshot(root)["0"] == ("-9007199254740992.01", units[0])
    with closing(StateStore(root / "state.db")) as state:
        renderer = AuditCertificateGenerator()
        cert = renderer.generate(
            run_id="r",
            state_store=state,
            ledger=MigrationRunner(state).ledger,
        )
        html = renderer.render_html(cert)
        assert "net&lt;" in html and "net<custom" not in html
        pdf = pdf_text(renderer.render_pdf(cert))
        for doc in (pdf, html):
            assert units[-1] in doc and "UNAVAILABLE" in doc and "100% Match" not in doc
            assert "-1080863910568919041.20" in doc and "-1080863910568919041.21" in doc
            assert "Observed N/A" in doc and "XYZ" not in doc


@pytest.mark.parametrize("mode", ["legacy", "exact"])
async def test_direct_reconciliation_without_expected_evidence(root, mode):  # noqa: F811
    from gtadx.engine.reconcile import ParityReconciler
    from gtadx.hitl.ledger import HITLLedger

    prepare(root, [])
    spec = mapping()
    if mode == "legacy":
        spec.entities[0].financial_controls = []
        spec.entities[0].numeric_reconcile_fields = ["amount"]
    with closing(Target(root)) as dst, closing(StateStore(root / "state.db")) as state:
        report = await ParityReconciler().reconcile(
            run_id="r",
            target_connector=dst,
            mapping=spec,
            target_catalog=await dst.discover_schema(),
            expected_source_tables={},
            raw_source_counts={"East": 1},
            merged_duplicate_counts={},
            quarantined_or_blocked_counts={},
            ledger=HITLLedger(state.conn),
        )
        assert report.verification_status == "UNAVAILABLE" and not report.passed
        assert not report.entities[0].source_numeric_sums


async def test_legacy_large_integer_and_decimal_controls(root):  # noqa: F811
    prepare(root, [("A", "9007199254740992", "USD"), ("B", "0.00000001", "USD")])
    spec = mapping()
    spec.entities[0].financial_controls = []
    spec.entities[0].numeric_reconcile_fields = ["amount"]
    with closing(Target(root)) as dst:
        first = await run(root, dst, spec)
        assert first.reconciliation.passed
        assert first.reconciliation.entities[0].source_numeric_sums == {
            "amount": "9007199254740992.00000001"
        }
        with closing(sqlite3.connect(root / "dst.db")) as db, db:
            db.execute("UPDATE Item SET amount='0.00000002' WHERE id='B'")
        result = await run(root, dst, spec)
        assert result.state == "FAILED" and len(dst.calls) == 1


async def test_submission_echo_is_not_a_destination_scan(root):  # noqa: F811
    class Echo(Target):
        async def write_batch(self, entity, batch, **kw):
            self.echo = batch
            return await super().write_batch(entity, batch, **kw)

        async def read_batches(self, *args, **kw):
            yield self.echo

    prepare(root, [("A", "1.00", "USD")])
    with closing(sqlite3.connect(root / "dst.db")) as db, db:
        db.execute(
            "CREATE TRIGGER drift AFTER INSERT ON Item BEGIN "
            "UPDATE Item SET amount='1.01' WHERE id=new.id; END"
        )
    with closing(Echo(root)) as dst:
        result = await run(root, dst, mapping())
        assert snapshot(root)["A"][0] == "1.01"
        assert check(result).verification_status == "UNAVAILABLE"
        assert check(result).buckets[0].observed_sum is None
        assert result.reconciliation.entities[0].actual_target_rows == 1


def test_compile_preserves_control_and_rejects_malformed_edits(root, monkeypatch):  # noqa: F811
    monkeypatch.delenv("GTADX_API_TOKEN", raising=False)
    monkeypatch.setenv("GTADX_LLM_PROVIDER", "deterministic")
    creation = "CREATE TABLE Item(id TEXT PRIMARY KEY,amount TEXT,currency TEXT);"
    setup(root, creation, creation)
    mgr = ControlPlaneManager(state_db_path=root / "control.db")
    with TestClient(create_control_plane_app(mgr)) as client:
        for name in ("src", "dst"):
            assert (
                client.post(
                    "/connections",
                    json=dict(
                        conn_id=name,
                        protocol="sql",
                        endpoint_url=f"sqlite:///{root / (name + '.db')}",
                    ),
                ).status_code
                == 200
            )
        controls = mapping().entities[0].model_dump()["financial_controls"]
        pair = dict(source_entity="Item", target_entity="Item", financial_controls=controls)
        conn = dict(source_conn_id="src", target_conn_id="dst")
        for route, body in (("compile", pair), ("compile-batch", dict(pairs=[pair]))):
            response = client.post("/mappings/" + route, json={**conn, **body})
            spec = response.json()["mapping_spec"]
            assert spec["entities"][0]["financial_controls"] == controls
        entity = spec["entities"][0]
        bad = entity.copy()
        bad["financial_control"] = bad.pop("financial_controls")
        assert client.put("/mappings/edit", json=dict(mapping=dict(entities=[bad]))).is_error
        for field in entity["field_mappings"]:
            if field["target_field"] == "amount":
                field.update(mapping_kind="picklist", picklist_map={"a": 0.01})
        assert client.put("/mappings/edit", json=dict(mapping=spec)).is_error


async def test_no_certification_from_rewritten_report(root):  # noqa: F811
    prepare(root, [("A", "1.00", "USD")])
    with closing(Target(root)) as dst:
        assert (await run(root, dst, mapping())).state == "COMPLETED"
    with closing(StateStore(root / "state.db")) as state:
        ledger = MigrationRunner(state).ledger
        report = ledger.get_reconciliation_report("r")
        assert ledger.current_verification("r")["passed"]
        report["entities"][0]["financial_checks"][0]["buckets"][0]["observed_sum"] = "42.00"
        with state.conn:
            state.conn.execute(
                "UPDATE reconciliation_reports SET report_json=?", (json.dumps(report),)
            )
        current = ledger.current_verification("r")
        assert not current["passed"] and current["verification_status"] == "UNAVAILABLE"
        assert not current["entities"][0]["financial_checks"][0]["buckets"]
        assert snapshot(root)["A"][0] == "1.00"


async def test_hidden_amount_cannot_be_certified_from_undeclared_reads(root):  # noqa: F811
    class Masked(Target):
        async def discover_schema(self):
            catalog = await super().discover_schema()
            catalog.entities["Item"].get_field("amount").readable = False
            return catalog

    prepare(root, [("A", "1.00", "USD")])
    with closing(Masked(root)) as dst:
        result = await run(root, dst, mapping())
        assert snapshot(root) == {"A": ("1.00", "USD")}
        assert check(result).verification_status == "UNAVAILABLE"
        assert check(result).buckets[0].observed_sum is None
        assert result.reconciliation.entities[0].actual_target_rows == 1


async def test_wide_totals_across_physical_pages_and_reopen(root):  # noqa: F811
    # The running and final sums both exceed DECIMAL(38, 2). The last cent
    # and an opposite first-page adjustment cancel only at bucket level.
    n = 10002
    text = "9" * 36 + ".99"
    prepare(root, [(str(i), text, "USD") for i in range(n)])
    spec = mapping(precision=38)
    with closing(Target(root)) as dst:
        first = await run(root, dst, spec)
        assert first.state == "COMPLETED" and dst.scans == 1
        b = check(first).buckets[0]
        assert b.expected_count == b.observed_count == n
        assert b.expected_sum == b.observed_sum
        assert int(b.expected_sum.replace(".", "")) == n * (10**38 - 1)
    with closing(sqlite3.connect(root / "dst.db")) as db, db:
        db.execute("UPDATE Item SET amount=? WHERE id='0'", (text[:-1] + "8",))
        db.execute("UPDATE Item SET amount=? WHERE id=?", ("1" + "0" * 36 + ".00", str(n - 1)))
    with closing(Target(root)) as dst:
        again = await run(root, dst, spec)
        assert again.state == "FAILED" and dst.scans == 1 and not dst.calls
        assert check(again).mismatch_count == 2
        assert "Invalid destination amount." in check(again).reasons
        assert check(again).buckets[0].observed_sum is None
        assert len(snapshot(root)) == n


@pytest.mark.parametrize("loss", ["approval", "snapshot", "report", "controls", "binding"])
async def test_history_and_events_require_retained_evidence(root, loss):  # noqa: F811
    prepare(root, [("A", "10.00", "EUR")])
    with closing(Target(root)) as dst:
        result = await run(root, dst, mapping())
        assert check(result).verification_status == "VERIFIED"
    with closing(StateStore(root / "state.db")) as state:
        ledger = MigrationRunner(state).ledger
        raw = ledger.get_reconciliation_report("r")
        before = state.conn.execute(
            "SELECT payload_json FROM run_events WHERE event_type='PARITY_VERIFIED'"
        ).fetchone()[0]
        with state.conn:
            if loss == "approval":
                state.conn.execute("DELETE FROM hitl_decisions WHERE gate='schema_approval'")
            elif loss == "snapshot":
                state.conn.execute("DELETE FROM financial_snapshots")
            elif loss == "report":
                state.conn.execute("DELETE FROM reconciliation_reports")
            elif loss == "binding":
                state.conn.execute("UPDATE write_intents SET financial_digest=NULL")
            else:
                raw["entities"][0].pop("financial_checks")
                state.conn.execute(
                    "UPDATE reconciliation_reports SET report_json=?", (json.dumps(raw),)
                )
        current = ledger.current_verification("r")
        assert state.get_run_state("r") == "FAILED"
        assert not current or (
            not current["passed"] and current["verification_status"] == "UNAVAILABLE"
        )
        events = state.list_events("r")
        assert not any(e.event_type == "RUN_COMPLETED" for e in events)
        event = next(e.payload for e in events if e.event_type == "PARITY_VERIFIED")
        assert event["verification_status"] == "UNAVAILABLE" and not event["passed"]
        check_event = event["financial_checks"]["East"][0]
        assert check_event["verification_status"] == "UNAVAILABLE"
        assert check_event["observed_count"] is None and not check_event["buckets"]
        assert (
            state.conn.execute(
                "SELECT payload_json FROM run_events WHERE event_type='PARITY_VERIFIED'"
            ).fetchone()[0]
            == before
        )
        assert snapshot(root) == {"A": ("10.00", "EUR")}


async def test_no_stale_success_replayed_after_new_observation(root):  # noqa: F811
    prepare(root, [("A", "10.00", "EUR")])
    with closing(Target(root)) as dst:
        assert (await run(root, dst, mapping())).state == "COMPLETED"
        with closing(sqlite3.connect(root / "dst.db")) as db, db:
            db.execute("UPDATE Item SET currency='USD' WHERE id='A'")
        assert (await run(root, dst, mapping())).state == "FAILED"
        assert len(dst.calls) == 1
    with closing(StateStore(root / "state.db")) as state:
        events = state.list_events("r")
        assert not any(e.event_type == "RUN_COMPLETED" for e in events)
        parity = [e.payload for e in events if e.event_type == "PARITY_VERIFIED"]
        assert parity[-1]["verification_status"] == "FAILED"
        assert not any(e["passed"] for e in parity)
        assert state.conn.execute("SELECT count(*) FROM financial_snapshots").fetchone()[0] == 2
        assert (
            state.conn.execute(
                "SELECT count(*) FROM run_events WHERE event_type='RUN_COMPLETED'"
            ).fetchone()[0]
            == 1
        )


@pytest.mark.parametrize("replacement", ["'1.001'", "'USD'", "CAST('1.01' AS REAL)", "1.01"])
async def test_unsafe_repair_is_never_proposed_or_sent(root, monkeypatch, replacement):  # noqa: F811
    prepare(root, [("A", "1.00", "USD")], constraint=", CHECK(amount!='1.00')")
    spec = mapping()
    with closing(Target(root)) as dst:
        assert (await run(root, dst, spec)).state == "QUARANTINE_REVIEW"
        assert len(dst.calls) == 1 and not snapshot(root)

    def repair(**kwargs):
        return dict(target_field="amount", repair_sql=replacement, rationale="Correction")

    monkeypatch.setattr("gtadx.engine.self_heal._synthesize_deterministic_repair", repair)
    with closing(Target(root)) as dst, closing(StateStore(root / "state.db")) as state:
        engine = MigrationRunner(state)
        plan = await engine.propose_self_heal(
            run_id="r", mapping=spec, target_catalog=await dst.discover_schema()
        )
        assert not plan.proposals and plan.unrepairable_reasons
        assert not dst.calls and not snapshot(root)


async def test_refusal_body_is_not_financial_evidence(root):  # noqa: F811
    class Refusal(Target):
        async def write_batch(self, *args, **kwargs):
            results = await super().write_batch(*args, **kwargs)
            for result in results:
                assert result.status == "REJECTED"
                result.error = "Check failed because of private-error-content"
            return results

    prepare(root, [("A", "1.00", "USD")], constraint=", CHECK(amount!='1.00')")
    with closing(Refusal(root)) as dst:
        result = await run(root, dst, mapping())
        assert result.state == "QUARANTINE_REVIEW" and not snapshot(root)
    manager = ControlPlaneManager(state_db_path=root / "state.db")
    with closing(manager.state) as state:
        quarantined = manager.get_quarantine_records("r")["quarantined"]
        assert len(quarantined) == 1 and "payload_json" not in quarantined[0]
        for evidence in (
            quarantined,
            state.list_events("r"),
            manager.export_run_records_csv("r"),
            manager.get_run_summary("r"),
            result.reconciliation,
        ):
            assert "private-error-content" not in str(evidence)


def test_numeric_tokens_are_local_to_approved_field_and_scope():
    from gtadx.strict_json import SourcePage, exact_scope

    raw = '[{"amount":9007199254740992.01, "other":1.5, "values":[[0.25]]}]'
    with exact_scope(frozenset({"amount"})):
        result = SourcePage(raw).body[0]
        assert result == {"amount": "9007199254740992.01", "other": 1.5, "values": [[0.25]]}
    assert isinstance(SourcePage(raw).body[0]["amount"], float)


async def test_decimal_declaration_does_not_recover_binary_storage(root):  # noqa: F811
    setup(
        root,
        "CREATE TABLE East(id INTEGER PRIMARY KEY,uid TEXT,amt DECIMAL(30,2),cc TEXT);"
        "INSERT INTO East VALUES (1,'A',1.234,'USD'),(2,'B',11,'GBP');",
        "CREATE TABLE Item(id TEXT PRIMARY KEY,amount TEXT,currency TEXT);",
    )
    with closing(sqlite3.connect(root / "src.db")) as db:
        assert db.execute("SELECT typeof(amt) FROM East ORDER BY id").fetchall() == [
            ("real",),
            ("integer",),
        ]
    with closing(Target(root)) as dst:
        result = await run(root, dst, mapping())
        assert result.blocked_count == 1
        assert read(root, "SELECT * FROM Item") == [("B", "11.00", "GBP")]
        assert check(result).verification_status == "FAILED"


@pytest.mark.parametrize("flag", ["entity", "field", "primary", "reference", "compound", "source"])
async def test_unsafe_catalog_binding_prevents_dispatch(root, flag):  # noqa: F811
    from gtadx.connectors.sql import SQLConnector

    class Caution(Target):
        async def discover_schema(self):
            catalog = await super().discover_schema()
            target = catalog.entities["Item"]
            column = target.get_field("amount")
            if flag == "entity":
                target.writable = False
            elif flag == "field":
                column.writable = False
            elif flag == "primary":
                column.is_primary_key = True
            elif flag == "reference":
                column.is_reference = True
            elif flag == "compound":
                column.compound = True
            return catalog

    class Origin(SQLConnector):
        async def discover_schema(self):
            catalog = await super().discover_schema()
            if flag == "source":
                catalog.entities["East"].get_field("amt").readable = False
            return catalog

    prepare(root, [("A", "1.00", "GBP")])
    with closing(Caution(root)) as dst, closing(Origin(f"sqlite:///{root / 'src.db'}")) as src:
        with pytest.raises(ValueError, match="Financial"):
            await run(root, dst, mapping(), source=src)
        assert not dst.calls and not snapshot(root)


async def test_verified_text_survives_file_serialization(root):  # noqa: F811
    import csv
    import io

    import openpyxl

    from gtadx.connectors.file_export import FileExportConnector
    from gtadx.connectors.sql import SQLConnector

    data = [
        ("A", "-9007199254740992.01", "USD"),
        ("B", "0.00", "EUR"),
        ("C", "9" * 36 + ".99", "USD"),
    ]
    prepare(root, data)
    spec = mapping(precision=38)
    with closing(Target(root)) as sql:
        catalog = await sql.discover_schema()
    with closing(FileExportConnector(catalog=catalog)) as dst:
        for _ in range(2):
            with closing(SQLConnector(f"sqlite:///{root / 'src.db'}")) as src:
                result = await run(root, dst, spec, source=src)
            assert result.state == "COMPLETED" and result.reconciliation.passed
            assert check(result).observed_count == 3
            csv_data = dst.export_bytes("csv")[0]
            rows = list(csv.reader(io.StringIO(csv_data.decode("utf-8-sig"))))
            assert rows[0] == ["id", "amount", "currency"]
            assert list(map(tuple, rows[1:])) == data
            workbook = io.BytesIO(dst.export_bytes("xlsx")[0])
            with closing(openpyxl.load_workbook(workbook, read_only=True, data_only=True)) as wb:
                assert list(wb.active.values) == [tuple(rows[0]), *data]
        assert (await undo(root, dst, spec)).state == "ROLLED_BACK"
        assert not [batch async for batch in dst.read_batches("Item")]


@pytest.mark.parametrize("formatted_as_text", [True, False])
def test_workbook_preview_matches_dispatch(root, monkeypatch, formatted_as_text):  # noqa: F811
    from io import BytesIO

    from openpyxl import Workbook

    monkeypatch.delenv("GTADX_API_TOKEN", raising=False)
    monkeypatch.setenv("GTADX_LLM_PROVIDER", "deterministic")
    prepare(root, [])
    data = BytesIO()
    with closing(Workbook()) as wb:
        sheet = wb.active
        sheet.title = "East"
        sheet.append(["id", "uid", "amt", "cc"])
        sheet.append([1, "A", "9007199254740992.01", "USD"])
        sheet.append([2, "B", 1.12, "USD"])
        if formatted_as_text:
            sheet["C3"].number_format = "@"
        wb.save(data)

    with (
        closing(ControlPlaneManager(state_db_path=root / "control.db")) as mgr,
        TestClient(create_control_plane_app(mgr)) as client,
    ):
        uploaded = client.post(
            "/connections/upload",
            data=dict(conn_id="src", role="source", header_row="1"),
            files={"file": ("money.xlsx", data.getvalue())},
        )
        assert uploaded.status_code == 200
        target = client.post(
            "/connections",
            json=dict(conn_id="dst", protocol="sql", endpoint_url=f"sqlite:///{root / 'dst.db'}"),
        )
        assert target.status_code == 200
        pair = dict(source_conn_id="src", target_conn_id="dst")
        preview = client.post(
            "/mappings/preview",
            json=dict(**pair, entity_mapping=mapping().entities[0].model_dump()),
        ).json()
        assert [r["target_row"]["amount"] for r in preview["rows"]] == ["9007199254740992.01", None]
        assert preview["rows"][1]["cell_warnings"]["amount"][0]["code"] == "invalid_financial_value"
        result = client.post(
            "/runs",
            json=dict(**pair, run_id="r", mapping=mapping().model_dump(), auto_approve=True),
        )
        assert result.status_code == 200
        assert result.json()["state"] == "QUARANTINE_REVIEW"
        assert snapshot(root) == {"A": ("9007199254740992.01", "USD")}


@pytest.mark.parametrize(
    "loss",
    [
        "UPDATE write_intents SET financial_digest=NULL",
        "DELETE FROM hitl_gate_artifacts WHERE gate='schema_approval'",
        "DELETE FROM hitl_decisions WHERE gate='schema_approval'",
        "DELETE FROM hitl_decisions WHERE gate='hygiene_approval'",
        "DELETE FROM hitl_decisions WHERE gate='execution_approval'",
        "DELETE FROM financial_snapshots",
        "DELETE FROM record_states WHERE status='SUCCEEDED'",
    ],
)
async def test_held_subset_still_requires_evidence(root, loss):  # noqa: F811
    from gtadx.engine.certificate import AuditCertificateGenerator

    prepare(
        root,
        [("A", "10.00", "EUR"), ("B", "11.00", "USD")],
        constraint=", CHECK(amount!='11.00')",
    )
    with closing(Target(root)) as dst:
        result = await run(root, dst, mapping())
        assert result.state == "QUARANTINE_REVIEW" and check(result).expected_count == 1
    with closing(ControlPlaneManager(state_db_path=root / "state.db")) as mgr:
        state, ledger = mgr.state, mgr.runner.ledger
        original = ledger.get_reconciliation_report("r")
        for expected in ("VERIFIED", "UNAVAILABLE"):
            if expected == "UNAVAILABLE":
                with state.conn:
                    state.conn.execute(loss)
            summary = mgr.get_run_summary("r")
            assert summary["state"] == "QUARANTINE_REVIEW"
            assert "payload_json" not in mgr.get_quarantine_records("r")["quarantined"][0]
            cert = AuditCertificateGenerator().generate(
                run_id="r", state_store=state, ledger=ledger,
            )
            event = next(
                e.payload for e in state.list_events("r") if e.event_type == "PARITY_VERIFIED"
            )
            report = summary["reconciliation"]
            assert cert.reconciliation.model_dump(mode="json") == report
            checks = report["entities"][0]["financial_checks"]
            assert checks == event["financial_checks"]["East"]
            assert checks[0]["verification_status"] == expected
            assert checks[0]["observed_count"] == (1 if expected == "VERIFIED" else None)
            assert event["verification_status"] == report["verification_status"] == expected
            assert event["state"] == "QUARANTINE_REVIEW" and not event["passed"]
            assert ledger.get_reconciliation_report("r") == original
    assert snapshot(root) == {"A": ("10.00", "EUR")}


async def test_interruption_after_report_cannot_replay_old_parity(root):  # noqa: F811
    class StopBeforeEvent(StateStore):
        def append_event(self, **kwargs):
            if kwargs["event_type"] == "PARITY_VERIFIED":
                raise asyncio.CancelledError
            return super().append_event(**kwargs)

    prepare(root, [("A", "10.00", "EUR")])
    with closing(Target(root)) as dst:
        assert (await run(root, dst, mapping())).state == "COMPLETED"
        with closing(sqlite3.connect(root / "dst.db")) as db, db:
            db.execute("UPDATE Item SET currency='USD' WHERE id='A'")
        with pytest.raises(asyncio.CancelledError):
            await run(root, dst, mapping(), store=StopBeforeEvent(root / "state.db"))
        with closing(StateStore(root / "state.db")) as state:
            ledger = MigrationRunner(state).ledger
            assert ledger.current_verification("r")["verification_status"] == "FAILED"
            cursor = state.conn.execute(
                "SELECT seq_no FROM run_events WHERE event_type='PARITY_VERIFIED'"
            ).fetchone()[0]
            for since in (0, cursor):
                assert not any(
                    e.event_type == "RUN_COMPLETED" or e.payload.get("passed")
                    for e in state.list_events("r", since_seq=since)
                )
        assert (await run(root, dst, mapping())).state == "FAILED"
        assert len(dst.calls) == 1 and snapshot(root) == {"A": ("10.00", "USD")}


@pytest.mark.parametrize("gate", ["schema_approval", "hygiene_approval", "execution_approval"])
async def test_repair_requires_retained_financial_approvals(root, gate, monkeypatch):  # noqa: F811
    prepare(root, [("A", "1.00", "USD")], constraint=", CHECK(amount!='1.00')")
    spec = mapping()
    with closing(Target(root)) as dst:
        assert (await run(root, dst, spec)).state == "QUARANTINE_REVIEW"

    def repair(**kwargs):
        return dict(target_field="amount", repair_sql="'1.02'", rationale="Correction")

    monkeypatch.setattr("gtadx.engine.self_heal._synthesize_deterministic_repair", repair)
    with closing(Target(root)) as dst, closing(StateStore(root / "state.db")) as state:
        engine = MigrationRunner(state)
        options = dict(run_id="r", mapping=spec, target_catalog=await dst.discover_schema())
        plan = await engine.propose_self_heal(**options)
        assert len(plan.proposals) == 1
        engine.approve_gate(run_id="r", gate=GateName.QUARANTINE_RESOLUTION, approver="operator")
        with state.conn:
            state.conn.execute("DELETE FROM hitl_decisions WHERE gate=?", (gate,))
        with pytest.raises(PermissionError):
            await engine.apply_self_heal(**options, target=dst)
        assert not dst.calls and not snapshot(root)


@pytest.mark.parametrize("failure", ["bulk", "timeout", "credential", "unexpected"])
async def test_financial_batch_exception_never_publishes_body(root, failure):  # noqa: F811
    from gtadx.connectors.base import BulkJobFailedError, CredentialExpiredError

    marker = "private-dispatch-body"

    class Fault(Target):
        async def write_batch(self, entity, batch, **kwargs):
            if failure == "bulk":
                exc = BulkJobFailedError(job_id="example", state="Failed", error_message=marker)
                exc.confirmed_rejected_ids = tuple(batch["__source_id"].to_pylist())
                raise exc
            if failure == "credential":
                raise CredentialExpiredError(marker)
            await super().write_batch(entity, batch, **kwargs)
            if failure == "timeout":
                raise TimeoutError(marker)
            raise RuntimeError(marker)

    prepare(root, [("A", "1.00", "USD")])
    error_type = {
        "bulk": BulkJobFailedError,
        "timeout": TimeoutError,
        "credential": CredentialExpiredError,
        "unexpected": RuntimeError,
    }[failure]
    with closing(Fault(root)) as dst, pytest.raises(error_type) as caught:
        await run(root, dst, mapping())
    with closing(ControlPlaneManager(state_db_path=root / "state.db")) as mgr:
        summary = mgr.get_run_summary("r")
        assert marker not in str((caught.value, summary, mgr.list_run_events("r")))
        assert summary["state"] == "FAILED"
        assert mgr.state.dispatching_count("r") == (0 if failure == "bulk" else 1)
    assert snapshot(root) == ({} if failure in {"credential", "bulk"} else {"A": ("1.00", "USD")})
    with closing(Target(root)) as dst:
        if failure in {"timeout", "unexpected"}:
            assert (await run(root, dst, mapping())).state == "QUARANTINE_REVIEW"
            assert not dst.calls


async def test_financial_merge_binds_samples_without_exposing_them(root):  # noqa: F811
    from gtadx.engine.runner import build_hygiene_gate_artifact

    rows = [("A", "983456789.11", "EUR"), ("A", "983456789.12", "EUR")]
    prepare(root, rows)
    spec = mapping()
    spec.entities[0].fuzzy_match_fields = ["uid"]
    spec.entities[0].included_cluster_ids = ["East:1"]
    with closing(Target(root)) as dst:
        for _ in range(2):
            result = await run(root, dst, spec)
            assert result.state == "COMPLETED" and len(dst.calls) == 1
            (proposal,) = result.merge_proposals
            chosen = rows[int(proposal.golden_source_id) - 1]
            assert snapshot(root) == {"A": chosen[1:]}
            assert check(result).expected_count == 1
            assert check(result).buckets[0].observed_sum == chosen[1]
            assert all(amount not in proposal.model_dump_json() for _, amount, _ in rows)
        with closing(StateStore(root / "state.db")) as state:
            ledger = MigrationRunner(state).ledger
            gate = ledger.get_gate_artifact("r", GateName.HYGIENE_APPROVAL)
            assert all(amount not in json.dumps(gate["payload"]) for _, amount, _ in rows)

    def review(amount):
        raw = proposal.model_copy(update={"golden_record": {"amt": amount}})
        return build_hygiene_gate_artifact(
            raw_counts={"East": 2}, excluded_by_rule={}, merged_duplicates={"East": 1},
            mapping=spec, auto_clean_counts={}, proposals=[raw],
        )

    assert review(rows[0][1]) != review(rows[1][1])
