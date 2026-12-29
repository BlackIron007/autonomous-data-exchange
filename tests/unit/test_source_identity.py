"""End-to-end extraction contracts with real Arrow, independent SQLite and retained stages."""

import io
import json
from contextlib import aclosing, closing
from decimal import Decimal

import duckdb
import httpx
import mcp.types as mcp_types
import openpyxl
import pyarrow as pa
import pytest
import sqlalchemy as sa
from test_mcp_bridge import MockMCPSession
from test_standard_relationships import Destination, http_source, mapping, run, setup
from test_standard_relationships import root as root

from gtadx.connectors.file_upload import FileUploadConnector
from gtadx.connectors.graphql import GraphQLConnector
from gtadx.connectors.mcp import MCPBridgeConnector
from gtadx.connectors.odata import ODataConnector
from gtadx.connectors.sql import SQLConnector
from gtadx.engine.runner import MigrationRunner, get_run_stage_db_path
from gtadx.engine.state import StateStore
from gtadx.hitl.gates import GateName, RunState

DEST = """
PRAGMA foreign_keys=ON;
CREATE TABLE P(id TEXT PRIMARY KEY);
CREATE TABLE C(id TEXT PRIMARY KEY, ref TEXT REFERENCES P(id));
"""
SOURCE = """
PRAGMA foreign_keys=ON;
CREATE TABLE P(id TEXT PRIMARY KEY, uid TEXT);
CREATE TABLE C(id TEXT PRIMARY KEY, ref INTEGER REFERENCES P(id));
"""
DESC = "CREATE TABLE D(id TEXT PRIMARY KEY, ref TEXT REFERENCES C(id));"


def spec():
    return mapping(P=dict(uid="id"), C=dict(id="id", ref="ref"))


async def test_sql_fraction(root):
    setup(
        root,
        SOURCE
        + DESC
        + """
        INSERT INTO P VALUES('7','A'),('7.9','B');
        INSERT INTO C VALUES('good',7),('fraction',7.9);
        INSERT INTO D VALUES('dg','good'),('df','fraction');
        """,
        DEST + DESC,
    )
    source = SQLConnector(f"sqlite:///{root / 'src.db'}")
    sa.event.listen(source._engine, "connect", lambda db, _: db.execute("PRAGMA foreign_keys=ON"))
    with source._engine.connect() as db:
        assert db.exec_driver_sql("PRAGMA foreign_keys").scalar() == 1
        assert not db.exec_driver_sql("PRAGMA foreign_key_check").all()
        assert db.exec_driver_sql(
            "SELECT C.id,typeof(ref),ref,P.uid FROM C JOIN P ON P.id=C.ref ORDER BY C.id"
        ).all() == [("fraction", "real", 7.9, "B"), ("good", "integer", 7, "A")]
    dst = Destination(root)
    plan = mapping(P=dict(uid="id"), C=dict(id="id", ref="ref"), D=dict(id="id", ref="ref"))
    for _ in range(2):
        result = await run(root, dst, plan, source)
        actual = dst.read("SELECT C.id,P.id,D.id FROM C JOIN P ON C.ref=P.id JOIN D ON D.ref=C.id")
        assert actual == [("good", "A", "dg")]
        assert not result.reconciliation.passed
    assert dst.read("SELECT * FROM C") == [("good", "A")]
    assert len(dst.calls) == 3
    assert result.state == RunState.QUARANTINE_REVIEW and result.blocked_count == 2
    assert [
        (e.actual_target_rows, e.quarantined_or_blocked_count)
        for e in result.reconciliation.entities
    ] == [(2, 0), (1, 1), (1, 1)]
    with closing(StateStore(root / "state.db")) as state:
        assert state.lookup_target_ids_map("r", "P") == {"7": "A", "7.9": "B"}
        assert state.lookup_target_ids_map("r", "C") == {"good": "good"}
        assert state.lookup_target_ids_map("r", "D") == {"dg": "dg"}
        for entity, sid in [("C", "fraction"), ("D", "df")]:
            assert state.get_record_status("r", entity, sid) == "BLOCKED_ON_PARENT"
        assert {r[0] for r in state.conn.execute("SELECT source_id FROM write_intents")} == {
            "7",
            "7.9",
            "good",
            "dg",
        }
        assert {w.source_id for w in state.get_applied_wal_reverse("r")} == {
            "7",
            "7.9",
            "good",
            "dg",
        }
        runner = MigrationRunner(state)
        catalog = await dst.discover_schema()
        await runner.propose_self_heal(run_id="r", mapping=plan, target_catalog=catalog)
        runner.approve_gate(run_id="r", gate=GateName.QUARANTINE_RESOLUTION, approver="operator")
        await runner.apply_self_heal(run_id="r", target=dst, target_catalog=catalog, mapping=plan)
        assert len(dst.calls) == 3
        undo = await runner.rollback(
            run_id="r", target=dst, mapping=plan, confirm_sequence_gaps=True
        )
        assert undo.state == RunState.ROLLED_BACK
        assert all(not dst.read(f"SELECT * FROM {entity}") for entity in ("P", "C", "D"))


BAD = [
    7.9,
    7.1,
    -7.9,
    True,
    False,
    "007",
    "+7",
    "7.0",
    "7e0",
    " 7",
    "7 ",
    "oops",
    "",
    2**63,
    -(2**63) - 1,
    {},
    [7],
]


@pytest.mark.parametrize("protocol", ["openapi", "yaml"])
@pytest.mark.parametrize("case", ["fraction", "spellings", "mixed"])
async def test_integer_http(root, monkeypatch, protocol, case):
    setup(root, SOURCE, DEST.replace("ref TEXT", "ref TEXT DEFAULT 'A'"))
    catalog = await SQLConnector(f"sqlite:///{root / 'src.db'}").discover_schema()
    parents = [
        {"id": str(k), "uid": v}
        for k, v in zip([7, 1, 0, -7, "007", "oops"], "ABCDEF", strict=True)
    ]
    values = {"fraction": BAD[:3], "spellings": BAD[3:13], "mixed": BAD}[case]
    children = [{"id": f"bad{i}", "ref": v} for i, v in enumerate(values)]
    children += [
        {"id": "zero", "ref": 0},
        {"id": "null", "ref": None},
        {"id": "omitted"},
        {"id": "ok", "ref": 7},
    ]
    dst = Destination(root)
    async with aclosing(http_source(protocol, monkeypatch, catalog, parents, children)) as source:
        result = await run(root, dst, spec(), source)
    assert dict(dst.read("SELECT * FROM C")) == {
        "zero": "C",
        "null": None,
        "omitted": "A",
        "ok": "A",
    }
    assert result.blocked_count == len(values)
    with closing(StateStore(root / "state.db")) as state:
        for rec in state.list_record_states("r", "C"):
            if rec["source_id"].startswith("bad"):
                assert rec["status"] == "BLOCKED_ON_PARENT"
                assert "C.ref" in rec["error_message"] and "oops" not in rec["error_message"]


class Mixed(SQLConnector):
    async def read_batches(self, entity, **kwargs):
        if entity == "C":
            yield pa.table({"id": [], "ref": []})
            for ids, values in self.batches:
                yield pa.table({"id": ids, "ref": values})
        else:
            async for batch in super().read_batches(entity, **kwargs):
                yield batch


@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize("case", ["fraction", "bool", "null", "wide", "decimal", "binary"])
async def test_mixed_batches(root, reverse, case):
    setup(
        root,
        SOURCE.replace("INTEGER", "TEXT")
        + """
        INSERT INTO P VALUES('7','A'),('7.9','B'),('8','C'),('1','D'),('007','E'),
          ('9223372036854775807','F'),('-9223372036854775808','G');
    """,
        DEST,
    )
    source = Mixed(f"sqlite:///{root / 'src.db'}")
    expected = {"good": "A"}
    source.batches = [(["good"], [7])]
    if case in ("wide", "null"):
        source.batches = [
            (["null"], [None]),
            (["good"], pa.array([7], pa.int8())),
            (["text"], ["007"]),
            (["hi", "lo"], [2**63 - 1, -(2**63)]),
            (["unsafe"], [True]),
        ]
        if case == "wide":
            source.batches = [
                (["text"], ["007"]),
                (["null"], pa.array([None], pa.int32())),
                (["hi", "good", "lo"], [2**63 - 1, 7, -(2**63)]),
                (["unsafe"], [True]),
            ]
        expected.update(null=None, text="E", hi="F", lo="G")
    else:
        source.batches.append(
            (
                ["unsafe"],
                [
                    {
                        "fraction": 7.9,
                        "bool": True,
                        "decimal": Decimal("7.9"),
                        "binary": b"7",
                    }[case]
                ],
            )
        )
    if reverse:
        source.batches.reverse()
    dst = Destination(root)
    result = await run(root, dst, spec(), source)
    assert not result.reconciliation.passed
    assert dict(dst.read("SELECT * FROM C")) == expected
    assert result.blocked_count == 1


@pytest.mark.parametrize("field", ["id", "code"])
async def test_parent_identity(root, field):
    pk_type = "TEXT" if field == "code" else "INT"
    setup(
        root,
        f"""
        CREATE TABLE P(id {pk_type} PRIMARY KEY, uid TEXT, code INTEGER);
        CREATE TABLE C(id TEXT PRIMARY KEY, ref TEXT REFERENCES P({field}));
        INSERT INTO P VALUES(7.9,'bad',7.9),(8,'safe',8);
        INSERT INTO C VALUES('bad','7'),('ok','8');
    """,
        DEST,
    )
    dst = Destination(root)
    result = await run(root, dst, spec())
    assert dst.read("SELECT * FROM C") == [("ok", "safe")]
    assert result.state == RunState.QUARANTINE_REVIEW
    with closing(StateStore(root / "state.db")) as state:
        assert state.lookup_target_ids_map("r", "P") == {"8": "safe"}
        assert state.get_record_status("r", "C", "bad") == "BLOCKED_ON_PARENT"


async def test_unversioned_raw_stage(root):
    setup(
        root,
        SOURCE
        + """
        INSERT INTO P VALUES('7','A'),('7.9','B');
        INSERT INTO C VALUES('bad',7.9);
    """,
        DEST,
    )
    dst = Destination(root)
    await run(root, dst, spec())
    with duckdb.connect(str(get_run_stage_db_path("r"))) as stage:
        stage.execute("ALTER TABLE raw_2 DROP COLUMN __gtadx_invalid_identity")
        stage.execute("UPDATE raw_2 SET ref=7")
        stage.execute("UPDATE _stage_meta SET rules_hash='legacy'")
    await run(root, dst, spec())
    assert not dst.read("SELECT * FROM C")


@pytest.mark.parametrize("protocol", ["odata", "graphql", "mcp"])
async def test_mapping_only_reference(root, monkeypatch, protocol):
    setup(root, SOURCE.replace(" REFERENCES P(id)", ""), DEST)
    catalog = await SQLConnector(f"sqlite:///{root / 'src.db'}").discover_schema()
    rows = {
        "P": [{"id": "7", "uid": "A"}],
        "C": [
            {"id": "safe", "ref": 7},
            {"id": "bad", "ref": 7.9},
            {"id": "spelling", "ref": "007"},
            {"id": "zero", "ref": False},
        ],
    }

    def respond(request):
        if protocol == "odata":
            return httpx.Response(200, json={"value": rows[request.url.path.strip("/")]})
        name = "ps" if "ps(" in json.loads(request.content)["query"] else "cs"
        return httpx.Response(200, json={"data": {name: {"nodes": rows[name[0].upper()]}}})

    class Session(MockMCPSession):
        async def call_tool(self, name, arguments=None):
            return mcp_types.CallToolResult(
                content=[mcp_types.TextContent(type="text", text=json.dumps(rows[name]))]
            )

    if protocol == "mcp":
        session = Session()
        session.tools = [session.tools[0].model_copy(update={"name": name}) for name in rows]
        source = MCPBridgeConnector(session=session)
        await source.discover_schema()
    else:
        cls = GraphQLConnector if protocol == "graphql" else ODataConnector
        source = cls(
            "https://example.com",
            inner_transport=httpx.MockTransport(respond),
            allow_private_network=True,
        )

    async def discover():
        return catalog

    source._catalog = catalog
    monkeypatch.setattr(source, "discover_schema", discover)
    dst = Destination(root)
    try:
        result = await run(root, dst, spec(), source)
    finally:
        if protocol != "mcp":
            await source.aclose()
    assert dst.read("SELECT * FROM C") == [("safe", "A")]
    assert result.blocked_count == 3


@pytest.mark.parametrize("fmt", ["xlsx", "csv"])
async def test_upload_before_mapping(root, fmt):
    setup(root, "", DEST + "INSERT INTO P VALUES ('7'), ('True'), ('1');")
    if fmt == "xlsx":
        book = openpyxl.Workbook()
        book.active.title = "C"
        book.active.append(["id", "ref"])
        for row in [("ok", 7), ("bad", True), ("error", "#N/A"), ("float", 7.9)]:
            book.active.append(row)
        buffer = io.BytesIO()
        book.save(buffer)
        payload = buffer.getvalue()
    else:
        payload = b"id,ref\nok,7\nbad, 7\nerror,#N/A\nempty,\n"
    dst = Destination(root)
    with closing(FileUploadConnector(filename=f"C.{fmt}", payload=payload)) as source:
        result = await run(root, dst, mapping(C=dict(id="id", ref="ref")), source)
    assert dst.read("SELECT * FROM C") == [("ok", "7")]
    assert result.blocked_count == 3


@pytest.mark.parametrize("chunk", [1, 2, 10000])
async def test_transform_after_validation(root, chunk):
    setup(
        root,
        SOURCE
        + """
        INSERT INTO P VALUES('7','A'),('8','B'),('7.9','C');
        INSERT INTO C VALUES('safe',7),('unsafe',7.9),('null',NULL);
    """,
        DEST,
    )
    plan = spec()
    plan.entities[1].field_mappings[1].transform_sql = 'COALESCE("ref", 7) + 1'

    class Chunked(SQLConnector):
        async def read_batches(self, entity, **kwargs):
            async for batch in super().read_batches(entity, batch_size=chunk):
                yield batch

    dst = Destination(root)
    result = await run(root, dst, plan, Chunked(f"sqlite:///{root / 'src.db'}"))
    assert dict(dst.read("SELECT * FROM C")) == {"safe": "B", "null": "B"}
    assert result.blocked_count == 1


async def test_ownerless_alternate_cannot_become_unique_at_gate4(root):
    setup(
        root,
        """
        CREATE TABLE P(id INT PRIMARY KEY, uid TEXT, code TEXT);
        CREATE TABLE C(id TEXT PRIMARY KEY, ref TEXT REFERENCES P(code));
        INSERT INTO P VALUES(7.9,'bad','same'),(8,'safe','same');
        INSERT INTO C VALUES('c','same');
    """,
        DEST,
    )
    dst = Destination(root)
    result = await run(root, dst, spec())
    assert not result.reconciliation.passed and result.blocked_count == 2
    with closing(StateStore(root / "state.db")) as state:
        assert not state.repair_alternates("r")
        assert state.lookup_target_ids_map("r", "P") == {"8": "safe"}
        assert not state.get_hygiene_lineage_map("r", "P")
        assert [rec["source_id"] for rec in state.list_record_states("r", "P")] == ["8"]
    assert not dst.read("SELECT * FROM C")


async def test_prior_lossy_publication_is_disputed(root):
    setup(
        root,
        SOURCE + """
        INSERT INTO P VALUES('7','A'),('7.9','B');
        INSERT INTO C VALUES('fraction',7.9);
        """,
        DEST,
    )
    legacy = Mixed(f"sqlite:///{root / 'src.db'}")
    legacy.batches = [(["fraction"], [7])]
    dst = Destination(root)
    assert (await run(root, dst, spec(), legacy)).state == RunState.COMPLETED
    with duckdb.connect(str(get_run_stage_db_path("r"))) as stage:
        stage.execute("UPDATE _stage_meta SET rules_hash='legacy'")
    result = await run(root, dst, spec())
    assert result.state == RunState.QUARANTINE_REVIEW and not result.reconciliation.passed
    assert len(dst.calls) == 2 and dst.read("SELECT * FROM C") == [("fraction", "A")]
    with closing(StateStore(root / "state.db")) as state:
        assert state.unresolved_writes("r") == {("C", "fraction")}
        assert not state.verified_parent_keys("r", "C", "C")
        undo = await MigrationRunner(state).rollback(
            run_id="r", target=dst, mapping=spec(), confirm_sequence_gaps=True
        )
        assert undo.error_message
    assert dst.read("SELECT * FROM C") == [("fraction", "A")]
