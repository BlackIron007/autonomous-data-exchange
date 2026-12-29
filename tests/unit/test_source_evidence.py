"""Source binding and raw evidence through the full staged migration and restart."""

import json
from contextlib import closing

import duckdb
import httpx
import mcp.types as mcp_types
import pytest
import sqlalchemy as sa
from test_mcp_bridge import MockMCPSession
from test_source_identity import DESC, DEST, SOURCE
from test_standard_relationships import Destination, mapping, run, setup
from test_standard_relationships import root as root

from gtadx.connectors.graphql import GraphQLConnector
from gtadx.connectors.mcp import MCPBridgeConnector
from gtadx.connectors.odata import ODataConnector
from gtadx.connectors.openapi import OpenAPIConnector
from gtadx.connectors.sql import SQLConnector
from gtadx.connectors.yaml_spec import YAMLConnectorSpec, YAMLSpecConnector
from gtadx.engine.runner import MigrationRunner, get_run_stage_db_path
from gtadx.engine.state import StateStore
from gtadx.hitl.gates import RunState


def plan(spelling="ref"):
    return mapping(P=dict(uid="id"), C={"id": "id", spelling: "ref"}, D=dict(id="id", ref="ref"))


async def check_restart(root, source, spec, expected, held):
    dst = Destination(root)
    original = spec.model_dump()
    snapshots = []
    for _ in range(2):
        result = await run(root, dst, spec, source)
        joins = dst.read(
            "SELECT C.id,P.id,D.id FROM C JOIN P ON C.ref=P.id JOIN D ON D.ref=C.id ORDER BY C.id"
        )
        with closing(StateStore(root / "state.db")) as ledger:
            keys = {e: ledger.verified_parent_keys("r", e, e) for e in "PCD"}
            submitted = ledger.conn.execute("SELECT count(*) FROM write_intents").fetchone()[0]
            receipts = len(ledger.get_applied_wal_reverse("r"))
            snapshots.append(
                (
                    joins,
                    result.state,
                    result.reconciliation.passed,
                    keys,
                    submitted,
                    receipts,
                    [(e, len(rows)) for e, rows in dst.calls],
                )
            )
    assert snapshots[0] == snapshots[1]
    assert joins == expected
    assert spec.model_dump() == original
    assert result.state == (RunState.QUARANTINE_REVIEW if held else RunState.COMPLETED)
    assert result.reconciliation.passed == (not held)
    assert keys["C"] == {c: c for c, _, _ in expected}
    assert keys["D"] == {d: d for _, _, d in expected}
    assert submitted == receipts == sum(map(len, keys.values()))
    assert dst.read("SELECT COUNT(*) FROM C") == [(len(expected),)]
    assert dst.read("SELECT COUNT(*) FROM D") == [(len(expected),)]
    assert [(e, len(rows)) for e, rows in dst.calls] == [
        (e, len(keys[e])) for e in "PCD" if keys[e]
    ]
    return dst


@pytest.mark.parametrize("spelling", ["Ref", "ref"])
@pytest.mark.parametrize("alternate", [False, True])
async def test_physical_sql(root, spelling, alternate):
    ddl = SOURCE.replace("ref INTEGER", "Ref INTEGER")
    if alternate:
        ddl = ddl.replace("uid TEXT", "uid TEXT, code TEXT UNIQUE").replace(
            "Ref INTEGER REFERENCES P(id)", "Ref TEXT REFERENCES P(code)"
        )
        rows = """
        INSERT INTO P VALUES('7','A','99'),('8','B','7');
        INSERT INTO C VALUES('c','7');
        INSERT INTO D VALUES('d','c');
        """
    else:
        rows = """
        INSERT INTO P VALUES('7','A'),('7.9','B'),('8','H');
        INSERT INTO C VALUES('good',7),('fraction',7.9);
        INSERT INTO D VALUES('dg','good'),('df','fraction');
        """
    setup(root, ddl + DESC + rows, DEST + DESC)
    source = SQLConnector(f"sqlite:///{root / 'src.db'}")
    sa.event.listen(source._engine, "connect", lambda db, _: db.execute("PRAGMA foreign_keys=ON"))
    with source._engine.connect() as db:
        assert db.exec_driver_sql("PRAGMA foreign_keys").scalar() == 1
        assert not db.exec_driver_sql("PRAGMA foreign_key_check").all()
        column = "code" if alternate else "id"
        actual = db.exec_driver_sql(
            f"SELECT C.id,P.uid,D.id FROM C JOIN P ON P.{column}=C.Ref "
            "JOIN D ON D.ref=C.id ORDER BY C.id"
        ).all()
        assert actual == (
            [("c", "B", "d")] if alternate else [("fraction", "B", "df"), ("good", "A", "dg")]
        )
    await check_restart(root, source, plan(spelling), actual[-1:], not alternate)


async def reader(root, protocol, handle, *, wide=False, nested=False, ddl=SOURCE):
    if wide:
        fields = "".join(f", business_column_with_long_name_{i} TEXT" for i in range(200))
        ddl = ddl.replace("P(id));", "P(id)" + fields + ");")
    setup(root, ddl + DESC, DEST + DESC)
    catalog = await SQLConnector(f"sqlite:///{root / 'src.db'}").discover_schema()
    transport = httpx.MockTransport(handle)
    if protocol in ("openapi", "graphql", "odata", "mcp"):
        if protocol == "mcp":

            class Session(MockMCPSession):
                async def call_tool(self, name, arguments=None):
                    raw = handle(httpx.Request("GET", f"https://example.com/{name}")).text
                    return mcp_types.CallToolResult(
                        content=[mcp_types.TextContent(type="text", text=raw)]
                    )

            session = Session()
            session.tools = [session.tools[0].model_copy(update={"name": n}) for n in "PCD"]
            source = MCPBridgeConnector(session=session)
            await source.discover_schema()
        else:
            cls = {
                "openapi": OpenAPIConnector,
                "graphql": GraphQLConnector,
                "odata": ODataConnector,
            }[protocol]
            source = cls(
                "https://example.com", allow_private_network=True, inner_transport=transport
            )
        source._catalog = catalog

        async def discover():
            return catalog

        source.discover_schema = discover
    else:
        config = """
system_name: source
base_url: https://example.com
auth_profile: test
allow_private_network: true
entities: {}
default_entity:
  read:
    path: "/{entity}"
    query_param: q
    query_template: "SELECT {fields} FROM {entity}"
"""
        if nested:
            config += "    items_jmespath: data.items\n    next_cursor_jmespath: next\n"
        source = YAMLSpecConnector(YAMLConnectorSpec.from_yaml(config), inner_transport=transport)
        source.seed_catalog(catalog)
    return source


PARENTS = b'[{"id":"7","uid":"A"},{"id":"8","uid":"H"}]'
DESCENDANTS = b'[{"id":"dg","ref":"good"},{"id":"df","ref":"fraction"}]'


@pytest.mark.parametrize("protocol", ["openapi", "yaml", "wide", "graphql", "odata", "mcp"])
@pytest.mark.parametrize("reverse", [False, True])
async def test_conflicting_source(root, protocol, reverse):
    first, second = (b"7", b"8") if reverse else (b"8", b"7")
    chunks = []

    def handle(request):
        path = request.url.path
        if protocol == "graphql":
            query = json.loads(request.content)["query"]
            name = next(n for n in ("ps", "cs", "ds") if n + "(" in query)
            path = "/" + name[0].upper()
        body = {"/P": PARENTS, "/D": DESCENDANTS}.get(path)
        if body is None:
            chunks.append(request.url.params.get("q"))
            if protocol == "wide":
                value = first if len(chunks) == 1 else second
            else:
                value = first + b',"re\\u0066":' + second
            body = b'[{"id":"good","ref":7},{"id":"fraction","ref":' + value + b"}]"
        if protocol == "graphql":
            body = b'{"data":{"' + name.encode() + b'":{"nodes":' + body + b"}}}"
        elif protocol == "odata":
            body = b'{"value":' + body + b"}"
        return httpx.Response(200, content=body)

    source = await reader(root, protocol, handle, wide=protocol == "wide")
    try:
        await check_restart(root, source, plan(), [("good", "A", "dg")], True)
    finally:
        if protocol != "mcp":
            await source.aclose()
    assert len(chunks) == (2 if protocol == "wide" else 1)


@pytest.mark.parametrize("mode", ["list", "quoted", "receiver"])
async def test_bound_dependencies(root, mode):
    name = 'Re"f' if mode == "quoted" else "Ref"
    quoted = '"' + name.replace('"', '""') + '"'
    ddl = SOURCE.replace("ref INTEGER", f"{quoted} INTEGER")
    setup(
        root,
        ddl
        + DESC
        + """
        INSERT INTO P VALUES('7','A'),('7.9','B');
        INSERT INTO C VALUES('good',7),('fraction',7.9);
        INSERT INTO D VALUES('dg','good'),('df','fraction');
    """,
        DEST + DESC,
    )
    spec = plan()
    field = spec.entities[1].field_mappings[1]
    if mode == "quoted":
        field.source_field = ""
        field.transform_sql = f"COALESCE({quoted}, 7)"
    elif mode == "list":
        field.source_field = "id"
        field.source_fields = ["rEf"]
    else:
        field.target_field = "REF"
    await check_restart(root, None, spec, [("good", "A", "dg")], True)


@pytest.mark.parametrize("mode", ["missing", "case", "collision", "positional"])
async def test_fail_before_dispatch(root, mode):
    setup(root, SOURCE.replace("ref INTEGER", "Ref INTEGER") + DESC, DEST + DESC)
    source = SQLConnector(f"sqlite:///{root / 'src.db'}")
    catalog = await source.discover_schema()
    schema = catalog.entities["C"]
    schema.ascii_identifier_aliases = False
    spec = plan("absent" if mode == "missing" else "ref")
    if mode == "collision":
        schema.fields.append(schema.fields[1].model_copy(update={"name": "ref"}))
    if mode == "positional":
        spec.entities[1].field_mappings[1].source_field = ""
        spec.entities[1].field_mappings[1].transform_sql = "#2"

    async def discover():
        return catalog

    source.discover_schema = discover
    dst = Destination(root)
    with pytest.raises(ValueError, match=r"column|Ambiguous"):
        await run(root, dst, spec, source)
    assert not dst.calls


@pytest.mark.parametrize("field", ["primary", "alternate", "mapping-only"])
async def test_duplicate_fields(root, field):
    ddl = SOURCE
    parents = PARENTS
    children = b'[{"id":"good","ref":7},{"id":"fraction","ref":8}]'
    if field == "primary":
        parents = parents.replace(b'"id":"8"', b'"id":"8","id":"9"')
    elif field == "alternate":
        ddl = ddl.replace("uid TEXT", "uid TEXT, code INTEGER UNIQUE").replace("P(id)", "P(code)")
        parents = b'[{"id":"x","uid":"A","code":7},{"id":"y","uid":"H","code":7,"code":8}]'
    else:
        ddl = ddl.replace(" REFERENCES P(id)", "")
        children = children.replace(b'"ref":8', b'"ref":7,"ref":8')

    def handle(request):
        body = {"/P": parents, "/C": children, "/D": DESCENDANTS}[request.url.path]
        return httpx.Response(200, content=body)

    source = await reader(root, "openapi", handle, ddl=ddl)
    try:
        # The two code members veto both 7 and 8, including x's claim to 7.
        expected = [] if field == "alternate" else [("good", "A", "dg")]
        dst = await check_restart(root, source, plan(), expected, True)
        if field == "alternate":
            assert dst.read("SELECT id FROM P") == [("A",)]
    finally:
        await source.aclose()


@pytest.mark.parametrize(
    "case",
    [
        "null",
        "bool",
        "string",
        "missing",
        "repeated",
        "disjoint",
        "duplicate",
        "changed",
        "typed-key",
    ],
)
async def test_wide_provenance(root, case):
    chunks = []

    def handle(request):
        body = {"/P": PARENTS, "/D": DESCENDANTS}.get(request.url.path)
        if body is not None:
            return httpx.Response(200, content=body)
        chunks.append(request.url.params["q"])
        first = len(chunks) == 1
        row = {"id": "fraction"}
        if first and case != "missing":
            row["ref"] = 1 if case == "bool" else 7
        if not first and case != "disjoint":
            row["ref"] = {"null": None, "bool": True, "string": "7"}.get(case, 7)
        if case == "typed-key":
            row["id"] = 2 if first else "2"
        if case == "changed" and not first:
            row["id"] = "other"
        rows = [{"id": "good", "ref": 7}, row]
        if case == "duplicate" and first:
            rows.append(dict(row))
        return httpx.Response(200, json=rows)

    source = await reader(root, "yaml", handle, wide=True)
    try:
        if case == "changed":
            dst = Destination(root)
            with pytest.raises(ValueError, match="source evidence for C"):
                await run(root, dst, plan(), source)
            assert not dst.calls
        else:
            expected = [("good", "A", "dg")]
            valid = case in ("repeated", "disjoint")
            if valid:
                expected.insert(0, ("fraction", "A", "df"))
            await check_restart(root, source, plan(), expected, not valid)
    finally:
        await source.aclose()
    assert len(chunks) == 2 and "ref" in chunks[0] and "ref" not in chunks[1]


@pytest.mark.parametrize(
    "bad",
    [
        b'{"data":{"items":[],"items":[]}}',
        b'{"data":{"items":null}}',
        b'{"data":{"items":[null]}}',
        b'{"data":{"items":[{"ref":NaN}]}}',
        b'{"data":{"items":[{"ref":1e999}]}}',
        b'{"data":{"items":[]},"next":null,"next":"another"}',
        b'{"data":',
    ],
)
async def test_interrupted_pagination(root, bad):
    pages = []
    repaired = False

    def handle(request):
        body = {"/P": PARENTS, "/D": DESCENDANTS}.get(request.url.path)
        if body:
            return httpx.Response(200, content=b'{"data":{"items":' + body + b"}}")
        pages.append(request.url.params.get("cursor"))
        if pages[-1] is None:
            body = b'{"data":{"items":[{"id":"good","ref":7}]},"next":"two"}'
        elif repaired:
            body = b'{"data":{"items":[{"id":"fraction","ref":7,"ref":8}]}}'
        else:
            body = bad
        return httpx.Response(200, content=body)

    source = await reader(root, "yaml", handle, nested=True)
    dst = Destination(root)
    try:
        with pytest.raises(ValueError, match="source evidence for C"):
            await run(root, dst, plan(), source)
        assert not dst.calls
        repaired = True
        await check_restart(root, source, plan(), [("good", "A", "dg")], True)
    finally:
        await source.aclose()
    assert pages == [None, "two", None, "two"]


async def test_previous_publication_and_interrupted_upgrade(root):
    phase = "legacy"

    def handle(request):
        body = {"/P": PARENTS, "/D": DESCENDANTS}.get(request.url.path)
        if body is None:
            if phase == "broken":
                return httpx.Response(200, content=b"[")
            value = b"7" if phase == "legacy" else b'8,"ref":7'
            body = b'[{"id":"good","ref":7},{"id":"fraction","ref":' + value + b"}]"
        return httpx.Response(200, content=body)

    source = await reader(root, "openapi", handle)
    dst = Destination(root)
    spec = plan()
    try:
        assert (await run(root, dst, spec, source)).state == RunState.COMPLETED
        with duckdb.connect(str(get_run_stage_db_path("r"))) as stage:
            stage.execute("UPDATE _stage_meta SET rules_hash='legacy'")
        with closing(StateStore(root / "state.db")) as ledger:
            ledger.conn.execute("DROP TABLE source_revalidation")
            ledger.conn.commit()
        for phase in ("broken", "strict"):
            with closing(StateStore(root / "state.db")) as ledger:
                assert not ledger.verified_parent_keys("r", "C", "C")
                runner = MigrationRunner(ledger)
                with pytest.raises(PermissionError, match="Revalidate"):
                    await runner.propose_self_heal(
                        run_id="r", mapping=spec, target_catalog=await dst.discover_schema()
                    )
                assert (await runner.rollback(run_id="r", target=dst, mapping=spec)).error_message
            if phase == "broken":
                with pytest.raises(ValueError, match="source evidence for C"):
                    await run(root, dst, spec, source)
            else:
                result = await run(root, dst, spec, source)
                assert result.state == RunState.QUARANTINE_REVIEW
                assert not result.reconciliation.passed
        with closing(StateStore(root / "state.db")) as ledger:
            assert ledger.verified_parent_keys("r", "C", "C") == {"good": "good"}
            assert ledger.verified_parent_keys("r", "D", "D") == {"dg": "dg"}
            assert ledger.unresolved_writes("r") == {("C", "fraction"), ("D", "df")}
            runner = MigrationRunner(ledger)
            assert (await runner.rollback(run_id="r", target=dst, mapping=spec)).error_message
        assert (await run(root, dst, spec, source)).state == RunState.QUARANTINE_REVIEW
        assert len(dst.calls) == 3
        assert dst.read("SELECT * FROM C ORDER BY id") == [("fraction", "A"), ("good", "A")]
        assert dst.read("SELECT * FROM D ORDER BY id") == [("df", "fraction"), ("dg", "good")]
    finally:
        await source.aclose()
