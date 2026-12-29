"""Physical identity conflicts through staged execution and reopened publication."""

import sqlite3
from contextlib import closing

import duckdb
import httpx
import pytest
from benchmark_identity_conflicts import benchmark
from test_graph_intent import SPEC, Graph, RelatedGraph, related_mapping
from test_graph_intent import files as files
from test_source_evidence import DESCENDANTS, PARENTS, plan, reader
from test_source_identity import SOURCE
from test_standard_relationships import Destination, mapping, run, setup
from test_standard_relationships import root as root

from gtadx.api.manager import ControlPlaneManager, RunConflictError
from gtadx.connectors.sql import SQLConnector
from gtadx.engine.runner import MigrationRunner, get_run_stage_db_path
from gtadx.engine.state import StateStore
from gtadx.hitl.gates import GateName, RunState

ALT = SOURCE.replace("uid TEXT", "uid TEXT, code INTEGER UNIQUE").replace("P(id)", "P(code)")
JOIN = "SELECT C.id,P.id,D.id FROM C JOIN P ON C.ref=P.id JOIN D ON D.ref=C.id ORDER BY C.id"


async def verify(root, source, parents, joins, holds):
    dst = Destination(root)
    expected = {"P": parents, "C": {c: c for c, _, _ in joins}, "D": {d: d for _, _, d in joins}}
    members = {(e, sid) for e, keys in expected.items() for sid in keys}
    snapshots = []
    try:
        for _ in range(3):
            result = await run(root, dst, plan(), source)
            with closing(StateStore(root / "state.db")) as state:
                keys = {e: state.verified_parent_keys("r", e, e) for e in "PCD"}
                intents = [
                    tuple(row)
                    for row in state.conn.execute(
                        "SELECT source_entity,source_id FROM write_intents"
                    )
                ]
                receipts = [
                    (w.target_entity, w.source_id) for w in state.get_applied_wal_reverse("r")
                ]
                snapshots.append(
                    (
                        dst.read(JOIN),
                        result.state,
                        result.blocked_count,
                        result.reconciliation.passed,
                        keys,
                        len(intents),
                        len(receipts),
                        len(dst.calls),
                        state.unresolved_writes("r"),
                        state.rollback_preflight("r")[1],
                    )
                )
                statuses = {e: state.get_record_statuses_map("r", e) for e in "PCD"}
    finally:
        await source.aclose()
    assert snapshots[0] == snapshots[1] == snapshots[2]
    assert snapshots[0] == (
        joins,
        RunState.QUARANTINE_REVIEW,
        sum(holds.values()),
        False,
        expected,
        len(members),
        len(members),
        3,
        set(),
        None,
    )
    assert set(intents) == set(receipts) == members
    with closing(StateStore(root / "state.db")) as state:
        assert state.count_record_statuses("r")["BLOCKED_ON_PARENT"] == sum(holds.values())
        for row in state.list_record_states("r"):
            if holds.get((row["entity"], row["source_id"])) == 2:
                assert row["payload_json"] == "{}"
                assert "Repeated" in row["error_message"]
        for e in "PCD":
            assert not state.get_hygiene_lineage_map("r", e)
            assert state.lookup_target_ids_map("r", e) == expected[e]
    with duckdb.connect(str(get_run_stage_db_path("r")), read_only=True) as stage:
        for idx, e in enumerate("PCD", 1):
            clean = stage.execute(f"SELECT id FROM clean_{idx} ORDER BY id").fetchall()
            for (name, sid), occurrences in holds.items():
                if name == e and occurrences > 1:
                    assert (sid,) not in clean
    assert dst.read("SELECT id FROM P ORDER BY id") == [(p,) for p in sorted(parents.values())]
    assert sorted(dst.read("SELECT * FROM C")) == [(c, p) for c, p, _ in joins]
    assert sorted(dst.read("SELECT * FROM D")) == sorted((d, c) for c, _, d in joins)
    assert {
        e: sorted((r["__source_id"], r["id"], r.get("ref")) for r in rows) for e, rows in dst.calls
    } == {
        "P": sorted((sid, uid, None) for sid, uid in parents.items()),
        "C": [(c, c, p) for c, p, _ in joins],
        "D": sorted((d, d, c) for c, _, d in joins),
    }
    for report in result.reconciliation.entities:
        e = report.source_entity
        blocked = {sid: "BLOCKED_ON_PARENT" for (name, sid) in holds if e == name}
        assert statuses[e] == {**dict.fromkeys(expected[e], "SUCCEEDED"), **blocked}
        count = sum(n for (name, sid), n in holds.items() if e == name)
        assert report.quarantined_or_blocked_count == count
        assert report.source_total_rows == len(expected[e]) + count
        assert report.actual_target_rows == report.expected_target_rows == len(expected[e])
        assert report.merged_duplicates_count == 0


@pytest.mark.parametrize("case", ["forward", "reverse", "distinct"])
async def test_repeated_parent(root, case):
    good = b'{"id":"x","uid":"A","code":7}'
    bad = b'{"id":"x","uid":"H","uid":"J","code":8}'
    parents = {"z": "Z"}
    if case == "distinct":
        bad = bad.replace(b'"x"', b'"y"')
        parents["x"] = "A"
    if case == "reverse":
        good, bad = bad, good

    def handle(request):
        body = {
            "/P": b"[" + good + b"," + bad + b',{"id":"z","uid":"Z","code":9}]',
            "/C": b'[{"id":"good","ref":9},{"id":"fraction","ref":8}]',
            "/D": DESCENDANTS,
        }[request.url.path]
        return httpx.Response(200, content=body)

    source = await reader(root, "openapi", handle, ddl=ALT)
    holds = {("P", "y"): 1} if case == "distinct" else {("P", "x"): 2}
    holds.update({("C", "fraction"): 1, ("D", "df"): 1})
    await verify(root, source, parents, [("good", "Z", "dg")], holds)


@pytest.mark.parametrize(
    "case",
    [
        "pages",
        "reverse",
        "single",
        "batches",
        "fractional",
        "distinct",
        "conflict",
        "identical",
        "null-omitted",
        "typed",
    ],
)
async def test_repeated_child(root, case):
    one = b'{"id":"fraction","ref":8}'
    two = b'{"id":"fraction","ref":7,"re\\u0066":8}'
    if case == "distinct":
        two = two.replace(b"fraction", b"other")
    elif case == "reverse":
        one, two = two, one
    elif case == "null-omitted":
        one, two = b'{"id":"fraction","ref":null}', b'{"id":"fraction"}'
    elif case in ("fractional", "conflict", "identical", "typed"):
        value = {"fractional": b"7.9", "conflict": b"7", "identical": b"8", "typed": b'"8"'}
        two = one.replace(b"8", value[case])
    pages = []
    batches = []
    single = case in ("single", "batches")

    def handle(request):
        body = {"/P": PARENTS, "/D": DESCENDANTS}.get(request.url.path)
        tail = b"}"
        if body is None:
            pages.append(request.url.params.get("cursor"))
            if pages[-1] is None:
                body = b'[{"id":"good","ref":7},' + one + (b"," + two if single else b"") + b"]"
                if not single:
                    tail = b',"next":"two"}'
            else:
                body = b"[" + two + b"]"
        return httpx.Response(200, content=b'{"data":{"items":' + body + b"}" + tail)

    source = await reader(root, "yaml", handle, nested=True)
    read = source.read_batches

    async def observed(entity, **kwargs):
        if case == "batches":
            kwargs["batch_size"] = 1
        async for table in read(entity, **kwargs):
            if entity == "C":
                batches.append(table.num_rows)
            yield table

    source.read_batches = observed
    joins = [("good", "A", "dg")]
    holds = {("C", "fraction"): 2, ("D", "df"): 1}
    if case == "distinct":
        joins.insert(0, ("fraction", "H", "df"))
        holds = {("C", "other"): 1}
    await verify(root, source, {"7": "A", "8": "H"}, joins, holds)
    assert pages == ([None] if single else [None, "two"])
    assert batches == ({"batches": [1, 1, 1], "single": [3]}.get(case, [2, 1]))


async def test_large_conflict_scope(root):
    await benchmark(root)


@pytest.mark.parametrize("reverse", [False, True])
async def test_wide_duplicate_alternate(root, reverse):
    fields = "".join(f", business_column_with_long_name_{i} TEXT" for i in range(200))
    ddl = ALT.replace("code INTEGER UNIQUE", "code INTEGER UNIQUE" + fields)
    chunks = []

    def handle(request):
        if request.url.path == "/P":
            chunks.append(request.url.params["q"])
            if len(chunks) == 1:
                repeated = [dict(id="x", uid="A", code=k) for k in (7, 8)]
                if reverse:
                    repeated.reverse()
                return httpx.Response(200, json=[*repeated, dict(id="z", uid="Z", code=8)])
            return httpx.Response(200, json=[dict(id="x"), dict(id="z")])
        if request.url.path == "/C":
            return httpx.Response(200, json=[dict(id="fraction", ref=8)])
        return httpx.Response(200, json=[dict(id="df", ref="fraction")])

    source = await reader(root, "yaml", handle, ddl=ddl)
    dst = Destination(root)
    try:
        result = await run(root, dst, plan(), source)
        assert len(chunks) == 2
        assert not dst.read(JOIN) and dst.read("SELECT * FROM P") == [("Z",)]
        assert result.blocked_count == 4 and not result.reconciliation.passed
        with closing(StateStore(root / "state.db")) as state:
            assert state.get_record_status("r", "P", "x") == "BLOCKED_ON_PARENT"
            assert not state.repair_alternates("r")
            assert [w.source_id for w in state.get_applied_wal_reverse("r")] == ["z"]
    finally:
        await source.aclose()


@pytest.mark.parametrize("reverse", [False, True])
async def test_wide_overlapping_alternate(root, reverse):
    fields = "".join(f", business_column_with_long_name_{i} TEXT" for i in range(200))
    ddl = ALT.replace("code INTEGER UNIQUE", "code INTEGER UNIQUE" + fields)
    chunks = []

    def handle(request):
        if request.url.path == "/P":
            chunks.append(request.url.params["q"])
            if len(chunks) == 1:
                repeated = [dict(id="x", uid="A", code=k) for k in (7, 8)]
                if reverse:
                    repeated.reverse()
                return httpx.Response(200, json=[*repeated, dict(id="z", uid="Z", code=8)])
            return httpx.Response(200, json=[dict(id="x", code=7), dict(id="z")])
        if request.url.path == "/C":
            return httpx.Response(200, json=[dict(id="fraction", ref=8)])
        return httpx.Response(200, json=[dict(id="df", ref="fraction")])

    source = await reader(root, "yaml", handle, ddl=ddl)
    dst = Destination(root)
    try:
        result = await run(root, dst, plan(), source)
        assert len(chunks) == 2
        assert not dst.read(JOIN) and dst.read("SELECT * FROM P") == [("Z",)]
        assert result.blocked_count == 4 and not result.reconciliation.passed
        with closing(StateStore(root / "state.db")) as state:
            assert state.get_record_status("r", "P", "x") == "BLOCKED_ON_PARENT"
            assert not state.repair_alternates("r")
            assert [w.source_id for w in state.get_applied_wal_reverse("r")] == ["z"]
    finally:
        await source.aclose()


WIDE = ALT.replace("code INTEGER UNIQUE", "code INTEGER UNIQUE" + "".join(
    f", business_column_with_long_name_{i} TEXT" for i in range(200)
))


@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize("codes,later", [((7, 8), None), ((7, 8), 7), ((7, 8), 6), ((7, 6), 8)])
async def test_wide_competing_codes(root, reverse, codes, later):
    chunks = []

    def handle(request):
        if request.url.path == "/P":
            chunks.append(request.url.params["q"])
            if len(chunks) == 1:
                repeated = [dict(id="x", uid="A", code=k) for k in codes]
                if reverse:
                    repeated.reverse()
                rows = [*repeated, dict(id="z", uid="Z", code=8), dict(id="w", uid="W", code=9)]
            else:
                x = dict(id="x") if later is None else dict(id="x", code=later)
                rows = [x, dict(id="z"), dict(id="w")]
            return httpx.Response(200, json=rows)
        if request.url.path == "/C":
            return httpx.Response(200, json=[dict(id="fraction", ref=8), dict(id="good", ref=9)])
        return httpx.Response(200, content=DESCENDANTS)

    source = await reader(root, "yaml", handle, ddl=WIDE)
    holds = {("P", "x"): 2, ("C", "fraction"): 1, ("D", "df"): 1}
    await verify(root, source, {"z": "Z", "w": "W"}, [("good", "W", "dg")], holds)
    assert len(chunks) == 2 and "code" in chunks[0] and "code" not in chunks[1]
    with closing(StateStore(root / "state.db")) as ledger:
        assert [sid for _, _, _, sid in ledger.repair_alternates("r")] == ["w"]
        assert sorted(
            (w.source_id, w.target_id, w.action.value) for w in ledger.get_applied_wal_reverse("r")
        ) == [
            ("dg", "dg", "CREATED"), ("good", "good", "CREATED"),
            ("w", "W", "CREATED"), ("z", "Z", "CREATED"),
        ]


@pytest.mark.parametrize("missing", [False, True])
async def test_paged_wide_members(root, missing):
    # Earlier and later duplicate members plus a surplus on another page.
    pages = []

    def handle(request):
        tail = b"}"
        if request.url.path == "/P":
            pages.append(request.url.params.get("cursor"))
            if len(pages) == 1:
                body = b'[{"id":"x","code":6,"code":7},{"id":"z","uid":"Z","code":"008"}]'
                tail = b',"next":"two"}'
            elif len(pages) == 2:
                body = b'[{"id":"x","code":5},{"id":"w","uid":"W","code":"8"}]'
            else:
                body = b'[{"id":"w"},{"id":"z"},{"id":"x","code":"008","co\\u0064e":4}]'
        elif request.url.path == "/C":
            body = b'[{"id":"fraction","ref":"008"},{"id":"good","ref":"8"}]'
        else:
            body = DESCENDANTS
        return httpx.Response(200, content=b'{"data":{"items":' + body + b"}" + tail)

    ddl = WIDE.replace("code INTEGER", "code TEXT").replace("ref INTEGER", "ref TEXT")
    source = await reader(root, "yaml", handle, ddl=ddl, nested=True)
    read = source.read_batches

    async def observed(entity, **kwargs):
        kwargs["batch_size"] = 1
        async for table in read(entity, **kwargs):
            if missing and entity == "P":
                metadata = table.schema.metadata or {}
                metadata.pop(b"gtadx.competing.code", None)
                table = table.replace_schema_metadata(metadata)
            yield table

    source.read_batches = observed
    dst = Destination(root)
    try:
        for _ in range(2):
            result = await run(root, dst, plan(), source)
            assert result.blocked_count == (6 if missing else 4)
            assert dst.read(JOIN) == ([] if missing else [("good", "W", "dg")])
            assert sorted(dst.read("SELECT id FROM P")) == [("W",), ("Z",)]
        assert pages == [None, "two", None]
        with duckdb.connect(str(get_run_stage_db_path("r")), read_only=True) as stage:
            assert stage.execute("SELECT count(*) FROM raw_1").fetchone() == (4,)
            rows = stage.execute("SELECT spelling FROM competing_1 WHERE field_name='code'")
            assert {value for value, in rows.fetchall()} == (
                {None} if missing else {"4", "6", "7", "008"}
            )
    finally:
        await source.aclose()


async def test_wide_v3_upgrade(root):
    phase = "legacy"
    requests = []

    def handle(request):
        if request.url.path == "/P":
            requests.append(phase)
            if "code" in request.url.params["q"]:
                # Legacy staging lost the first code, leaving only 7.
                code = 6 if phase == "legacy" else 8
                rows = [dict(id="x", uid="A", code=k) for k in (code, 7)]
                rows.extend([dict(id="w", uid="W", code=9), dict(id="z", uid="Z", code=8)])
            elif phase == "broken":
                return httpx.Response(200, content=b"[")
            else:
                rows = [dict(id="x", code=7), dict(id="w"), dict(id="z")]
            return httpx.Response(200, json=rows)
        if request.url.path == "/C":
            return httpx.Response(200, json=[dict(id="fraction", ref=8), dict(id="good", ref=9)])
        return httpx.Response(200, content=DESCENDANTS)

    source = await reader(root, "yaml", handle, ddl=WIDE)
    dst = Destination(root)
    old = [("fraction", "Z", "df"), ("good", "W", "dg")]
    try:
        await run(root, dst, plan(), source)
        assert dst.read(JOIN) == old
        with closing(sqlite3.connect(root / "state.db")) as db, db:
            db.execute("PRAGMA user_version=0")
            assert not db.execute("SELECT 1 FROM source_revalidation").fetchall()
        with duckdb.connect(str(get_run_stage_db_path("r"))) as stage:
            stage.execute("DROP TABLE competing_1")
            stage.execute("UPDATE _stage_meta SET rules_hash='source-evidence-v3:legacy'")
        for phase in ("broken", "recheck"):
            with closing(StateStore(root / "state.db")) as ledger:
                assert ledger.pending_sources("r") == set("PCD")
                assert not ledger.verified_parent_keys("r", "C", "C")
                assert ledger.rollback_preflight("r")[1]
                with pytest.raises(PermissionError, match="Revalidate"):
                    await MigrationRunner(ledger).propose_self_heal(
                        run_id="r", mapping=plan(), target_catalog=await dst.discover_schema()
                    )
            if phase == "broken":
                with pytest.raises(ValueError, match="source evidence for P"):
                    await run(root, dst, plan(), source)
            else:
                result = await run(root, dst, plan(), source)
                assert not result.reconciliation.passed
        for _ in range(2):
            result = await run(root, dst, plan(), source)
            assert result.state == RunState.QUARANTINE_REVIEW
            with closing(StateStore(root / "state.db")) as ledger:
                assert ledger.unresolved_writes("r") == {("C", "fraction"), ("D", "df")}
                assert ledger.verified_parent_keys("r", "C", "C") == {"good": "good"}
                assert ledger.verified_parent_keys("r", "D", "D") == {"dg": "dg"}
                assert [sid for _, _, _, sid in ledger.repair_alternates("r")] == ["w"]
                assert (await MigrationRunner(ledger).rollback(
                    run_id="r", target=dst, mapping=plan()
                )).error_message
            assert len(dst.calls) == 3 and dst.read(JOIN) == old
        assert requests == [
            "legacy", "legacy", "broken", "broken", "recheck", "recheck"
        ]
    finally:
        await source.aclose()


async def test_disputed_graph_parent(files):
    spec = related_mapping(files, "alternate")
    dst = RelatedGraph(files)
    ddl = """
        CREATE TABLE Parents(id TEXT PRIMARY KEY, code TEXT, dest TEXT);
        CREATE TABLE A(id TEXT PRIMARY KEY, ref TEXT REFERENCES B(id),
                       link TEXT REFERENCES Parents(code));
        CREATE TABLE B(id TEXT PRIMARY KEY, ref TEXT REFERENCES A(id));
        CREATE TABLE Child(id TEXT PRIMARY KEY, ref TEXT REFERENCES A(id));
    """

    def handle(request):
        if request.url.path == "/Parents":
            return httpx.Response(200, content=(
                b'[{"id":"x","dest":"X","code":"7","code":"8"},'
                b'{"id":"z","dest":"Z","code":"7"}]'
            ))
        return httpx.Response(200, json=[dict(id="1", ref="1", link="7")])

    source = await reader(files, "yaml", handle, ddl=ddl)
    try:
        for _ in range(2):
            result = await run(files, dst, spec, source)
            assert result.state == RunState.QUARANTINE_REVIEW
            assert dst.calls == ["P"] and dst.rows() == [[], [], []]
            with closing(StateStore(files / "state.db")) as ledger:
                assert ledger.verified_parent_keys("r", "Parents", "P") == {"z": "Z"}
                assert "parent" in ledger.list_record_states("r", "A")[0]["error_message"].lower()
    finally:
        await source.aclose()


async def test_disputed_patch_parent(root):
    ddl = WIDE.replace("uid TEXT", "manager INTEGER REFERENCES P(code)")
    requests = []

    def handle(request):
        requests.append(request.url.params["q"])
        if len(requests) == 1:
            rows = [dict(id="x", code=7), dict(id="z", code=8), dict(id="w", code=9),
                    dict(id="fraction", manager=8), dict(id="good", manager=9)]
        else:
            rows = [dict(id="x", code=8), *(dict(id=k) for k in ("z", "w", "fraction", "good"))]
        return httpx.Response(200, json=rows)

    source = await reader(root, "yaml", handle, ddl=ddl)
    with closing(sqlite3.connect(root / "dst.db")) as db, db:
        db.execute("ALTER TABLE P ADD COLUMN manager TEXT REFERENCES P(id)")
    dst = Destination(root)
    try:
        spec = mapping(P=dict(id="id", manager="manager"))
        for _ in range(2):
            result = await run(root, dst, spec, source)
            assert result.state == RunState.QUARANTINE_REVIEW
            assert dst.read("SELECT id,manager FROM P ORDER BY id") == [
                ("fraction", None), ("good", "w"), ("w", None), ("z", None)
            ]
            with closing(StateStore(root / "state.db")) as ledger:
                assert ledger.unresolved_writes("r") == {("P", "fraction")}
        # Omitted and deferred manager fields use separate insert batches.
        assert len(requests) == 2 and len(dst.calls) == 3
        assert dst.calls[-1] == ("P", [{"__source_id": "good", "id": "good", "manager": "w"}])
    finally:
        await source.aclose()


async def test_canonical_upsert_conflict(root):
    class UpsertDestination(Destination):
        async def discover_schema(self):
            catalog = await super().discover_schema()
            catalog.entities["P"].supports_upsert = True
            catalog.entities["P"].external_id_field = "id"
            return catalog

    def handle(request):
        return httpx.Response(200, content=b'[{"id":7,"uid":"A"},{"id":"7","uid":"H"}]')

    source = await reader(root, "openapi", handle)
    dst = UpsertDestination(root)
    try:
        result = await run(root, dst, mapping(P=dict(uid="id")), source)
        assert result.state == RunState.QUARANTINE_REVIEW and result.blocked_count == 2
        assert not result.reconciliation.passed and not dst.calls
        with closing(StateStore(root / "state.db")) as state:
            assert state.get_record_statuses_map("r", "P") == {"7": "BLOCKED_ON_PARENT"}
            assert not state.get_applied_wal_reverse("r")
            assert not state.conn.execute("SELECT 1 FROM write_intents").fetchone()
    finally:
        await source.aclose()


async def test_graph_conflict(files):
    class Repeated(SQLConnector):
        async def read_batches(self, entity, **kwargs):
            async for batch in super().read_batches(entity, **kwargs):
                yield batch
                if entity == "A":
                    yield batch

    dst = Graph(files)
    src = Repeated(f"sqlite:///{files / 'source.db'}")
    for _ in range(2):
        result = await run(files, dst, SPEC, src)
        assert result.state == RunState.QUARANTINE_REVIEW and result.blocked_count == 4
        assert not dst.calls and dst.rows() == [[], [], []]
        with closing(StateStore(files / "state.db")) as state:
            assert not state.get_applied_wal_reverse("r")
            assert not state.conn.execute("SELECT 1 FROM write_intents").fetchone()


async def test_shared_alternate_and_approved_alias(root):
    def handle(request):
        body = {
            "/P": b'[{"id":"x","uid":"same","alt":7},{"id":"x","uid":"same","alt":8},'
            b'{"id":"007","uid":"same","alt":8},{"id":"7","uid":"same","alt":9}]',
            "/C": b'[{"id":"good","ref":9},{"id":"fraction","ref":8}]',
            "/D": DESCENDANTS,
        }[request.url.path]
        return httpx.Response(200, content=body)

    # The business merge guard treats columns named code as external IDs.
    src = await reader(root, "openapi", handle, ddl=ALT.replace("code", "alt"))
    spec = plan()
    spec.entities[0].fuzzy_match_fields = ["uid"]
    spec.entities[0].included_cluster_ids = ["P:007"]
    dst = Destination(root)
    try:
        result = await run(root, dst, spec, src)
        assert result.blocked_count == 4 and not result.reconciliation.passed
        assert dst.read(JOIN) == [("good", "same", "dg")]
        with closing(StateStore(root / "state.db")) as state:
            assert state.get_hygiene_lineage_map("r", "P") == {"007": "007", "7": "007"}
            assert state.lookup_target_ids_map("r", "P") == {"007": "same", "7": "same"}
            assert [sid for _, _, _, sid in state.repair_alternates("r")] == ["7"]
            runner = MigrationRunner(state)
            catalog = await dst.discover_schema()
            await runner.propose_self_heal(run_id="r", mapping=spec, target_catalog=catalog)
            runner.approve_gate(
                run_id="r", gate=GateName.QUARANTINE_RESOLUTION, approver="operator"
            )
            await runner.apply_self_heal(
                run_id="r", target=dst, target_catalog=catalog, mapping=spec
            )
            assert len(dst.calls) == 3 and dst.read(JOIN) == [("good", "same", "dg")]
            undo = await runner.rollback(
                run_id="r", target=dst, mapping=spec, confirm_sequence_gaps=True
            )
            assert undo.state == RunState.ROLLED_BACK
            assert all(not dst.read(f"SELECT * FROM {e}") for e in "PCD")
    finally:
        await src.aclose()


async def test_repeated_cycle_member(root):
    ddl = "CREATE TABLE P(id TEXT PRIMARY KEY, manager TEXT REFERENCES P(id));"
    setup(
        root,
        ddl.replace("PRIMARY KEY", "")
        + "INSERT INTO P VALUES('007',NULL),('7','007'),('x','7'),('x','007');",
        ddl,
    )
    dst = Destination(root)
    spec = mapping(P=dict(id="id", manager="manager"))
    for _ in range(2):
        result = await run(root, dst, spec)
        assert result.state == RunState.QUARANTINE_REVIEW and result.blocked_count == 2
        assert dst.read("SELECT * FROM P ORDER BY id") == [("007", None), ("7", "007")]
        with closing(StateStore(root / "state.db")) as state:
            assert not state.conn.execute(
                "SELECT 1 FROM write_intents WHERE source_id='x'"
            ).fetchall()
            assert state.verified_parent_keys("r", "P", "P") == {"007": "007", "7": "7"}
        assert all(r["__source_id"] != "x" for _, rows in dst.calls for r in rows)


@pytest.mark.parametrize("conflict", ["parent", "child", "none"])
async def test_interrupted_upgrade_preserves_destination(root, conflict):
    phase = "legacy"

    def handle(request):
        parents = PARENTS
        if conflict == "parent" and phase != "legacy":
            parents = parents[:-1] + b',{"id":"8","uid":"A","uid":"B"}]'
        body = {"/P": parents, "/D": DESCENDANTS}.get(request.url.path)
        if body is None:
            if phase == "broken":
                return httpx.Response(200, content=b"[")
            body = b'[{"id":"good","ref":7},{"id":"fraction","ref":8}'
            if phase != "legacy" and conflict == "child":
                body += b',{"id":"fraction","ref":7,"ref":8}'
            body += b"]"
        return httpx.Response(200, content=body)

    src = await reader(root, "openapi", handle)
    spec = plan()
    dst = Destination(root)
    old = [("fraction", "H", "df"), ("good", "A", "dg")]
    try:
        assert (await run(root, dst, spec, src)).state == RunState.COMPLETED
        assert dst.read(JOIN) == old
        # Prior version had a source_revalidation table, empty after settlement.
        with closing(StateStore(root / "state.db")) as ledger:
            assert not ledger.pending_sources("r")
            ledger.conn.execute("DROP TABLE source_hold_counts")
            ledger.conn.commit()
        with duckdb.connect(str(get_run_stage_db_path("r"))) as stage:
            stage.execute("UPDATE _stage_meta SET rules_hash='legacy'")
        for phase in ("broken", "recheck"):
            manager = ControlPlaneManager(state_db_path=root / "state.db")
            with closing(manager.state):
                manager._run_configs["r"] = dict(
                    mapping=spec, source_conn_id="s", target_conn_id="t"
                )
                assert manager.state.pending_sources("r") == set("PCD")
                assert manager.get_run_summary("r")["reconciliation"] is None
                assert not manager.state.verified_parent_keys("r", "C", "C")
                assert manager.get_rollback_preflight("r")["rollback_error"]
                with pytest.raises(RunConflictError):
                    await manager.propose_self_heal("r")
                with pytest.raises(RunConflictError):
                    await manager.apply_self_heal("r")
                with pytest.raises(PermissionError, match="Revalidate"):
                    await manager.runner.propose_self_heal(
                        run_id="r", mapping=spec, target_catalog=await dst.discover_schema()
                    )
                if phase == "broken":
                    with (
                        duckdb.connect(str(get_run_stage_db_path("r")), read_only=True) as stage,
                        pytest.raises(RunConflictError),
                    ):
                        manager._require_checked_stage(stage, 2, "C")
                    with pytest.raises(ValueError, match="source evidence for C"):
                        await run(root, dst, spec, src)
                else:
                    manager._connections.update(s=src, t=dst)
                    manager.build_connector = lambda name: {"s": src, "t": dst}[name]

                    async def described(*args, **kwargs):
                        return None

                    manager.ensure_entities_described = described
                    result = await manager.resume_existing_run("r", auto_approve=True)
                    if conflict == "none":
                        assert result.state == RunState.COMPLETED and result.reconciliation.passed
                        assert len(dst.calls) == 3 and dst.read(JOIN) == old
                        assert not manager.get_rollback_preflight("r")["rollback_error"]
                        undo = await manager.runner.rollback(
                            run_id="r", target=dst, mapping=spec, confirm_sequence_gaps=True
                        )
                        assert undo.state == RunState.ROLLED_BACK and not dst.read(JOIN)
                        return
                    assert result.state == RunState.QUARANTINE_REVIEW
                    assert not result.reconciliation.passed
        disputed = {("C", "fraction"), ("D", "df")}
        if conflict == "parent":
            disputed.add(("P", "8"))
        for _ in range(2):
            result = await run(root, dst, spec, src)
            assert result.state == RunState.QUARANTINE_REVIEW
            assert result.blocked_count == len(disputed) + 1
            manager = ControlPlaneManager(state_db_path=root / "state.db")
            with closing(manager.state):
                assert manager.state.verified_parent_keys("r", "C", "C") == {"good": "good"}
                assert manager.state.verified_parent_keys("r", "D", "D") == {"dg": "dg"}
                assert manager.state.unresolved_writes("r") == disputed
                for row in manager.state.list_record_states("r"):
                    if (row["entity"], row["source_id"]) in disputed:
                        assert row["status"] == "BLOCKED_ON_PARENT" and row["payload_json"] == "{}"
                assert manager.get_rollback_preflight("r")["rollback_error"]
                with pytest.raises(RunConflictError):
                    await manager.start_resume_background("r")
                assert (
                    await manager.runner.rollback(run_id="r", target=dst, mapping=spec)
                ).error_message
            assert dst.read(JOIN) == old and len(dst.calls) == 3
    finally:
        await src.aclose()
