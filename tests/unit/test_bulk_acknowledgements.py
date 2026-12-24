"""Bulk acknowledgements must prove the source association before publishing IDs."""

import sqlite3

import pytest

from gtadx.connectors.sql import SQLConnector
from gtadx.connectors.yaml_spec import _correlate_bulk_results
from gtadx.engine.runner import MigrationRunner
from gtadx.engine.state import StateStore
from gtadx.hitl.gates import RunState
from gtadx.schema.ir import EntityMapping, FieldMapping, MappingSpec

A = {"label": "A", "target": "10", "made": True}
B = {"label": "B", "target": "20", "made": True}


def correlate(ok, failed=(), *, external=False, labels=("A", "B"), **kwargs):
    return _correlate_bulk_results(
        source_ids=["1", "2"],
        clean_rows=[{"label": label} for label in labels],
        succ_rows=ok,
        fail_rows=list(failed),
        external_id_field="label" if external else None,
        result_id_field="target",
        result_error_field="error",
        result_created_field="made",
        **kwargs,
    )


@pytest.mark.parametrize("external", [False, True])
def test_exact_matches_and_confirmed_failures(external):
    results = correlate([B, A], external=external)
    assert [r.target_id for r in results] == ["10", "20"]
    first, second = correlate(
        [{**B, "made": None}], [{"label": "A", "error": "invalid"}], external=external
    )
    assert first.status == "REJECTED" and first.error == "invalid"
    assert second.status == "SUCCEEDED" and second.target_id == "20"
    assert second.effect == "UNKNOWN"


@pytest.mark.parametrize("external", [False, True])
def test_ambiguous_keys_never_publish_ids(external):
    for results in (
        correlate([A, A], external=external),
        correlate([A], [A], external=external),
        correlate([A, B], labels=("A", "A"), external=external),
        correlate([{"target": "10"}, {"target": "20"}], external=external),
        correlate([{**A, "label": "X"}], external=external),
    ):
        assert all(r.status == "UNCERTAIN" and r.target_id is None for r in results)


def test_position_requires_complete_ordered_stream():
    repeated = [A, {**A, "target": "20"}]
    ordered = correlate(repeated, labels=("A", "A"), results_in_input_order=True)
    assert [r.target_id for r in ordered] == ["10", "20"]
    assert all(r.status == "UNCERTAIN" for r in correlate(repeated, labels=("A", "A")))
    conflict = correlate(repeated, results_in_input_order=True)
    assert all(r.status == "UNCERTAIN" for r in conflict)
    duplicate_keys = correlate(
        repeated, labels=("A", "A"), external=True, results_in_input_order=True
    )
    assert all(r.status == "UNCERTAIN" for r in duplicate_keys)
    rows = [{"target": "10"}, {"target": "20"}]
    assert [r.target_id for r in correlate(rows, results_in_input_order=True)] == ["10", "20"]
    for results in (
        correlate(rows[:1], results_in_input_order=True),
        correlate(rows[:1], rows[1:], results_in_input_order=True),
    ):
        assert all(r.status == "UNCERTAIN" for r in results)


@pytest.mark.asyncio
@pytest.mark.parametrize("reply", ["missing", "empty", "duplicate", "reverse", "extra", "omitted"])
async def test_bulk_parent_survival_and_dependent_keys(tmp_path, monkeypatch, reply):
    monkeypatch.setenv("GTADX_TEMP_DIR", str(tmp_path / "stage"))
    src, dst, log = (tmp_path / name for name in ["src.db", "dst.db", "log.db"])
    for path in (src, dst):
        with sqlite3.connect(path) as db:
            db.execute("CREATE TABLE parents(id TEXT PRIMARY KEY, label TEXT)")
            db.execute(
                "CREATE TABLE children(id TEXT PRIMARY KEY, ref TEXT REFERENCES parents(id))"
            )
            if path == src:
                db.execute("INSERT INTO parents VALUES ('1','A'), ('2','B')")
                db.execute("INSERT INTO children VALUES ('c1','1'), ('c2','2')")
    calls = []

    class Bulk(SQLConnector):
        async def write_batch(self, entity, batch, *, mode, **kwargs):
            if entity == "parents":
                with sqlite3.connect(dst) as db:
                    db.execute("INSERT INTO parents VALUES ('10','A'), ('20','B')")
                if reply == "omitted":
                    return []
                return correlate(
                    {
                        "missing": [A],
                        "empty": [],
                        "duplicate": [A, A, B],
                        "reverse": [B, A],
                        "extra": [A, B, {"label": "X", "target": "30", "made": True}],
                    }[reply],
                    external=reply == "duplicate",
                )
            calls.extend(batch.column("ref").to_pylist())
            return await super().write_batch(entity, batch, mode=mode)

        async def compensate_batch(self, entity, **kwargs):
            calls.append("delete")
            return await super().compensate_batch(entity, **kwargs)

    mapping = MappingSpec(
        entities=[
            EntityMapping(
                source_entity=name,
                target_entity=name,
                field_mappings=[
                    FieldMapping(source_field=c, target_field=c) for c in ("id", field)
                ],
            )
            for name, field in [("parents", "label"), ("children", "ref")]
        ]
    )
    store = StateStore(log)
    target = Bulk(f"sqlite:///{dst}")
    result = await MigrationRunner(store).run(
        source=SQLConnector(f"sqlite:///{src}"),
        target=target,
        mapping=mapping,
        auto_approve=True,
        run_id="r",
    )
    store.close()
    store = StateStore(log)
    expected = {
        "missing": {"1": "10"},
        "duplicate": {"2": "20"},
        "reverse": {"1": "10", "2": "20"},
    }.get(reply, {})
    assert store.lookup_target_ids_map("r", "parents") == expected
    assert sorted(calls) == sorted(expected.values())
    with sqlite3.connect(dst) as db:
        assert dict(db.execute("SELECT * FROM children")) == {
            "c" + k: v for k, v in expected.items()
        }
    rb = await MigrationRunner(store).rollback(run_id="r", target=target, mapping=mapping)
    with sqlite3.connect(dst) as db:
        parents = dict(db.execute("SELECT * FROM parents"))
    if reply == "reverse":
        assert rb.state == RunState.ROLLED_BACK and not parents and calls.count("delete") == 2
    else:
        assert parents == {"10": "A", "20": "B"} and "delete" not in calls
        assert rb.error_message and rb.state != RunState.ROLLED_BACK
        assert result.state == RunState.QUARANTINE_REVIEW
        resumed = await MigrationRunner(store).run(
            source=SQLConnector(f"sqlite:///{src}"),
            target=target,
            mapping=mapping,
            auto_approve=True,
            run_id="r",
        )
        assert resumed.state == RunState.QUARANTINE_REVIEW and resumed.error_message
        assert sorted(calls) == sorted(expected.values())
        assert any(e.action.value == "UNRESOLVED" for e in store.get_applied_wal_reverse("r"))
    store.close()
