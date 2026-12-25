"""Bulk acknowledgements must prove the source association before publishing IDs."""

import sqlite3

import pyarrow as pa
import pytest

from gtadx.connectors.base import (
    BatchRetryableError,
    WriteEffect,
    WriteEvidence,
    WriteOperationResult,
)
from gtadx.connectors.sql import SQLConnector
from gtadx.connectors.yaml_spec import _correlate_bulk_results
from gtadx.engine.bulk_resilience import BulkDispatcher
from gtadx.engine.runner import MigrationRunner
from gtadx.engine.state import RecordStatus, StateStore, WALAction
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


@pytest.mark.parametrize("metadata", [
    {"target": 901, "made": True}, {"made": " TRUE "}, {"target": "901"},
    {"target": 0, "made": False}, {"target": "901", "made": "false"},
])
def test_failed_stream_conflicts_preserve_verified_sibling(metadata):
    first, second = correlate([B], [{"label": "A", "error": "receipt", **metadata}])
    assert (first.status, first.evidence) == ("UNCERTAIN", WriteEvidence.UNKNOWN)
    assert first.target_id is None and first.effect == WriteEffect.UNKNOWN
    assert (second.status, second.target_id, second.effect) == ("SUCCEEDED", "20", "CREATED")


def test_unmatched_failed_receipt_cannot_disappear_behind_validation_rows():
    results = correlate([], [
        {"label": "A", "error": "invalid"}, {"label": "B", "error": "invalid"},
        {"label": "X", "target": "901", "made": True, "error": "receipt"},
    ])
    assert all(r.status == "UNCERTAIN" for r in results)


@pytest.mark.parametrize("ordered", [False, True])
@pytest.mark.parametrize(("returned", "flag", "expected"), [
    ("17", None, "REJECTED"), ("17", "false", "REJECTED"), ("", "", "REJECTED"),
    ("17", True, "UNCERTAIN"), ("18", None, "UNCERTAIN"),
])
def test_failed_echo_of_submitted_identifier(ordered, returned, flag, expected):
    (result,) = _correlate_bulk_results(
        source_ids=["1"], clean_rows=[{"key": 17, "label": "A"}], succ_rows=[],
        fail_rows=[{"key": returned, "label": "A", "flag": flag, "error": "invalid"}],
        external_id_field=None if ordered else "label", result_id_field="key",
        result_error_field="error", result_created_field="flag", results_in_input_order=ordered,
    )
    assert result.status == expected
    assert (result.evidence == WriteEvidence.NOT_APPLIED) == (expected == "REJECTED")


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
@pytest.mark.parametrize(
    "reply", ["missing", "empty", "duplicate", "reverse", "extra", "omitted", "claims", "prefix"]
)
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
    submissions = []

    class Bulk(SQLConnector):
        async def write_batch(self, entity, batch, *, mode, **kwargs):
            if entity == "parents":
                submissions.append(batch.num_rows)
                if len(submissions) > 1:
                    return [created("2", "20")]
                with sqlite3.connect(dst) as db:
                    db.execute("INSERT INTO parents VALUES ('10','A'), ('20','B')")
                if reply == "claims":
                    return [created("1"), created("2")]
                if reply == "prefix":
                    wrong = batch.column("__source_id")[1].as_py()
                    raise BatchRetryableError("busy", completed_results=[created(str(wrong))])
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
    assert submissions == [2]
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
        assert rb.compensated_count == 0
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


def created(sid, target="10"):
    return WriteOperationResult(
        source_id=sid, target_id=target, status="SUCCEEDED", effect=WriteEffect.CREATED
    )


def test_persisted_claim_revokes_canonical_and_alias_only(tmp_path):
    path = tmp_path / "ledger.db"
    store = StateStore(path)
    for entity in ("parents", "other"):
        store.append_write_results("r", entity, [created("1")])
        store.put_key_mapping(
            run_id="r",
            source_entity=entity,
            source_ids=["1", "alias"],
            golden_source_id="1",
            target_entity=entity,
            target_id="10",
        )
        assert store.lookup_target_ids_map("r", entity) == {"1": "10", "alias": "10"}
        store.set_record_state(
            run_id="r", entity=entity, source_id="1", target_id="10", status=RecordStatus.SUCCEEDED
        )
    store.append_write_results("other-run", "parents", [created("2")])
    assert not store.unresolved_writes("other-run")
    store.close()
    store = StateStore(path)
    results = store.append_write_results("r", "parents", [created("2"), created("3", "30")])
    assert [r.target_id for r in results] == [None, "30"]
    store.close()
    store = StateStore(path)
    assert store.lookup_target_ids_map("r", "parents") == {}
    assert store.lookup_target_ids_map("r", "other") == {"1": "10", "alias": "10"}
    assert store.unresolved_writes("r") == {("parents", "1"), ("parents", "2")}
    _, records = store.list_run_record_crosswalk("r", entity="parents")
    assert records[0]["target_id"] is None and records[0]["status"] == "QUARANTINED"
    assert store.append_write_results("r", "parents", [created("4")])[0].target_id is None
    store.close()


def test_upgrade_revokes_already_persisted_conflicting_mappings(tmp_path):
    path = tmp_path / "old.db"
    store = StateStore(path)
    for sid in ("1", "2"):
        store.append_wal(
            run_id="r",
            action=WALAction.CREATED,
            target_entity="parents",
            target_id="10",
            source_id=sid,
        )
        store.put_key_mapping(
            run_id="r",
            source_entity="src",
            source_ids=[sid],
            golden_source_id=sid,
            target_entity="parents",
            target_id="10",
        )
    store.conn.execute("DROP INDEX IF EXISTS idx_wal_destination")
    store.close()
    store = StateStore(path)
    assert store.lookup_target_ids_map("r", "src") == {}
    assert store.unresolved_writes("r") == {("parents", "1"), ("parents", "2")}
    store.close()


@pytest.mark.asyncio
async def test_previous_duplicate_claims_block_before_delete(tmp_path):
    path = tmp_path / "target.db"
    with sqlite3.connect(path) as db:
        db.execute("CREATE TABLE parents(id TEXT PRIMARY KEY)")
        db.execute("INSERT INTO parents VALUES ('10')")
    store = StateStore(tmp_path / "ledger.db")
    store.append_wal_bulk(
        run_id="r", entries=[(WALAction.CREATED, "parents", "10", s, None) for s in ("1", "2")]
    )
    result = await MigrationRunner(store).rollback(
        run_id="r", target=SQLConnector(f"sqlite:///{path}"), mapping=MappingSpec(entities=[])
    )
    assert result.compensated_count == 0 and result.error_message
    with sqlite3.connect(path) as db:
        assert db.execute("SELECT * FROM parents").fetchall() == [("10",)]
    store.close()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "ids,count",
    [
        (["2"], 1),
        (["1", "1"], 2),
        (["1", "3"], 2),
        (["1", "2", "3", "4"], 4),
        (["1"], -1),
        (["1"], 0),
        (["1"], 2),
        ([], 1),
        (["1", "2"], 1),
    ],
)
async def test_prefix_coverage_and_request_offsets(ids, count):
    calls = []

    class Adapter:
        async def write_batch(self, entity, batch, *, idempotency_key, resume_offset=0, **kwargs):
            sids = batch.column("sid").to_pylist()
            calls.append((sids, idempotency_key, resume_offset))
            if len(calls) == 1:
                raise BatchRetryableError(
                    "busy",
                    completed_results=[created(s, s) for s in ids],
                    completed_requests=count,
                    evidence=WriteEvidence.NOT_APPLIED,
                    retry_after="0",
                )
            return [created(s, s) for s in sids]

    original = ["1", "2", "3"]
    results = await BulkDispatcher().dispatch_batch(
        run_id="r",
        connector=Adapter(),
        entity="parents",
        batch=pa.table({"sid": original}),
        source_id_field="sid",
    )
    assert [r.source_id for r in results] == original
    if ids == ["1", "2"]:
        assert calls == [(original, calls[0][1], 0), (["3"], calls[0][1], 1)]
        assert [r.target_id for r in results] == original
    else:
        assert len(calls) == 1
        assert all(r.status == "UNCERTAIN" and r.target_id is None for r in results)


@pytest.mark.asyncio
@pytest.mark.parametrize("raises", [True, False])
async def test_later_bad_coverage_preserves_only_verified_prefix(raises):
    calls = []

    class Adapter:
        async def write_batch(self, entity, batch, *, resume_offset=0, **kwargs):
            calls.append((batch.num_rows, resume_offset))
            repeated = [created("1")]
            if raises or not resume_offset:
                raise BatchRetryableError(
                    "busy", completed_results=repeated, retry_after="0",
                    evidence=WriteEvidence.NOT_APPLIED,
                )
            return repeated

    results = await BulkDispatcher().dispatch_batch(
        run_id="r",
        connector=Adapter(),
        entity="parents",
        batch=pa.table({"__source_id": ["1", "2", "3"]}),
    )
    assert calls == [(3, 0), (2, 1)]
    assert [(r.source_id, r.target_id) for r in results] == [("1", "10"), ("2", None), ("3", None)]
    assert all(r.status == "UNCERTAIN" for r in results[1:])


@pytest.mark.asyncio
async def test_prefix_cannot_split_duplicate_source_id():
    calls = []

    class Adapter:
        async def write_batch(self, entity, batch, **kwargs):
            calls.append(batch.num_rows)
            raise BatchRetryableError("busy", completed_results=[created("1")], retry_after="0")

    results = await BulkDispatcher().dispatch_batch(
        run_id="r",
        connector=Adapter(),
        entity="parents",
        batch=pa.table({"__source_id": ["1", "1"]}),
    )
    assert calls == [2]
    assert len(results) == 2 and all(r.status == "UNCERTAIN" for r in results)
