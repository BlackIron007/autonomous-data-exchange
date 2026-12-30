"""Gate 4 against independent state and foreign-key enforcing destinations."""

import asyncio
import json
import multiprocessing
import os
import sqlite3
from contextlib import aclosing, closing, suppress

import httpx
import pytest
import sqlalchemy as sa
from http_destination import serve_catalog

from gtadx.api.app import create_control_plane_app
from gtadx.api.manager import ControlPlaneManager, RunConflictError
from gtadx.connectors.base import WriteEffect, WriteEvidence, WriteOperationResult
from gtadx.connectors.http_resilience import HTTPWritePolicy
from gtadx.connectors.openapi import OpenAPIConnector
from gtadx.connectors.sql import SQLConnector
from gtadx.connectors.yaml_spec import YAMLConnectorSpec, YAMLSpecConnector
from gtadx.engine.runner import MigrationRunner
from gtadx.engine.state import RecordStatus, StateStore
from gtadx.hitl.gates import GateName, RunState, compute_artifact_hash
from gtadx.schema.ir import EntityMapping, FieldMapping, MappingSpec

GATE = GateName.QUARANTINE_RESOLUTION


def spec(*entities):
    return MappingSpec(
        entities=[
            EntityMapping(
                source_entity=e,
                target_entity=e,
                field_mappings=[FieldMapping(source_field=f, target_field=f) for f in fields],
            )
            for e, fields in entities
        ]
    )


PARENT = spec(("P", ["budget"]))


class Receiver(SQLConnector):
    def __init__(self, root, fault=None):
        self.root = root
        self.calls = []
        self.fault = fault
        super().__init__(f"sqlite:///{root / 'dst.db'}")
        sa.event.listen(self._engine, "connect", lambda db, _: db.execute("PRAGMA foreign_keys=ON"))

    async def write_batch(self, entity, batch, *, mode, id_field, source_id_field, **kwargs):
        self.calls.append((entity, mode, batch.to_pylist()))
        with closing(sqlite3.connect(self.root / "state.db", timeout=0)) as observer:
            observer.execute("BEGIN IMMEDIATE")
        if self.fault == "before":
            os._exit(71)
        results = await super().write_batch(
            entity,
            batch,
            mode=mode,
            id_field=id_field,
            source_id_field=source_id_field,
        )
        if self.fault == "after":
            os._exit(72)
        if self.fault == "lost":
            raise TimeoutError
        if self.fault == "cancel":
            raise asyncio.CancelledError
        return results

    def read(self, sql="SELECT id,budget FROM P"):
        with closing(sqlite3.connect(self.root / "dst.db")) as db:
            return db.execute(sql).fetchall()


@pytest.fixture
def root(tmp_path, monkeypatch):
    monkeypatch.setenv("GTADX_TEMP_DIR", str(tmp_path / "stage"))
    for name in ("src", "dst"):
        with sqlite3.connect(tmp_path / f"{name}.db") as db:
            if name == "src":
                db.executescript(
                    "CREATE TABLE P(id INTEGER PRIMARY KEY,budget REAL);"
                    "INSERT INTO P VALUES(89,-42);"
                )
            else:
                db.execute(
                    "CREATE TABLE P(id INTEGER PRIMARY KEY AUTOINCREMENT,"
                    "budget REAL CHECK(budget>=0))"
                )
    return tmp_path


async def prepare(root, mapping=PARENT, before_plan=None, *, wire=None):
    receiver = Receiver(root)
    target = receiver
    if wire is not None:
        # Use the same REST destination throughout. The initial rejection is
        # supplied by the SQLite constraint behind the test endpoint.
        serve_catalog(wire, await receiver.discover_schema())
        target = wire
        target.write_batch = receiver.write_batch
    with closing(StateStore(root / "state.db")) as store:
        runner = MigrationRunner(store)
        result = await runner.run(
            run_id="r",
            source=SQLConnector(f"sqlite:///{root / 'src.db'}"),
            target=target,
            mapping=mapping,
            auto_approve=True,
        )
        assert result.state == RunState.QUARANTINE_REVIEW
        assert outcomes(store)["migration", "P", "89"] == "REJECTED"
        if before_plan:
            before_plan(store)
        plan = await runner.propose_self_heal(
            run_id="r",
            mapping=mapping,
            target_catalog=await target.discover_schema(),
        )
        assert plan.proposals[0].repair_sql == 'ABS("budget")'
        runner.approve_gate(run_id="r", gate=GATE, approver="operator")
    if wire is not None:
        del wire.write_batch
    return receiver


def outcomes(store):
    return {
        (op, entity, sid): status
        for op, entity, sid, status in store.conn.execute(
            "SELECT operation,target_entity,source_id,status FROM write_intents"
        )
    }


async def apply(target, mapping=PARENT):
    with closing(StateStore(target.root / "state.db")) as store:
        return await MigrationRunner(store).apply_self_heal(
            run_id="r",
            target=target,
            target_catalog=await target.discover_schema(),
            mapping=mapping,
        )


def crash(root, fault):
    asyncio.run(apply(Receiver(root, fault)))


@pytest.mark.parametrize("fault", ["lost", "cancel", "before", "after", "settle"])
async def test_repair_commit_window(root, fault):
    await prepare(root)
    if fault in ("before", "after"):
        child = multiprocessing.get_context("spawn").Process(target=crash, args=(root, fault))
        child.start()
        child.join(60)
        if child.is_alive():
            child.kill()
            child.join()
        assert child.exitcode == (71 if fault == "before" else 72)
    else:
        if fault == "settle":
            with sqlite3.connect(root / "state.db") as db:
                db.execute("""CREATE TRIGGER fail_publish BEFORE INSERT ON record_states
                    WHEN NEW.status='SUCCEEDED' BEGIN SELECT RAISE(ABORT,'fail'); END""")
        with pytest.raises(
            {
                "lost": TimeoutError,
                "cancel": asyncio.CancelledError,
                "settle": sqlite3.IntegrityError,
            }[fault]
        ):
            await apply(Receiver(root, fault))
    dest = Receiver(root)
    expected = [] if fault == "before" else [(1, 42)]
    assert dest.read() == expected
    if fault == "lost":
        with suppress(PermissionError):
            await apply(dest)
        assert dest.read() == expected
    manager = ControlPlaneManager(state_db_path=root / "state.db")
    with closing(manager.state) as store:
        assert store.unresolved_writes("r") == {("P", "89")}
        assert outcomes(store) == {
            ("migration", "P", "89"): "REJECTED",
            ("repair", "P", "89"): "DISPATCHING",
        }
        assert manager.get_rollback_preflight("r")["rollback_error"]
        with pytest.raises(RunConflictError):
            await manager.apply_self_heal("r")
        with pytest.raises(RunConflictError):
            await manager.start_resume_background("r")
        assert (await manager.rollback_run("r")).error_message
        assert not store.get_applied_wal_reverse("r")
        assert not store.lookup_target_ids_map("r", "P")
        assert store.list_record_states("r")[0]["heal_attempt"] == 1
        assert store.get_run_state("r") != RunState.COMPLETED
    with pytest.raises(PermissionError):
        await apply(dest)
    assert not dest.calls


async def test_registration_failure(root):
    await prepare(root)
    with sqlite3.connect(root / "state.db") as db:
        db.execute("""CREATE TRIGGER fail BEFORE INSERT ON write_intents
            WHEN NEW.operation='repair' BEGIN SELECT RAISE(ABORT,'fail'); END""")
    dest = Receiver(root)
    with pytest.raises(sqlite3.IntegrityError):
        await apply(dest)
    assert not dest.calls and not dest.read()
    with closing(StateStore(root / "state.db")) as store:
        assert store.list_record_states("r")[0]["heal_attempt"] == 0


@pytest.mark.parametrize("change", ["input", "rule", "embedded_hash", "run"])
async def test_changed_approval_input(root, change):
    await prepare(root)
    with closing(StateStore(root / "state.db")) as store:
        ledger = MigrationRunner(store).ledger
        artifact = ledger.get_gate_artifact("r", GATE)
        payload = artifact["payload"]
        if change == "input":
            with store.conn:
                store.conn.execute("""UPDATE record_states SET payload_json='{"budget":-100}'""")
        elif change == "rule":
            payload["proposals"][0]["repair_sql"] = "100"
        elif change == "embedded_hash":
            payload["artifact_hash"] = "changed"
        else:
            payload["run_id"] = "other"
        ledger.save_gate_artifact(
            run_id="r", gate=GATE, artifact_hash=artifact["artifact_hash"], artifact_payload=payload
        )
    dest = Receiver(root)
    with pytest.raises(PermissionError):
        await apply(dest)
    assert not dest.calls and not dest.read()


@pytest.mark.parametrize("change", ["duplicate", "overlap", "wrong_target", "old_decision"])
async def test_plan_membership(root, change):
    await prepare(root)
    with closing(StateStore(root / "state.db")) as store:
        runner = MigrationRunner(store)
        payload = runner.ledger.get_gate_artifact("r", GATE)["payload"]
        rule = payload["proposals"][0]
        if change == "duplicate":
            rule["affected_source_ids"].append("89")
        elif change == "overlap":
            payload["proposals"].append(dict(rule, repair_sql="10"))
        elif change == "wrong_target":
            rule["target_entity"] = "Q"
        else:
            rule["repair_sql"] = "100"
        payload["artifact_hash"] = ""
        payload["artifact_hash"] = compute_artifact_hash(payload)
        runner.ledger.save_gate_artifact(
            run_id="r",
            gate=GATE,
            artifact_hash=payload["artifact_hash"],
            artifact_payload=payload,
        )
        if change != "old_decision":
            runner.approve_gate(run_id="r", gate=GATE, approver="operator")
    dest = Receiver(root)
    with pytest.raises(PermissionError):
        await apply(dest)
    assert not dest.calls


async def test_repeated_approval_and_alias(root):
    await prepare(root)
    dest = Receiver(root)
    with closing(StateStore(root / "state.db")) as store:
        store.record_hygiene_lineage(run_id="r", entity="P", golden_to_merged={"89": ["89", "90"]})
        runner = MigrationRunner(store)
        plan = await runner.propose_self_heal(
            run_id="r",
            mapping=PARENT,
            target_catalog=await dest.discover_schema(),
        )
        runner.approve_gate(run_id="r", gate=GATE, approver="operator")
        decision = runner.ledger.get_latest_decision("r", GATE)
        assert decision.artifact_hash == plan.artifact_hash
    assert (await apply(dest))["repaired_succeeded"] == 1
    assert (await apply(dest))["repaired_succeeded"] == 0
    assert len(dest.calls) == 1 and dest.read() == [(1, 42)]
    with closing(StateStore(root / "state.db")) as store:
        assert store.get_run_state("r") == RunState.COMPLETED
        assert store.verified_parent_keys("r", "P", "P") == {"89": "1"}
        assert store.lookup_target_ids_map("r", "P") == {"89": "1", "90": "1"}
        assert store.list_record_states("r")[0]["heal_attempt"] == 1
        assert outcomes(store)["migration", "P", "89"] == "REJECTED"
        assert outcomes(store)["repair", "P", "89"] == "SUCCEEDED"
        assert store.conn.execute(
            "SELECT repair_approval FROM write_intents WHERE operation='repair'"
        ).fetchone()[0] == compute_artifact_hash(decision)
        assert [e.action for e in store.get_applied_wal_reverse("r")] == ["CREATED"]
        assert not store.rollback_preflight("r")[1]
        MigrationRunner(store).approve_gate(run_id="r", gate=GATE, approver="changed")
    with pytest.raises(PermissionError):
        await apply(dest)
    assert len(dest.calls) == 1


@pytest.mark.parametrize(
    "fault",
    ["missing", "duplicate", "contradict", "refused", "unknown", "updated", "identity", "claim",
     "noncanonical"],
)
async def test_mixed_receipts(root, fault):
    with sqlite3.connect(root / "src.db") as db:
        db.execute("INSERT INTO P VALUES(90,-7),(91,-8)")
    await prepare(root)

    class Mixed(Receiver):
        async def write_batch(self, entity, batch, **kwargs):
            results = await super().write_batch(entity, batch.slice(0, 2), **kwargs)
            if fault == "duplicate":
                results.append(results[1])
            if fault == "missing":
                results.pop()
            if fault == "contradict":
                results[1].evidence = WriteEvidence.NOT_APPLIED
            if fault == "identity":
                results[1].created_payload["id"] = 999
            if fault == "noncanonical":
                results[1].target_id = "002"
            if fault == "claim":
                results[1].target_id = results[0].target_id
            if fault == "unknown":
                results[1].effect = WriteEffect.UNKNOWN
            if fault == "updated":
                results[1].effect = WriteEffect.UPDATED
            results.append(
                WriteOperationResult(
                    status="REJECTED",
                    evidence=WriteEvidence.NOT_APPLIED,
                    source_id="91",
                )
            )
            return results

    dest = Mixed(root)
    await apply(dest)
    assert dest.read() == [(1, 42), (2, 7)]
    with closing(StateStore(root / "state.db")) as store:
        verified = fault in ("refused", "unknown", "updated")
        assert outcomes(store)["repair", "P", "89"] == (
            "UNCERTAIN" if fault == "claim" else "SUCCEEDED"
        )
        assert outcomes(store)["repair", "P", "90"] == ("SUCCEEDED" if verified else "UNCERTAIN")
        assert outcomes(store)["repair", "P", "91"] == "REJECTED"
        assert store.lookup_target_ids_map("r", "P") == (
            {} if fault == "claim" else {"89": "1", "90": "2"} if verified else {"89": "1"}
        )
        assert bool(store.rollback_preflight("r")[1]) == (fault != "refused")
        assert store.get_run_state("r") == RunState.QUARANTINE_REVIEW
        assert all(r["heal_attempt"] == 1 for r in store.list_record_states("r"))
    if verified:
        assert (await apply(dest))["repaired_succeeded"] == 0
    else:
        with pytest.raises(PermissionError):
            await apply(dest)
    assert len(dest.calls) == 1


def chain(root, *, alternate=False):
    for name in ("src", "dst"):
        with sqlite3.connect(root / f"{name}.db") as db:
            key = "code" if alternate and name == "src" else "id"
            if key == "code":
                db.executescript("ALTER TABLE P ADD COLUMN code INTEGER; UPDATE P SET code=500;")
            db.executescript(f"""
                CREATE TABLE C(id INTEGER PRIMARY KEY,p INTEGER REFERENCES P({key}),
                    x INTEGER REFERENCES C(id),y INTEGER REFERENCES C(id), label TEXT);
                CREATE TABLE D(id INTEGER PRIMARY KEY,c INTEGER REFERENCES C(id));
            """)
            if name == "src":
                p = 500 if alternate else 89
                db.executescript(f"""
                    INSERT INTO C VALUES(33,{p},34,NULL,'a'),(34,{p},NULL,33,'b');
                    INSERT INTO D VALUES(1,34);
                """)
    return spec(("P", ["budget"]), ("C", ["p", "x", "y", "label"]), ("D", ["c"]))


@pytest.mark.parametrize("stop", ["dependent", "repair_patch", "none"])
async def test_resume_chain(root, stop):
    mapping = chain(root, alternate=True)
    await prepare(root, mapping)
    dest = Receiver(root)
    if stop != "none":
        with sqlite3.connect(root / "state.db") as db:
            db.execute(f"""CREATE TRIGGER stop BEFORE INSERT ON write_intents
                WHEN NEW.operation='{stop}' BEGIN SELECT RAISE(ABORT,'interrupt'); END""")
        with pytest.raises(sqlite3.IntegrityError):
            await apply(dest, mapping)
        with closing(StateStore(root / "state.db")) as store:
            assert store.get_run_state("r") == RunState.QUARANTINE_REVIEW
            assert outcomes(store)["repair", "P", "89"] == "SUCCEEDED"
            if stop == "repair_patch":
                assert store.incomplete_repairs("r")
            with store.conn:
                store.conn.execute("DROP TRIGGER stop")
    await apply(dest, mapping)
    await apply(dest, mapping)
    assert [(e, m) for e, m, _ in dest.calls] == [
        ("P", "insert"),
        ("C", "insert"),
        ("C", "patch"),
        ("C", "patch"),
        ("D", "insert"),
    ]
    assert dest.read(
        "SELECT a.label,b.label,c.label,p.budget FROM C a JOIN P p ON p.id=a.p "
        "LEFT JOIN C b ON a.x=b.id LEFT JOIN C c ON a.y=c.id ORDER BY a.label"
    ) == [
        ("a", "b", None, 42),
        ("b", None, "a", 42),
    ]
    assert dest.read("SELECT label FROM D JOIN C ON c=C.id") == [("b",)]
    with closing(StateStore(root / "state.db")) as store:
        assert store.get_run_state("r") == RunState.COMPLETED
        assert not store.incomplete_repairs("r")
        assert not store.rollback_preflight("r")[1]
        assert outcomes(store)["dependent", "D", "1"] == "SUCCEEDED"
        assert outcomes(store)["repair_patch", "C", "34"] == "SUCCEEDED"
        assert store.list_patched_cycle_fk_map("r", "C") == {"33": {"x": 2}, "34": {"y": 1}}
        assert [
            row[0]
            for row in store.conn.execute(
                "SELECT patch_origin FROM wal_entries WHERE action='PATCH_CYCLE_FK'"
            )
        ] == ["repair_patch"] * 2
        result = await MigrationRunner(store).rollback(
            run_id="r",
            target=dest,
            mapping=mapping,
            confirm_sequence_gaps=True,
        )
        assert result.state == RunState.ROLLED_BACK
        assert not store.rollback_preflight("r")[1]
    assert not dest.read() and not dest.read("SELECT * FROM C")


@pytest.mark.parametrize("fault", ["lost", "refused", "unknown", "zero", "tamper"])
async def test_patch_evidence(root, fault):
    mapping = chain(root)
    await prepare(root, mapping)

    class PatchReceiver(Receiver):
        async def write_batch(self, entity, batch, *, mode, **kwargs):
            if mode == "patch" and fault == "refused":
                self.calls.append((entity, mode, batch.to_pylist()))
                return [
                    WriteOperationResult(
                        source_id=s,
                        status="REJECTED",
                        evidence=WriteEvidence.NOT_APPLIED,
                    )
                    for s in batch["__source_id"].to_pylist()
                ]
            if mode == "patch" and fault == "zero":
                with sqlite3.connect(root / "dst.db") as db:
                    db.execute("DELETE FROM C")
            results = await super().write_batch(entity, batch, mode=mode, **kwargs)
            if mode == "patch":
                if fault == "lost":
                    raise TimeoutError
                if fault == "unknown":
                    results[0].effect = WriteEffect.UNKNOWN
            return results

    dest = PatchReceiver(root)
    if fault == "lost":
        with pytest.raises(TimeoutError):
            await apply(dest, mapping)
    else:
        await apply(dest, mapping)
    with closing(StateStore(root / "state.db")) as store:
        if fault == "tamper":
            with store.conn:
                store.conn.execute("""UPDATE wal_entries SET patch_fields_json='{"x":"2"}'
                    WHERE action='PATCH_CYCLE_FK'""")
        else:
            assert store.get_run_state("r") == RunState.QUARANTINE_REVIEW
            assert store.incomplete_repairs("r")
            assert not dest.read("SELECT * FROM D")
            assert not store.list_patched_cycle_fk_map("r", "C")
        assert bool(store.rollback_preflight("r")[1]) == (fault != "refused")
    other = Receiver(root)
    if fault == "refused":
        await apply(other, mapping)
        assert [(e, m) for e, m, _ in other.calls] == [
            ("C", "patch"),
            ("C", "patch"),
            ("D", "insert"),
        ]
        with closing(StateStore(root / "state.db")) as store:
            assert store.get_run_state("r") == RunState.COMPLETED
    else:
        with pytest.raises(PermissionError):
            await apply(other, mapping)
        assert not other.calls


@pytest.mark.parametrize(
    "case", ["missing", "ambiguous", "alias", "lossy", "selector", "wrong_field"]
)
async def test_binding_guards(root, case):
    mapping = chain(root, alternate=case in ("missing", "ambiguous", "alias"))

    def before(store):
        if case == "missing":
            store.save_repair_alternates("r", "C", "p", [])
        if case in ("ambiguous", "alias"):
            store.save_repair_alternates("r", "C", "p", [(89, 500), (90, 500)])
        if case == "alias":
            store.record_hygiene_lineage(
                run_id="r",
                entity="P",
                golden_to_merged={"89": ["89", "90"]},
            )

    if case == "wrong_field":
        with sqlite3.connect(root / "dst.db") as db:
            db.executescript("""
                ALTER TABLE P ADD COLUMN code INTEGER;
                CREATE UNIQUE INDEX unique_code ON P(code);
                DROP TABLE C;
                CREATE TABLE C(id INTEGER PRIMARY KEY,p INTEGER REFERENCES P(code),
                    x INTEGER REFERENCES C(id),y INTEGER REFERENCES C(id),label TEXT);
            """)
    await prepare(root, mapping, before)

    class BadKey(Receiver):
        async def write_batch(self, entity, batch, **kwargs):
            results = await super().write_batch(entity, batch, **kwargs)
            if (case == "lossy" and entity == "P") or (case == "selector" and entity == "C"):
                for r in results:
                    r.target_id = r.target_id.zfill(3)
            return results

    dest = BadKey(root)
    await apply(dest, mapping)
    with closing(StateStore(root / "state.db")) as store:
        if case in ("selector", "lossy"):
            entity = "C" if case == "selector" else "P"
            assert not store.lookup_target_ids_map("r", entity)
            assert any(
                e.target_entity == entity and e.action == "UNRESOLVED"
                for e in store.get_applied_wal_reverse("r")
            )
        if case == "alias":
            assert store.get_run_state("r") == RunState.COMPLETED
            assert dest.read("SELECT p FROM C") == [(1,), (1,)]
        elif case == "selector":
            assert store.incomplete_repairs("r")
            assert store.get_run_state("r") == RunState.QUARANTINE_REVIEW
            assert store.rollback_preflight("r")[1]
            assert [(e, m) for e, m, _ in dest.calls] == [("P", "insert"), ("C", "insert")]
        else:
            assert [e for e, _, _ in dest.calls] == ["P"]
            assert not dest.read("SELECT * FROM C")
            assert store.get_run_state("r") == RunState.QUARANTINE_REVIEW
            assert all("C.p" in rec["repair_issue"] for rec in store.list_record_states("r", "C"))


async def test_sparse_repair_and_primary_patch(root):
    with sqlite3.connect(root / "src.db") as db:
        db.executescript("""
            ALTER TABLE P ADD COLUMN label TEXT;
            ALTER TABLE P ADD COLUMN x INTEGER REFERENCES P(id);
            INSERT INTO P VALUES(90,-5,'later',89),(91,-3,NULL,NULL);
        """)
    with sqlite3.connect(root / "dst.db") as db:
        db.executescript("""
            ALTER TABLE P ADD COLUMN label TEXT DEFAULT 'omitted';
            ALTER TABLE P ADD COLUMN x INTEGER REFERENCES P(id);
        """)
    mapping = spec(("P", ["budget", "label", "x"]))

    def sparse(store):
        with store.conn:
            store.conn.execute(
                "UPDATE record_states SET payload_json=json_remove("
                "payload_json,'$.label','$.x') WHERE source_id='89'"
            )

    await prepare(root, mapping, sparse)
    dest = Receiver(root)
    await apply(dest, mapping)
    await apply(dest, mapping)
    assert dest.read(
        "SELECT p.budget,p.label,r.budget FROM P p LEFT JOIN P r ON p.x=r.id ORDER BY p.budget"
    ) == [(3, None, None), (5, "later", 42), (42, "omitted", None)]
    with closing(StateStore(root / "state.db")) as store:
        assert store.get_run_state("r") == RunState.COMPLETED
        assert outcomes(store)["repair_patch", "P", "90"] == "SUCCEEDED"
        assert sum(mode == "patch" for _, mode, _ in dest.calls) == 1


async def test_required_cycle_and_descendants_held(root):
    mapping = chain(root)
    with sqlite3.connect(root / "dst.db") as db:
        db.executescript("""
            DROP TABLE C;
            CREATE TABLE C(id INTEGER PRIMARY KEY,p INTEGER REFERENCES P(id),
                x INTEGER NOT NULL REFERENCES C(id), y INTEGER REFERENCES C(id),label TEXT);
        """)
    dest = Receiver(root)
    with closing(StateStore(root / "state.db")) as store:
        store.upsert_run(
            run_id="r", state=RunState.QUARANTINE_REVIEW, source_name="src", target_name="dst"
        )
        for entity, data in [("C", {"x": 1, "label": "a"}), ("D", {"c": 1})]:
            store.set_record_state(
                run_id="r",
                entity=entity,
                source_id="1",
                status=RecordStatus.BLOCKED_ON_PARENT,
                payload=data,
            )
        runner = MigrationRunner(store)
        await runner.propose_self_heal(
            run_id="r", target_catalog=await dest.discover_schema(), mapping=mapping
        )
        runner.approve_gate(run_id="r", gate=GATE, approver="op")
    await apply(dest, mapping)
    assert not dest.calls
    with closing(StateStore(root / "state.db")) as store:
        assert all("atomic graph" in r["repair_issue"] for r in store.list_record_states("r"))
        assert store.get_run_state("r") == RunState.QUARANTINE_REVIEW


async def test_historical_unbound_plan(root):
    await prepare(root)
    with sqlite3.connect(root / "state.db") as db:
        db.execute(
            "UPDATE hitl_gate_artifacts SET artifact_json=json_remove("
            "artifact_json,'$.context_digest') WHERE gate=?",
            (GATE,),
        )
        for column in (
            "repair_digest",
            "repair_input",
            "repair_approval",
            "repair_binding",
            "patch_required",
        ):
            db.execute(f"ALTER TABLE write_intents DROP COLUMN {column}")
        db.execute("ALTER TABLE record_states DROP COLUMN repair_issue")
    dest = Receiver(root)
    assert (await apply(dest))["repaired_succeeded"] == 0
    assert not dest.calls
    with closing(StateStore(root / "state.db")) as store:
        assert outcomes(store) == {("migration", "P", "89"): "REJECTED"}
        assert not store.verified_parent_keys("r", "P", "P")
        assert store.get_run_state("r") == RunState.QUARANTINE_REVIEW


@pytest.mark.parametrize("contradiction", [True, False])
async def test_attempt_and_transport_retry(root, contradiction):
    await prepare(root)

    class Throttle(Receiver):
        requests = 0

        async def write_batch(self, entity, batch, **kwargs):
            self.requests += 1
            if self.requests == 1:
                return [
                    WriteOperationResult(
                        source_id="89",
                        status="REJECTED",
                        status_code=429,
                        evidence=WriteEvidence.NOT_APPLIED,
                        retryable=True,
                        retry_after="0",
                        target_id="unexpected" if contradiction else None,
                    )
                ]
            return await super().write_batch(entity, batch, **kwargs)

    dest = Throttle(root)
    await apply(dest)
    with closing(StateStore(root / "state.db")) as store:
        assert dest.requests == (1 if contradiction else 2)
        assert outcomes(store)["repair", "P", "89"] == (
            "UNCERTAIN" if contradiction else "SUCCEEDED"
        )
        assert bool(store.rollback_preflight("r")[1]) == contradiction
        assert store.list_record_states("r")[0]["heal_attempt"] == 1


async def test_native_reference_and_constant(root):
    with sqlite3.connect(root / "src.db") as db:
        db.executescript("""
            CREATE TABLE C(id INTEGER PRIMARY KEY,p INTEGER REFERENCES P(id),ext INTEGER);
            INSERT INTO C VALUES(1,89,19),(2,89,NULL);
        """)
    with sqlite3.connect(root / "dst.db") as db:
        db.executescript("""
            CREATE TABLE Ext(id INTEGER PRIMARY KEY);
            INSERT INTO Ext VALUES(19);
            INSERT INTO P VALUES(21,4);
            CREATE TABLE C(id INTEGER PRIMARY KEY,p INTEGER REFERENCES P(id),
              ext INTEGER REFERENCES Ext(id),constant_p INTEGER REFERENCES P(id));
        """)
    mapping = spec(("P", ["budget"]), ("C", ["p", "ext"]))
    mapping.entities[1].field_mappings.append(
        FieldMapping(
            target_field="constant_p",
            mapping_kind="constant",
            constant_value="21",
        )
    )
    await prepare(root, mapping)
    dest = Receiver(root)
    await apply(dest, mapping)
    assert dest.read("SELECT p,constant_p,ext FROM C ORDER BY ext") == [
        (22, 21, None),
        (22, 21, 19),
    ]
    with closing(StateStore(root / "state.db")) as store:
        assert store.get_run_state("r") == RunState.COMPLETED


async def test_child_lost_response(root):
    mapping = chain(root)
    await prepare(root, mapping)

    class ChildLoss(Receiver):
        async def write_batch(self, entity, batch, **kwargs):
            self.fault = "lost" if entity == "C" else None
            return await super().write_batch(entity, batch, **kwargs)

    dest = ChildLoss(root)
    with pytest.raises(TimeoutError):
        await apply(dest, mapping)
    with pytest.raises(PermissionError):
        await apply(dest, mapping)
    assert [e for e, _, _ in dest.calls] == ["P", "C"]
    assert dest.read("SELECT p,x,y FROM C") == [(1, None, None)] * 2
    with closing(StateStore(root / "state.db")) as store:
        assert store.unresolved_writes("r") == {("C", "33"), ("C", "34")}
        assert store.rollback_preflight("r")[1]
        assert store.verified_parent_keys("r", "P", "P") == {"89": "1"}
        assert not store.lookup_target_ids_map("r", "C")


@pytest.mark.parametrize(
    "change", ["missing_log", "record", "effect", "alias", "digest", "deferred"]
)
async def test_undo_checks_publication(root, change):
    await prepare(root)
    dest = Receiver(root)
    await apply(dest)
    with closing(StateStore(root / "state.db")) as store:
        with store.conn:
            store.conn.execute(
                {
                    "missing_log": "DELETE FROM wal_entries",
                    "effect": "UPDATE wal_entries SET action='UPDATED'",
                    "record": "UPDATE record_states SET payload_json='{}'",
                    "alias": "DELETE FROM key_map",
                    "digest": "UPDATE write_intents SET repair_digest=NULL",
                    "deferred": "UPDATE write_intents SET patch_required='yes'",
                }[change]
            )
        assert store.rollback_preflight("r")[1]
    with pytest.raises(PermissionError):
        await apply(dest)
    assert len(dest.calls) == 1


class RepairEndpoint:
    """Use the reflected destination schema and commit independently of each HTTP reply."""

    def __init__(self, root, case, *, nested=False):
        self.root = root
        self.case = case
        self.nested = nested
        self.posts = []
        self.deletes = []
        self.refreshes = 0

    async def get_auth_headers(self, *args):
        return {}

    async def force_refresh_auth_headers(self, *args, **kwargs):
        self.refreshes += 1
        return {}

    def __call__(self, request):
        entity, _, key = request.url.path.strip("/").partition("/")
        assert entity in {"P", "C", "D"}
        with closing(sqlite3.connect(self.root / "dst.db")) as db, db:
            db.execute("PRAGMA foreign_keys=ON")
            if request.method == "GET":
                db.row_factory = sqlite3.Row
                rows = [dict(r) for r in db.execute(f"SELECT * FROM {entity}")]
                return httpx.Response(200, json=rows)
            if request.method == "DELETE":
                self.deletes.append(request.url.path)
                db.execute(f"DELETE FROM {entity} WHERE id=?", (key,))
                return httpx.Response(204)
            assert request.method == "POST"
            field = {"P": "budget", "C": "p", "D": "c"}[entity]
            value = json.loads(request.content)[field]
            self.posts.append((entity, value))
            if len(self.posts) == 1 and self.case in ("refusal", "refresh", "second401"):
                status = 429 if self.case == "refusal" else 401
                if self.nested and self.case == "refresh":
                    return httpx.Response(status, json=[{"message": "expired"}])
                return httpx.Response(status, json={"error": "busy"})
            if entity == "C" and self.case == "relationship":
                value = 7
            minted = db.execute(
                f"INSERT INTO {entity}({field}) VALUES(?)", (value,)
            ).lastrowid
        if self.case == "second401":
            return httpx.Response(401, json={"id": minted, "success": True})
        if len(self.posts) == 1:
            if self.nested and self.case == "negative":
                return httpx.Response(
                    201, content=b'{"result":{"key":7,"success":false,"created":false}}',
                )
            if self.case == "conflict":
                return httpx.Response(201, content=b'{"result":{"key":7,"id":8}}')
            if self.case == "duplicate":
                return httpx.Response(201, content=b'{"id":8,"id":7}')
            if self.case == "negative":
                return httpx.Response(201, json={"id": 7, "success": False, "created": False})
            if self.case in ("429", "401", "static", "503"):
                return httpx.Response(
                    401 if self.case == "static" else int(self.case),
                    json={"id": minted, "success": True, "created": True},
                )
            if self.case == "cancel":
                raise asyncio.CancelledError
            if self.case == "lost":
                raise httpx.ReadTimeout("lost")
        receipt = {"key" if self.nested else "id": minted}
        if self.case != "omit":
            receipt[field] = str(value) if entity == "C" and self.case == "type" else value
        return httpx.Response(201, json={"result": receipt} if self.nested else receipt)


def yaml_target(handler, selector, broker=None):
    profile = YAMLConnectorSpec.from_yaml(f"""
system_name: destination
base_url: https://example.com
auth_profile: test
allow_private_network: true
supports_idempotency_key: true
entities: {{}}
default_entity:
  read: {{path: "/{{entity}}"}}
  insert:
    method: POST
    path: "/{{entity}}"
    id_jmespath: '{selector}'
    write_policy: {{non_application_statuses: [422, 429]}}
  delete: {{method: DELETE, path: "/{{entity}}/{{id}}"}}
""")
    return YAMLSpecConnector(
        profile, broker=broker, inner_transport=httpx.MockTransport(handler),
    )


@pytest.mark.parametrize("selector", ["result.key", 'result."key"'])
@pytest.mark.parametrize("case", [
    "negative", "conflict", "relationship", "valid", "refusal", "refresh",
])
async def test_yaml_repair(root, case, selector):
    endpoint = RepairEndpoint(root, case, nested=True)
    await check_http_repair(root, case, endpoint, yaml_target(endpoint, selector, endpoint))


@pytest.mark.parametrize("case", [
    "duplicate", "negative", "429", "401", "static", "503", "relationship", "type",
    "cancel", "lost", "valid", "omit", "refusal", "refresh", "second401",
])
async def test_http_repair(root, case):
    endpoint = RepairEndpoint(root, case)
    target = OpenAPIConnector(
        "https://example.com", allow_private_network=True,
        inner_transport=httpx.MockTransport(endpoint),
        broker=None if case == "static" else endpoint, auth_profile="test",
        write_policies={("P", "insert"): HTTPWritePolicy(
            non_application_statuses={429}, guaranteed_keyed_replay=case == "503",
        )},
    )
    await check_http_repair(root, case, endpoint, target)


async def check_http_repair(root, case, endpoint, target):
    for name in ("src", "dst"):
        with sqlite3.connect(root / f"{name}.db") as db:
            db.executescript("""
                CREATE TABLE C(id INTEGER PRIMARY KEY,p INTEGER NOT NULL REFERENCES P(id));
                CREATE TABLE D(id INTEGER PRIMARY KEY,c INTEGER NOT NULL REFERENCES C(id));
            """)
            if name == "src":
                db.executescript("INSERT INTO C VALUES(33,89); INSERT INTO D VALUES(51,33);")
            else:
                db.execute("INSERT INTO P VALUES(7,99)")
    mapping = spec(("P", ["budget"]), ("C", ["p"]), ("D", ["c"]))
    dest = await prepare(root, mapping, wire=target)
    args = dict(run_id="r", mapping=mapping, target=target)
    success = case in {"valid", "omit", "refusal", "refresh"}
    child = case in {"relationship", "type"}
    interrupted = case in {"lost", "cancel"}
    async with aclosing(target):
        with closing(StateStore(root / "state.db")) as store:
            runner = MigrationRunner(store)
            action = runner.apply_self_heal(**args, target_catalog=target._catalog)
            if interrupted:
                with pytest.raises(asyncio.CancelledError if case == "cancel" else RuntimeError):
                    await action
            else:
                await action
            report = runner.ledger.get_reconciliation_report("r")
            parity = report and report["passed"]
            original = store.get_run_state("r")
            if child:
                record = store.list_record_states("r", "C")[0]
                assert json.loads(record["payload_json"])["p"] == 8
                assert record["status"] == RecordStatus.QUARANTINED
                assert not store.lookup_target_ids_map("r", "C")
                assert store.get_record_status("r", "D", "51") == RecordStatus.BLOCKED_ON_PARENT
        before = dest.read()
        join = dest.read("SELECT C.id,P.id,P.budget FROM C JOIN P ON P.id=C.p")
        descendants = dest.read("SELECT * FROM D")
        calls = list(endpoint.posts)
        with closing(StateStore(root / "state.db")) as store:
            runner = MigrationRunner(store)
            assert runner.ledger.get_reconciliation_report("r") == report
            history = outcomes(store)
            keys = [store.lookup_target_ids_map("r", e) for e in "PCD"]
            wal = [(e.action, e.target_id) for e in store.get_applied_wal_reverse("r")]
            unresolved = store.unresolved_writes("r")
            records = store.list_record_states("r")
            with suppress(PermissionError):
                await runner.apply_self_heal(**args, target_catalog=target._catalog)
            undo = await runner.rollback(**args, confirm_sequence_gaps=True)
        assert endpoint.posts == calls
        assert before == [(7, 99), (8, 42)]
        assert endpoint.refreshes == int(case in {"refresh", "second401"})
        assert history["migration", "P", "89"] == "REJECTED"
        if success:
            assert original == RunState.COMPLETED and parity
            assert calls == [("P", 42)] * (1 + int(case in {"refusal", "refresh"})) + [
                ("C", 8), ("D", 1),
            ]
            assert join == [(1, 8, 42)] and descendants == [(1, 1)]
            assert keys == [{"89": "8"}, {"33": "1"}, {"51": "1"}]
            assert undo.state == RunState.ROLLED_BACK
            assert endpoint.deletes == ["/D/1", "/C/1", "/P/8"]
            assert dest.read() == [(7, 99)]
            return
        assert calls == [("P", 42)] * (1 + int(case == "second401")) + (
            [("C", 8)] if child else []
        )
        assert join == ([(1, 7, 99)] if case == "relationship" else [(1, 8, 42)] if child else [])
        assert not descendants and not parity and original == RunState.QUARANTINE_REVIEW
        assert keys == [{"89": "8"} if child else {}, {}, {}]
        disputed = ("C", "33") if child else ("P", "89")
        assert unresolved == {disputed}
        assert history["dependent" if child else "repair", *disputed] == (
            "DISPATCHING" if interrupted else "UNCERTAIN"
        )
        assert ("dependent", "D", "51") not in history
        assert {r["entity"] for r in records if r["status"] == "SUCCEEDED"} == (
            {"P"} if child else set()
        )
        assert wal == ([] if interrupted else [("UNRESOLVED", "")] + (
            [("CREATED", "8")] if child else []
        ))
        assert undo.error_message and undo.state != RunState.ROLLED_BACK
        manager = ControlPlaneManager(state_db_path=root / "state.db")
        with closing(manager.state):
            manager._run_configs["r"] = {"mapping": mapping, "target_conn_id": "target"}
            manager.build_connector = lambda _: target
            blocked = await manager.rollback_run("r", confirm_sequence_gaps=True)
            assert blocked.error_message and blocked.state != RunState.ROLLED_BACK
            with pytest.raises(RunConflictError):
                await manager.start_resume_background("r")
            app = create_control_plane_app(manager)
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client:
                response = await client.post("/runs/r/self-heal/apply", json={})
                assert response.status_code == 409
            assert manager.state.unresolved_writes("r") == {disputed}
        assert endpoint.posts == calls and not endpoint.deletes and dest.read() == before


@pytest.mark.parametrize("protocol", ["openapi", "yaml"])
async def test_http_mixed_prefix(root, protocol):
    with sqlite3.connect(root / "src.db") as db:
        db.execute("INSERT INTO P VALUES(90,-43),(91,-44),(92,-45)")
    calls = []

    def reply(request):
        value = json.loads(request.content)["budget"]
        calls.append((value, request.headers["Idempotency-Key"]))
        if value == 44:
            return httpx.Response(422, json={"success": False, "error": "invalid"})
        if value == 45 and len(calls) == 4:
            return httpx.Response(429, json={"success": False})
        with sqlite3.connect(root / "dst.db") as db:
            key = db.execute("INSERT INTO P(budget) VALUES(?)", (value,)).lastrowid
        if protocol == "yaml":
            return httpx.Response(201, json={"result": {"key": key, "success": value != 43}})
        if value == 43:
            return httpx.Response(201, content=b'{"id":2,"id":7}')
        return httpx.Response(201, json={"id": key})

    connector = yaml_target(reply, 'result."key"') if protocol == "yaml" else OpenAPIConnector(
        "https://example.com", allow_private_network=True,
        inner_transport=httpx.MockTransport(reply),
        write_policies={("P", "insert"): HTTPWritePolicy(non_application_statuses={422, 429})},
    )
    async with aclosing(connector) as target:
        dest = await prepare(root, wire=target)
        args = dict(run_id="r", mapping=PARENT, target=target)
        with closing(StateStore(root / "state.db")) as store:
            await MigrationRunner(store).apply_self_heal(**args, target_catalog=target._catalog)
        with closing(StateStore(root / "state.db")) as store:
            runner = MigrationRunner(store)
            assert store.lookup_target_ids_map("r", "P") == {"89": "1", "92": "3"}
            assert outcomes(store)["repair", "P", "90"] == "UNCERTAIN"
            assert outcomes(store)["repair", "P", "91"] == "REJECTED"
            with pytest.raises(PermissionError):
                await runner.apply_self_heal(**args, target_catalog=target._catalog)
            assert (await runner.rollback(**args, confirm_sequence_gaps=True)).error_message
    assert [v for v, _ in calls] == [42, 43, 44, 45, 45]
    assert calls[-1] == calls[-2] and len(set(calls)) == 4
    assert dest.read() == [(1, 42), (2, 43), (3, 45)]
