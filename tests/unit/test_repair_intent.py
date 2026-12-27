"""Gate 4 against independent state and foreign-key enforcing destinations."""

import asyncio
import multiprocessing
import os
import sqlite3
from contextlib import closing, suppress

import pytest
import sqlalchemy as sa

from gtadx.api.manager import ControlPlaneManager, RunConflictError
from gtadx.connectors.base import WriteEffect, WriteEvidence, WriteOperationResult
from gtadx.connectors.sql import SQLConnector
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


async def prepare(root, mapping=PARENT, before_plan=None):
    target = Receiver(root)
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
    return target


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
    ["missing", "duplicate", "contradict", "refused", "unknown", "updated", "identity", "claim"],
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
