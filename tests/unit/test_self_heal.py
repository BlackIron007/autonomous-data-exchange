"""Unit tests for Metadata-Only Quarantine Self-Healer (PII scrubbing, Gate 4, 1-pass cap)."""

from __future__ import annotations

from typing import Any, Literal

import pyarrow as pa
import pytest

from gtadx.connectors.base import WriteEvidence, WriteOperationResult, uncertain_write
from gtadx.engine.self_heal import QuarantineSelfHealer, normalize_error_signature
from gtadx.engine.state import RecordStatus, StateStore, WriteIntent
from gtadx.hitl.gates import GateName, RunState
from gtadx.hitl.ledger import HITLLedger
from gtadx.schema.ir import (
    EntityMapping,
    EntitySchema,
    FieldMapping,
    FieldSchema,
    FieldType,
    MappingSpec,
    SchemaCatalog,
    SideEffectDescriptor,
)


class MockRepairTarget:
    def __init__(self) -> None:
        self.written_rows: list[dict[str, Any]] = []

    async def discover_schema(self) -> SchemaCatalog:
        return SchemaCatalog(system_name="tgt", protocol="mock", entities={})

    async def inspect_side_effects(self) -> list[SideEffectDescriptor]:
        return []

    async def read_batches(self, entity: str, *, batch_size: int = 1000):
        if False:
            yield pa.table({})

    async def write_batch(
        self,
        entity: str,
        batch: pa.Table,
        *,
        mode: Literal["insert", "patch"],
        id_field: str = "id",
        source_id_field: str = "__source_id",
        idempotency_key: str | None = None,
    ) -> list[WriteOperationResult]:
        res: list[WriteOperationResult] = []
        for row in batch.to_pylist():
            sid = str(row.pop(source_id_field))
            self.written_rows.append(row)
            if float(row.get("budget", 0)) < 0:
                res.append(
                    WriteOperationResult(
                        source_id=sid, status="REJECTED", error="Negative budget",
                        evidence=WriteEvidence.NOT_APPLIED,
                    )
                )
            else:
                res.append(
                    WriteOperationResult(source_id=sid, target_id=f"tgt-{sid}", status="SUCCEEDED")
                )
        return res

    async def compensate(self, entity: str, *, action, target_id: str, patch_fields=None) -> None:
        return None


def test_normalize_error_signature_scrubs_pii_and_ids() -> None:
    sig1 = normalize_error_signature(
        "Duplicate email 'alice@acme.com' on record 10042 (Bearer secretTok123)"
    )
    sig2 = normalize_error_signature(
        "Duplicate email 'bob@globex.io' on record 99812 (Bearer otherTok999)"
    )
    assert sig1 == sig2
    assert "alice@acme.com" not in sig1
    assert "secretTok123" not in sig1


@pytest.mark.asyncio
@pytest.mark.parametrize("unresolved", [False, True, "dispatching", "fulfilled"])
async def test_self_healer_proposes_validates_and_replays_once(unresolved: bool | str) -> None:
    store = StateStore(":memory:")
    ledger = HITLLedger(store.conn)
    target_catalog = SchemaCatalog(
        system_name="tgt",
        protocol="mock",
        entities={
            "departments": EntitySchema(
                name="departments",
                primary_key="id",
                fields=[
                    FieldSchema(name="id", field_type=FieldType.STRING, is_primary_key=True),
                    FieldSchema(name="name", field_type=FieldType.STRING),
                    FieldSchema(name="budget", field_type=FieldType.FLOAT64),
                ],
            )
        },
    )
    mapping = MappingSpec(
        entities=[
            EntityMapping(
                source_entity="src_depts",
                target_entity="departments",
                field_mappings=[
                    FieldMapping(source_field="title", target_field="name"),
                    FieldMapping(source_field="amt", target_field="budget"),
                ],
            )
        ]
    )

    store.upsert_run(
        run_id="r-heal",
        state=RunState.QUARANTINE_REVIEW,
        source_name="src",
        target_name="tgt",
    )
    store.set_record_state(
        run_id="r-heal",
        entity="src_depts",
        source_id="d1",
        status=RecordStatus.QUARANTINED,
        error_message="ValidationRule: negative budget '-500' for id 101",
        payload={"name": "R&D", "budget": -500.0},
    )
    store.set_record_state(
        run_id="r-heal",
        entity="src_depts",
        source_id="d2",
        status=RecordStatus.QUARANTINED,
        error_message="ValidationRule: negative budget '-200' for id 102",
        payload={"name": "Marketing", "budget": -200.0},
    )

    healer = QuarantineSelfHealer()
    plan = await healer.propose_repairs(
        run_id="r-heal",
        target_catalog=target_catalog,
        mapping=mapping,
        state_store=store,
        ledger=ledger,
    )
    assert len(plan.proposals) == 1
    prop = plan.proposals[0]
    assert prop.target_field == "budget"
    assert prop.repair_sql == 'ABS("budget")'
    assert set(prop.affected_source_ids) == {"d1", "d2"}

    target = MockRepairTarget()
    # Must fail without Gate 4 approval
    with pytest.raises(PermissionError):
        await healer.apply_repairs(
            run_id="r-heal",
            target=target,
            target_catalog=target_catalog,
            mapping=mapping,
            state_store=store,
            ledger=ledger,
            auto_approve=False,
        )

    # Approve Gate 4 & apply
    if unresolved == "dispatching":
        store.begin_write(WriteIntent("r-heal", "src_depts", "departments", "migration", ("d2",)))
        with pytest.raises(PermissionError, match="destination history"):
            await healer.apply_repairs(
                run_id="r-heal", target=target, target_catalog=target_catalog, mapping=mapping,
                state_store=store, ledger=ledger, auto_approve=True,
            )
        assert not target.written_rows
        assert store.lookup_target_ids_map("r-heal", "src_depts") == {}
        store.close()
        return
    if unresolved == "fulfilled":
        store.append_write_results("r-heal", "departments", [
            WriteOperationResult(source_id="d2", status="SUCCEEDED", status_code=204)
        ])
    elif unresolved:
        store.append_write_results("r-heal", "departments", [uncertain_write("d2")])
    summary = await healer.apply_repairs(
        run_id="r-heal",
        target=target,
        target_catalog=target_catalog,
        mapping=mapping,
        state_store=store,
        ledger=ledger,
        auto_approve=True,
    )
    if unresolved:
        assert len(target.written_rows) == 1
        assert summary["still_quarantined"] == 1
        assert store.get_record_status("r-heal", "src_depts", "d2") == RecordStatus.QUARANTINED
        assert store.lookup_target_id("r-heal", "src_depts", "d2") is None
        assert store.get_record_status("r-heal", "src_depts", "d1") == RecordStatus.SUCCEEDED
        store.close()
        return
    assert summary == {"repaired_succeeded": 2, "still_quarantined": 0}
    assert store.get_record_status("r-heal", "src_depts", "d1") == RecordStatus.SUCCEEDED
    assert store.lookup_target_id("r-heal", "src_depts", "d2") == "tgt-d2"
    assert ledger.get_latest_decision("r-heal", GateName.QUARANTINE_RESOLUTION) is not None
    store.close()
