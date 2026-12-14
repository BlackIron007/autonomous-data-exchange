"""Milestone 7.1 regression tests: empty staging, lazy export mirror, ephemeral progress."""

from __future__ import annotations

import asyncio
import time
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

import pyarrow as pa
import pytest
from fastapi.testclient import TestClient

from gtadx.api.app import create_control_plane_app
from gtadx.api.manager import ControlPlaneManager
from gtadx.api.models import ConnectionSummary
from gtadx.config import RuntimeSettings
from gtadx.connectors.base import WriteOperationResult
from gtadx.connectors.file_export import FileExportConnector
from gtadx.engine.events import RunEventType
from gtadx.engine.runner import MigrationRunner
from gtadx.engine.state import StateStore
from gtadx.hitl.gates import GateName, RunState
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


class _EmptyAndZeroColSourceConnector:
    """Mock source connector yielding 0 rows or 0-column empty Arrow batches."""

    protocol = "openapi3"

    def __init__(self, *, yield_zero_col_batch: bool = False) -> None:
        self._yield_zero_col_batch = yield_zero_col_batch
        self.read_calls: dict[str, int] = {}

    async def discover_schema(self) -> SchemaCatalog:
        return SchemaCatalog(
            system_name="empty_src",
            protocol="openapi3",
            entities={
                "EmptyCampaign": EntitySchema(
                    name="EmptyCampaign",
                    primary_key="Id",
                    fields=[
                        FieldSchema(name="Id", field_type=FieldType.STRING, is_primary_key=True),
                        FieldSchema(name="Name", field_type=FieldType.STRING),
                    ],
                ),
                "ActiveAccount": EntitySchema(
                    name="ActiveAccount",
                    primary_key="Id",
                    fields=[
                        FieldSchema(name="Id", field_type=FieldType.STRING, is_primary_key=True),
                        FieldSchema(name="Name", field_type=FieldType.STRING),
                    ],
                ),
            },
        )

    async def inspect_side_effects(self) -> list[SideEffectDescriptor]:
        return []

    async def read_batches(
        self, entity: str, *, batch_size: int = 1000, max_rows: int | None = None
    ) -> AsyncIterator[pa.Table]:
        self.read_calls[entity] = self.read_calls.get(entity, 0) + 1
        if entity == "EmptyCampaign":
            if self._yield_zero_col_batch:
                yield pa.Table.from_pylist([])
            return
        yield pa.Table.from_pylist([{"Id": "A1", "Name": "Acme"}])

    async def write_batch(
        self,
        entity: str,
        batch: pa.Table,
        *,
        mode: str = "insert",
        id_field: str = "id",
        source_id_field: str = "__source_id",
    ) -> list[WriteOperationResult]:
        return []

    async def compensate(
        self,
        entity: str,
        *,
        action: str,
        target_id: str,
        patch_fields: dict[str, Any] | None = None,
    ) -> None:
        return None


@pytest.mark.asyncio
async def test_m71_empty_and_zero_col_tables_stage_cleanly_with_zero_warnings_and_parity(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GTADX_TEMP_DIR", str(tmp_path / "staging"))
    monkeypatch.setenv("GTADX_STAGE_CONCURRENCY", "8")
    assert RuntimeSettings.from_env().stage_concurrency == 8

    for zero_col in (False, True):
        state = StateStore(tmp_path / f"state_{zero_col}.sqlite")
        runner = MigrationRunner(state)
        src = _EmptyAndZeroColSourceConnector(yield_zero_col_batch=zero_col)
        src_cat = await src.discover_schema()
        tgt = FileExportConnector(
            system_name="empty_tgt",
            export_format="xlsx",
            catalog=src_cat,
        )
        mapping = MappingSpec(
            entities=[
                EntityMapping(
                    source_entity="EmptyCampaign",
                    target_entity="EmptyCampaign",
                    field_mappings=[
                        FieldMapping(source_field="Id", target_field="Id"),
                        FieldMapping(source_field="Name", target_field="Name"),
                    ],
                ),
                EntityMapping(
                    source_entity="ActiveAccount",
                    target_entity="ActiveAccount",
                    field_mappings=[
                        FieldMapping(source_field="Id", target_field="Id"),
                        FieldMapping(source_field="Name", target_field="Name"),
                    ],
                ),
            ]
        )
        try:
            run_id = f"run-empty-{zero_col}"
            paused_g2 = await runner.run(
                source=src,
                target=tgt,
                mapping=mapping,
                run_id=run_id,
                auto_approve=False,
            )
            assert paused_g2.state == RunState.AWAITING_SCHEMA_APPROVAL
            g1 = runner.ledger.get_gate_artifact(run_id, GateName.SCHEMA_APPROVAL)
            assert g1 is not None
            runner.approve_gate(run_id=run_id, gate=GateName.SCHEMA_APPROVAL, approver="op")

            paused_hyg = await runner.run(
                source=src,
                target=tgt,
                mapping=mapping,
                run_id=run_id,
                auto_approve=False,
            )
            assert paused_hyg.state == RunState.AWAITING_HYGIENE_APPROVAL
            g2 = runner.ledger.get_gate_artifact(run_id, GateName.HYGIENE_APPROVAL)
            assert g2 is not None
            assert g2["payload"]["entity_warnings"] == []
            assert g2["payload"]["raw_counts"]["EmptyCampaign"] == 0
            assert g2["payload"]["raw_counts"]["ActiveAccount"] == 1

            runner.approve_gate(run_id=run_id, gate=GateName.HYGIENE_APPROVAL, approver="op")
            paused_exec = await runner.run(
                source=src,
                target=tgt,
                mapping=mapping,
                run_id=run_id,
                auto_approve=False,
            )
            assert paused_exec.state == RunState.AWAITING_EXECUTION_APPROVAL
            runner.approve_gate(run_id=run_id, gate=GateName.EXECUTION_APPROVAL, approver="op")

            done = await runner.run(
                source=src,
                target=tgt,
                mapping=mapping,
                run_id=run_id,
                auto_approve=False,
            )
            assert done.state == RunState.COMPLETED
            assert done.reconciliation is not None
            assert done.reconciliation.passed is True
            by_ent = {e.source_entity: e for e in done.reconciliation.entities}
            assert by_ent["EmptyCampaign"].expected_target_rows == 0
            assert by_ent["EmptyCampaign"].actual_target_rows == 0
            assert by_ent["EmptyCampaign"].passed is True
            assert by_ent["ActiveAccount"].actual_target_rows == 1
        finally:
            runner.close()
            tgt.close()
            state.close()


@pytest.mark.asyncio
async def test_m71_file_export_mirrors_250_lazy_entities_instantly_without_upfront_ddl(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GTADX_TEMP_DIR", str(tmp_path / "exp_stage"))
    entities = {
        f"LazyObject_{i:03d}": EntitySchema(
            name=f"LazyObject_{i:03d}",
            primary_key="Id",
            is_described=False,
            fields=[
                FieldSchema(name="Id", field_type=FieldType.STRING, is_primary_key=True),
                FieldSchema(name="Name", field_type=FieldType.STRING),
            ],
        )
        for i in range(250)
    }
    catalog = SchemaCatalog(system_name="lazy_src", protocol="openapi3", entities=entities)

    exp = FileExportConnector(system_name="lazy_tgt", export_format="xlsx")
    try:
        t0 = time.perf_counter()
        configured = exp.configure_schema(catalog)
        elapsed = time.perf_counter() - t0
        assert elapsed < 1.0
        assert len(configured.entities) == 250
        assert not exp._db_path.exists()
        assert len(exp._created_tables) == 0

        # Empty counts & compensate work safely before any table is materialized
        assert exp.row_count("LazyObject_001") == 0
        await exp.compensate("LazyObject_001", action="delete", target_id="missing")

        # Only writing LazyObject_007 materializes its DuckDB table on disk
        batch = pa.Table.from_pylist([{"__source_id": "s1", "Id": "1", "Name": "Seven"}])
        res = await exp.write_batch("LazyObject_007", batch, mode="insert", id_field="Id")
        assert len(res) == 1
        assert res[0].status == "SUCCEEDED"
        assert exp._db_path.exists()
        assert len(exp._created_tables) == 1
        assert exp.row_count("LazyObject_007") == 1
        assert exp.row_count("LazyObject_008") == 0

        read_back = [b async for b in exp.read_batches("LazyObject_007")]
        assert len(read_back) == 1
        assert read_back[0].num_rows == 1
    finally:
        exp.close()


@pytest.mark.asyncio
async def test_m71_ephemeral_progress_and_gate2_to_gate3_skip_stage2_profiling(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GTADX_TEMP_DIR", str(tmp_path / "bg_stage"))
    src = _EmptyAndZeroColSourceConnector()
    src_cat = await src.discover_schema()
    tgt = FileExportConnector(system_name="t_exp", export_format="xlsx", catalog=src_cat)

    mgr = ControlPlaneManager(state_db_path=tmp_path / "mgr.sqlite")
    try:
        mgr.register_injected_connector(
            "src_ephem",
            src,  # type: ignore[arg-type]
            summary=ConnectionSummary(
                conn_id="src_ephem", protocol="openapi3", endpoint_url="https://example.com"
            ),
        )
        mgr.register_injected_connector(
            "tgt_ephem",
            tgt,  # type: ignore[arg-type]
            summary=ConnectionSummary(
                conn_id="tgt_ephem", protocol="file_export", endpoint_url="export://t.xlsx"
            ),
        )

        with TestClient(create_control_plane_app(mgr)) as client:
            mapping = {
                "entities": [
                    {
                        "source_entity": t,
                        "target_entity": t,
                        "field_mappings": [
                            {"source_field": "Id", "target_field": "Id"},
                            {"source_field": "Name", "target_field": "Name"},
                        ],
                    }
                    for t in ("EmptyCampaign", "ActiveAccount")
                ]
            }
            create_r = client.post(
                "/runs",
                json={
                    "run_id": "run-m71-ephem",
                    "source_conn_id": "src_ephem",
                    "target_conn_id": "tgt_ephem",
                    "mapping": mapping,
                },
            )
            assert create_r.status_code == 200
            g1 = client.get("/runs/run-m71-ephem/gates/schema_approval").json()
            assert (
                client.post(
                    "/runs/run-m71-ephem/approve",
                    json={
                        "gate": "schema_approval",
                        "approver": "op",
                        "expected_artifact_hash": g1["artifact_hash"],
                    },
                ).status_code
                == 200
            )

            # Subscribe directly to EventBus to prove PROGRESS_UPDATED streams live
            bus_events: list[str] = []

            async def _collect_bus() -> None:
                async with mgr.event_bus.subscribe("run-m71-ephem") as q:
                    while True:
                        ev = await q.get()
                        bus_events.append(ev.event_type)
                        if ev.event_type == RunEventType.GATE_PAUSED:
                            break

            sub_task = asyncio.create_task(_collect_bus())
            await asyncio.sleep(0.02)

            r_g2 = client.post("/runs/run-m71-ephem/resume", json={"background": True})
            assert r_g2.status_code == 202
            for _ in range(40):
                s = client.get("/runs/run-m71-ephem").json()
                if s["state"] == "AWAITING_HYGIENE_APPROVAL":
                    break
                await asyncio.sleep(0.05)
            await asyncio.wait_for(sub_task, timeout=2.0)

            assert "PROGRESS_UPDATED" in bus_events
            summary_g2 = client.get("/runs/run-m71-ephem").json()
            assert summary_g2["state"] == "AWAITING_HYGIENE_APPROVAL"
            assert summary_g2["live_progress"]["phase"] == "profiling"
            assert summary_g2["live_progress"]["total_tables"] == 2
            # Persistent StateStore events must NOT include ephemeral PROGRESS_UPDATED ticks
            stored_events = mgr.state.list_events("run-m71-ephem")
            assert not any(ev.event_type == RunEventType.PROGRESS_UPDATED for ev in stored_events)
            assert src.read_calls == {"EmptyCampaign": 1, "ActiveAccount": 1}

            # Approve Gate 2 -> resume to Gate 3: Stage 2 profiling must be SKIPPED cleanly
            g2 = client.get("/runs/run-m71-ephem/gates/hygiene_approval").json()
            assert (
                client.post(
                    "/runs/run-m71-ephem/approve",
                    json={
                        "gate": "hygiene_approval",
                        "approver": "op",
                        "expected_artifact_hash": g2["artifact_hash"],
                    },
                ).status_code
                == 200
            )
            bus_gate2_to_3: list[RunEventType] = []

            async def _collect_gate2_3() -> None:
                async with mgr.event_bus.subscribe("run-m71-ephem") as q:
                    while True:
                        ev = await q.get()
                        bus_gate2_to_3.append(ev.event_type)
                        if ev.event_type == RunEventType.GATE_PAUSED:
                            break

            sub2 = asyncio.create_task(_collect_gate2_3())
            await asyncio.sleep(0.02)
            r_g3 = client.post("/runs/run-m71-ephem/resume", json={"background": False})
            assert r_g3.status_code == 200
            assert r_g3.json()["state"] == "AWAITING_EXECUTION_APPROVAL"
            await asyncio.wait_for(sub2, timeout=2.0)

            assert RunEventType.PROGRESS_UPDATED not in bus_gate2_to_3
            assert src.read_calls == {"EmptyCampaign": 1, "ActiveAccount": 1}
    finally:
        tgt.close()
        mgr.close()
