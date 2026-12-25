"""Unit tests for BulkDispatcher: Retry-After, bisection Idempotency-Key, and Recycle Bin."""

from __future__ import annotations

import random
from email.utils import formatdate
from typing import Any, Literal

import pyarrow as pa
import pytest

from gtadx.connectors.base import (
    BatchAtomicFailureError,
    BatchRetryableError,
    WriteEvidence,
    WriteOperationResult,
)
from gtadx.engine.bulk_resilience import (
    BulkDispatcher,
    BulkRetryPolicy,
    parse_retry_after,
)
from gtadx.schema.ir import SchemaCatalog, SideEffectDescriptor


class MockBulkTarget:
    """Simulates transient 429, strict Idempotency-Key collision checks, RB & External-ID."""

    def __init__(self) -> None:
        self.calls: list[tuple[str, list[str], str | None]] = []
        self.seen_key_payloads: dict[str, str] = {}
        self.fail_first_429 = True
        self.soft_deleted = {"EXT-DEL": "del-999"}
        self.active_external_ids = {"EXT-EXIST": "tgt-200"}

    async def discover_schema(self) -> SchemaCatalog:
        return SchemaCatalog(system_name="mock_bulk", protocol="mock", entities={})

    async def inspect_side_effects(self) -> list[SideEffectDescriptor]:
        return []

    async def read_batches(self, entity: str, *, batch_size: int = 1000):
        if False:
            yield pa.table({})

    async def probe_soft_deleted(
        self, entity: str, key_field: str, key_values: list[str]
    ) -> dict[str, str]:
        return {k: v for k, v in self.soft_deleted.items() if k in key_values}

    async def lookup_external_ids(
        self, entity: str, key_field: str, key_values: list[str]
    ) -> dict[str, str]:
        return {k: v for k, v in self.active_external_ids.items() if k in key_values}

    async def upsert_batch(
        self,
        entity: str,
        batch: pa.Table,
        *,
        external_id_field: str,
        id_field: str = "id",
        source_id_field: str = "__source_id",
        idempotency_key: str | None = None,
    ) -> list[WriteOperationResult]:
        sids = [str(r[source_id_field]) for r in batch.to_pylist()]
        self.calls.append(("upsert", sids, idempotency_key))
        return [
            WriteOperationResult(
                source_id=str(r[source_id_field]),
                target_id=str(r.get(id_field, "upserted")),
                effect="UPDATED",
                status="SUCCEEDED",
            )
            for r in batch.to_pylist()
        ]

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
        rows = batch.to_pylist()
        sids = [str(r[source_id_field]) for r in rows]
        sig = f"{mode}:{','.join(sids)}"
        if idempotency_key:
            prev = self.seen_key_payloads.get(idempotency_key)
            if prev is not None and prev != sig:
                raise AssertionError(
                    f"HTTP 422 Idempotency-Key payload mismatch! {prev!r} vs {sig!r}"
                )
            self.seen_key_payloads[idempotency_key] = sig
        self.calls.append((mode, sids, idempotency_key))

        if self.fail_first_429:
            self.fail_first_429 = False
            raise BatchRetryableError(
                "Rate limited", status_code=429, retry_after="2", evidence=WriteEvidence.NOT_APPLIED
            )

        if any(r.get("name") == "POISON" for r in rows):
            raise BatchAtomicFailureError(
                "Atomic validation failure on POISON", evidence=WriteEvidence.NOT_APPLIED
            )

        return [
            WriteOperationResult(
                source_id=str(r[source_id_field]),
                target_id=f"tgt-{r[source_id_field]}",
                effect="CREATED",
                status="SUCCEEDED",
            )
            for r in rows
        ]

    async def compensate(
        self,
        entity: str,
        *,
        action: Literal["delete", "patch_null"],
        target_id: str,
        patch_fields: dict[str, Any] | None = None,
    ) -> None:
        return None


def test_parse_retry_after_seconds_and_http_date() -> None:
    assert parse_retry_after("5") == 5.0
    future_http_date = formatdate(1_800_000_010.0, usegmt=True)
    assert parse_retry_after(future_http_date, now_epoch=1_800_000_000.0) == pytest.approx(
        10.0, abs=1.0
    )


@pytest.mark.asyncio
async def test_bulk_dispatcher_retry_bisection_external_id_and_recycle_bin() -> None:
    target = MockBulkTarget()

    async def noop_sleep(_: float) -> None:
        return None

    dispatcher = BulkDispatcher(
        policy=BulkRetryPolicy(base_delay_seconds=0.1, max_delay_seconds=10.0),
        sleep_fn=noop_sleep,
        rng=random.Random(42),
    )

    batch = pa.table(
        {
            "__source_id": ["s1", "s2", "s3", "s4", "s5"],
            "ext_id": ["EXT-1", "EXT-2", "EXT-3", "EXT-DEL", "EXT-EXIST"],
            "name": ["Valid1", "POISON", "Valid3", "DeletedCollision", "ExistingUpsert"],
        }
    )

    results = await dispatcher.dispatch_batch(
        run_id="run-bulk-1",
        connector=target,
        entity="accounts",
        batch=batch,
        mode="insert",
        external_id_field="ext_id",
    )

    by_sid = {r.source_id: r for r in results}
    # s4 blocked locally by Recycle Bin guard before hitting write_batch
    assert by_sid["s4"].status == "REJECTED"
    assert "Recycle Bin collision" in (by_sid["s4"].error or "")
    # s5 routed via External-ID upsert
    assert by_sid["s5"].status == "SUCCEEDED"
    assert by_sid["s5"].target_id == "tgt-200"
    # s1 & s3 succeeded after Retry-After=2 pause + bisection isolated POISON s2!
    assert by_sid["s1"].status == "SUCCEEDED"
    assert by_sid["s3"].status == "SUCCEEDED"
    assert by_sid["s2"].status == "REJECTED"
    assert dispatcher.observed_delays == [2.0]
    # Identical retry of (s1,s2,s3) reused key; bisected slices minted fresh keys
    insert_calls = [c for c in target.calls if c[0] == "insert"]
    assert insert_calls[0][2] == insert_calls[1][2]  # retry reused identical key
    assert len({c[2] for c in insert_calls}) >= 4  # bisected slices got distinct keys
    assert by_sid["s1"].effect == by_sid["s3"].effect == "CREATED"
    assert by_sid["s5"].effect == "UPDATED"
