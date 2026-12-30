"""Enterprise bulk resilience: Retry-After backoff, bisection Idempotency-Key, and Recycle Bin."""

from __future__ import annotations

import asyncio
import hashlib
import inspect
import json
import random
import time
from collections.abc import Awaitable, Callable
from email.utils import parsedate_to_datetime
from typing import Any, Literal

import pyarrow as pa
from pydantic import BaseModel, Field

from gtadx.connectors.base import (
    DEFAULT_WRITE_CAPABILITIES,
    BatchAtomicFailureError,
    BatchRetryableError,
    ProtocolConnector,
    WriteEvidence,
    WriteOperationResult,
    WriteRetry,
    ambiguous_write_status,
    check_write_results,
    uncertain_write,
)

SleepFn = Callable[[float], Awaitable[None]]


class BulkRetryPolicy(BaseModel):
    """Configures transient backoff, batch bisection, and soft-delete guards."""

    max_retries: int = 4
    base_delay_seconds: float = 0.25
    max_delay_seconds: float = 30.0
    bisect_on_atomic_failure: bool = True
    block_on_soft_delete_collision: bool = True


class SoftDeleteCollision(BaseModel):
    """Detected soft-deleted / Recycle Bin target record colliding on a unique/external key."""

    source_id: str
    key_field: str
    key_value: str
    target_deleted_id: str
    reason: str


class RecycleBinProbeResult(BaseModel):
    """Result of probing target soft-deleted and active external-ID records."""

    collisions: list[SoftDeleteCollision] = Field(default_factory=list)
    active_external_ids: dict[str, str] = Field(default_factory=dict)


def parse_retry_after(header_value: str | None, *, now_epoch: float | None = None) -> float | None:
    """Parse RFC 7231 Retry-After header (integer/float seconds or HTTP-date) into delay."""
    if not header_value:
        return None
    stripped = header_value.strip()
    try:
        return max(0.0, float(stripped))
    except ValueError:
        pass
    try:
        dt = parsedate_to_datetime(stripped)
        current = now_epoch if now_epoch is not None else time.time()
        return max(0.0, dt.timestamp() - current)
    except (TypeError, ValueError):
        return None


def compute_full_jitter_delay(
    attempt: int,
    *,
    base_delay: float,
    max_delay: float,
    retry_after_header: str | None = None,
    now_epoch: float | None = None,
    rng: random.Random | None = None,
) -> float:
    """Compute full-jitter exponential backoff honoring Retry-After if larger."""
    rand = rng or random
    cap = min(max_delay, base_delay * (2**attempt))
    jittered = rand.uniform(0.0, cap)
    retry_after = parse_retry_after(retry_after_header, now_epoch=now_epoch)
    if retry_after is not None:
        return min(max_delay, max(jittered, retry_after))
    return jittered


def mint_idempotency_key(
    *,
    run_id: str,
    entity: str,
    mode: str,
    batch: pa.Table,
) -> str:
    """Mint a deterministic slice-bound Idempotency-Key.

    Identical retries of the exact same batch slice reuse the same key, whereas bisected
    sub-batches produce distinct payload hashes and therefore fresh keys (preventing HTTP 422).
    """
    rows = batch.to_pylist()
    canonical = json.dumps(
        {
            "run_id": run_id,
            "entity": entity,
            "mode": mode,
            "rows": rows,
        },
        sort_keys=True,
        separators=(",", ":"),
        default=str,
    )
    digest = hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:32]
    return f"gtadx-{digest}"


class BulkDispatcher:
    """Executes resilient batch writes with backoff, bisection, External-ID upsert, and RB guard."""

    def __init__(
        self,
        *,
        policy: BulkRetryPolicy | None = None,
        sleep_fn: SleepFn = asyncio.sleep,
        rng: random.Random | None = None,
    ) -> None:
        self.policy = policy or BulkRetryPolicy()
        self._sleep = sleep_fn
        self._rng = rng or random.Random()
        self.minted_keys: list[str] = []
        self.observed_delays: list[float] = []

    async def probe_target_collisions(
        self,
        *,
        connector: ProtocolConnector,
        entity: str,
        batch: pa.Table,
        external_id_field: str | None,
        source_id_field: str = "__source_id",
    ) -> RecycleBinProbeResult:
        """Check target Recycle Bin / soft-deleted records and active External-ID matches."""
        if not external_id_field or external_id_field not in batch.column_names:
            return RecycleBinProbeResult()
        rows = batch.to_pylist()
        key_values = [
            str(r[external_id_field])
            for r in rows
            if r.get(external_id_field) not in (None, "")
        ]
        if not key_values:
            return RecycleBinProbeResult()

        collisions: list[SoftDeleteCollision] = []
        active_ids: dict[str, str] = {}

        probe_fn = getattr(connector, "probe_soft_deleted", None)
        if callable(probe_fn):
            deleted_map: dict[str, str] = await probe_fn(entity, external_id_field, key_values)
            for row in rows:
                val = row.get(external_id_field)
                if val is None:
                    continue
                sval = str(val)
                if sval in deleted_map:
                    collisions.append(
                        SoftDeleteCollision(
                            source_id=str(row.get(source_id_field, "")),
                            key_field=external_id_field,
                            key_value=sval,
                            target_deleted_id=str(deleted_map[sval]),
                            reason=(
                                f"Soft-deleted/Recycle Bin collision on {external_id_field}={sval} "
                                f"(target_deleted_id={deleted_map[sval]})"
                            ),
                        )
                    )

        lookup_fn = getattr(connector, "lookup_external_ids", None)
        if callable(lookup_fn):
            active_ids = await lookup_fn(entity, external_id_field, key_values)

        return RecycleBinProbeResult(collisions=collisions, active_external_ids=active_ids)

    async def dispatch_batch(
        self,
        *,
        run_id: str,
        connector: ProtocolConnector,
        entity: str,
        batch: pa.Table,
        mode: Literal["insert", "patch", "upsert"] = "insert",
        id_field: str = "id",
        source_id_field: str = "__source_id",
        external_id_field: str | None = None,
        source_entity: str | None = None,
    ) -> list[WriteOperationResult]:
        """Write batch with Recycle Bin guard, External-ID routing, Retry-After, and bisection."""
        if batch.num_rows == 0:
            return []

        results: list[WriteOperationResult] = []
        filtered_batch = batch
        # The physical ID and the entire serialized row may match another source.
        if source_entity is not None:
            run_id = json.dumps([run_id, source_entity], separators=(",", ":"))

        if mode in {"insert", "upsert"} and external_id_field:
            probe = await self.probe_target_collisions(
                connector=connector,
                entity=entity,
                batch=batch,
                external_id_field=external_id_field,
                source_id_field=source_id_field,
            )
            collided_sids = {c.source_id for c in probe.collisions}
            if collided_sids and self.policy.block_on_soft_delete_collision:
                collision_by_sid = {c.source_id: c for c in probe.collisions}
                keep_indices: list[int] = []
                for idx, row in enumerate(batch.to_pylist()):
                    sid = str(row.get(source_id_field, ""))
                    if sid in collided_sids:
                        results.append(
                            WriteOperationResult(
                                source_id=sid,
                                status="REJECTED",
                                evidence=WriteEvidence.NOT_APPLIED,
                                status_code=409,
                                error=collision_by_sid[sid].reason,
                            )
                        )
                    else:
                        keep_indices.append(idx)
                if not keep_indices:
                    return check_write_results(batch, results, source_id_field)
                filtered_batch = batch.take(keep_indices)

            # Route active External-ID matches through upsert/patch if supported.
            if probe.active_external_ids and external_id_field in filtered_batch.column_names:
                upsert_rows: list[dict[str, Any]] = []
                insert_rows: list[dict[str, Any]] = []
                for row in filtered_batch.to_pylist():
                    ext_val = row.get(external_id_field)
                    if ext_val is not None and str(ext_val) in probe.active_external_ids:
                        patched = dict(row)
                        patched[id_field] = probe.active_external_ids[str(ext_val)]
                        upsert_rows.append(patched)
                    else:
                        insert_rows.append(row)

                if upsert_rows:
                    upsert_fn = getattr(connector, "upsert_batch", None)
                    if callable(upsert_fn):
                        u_tbl = pa.Table.from_pylist(upsert_rows)
                        results.extend(
                            await self._execute_with_retry_and_bisect(
                                run_id=run_id,
                                connector=connector,
                                entity=entity,
                                batch=u_tbl,
                                mode="upsert",
                                id_field=id_field,
                                source_id_field=source_id_field,
                                external_id_field=external_id_field,
                            )
                        )
                    else:
                        u_tbl = pa.Table.from_pylist(upsert_rows)
                        results.extend(
                            await self._execute_with_retry_and_bisect(
                                run_id=run_id,
                                connector=connector,
                                entity=entity,
                                batch=u_tbl,
                                mode="patch",
                                id_field=id_field,
                                source_id_field=source_id_field,
                            )
                        )
                if not insert_rows:
                    return check_write_results(batch, results, source_id_field)
                filtered_batch = pa.Table.from_pylist(insert_rows)

        results.extend(
            await self._execute_with_retry_and_bisect(
                run_id=run_id,
                connector=connector,
                entity=entity,
                batch=filtered_batch,
                mode=mode,
                id_field=id_field,
                source_id_field=source_id_field,
                external_id_field=external_id_field,
            )
        )
        return check_write_results(batch, results, source_id_field)

    async def _call_connector_write(
        self,
        *,
        connector: ProtocolConnector,
        entity: str,
        batch: pa.Table,
        mode: Literal["insert", "patch", "upsert"],
        id_field: str,
        source_id_field: str,
        idempotency_key: str,
        external_id_field: str | None = None,
        resume_offset: int = 0,
    ) -> list[WriteOperationResult]:
        resume: dict[str, Any] = {"resume_offset": resume_offset} if resume_offset else {}
        if mode == "upsert":
            upsert_fn = getattr(connector, "upsert_batch", None)
            if callable(upsert_fn):
                return await upsert_fn(
                    entity,
                    batch,
                    external_id_field=external_id_field or id_field,
                    id_field=id_field,
                    source_id_field=source_id_field,
                    idempotency_key=idempotency_key,
                    **resume,
                )
            mode = "patch"

        # Pass idempotency_key when connector accepts it; keep M1 connectors compatible.
        write_fn = connector.write_batch
        # Check compatibility before I/O. A TypeError inside a connector may follow a commit.
        try:
            parameters = inspect.signature(write_fn).parameters
        except (TypeError, ValueError):
            parameters = {}
        if "idempotency_key" in parameters or any(
            p.kind == inspect.Parameter.VAR_KEYWORD for p in parameters.values()
        ):
            resume["idempotency_key"] = idempotency_key
        return await write_fn(
            entity,
            batch,
            mode=mode,
            id_field=id_field,
            source_id_field=source_id_field,
            **resume,
        )

    async def _execute_with_retry_and_bisect(
        self,
        *,
        run_id: str,
        connector: ProtocolConnector,
        entity: str,
        batch: pa.Table,
        mode: Literal["insert", "patch", "upsert"],
        id_field: str,
        source_id_field: str,
        external_id_field: str | None = None,
    ) -> list[WriteOperationResult]:
        idem_key = mint_idempotency_key(run_id=run_id, entity=entity, mode=mode, batch=batch)
        self.minted_keys.append(idem_key)
        completed: list[WriteOperationResult] = []
        resume_offset = 0

        for attempt in range(self.policy.max_retries + 1):
            try:
                res = await self._call_connector_write(
                    connector=connector,
                    entity=entity,
                    batch=batch,
                    mode=mode,
                    id_field=id_field,
                    source_id_field=source_id_field,
                    idempotency_key=idem_key,
                    external_id_field=external_id_field,
                    resume_offset=resume_offset,
                )
                res = check_write_results(batch, res, source_id_field)
                # Handle per-item retryable responses if an entire slice came back retryable.
                if res and all(
                    r.retryable and r.status == "REJECTED" and r.consistent_receipt() for r in res
                ):
                    retry_hdr = next((r.retry_after for r in res if r.retry_after), None)
                    raise BatchRetryableError(
                        res[0].error or "Transient batch failure",
                        status_code=res[0].status_code or 429,
                        retry_after=retry_hdr,
                        evidence=WriteEvidence.NOT_APPLIED,
                    )
                return completed + res if completed else res
            except BatchRetryableError as exc:
                prefix = exc.verified_prefix(batch, source_id_field)
                if prefix and not completed:
                    # A repeated source straddling a slice boundary is ambiguous even
                    # when the prefix alone appears to have perfect coverage.
                    ids = batch.column(source_id_field).to_pylist()
                    if len(set(map(str, ids))) != len(ids):
                        prefix = None
                if prefix is None:
                    if source_id_field not in batch.column_names:
                        return completed + [uncertain_write("") for _ in range(batch.num_rows)]
                    return completed + check_write_results(batch, [], source_id_field)
                if prefix:
                    completed.extend(prefix)
                    batch = batch.slice(len(prefix))
                    resume_offset += exc.completed_requests
                    if not batch.num_rows:
                        return completed
                # A gateway error or timeout does not establish rejection of the suffix.
                if (
                    DEFAULT_WRITE_CAPABILITIES.decide(exc.evidence) is not WriteRetry.RETRY
                    or ambiguous_write_status(exc.status_code)
                    or (mode == "patch" and exc.status_code is not None
                        and not 400 <= exc.status_code < 500)
                ):
                    return completed + check_write_results(batch, [], source_id_field)
                if attempt >= self.policy.max_retries:
                    return completed + [
                        WriteOperationResult(
                            source_id=str(row.get(source_id_field, "")),
                            status="REJECTED",
                            status_code=exc.status_code,
                            evidence=exc.evidence,
                            error=f"Max retries exhausted: {exc}",
                        )
                        for row in batch.to_pylist()
                    ]
                delay = compute_full_jitter_delay(
                    attempt,
                    base_delay=self.policy.base_delay_seconds,
                    max_delay=self.policy.max_delay_seconds,
                    retry_after_header=exc.retry_after,
                    rng=self._rng,
                )
                self.observed_delays.append(delay)
                await self._sleep(delay)
            except BatchAtomicFailureError as exc:
                if (
                    DEFAULT_WRITE_CAPABILITIES.decide(exc.evidence) is not WriteRetry.RETRY
                    or ambiguous_write_status(exc.status_code)
                    or (mode == "patch" and exc.status_code is not None
                        and not 400 <= exc.status_code < 500)
                ):
                    return completed + check_write_results(batch, [], source_id_field)
                if self.policy.bisect_on_atomic_failure and batch.num_rows > 1:
                    mid = batch.num_rows // 2
                    left = await self._execute_with_retry_and_bisect(
                        run_id=run_id,
                        connector=connector,
                        entity=entity,
                        batch=batch.slice(0, mid),
                        mode=mode,
                        id_field=id_field,
                        source_id_field=source_id_field,
                        external_id_field=external_id_field,
                    )
                    right = await self._execute_with_retry_and_bisect(
                        run_id=run_id,
                        connector=connector,
                        entity=entity,
                        batch=batch.slice(mid, batch.num_rows - mid),
                        mode=mode,
                        id_field=id_field,
                        source_id_field=source_id_field,
                        external_id_field=external_id_field,
                    )
                    return completed + left + right
                return completed + [
                    WriteOperationResult(
                        source_id=str(row.get(source_id_field, "")),
                        status="REJECTED",
                        status_code=exc.status_code,
                        evidence=exc.evidence,
                        error=str(exc),
                    )
                    for row in batch.to_pylist()
                ]
        return []
