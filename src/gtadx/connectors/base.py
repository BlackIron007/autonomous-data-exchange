"""Narrow ProtocolConnector contract shared across all source/target protocol drivers."""

from __future__ import annotations

import asyncio
import inspect
from collections import Counter
from collections.abc import AsyncIterator, Callable
from enum import StrEnum
from typing import Any, Literal, Protocol, Self, runtime_checkable

import pyarrow as pa
from pydantic import BaseModel, ConfigDict, Field, StrictBool, model_validator

from gtadx.schema.ir import (
    EntitySchema,
    ForeignKeyEdge,
    MappingSpec,
    SchemaCatalog,
    SideEffectDescriptor,
)


def graph_relationships(schema: EntitySchema, mapping: MappingSpec) -> list[ForeignKeyEdge]:
    """Constants and references outside the migration already use destination values."""
    entity = mapping.by_target(schema.name)
    constants = {
        f.target_field for f in entity.field_mappings if f.mapping_kind == "constant"
    } if entity else set()
    return [
        edge for edge in schema.foreign_keys
        if edge.source_field not in constants and mapping.by_target(edge.target_entity) is not None
    ]


class WriteEffect(StrEnum):
    """Outcome of this write. CREATED requires proof for the exact returned target ID."""

    CREATED = "CREATED"
    UPDATED = "UPDATED"
    UNKNOWN = "UNKNOWN"


def destination_id(value: Any) -> str | None:
    """Accept only an explicit nonblank scalar resource key."""
    return str(value) if type(value) in (str, int) and str(value).strip() else None


def ambiguous_write_status(code: int | None) -> bool:
    return code is not None and (code in {202, 408} or 300 <= code < 400 or code >= 500)


def http_create_effect(status: int, returned_id: Any) -> WriteEffect:
    """Require a Created acknowledgement and an explicit scalar resource key."""
    if status == 201 and destination_id(returned_id) is not None:
        return WriteEffect.CREATED
    return WriteEffect.UNKNOWN


def conflicting_echo(sent: dict[str, Any], received: dict[str, Any], field: str) -> bool:
    """An optional echo, when present, must preserve both type and value."""
    return field in sent and field in received and (
        type(received[field]) is not type(sent[field]) or received[field] != sent[field]
    )


class WriteEvidence(StrEnum):
    UNKNOWN = "UNKNOWN"
    NOT_APPLIED = "NOT_APPLIED"


class WriteRetry(StrEnum):
    STOP = "STOP"
    RETRY = "RETRY"
    REPLAY_EXACT = "REPLAY_EXACT"


class WriteCapabilities(BaseModel):
    """One operation's contract. Replay requires deduplication and the original outcome."""

    model_config = ConfigDict(frozen=True, extra="forbid")
    guaranteed_keyed_replay: StrictBool = False

    def decide(self, evidence: WriteEvidence, *, key: str | None = None) -> WriteRetry:
        if evidence is WriteEvidence.NOT_APPLIED:
            return WriteRetry.RETRY
        if self.guaranteed_keyed_replay and key and key.strip():
            return WriteRetry.REPLAY_EXACT
        return WriteRetry.STOP


DEFAULT_WRITE_CAPABILITIES = WriteCapabilities()


class WriteOperationResult(BaseModel):
    """Per-record result returned by a connector write_batch call."""

    source_id: str
    target_id: str | None = None
    status: Literal["SUCCEEDED", "REJECTED", "UNCERTAIN"]
    effect: WriteEffect = WriteEffect.UNKNOWN
    error: str | None = None
    retryable: bool = False
    evidence: WriteEvidence = WriteEvidence.UNKNOWN
    status_code: int | None = None
    retry_after: str | None = None
    created_payload: dict[str, Any] = Field(default_factory=dict)

    def consistent_receipt(self) -> bool:
        """A correlated response must still agree with its claimed outcome."""
        code = self.status_code
        if code is not None and type(code) is not int:
            return False
        if self.status == "REJECTED":
            return self.patch_refused()
        return (
            self.status == "SUCCEEDED" and isinstance(self.target_id, str)
            and not self.error and not self.retryable and self.evidence == WriteEvidence.UNKNOWN
            and isinstance(self.effect, WriteEffect)
            and (code is None or 200 <= code < 300)
        )

    def patch_refused(self) -> bool:
        """Only consistent refusal evidence can release the same update for retry."""
        return (
            self.status == "REJECTED" and self.evidence is WriteEvidence.NOT_APPLIED
            and self.effect == WriteEffect.UNKNOWN and self.target_id is None
            and not self.created_payload
            and (self.status_code is None or 400 <= self.status_code < 500)
        )

    @model_validator(mode="after")
    def classify(self) -> Self:
        """Apply the same evidence rules to individual, prefix and combined results."""
        if (
            self.status == "UNCERTAIN"
            or ambiguous_write_status(self.status_code)
            or (self.status == "REJECTED" and self.evidence is not WriteEvidence.NOT_APPLIED)
        ):
            self.status = "UNCERTAIN"
            self.target_id = None
            self.effect = WriteEffect.UNKNOWN
            self.evidence = WriteEvidence.UNKNOWN
            self.created_payload = {}
            self.retryable = False
            self.error = "Write outcome unresolved. Check destination history before replay."
        elif self.status_code == 204 and self.status == "REJECTED":
            self.status = "SUCCEEDED"
            self.target_id = None
        if self.status == "SUCCEEDED" and destination_id(self.target_id) is None:
            self.target_id = None
            self.effect = WriteEffect.UNKNOWN
            self.error = "Write fulfilled without a verified destination ID. Review before replay."
        return self


def uncertain_write(source_id: str) -> WriteOperationResult:
    """No reliable acknowledgement for this input. Do not replay or publish an ID."""
    return WriteOperationResult(source_id=source_id, status="UNCERTAIN")


def check_atomic_results(
    expected: dict[str, tuple[str, ...]], results: object,
) -> dict[str, list[WriteOperationResult]]:
    """An atomic receipt proves one outcome for the entire submitted set."""
    def unresolved() -> dict[str, list[WriteOperationResult]]:
        return {e: [uncertain_write(s) for s in ids] for e, ids in expected.items()}

    if not isinstance(results, dict) or results.keys() != expected.keys():
        return unresolved()
    checked = {}
    outcomes = set()
    for entity, ids in expected.items():
        rows = results[entity]
        if not isinstance(rows, list) or len(rows) != len(ids):
            return unresolved()
        by_id = {}
        for row in rows:
            if not isinstance(row, WriteOperationResult) or not isinstance(row.source_id, str):
                return unresolved()
            code = row.status_code
            if code is not None and type(code) is not int:
                return unresolved()
            row = row.classify()
            if not row.consistent_receipt():
                return unresolved()
            outcomes.add(row.status)
            by_id[row.source_id] = row
        if len(by_id) != len(ids) or by_id.keys() != set(ids) or len(outcomes) > 1:
            return unresolved()
        checked[entity] = [by_id[sid] for sid in ids]
    return checked


def check_write_results(
    batch: pa.Table, results: list[WriteOperationResult], source_id_field: str = "__source_id"
) -> list[WriteOperationResult]:
    """Require one result per submitted canonical source ID, independent of response order."""
    if source_id_field not in batch.column_names:
        return [r.classify() for r in results]
    ids = [str(v) for v in batch.column(source_id_field).to_pylist()]
    submitted = Counter(ids)
    returned = Counter(r.source_id for r in results)
    if any(sid not in submitted for sid in returned):
        return [uncertain_write(sid) for sid in ids]
    # Also cover plugin results copied or modified after model construction.
    by_id = {r.source_id: r.classify() for r in results}
    return [
        by_id[sid] if submitted[sid] == returned[sid] == 1 else uncertain_write(sid)
        for sid in ids
    ]


class BatchRetryableError(RuntimeError):
    """A transient failure, optionally after a fully acknowledged prefix.

    Sequential adapters reporting a prefix accept resume_offset on the remaining
    slice to keep the original per-request idempotency keys.
    """

    def __init__(
        self,
        message: str,
        *,
        status_code: int = 429,
        retry_after: str | None = None,
        completed_results: list[WriteOperationResult] | None = None,
        completed_requests: int | None = None,
        evidence: WriteEvidence = WriteEvidence.UNKNOWN,
    ) -> None:
        self.evidence = evidence
        self.completed_results = [] if completed_results is None else completed_results
        self.completed_requests = (
            len(self.completed_results) if completed_requests is None else completed_requests
        )
        self.status_code = status_code
        self.retry_after = retry_after
        super().__init__(message)

    def verified_prefix(
        self, batch: pa.Table, source_id_field: str
    ) -> list[WriteOperationResult] | None:
        """One request may cover multiple rows. Only advance past an exact prefix."""
        rows = self.completed_results
        requests = self.completed_requests
        if not isinstance(rows, list) or type(requests) is not int:
            return None
        if not rows:
            return [] if requests == 0 else None
        if not 1 <= requests <= len(rows) <= batch.num_rows:
            return None
        if source_id_field not in batch.column_names or any(
            not isinstance(r, WriteOperationResult) or not r.source_id.strip() for r in rows
        ):
            return None
        submitted = batch.slice(0, len(rows))
        if submitted.column(source_id_field).null_count:
            return None
        # Correlation is independent of outcome. An uncertain but identified row
        # must stay in the completed prefix and never be sent with the suffix.
        ids = [str(v) for v in submitted.column(source_id_field).to_pylist()]
        if len(set(ids)) != len(ids) or set(ids) != {r.source_id for r in rows}:
            return None
        return check_write_results(submitted, rows, source_id_field)


class WriteDispatchError(RuntimeError):
    """An exception alone proves nothing. Adapters can attest to exact unapplied inputs."""

    confirmed_rejected_ids: tuple[str, ...] = ()


class BulkJobFailedError(WriteDispatchError):
    """Raised when an upstream async bulk job terminates in a Failed/Aborted state."""

    def __init__(
        self,
        message: str = "",
        *,
        job_id: str,
        state: str,
        error_message: str = "",
        entity: str = "",
    ) -> None:
        self.job_id = job_id
        self.state = state
        self.error_message = error_message or message or f"Bulk job failed with state {state}"
        self.entity = entity
        summary = message or (
            f"Async bulk job {job_id!r} for {entity or 'table'} failed with state "
            f"{state!r}: {self.error_message}"
        )
        super().__init__(summary)


class BatchAtomicFailureError(RuntimeError):
    """Only a confirmed refusal of the whole group permits bisection."""

    def __init__(
        self, message: str, *, status_code: int = 422,
        evidence: WriteEvidence = WriteEvidence.UNKNOWN,
    ) -> None:
        self.evidence = evidence
        self.status_code = status_code
        super().__init__(message)


class CredentialExpiredError(WriteDispatchError):
    """Raised when HTTP 401 persists because credentials cannot refresh or refresh failed."""

    def __init__(
        self,
        message: str = (
            "Your connection credentials expired or were rejected (HTTP 401). "
            "Please sign in again or update your credentials, then resume the transfer."
        ),
        *,
        profile_name: str | None = None,
        status_code: int = 401,
        can_retry_after_reauth: bool = True,
    ) -> None:
        self.profile_name = profile_name
        self.status_code = status_code
        self.can_retry_after_reauth = can_retry_after_reauth
        super().__init__(message)


class ProtocolConnector(Protocol):
    """Unified async protocol contract for SQL, OpenAPI, OData, GraphQL, MCP, and YAML specs."""

    async def discover_schema(self) -> SchemaCatalog:
        """Introspect entities, fields, keys, foreign keys, and sequence metadata."""

    async def inspect_side_effects(self) -> list[SideEffectDescriptor]:
        """Inspect target triggers, flows, validation rules, webhooks, and permissions."""

    def read_batches(
        self,
        entity: str,
        *,
        batch_size: int = 1000,
        max_rows: int | None = None,
        columns: list[str] | None = None,
    ) -> AsyncIterator[pa.Table]:
        """Stream records from an entity as Apache Arrow Tables."""

    async def write_batch(
        self,
        entity: str,
        batch: pa.Table,
        *,
        mode: Literal["insert", "patch"],
        id_field: str = "id",
        source_id_field: str = "__source_id",
    ) -> list[WriteOperationResult]:
        """Report effects per record. Leave ambiguous writes UNKNOWN, including upserts."""

    async def compensate(
        self,
        entity: str,
        *,
        action: Literal["delete", "patch_null"],
        target_id: str,
        patch_fields: dict[str, Any] | None = None,
    ) -> None:
        """Execute a compensating action during WAL saga rollback."""


@runtime_checkable
class LazyDescribingConnector(Protocol):
    """Optional extension protocol for two-phase lazy entity metadata hydration."""

    async def describe_entities(self, entity_names: list[str]) -> list[EntitySchema]:
        """Hydrate full field and relationship schemas for selected entities on demand."""


READ_ONLY_SYSTEM_AUDIT_FIELDS: frozenset[str] = frozenset(
    {
        "createddate",
        "createdbyid",
        "lastmodifieddate",
        "lastmodifiedbyid",
        "systemmodstamp",
        "lastactivitydate",
        "lastvieweddate",
        "lastreferenceddate",
        "isdeleted",
        "masterrecordid",
        "createdat",
        "updatedat",
        "created_at",
        "updated_at",
    }
)


def filter_writable_batch_columns(
    batch: pa.Table,
    *,
    mode: Literal["insert", "patch"],
    entity_schema: EntitySchema | None = None,
    id_field: str = "id",
    external_id_field: str | None = None,
    source_id_field: str = "__source_id",
) -> pa.Table:
    """Drop non-writable / read-only system audit fields on INSERT while preserving keys & PATCH."""
    if mode != "insert" or batch.num_columns == 0:
        return batch

    preserve_lower: set[str] = {source_id_field.lower()}
    if external_id_field:
        preserve_lower.add(external_id_field.lower())

    fields_by_lower = (
        {f.name.lower(): f for f in entity_schema.fields} if entity_schema is not None else {}
    )

    keep_cols: list[str] = []
    dropped_id_col = False
    for col_name in batch.column_names:
        low = col_name.lower()
        if low in preserve_lower:
            keep_cols.append(col_name)
            continue
        fld = fields_by_lower.get(low)
        is_explicit_ext = bool(fld is not None and fld.is_external_id)
        if fld is not None and (not fld.writable or fld.read_only) and not is_explicit_ext:
            if low == id_field.lower():
                dropped_id_col = True
            continue
        if low in READ_ONLY_SYSTEM_AUDIT_FIELDS and not is_explicit_ext:
            continue
        keep_cols.append(col_name)

    if len(keep_cols) == len(batch.column_names):
        return batch

    result = batch.select(keep_cols)
    # Preserve source_id fallback when an auto-generated id column was stripped cleanly on INSERT
    if (
        dropped_id_col
        and source_id_field not in batch.column_names
        and id_field in batch.column_names
    ):
        result = result.append_column(source_id_field, batch.column(id_field))
    return result


async def call_inspect_side_effects(
    connector: Any,
    *,
    entities: list[str] | None = None,
) -> list[SideEffectDescriptor]:
    """Invoke connector.inspect_side_effects, passing entities when supported and scoping output."""
    fn = getattr(connector, "inspect_side_effects", None)
    if fn is None:
        return []
    try:
        sig = inspect.signature(fn)
        params = sig.parameters
        accepts_entities = "entities" in params or any(
            p.kind == inspect.Parameter.VAR_KEYWORD for p in params.values()
        )
    except (TypeError, ValueError):
        accepts_entities = False
    if entities is not None and accepts_entities:
        res = await fn(entities=entities)
    else:
        res = await fn()
    if entities is None:
        return list(res)
    wanted = {e.lower() for e in entities if e}
    if not wanted:
        return list(res)
    return [
        se
        for se in res
        if not se.entity or se.entity == "*" or se.entity.lower() in wanted
    ]


class CompensateBatchResult(BaseModel):
    """Per-chunk outcome of batch/concurrent compensating rollback operations."""

    succeeded_ids: list[str] = Field(default_factory=list)
    failed_errors: dict[str, str] = Field(default_factory=dict)


_IDEMPOTENT_DELETE_TOKENS: tuple[str, ...] = (
    "entity_is_deleted",
    "entity is deleted",
    "not_found",
    "resource_not_found",
    "does not exist",
    "no such record",
    "already deleted",
)


def is_idempotent_delete_error_code(code: str | None, message: str | None = None) -> bool:
    """Return True when a per-record delete/patch error means the row is already absent."""
    combined = f"{code or ''} {message or ''}".strip().lower()
    if not combined:
        return False
    return any(tok in combined for tok in _IDEMPOTENT_DELETE_TOKENS) or "404" in combined


def is_idempotent_absent_response(status_code: int | None, body_text: str | None = None) -> bool:
    """Return True when an HTTP response indicates the record is already deleted/absent."""
    if status_code in {200, 204, 404, 410}:
        return True
    if status_code in {400, 422} and body_text:
        return is_idempotent_delete_error_code(body_text)
    return False


async def call_compensate_batch(
    connector: Any,
    entity: str,
    *,
    action: Literal["delete", "patch_null"],
    target_ids: list[str],
    patch_fields_by_id: dict[str, dict[str, Any]] | None = None,
    on_chunk_done: Callable[[list[str], dict[str, str]], None] | None = None,
    concurrency: int = 8,
    chunk_size: int = 200,
) -> CompensateBatchResult:
    """Invoke connector.compensate_batch (unwrapping proxies) or bounded concurrent fallback."""
    clean_ids = list(dict.fromkeys(str(i) for i in target_ids if str(i)))
    if not clean_ids:
        return CompensateBatchResult()

    cur = connector
    seen: set[int] = set()
    batch_fn = None
    while cur is not None and id(cur) not in seen:
        seen.add(id(cur))
        fn = getattr(type(cur), "compensate_batch", None)
        if fn is not None and callable(fn):
            batch_fn = cur.compensate_batch
            break
        cur = getattr(cur, "_inner", None)

    if batch_fn is not None:
        return await batch_fn(
            entity,
            action=action,
            target_ids=clean_ids,
            patch_fields_by_id=patch_fields_by_id,
            on_chunk_done=on_chunk_done,
        )

    sem = asyncio.Semaphore(max(1, concurrency))
    all_succeeded: list[str] = []
    all_failed: dict[str, str] = {}

    async def _run_one(tid: str) -> tuple[str, str | None]:
        async with sem:
            try:
                pfields = patch_fields_by_id.get(tid) if patch_fields_by_id else None
                await connector.compensate(
                    entity,
                    action=action,
                    target_id=tid,
                    patch_fields=pfields,
                )
                return tid, None
            except Exception as exc:
                err_txt = str(exc)
                if is_idempotent_delete_error_code(err_txt):
                    return tid, None
                return tid, err_txt

    step = max(1, chunk_size)
    for start in range(0, len(clean_ids), step):
        slice_ids = clean_ids[start : start + step]
        outcomes = await asyncio.gather(*(_run_one(tid) for tid in slice_ids))
        chunk_ok: list[str] = []
        chunk_err: dict[str, str] = {}
        for tid, err in outcomes:
            if err is None:
                chunk_ok.append(tid)
                all_succeeded.append(tid)
            else:
                chunk_err[tid] = err
                all_failed[tid] = err
        if on_chunk_done is not None:
            on_chunk_done(chunk_ok, chunk_err)

    return CompensateBatchResult(succeeded_ids=all_succeeded, failed_errors=all_failed)


async def call_verify_records_exist(
    connector: Any,
    entity: str,
    target_ids: list[str],
) -> int | None:
    """Invoke connector.verify_records_exist (unwrapping proxies) if implemented."""
    cur = connector
    seen: set[int] = set()
    while cur is not None and id(cur) not in seen:
        seen.add(id(cur))
        if getattr(cur, "protocol", None) == "file_export":
            return None
        fn = getattr(type(cur), "verify_records_exist", None)
        if fn is not None and callable(fn):
            return int(await cur.verify_records_exist(entity, target_ids))
        cur = getattr(cur, "_inner", None)
    return None

