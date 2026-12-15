"""Narrow ProtocolConnector contract shared across all source/target protocol drivers."""

from __future__ import annotations

import inspect
from collections.abc import AsyncIterator
from typing import Any, Literal, Protocol, runtime_checkable

import pyarrow as pa
from pydantic import BaseModel, Field

from gtadx.schema.ir import EntitySchema, SchemaCatalog, SideEffectDescriptor


class WriteOperationResult(BaseModel):
    """Per-record result returned by a connector write_batch call."""

    source_id: str
    target_id: str | None = None
    status: Literal["SUCCEEDED", "REJECTED"]
    error: str | None = None
    retryable: bool = False
    status_code: int | None = None
    retry_after: str | None = None
    created_payload: dict[str, Any] = Field(default_factory=dict)


class BatchRetryableError(RuntimeError):
    """Raised when an entire batch encounters a transient 429/5xx error."""

    def __init__(
        self,
        message: str,
        *,
        status_code: int = 429,
        retry_after: str | None = None,
    ) -> None:
        self.status_code = status_code
        self.retry_after = retry_after
        super().__init__(message)


class BulkJobFailedError(RuntimeError):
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
    """Raised when an atomic batch/changeset fails and should be bisected to isolate rows."""

    def __init__(self, message: str, *, status_code: int = 422) -> None:
        self.status_code = status_code
        super().__init__(message)


class CredentialExpiredError(RuntimeError):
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
        """Insert or patch a batch of records, returning per-record results and minted IDs."""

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

