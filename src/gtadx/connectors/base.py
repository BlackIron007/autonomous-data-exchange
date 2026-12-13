"""Narrow ProtocolConnector contract shared across all source/target protocol drivers."""

from __future__ import annotations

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
