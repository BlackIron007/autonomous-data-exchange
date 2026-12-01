"""Narrow ProtocolConnector contract shared across all source/target protocol drivers."""

from __future__ import annotations

from collections.abc import AsyncIterator
from typing import Any, Literal, Protocol

import pyarrow as pa
from pydantic import BaseModel, Field

from gtadx.schema.ir import SchemaCatalog, SideEffectDescriptor


class WriteOperationResult(BaseModel):
    """Per-record result returned by a connector write_batch call."""

    source_id: str
    target_id: str | None = None
    status: Literal["SUCCEEDED", "REJECTED"]
    error: str | None = None
    created_payload: dict[str, Any] = Field(default_factory=dict)


class ProtocolConnector(Protocol):
    """Unified async protocol contract for SQL, OpenAPI, OData, GraphQL, MCP, and YAML specs."""

    async def discover_schema(self) -> SchemaCatalog:
        """Introspect entities, fields, keys, foreign keys, and sequence metadata."""

    async def inspect_side_effects(self) -> list[SideEffectDescriptor]:
        """Inspect target triggers, flows, validation rules, webhooks, and permissions."""

    def read_batches(self, entity: str, *, batch_size: int = 1000) -> AsyncIterator[pa.Table]:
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
