"""Destination addressing evidence shared by write publication and Undo."""

from __future__ import annotations

import hashlib
import json
from contextlib import contextmanager
from contextvars import ContextVar
from typing import Any

from pydantic import BaseModel, ConfigDict

from gtadx.schema.ir import EntitySchema, FieldType, SchemaCatalog, identity_converter


def fingerprint(*parts: Any) -> str:
    """Keep connection details and operation templates out of the ledger."""
    data = json.dumps(parts, sort_keys=True, separators=(",", ":"), default=str)
    return hashlib.sha256(data.encode()).hexdigest()


class DestinationIdentity(BaseModel):
    """Immutable schema projection. Only adapters can attest to a resource address."""

    model_config = ConfigDict(frozen=True, extra="forbid")
    protocol: str
    entity: str
    keys: tuple[tuple[str, FieldType, int | None], ...]
    resource: str

    @classmethod
    def from_schema(
        cls, protocol: str, schema: EntitySchema, resource: str,
    ) -> DestinationIdentity | None:
        names = schema.effective_key_fields()
        fields = {f.name: f for f in schema.fields}
        if (
            not resource or not names or names[0] != schema.primary_key
            or len(set(names)) != len(names) or len(fields) != len(schema.fields)
            or any(f.is_primary_key and f.name not in names for f in schema.fields)
            or any(not k or k not in fields or identity_converter(fields[k], fields[k]) is None
                   for k in names)
        ):
            return None
        return cls(
            protocol=protocol, entity=schema.name, resource=resource,
            keys=tuple((k, fields[k].field_type, fields[k].max_length) for k in names),
        )

    def digest(self) -> str:
        return fingerprint(self.model_dump(mode="json"))


def destination_identities(
    target: Any, catalog: SchemaCatalog, entities: set[str],
) -> dict[str, DestinationIdentity]:
    """Compile once per entity. An unproven address cannot authorize automatic Undo."""
    address = getattr(target, "destination_address", None)
    project = getattr(target, "compensation_schema", None)
    result = {}
    if callable(address):
        for name in entities:
            schema = catalog.entities.get(name)
            if schema is None or schema.name != name:
                continue
            selector = project(schema) if callable(project) else schema
            identity = DestinationIdentity.from_schema(
                catalog.protocol, selector, address(schema),
            )
            if identity is not None:
                result[name] = identity
    return result


async def live_destinations(target: Any, entities: set[str]) -> dict[str, DestinationIdentity]:
    refresh = getattr(target, "refresh_destination_catalog", None)
    catalog = await refresh(entities) if callable(refresh) else await target.discover_schema()
    return destination_identities(target, catalog, entities)


# Task-local, including concurrent singles and nested connector proxies. Never
# store the current run's authority on a shared connector.
active_destination: ContextVar[DestinationIdentity | None] = ContextVar(
    "active_destination", default=None,
)


@contextmanager
def compensation_scope(identity: DestinationIdentity):
    token = active_destination.set(identity)
    try:
        yield
    finally:
        active_destination.reset(token)
