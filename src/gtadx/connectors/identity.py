"""Destination addressing evidence shared by write publication and Undo."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Callable, Iterable, Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from functools import cached_property
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict

from gtadx.schema.ir import EntitySchema, FieldSchema, FieldType, SchemaCatalog, identity_converter


def fingerprint(*parts: Any) -> str:
    """Keep connection details and operation templates out of the ledger."""
    data = json.dumps(parts, sort_keys=True, separators=(",", ":"), default=str)
    return hashlib.sha256(data.encode()).hexdigest()


class DuplicateObservationError(ValueError):
    def __init__(self, distinct: int):
        super().__init__("Repeated destination identity")
        self.distinct = distinct


_probe_repeats: ContextVar[set[str] | None] = ContextVar("probe_repeats", default=None)


@contextmanager
def track_probe_repeats() -> Iterator[set[str]]:
    """Keep disputes local to one probe, even if it stops before count()."""
    keys: set[str] = set()
    token = _probe_repeats.set(keys)
    try:
        yield keys
    finally:
        _probe_repeats.reset(token)


class DestinationCoverage:
    """One slot per expected key, independent of the volume and order of observations."""

    def __init__(self, keys: Iterable[str]):
        self._seen = dict.fromkeys(keys, 0)
        self.distinct = 0
        self.duplicate = False

    def observe(self, key: str | None) -> bool:
        if key is None:
            return False
        seen = self._seen.get(key)
        if seen is None:
            return False
        if seen:
            self._seen[key] = 2
            self.duplicate = True
            if seen == 1 and (repeats := _probe_repeats.get()) is not None:
                repeats.add(key)
            return False
        self._seen[key] = 1
        self.distinct += 1
        return True

    def repeated_in(self, keys: Iterable[str]) -> bool:
        """A repeated key in a shared stream disputes only its own scopes."""
        return any(self._seen.get(key) == 2 for key in keys)

    def observed_once(self, key: str) -> bool:
        """Consult after the last page, when a later copy can no longer invalidate a key."""
        return self._seen.get(key) == 1

    def count(self) -> int:
        if self.duplicate:
            raise DuplicateObservationError(self.distinct)
        return self.distinct


class DestinationIdentity(BaseModel):
    """Immutable schema projection. Only adapters can attest to a resource address."""

    model_config = ConfigDict(frozen=True, extra="forbid")
    protocol: str
    entity: str
    keys: tuple[tuple[str, FieldType, int | None], ...]
    resource: str
    strict_receipts: Literal[True] | None = None

    @property
    def ambiguous_receipts(self) -> bool:
        # Older YAML fingerprints did not distinguish async CSV from other routes.
        return self.protocol == "yaml_spec" and self.strict_receipts is None

    def legacy_coverage(self, rows: int, *, numeric: bool) -> bool:
        # A SQL primary key is unique in the table as well as in the key probe.
        # HTTP probes counted distinct IDs but separate field scans did not.
        if self.ambiguous_receipts:
            return False
        return rows <= 1 or self.protocol == "sql" or (
            self.protocol in {"openapi3", "odata"} and not numeric
        )

    @classmethod
    def from_schema(
        cls, protocol: str, schema: EntitySchema, resource: str,
    ) -> DestinationIdentity | None:
        names = schema.effective_key_fields()
        fields = {f.name: f for f in schema.fields}
        if (
            not names or names[0] != schema.primary_key
            or len(set(names)) != len(names) or len(fields) != len(schema.fields)
            or any(f.is_primary_key and f.name not in names for f in schema.fields)
            or any(not k or k not in fields or identity_converter(fields[k], fields[k]) is None
                   for k in names)
        ):
            return None
        return cls(
            protocol=protocol, entity=schema.name, resource=resource,
            strict_receipts=True if protocol == "yaml_spec" else None,
            keys=tuple((k, fields[k].field_type, fields[k].max_length) for k in names),
        )

    @cached_property
    def accepts(self) -> Callable[[str], bool]:
        """Compile once per contract, including contracts restored from the ledger."""
        converters = []
        names = set()
        for name, kind, limit in self.keys:
            field = FieldSchema(name=name, field_type=kind, max_length=limit)
            convert = identity_converter(field, field)
            if not name or name in names or convert is None:
                return lambda _: False
            names.add(name)
            converters.append((name, convert))
        if len(converters) == 1:
            scalar = converters[0][1]
            return lambda value: scalar(value) is not None

        def structured(value: str) -> bool:
            # EntitySchema.encode_key uses an ordered, unescaped name=value list.
            if not converters or not isinstance(value, str):
                return False
            parts = value.split("|")
            if len(parts) != len(converters):
                return False
            for part, (name, convert) in zip(parts, converters, strict=True):
                key, sep, component = part.partition("=")
                if key != name or not sep or convert(component) is None:
                    return False
            return True

        return structured

    @cached_property
    def binding(self) -> str:
        return self.digest()

    def digest(self) -> str:
        return fingerprint(self.model_dump(mode="json", exclude_none=True))


def destination_identities(
    target: Any, catalog: SchemaCatalog, entities: set[str],
) -> dict[str, DestinationIdentity]:
    """Compile once per entity. An unproven address cannot authorize automatic Undo."""
    address = getattr(target, "destination_address", None)
    project = getattr(target, "compensation_schema", None)
    result = {}
    for name in entities:
        schema = catalog.entities.get(name)
        if schema is None or schema.name != name:
            continue
        selector = project(schema) if callable(project) else schema
        # Even without a destructive address, validate the declared publication key.
        identity = DestinationIdentity.from_schema(
            catalog.protocol, selector, address(schema) if callable(address) else "",
        )
        if identity is not None and identity.entity == name:
            result[name] = identity
    return result


def validate_local_selectors(schema: EntitySchema, ids: Iterable[str]) -> None:
    """Guard direct adapter calls too. Runner calls use the sealed contract instead."""
    if active_destination.get() is not None:
        return
    identity = DestinationIdentity.from_schema("local", schema, "")
    if identity and not all(identity.accepts(key) for key in ids):
        raise ValueError("Invalid destination selector")


async def live_catalog(target: Any, entities: set[str]) -> SchemaCatalog:
    """Refresh selector and field metadata together, including lazy descriptions."""
    refresh = getattr(target, "refresh_destination_catalog", None)
    return await refresh(entities) if callable(refresh) else await target.discover_schema()


async def live_destinations(target: Any, entities: set[str]) -> dict[str, DestinationIdentity]:
    catalog = await live_catalog(target, entities)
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
