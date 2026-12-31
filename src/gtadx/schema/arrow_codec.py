"""Apache Arrow codec bridge for Canonical Schema IR."""

from __future__ import annotations

import json
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from decimal import Decimal
from typing import Any

import pyarrow as pa
import pyarrow.compute as pc

from gtadx.schema.ir import EntitySchema, FieldSchema, FieldType, identity_converter
from gtadx.strict_json import DisputedRow, exact_fields

COMPETING = b"gtadx.competing."

# Bind the mapping for one async extraction without mutating shared connectors or
# changing the read_batches protocol for third-party Arrow producers.
source_identities: ContextVar[frozenset[str] | None] = ContextVar("source_identities", default=None)


@contextmanager
def identity_scope(names: frozenset[str]) -> Iterator[None]:
    token = source_identities.set(names)
    try:
        yield
    finally:
        source_identities.reset(token)


_INT = FieldSchema(name="integer", field_type=FieldType.INT64)
_parse_integer = identity_converter(_INT, _INT)
assert _parse_integer is not None


def source_scalar(value: Any, dtype: pa.DataType) -> str | int | None:
    """None for unsupported non-null values. Never stringify arbitrary objects."""
    if type(value) is int and -(1 << 63) <= value < (1 << 63):
        if dtype == pa.int64():
            return value
        if dtype == pa.string():
            return str(value)
    if type(value) is str:
        if dtype == pa.string():
            return value
        if dtype == pa.int64():
            return _parse_integer(value)
    return None


_FIELD_TYPE_TO_ARROW: dict[FieldType, pa.DataType] = {
    FieldType.STRING: pa.string(),
    FieldType.INT64: pa.int64(),
    FieldType.FLOAT64: pa.float64(),
    FieldType.BOOLEAN: pa.bool_(),
    FieldType.TIMESTAMP_UTC: pa.timestamp("us", tz="UTC"),
    FieldType.DATE: pa.date32(),
    FieldType.JSON: pa.string(),
    FieldType.BINARY: pa.binary(),
}


def field_type_to_arrow(field_type: FieldType) -> pa.DataType:
    """Convert a Canonical FieldType into a pyarrow DataType."""
    return _FIELD_TYPE_TO_ARROW[field_type]


def arrow_to_field_type(arrow_type: pa.DataType) -> FieldType:
    """Infer a Canonical FieldType from a pyarrow DataType."""
    if pa.types.is_integer(arrow_type):
        return FieldType.INT64
    if pa.types.is_floating(arrow_type) or pa.types.is_decimal(arrow_type):
        return FieldType.FLOAT64
    if pa.types.is_boolean(arrow_type):
        return FieldType.BOOLEAN
    if pa.types.is_timestamp(arrow_type):
        return FieldType.TIMESTAMP_UTC
    if pa.types.is_date(arrow_type):
        return FieldType.DATE
    if pa.types.is_binary(arrow_type) or pa.types.is_large_binary(arrow_type):
        return FieldType.BINARY
    return FieldType.STRING


def entity_to_arrow_schema(entity: EntitySchema) -> pa.Schema:
    """Build a pyarrow.Schema from a Canonical EntitySchema."""
    keys = source_identities.get()
    if keys is None:
        keys = frozenset([entity.primary_key, *(fk.source_field for fk in entity.foreign_keys)])
    fields = [
        pa.field(
            f.name,
            field_type_to_arrow(f.field_type),
            nullable=f.nullable,
            metadata={b"gtadx.identity": b"1"} if f.name in keys else None,
        )
        for f in entity.fields
    ]
    return pa.schema(fields)


def exact_text(value: Any) -> str | None:
    """Retain bounded lexical evidence without passing through a floating type."""
    if type(value) is str and len(value) <= 128:
        return value
    if type(value) is int and value.bit_length() <= 426:
        return str(value)
    if (
        isinstance(value, Decimal) and value.is_finite()
        and abs(value.as_tuple().exponent) <= 76 and len(value.as_tuple().digits) <= 76
    ):
        return format(value, "f")
    return None


def source_records(
    rows: list[dict[str, Any]],
    schema: pa.Schema,
    *,
    decode: Callable[[str, Any], Any] | None = None,
) -> pa.Table:
    """Validate before Arrow or protocol coercion. Bitmaps belong to this exact batch."""
    masks = {}
    arrays = []
    conflicts: dict[str, list[bool]] = {}
    competing: dict[str, list[str | int]] = {}
    exact = exact_fields.get()
    if exact:
        schema = pa.schema([
            pa.field(field.name, pa.string()) if field.name in exact else field
            for field in schema
        ], metadata=schema.metadata)
    known = set(schema.names)
    for index, row in enumerate(rows):
        if isinstance(row, DisputedRow):
            for name in sorted(row.disputed):
                # Never put an arbitrary response key into diagnostics.
                label = name if name in known else ""
                if label not in conflicts:
                    conflicts[label] = [False] * len(rows)
                conflicts[label][index] = True
                if name in known and (schema.field(name).metadata or {}).get(b"gtadx.identity"):
                    # Keep original scalar types until the engine applies its bound
                    # schema. No observation carries an owner or a row position.
                    competing.setdefault(name, []).extend(
                        v for v in row.disputed[name] if type(v) in (str, int)
                    )
    for name, mask in conflicts.items():
        masks[b"gtadx.disputed." + name.encode()] = pa.array(mask).buffers()[1].to_pybytes()
    for name, observations in competing.items():
        masks[COMPETING + name.encode()] = json.dumps(observations).encode()
    for field in schema:
        name = field.name
        values = [row.get(name) for row in rows]
        if name in exact:
            if any(type(v) is float for v in values):
                masks[b"gtadx.lossy." + name.encode()] = pa.array(
                    [type(v) is float for v in values]
                ).buffers()[1].to_pybytes()
            values = [exact_text(v) for v in values]
        elif (field.metadata or {}).get(b"gtadx.identity"):
            invalid = None
            text = pa.types.is_string(field.type)
            for i, raw in enumerate(values):
                if raw is None or (text and type(raw) is str):
                    continue
                values[i] = source_scalar(raw, field.type)
                if values[i] is None:
                    if invalid is None:
                        invalid = [False] * len(rows)
                    invalid[i] = True
            if invalid:
                masks[b"gtadx.invalid." + name.encode()] = (
                    pa.array(invalid).buffers()[1].to_pybytes()
                )
        elif decode:
            values = [decode(name, v) for v in values]
        column = pa.array(values, type=field.type)
        arrays.append(column)
        if column.null_count and any(name not in row for row in rows):
            supplied = pa.array([name in row for row in rows], type=pa.bool_())
            masks[b"gtadx.present." + name.encode()] = supplied.buffers()[1].to_pybytes()
    return pa.Table.from_arrays(
        arrays, schema=schema.with_metadata({**(schema.metadata or {}), **masks})
    )


def source_presence(table: pa.Table, name: str) -> pa.Array:
    """Consume the source batch bitmap before padding, filtering or reordering."""
    mask = (table.schema.metadata or {}).get(b"gtadx.present." + name.encode())
    if mask is None:
        return pa.repeat(name in table.column_names, table.num_rows)
    return pa.Array.from_buffers(pa.bool_(), table.num_rows, [None, pa.py_buffer(mask)])


def cast_table_to_entity(table: pa.Table, entity: EntitySchema) -> pa.Table:
    """Cast matching columns in a pyarrow.Table to the entity's canonical Arrow types."""
    field_map: dict[str, FieldSchema] = {f.name: f for f in entity.fields}
    columns: list[pa.Array | pa.ChunkedArray] = []
    names: list[str] = []
    for name in table.column_names:
        col = table.column(name)
        names.append(name)
        target_field = field_map.get(name)
        if target_field is not None:
            target_dt = field_type_to_arrow(target_field.field_type)
            if col.type != target_dt:
                col = pc.cast(col, target_dt, safe=False)
        columns.append(col)
    return pa.table(dict(zip(names, columns, strict=True)))
