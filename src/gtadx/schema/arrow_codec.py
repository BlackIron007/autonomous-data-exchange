"""Apache Arrow codec bridge for Canonical Schema IR."""

from __future__ import annotations

from typing import Any

import pyarrow as pa
import pyarrow.compute as pc

from gtadx.schema.ir import EntitySchema, FieldSchema, FieldType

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
    fields = [
        pa.field(
            f.name,
            field_type_to_arrow(f.field_type),
            nullable=f.nullable,
        )
        for f in entity.fields
    ]
    return pa.schema(fields)


def source_records(rows: list[dict[str, Any]], schema: pa.Schema) -> pa.Table:
    """Keep omission distinct from explicit null without adding user-visible columns."""
    table = pa.Table.from_pylist(rows, schema=schema)
    masks = {}
    for name, column in zip(schema.names, table.columns, strict=True):
        if column.null_count and any(name not in row for row in rows):
            supplied = pa.array([name in row for row in rows], type=pa.bool_())
            masks[b"gtadx.present." + name.encode()] = supplied.buffers()[1].to_pybytes()
    if masks:
        return table.replace_schema_metadata({**(schema.metadata or {}), **masks})
    return table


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
