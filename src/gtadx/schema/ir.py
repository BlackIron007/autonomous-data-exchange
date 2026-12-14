"""Canonical Schema IR and mapping models for GT-ADX."""

from __future__ import annotations

from enum import StrEnum
from typing import Any, Literal

from pydantic import BaseModel, Field, model_validator


class FieldType(StrEnum):
    """Canonical data types mapped across SQL, OpenAPI, OData, GraphQL, MCP, and Arrow."""

    STRING = "string"
    INT64 = "int64"
    FLOAT64 = "float64"
    BOOLEAN = "boolean"
    TIMESTAMP_UTC = "timestamp_utc"
    DATE = "date"
    JSON = "json"
    BINARY = "binary"


_FIELD_TYPE_ALIASES: dict[str, FieldType] = {
    # Timestamps
    "datetime": FieldType.TIMESTAMP_UTC,
    "date-time": FieldType.TIMESTAMP_UTC,
    "timestamp": FieldType.TIMESTAMP_UTC,
    "timestamptz": FieldType.TIMESTAMP_UTC,
    "timestamp_utc": FieldType.TIMESTAMP_UTC,
    "datetime2": FieldType.TIMESTAMP_UTC,
    "datetimeoffset": FieldType.TIMESTAMP_UTC,
    "smalldatetime": FieldType.TIMESTAMP_UTC,
    "edm.datetime": FieldType.TIMESTAMP_UTC,
    "edm.datetimeoffset": FieldType.TIMESTAMP_UTC,
    # Dates
    "date": FieldType.DATE,
    "edm.date": FieldType.DATE,
    # Integers
    "int": FieldType.INT64,
    "integer": FieldType.INT64,
    "long": FieldType.INT64,
    "int64": FieldType.INT64,
    "int32": FieldType.INT64,
    "int16": FieldType.INT64,
    "bigint": FieldType.INT64,
    "smallint": FieldType.INT64,
    "tinyint": FieldType.INT64,
    "edm.int16": FieldType.INT64,
    "edm.int32": FieldType.INT64,
    "edm.int64": FieldType.INT64,
    "edm.byte": FieldType.INT64,
    "edm.sbyte": FieldType.INT64,
    # Floating-point & monetary/decimal aliases
    "double": FieldType.FLOAT64,
    "float": FieldType.FLOAT64,
    "float64": FieldType.FLOAT64,
    "float32": FieldType.FLOAT64,
    "currency": FieldType.FLOAT64,
    "percent": FieldType.FLOAT64,
    "decimal": FieldType.FLOAT64,
    "numeric": FieldType.FLOAT64,
    "number": FieldType.FLOAT64,
    "real": FieldType.FLOAT64,
    "money": FieldType.FLOAT64,
    "single": FieldType.FLOAT64,
    "edm.decimal": FieldType.FLOAT64,
    "edm.double": FieldType.FLOAT64,
    "edm.single": FieldType.FLOAT64,
    # Booleans
    "bool": FieldType.BOOLEAN,
    "boolean": FieldType.BOOLEAN,
    "bit": FieldType.BOOLEAN,
    "checkbox": FieldType.BOOLEAN,
    "edm.boolean": FieldType.BOOLEAN,
    # Structured JSON
    "json": FieldType.JSON,
    "jsonb": FieldType.JSON,
    "object": FieldType.JSON,
    "array": FieldType.JSON,
    "map": FieldType.JSON,
    "struct": FieldType.JSON,
    # Binary blobs
    "base64": FieldType.BINARY,
    "binary": FieldType.BINARY,
    "blob": FieldType.BINARY,
    "bytea": FieldType.BINARY,
    "bytes": FieldType.BINARY,
    "varbinary": FieldType.BINARY,
    "edm.binary": FieldType.BINARY,
}


def normalize_field_type(raw_type: str | None) -> FieldType:
    """Map arbitrary REST, OData, GraphQL, SQL, or SaaS type strings to a valid FieldType."""
    if not raw_type:
        return FieldType.STRING
    norm = raw_type.strip().lower()
    if norm in _FIELD_TYPE_ALIASES:
        return _FIELD_TYPE_ALIASES[norm]
    if "timestamp" in norm or "datetime" in norm:
        return FieldType.TIMESTAMP_UTC
    if norm.startswith("int") or norm.endswith("int64"):
        return FieldType.INT64
    return FieldType.STRING


class SequenceStrategy(StrEnum):
    """Strategy for handling target Auto-Number / SERIAL / IDENTITY columns."""

    READ_ONLY_SKIP = "read_only_skip"
    REBASE_VIA_TEMP_TEXT = "rebase_via_temp_text"
    ALTER_SEQUENCE = "alter_sequence"
    EXTERNAL_ID_PRESERVE = "external_id_preserve"


class FieldSchema(BaseModel):
    """Canonical representation of an entity field/column."""

    name: str
    field_type: FieldType
    nullable: bool = True
    is_primary_key: bool = False
    is_natural_key: bool = False
    is_external_id: bool = False
    is_auto_number: bool = False
    sequence_name: str | None = None
    sequence_strategy: SequenceStrategy = SequenceStrategy.READ_ONLY_SKIP
    read_only: bool = False
    writable: bool = True
    default: Any = None
    semantic_hint: str | None = None
    picklist_values: list[str] = Field(default_factory=list)
    max_length: int | None = None
    readable: bool = True
    compound: bool = False

    @model_validator(mode="before")
    @classmethod
    def _sync_writable_and_read_only(cls, data: Any) -> Any:
        if not isinstance(data, dict):
            return data
        out = dict(data)
        writable = out.get("writable")
        read_only = out.get("read_only")
        if writable is False:
            out["read_only"] = True
        elif read_only is True:
            out["writable"] = False
        return out


class ForeignKeyEdge(BaseModel):
    """Directed foreign-key dependency: source_entity.source_field -> target_entity.target_field."""

    source_entity: str
    source_field: str
    target_entity: str
    target_field: str
    nullable: bool = True


class SideEffectDescriptor(BaseModel):
    """Target-system side effect or permission constraint surfaced during pre-flight scanning."""

    kind: Literal[
        "trigger",
        "flow",
        "validation_rule",
        "duplicate_rule",
        "webhook",
        "audit_field_perm",
        "inactive_owner_perm",
        "sequence",
    ]
    name: str
    entity: str
    blocking: bool = False
    severity: Literal["low", "medium", "high", "critical"] = "medium"
    description: str = ""


class EntitySchema(BaseModel):
    """Canonical representation of a table, API resource, or graph object."""

    name: str
    primary_key: str
    key_fields: list[str] = Field(default_factory=list)
    natural_keys: list[str] = Field(default_factory=list)
    external_id_field: str | None = None
    soft_delete_field: str | None = None
    fields: list[FieldSchema]
    foreign_keys: list[ForeignKeyEdge] = Field(default_factory=list)
    side_effects: list[SideEffectDescriptor] = Field(default_factory=list)
    supports_patch: bool = True
    supports_delete: bool = True
    supports_upsert: bool = False
    is_described: bool = True

    def effective_key_fields(self) -> list[str]:
        """Return ordered primary/composite key fields."""
        return self.key_fields if self.key_fields else [self.primary_key]

    @staticmethod
    def encode_key(row: dict[str, Any], key_fields: list[str]) -> str:
        """Encode single or composite primary key into a deterministic crosswalk string."""
        if len(key_fields) == 1:
            return str(row.get(key_fields[0], ""))
        return "|".join(f"{k}={row.get(k, '')}" for k in key_fields)

    def get_field(self, name: str) -> FieldSchema | None:
        """Return field metadata by name if present."""
        for field in self.fields:
            if field.name == name:
                return field
        return None

    def auto_number_fields(self) -> list[FieldSchema]:
        """Return all fields marked as auto-number / sequence-backed."""
        return [f for f in self.fields if f.is_auto_number]


class SchemaCatalog(BaseModel):
    """Discovered catalog for a source or target system."""

    system_name: str
    protocol: str
    entities: dict[str, EntitySchema] = Field(default_factory=dict)

    def all_edges(self) -> list[ForeignKeyEdge]:
        """Return all foreign-key edges across all entities."""
        edges: list[ForeignKeyEdge] = []
        for entity in self.entities.values():
            edges.extend(entity.foreign_keys)
        return edges


class FieldMapping(BaseModel):
    """Field-level mapping supporting direct, N:1 merge, 1:N split, constants & SQL."""

    source_field: str = ""
    target_field: str
    transform_sql: str | None = None
    source_fields: list[str] = Field(default_factory=list)
    mapping_kind: Literal[
        "direct", "merge", "split", "constant", "sql_expr", "picklist"
    ] = "direct"
    constant_value: Any = None
    picklist_map: dict[str, str] = Field(default_factory=dict)
    picklist_default: str | None = None
    split_delimiter: str = " "
    split_index: int = 1
    default_if_empty: str | None = None

    def effective_source_fields(self) -> list[str]:
        """Return all referenced source field names in deterministic order."""
        if self.source_fields:
            return list(self.source_fields)
        return [self.source_field] if self.source_field else []


class EntityMapping(BaseModel):
    """Entity-level mapping specification between source and target entities."""

    source_entity: str
    target_entity: str
    field_mappings: list[FieldMapping]
    match_keys: list[str] = Field(default_factory=list)
    fuzzy_match_fields: list[str] = Field(default_factory=list)
    exact_scope_fields: list[str] = Field(default_factory=list)
    fuzzy_blocking_key: str | None = None
    fuzzy_threshold: float = 0.88
    numeric_reconcile_fields: list[str] = Field(default_factory=list)
    sequence_strategy: SequenceStrategy = SequenceStrategy.READ_ONLY_SKIP
    business_rules: list[dict[str, Any]] = Field(default_factory=list)
    excluded_cluster_ids: list[str] = Field(default_factory=list)
    included_cluster_ids: list[str] = Field(default_factory=list)


class MappingSpec(BaseModel):
    """Full pipeline mapping specification."""

    entities: list[EntityMapping]

    def by_source(self, source_entity: str) -> EntityMapping | None:
        """Lookup mapping by source entity name."""
        for mapping in self.entities:
            if mapping.source_entity == source_entity:
                return mapping
        return None

    def by_target(self, target_entity: str) -> EntityMapping | None:
        """Lookup mapping by target entity name."""
        for mapping in self.entities:
            if mapping.target_entity == target_entity:
                return mapping
        return None
