"""Canonical Schema IR and mapping models for GT-ADX."""

from __future__ import annotations

from enum import StrEnum
from typing import Any, Literal

from pydantic import BaseModel, Field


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
    default: Any = None
    semantic_hint: str | None = None
    picklist_values: list[str] = Field(default_factory=list)
    max_length: int | None = None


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
    fuzzy_blocking_key: str | None = None
    fuzzy_threshold: float = 0.88
    numeric_reconcile_fields: list[str] = Field(default_factory=list)
    sequence_strategy: SequenceStrategy = SequenceStrategy.READ_ONLY_SKIP
    business_rules: list[dict[str, Any]] = Field(default_factory=list)
    excluded_cluster_ids: list[str] = Field(default_factory=list)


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
