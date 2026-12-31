"""Canonical Schema IR and mapping models for GT-ADX."""

from __future__ import annotations

import math
from collections.abc import Callable
from enum import StrEnum
from typing import Any, Literal

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    field_validator,
    model_serializer,
    model_validator,
)


def normalize_confidence(value: Any, *, default: float = 0.85) -> float:
    """Normalize floats, strings, and 0-100 percentages safely into [0.0, 1.0]."""
    if value is None or isinstance(value, bool):
        return default
    if isinstance(value, (int, float)):
        num = float(value)
        if math.isnan(num) or math.isinf(num):
            return default
        if 1.0 < num <= 100.0:
            num = num / 100.0
        return round(max(0.0, min(1.0, num)), 4)
    if isinstance(value, str):
        raw = value.strip()
        if not raw:
            return default
        has_pct = raw.endswith("%")
        if has_pct:
            raw = raw[:-1].strip()
        try:
            num = float(raw)
        except ValueError:
            return default
        if math.isnan(num) or math.isinf(num):
            return default
        if (has_pct and num > 1.0) or (1.0 < num <= 100.0):
            num = num / 100.0
        return round(max(0.0, min(1.0, num)), 4)
    return default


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
    updateable: bool = True
    default: Any = None
    has_server_default: bool = False
    semantic_hint: str | None = None
    picklist_values: list[str] = Field(default_factory=list)
    restricted_picklist: bool = False
    is_reference: bool = False
    reference_to: list[str] = Field(default_factory=list)
    max_length: int | None = None
    precision: int | None = None
    scale: int | None = None
    field_group: str | None = None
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


def identity_converter(
    key: FieldSchema | None, receiver: FieldSchema | None,
) -> Callable[[str], str | int | None] | None:
    """Compile a lossless binding for a published scalar ID. None means unverifiable."""
    if key is None or receiver is None:
        return None
    limits = []
    numeric = False
    for field in (key, receiver):
        if field.field_type == FieldType.INT64:
            numeric = True
        elif field.field_type == FieldType.STRING:
            if field.max_length is not None:
                limits.append(field.max_length)
        else:
            return None
    limit = min(limits, default=None)
    as_integer = receiver.field_type == FieldType.INT64

    def convert(value: str) -> str | int | None:
        if not isinstance(value, str) or not value.strip():
            return None
        if limit is not None and len(value) > limit:
            return None
        if not numeric:
            return value
        # Bound parsing and require the exact signed decimal spelling in both directions.
        if len(value) > 20:
            return None
        try:
            number = int(value)
        except ValueError:
            return None
        if not -(1 << 63) <= number < (1 << 63) or str(number) != value:
            return None
        return number if as_integer else value

    return convert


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
    ascii_identifier_aliases: bool = False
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
    writable: bool = True

    def effective_key_fields(self) -> list[str]:
        """Return ordered primary/composite key fields."""
        return self.key_fields if self.key_fields else [self.primary_key]

    def scalar_id_represents(self, field: str) -> bool:
        """A published ID represents a field only for an unambiguous single key."""
        # Some catalogs describe composite keys only through field flags.
        return (
            bool(field)
            and self.primary_key == field
            and self.effective_key_fields() == [field]
            and all(f.name == field for f in self.fields if f.is_primary_key)
        )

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

    model_config = ConfigDict(extra="ignore")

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

    @field_validator("source_field", mode="before")
    @classmethod
    def _coerce_source_field(cls, value: Any) -> str:
        return "" if value is None else str(value)

    @field_validator("source_fields", mode="before")
    @classmethod
    def _coerce_source_fields(cls, value: Any) -> list[str]:
        if value is None:
            return []
        if isinstance(value, str):
            return [value] if value else []
        if isinstance(value, (list, tuple, set)):
            return [str(v) for v in value if v is not None and str(v)]
        return [str(value)]

    @field_validator("constant_value", mode="before")
    @classmethod
    def _coerce_constant_value(cls, value: Any) -> str | None:
        if value is None:
            return None
        return value if isinstance(value, str) else str(value)

    @field_validator("picklist_map", mode="before")
    @classmethod
    def _coerce_picklist_map(cls, value: Any) -> dict[str, str]:
        if value is None:
            return {}
        if isinstance(value, dict):
            return {
                str(k): ("" if v is None else str(v))
                for k, v in value.items()
                if k is not None and str(k) != ""
            }
        if isinstance(value, (list, tuple)):
            out: dict[str, str] = {}
            for item in value:
                if isinstance(item, dict):
                    src = (
                        item.get("source_value")
                        if item.get("source_value") is not None
                        else item.get("source")
                        if item.get("source") is not None
                        else item.get("from")
                        if item.get("from") is not None
                        else item.get("src")
                    )
                    tgt = (
                        item.get("target_value")
                        if item.get("target_value") is not None
                        else item.get("target")
                        if item.get("target") is not None
                        else item.get("to")
                        if item.get("to") is not None
                        else item.get("dst")
                    )
                    if src is not None and str(src) != "" and tgt is not None:
                        out[str(src)] = str(tgt)
            return out
        return {}

    @field_validator("split_delimiter", mode="before")
    @classmethod
    def _coerce_split_delimiter(cls, value: Any) -> str:
        return " " if value is None else str(value)

    def effective_source_fields(self) -> list[str]:
        """Return all referenced source field names in deterministic order."""
        if self.source_fields:
            return list(self.source_fields)
        return [self.source_field] if self.source_field else []


class FinancialControl(BaseModel):
    """Exact destination fields and unit approved for one amount."""

    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)

    amount_field: str = Field(min_length=1)
    precision: int = Field(ge=1, le=38)
    scale: int = Field(ge=0, le=38)
    currency_field: str | None = Field(default=None, min_length=1)
    fixed_currency: str | None = Field(default=None, pattern=r"^[A-Z]{3}$")

    @model_validator(mode="after")
    def validate_contract(self) -> FinancialControl:
        if self.scale > self.precision:
            raise ValueError("Scale exceeds amount precision")
        if (self.fixed_currency is None) == (self.currency_field is None):
            raise ValueError("Choose one mapped currency field or one fixed currency")
        return self


class EntityMapping(BaseModel):
    """Entity-level mapping specification between source and target entities."""

    model_config = ConfigDict(extra="ignore")

    source_entity: str
    target_entity: str
    field_mappings: list[FieldMapping]
    match_keys: list[str] = Field(default_factory=list)
    fuzzy_match_fields: list[str] = Field(default_factory=list)
    exact_scope_fields: list[str] = Field(default_factory=list)
    fuzzy_blocking_key: str | None = None
    fuzzy_threshold: float = 0.88
    numeric_reconcile_fields: list[str] = Field(default_factory=list)
    financial_controls: list[FinancialControl] = Field(default_factory=list)
    sequence_strategy: SequenceStrategy = SequenceStrategy.READ_ONLY_SKIP
    business_rules: list[dict[str, Any]] = Field(default_factory=list)
    excluded_cluster_ids: list[str] = Field(default_factory=list)
    included_cluster_ids: list[str] = Field(default_factory=list)

    @model_serializer(mode="wrap")
    def serialize_policy(self, handler: Any) -> dict[str, Any]:
        # Existing approval and replay hashes include the complete mapping.
        data = handler(self)
        if not self.financial_controls:
            data.pop("financial_controls", None)
        return data

    @model_validator(mode="before")
    @classmethod
    def require_text_replacements(cls, data: Any) -> Any:
        # Keep legacy extension metadata while rejecting misspelled policy names.
        if isinstance(data, dict) and any(
            isinstance(key, str) and key.lower().startswith("financial_control")
            and key != "financial_controls" for key in data
        ):
            raise ValueError("Use financial_controls on the entity mapping")
        # Check before FieldMapping's legacy string coercion can hide a float.
        if (
            isinstance(data, dict) and isinstance(data.get("financial_controls"), (tuple, list))
            and isinstance(data.get("field_mappings"), (tuple, list))
        ):
            names = {
                field for control in data["financial_controls"]
                for field in (
                    (control.amount_field, control.currency_field)
                    if isinstance(control, FinancialControl)
                    else (control.get("amount_field"), control.get("currency_field"))
                    if isinstance(control, dict) else ()
                ) if isinstance(field, str)
            }
            for fm in data["field_mappings"]:
                if isinstance(fm, dict) and isinstance(fm.get("target_field"), str) and (
                    fm["target_field"] in names
                ):
                    choices = fm.get("picklist_map") or {}
                    if not isinstance(choices, dict) or any(
                        not isinstance(k, str) or not isinstance(v, str)
                        for k, v in choices.items()
                    ):
                        raise ValueError("Financial replacements must use exact text")
        return data

    @property
    def financial_fields(self) -> set[str]:
        return {
            name for control in self.financial_controls
            for name in (control.amount_field, control.currency_field) if name
        }

    @property
    def financial_inputs(self) -> frozenset[str]:
        fields = self.financial_fields
        return frozenset(
            name for fm in self.field_mappings if fm.target_field in fields
            for name in fm.effective_source_fields()
        )

    @model_validator(mode="after")
    def validate_controls(self) -> EntityMapping:
        if not self.financial_controls:
            return self
        amounts = {c.amount_field for c in self.financial_controls}
        units = {c.currency_field for c in self.financial_controls}
        if len(amounts) != len(self.financial_controls) or amounts & units or (
            self.financial_fields.intersection(self.numeric_reconcile_fields)
        ):
            raise ValueError("Conflicting financial controls")
        for name in self.financial_fields:
            matches = [m for m in self.field_mappings if m.target_field == name]
            if len(matches) != 1 or not name.strip() or "\x00" in name:
                raise ValueError("A financial field must be mapped exactly once")
            fm = matches[0]
            if (
                fm.mapping_kind not in ("direct", "picklist") or fm.transform_sql
                or fm.default_if_empty or fm.picklist_default is not None
                or len(fm.effective_source_fields()) != 1
            ):
                raise ValueError("Use a direct or explicit picklist mapping without defaults")
        return self


class MappingSpec(BaseModel):
    """Full pipeline mapping specification."""

    model_config = ConfigDict(extra="ignore")

    entities: list[EntityMapping]

    @model_validator(mode="before")
    @classmethod
    def require_local_controls(cls, data: Any) -> Any:
        if isinstance(data, dict) and "financial_controls" in data:
            raise ValueError("Declare financial controls on each entity mapping")
        return data

    def by_source(self, source_entity: str) -> EntityMapping | None:
        """Lookup mapping by source entity name."""
        for mapping in self.entities:
            if mapping.source_entity == source_entity:
                return mapping
        return None

    def for_target(self, target_entity: str) -> list[EntityMapping]:
        """Return every approved source in declaration order."""
        return [m for m in self.entities if m.target_entity == target_entity]

    def by_target(self, target_entity: str) -> EntityMapping | None:
        """Only a unique destination binding can identify a source."""
        matches = self.for_target(target_entity)
        return matches[0] if len(matches) == 1 else None
