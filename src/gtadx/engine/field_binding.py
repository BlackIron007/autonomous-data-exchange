"""Bind approved names to physical fields once, before any source conversion."""

import json
from functools import lru_cache

from gtadx.engine.duckdb_config import open_duckdb
from gtadx.engine.financial import validate_binding
from gtadx.schema.ai_mapper import validate_safe_scalar_sql
from gtadx.schema.ir import EntityMapping, EntitySchema, MappingSpec, SchemaCatalog
from gtadx.strict_json import SourceEvidenceError

_ASCII = str.maketrans("ABCDEFGHIJKLMNOPQRSTUVWXYZ", "abcdefghijklmnopqrstuvwxyz")


class Fields:
    """Exact by default. DuckDB also equates ASCII case inside quoted identifiers."""

    def __init__(self, schema: EntitySchema):
        self.schema = schema
        self.names = {f.name for f in schema.fields}
        self.folded = {name.translate(_ASCII): name for name in self.names}
        if len(self.folded) != len(schema.fields):
            raise ValueError(f"Ambiguous DuckDB field names in {schema.name}")
        if any(key == "__source_id" or key.startswith("__gtadx_") for key in self.folded):
            raise ValueError(f"Reserved field in {schema.name}")

    def check_batch(self, columns: list[str]) -> None:
        # A producer can return extra fields. Padding must never introduce a
        # second DuckDB spelling of a field already present in the Arrow batch.
        seen = set()
        for name in columns:
            key = name.translate(_ASCII)
            if (
                key in seen
                or self.folded.get(key, name) != name
                or key.startswith("__gtadx_")
                or key == "__source_id"
            ):
                raise SourceEvidenceError(f"Ambiguous Arrow field in {self.schema.name}")
            seen.add(key)

    def resolve(self, name: str, *, reference: bool = False) -> str:
        if name in self.names:
            return name
        if self.schema.ascii_identifier_aliases:
            physical = self.folded.get(name.translate(_ASCII))
            if physical is not None:
                return physical
        if name == self.schema.primary_key and name.translate(_ASCII) not in self.folded:
            return name  # virtual row key
        if reference:
            return name  # Declared but unavailable alternates keep an empty namespace.
        raise ValueError(
            f"Referenced column {self.schema.name}.{name} does not exist in the catalog"
        )


@lru_cache(maxsize=256)
def expression_fields(expr: str) -> tuple[str, ...]:
    """Use DuckDB's own parser. Wildcards and positional references have no stable name."""
    validate_safe_scalar_sql(expr)
    with open_duckdb() as con:
        tree = json.loads(
            con.execute("SELECT json_serialize_sql(?)", [f"SELECT ({expr})"]).fetchone()[0]
        )
    if tree.get("error"):
        raise ValueError("Invalid DuckDB expression syntax")
    names = []
    stack = [tree["statements"][0]["node"]["select_list"]]
    while stack:
        obj = stack.pop()
        if isinstance(obj, list):
            stack.extend(reversed(obj))
        elif isinstance(obj, dict):
            kind = obj.get("class")
            if kind == "COLUMN_REF":
                parts = obj["column_names"]
                if len(parts) != 1:
                    raise ValueError("Use an unqualified source column")
                names.append(parts[0])
            elif kind in ("STAR", "POSITIONAL_REFERENCE", "SUBQUERY"):
                raise ValueError("Use named source columns in scalar expressions")
            else:
                stack.extend(obj.values())
    return tuple(dict.fromkeys(names))


def bind_entity(
    mapping: EntityMapping,
    source: Fields,
    target: Fields | None = None,
) -> EntityMapping:
    fields = []
    seen = set()
    for fm in mapping.field_mappings:
        receiver = target.resolve(fm.target_field) if target else fm.target_field
        if receiver in seen:
            raise ValueError(f"Duplicate target field mapping: {receiver!r}")
        seen.add(receiver)
        inputs = []
        if fm.mapping_kind != "constant":
            inputs = [source.resolve(name) for name in fm.effective_source_fields()]
            if fm.transform_sql and fm.mapping_kind != "picklist":
                for name in expression_fields(fm.transform_sql):
                    column = source.resolve(name)
                    if column not in inputs:
                        inputs.append(column)
            elif not inputs:
                raise ValueError(f"Missing source field for {mapping.target_entity}.{receiver}")
        fields.append(
            fm.model_copy(
                update={
                    "target_field": receiver,
                    "source_field": inputs[0] if inputs else "",
                    "source_fields": inputs if fm.source_fields or len(inputs) > 1 else [],
                }
            )
        )
    bound = mapping.model_copy(update={"field_mappings": fields})
    if target:
        validate_binding(bound, source.schema, target.schema)
    return bound


def bind_catalog(catalog: SchemaCatalog, entities: set[str]) -> SchemaCatalog:
    """Resolve edge spellings against their own end of the relationship."""
    indexes = {name: Fields(catalog.entities[name]) for name in entities}
    resolved = catalog.entities.copy()
    for name, index in indexes.items():
        schema = index.schema
        edges = []
        for edge in schema.foreign_keys:
            parent = indexes.get(edge.target_entity)
            edges.append(
                edge.model_copy(
                    update={
                        "source_field": index.resolve(edge.source_field),
                        "target_field": (
                            parent.resolve(edge.target_field, reference=True)
                            if parent
                            else edge.target_field
                        ),
                    }
                )
            )
        resolved[name] = schema.model_copy(
            update={
                "primary_key": index.resolve(schema.primary_key),
                "key_fields": [index.resolve(key) for key in schema.key_fields],
                "external_id_field": (
                    index.resolve(schema.external_id_field) if schema.external_id_field else None
                ),
                "foreign_keys": edges,
            }
        )
    return catalog.model_copy(update={"entities": resolved})


def bind_mapping(
    mapping: MappingSpec,
    source: SchemaCatalog,
    target: SchemaCatalog,
) -> MappingSpec:
    return mapping.model_copy(
        update={
            "entities": [
                bind_entity(
                    em,
                    Fields(source.entities[em.source_entity]),
                    Fields(target.entities[em.target_entity]),
                )
                for em in mapping.entities
            ]
        }
    )
