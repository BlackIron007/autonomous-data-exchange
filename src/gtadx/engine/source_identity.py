"""Compile source namespaces once and isolate unsafe rows before staging and hygiene."""

from dataclasses import dataclass
from typing import Any

import pyarrow as pa
import pyarrow.compute as pc

from gtadx.engine.field_binding import Fields
from gtadx.engine.state import RecordStatus, StateStore
from gtadx.schema.arrow_codec import COMPETING, field_type_to_arrow, source_scalar
from gtadx.schema.ir import FieldType, MappingSpec, SchemaCatalog
from gtadx.strict_json import strict_json

ISSUE = "__gtadx_invalid_identity"
STAGE_VERSION = "source-evidence-v4:"


@dataclass(frozen=True)
class SourceIdentities:
    primary: str
    types: dict[str, FieldType]
    labels: dict[str, str]
    required_text: set[str]
    fields: Fields
    alternates: frozenset[str]

    @property
    def names(self) -> frozenset[str]:
        return frozenset(self.types)

    def stage_competing(self, con: Any, idx: int, batch: pa.Table, *, create: bool) -> None:
        """Stage only vetoes, outside physical counts, projections and merge membership."""
        if not self.alternates:
            return
        if create:
            con.execute(
                f"CREATE OR REPLACE TABLE competing_{idx} (field_name VARCHAR, spelling VARCHAR)"
            )
        metadata = batch.schema.metadata or {}
        for name in self.alternates:
            key = name.encode()
            if b"gtadx.disputed." + key not in metadata:
                continue
            dtype = field_type_to_arrow(self.types[name])
            try:
                observations = strict_json(metadata[COMPETING + key])
                if not isinstance(observations, list) or any(
                    type(raw) not in (str, int) for raw in observations
                ):
                    raise ValueError
                values: set[str | None] = {
                    str(value) for raw in observations
                    if (value := source_scalar(raw, dtype)) is not None and str(value).strip()
                }
            except (KeyError, ValueError):
                # Older producers can flag a dispute without retaining the observations.
                # A NULL veto disables just this alternate namespace.
                values = {None}
            if values:
                con.execute(
                    f"INSERT INTO competing_{idx} SELECT ?, unnest(?::VARCHAR[])",
                    [name, list(values)],
                )

    def prepare(self, table: pa.Table) -> pa.Table:
        """Consume invalidity before padding. Use one fixed physical type per identity."""
        self.fields.check_batch(table.column_names)
        issue = pa.nulls(table.num_rows, pa.string())
        metadata = table.schema.metadata or {}
        for key, bits in metadata.items():
            if key.startswith(b"gtadx.disputed."):
                field = key.removeprefix(b"gtadx.disputed.").decode()
                mask = pa.Array.from_buffers(pa.bool_(), table.num_rows, [None, pa.py_buffer(bits)])
                issue = pc.if_else(mask, field, issue)
        for name, kind in self.types.items():
            dtype = field_type_to_arrow(kind)
            index = table.schema.get_field_index(name)
            if index < 0:
                column = pa.nulls(table.num_rows, dtype)
                table = table.append_column(name, column)
                index = table.num_columns - 1
            else:
                column = table.column(index)
            mask = metadata.get(b"gtadx.invalid." + name.encode())
            invalid = None
            if mask is not None:
                invalid = pa.Array.from_buffers(
                    pa.bool_(), table.num_rows, [None, pa.py_buffer(mask)]
                )
            if column.type != dtype or kind not in (FieldType.STRING, FieldType.INT64):
                # Third-party Arrow batches can change physical type on every read.
                # Do not let even a "safe" Arrow cast reinterpret bool or decimal.
                if kind not in (FieldType.STRING, FieldType.INT64) or pa.types.is_null(column.type):
                    normalized = pa.nulls(table.num_rows, dtype)
                elif pa.types.is_signed_integer(column.type):
                    normalized = pc.cast(column, dtype)
                elif (
                    pa.types.is_string(column.type)
                    or pa.types.is_large_string(column.type)
                    or pa.types.is_unsigned_integer(column.type)
                    or pa.types.is_dictionary(column.type)
                ):
                    normalized = pa.array(
                        [source_scalar(v, dtype) for v in column.to_pylist()], type=dtype
                    )
                else:
                    normalized = pa.nulls(table.num_rows, dtype)
                lost = pc.and_(pc.is_valid(column), pc.is_null(normalized))
                invalid = lost if invalid is None else pc.or_(invalid, lost)
                column = normalized
                table = table.set_column(index, name, column)
            if kind == FieldType.STRING and name in self.required_text:
                blank = pc.fill_null(pc.equal(pc.utf8_trim_whitespace(column), ""), False)
                invalid = blank if invalid is None else pc.or_(invalid, blank)
            if name == self.primary:
                missing = pc.is_null(column)
                invalid = missing if invalid is None else pc.or_(invalid, missing)
            if invalid is not None and pc.any(invalid).as_py():
                issue = pc.if_else(invalid, name, issue)
                # No unsafe primary or alternate may own an index entry.
                table = table.set_column(index, name, pc.if_else(invalid, None, column))
        return table.append_column(ISSUE, issue)


def compile_identities(
    mapping: MappingSpec,
    source: SchemaCatalog,
    target: SchemaCatalog,
) -> dict[str, SourceIdentities]:
    """Include inputs identified only by the receiver and alternates declared by children."""
    plans = {}
    for em in mapping.entities:
        src = source.entities[em.source_entity]
        dst = target.entities[em.target_entity]
        labels = {src.primary_key: f"{src.name}.{src.primary_key} (source primary key)"}
        required = {src.primary_key}
        for child in mapping.entities:
            for edge in source.entities[child.source_entity].foreign_keys:
                if edge.target_entity == src.name and edge.target_field != src.primary_key:
                    labels[edge.target_field] = (
                        f"{src.name}.{edge.target_field} referenced by "
                        f"{edge.source_entity}.{edge.source_field}"
                    )
                    required.add(edge.target_field)
        alternates = frozenset(required - {src.primary_key})
        receivers = {
            fk.source_field: f"{dst.name}.{fk.source_field} referencing "
            f"{fk.target_entity}.{fk.target_field}"
            for fk in dst.foreign_keys
        }
        receivers.update({
            f.name: f"{dst.name}.{f.name}" for f in dst.fields
            if f.is_primary_key or f.is_external_id or f.name in dst.key_fields
        })
        for fm in em.field_mappings:
            field = fm.target_field
            if fm.mapping_kind == "constant" or (
                field not in receivers and field not in (dst.primary_key, dst.external_id_field)
            ):
                continue
            inputs = set(fm.effective_source_fields())
            for name in inputs:
                label = receivers.get(field, f"{dst.name}.{field}")
                labels.setdefault(name, f"{src.name}.{name} mapped to {label}")
                # Plain text (including empty) reaches resolve_insert unchanged so
                # Gate 4 keeps the original mapped payload. Reject blanks earlier
                # if a transform could turn them into a null or default.
                if field in receivers and (
                    fm.default_if_empty
                    or fm.transform_sql
                    or fm.mapping_kind != "direct"
                    or em.business_rules
                ):
                    required.add(name)
        types = {f.name: f.field_type for f in src.fields if f.name in labels}
        types.setdefault(src.primary_key, FieldType.STRING)
        plans[src.name] = SourceIdentities(
            src.primary_key, types, labels, required, Fields(src), alternates.intersection(types)
        )
    return plans


def mark_repeated_identities(con: Any, raw: str, primary: str) -> None:
    """Seal the complete, typed raw scope before any filtering or survivorship.

    Equal projected values cannot prove equal source occurrences. Keep every
    alternate as evidence, but withhold the entire repeated primary group.
    """
    pk = primary.replace('"', '""')
    con.execute(
        f'UPDATE "{raw}" SET {ISSUE} = ? WHERE {ISSUE} IS NULL AND "{pk}" IN ('
        f'SELECT "{pk}" FROM "{raw}" WHERE "{pk}" IS NOT NULL '
        f'GROUP BY "{pk}" HAVING count(*) > 1)',
        [primary],
    )


def hold_invalid_rows(
    con: Any,
    raw: str,
    plan: SourceIdentities,
    state: StateStore,
    run_id: str,
    entity: str,
) -> int:
    """Persist only safely addressable holds. Empty payloads cannot authorize Gate 4 replay."""
    pk = plan.primary.replace('"', '""')
    cursor = con.execute(
        f'SELECT "{pk}", min({ISSUE}), count(*) FROM "{raw}" '
        f'WHERE {ISSUE} IS NOT NULL GROUP BY "{pk}"'
    )
    count = extra = 0
    while rows := cursor.fetchmany(10_000):
        entries = []
        for sid, field, occurrences in rows:
            count += occurrences
            if sid is None:
                extra += occurrences
                continue
            extra += occurrences - 1
            label = plan.labels.get(field, entity + "." + (field or "record"))
            reason = (
                f"Repeated source identity for {entity}.{plan.primary} ({occurrences} rows)."
                if occurrences > 1 else f"Invalid source identity for {label}."
            )
            entries.append(
                dict(
                    run_id=run_id,
                    entity=entity,
                    source_id=str(sid),
                    status=RecordStatus.BLOCKED_ON_PARENT,
                    payload={},
                    error_message=f"{reason} Correct the source and extract again.",
                )
            )
        if entries:
            state.set_record_states_bulk(entries)
    state.set_extra_source_holds(run_id, entity, extra)
    return count
