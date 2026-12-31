"""SQLAlchemy-based universal SQL relational connector."""

from __future__ import annotations

import asyncio
import re
import sqlite3
from collections.abc import AsyncIterator, Callable
from datetime import date, datetime
from pathlib import Path
from typing import Any, Literal
from uuid import uuid4

import pyarrow as pa
import sqlalchemy as sa
from sqlalchemy import MetaData, Table, create_engine, inspect, text

from gtadx.connectors.base import (
    CompensateBatchResult,
    CompensationEvidence,
    CompensationReceipt,
    WriteEffect,
    WriteEvidence,
    WriteOperationResult,
    compensation_request,
    destination_id,
    filter_writable_batch_columns,
    uncertain_write,
)
from gtadx.connectors.identity import active_destination, fingerprint
from gtadx.schema.arrow_codec import entity_to_arrow_schema, source_records
from gtadx.schema.ir import (
    EntitySchema,
    FieldSchema,
    FieldType,
    ForeignKeyEdge,
    SchemaCatalog,
    SideEffectDescriptor,
    identity_converter,
)
from gtadx.security.ssrf import normalize_sql_uri
from gtadx.strict_json import exact_fields


def _sa_type_to_field_type(col_type: Any) -> FieldType:
    if isinstance(col_type, (sa.Integer, sa.BigInteger, sa.SmallInteger)):
        return FieldType.INT64
    if isinstance(col_type, (sa.Float, sa.Numeric)):
        return FieldType.FLOAT64
    if isinstance(col_type, sa.Boolean):
        return FieldType.BOOLEAN
    if isinstance(col_type, sa.DateTime):
        return FieldType.TIMESTAMP_UTC
    if isinstance(col_type, sa.Date):
        return FieldType.DATE
    if isinstance(col_type, (sa.LargeBinary,)):
        return FieldType.BINARY
    if isinstance(col_type, sa.JSON):
        return FieldType.JSON
    return FieldType.STRING


class SQLConnector:
    """Universal SQL connector using SQLAlchemy reflection and Arrow streaming."""

    def __init__(self, db_uri: str, *, system_name: str = "sql_db") -> None:
        normalized = normalize_sql_uri(db_uri)
        self.db_uri = normalized
        self.system_name = system_name
        self._engine = create_engine(normalized, future=True)
        self._catalog: SchemaCatalog | None = None
        self._addresses: dict[str, str] = {}
        self._schema_version: int | None = None
        self._undo_metadata = MetaData()
        self._memory_id = uuid4().hex

    def destination_address(self, schema: EntitySchema) -> str:
        return self._addresses.get(schema.name, "")

    def _database(self) -> str:
        url = self._engine.url
        if url.get_backend_name() == "sqlite":
            if url.database in (None, "", ":memory:"):
                return fingerprint("memory", self._memory_id)
            return fingerprint("sqlite", str(Path(url.database).resolve()), dict(url.query))
        return fingerprint(
            url.get_backend_name(), url.host, url.port, url.database, url.username, dict(url.query),
        )

    async def discover_schema(self) -> SchemaCatalog:
        """Reflect tables, columns, primary keys, foreign keys, and auto-increment fields."""
        insp = inspect(self._engine)
        self._addresses.clear()
        self._undo_metadata = MetaData()
        database = self._database()
        if self._engine.dialect.name == "sqlite":
            with self._engine.connect() as conn:
                self._schema_version = conn.exec_driver_sql("PRAGMA schema_version").scalar()
        entities: dict[str, EntitySchema] = {}

        view_names = set(insp.get_view_names())
        all_relations = sorted(set(insp.get_table_names()) | view_names)

        for table_name in all_relations:
            is_view = table_name in view_names
            pk_info = insp.get_pk_constraint(table_name)
            pk_cols = pk_info.get("constrained_columns") or []
            primary_key = pk_cols[0] if pk_cols else "id"

            fk_edges: list[ForeignKeyEdge] = []
            col_nullability: dict[str, bool] = {}
            fields: list[FieldSchema] = []
            table_ddl = ""
            if self._engine.dialect.name == "sqlite":
                with self._engine.connect() as ddl_conn:
                    ddl_rows = ddl_conn.execute(
                        text("SELECT sql FROM sqlite_master WHERE type='table' AND name=:tname"),
                        {"tname": table_name},
                    ).fetchall()
                    if ddl_rows and ddl_rows[0][0]:
                        table_ddl = str(ddl_rows[0][0])

            columns = insp.get_columns(table_name)
            if pk_cols and not is_view:
                # Reflection normalizes SQLite affinities and discards collations.
                declared = {col["name"]: str(col["type"]) for col in columns}
                collations = []
                if self._engine.dialect.name == "sqlite":
                    with self._engine.connect() as conn:
                        declared = dict(conn.exec_driver_sql(
                            "SELECT name,type FROM pragma_table_info(?) WHERE pk>0",
                            (table_name,),
                        ).all())
                        collations = [
                            tuple(row) for row in conn.exec_driver_sql(
                                "SELECT x.name,x.coll FROM pragma_index_list(?) i "
                                "JOIN pragma_index_xinfo(i.name) x "
                                "WHERE i.origin='pk' AND x.key=1 ORDER BY x.seqno",
                                (table_name,),
                            )
                        ]
                self._addresses[table_name] = fingerprint(
                    database, insp.default_schema_name, table_name,
                    [(name, declared.get(name)) for name in pk_cols], collations,
                )
            for col in columns:
                col_name = col["name"]
                nullable = bool(col.get("nullable", True))
                col_nullability[col_name] = nullable
                is_pk = col_name in pk_cols
                auto_inc = col.get("autoincrement", False)
                sqlite_auto = bool(
                    table_ddl
                    and is_pk
                    and re.search(
                        rf'(?:["`\[]?{re.escape(col_name)}["`\]]?\s+[^,)]*\bAUTOINCREMENT\b)',
                        table_ddl,
                        re.IGNORECASE,
                    )
                )
                is_auto = bool(auto_inc is True or (is_pk and auto_inc == "auto") or sqlite_auto)
                seq_name: str | None = None
                if isinstance(col.get("identity"), dict):
                    is_auto = True
                    seq_name = f"{table_name}_{col_name}_seq"
                elif is_auto:
                    seq_name = f"{table_name}_{col_name}_seq"

                col_type_obj = col["type"]
                raw_len = getattr(col_type_obj, "length", None)
                raw_prec = getattr(col_type_obj, "precision", None)
                raw_scale = getattr(col_type_obj, "scale", None)
                fields.append(
                    FieldSchema(
                        name=col_name,
                        field_type=_sa_type_to_field_type(col_type_obj),
                        nullable=nullable,
                        has_server_default=(
                            col.get("default") is not None
                            and str(col["default"]).strip(" ()").upper() != "NULL"
                        ),
                        is_primary_key=is_pk,
                        is_auto_number=is_auto,
                        sequence_name=seq_name,
                        read_only=is_auto,
                        max_length=(
                            int(raw_len) if isinstance(raw_len, int) and raw_len > 0 else None
                        ),
                        precision=(
                            int(raw_prec) if isinstance(raw_prec, int) and raw_prec > 0 else None
                        ),
                        scale=(
                            int(raw_scale)
                            if isinstance(raw_scale, int) and raw_scale >= 0
                            else None
                        ),
                        semantic_hint=_infer_semantic_hint(col_name),
                    )
                )

            for fk in insp.get_foreign_keys(table_name):
                constrained = fk.get("constrained_columns") or []
                referred = fk.get("referred_columns") or []
                referred_table = fk.get("referred_table")
                if referred_table and constrained and referred:
                    fk_edges.append(
                        ForeignKeyEdge(
                            source_entity=table_name,
                            source_field=constrained[0],
                            target_entity=referred_table,
                            target_field=referred[0],
                            nullable=col_nullability.get(constrained[0], True),
                        )
                    )

            entities[table_name] = EntitySchema(
                name=table_name,
                primary_key=primary_key,
                key_fields=list(pk_cols) if len(pk_cols) > 1 else [],
                ascii_identifier_aliases=self._engine.dialect.name == "sqlite",
                fields=fields,
                foreign_keys=fk_edges,
                supports_patch=not is_view,
                supports_delete=not is_view,
                writable=not is_view,
            )

        side_effects = await self.inspect_side_effects()
        for effect in side_effects:
            if effect.entity in entities:
                entities[effect.entity].side_effects.append(effect)

        self._catalog = SchemaCatalog(
            system_name=self.system_name,
            protocol="sql",
            entities=entities,
        )
        return self._catalog

    async def inspect_side_effects(self) -> list[SideEffectDescriptor]:
        """Inspect database triggers that may fire during writes."""
        effects: list[SideEffectDescriptor] = []
        if self._engine.dialect.name == "sqlite":
            with self._engine.connect() as conn:
                rows = conn.execute(
                    text("SELECT name, tbl_name FROM sqlite_master WHERE type = 'trigger'")
                ).fetchall()
                for trig_name, tbl_name in rows:
                    effects.append(
                        SideEffectDescriptor(
                            kind="trigger",
                            name=str(trig_name),
                            entity=str(tbl_name),
                            blocking=False,
                            severity="medium",
                            description="SQLite trigger detected on target table",
                        )
                    )
        return effects

    async def read_batches(
        self,
        entity: str,
        *,
        batch_size: int = 1000,
        max_rows: int | None = None,
        columns: list[str] | None = None,
    ) -> AsyncIterator[pa.Table]:
        """Stream rows from a SQL table as pyarrow.Table batches."""
        catalog = self._catalog or await self.discover_schema()
        entity_schema = catalog.entities[entity]
        arrow_schema = entity_to_arrow_schema(entity_schema)

        cap = max(1, int(max_rows)) if max_rows is not None else None
        yielded = 0
        metadata = MetaData()
        table = Table(entity, metadata, autoload_with=self._engine)
        if columns:
            selected_cols = [c for c in columns if c in table.c]
            if selected_cols:
                arrow_schema = pa.schema(
                    [arrow_schema.field(c) for c in selected_cols if c in arrow_schema.names]
                )
                sel = sa.select(*(table.c[c] for c in selected_cols))
            else:
                sel = sa.select(table)
        else:
            sel = sa.select(table)
        if exact := exact_fields.get():
            # Inspect native driver values before a Numeric result processor can
            # turn an imprecise binary float into a rounded Decimal.
            sel = sa.select(*(
                sa.type_coerce(table.c[name], sa.types.NullType()).label(name)
                if name in exact else table.c[name] for name in arrow_schema.names
            ))
        stmt = sel.limit(cap) if cap is not None else sel
        with self._engine.connect() as conn:
            result = conn.execute(stmt)
            while True:
                fetch_n = min(batch_size, cap - yielded) if cap is not None else batch_size
                if fetch_n <= 0:
                    break
                chunk = result.mappings().fetchmany(fetch_n)
                if not chunk:
                    break
                rows = [dict(r) for r in chunk]
                yield source_records(rows, arrow_schema)
                yielded += len(rows)
                if cap is not None and yielded >= cap:
                    break

    async def write_batch(
        self,
        entity: str,
        batch: pa.Table,
        *,
        mode: Literal["insert", "patch"],
        id_field: str = "id",
        source_id_field: str = "__source_id",
    ) -> list[WriteOperationResult]:
        """Insert or patch rows into a SQL table."""
        catalog = self._catalog or await self.discover_schema()
        ent_schema = catalog.entities.get(entity)
        filtered = filter_writable_batch_columns(
            batch,
            mode=mode,
            entity_schema=ent_schema,
            id_field=id_field,
            source_id_field=source_id_field,
        )
        metadata = MetaData()
        table = Table(entity, metadata, autoload_with=self._engine)
        date_cols = {
            c.name: c.type
            for c in table.columns
            if isinstance(c.type, (sa.Date, sa.DateTime))
        }
        results: list[WriteOperationResult] = []
        rows = filtered.to_pylist()
        with self._engine.begin() as conn:
            driver = conn.connection.driver_connection
            sqlite = driver if isinstance(driver, sqlite3.Connection) else None
            transaction_start = 0
            create_only = len(table.primary_key.columns) == 1
            if mode == "insert" and conn.dialect.name == "sqlite":
                # A table-level conflict policy can turn plain INSERT into REPLACE.
                # Check the live definition once per batch, including UNIQUE constraints.
                ddl = conn.scalar(
                    text("SELECT sql FROM sqlite_master WHERE type='table' AND name=:name"),
                    {"name": entity},
                )
                create_only = create_only and bool(ddl) and not re.search(
                    r"\b(REPLACE|VIRTUAL)\b", ddl, re.IGNORECASE
                )
            for row in rows:
                src_id = str(row.pop(source_id_field, row.get(id_field, "")))
                for dc, col_t in date_cols.items():
                    v = row.get(dc)
                    if isinstance(v, str) and v.strip():
                        s_v = v.strip()
                        try:
                            if isinstance(col_t, sa.DateTime):
                                row[dc] = datetime.fromisoformat(s_v.replace("Z", "+00:00"))
                            else:
                                row[dc] = date.fromisoformat(s_v[:10])
                        except ValueError:
                            pass
                if mode == "patch" and (
                    destination_id(row.get(id_field)) is None
                    or list(table.primary_key.columns.keys()) != [id_field]
                ):
                    results.append(
                        WriteOperationResult(
                            source_id=src_id, status="REJECTED", evidence=WriteEvidence.NOT_APPLIED,
                            error="Missing or ambiguous SQL patch key",
                        )
                    )
                    continue
                # SQLite can end the native transaction while SQLAlchemy's outer
                # context remains open. The next DML then starts a new one.
                if sqlite is not None and not sqlite.in_transaction:
                    transaction_start = len(results)
                before = sqlite.total_changes if sqlite is not None else None
                try:
                    if mode == "insert":
                        res = conn.execute(table.insert().values(**row))
                        # Compensation addresses a single PK. An ignored insert may
                        # still expose a prior lastrowid on the same connection.
                        created = (
                            create_only
                            and res.rowcount == 1
                            and len(res.inserted_primary_key) == 1
                            and res.inserted_primary_key[0] is not None
                        )
                        inserted_pk = (
                            str(res.inserted_primary_key[0])
                            if res.rowcount != 0
                            and len(res.inserted_primary_key) == 1
                            and res.inserted_primary_key[0] is not None
                            else None
                        )
                        results.append(
                            WriteOperationResult(
                                source_id=src_id,
                                target_id=inserted_pk,
                                effect=WriteEffect.CREATED if created else WriteEffect.UNKNOWN,
                                status="SUCCEEDED",
                                created_payload=row,
                            )
                        )
                    else:
                        target_id = row.pop(id_field)
                        res = conn.execute(
                            table.update().where(table.c[id_field] == target_id).values(**row)
                        )
                        if res.rowcount != 1:
                            results.append(uncertain_write(src_id))
                            continue
                        results.append(
                            WriteOperationResult(
                                source_id=src_id,
                                target_id=str(target_id),
                                effect=WriteEffect.UPDATED,
                                status="SUCCEEDED",
                                created_payload=row,
                            )
                        )
                except sa.exc.IntegrityError as exc:
                    if exc.connection_invalidated or conn.invalidated:
                        raise
                    if sqlite is None:
                        results.append(uncertain_write(src_id))
                        continue
                    # FAIL in an AFTER trigger can leave a write behind. Only a
                    # native constraint with no changes proves non-application.
                    code = getattr(exc.orig, "sqlite_errorcode", 0)
                    if (
                        not isinstance(exc.orig, sqlite3.IntegrityError)
                        or (code & 0xFF) != sqlite3.SQLITE_CONSTRAINT
                        or sqlite.total_changes != before
                    ):
                        if not sqlite.in_transaction:
                            raise
                        results.append(uncertain_write(src_id))
                        continue
                    # ABORT leaves the transaction open. ROLLBACK also undoes
                    # earlier statements, whose provisional keys may be reused.
                    if not sqlite.in_transaction:
                        for i in range(transaction_start, len(results)):
                            results[i] = WriteOperationResult(
                                source_id=results[i].source_id, status="REJECTED",
                                evidence=WriteEvidence.NOT_APPLIED,
                                error="SQL transaction rolled back",
                            )
                    results.append(
                        WriteOperationResult(
                            source_id=src_id, status="REJECTED",
                            evidence=WriteEvidence.NOT_APPLIED, error=str(exc.orig),
                        )
                    )
                except Exception:
                    if conn.invalidated or (sqlite is not None and not sqlite.in_transaction):
                        raise
                    results.append(uncertain_write(src_id))
        return results

    @staticmethod
    def compensation_chunk_size(entity: str, action: str) -> int:
        return 500

    async def compensate_batch(
        self,
        entity: str,
        *,
        action: Literal["delete", "patch_null"],
        target_ids: list[str],
        patch_fields_by_id: dict[str, dict[str, Any]] | None = None,
        on_chunk_done: Callable[[list[str], dict[str, str]], None] | None = None,
    ) -> CompensateBatchResult:
        """Check exact keys and postconditions in the transaction that performs the DML."""
        if len(target_ids) != len(set(target_ids)):
            raise ValueError("Duplicate Undo selector")
        identity = active_destination.get()
        # Reuse reflected tables only while SQLite proves the catalog version.
        cached = identity is not None and self._schema_version is not None
        table = Table(
            entity, self._undo_metadata if cached else MetaData(), autoload_with=self._engine,
            resolve_fks=False,
        )
        keys = list(table.primary_key.columns)
        result = CompensateBatchResult()

        def execute(requests: list[CompensationReceipt]) -> list[CompensationReceipt]:
            unsupported = [r.with_evidence(CompensationEvidence.UNSUPPORTED) for r in requests]
            if len(keys) != 1:
                return unsupported
            key = keys[0]
            if identity is not None and (
                identity.entity != entity or identity.resource != self._addresses.get(entity)
                or len(identity.keys) != 1 or identity.keys[0][:2] != (
                    key.name, _sa_type_to_field_type(key.type),
                )
            ):
                return unsupported
            fields = requests[0].fields
            if key.name in fields or not fields.issubset(table.c.keys()):
                return unsupported
            ids = {r.target_id for r in requests}
            if isinstance(key.type, sa.Integer):
                field = FieldSchema(name=key.name, field_type=FieldType.INT64)
                convert = identity_converter(field, field)
                assert convert is not None
                values = [convert(tid) for tid in ids]
                if None in values:
                    return unsupported
            elif isinstance(key.type, sa.String):
                values = list(ids)
            else:
                return unsupported
            where = key.in_(values)
            with self._engine.begin() as conn:
                if identity is not None and conn.dialect.name == "sqlite":
                    # Hold a read snapshot through DML. Reject DDL since discovery,
                    # including a connection-local table shadowing the original.
                    conn.exec_driver_sql("BEGIN")
                    if (
                        conn.exec_driver_sql("PRAGMA schema_version").scalar()
                        != self._schema_version
                        or conn.exec_driver_sql(
                            "SELECT 1 FROM sqlite_temp_master WHERE name=? COLLATE NOCASE",
                            (entity,),
                        ).first()
                    ):
                        return unsupported
                # A case-insensitive collation must never select a different key.
                found = set(conn.scalars(sa.select(key).where(where)))
                present = {str(value) for value in found}
                if not present <= ids:
                    return unsupported
                if found:
                    predicate = key.in_(found)
                    if action == "delete":
                        conn.execute(table.delete().where(predicate))
                    else:
                        conn.execute(table.update().where(predicate).values(dict.fromkeys(fields)))
                after = {
                    str(row[0]): row[1:] for row in conn.execute(
                        sa.select(key, *(table.c[f] for f in fields)).where(where)
                    )
                }
            receipts = []
            for request in requests:
                tid = request.target_id
                evidence = CompensationEvidence.UNCERTAIN
                if action == "delete" and tid not in after:
                    evidence = (CompensationEvidence.VERIFIED if tid in present
                                else CompensationEvidence.ABSENT)
                elif action == "patch_null" and tid in present and tid in after and all(
                    value is None for value in after[tid]
                ):
                    evidence = CompensationEvidence.VERIFIED
                receipts.append(request.with_evidence(evidence))
            return receipts

        size = self.compensation_chunk_size(entity, action)
        for start in range(0, len(target_ids), size):
            groups: dict[frozenset[str], list[CompensationReceipt]] = {}
            for tid in target_ids[start:start + size]:
                request = compensation_request(
                    entity, action, tid, (patch_fields_by_id or {}).get(tid),
                )
                groups.setdefault(request.fields, []).append(request)
            for requests in groups.values():
                try:
                    receipts = execute(requests)
                except Exception:
                    receipts = requests
                result.extend(receipts, on_chunk_done)
        return result

    async def compensate(
        self, entity: str, *, action: Literal["delete", "patch_null"],
        target_id: str | None = None, target_ids: list[str] | None = None,
        patch_fields: dict[str, Any] | None = None,
    ) -> CompensateBatchResult | CompensationReceipt:
        ids = target_ids if target_ids is not None else [target_id or ""]
        result = await self.compensate_batch(
            entity, action=action, target_ids=ids,
            patch_fields_by_id=dict.fromkeys(ids, patch_fields) if patch_fields else None,
        )
        return result if target_ids is not None else result.receipts[0]

    async def verify_records_exist(self, entity: str, target_ids: list[str]) -> int | None:
        """Count verified destination rows for this run's target_ids via parameterized SQL IN."""
        clean_ids = list(
            dict.fromkeys(str(i) for i in target_ids if i is not None and str(i).strip())
        )
        if not clean_ids:
            return 0
        catalog = self._catalog or await self.discover_schema()
        ent_schema = catalog.entities.get(entity)

        def _count_chunks() -> int | None:
            metadata = MetaData()
            table = Table(entity, metadata, autoload_with=self._engine)
            pk_cols = [c.name for c in table.primary_key.columns]
            if (
                len(pk_cols) != 1 or not ent_schema
                or not ent_schema.scalar_id_represents(pk_cols[0])
            ):
                return None
            key = table.c[pk_cols[0]]
            field = ent_schema.get_field(key.name)
            convert = identity_converter(field, field)
            if not convert:
                return None
            typed_ids = [convert(tid) for tid in clean_ids]
            if None in typed_ids:
                return None
            found = set()
            with self._engine.connect() as conn:
                for start in range(0, len(typed_ids), 500):
                    chunk = typed_ids[start : start + 500]
                    found.update(str(v) for v in conn.scalars(sa.select(key).where(key.in_(chunk))))
            # A permissive database collation may have selected a different spelling.
            return len(found.intersection(clean_ids))

        return await asyncio.to_thread(_count_chunks)

    def close(self) -> None:
        self._engine.dispose()


def _infer_semantic_hint(col_name: str) -> str | None:
    lowered = col_name.lower()
    if "phone" in lowered or "mobile" in lowered or "tel" in lowered:
        return "phone"
    if "country" in lowered:
        return "country"
    if "email" in lowered or "e_mail" in lowered or lowered.endswith("_mail") or lowered == "mail":
        return "email"
    if lowered.endswith("_at") or "timestamp" in lowered or "created" in lowered:
        return "timestamp"
    return None
