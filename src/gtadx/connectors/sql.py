"""SQLAlchemy-based universal SQL relational connector."""

from __future__ import annotations

import asyncio
import re
import sqlite3
from collections.abc import AsyncIterator, Callable
from datetime import date, datetime
from typing import Any, Literal

import pyarrow as pa
import sqlalchemy as sa
from sqlalchemy import MetaData, Table, create_engine, inspect, text

from gtadx.connectors.base import (
    CompensateBatchResult,
    WriteEffect,
    WriteEvidence,
    WriteOperationResult,
    destination_id,
    filter_writable_batch_columns,
    uncertain_write,
)
from gtadx.schema.arrow_codec import entity_to_arrow_schema, source_records
from gtadx.schema.ir import (
    EntitySchema,
    FieldSchema,
    FieldType,
    ForeignKeyEdge,
    SchemaCatalog,
    SideEffectDescriptor,
)
from gtadx.security.ssrf import normalize_sql_uri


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

    async def discover_schema(self) -> SchemaCatalog:
        """Reflect tables, columns, primary keys, foreign keys, and auto-increment fields."""
        insp = inspect(self._engine)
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

            for col in insp.get_columns(table_name):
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

    async def compensate_batch(
        self,
        entity: str,
        *,
        action: Literal["delete", "patch_null"],
        target_ids: list[str],
        patch_fields_by_id: dict[str, dict[str, Any]] | None = None,
        on_chunk_done: Callable[[list[str], dict[str, str]], None] | None = None,
    ) -> CompensateBatchResult:
        """Delete or unpatch SQL rows in parameterized IN chunks (<= 500 IDs/chunk)."""
        clean_ids = list(dict.fromkeys(str(i) for i in target_ids if str(i)))
        if not clean_ids:
            return CompensateBatchResult()

        metadata = MetaData()
        table = Table(entity, metadata, autoload_with=self._engine)
        pk_cols = [c.name for c in table.primary_key.columns]
        pk_col = pk_cols[0] if pk_cols else "id"
        is_int_pk = isinstance(
            table.c[pk_col].type, (sa.Integer, sa.BigInteger, sa.SmallInteger)
        )

        def _coerce_id(raw: str) -> tuple[bool, Any]:
            if is_int_pk:
                try:
                    return True, int(raw)
                except ValueError:
                    return False, raw
            return True, raw

        succeeded_ids: list[str] = []
        failed_errors: dict[str, str] = {}
        chunk_size = 500

        if action == "delete":
            for start in range(0, len(clean_ids), chunk_size):
                raw_chunk = clean_ids[start : start + chunk_size]
                typed_chunk: list[Any] = []
                for rid in raw_chunk:
                    valid, val = _coerce_id(rid)
                    if valid:
                        typed_chunk.append(val)
                chunk_ok: list[str] = []
                chunk_err: dict[str, str] = {}
                try:
                    if typed_chunk:
                        with self._engine.begin() as conn:
                            conn.execute(table.delete().where(table.c[pk_col].in_(typed_chunk)))
                    # 0 rows deleted is idempotent success (already absent in destination)
                    chunk_ok = list(raw_chunk)
                except Exception as exc:
                    err_txt = str(exc)
                    chunk_err = {rid: err_txt for rid in raw_chunk}
                succeeded_ids.extend(chunk_ok)
                failed_errors.update(chunk_err)
                if on_chunk_done is not None:
                    on_chunk_done(chunk_ok, chunk_err)
        elif action == "patch_null":
            grouped: dict[tuple[str, ...], list[str]] = {}
            for rid in clean_ids:
                pf = (patch_fields_by_id or {}).get(rid) or {}
                if not pf:
                    succeeded_ids.append(rid)
                    continue
                grouped.setdefault(tuple(sorted(pf.keys())), []).append(rid)
            for cols_key, group_ids in grouped.items():
                null_updates = dict.fromkeys(cols_key, None)
                for start in range(0, len(group_ids), chunk_size):
                    raw_chunk = group_ids[start : start + chunk_size]
                    typed_chunk = []
                    for rid in raw_chunk:
                        valid, val = _coerce_id(rid)
                        if valid:
                            typed_chunk.append(val)
                    chunk_ok = []
                    chunk_err = {}
                    try:
                        if typed_chunk:
                            with self._engine.begin() as conn:
                                conn.execute(
                                    table.update()
                                    .where(table.c[pk_col].in_(typed_chunk))
                                    .values(**null_updates)
                                )
                        chunk_ok = list(raw_chunk)
                    except Exception as exc:
                        err_txt = str(exc)
                        chunk_err = {rid: err_txt for rid in raw_chunk}
                    succeeded_ids.extend(chunk_ok)
                    failed_errors.update(chunk_err)
                    if on_chunk_done is not None:
                        on_chunk_done(chunk_ok, chunk_err)

        return CompensateBatchResult(succeeded_ids=succeeded_ids, failed_errors=failed_errors)

    async def compensate(
        self,
        entity: str,
        *,
        action: Literal["delete", "patch_null"],
        target_id: str | None = None,
        target_ids: list[str] | None = None,
        patch_fields: dict[str, Any] | None = None,
    ) -> CompensateBatchResult | None:
        """Delete inserted SQL row(s) or null out cyclic FK columns idempotently."""
        if target_ids is not None:
            return await self.compensate_batch(
                entity,
                action=action,
                target_ids=target_ids,
                patch_fields_by_id=(
                    {str(tid): patch_fields for tid in target_ids} if patch_fields else None
                ),
            )
        if target_id is None:
            return None
        res = await self.compensate_batch(
            entity,
            action=action,
            target_ids=[target_id],
            patch_fields_by_id=({target_id: patch_fields} if patch_fields else None),
        )
        if res.failed_errors:
            raise RuntimeError(next(iter(res.failed_errors.values())))
        return None

    async def verify_records_exist(self, entity: str, target_ids: list[str]) -> int:
        """Count verified destination rows for this run's target_ids via parameterized SQL IN."""
        clean_ids = list(
            dict.fromkeys(str(i).strip() for i in target_ids if i is not None and str(i).strip())
        )
        if not clean_ids:
            return 0
        catalog = self._catalog or await self.discover_schema()
        ent_schema = catalog.entities.get(entity)

        def _count_chunks() -> int:
            metadata = MetaData()
            table = Table(entity, metadata, autoload_with=self._engine)
            pk_cols = [c.name for c in table.primary_key.columns]
            pk_col = pk_cols[0] if pk_cols else (ent_schema.primary_key if ent_schema else "id")
            if pk_col not in table.c:
                return 0
            pk_field = ent_schema.get_field(pk_col) if ent_schema is not None else None
            is_int_pk = pk_field is not None and pk_field.field_type == FieldType.INT64
            typed_ids: list[Any] = []
            for raw_id in clean_ids:
                if is_int_pk:
                    try:
                        typed_ids.append(int(raw_id))
                        continue
                    except ValueError:
                        pass
                typed_ids.append(raw_id)

            total = 0
            with self._engine.connect() as conn:
                for start in range(0, len(typed_ids), 500):
                    chunk = typed_ids[start : start + 500]
                    stmt = (
                        sa.select(sa.func.count())
                        .select_from(table)
                        .where(table.c[pk_col].in_(chunk))
                    )
                    cnt = conn.execute(stmt).scalar()
                    total += int(cnt or 0)
            return total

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
