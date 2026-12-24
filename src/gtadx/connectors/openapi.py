"""OpenAPI 3.x REST protocol connector with SSRF-guarded httpx transport."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Callable
from typing import Any, Literal

import httpx
import pyarrow as pa

from gtadx.auth.broker import ConnectionBroker
from gtadx.connectors.base import (
    CompensateBatchResult,
    CredentialExpiredError,
    WriteEffect,
    WriteOperationResult,
    destination_id,
    filter_writable_batch_columns,
    http_create_effect,
    is_idempotent_absent_response,
    is_idempotent_delete_error_code,
)
from gtadx.connectors.http_resilience import (
    request_with_transient_retry,
    send_with_idempotency_fallback,
)
from gtadx.schema.arrow_codec import entity_to_arrow_schema
from gtadx.schema.ir import (
    EntitySchema,
    FieldSchema,
    FieldType,
    ForeignKeyEdge,
    SchemaCatalog,
    SideEffectDescriptor,
)
from gtadx.security.ssrf import create_guarded_async_client


def _openapi_prop_to_field_type(prop: dict[str, Any]) -> FieldType:
    json_type = prop.get("type")
    if json_type is None and "anyOf" in prop:
        non_null = [t for t in prop["anyOf"] if t.get("type") != "null"]
        if non_null:
            prop = {**prop, **non_null[0]}
            json_type = prop.get("type")

    fmt = prop.get("format", "")
    if json_type == "integer":
        return FieldType.INT64
    if json_type == "number":
        return FieldType.FLOAT64
    if json_type == "boolean":
        return FieldType.BOOLEAN
    if json_type == "string":
        if fmt == "date-time":
            return FieldType.TIMESTAMP_UTC
        if fmt == "date":
            return FieldType.DATE
        if fmt in {"byte", "binary"}:
            return FieldType.BINARY
        return FieldType.STRING
    if json_type in {"object", "array"}:
        return FieldType.JSON
    return FieldType.STRING


def _is_nullable(prop: dict[str, Any], name: str, required: set[str]) -> bool:
    if prop.get("nullable") is True:
        return True
    if "anyOf" in prop and any(t.get("type") == "null" for t in prop["anyOf"]):
        return True
    return name not in required


class OpenAPIConnector:
    """Universal OpenAPI 3.x REST connector enforcing SSRF checks and auth brokering."""

    def __init__(
        self,
        base_url: str,
        *,
        openapi_path: str = "/openapi.json",
        system_name: str = "openapi_rest",
        allow_private_network: bool = False,
        auth_profile: str | None = None,
        broker: ConnectionBroker | None = None,
        inner_transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.openapi_path = openapi_path
        self.system_name = system_name
        self.allow_private_network = allow_private_network
        self.auth_profile = auth_profile
        self.broker = broker
        self._client = create_guarded_async_client(
            base_url=self.base_url,
            allow_private_network=allow_private_network,
            inner_transport=inner_transport,
        )
        self._token_client = create_guarded_async_client(
            base_url="",
            allow_private_network=allow_private_network,
            inner_transport=inner_transport,
            follow_redirects=False,
            validate_base_url=False,
        )
        self._catalog: SchemaCatalog | None = None
        self._entity_paths: dict[str, str] = {}
        self._raw_spec: dict[str, Any] = {}
        self._supports_idempotency_key: bool = True

    async def _auth_headers(self) -> dict[str, str]:
        if self.broker is not None and self.auth_profile is not None:
            return await self.broker.get_auth_headers(self.auth_profile, self._token_client)
        return {}

    async def _request(
        self,
        method: str,
        url: str,
        *,
        headers: dict[str, str] | None = None,
        **kwargs: Any,
    ) -> httpx.Response:
        return await request_with_transient_retry(
            self._client,
            method,
            url,
            broker=self.broker,
            auth_profile=self.auth_profile,
            token_client=self._token_client,
            headers=headers,
            **kwargs,
        )

    async def discover_schema(self) -> SchemaCatalog:
        """Fetch and compile OpenAPI 3.x paths + schemas into Canonical Schema IR."""
        resp = await self._request("GET", self.openapi_path)
        resp.raise_for_status()
        spec = resp.json()
        self._raw_spec = spec

        schemas = spec.get("components", {}).get("schemas", {})
        paths = spec.get("paths", {})
        entities: dict[str, EntitySchema] = {}

        # Map collection routes (/departments, /employees) to their schema references.
        for path, ops in paths.items():
            if "{" in path:
                continue
            post_op = ops.get("post") or ops.get("get")
            if not post_op:
                continue
            entity_name = path.strip("/").split("/")[-1]
            schema_ref = self._extract_schema_name(ops)
            if not schema_ref or schema_ref not in schemas:
                continue
            self._entity_paths[entity_name] = path
            schema_obj = schemas[schema_ref]
            entities[entity_name] = self._compile_entity(
                entity_name=entity_name,
                path=path,
                paths=paths,
                schema_obj=schema_obj,
                spec=spec,
            )

        self._catalog = SchemaCatalog(
            system_name=self.system_name,
            protocol="openapi3",
            entities=entities,
        )
        return self._catalog

    @staticmethod
    def _extract_schema_name(ops: dict[str, Any]) -> str | None:
        post_op = ops.get("post")
        if post_op:
            content = post_op.get("requestBody", {}).get("content", {})
            app_json = content.get("application/json", {})
            ref = app_json.get("schema", {}).get("$ref")
            if ref:
                return str(ref).split("/")[-1]
        get_op = ops.get("get")
        if get_op:
            res_200 = get_op.get("responses", {}).get("200", {})
            app_json = res_200.get("content", {}).get("application/json", {})
            schema = app_json.get("schema", {})
            if "$ref" in schema:
                return str(schema["$ref"]).split("/")[-1]
            items_ref = schema.get("items", {}).get("$ref")
            if items_ref:
                return str(items_ref).split("/")[-1]
        return None

    def _compile_entity(
        self,
        *,
        entity_name: str,
        path: str,
        paths: dict[str, Any],
        schema_obj: dict[str, Any],
        spec: dict[str, Any],
    ) -> EntitySchema:
        props = schema_obj.get("properties", {})
        required = set(schema_obj.get("required", []))
        primary_key = str(schema_obj.get("x-primary-key", "id"))
        natural_keys = list(schema_obj.get("x-natural-keys", []))

        fields: list[FieldSchema] = []
        fk_edges: list[ForeignKeyEdge] = []

        for prop_name, prop_def in props.items():
            is_auto = bool(prop_def.get("x-auto-number", False))
            seq_name = prop_def.get("x-sequence")
            read_only = bool(prop_def.get("readOnly", False)) or is_auto
            nullable = _is_nullable(prop_def, prop_name, required)
            enum_vals = prop_def.get("enum")
            picklist_vals = (
                [str(v) for v in enum_vals if v is not None]
                if isinstance(enum_vals, list)
                else []
            )
            fk_meta = prop_def.get("x-foreign-key")
            ref_targets = (
                [str(fk_meta["target_entity"])]
                if isinstance(fk_meta, dict) and fk_meta.get("target_entity")
                else []
            )
            max_len = prop_def.get("maxLength")
            fields.append(
                FieldSchema(
                    name=prop_name,
                    field_type=_openapi_prop_to_field_type(prop_def),
                    nullable=nullable,
                    is_primary_key=(prop_name == primary_key),
                    is_natural_key=(prop_name in natural_keys),
                    is_auto_number=is_auto,
                    sequence_name=seq_name,
                    read_only=read_only,
                    picklist_values=picklist_vals,
                    restricted_picklist=bool(picklist_vals),
                    is_reference=bool(ref_targets),
                    reference_to=ref_targets,
                    max_length=int(max_len) if isinstance(max_len, int) and max_len > 0 else None,
                    semantic_hint=prop_def.get("x-semantic-hint"),
                )
            )
            if isinstance(fk_meta, dict):
                fk_edges.append(
                    ForeignKeyEdge(
                        source_entity=entity_name,
                        source_field=prop_name,
                        target_entity=str(fk_meta["target_entity"]),
                        target_field=str(fk_meta.get("target_field", "id")),
                        nullable=nullable,
                    )
                )

        for fk_meta in schema_obj.get("x-foreign-keys", []):
            fld = str(fk_meta["field"])
            fld_obj = next((f for f in fields if f.name == fld), None)
            fk_edges.append(
                ForeignKeyEdge(
                    source_entity=entity_name,
                    source_field=fld,
                    target_entity=str(fk_meta["target_entity"]),
                    target_field=str(fk_meta.get("target_field", "id")),
                    nullable=bool(fk_meta.get("nullable", fld_obj.nullable if fld_obj else True)),
                )
            )

        # Also check response schema for read-only auto-number fields (e.g. GET / Output model).
        get_op = paths.get(path, {}).get("get", {})
        resp_schema_ref = (
            get_op.get("responses", {})
            .get("200", {})
            .get("content", {})
            .get("application/json", {})
            .get("schema", {})
            .get("items", {})
            .get("$ref")
        )
        if resp_schema_ref:
            out_name = str(resp_schema_ref).split("/")[-1]
            out_props = spec.get("components", {}).get("schemas", {}).get(out_name, {}).get(
                "properties", {}
            )
            existing_names = {f.name for f in fields}
            for prop_name, prop_def in out_props.items():
                if prop_name not in existing_names:
                    is_auto = bool(prop_def.get("x-auto-number", False))
                    fields.append(
                        FieldSchema(
                            name=prop_name,
                            field_type=_openapi_prop_to_field_type(prop_def),
                            nullable=True,
                            is_primary_key=(prop_name == primary_key),
                            is_auto_number=is_auto,
                            sequence_name=prop_def.get("x-sequence"),
                            read_only=bool(prop_def.get("readOnly", False)) or is_auto,
                            semantic_hint=prop_def.get("x-semantic-hint"),
                        )
                    )

        side_effects: list[SideEffectDescriptor] = []
        for eff in schema_obj.get("x-side-effects", []):
            side_effects.append(SideEffectDescriptor(entity=entity_name, **eff))

        item_path = f"{path}/{{{primary_key}}}"
        item_ops = paths.get(item_path, {})
        # Fallback: match any single-param subpath under `path`.
        if not item_ops:
            for p_key, p_ops in paths.items():
                if p_key.startswith(f"{path}/{{"):
                    item_ops = p_ops
                    break

        return EntitySchema(
            name=entity_name,
            primary_key=primary_key,
            natural_keys=natural_keys,
            fields=fields,
            foreign_keys=fk_edges,
            side_effects=side_effects,
            supports_patch="patch" in item_ops,
            supports_delete="delete" in item_ops,
        )

    async def inspect_side_effects(self) -> list[SideEffectDescriptor]:
        """Return target triggers/flows/rules/webhooks advertised in OpenAPI metadata."""
        catalog = self._catalog or await self.discover_schema()
        effects: list[SideEffectDescriptor] = []
        for entity in catalog.entities.values():
            effects.extend(entity.side_effects)
        for eff in self._raw_spec.get("x-gtadx-side-effects", []):
            effects.append(SideEffectDescriptor(**eff))
        return effects

    async def read_batches(
        self,
        entity: str,
        *,
        batch_size: int = 1000,
        max_rows: int | None = None,
    ) -> AsyncIterator[pa.Table]:
        """Read records from GET /{entity} and yield Arrow Table chunks (optionally bounded)."""
        catalog = self._catalog or await self.discover_schema()
        path = self._entity_paths.get(entity, f"/{entity}")
        resp = await self._request("GET", path)
        resp.raise_for_status()
        payload = resp.json()
        records = payload.get("items", payload) if isinstance(payload, dict) else payload
        if not records:
            return
        if max_rows is not None:
            records = records[: max(1, int(max_rows))]
        arrow_schema = entity_to_arrow_schema(catalog.entities[entity])
        col_names = set(arrow_schema.names)
        for i in range(0, len(records), batch_size):
            chunk = records[i : i + batch_size]
            # Restrict keys to known schema fields to build clean Arrow table.
            normalized_chunk = [{k: row.get(k) for k in col_names} for row in chunk]
            yield pa.Table.from_pylist(normalized_chunk, schema=arrow_schema)

    async def write_batch(
        self,
        entity: str,
        batch: pa.Table,
        *,
        mode: Literal["insert", "patch"],
        id_field: str = "id",
        source_id_field: str = "__source_id",
        idempotency_key: str | None = None,
    ) -> list[WriteOperationResult]:
        """Execute POST (insert) or PATCH (deferred FK update) per record."""
        if self._catalog is None:
            await self.discover_schema()
        ent_schema = self._catalog.entities.get(entity) if self._catalog else None
        filtered = filter_writable_batch_columns(
            batch,
            mode=mode,
            entity_schema=ent_schema,
            id_field=id_field,
            source_id_field=source_id_field,
        )
        path = self._entity_paths.get(entity, f"/{entity}")
        results: list[WriteOperationResult] = []
        for idx, row in enumerate(filtered.to_pylist()):
            src_id = str(row.pop(source_id_field, ""))
            if mode == "insert":
                row_idem = f"{idempotency_key}:{idx}" if idempotency_key else None
                try:
                    resp = await send_with_idempotency_fallback(
                        self,
                        idempotency_key=row_idem,
                        send_fn=lambda hdrs, body=row: self._request(
                            "POST", path, json=body, headers=hdrs or None
                        ),
                    )
                except CredentialExpiredError as exc:
                    if (
                        idx == 0
                        and exc.status_code == 401
                        and source_id_field in filtered.column_names
                    ):
                        # First POST refused, later rows have not been submitted.
                        ids = filtered.column(source_id_field).to_pylist()
                        exc.confirmed_rejected_ids = tuple(map(str, ids))
                    raise
                if 200 <= resp.status_code < 300:
                    data = resp.json() if resp.content and resp.status_code in {200, 201} else {}
                    minted = data.get(id_field) if isinstance(data, dict) else None
                    results.append(
                        WriteOperationResult(
                            source_id=src_id,
                            target_id=destination_id(minted),
                            status_code=resp.status_code,
                            effect=http_create_effect(resp.status_code, minted),
                            status="SUCCEEDED",
                            created_payload=data if isinstance(data, dict) else {},
                        )
                    )
                else:
                    results.append(
                        WriteOperationResult(
                            source_id=src_id,
                            status="REJECTED",
                            status_code=resp.status_code,
                            error=f"HTTP {resp.status_code}: {resp.text}",
                        )
                    )
            else:
                target_id = str(row.pop(id_field))
                resp = await self._request("PATCH", f"{path}/{target_id}", json=row)
                if resp.status_code in {200, 204}:
                    results.append(
                        WriteOperationResult(
                            source_id=src_id,
                            target_id=target_id,
                            status="SUCCEEDED",
                            effect=WriteEffect.UPDATED,
                            created_payload=row,
                        )
                    )
                else:
                    results.append(
                        WriteOperationResult(
                            source_id=src_id,
                            target_id=target_id,
                            status="REJECTED",
                            status_code=resp.status_code,
                            error=f"HTTP {resp.status_code}: {resp.text}",
                        )
                    )
        return results

    async def verify_records_exist(self, entity: str, target_ids: list[str]) -> int:
        """Verify how many of this run's target_ids exist on the OpenAPI collection."""
        clean_ids = list(
            dict.fromkeys(str(i).strip() for i in target_ids if i is not None and str(i).strip())
        )
        if not clean_ids:
            return 0
        catalog = self._catalog or await self.discover_schema()
        ent_schema = catalog.entities.get(entity)
        pk_name = ent_schema.primary_key if ent_schema is not None else "id"
        wanted_set = set(clean_ids)
        found_ids: set[str] = set()
        async for batch in self.read_batches(entity, batch_size=2000):
            if pk_name not in batch.column_names:
                continue
            for val in batch.column(pk_name).to_pylist():
                if val is not None:
                    s_val = str(val).strip()
                    if s_val in wanted_set:
                        found_ids.add(s_val)
            if len(found_ids) >= len(wanted_set):
                break
        return len(found_ids)

    async def _compensate_one(
        self,
        path: str,
        *,
        action: Literal["delete", "patch_null"],
        target_id: str,
        patch_fields: dict[str, Any] | None = None,
    ) -> None:
        if action == "patch_null" and patch_fields:
            null_body = dict.fromkeys(patch_fields, None)
            resp = await self._request("PATCH", f"{path}/{target_id}", json=null_body)
            if not is_idempotent_absent_response(resp.status_code, resp.text):
                resp.raise_for_status()
        elif action == "delete":
            resp = await self._request("DELETE", f"{path}/{target_id}")
            if not is_idempotent_absent_response(resp.status_code, resp.text):
                resp.raise_for_status()

    async def compensate_batch(
        self,
        entity: str,
        *,
        action: Literal["delete", "patch_null"],
        target_ids: list[str],
        patch_fields_by_id: dict[str, dict[str, Any]] | None = None,
        on_chunk_done: Callable[[list[str], dict[str, str]], None] | None = None,
        concurrency: int = 8,
    ) -> CompensateBatchResult:
        """Delete/unpatch OpenAPI records with bounded concurrency and idempotent 404 handling."""
        clean_ids = list(dict.fromkeys(str(i) for i in target_ids if str(i)))
        if not clean_ids:
            return CompensateBatchResult()
        if self._catalog is None:
            await self.discover_schema()
        path = self._entity_paths.get(entity, f"/{entity}")

        sem = asyncio.Semaphore(max(1, concurrency))
        succeeded_ids: list[str] = []
        failed_errors: dict[str, str] = {}

        async def _one(tid: str) -> tuple[str, str | None]:
            async with sem:
                try:
                    await self._compensate_one(
                        path,
                        action=action,
                        target_id=tid,
                        patch_fields=(
                            patch_fields_by_id.get(tid) if patch_fields_by_id else None
                        ),
                    )
                    return tid, None
                except Exception as exc:
                    err_txt = str(exc)
                    if is_idempotent_delete_error_code(err_txt):
                        return tid, None
                    return tid, err_txt

        for start in range(0, len(clean_ids), 100):
            slice_ids = clean_ids[start : start + 100]
            outcomes = await asyncio.gather(*(_one(tid) for tid in slice_ids))
            chunk_ok: list[str] = []
            chunk_err: dict[str, str] = {}
            for tid, err in outcomes:
                if err is None:
                    chunk_ok.append(tid)
                    succeeded_ids.append(tid)
                else:
                    chunk_err[tid] = err
                    failed_errors[tid] = err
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
        """Undo prior write(s) via PATCH-null or DELETE idempotently."""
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
        if self._catalog is None:
            await self.discover_schema()
        path = self._entity_paths.get(entity, f"/{entity}")
        await self._compensate_one(
            path,
            action=action,
            target_id=target_id,
            patch_fields=patch_fields,
        )
        return None

    async def aclose(self) -> None:
        await self._client.aclose()
        await self._token_client.aclose()
