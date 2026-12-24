"""Declarative YAML connector spec supporting REST CRUD, Arazzo chains, and Async Bulk Jobs."""

from __future__ import annotations

import asyncio
import csv
import io
import json
import math
import re
import urllib.parse
from collections import Counter, deque
from collections.abc import AsyncIterator, Awaitable, Callable
from datetime import UTC, date, datetime
from typing import Any, Literal

import httpx
import jmespath
import pyarrow as pa
import yaml
from pydantic import BaseModel, Field

from gtadx.auth.broker import ConnectionBroker
from gtadx.connectors.base import (
    BatchRetryableError,
    BulkJobFailedError,
    CompensateBatchResult,
    CredentialExpiredError,
    WriteEffect,
    WriteOperationResult,
    filter_writable_batch_columns,
    http_create_effect,
    is_idempotent_absent_response,
    is_idempotent_delete_error_code,
)
from gtadx.connectors.http_resilience import (
    request_with_transient_retry,
    send_with_idempotency_fallback,
)
from gtadx.connectors.probe import DISCOVERY_TIMEOUT
from gtadx.schema.arrow_codec import entity_to_arrow_schema
from gtadx.schema.ir import (
    EntitySchema,
    FieldSchema,
    FieldType,
    ForeignKeyEdge,
    MappingSpec,
    SchemaCatalog,
    SideEffectDescriptor,
    normalize_field_type,
)
from gtadx.security.ssrf import ResolverFn, create_guarded_async_client

SleepFn = Callable[[float], Awaitable[None]]

_BULK_JOB_MAX_ROWS = 10_000
_BULK_JOB_MAX_BYTES = 50 * 1024 * 1024


class EndpointOpSpec(BaseModel):
    """Declarative HTTP endpoint template with JMESPath extraction."""

    method: Literal["GET", "POST", "PUT", "PATCH", "DELETE"] = "GET"
    path: str
    query_param: str | None = None
    query_template: str | None = None
    items_jmespath: str = "@"
    next_cursor_jmespath: str | None = None
    next_url_jmespath: str | None = None
    cursor_param: str = "cursor"
    id_jmespath: str = "id"
    created_jmespath: str | None = None
    depends_on: list[str] = Field(default_factory=list)


class AsyncBulkJobSpec(BaseModel):
    """Declarative multi-step Async Bulk Job (Salesforce Bulk 2.0 / Workday / Snowflake)."""

    create_job_path: str
    create_job_method: Literal["POST", "PUT"] = "POST"
    create_job_body: dict[str, Any] = Field(default_factory=dict)
    job_id_jmespath: str = "id"
    upload_path_template: str
    upload_method: Literal["PUT", "POST"] = "PUT"
    upload_format: Literal["csv", "ndjson", "json"] = "csv"
    close_path_template: str
    close_method: Literal["PATCH", "POST", "PUT"] = "PATCH"
    close_body: dict[str, Any] = Field(default_factory=lambda: {"state": "UploadComplete"})
    poll_path_template: str
    status_jmespath: str = "state"
    complete_statuses: list[str] = Field(default_factory=lambda: ["JobComplete", "COMPLETED"])
    failed_statuses: list[str] = Field(default_factory=lambda: ["Failed", "Aborted", "FAILED"])
    succeeded_results_path_template: str
    failed_results_path_template: str
    result_format: Literal["csv", "json"] = "csv"
    result_id_field: str = "sf__Id"
    result_created_field: str | None = None
    result_error_field: str = "sf__Error"
    poll_interval_seconds: float = 0.2
    max_poll_attempts: int = 20


class CompositeGraphSpec(BaseModel):
    """Declarative atomic multi-entity graph endpoint (e.g. Salesforce Composite Graph)."""

    path: str
    max_subrequests: int = 500
    reference_prefix: str = "ref_"


class MetadataDiscoverySpec(BaseModel):
    """Declarative live REST catalog & per-entity describe discovery config."""

    list_path: str
    objects_jmespath: str = "sobjects"
    object_name_field: str = "name"
    describe_path_template: str | None = None
    fields_jmespath: str = "fields"
    field_name_field: str = "name"
    field_type_field: str = "type"
    lazy_describe: bool = True
    max_entities: int = 5000
    max_described_entities: int = 25
    max_concurrent_describes: int = 8
    priority_entities: list[str] = Field(default_factory=list)


class BatchDeleteSpec(BaseModel):
    """Declarative batch delete endpoint (e.g. Salesforce Composite sObjects DELETE)."""

    method: Literal["DELETE", "POST"] = "DELETE"
    path: str
    ids_param: str = "ids"
    chunk_size: int = 200
    extra_params: dict[str, str] = Field(default_factory=dict)


class YAMLEntitySpec(BaseModel):
    """Declarative schema & endpoint definition for a single entity."""

    name: str = ""
    primary_key: str = "id"
    external_id_field: str | None = None
    soft_delete_field: str | None = None
    fields: list[FieldSchema] = Field(default_factory=list)
    foreign_keys: list[ForeignKeyEdge] = Field(default_factory=list)
    read: EndpointOpSpec | None = None
    insert: EndpointOpSpec | None = None
    patch: EndpointOpSpec | None = None
    upsert: EndpointOpSpec | None = None
    delete: EndpointOpSpec | None = None
    batch_delete: BatchDeleteSpec | None = None
    async_bulk_job: AsyncBulkJobSpec | None = None
    soft_delete_probe: EndpointOpSpec | None = None


class YAMLConnectorSpec(BaseModel):
    """Compile-once declarative YAML adapter executing with zero runtime LLM calls."""

    version: str = "1.0"
    system_name: str
    base_url: str
    auth_profile: str | None = None
    allow_private_network: bool = False
    supports_idempotency_key: bool = False
    probe_paths: list[str] = Field(default_factory=list)
    metadata_discovery: MetadataDiscoverySpec | None = None
    side_effects_probe: EndpointOpSpec | None = None
    default_entity: YAMLEntitySpec | None = None
    composite_graph: CompositeGraphSpec | None = None
    entities: dict[str, YAMLEntitySpec]

    @classmethod
    def from_yaml(cls, raw_yaml: str) -> YAMLConnectorSpec:
        return cls.model_validate(yaml.safe_load(raw_yaml))

    def to_yaml(self) -> str:
        return yaml.safe_dump(self.model_dump(mode="json"), sort_keys=False)

    def compile_expressions(self) -> None:
        """Validate all JMESPath expressions at compile time."""
        if self.metadata_discovery is not None:
            jmespath.compile(self.metadata_discovery.objects_jmespath)
            jmespath.compile(self.metadata_discovery.fields_jmespath)
        if self.side_effects_probe is not None:
            jmespath.compile(self.side_effects_probe.items_jmespath)
            jmespath.compile(self.side_effects_probe.id_jmespath)
        all_specs = list(self.entities.values())
        if self.default_entity is not None:
            all_specs.append(self.default_entity)
        for ent in all_specs:
            for op in (
                ent.read,
                ent.insert,
                ent.patch,
                ent.upsert,
                ent.delete,
                ent.soft_delete_probe,
            ):
                if op is not None:
                    jmespath.compile(op.items_jmespath)
                    jmespath.compile(op.id_jmespath)
                    if op.created_jmespath:
                        jmespath.compile(op.created_jmespath)
                    if op.next_cursor_jmespath:
                        jmespath.compile(op.next_cursor_jmespath)
                    if op.next_url_jmespath:
                        jmespath.compile(op.next_url_jmespath)
            if ent.async_bulk_job is not None:
                jmespath.compile(ent.async_bulk_job.job_id_jmespath)
                jmespath.compile(ent.async_bulk_job.status_jmespath)


YAMLProfileSpec = YAMLConnectorSpec


class YAMLSpecConnector:
    """Deterministic connector executing declarative YAMLConnectorSpecs."""

    def __init__(
        self,
        spec: YAMLConnectorSpec,
        *,
        broker: ConnectionBroker | None = None,
        inner_transport: httpx.AsyncBaseTransport | None = None,
        resolver: ResolverFn | None = None,
        sleep_fn: SleepFn = asyncio.sleep,
    ) -> None:
        self.spec = spec
        self.spec.compile_expressions()
        self.broker = broker
        self._sleep = sleep_fn
        self._client = create_guarded_async_client(
            base_url=spec.base_url.rstrip("/"),
            allow_private_network=spec.allow_private_network,
            inner_transport=inner_transport,
            resolver=resolver,
            timeout=DISCOVERY_TIMEOUT,
        )
        self._token_client = create_guarded_async_client(
            base_url="",
            allow_private_network=spec.allow_private_network,
            inner_transport=inner_transport,
            resolver=resolver,
            follow_redirects=False,
            validate_base_url=False,
            timeout=DISCOVERY_TIMEOUT,
        )
        self._catalog: SchemaCatalog | None = None
        self._catalog_seeded: bool = False
        self._object_meta: dict[str, dict[str, Any]] = {}
        self._described_cache: dict[str, EntitySchema] = {}
        self._supports_idempotency_key: bool = bool(spec.supports_idempotency_key)

    def seed_catalog(self, catalog: SchemaCatalog) -> None:
        """Pre-seed a hydrated SchemaCatalog (avoids re-running discovery/describe HTTP calls)."""
        self._catalog = catalog.model_copy(deep=True)
        self._catalog_seeded = True
        for name, ent in self._catalog.entities.items():
            if ent.is_described:
                self._described_cache[name] = ent.model_copy(deep=True)

    def _resolve_entity_spec(self, entity: str) -> YAMLEntitySpec:
        """Resolve an entity's endpoint specs from explicit YAML entities or default_entity."""
        static_spec = self.spec.entities.get(entity)
        tmpl = self.spec.default_entity
        if static_spec is None and tmpl is None:
            raise KeyError(f"Unknown entity {entity!r} in YAMLSpecConnector")

        cat_ent = self._catalog.entities.get(entity) if self._catalog is not None else None
        base = static_spec or tmpl
        assert base is not None
        pk = cat_ent.primary_key if cat_ent is not None else base.primary_key
        ext_id = (
            cat_ent.external_id_field
            if cat_ent is not None
            else base.external_id_field
        )
        return YAMLEntitySpec(
            name=entity,
            primary_key=pk,
            external_id_field=ext_id,
            soft_delete_field=(
                (static_spec.soft_delete_field if static_spec else None)
                or (tmpl.soft_delete_field if tmpl else None)
            ),
            fields=list(cat_ent.fields) if cat_ent is not None else list(base.fields),
            foreign_keys=(
                list(cat_ent.foreign_keys) if cat_ent is not None else list(base.foreign_keys)
            ),
            read=(static_spec.read if static_spec else None) or (tmpl.read if tmpl else None),
            insert=(static_spec.insert if static_spec else None) or (tmpl.insert if tmpl else None),
            patch=(static_spec.patch if static_spec else None) or (tmpl.patch if tmpl else None),
            upsert=(static_spec.upsert if static_spec else None) or (tmpl.upsert if tmpl else None),
            delete=(static_spec.delete if static_spec else None) or (tmpl.delete if tmpl else None),
            batch_delete=(
                (static_spec.batch_delete if static_spec else None)
                or (tmpl.batch_delete if tmpl else None)
            ),
            async_bulk_job=(
                (static_spec.async_bulk_job if static_spec else None)
                or (tmpl.async_bulk_job if tmpl else None)
            ),
            soft_delete_probe=(
                (static_spec.soft_delete_probe if static_spec else None)
                or (tmpl.soft_delete_probe if tmpl else None)
            ),
        )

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
            auth_profile=self.spec.auth_profile,
            token_client=self._token_client,
            headers=headers,
            sleep_fn=self._sleep,
            **kwargs,
        )

    @property
    def supports_atomic_graph(self) -> bool:
        return self.spec.composite_graph is not None

    async def write_atomic_graph_cluster(
        self,
        cluster_entities: list[str],
        cluster_batches: dict[str, pa.Table],
        *,
        target_catalog: SchemaCatalog,
        mapping: MappingSpec,
    ) -> dict[str, list[WriteOperationResult]]:
        """Execute required-cycle entities via declarative Composite Graph @{ref.id} refs."""
        cg = self.spec.composite_graph
        if cg is None:
            raise RuntimeError("YAMLConnectorSpec lacks composite_graph configuration")

        rows_by_ent = {
            ent: tbl.to_pylist() for ent, tbl in cluster_batches.items()
        }
        ref_lookup: dict[tuple[str, str], str] = {}
        composite_reqs: list[dict[str, Any]] = []
        meta_by_ref: dict[str, tuple[str, str, str]] = {}

        counter = 0
        for ent in cluster_entities:
            ent_spec = self.spec.entities[ent]
            if ent_spec.insert is None:
                raise ValueError(f"Composite graph entity {ent!r} missing insert path")
            emap = mapping.by_target(ent)
            src_ent = emap.source_entity if emap else ent
            for row in rows_by_ent.get(ent, []):
                counter += 1
                sid = str(row.get("__source_id", ""))
                ref_id = f"{cg.reference_prefix}{ent}_{sid}"
                ref_lookup[(src_ent, sid)] = ref_id
                meta_by_ref[ref_id] = (ent, sid, ent_spec.primary_key)

        for ent in cluster_entities:
            ent_spec = self.spec.entities[ent]
            assert ent_spec.insert is not None
            tgt_schema = target_catalog.entities[ent]
            for row in rows_by_ent.get(ent, []):
                sid = str(row.get("__source_id", ""))
                ref_id = f"{cg.reference_prefix}{ent}_{sid}"
                body = {k: v for k, v in row.items() if k != "__source_id"}
                for fk in tgt_schema.foreign_keys:
                    raw_ref = body.get(fk.source_field)
                    if raw_ref is None:
                        continue
                    parent_map = mapping.by_target(fk.target_entity)
                    parent_src = parent_map.source_entity if parent_map else fk.target_entity
                    parent_ref_id = ref_lookup.get((parent_src, str(raw_ref)))
                    if parent_ref_id is not None:
                        body[fk.source_field] = f"@{{{parent_ref_id}.{fk.target_field}}}"
                composite_reqs.append(
                    {
                        "method": ent_spec.insert.method,
                        "url": ent_spec.insert.path,
                        "referenceId": ref_id,
                        "body": body,
                    }
                )

        resp = await self._request(
            "POST",
            cg.path,
            json={"graphs": [{"graphId": "g0", "compositeRequest": composite_reqs}]},
        )
        resp.raise_for_status()
        payload = resp.json()
        results_by_ent: dict[str, list[WriteOperationResult]] = {e: [] for e in cluster_entities}
        for graph in payload.get("graphs", []):
            if not graph.get("isSuccessful", True):
                err_txt = json.dumps(graph.get("graphResponse", {}), default=str)
                for ref_id, (ent, sid, _) in meta_by_ref.items():
                    results_by_ent[ent].append(
                        WriteOperationResult(
                            source_id=sid,
                            status="REJECTED",
                            status_code=422,
                            error=f"Composite graph rollback ({ref_id}): {err_txt}",
                        )
                    )
                continue
            for item in graph.get("graphResponse", {}).get("compositeResponse", []):
                ref_id = str(item.get("referenceId", ""))
                ent, sid, pk = meta_by_ref[ref_id]
                sc = int(item.get("httpStatusCode", 200))
                body = item.get("body") or {}
                if 200 <= sc < 300:
                    minted = body.get(pk, body.get("id"))
                    results_by_ent[ent].append(
                        WriteOperationResult(
                            source_id=sid,
                            target_id=str(minted) if minted is not None else sid,
                            effect=http_create_effect(sc, minted),
                            status="SUCCEEDED",
                            status_code=sc,
                            created_payload=body if isinstance(body, dict) else {},
                        )
                    )
                else:
                    results_by_ent[ent].append(
                        WriteOperationResult(
                            source_id=sid,
                            status="REJECTED",
                            status_code=sc,
                            error=json.dumps(body, default=str),
                        )
                    )
        return results_by_ent

    async def _auth_headers(self) -> dict[str, str]:
        if self.broker is not None and self.spec.auth_profile is not None:
            return await self.broker.get_auth_headers(self.spec.auth_profile, self._token_client)
        return {}

    async def discover_schema(self) -> SchemaCatalog:
        if self._catalog_seeded and self._catalog is not None:
            return self._catalog
        entities: dict[str, EntitySchema] = {}
        default_ent = self.spec.default_entity
        for name, ent in self.spec.entities.items():
            entities[name] = EntitySchema(
                name=name,
                primary_key=ent.primary_key,
                external_id_field=ent.external_id_field,
                soft_delete_field=ent.soft_delete_field,
                fields=ent.fields,
                foreign_keys=ent.foreign_keys,
                supports_patch=(
                    ent.patch is not None
                    or (default_ent is not None and default_ent.patch is not None)
                ),
                supports_delete=(
                    ent.delete is not None
                    or (default_ent is not None and default_ent.delete is not None)
                ),
                supports_upsert=(ent.upsert is not None or ent.async_bulk_job is not None),
                is_described=True,
            )
        ordered_names: list[str] = []
        if self.spec.metadata_discovery is not None:
            entities, ordered_names = await self._discover_live_catalog_list(
                md=self.spec.metadata_discovery,
                static_entities=entities,
            )
        for name, cached_ent in self._described_cache.items():
            if name in entities:
                entities[name] = cached_ent.model_copy(deep=True)
        self._catalog = SchemaCatalog(
            system_name=self.spec.system_name,
            protocol="yaml_spec",
            entities=entities,
        )
        if (
            self.spec.metadata_discovery is not None
            and not self.spec.metadata_discovery.lazy_describe
            and ordered_names
        ):
            await self.describe_entities(
                ordered_names[: max(0, self.spec.metadata_discovery.max_described_entities)]
            )
        return self._catalog

    async def _discover_live_catalog_list(
        self,
        *,
        md: MetadataDiscoverySpec,
        static_entities: dict[str, EntitySchema],
    ) -> tuple[dict[str, EntitySchema], list[str]]:
        """Phase 1 fast catalog listing (single HTTP request; no eager per-entity describes)."""
        resp = await self._request("GET", md.list_path)
        if resp.status_code == 404:
            return static_entities, []
        if resp.status_code == 401:
            raise CredentialExpiredError(
                "Authentication expired or rejected during metadata discovery.",
                profile_name=self.spec.auth_profile or "",
                status_code=401,
            )
        resp.raise_for_status()
        if _is_html_response(resp):
            raise CredentialExpiredError(
                "Sign-in HTML page returned instead of API metadata.",
                profile_name=self.spec.auth_profile or "",
                status_code=401,
            )
        try:
            payload = resp.json()
        except ValueError:
            return static_entities, []
        if not isinstance(payload, dict):
            return static_entities, []
        raw_objects = jmespath.search(md.objects_jmespath, payload)
        if not isinstance(raw_objects, list) or not raw_objects:
            return static_entities, []

        candidates: list[dict[str, Any]] = []
        for item in raw_objects:
            if not isinstance(item, dict):
                continue
            obj_name = str(item.get(md.object_name_field) or "").strip()
            if obj_name:
                candidates.append(item)
        if not candidates:
            return static_entities, []

        priority_rank = {name.lower(): idx for idx, name in enumerate(md.priority_entities)}
        static_lower = {name.lower() for name in static_entities}
        useful = [
            item
            for item in candidates
            if item.get("queryable", True)
            or item.get("createable", True)
            or str(item.get(md.object_name_field, "")).lower() in priority_rank
            or str(item.get(md.object_name_field, "")).lower() in static_lower
        ]
        pool = useful or candidates
        if len(pool) > md.max_entities:
            non_noise = [
                item
                for item in pool
                if not _is_noise_object_name(str(item.get(md.object_name_field, "")))
                or str(item.get(md.object_name_field, "")).lower() in priority_rank
                or str(item.get(md.object_name_field, "")).lower() in static_lower
            ]
            if non_noise:
                pool = non_noise

        def _sort_key(item: dict[str, Any]) -> tuple[int, int, str]:
            name = str(item.get(md.object_name_field) or "").strip()
            low = name.lower()
            if low in priority_rank:
                return (0, priority_rank[low], low)
            if low in static_lower:
                return (1, 0, low)
            if name.endswith("__c"):
                return (2, 0, low)
            return (3, 0, low)

        ordered = sorted(pool, key=_sort_key)[: max(1, md.max_entities)]
        ordered_names = [str(item[md.object_name_field]).strip() for item in ordered]

        default_patch = (
            self.spec.default_entity is not None and self.spec.default_entity.patch is not None
        )
        default_del = (
            self.spec.default_entity is not None and self.spec.default_entity.delete is not None
        )
        entities: dict[str, EntitySchema] = {}
        self._object_meta.clear()
        for item in ordered:
            obj_name = str(item[md.object_name_field]).strip()
            self._object_meta[obj_name] = item
            is_writable = bool(item.get("createable", True))
            static_ent = static_entities.get(obj_name)
            has_describe = bool(md.describe_path_template)
            if static_ent is not None:
                entities[obj_name] = static_ent.model_copy(
                    deep=True,
                    update={
                        "is_described": not has_describe,
                        "writable": static_ent.writable and is_writable,
                    },
                )
            else:
                entities[obj_name] = EntitySchema(
                    name=obj_name,
                    primary_key=self.spec.default_entity.primary_key
                    if self.spec.default_entity
                    else "Id",
                    fields=[],
                    supports_patch=default_patch or bool(item.get("updateable", False)),
                    supports_delete=default_del or bool(item.get("deletable", False)),
                    supports_upsert=False,
                    is_described=not has_describe,
                    writable=is_writable,
                )
        return entities, ordered_names

    async def describe_entities(self, entity_names: list[str]) -> list[EntitySchema]:
        """Phase 2 lazy discovery: fetch /describe metadata ONLY for requested entities."""
        catalog = self._catalog or await self.discover_schema()
        md = self.spec.metadata_discovery
        targets = [
            name
            for name in dict.fromkeys(entity_names)
            if name in catalog.entities and not catalog.entities[name].is_described
        ]
        if not targets:
            return [catalog.entities[n] for n in entity_names if n in catalog.entities]

        if md is None or not md.describe_path_template:
            updated: list[EntitySchema] = []
            for name in targets:
                described = catalog.entities[name].model_copy(update={"is_described": True})
                catalog.entities[name] = described
                self._described_cache[name] = described.model_copy(deep=True)
                updated.append(described)
            return updated

        sem = asyncio.Semaphore(max(1, md.max_concurrent_describes))
        known_names = set(catalog.entities.keys())

        async def _fetch_describe(obj_name: str) -> tuple[str, dict[str, Any] | None]:
            path = md.describe_path_template.format(object=obj_name)  # type: ignore[union-attr]
            async with sem:
                d_resp = await self._request("GET", path)
                if d_resp.status_code == 401 or _is_html_response(d_resp):
                    raise CredentialExpiredError(
                        "Authentication expired or rejected while reading entity fields.",
                        profile_name=self.spec.auth_profile or "",
                        status_code=401,
                    )
                if d_resp.status_code >= 400:
                    return obj_name, None
                try:
                    data = d_resp.json()
                except ValueError:
                    return obj_name, None
                return obj_name, data if isinstance(data, dict) else None

        described_pairs = await asyncio.wait_for(
            asyncio.gather(*(_fetch_describe(name) for name in targets)),
            timeout=max(20.0, min(60.0, len(targets) * 1.5)),
        )

        hydrated_results: list[EntitySchema] = []
        for obj_name, d_payload in described_pairs:
            prev_ent = catalog.entities[obj_name]
            if not d_payload:
                fallback = prev_ent.model_copy(update={"is_described": True})
                catalog.entities[obj_name] = fallback
                self._described_cache[obj_name] = fallback.model_copy(deep=True)
                hydrated_results.append(fallback)
                continue

            parsed_fields = jmespath.search(md.fields_jmespath, d_payload)
            if not isinstance(parsed_fields, list) or not parsed_fields:
                fallback = prev_ent.model_copy(update={"is_described": True})
                catalog.entities[obj_name] = fallback
                self._described_cache[obj_name] = fallback.model_copy(deep=True)
                hydrated_results.append(fallback)
                continue

            built_fields: list[FieldSchema] = []
            built_fks: list[ForeignKeyEdge] = []
            pk_name = prev_ent.primary_key or "Id"
            ext_id: str | None = None
            has_standard_name = any(
                isinstance(fi, dict)
                and str(fi.get(md.field_name_field) or "").strip() == "Name"
                for fi in parsed_fields
            )
            for f_item in parsed_fields:
                if not isinstance(f_item, dict):
                    continue
                fname = str(f_item.get(md.field_name_field) or "").strip()
                if not fname:
                    continue
                raw_ftype = str(f_item.get(md.field_type_field) or "string").strip()
                ftype = normalize_field_type(raw_ftype)
                low_raw = raw_ftype.lower()
                is_compound = low_raw in {"address", "location", "complexvalue"} or bool(
                    f_item.get("compound", False)
                )
                is_readable = (
                    not is_compound
                    and ftype != FieldType.BINARY
                    and not bool(f_item.get("deprecatedAndHidden", False))
                    and f_item.get("queryable") is not False
                )
                is_pk = fname.lower() == "id" or low_raw == "id"
                is_auto = bool(f_item.get("autoNumber", False))
                is_ext = bool(f_item.get("externalId", False))
                is_calculated = bool(f_item.get("calculated", False))
                createable = bool(f_item.get("createable", True))
                updateable = bool(f_item.get("updateable", createable))
                is_writable = bool(createable and not is_calculated and not is_auto)
                if is_pk:
                    pk_name = fname
                if is_ext and ext_id is None:
                    ext_id = fname

                raw_picklist = f_item.get("picklistValues")
                picklist_vals = (
                    [
                        str(pv.get("value"))
                        for pv in raw_picklist
                        if isinstance(pv, dict) and pv.get("active", True) and pv.get("value")
                    ]
                    if isinstance(raw_picklist, list)
                    else []
                )
                ref_targets_raw = f_item.get("referenceTo")
                ref_to_list = (
                    [str(rt or "").strip() for rt in ref_targets_raw if str(rt or "").strip()]
                    if isinstance(ref_targets_raw, list)
                    else []
                )
                is_reference = low_raw == "reference" or bool(ref_to_list)
                restricted_picklist = bool(f_item.get("restrictedPicklist", False))
                max_len = f_item.get("length")
                raw_prec = (
                    f_item.get("precision")
                    if f_item.get("precision") is not None
                    else f_item.get("digits")
                )
                raw_scale = f_item.get("scale")
                field_group = (
                    "person_extension"
                    if has_standard_name
                    and (
                        fname.endswith("__pc")
                        or (fname.startswith("Person") and fname != "Person")
                    )
                    else None
                )
                built_fields.append(
                    FieldSchema(
                        name=fname,
                        field_type=ftype,
                        nullable=bool(f_item.get("nillable", True)),
                        is_primary_key=is_pk,
                        is_external_id=is_ext,
                        is_auto_number=is_auto,
                        writable=is_writable,
                        updateable=updateable,
                        read_only=(not createable) or is_pk or is_auto or is_calculated,
                        semantic_hint=_infer_semantic_hint(fname, low_raw),
                        picklist_values=picklist_vals,
                        restricted_picklist=restricted_picklist,
                        is_reference=is_reference,
                        reference_to=ref_to_list,
                        max_length=(
                            int(max_len) if isinstance(max_len, int) and max_len > 0 else None
                        ),
                        precision=(
                            int(raw_prec) if isinstance(raw_prec, int) and raw_prec > 0 else None
                        ),
                        scale=(
                            int(raw_scale)
                            if isinstance(raw_scale, int) and raw_scale >= 0
                            else None
                        ),
                        field_group=field_group,
                        readable=is_readable,
                        compound=is_compound,
                    )
                )
                ref_targets = f_item.get("referenceTo")
                if isinstance(ref_targets, list):
                    for ref_target in ref_targets:
                        t_name = str(ref_target or "").strip()
                        if t_name and t_name in known_names:
                            t_pk = catalog.entities[t_name].primary_key or "Id"
                            built_fks.append(
                                ForeignKeyEdge(
                                    source_entity=obj_name,
                                    source_field=fname,
                                    target_entity=t_name,
                                    target_field=t_pk,
                                    nullable=bool(f_item.get("nillable", True)),
                                )
                            )
            obj_meta = self._object_meta.get(obj_name, {})
            new_ent = EntitySchema(
                name=obj_name,
                primary_key=pk_name,
                external_id_field=ext_id,
                soft_delete_field=prev_ent.soft_delete_field,
                fields=built_fields or prev_ent.fields,
                foreign_keys=built_fks,
                supports_patch=prev_ent.supports_patch or bool(obj_meta.get("updateable")),
                supports_delete=prev_ent.supports_delete or bool(obj_meta.get("deletable")),
                supports_upsert=bool(ext_id),
                is_described=True,
                writable=bool(
                    d_payload.get("createable", obj_meta.get("createable", prev_ent.writable))
                ),
            )
            catalog.entities[obj_name] = new_ent
            self._described_cache[obj_name] = new_ent.model_copy(deep=True)
            hydrated_results.append(new_ent)

        return hydrated_results

    async def inspect_side_effects(
        self,
        entities: list[str] | None = None,
    ) -> list[SideEffectDescriptor]:
        probe = self.spec.side_effects_probe
        if probe is None:
            return []
        wanted_list = [e.strip() for e in (entities or []) if e and e.strip()]
        wanted_lower = {e.lower() for e in wanted_list}
        try:
            params: dict[str, str] = {}
            if probe.query_param and probe.query_template:
                query = probe.query_template
                q_low = query.lower()
                if (
                    wanted_list
                    and "entitydefinition.qualifiedapiname" in q_low
                    and "where " in q_low
                    and "qualifiedapiname in" not in q_low
                ):
                    safe_names = [
                        re.sub(r"[^A-Za-z0-9_.]", "", ent)
                        for ent in wanted_list
                    ]
                    safe_names = [s for s in safe_names if s]
                    if safe_names:
                        in_list = ", ".join(f"'{s}'" for s in safe_names)
                        query = f"{query} AND EntityDefinition.QualifiedApiName IN ({in_list})"
                params[probe.query_param] = query
            resp = await self._request(probe.method, probe.path, params=params or None)
            if resp.status_code == 401:
                raise CredentialExpiredError(
                    "Authentication expired while checking destination rules.",
                    profile_name=self.spec.auth_profile or "",
                    status_code=401,
                )
            # Restricted orgs (Tooling/Metadata 403/404/400) degrade cleanly to empty warnings
            if resp.status_code >= 400 or _is_html_response(resp):
                return []
            payload = resp.json()
            items = jmespath.search(probe.items_jmespath, payload) or []
            out: list[SideEffectDescriptor] = []
            for item in items:
                if not isinstance(item, dict):
                    continue
                rule_name = str(
                    item.get("ValidationName")
                    or item.get("Name")
                    or item.get("name")
                    or item.get(probe.id_jmespath)
                    or ""
                ).strip()
                if not rule_name:
                    continue
                ent_def = item.get("EntityDefinition")
                raw_ent = (
                    ent_def.get("QualifiedApiName") or ent_def.get("DeveloperName")
                    if isinstance(ent_def, dict)
                    else None
                )
                ent_name = str(
                    raw_ent
                    or item.get("EntityDefinitionId")
                    or item.get("entity")
                    or item.get("Entity")
                    or "*"
                ).strip()
                if wanted_lower and ent_name != "*" and ent_name.lower() not in wanted_lower:
                    continue
                out.append(
                    SideEffectDescriptor(
                        kind="validation_rule",
                        name=rule_name,
                        entity=ent_name,
                        blocking=False,
                        severity="medium",
                        description=f"Active rule on destination org ({ent_name}): {rule_name}",
                    )
                )
            return out
        except CredentialExpiredError:
            raise
        except Exception:
            return []

    async def read_batches(
        self,
        entity: str,
        *,
        batch_size: int = 1000,
        max_rows: int | None = None,
        columns: list[str] | None = None,
    ) -> AsyncIterator[pa.Table]:
        catalog = self._catalog or await self.discover_schema()
        if entity in catalog.entities and not catalog.entities[entity].is_described:
            await self.describe_entities([entity])
        ent_spec = self._resolve_entity_spec(entity)
        read_op = ent_spec.read
        if read_op is None:
            return
        ent_schema = catalog.entities[entity]
        pk_name = ent_schema.primary_key or "Id"
        all_readable = [
            f.name
            for f in ent_schema.fields
            if f.readable and not f.compound and f.field_type != FieldType.BINARY
        ]
        if pk_name and pk_name not in all_readable:
            all_readable.insert(0, pk_name)
        if not all_readable:
            all_readable = [pk_name]

        if columns:
            readable_set = set(all_readable)
            selected_cols: list[str] = [pk_name] if pk_name in readable_set else []
            for c in columns:
                if c in readable_set and c not in selected_cols:
                    selected_cols.append(c)
            if not selected_cols:
                selected_cols = list(all_readable)
            fields_by_name = {f.name: f for f in ent_schema.fields}
            scoped_fields = [
                fields_by_name.get(c, FieldSchema(name=c, field_type=FieldType.STRING))
                for c in selected_cols
            ]
            arrow_schema = entity_to_arrow_schema(
                ent_schema.model_copy(update={"fields": scoped_fields})
            )
            field_types = {f.name: f.field_type for f in scoped_fields}
        else:
            selected_cols = list(all_readable)
            arrow_schema = entity_to_arrow_schema(ent_schema)
            field_types = {f.name: f.field_type for f in ent_schema.fields}

        cap = max(1, int(max_rows)) if max_rows is not None else None
        path = read_op.path.format(entity=entity)

        def _build_query_str(field_list: list[str], extra_where: str | None = None) -> str:
            assert read_op.query_template is not None
            q = read_op.query_template.format(entity=entity, fields=", ".join(field_list))
            if extra_where:
                if " where " in q.lower():
                    q = f"{q} AND {extra_where}"
                else:
                    q = f"{q} WHERE {extra_where}"
            if cap is not None and " limit " not in q.lower():
                q = f"{q} LIMIT {cap}"
            return q

        def _encoded_url_len(field_list: list[str], extra_where: str | None = None) -> int:
            if not (read_op.query_param and read_op.query_template):
                return len(path)
            q_str = _build_query_str(field_list, extra_where)
            q_enc = urllib.parse.quote(q_str, safe="")
            return len(path) + 1 + len(read_op.query_param) + 1 + len(q_enc)

        max_url_chars = 5500
        if (
            read_op.query_param
            and read_op.query_template
            and len(selected_cols) > 1
            and _encoded_url_len(selected_cols) > max_url_chars
        ):
            non_pk = [c for c in selected_cols if c != pk_name]
            chunks: list[list[str]] = []
            cur_chunk: list[str] = [pk_name]
            for col in non_pk:
                candidate = [*cur_chunk, col]
                if len(cur_chunk) > 1 and _encoded_url_len(candidate) > max_url_chars:
                    chunks.append(cur_chunk)
                    cur_chunk = [pk_name, col]
                else:
                    cur_chunk = candidate
            if cur_chunk:
                chunks.append(cur_chunk)
        else:
            chunks = [selected_cols]

        if len(chunks) == 1:
            cursor: str | None = None
            next_url: str | None = None
            yielded = 0
            while True:
                if next_url:
                    resp = await self._request("GET", next_url)
                else:
                    params: dict[str, str] = {}
                    if read_op.query_param and read_op.query_template:
                        params[read_op.query_param] = _build_query_str(chunks[0])
                    if cursor:
                        params[read_op.cursor_param] = cursor
                    resp = await self._request(
                        read_op.method,
                        path,
                        params=params or None,
                    )
                resp.raise_for_status()
                payload = resp.json()
                records = jmespath.search(read_op.items_jmespath, payload) or []
                if records:
                    if cap is not None:
                        records = records[: max(0, cap - yielded)]
                    cols = list(arrow_schema.names)
                    norm = [
                        {
                            c: _coerce_arrow_value(r.get(c), field_types.get(c, FieldType.STRING))
                            for c in cols
                        }
                        for r in records
                        if isinstance(r, dict)
                    ]
                    for i in range(0, len(norm), batch_size):
                        yield pa.Table.from_pylist(norm[i : i + batch_size], schema=arrow_schema)
                    yielded += len(norm)
                if cap is not None and yielded >= cap:
                    break
                next_url = (
                    jmespath.search(read_op.next_url_jmespath, payload)
                    if read_op.next_url_jmespath
                    else None
                )
                if next_url:
                    continue
                if not read_op.next_cursor_jmespath:
                    break
                cursor = jmespath.search(read_op.next_cursor_jmespath, payload)
                if not cursor:
                    break
            return

        # Wide-object chunked read (>5,500 chars): execute field chunks cleanly and merge by PK
        merged_order: list[str] = []
        merged_by_pk: dict[str, dict[str, Any]] = {}
        for chunk_idx, chunk_cols in enumerate(chunks):
            extra_where: str | None = None
            if chunk_idx > 0 and merged_order and len(merged_order) <= 100:
                escaped = ", ".join(
                    "'" + pk_v.replace("'", "''") + "'" for pk_v in merged_order
                )
                cand_where = f"{pk_name} IN ({escaped})"
                if _encoded_url_len(chunk_cols, cand_where) <= max_url_chars:
                    extra_where = cand_where

            cursor = None
            next_url = None
            chunk_yielded = 0
            while True:
                if next_url:
                    resp = await self._request("GET", next_url)
                else:
                    params = {}
                    if read_op.query_param and read_op.query_template:
                        params[read_op.query_param] = _build_query_str(chunk_cols, extra_where)
                    if cursor:
                        params[read_op.cursor_param] = cursor
                    resp = await self._request(
                        read_op.method,
                        path,
                        params=params or None,
                    )
                resp.raise_for_status()
                payload = resp.json()
                records = jmespath.search(read_op.items_jmespath, payload) or []
                if records:
                    if cap is not None:
                        records = records[: max(0, cap - chunk_yielded)]
                    for row_i, rec in enumerate(records):
                        if not isinstance(rec, dict):
                            continue
                        raw_pk = rec.get(pk_name)
                        pk_key = (
                            str(raw_pk)
                            if raw_pk is not None and str(raw_pk) != ""
                            else f"__idx_{chunk_yielded + row_i}"
                        )
                        if pk_key not in merged_by_pk:
                            merged_by_pk[pk_key] = {}
                            merged_order.append(pk_key)
                        merged_by_pk[pk_key].update(rec)
                    chunk_yielded += len(records)
                if cap is not None and chunk_yielded >= cap:
                    break
                next_url = (
                    jmespath.search(read_op.next_url_jmespath, payload)
                    if read_op.next_url_jmespath
                    else None
                )
                if next_url:
                    continue
                if not read_op.next_cursor_jmespath:
                    break
                cursor = jmespath.search(read_op.next_cursor_jmespath, payload)
                if not cursor:
                    break

        cols = list(arrow_schema.names)
        merged_norm = [
            {
                c: _coerce_arrow_value(
                    merged_by_pk[pk_k].get(c), field_types.get(c, FieldType.STRING)
                )
                for c in cols
            }
            for pk_k in merged_order
        ]
        for i in range(0, len(merged_norm), batch_size):
            yield pa.Table.from_pylist(merged_norm[i : i + batch_size], schema=arrow_schema)

    async def verify_records_exist(self, entity: str, target_ids: list[str]) -> int:
        """Verify how many of this run's target_ids exist in destination in bounded chunks."""
        clean_ids = list(
            dict.fromkeys(str(i).strip() for i in target_ids if i is not None and str(i).strip())
        )
        if not clean_ids:
            return 0
        catalog = self._catalog or await self.discover_schema()
        ent_schema = catalog.entities.get(entity)
        pk_name = ent_schema.primary_key if ent_schema is not None else "Id"
        ent_spec = self._resolve_entity_spec(entity)
        read_op = ent_spec.read
        if read_op is None:
            return len(clean_ids)

        wanted_set = set(clean_ids)
        found_ids: set[str] = set()
        if read_op.query_param and read_op.query_template:
            path = read_op.path.format(entity=entity)
            max_url_chars = 5500
            max_chunk_ids = 200
            chunks: list[list[str]] = []
            cur_chunk: list[str] = []

            def _make_q(ids: list[str]) -> str:
                assert read_op.query_template is not None
                base = read_op.query_template.format(entity=entity, fields=pk_name)
                escaped = ", ".join(
                    "'" + cid.replace("\\", "\\\\").replace("'", "\\'") + "'"
                    for cid in ids
                )
                cond = f"{pk_name} IN ({escaped})"
                if " where " in base.lower():
                    return f"{base} AND {cond}"
                return f"{base} WHERE {cond}"

            for cid in clean_ids:
                cand = [*cur_chunk, cid]
                q_enc = urllib.parse.quote(_make_q(cand), safe="")
                url_len = len(path) + 1 + len(read_op.query_param) + 1 + len(q_enc)
                if cur_chunk and (len(cand) > max_chunk_ids or url_len > max_url_chars):
                    chunks.append(cur_chunk)
                    cur_chunk = [cid]
                else:
                    cur_chunk = cand
            if cur_chunk:
                chunks.append(cur_chunk)

            for chunk_ids in chunks:
                cursor: str | None = None
                next_url: str | None = None
                while True:
                    if next_url:
                        resp = await self._request("GET", next_url)
                    else:
                        params: dict[str, str] = {read_op.query_param: _make_q(chunk_ids)}
                        if cursor:
                            params[read_op.cursor_param] = cursor
                        resp = await self._request(read_op.method, path, params=params)
                    resp.raise_for_status()
                    payload = resp.json()
                    records = jmespath.search(read_op.items_jmespath, payload) or []
                    for rec in records:
                        if isinstance(rec, dict) and pk_name in rec and rec[pk_name] is not None:
                            rid = str(rec[pk_name]).strip()
                            if rid in wanted_set:
                                found_ids.add(rid)
                    next_url = (
                        jmespath.search(read_op.next_url_jmespath, payload)
                        if read_op.next_url_jmespath
                        else None
                    )
                    if next_url:
                        continue
                    if not read_op.next_cursor_jmespath:
                        break
                    cursor = jmespath.search(read_op.next_cursor_jmespath, payload)
                    if not cursor:
                        break
            return len(found_ids)

        async for batch in self.read_batches(entity, batch_size=2000, columns=[pk_name]):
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

    async def probe_soft_deleted(
        self, entity: str, key_field: str, key_values: list[str]
    ) -> dict[str, str]:
        """Query soft-delete probe endpoint if declared in YAML spec."""
        ent_spec = self._resolve_entity_spec(entity)
        if ent_spec.soft_delete_probe is None:
            return {}
        resp = await self._request(
            ent_spec.soft_delete_probe.method,
            ent_spec.soft_delete_probe.path.format(entity=entity),
            params={"field": key_field, "values": ",".join(key_values), "include_deleted": "true"},
        )
        resp.raise_for_status()
        items = jmespath.search(ent_spec.soft_delete_probe.items_jmespath, resp.json()) or []
        return {
            str(item[key_field]): str(item[ent_spec.primary_key])
            for item in items
            if key_field in item and ent_spec.primary_key in item
        }

    async def write_batch(
        self,
        entity: str,
        batch: pa.Table,
        *,
        mode: Literal["insert", "patch"],
        id_field: str = "id",
        source_id_field: str = "__source_id",
        idempotency_key: str | None = None,
        resume_offset: int = 0,
    ) -> list[WriteOperationResult]:
        if self._catalog is None:
            await self.discover_schema()
        ent_spec = self._resolve_entity_spec(entity)
        ent_schema = self._catalog.entities.get(entity) if self._catalog else None
        filtered = filter_writable_batch_columns(
            batch,
            mode=mode,
            entity_schema=ent_schema,
            id_field=id_field,
            source_id_field=source_id_field,
        )
        if mode == "insert" and ent_spec.async_bulk_job is not None:
            if id_field in filtered.column_names:
                filtered = filtered.drop([id_field])
            return await self._execute_async_bulk_job(
                entity=entity,
                ent_spec=ent_spec,
                batch=filtered,
                source_id_field=source_id_field,
                idempotency_key=idempotency_key,
                force_insert=True,
                resume_offset=resume_offset,
            )

        op = ent_spec.insert if mode == "insert" else ent_spec.patch
        if op is None:
            raise ValueError(f"YAML spec for {entity!r} defines no {mode!r} operation")

        results: list[WriteOperationResult] = []
        for idx, row in enumerate(filtered.to_pylist(), start=resume_offset):
            payload = dict(row)
            src_id = str(payload.pop(source_id_field, ""))
            if mode == "patch":
                target_id = str(payload.pop(id_field))
                path = op.path.format(entity=entity, id=target_id, **payload)
            else:
                path = op.path.format(entity=entity, **payload)
            row_idem = f"{idempotency_key}:{idx}" if idempotency_key else None
            resp = await send_with_idempotency_fallback(
                self,
                idempotency_key=row_idem,
                send_fn=lambda hdrs, p=path, body=payload: self._request(
                    op.method, p, json=body, headers=hdrs
                ),
            )
            if resp.status_code in {429, 502, 503, 504}:
                raise BatchRetryableError(
                    f"YAML endpoint transient HTTP {resp.status_code}",
                    status_code=resp.status_code,
                    retry_after=resp.headers.get("Retry-After"),
                    completed_results=results,
                )
            if 200 <= resp.status_code < 300:
                data = resp.json() if resp.content else {}
                minted = jmespath.search(op.id_jmespath, data) if data else None
                if mode == "patch":
                    effect = WriteEffect.UPDATED
                    minted = target_id
                elif op.created_jmespath:
                    effect = _reported_effect(jmespath.search(op.created_jmespath, data), minted)
                else:
                    effect = http_create_effect(resp.status_code, minted)
                results.append(
                    WriteOperationResult(
                        source_id=src_id,
                        target_id=str(minted) if minted is not None else src_id,
                        effect=effect,
                        status="SUCCEEDED",
                        status_code=resp.status_code,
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
        return results

    async def upsert_batch(
        self,
        entity: str,
        batch: pa.Table,
        *,
        external_id_field: str,
        id_field: str = "id",
        source_id_field: str = "__source_id",
        idempotency_key: str | None = None,
        resume_offset: int = 0,
    ) -> list[WriteOperationResult]:
        """Execute declarative External-ID upsert or async bulk upsert job."""
        if self._catalog is None:
            await self.discover_schema()
        ent_spec = self._resolve_entity_spec(entity)
        ent_schema = self._catalog.entities.get(entity) if self._catalog else None
        filtered = filter_writable_batch_columns(
            batch,
            mode="insert",
            entity_schema=ent_schema,
            id_field=id_field,
            external_id_field=external_id_field,
            source_id_field=source_id_field,
        )
        if ent_spec.async_bulk_job is not None:
            if id_field in filtered.column_names and id_field != external_id_field:
                filtered = filtered.drop([id_field])
            ext_fld_meta = ent_schema.get_field(external_id_field) if ent_schema else None
            confirmed_ext = bool(
                external_id_field
                and external_id_field in filtered.column_names
                and (
                    ent_spec.external_id_field == external_id_field
                    or (ext_fld_meta is not None and ext_fld_meta.is_external_id)
                )
            )
            return await self._execute_async_bulk_job(
                entity=entity,
                ent_spec=ent_spec,
                batch=filtered,
                source_id_field=source_id_field,
                idempotency_key=idempotency_key,
                explicit_external_id_field=external_id_field if confirmed_ext else None,
                force_insert=not confirmed_ext,
                resume_offset=resume_offset,
            )
        op = ent_spec.upsert or ent_spec.patch
        if op is None:
            return await self.write_batch(
                entity,
                filtered,
                mode="insert",
                id_field=id_field,
                source_id_field=source_id_field,
                idempotency_key=idempotency_key,
                resume_offset=resume_offset,
            )
        results: list[WriteOperationResult] = []
        for idx, row in enumerate(batch.to_pylist(), start=resume_offset):
            payload = dict(row)
            src_id = str(payload.pop(source_id_field, ""))
            ext_val = payload.get(external_id_field, payload.get(id_field, ""))
            path = op.path.format_map({
                **payload, "entity": entity, "id": payload.get(id_field, ext_val),
                "external_id": ext_val,
            })
            row_idem = f"{idempotency_key}:{idx}" if idempotency_key else None
            resp = await send_with_idempotency_fallback(
                self,
                idempotency_key=row_idem,
                send_fn=lambda hdrs, p=path, body=payload: self._request(
                    op.method, p, json=body, headers=hdrs
                ),
            )
            if resp.status_code in {429, 502, 503, 504}:
                raise BatchRetryableError(
                    f"YAML endpoint transient HTTP {resp.status_code}",
                    status_code=resp.status_code,
                    retry_after=resp.headers.get("Retry-After"),
                    completed_results=results,
                )
            if 200 <= resp.status_code < 300:
                data = resp.json() if resp.content else {}
                minted = jmespath.search(op.id_jmespath, data) if data else None
                effect = WriteEffect.UNKNOWN
                if op.created_jmespath:
                    effect = _reported_effect(jmespath.search(op.created_jmespath, data), minted)
                elif ent_spec.upsert is None:
                    effect = WriteEffect.UPDATED
                results.append(
                    WriteOperationResult(
                        source_id=src_id,
                        target_id=str(
                            minted if minted is not None else payload.get(id_field, ext_val)
                        ),
                        effect=effect,
                        status="SUCCEEDED",
                        status_code=resp.status_code,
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
        return results

    async def _execute_async_bulk_job(
        self,
        *,
        entity: str,
        ent_spec: YAMLEntitySpec,
        batch: pa.Table,
        source_id_field: str,
        idempotency_key: str | None,
        explicit_external_id_field: str | None = None,
        force_insert: bool = False,
        resume_offset: int = 0,
    ) -> list[WriteOperationResult]:
        """Chunk large Bulk API 2.0 payloads (max 10k rows / 50 MB) across safe bulk jobs."""
        job_spec = ent_spec.async_bulk_job
        assert job_spec is not None
        rows = batch.to_pylist()
        if not rows:
            return []

        source_ids = [str(r.get(source_id_field, "")) for r in rows]
        clean_rows = [{k: v for k, v in r.items() if k != source_id_field} for r in rows]
        raw_fieldnames = list(clean_rows[0].keys())
        ext_candidate = explicit_external_id_field or ent_spec.external_id_field
        ent_schema = self._catalog.entities.get(entity) if self._catalog else None
        if ent_schema is not None and ent_schema.is_described and ent_schema.fields:
            allowed_names = {
                f.name
                for f in ent_schema.fields
                if (f.writable and not f.read_only and not f.is_auto_number)
                or (
                    not force_insert
                    and ext_candidate
                    and f.name == ext_candidate
                    and f.is_external_id
                )
            }
            filtered_names = [fn for fn in raw_fieldnames if fn in allowed_names]
            fieldnames = filtered_names or raw_fieldnames
            if len(fieldnames) != len(raw_fieldnames):
                clean_rows = [{k: r.get(k) for k in fieldnames} for r in clean_rows]
        else:
            fieldnames = raw_fieldnames
        field_types = (
            {f.name: f.field_type for f in ent_schema.fields} if ent_schema is not None else {}
        )
        max_rows = max(1, _BULK_JOB_MAX_ROWS)
        max_bytes = max(1024, _BULK_JOB_MAX_BYTES)

        chunks: list[tuple[list[str], list[dict[str, Any]]]] = []
        if job_spec.upload_format == "csv":
            header_buf = io.StringIO()
            header_writer = csv.DictWriter(
                header_buf, fieldnames=fieldnames, lineterminator="\n"
            )
            header_writer.writeheader()
            header_len = len(header_buf.getvalue().encode("utf-8"))

            cur_sids: list[str] = []
            cur_rows: list[dict[str, Any]] = []
            cur_bytes = header_len
            for sid, crow in zip(source_ids, clean_rows, strict=True):
                row_buf = io.StringIO()
                csv.DictWriter(row_buf, fieldnames=fieldnames, lineterminator="\n").writerow(
                    {
                        k: _format_csv_cell(crow.get(k), field_type=field_types.get(k))
                        for k in fieldnames
                    }
                )
                row_bytes = len(row_buf.getvalue().encode("utf-8"))
                if cur_rows and (
                    len(cur_rows) >= max_rows or (cur_bytes + row_bytes) > max_bytes
                ):
                    chunks.append((cur_sids, cur_rows))
                    cur_sids = []
                    cur_rows = []
                    cur_bytes = header_len
                cur_sids.append(sid)
                cur_rows.append(crow)
                cur_bytes += row_bytes
            if cur_rows:
                chunks.append((cur_sids, cur_rows))
        else:
            cur_sids = []
            cur_rows = []
            cur_bytes = 2
            for sid, crow in zip(source_ids, clean_rows, strict=True):
                row_bytes = len(json.dumps(crow, default=str).encode("utf-8")) + 2
                if cur_rows and (
                    len(cur_rows) >= max_rows or (cur_bytes + row_bytes) > max_bytes
                ):
                    chunks.append((cur_sids, cur_rows))
                    cur_sids = []
                    cur_rows = []
                    cur_bytes = 2
                cur_sids.append(sid)
                cur_rows.append(crow)
                cur_bytes += row_bytes
            if cur_rows:
                chunks.append((cur_sids, cur_rows))

        all_results: list[WriteOperationResult] = []
        multi_chunk = len(chunks) > 1 or resume_offset > 0
        for chunk_idx, (chunk_sids, chunk_rows) in enumerate(chunks):
            chunk_idem = (
                f"{idempotency_key}-chunk{resume_offset + chunk_idx}"
                if (idempotency_key and multi_chunk)
                else idempotency_key
            )
            try:
                chunk_res = await self._execute_single_async_bulk_job(
                    entity=entity,
                    ent_spec=ent_spec,
                    source_ids=chunk_sids,
                    clean_rows=chunk_rows,
                    fieldnames=fieldnames,
                    idempotency_key=chunk_idem,
                    explicit_external_id_field=explicit_external_id_field,
                    force_insert=force_insert,
                )
            except BatchRetryableError as exc:
                exc.completed_results = all_results
                exc.completed_requests = chunk_idx
                raise
            all_results.extend(chunk_res)
        return all_results

    async def _execute_single_async_bulk_job(
        self,
        *,
        entity: str,
        ent_spec: YAMLEntitySpec,
        source_ids: list[str],
        clean_rows: list[dict[str, Any]],
        fieldnames: list[str],
        idempotency_key: str | None,
        explicit_external_id_field: str | None = None,
        force_insert: bool = False,
    ) -> list[WriteOperationResult]:
        """Run create_job -> upload_batch -> close_job -> poll_status -> fetch_results."""
        job_spec = ent_spec.async_bulk_job
        assert job_spec is not None
        if not clean_rows:
            return []

        ext_field = explicit_external_id_field or ent_spec.external_id_field
        can_upsert = (not force_insert) and bool(ext_field and ext_field in fieldnames)

        job_body = {
            k: (v.format(entity=entity) if isinstance(v, str) else v)
            for k, v in job_spec.create_job_body.items()
        }
        if job_spec.upload_format == "csv":
            job_body.setdefault("lineEnding", "LF")
        if not can_upsert and job_body.get("operation") == "upsert":
            job_body["operation"] = "insert"
            job_body.pop("externalIdFieldName", None)
        elif can_upsert and ext_field:
            job_body["externalIdFieldName"] = ext_field

        # 1. Create async bulk job (with idempotency header only when supported)
        create_resp = await send_with_idempotency_fallback(
            self,
            idempotency_key=idempotency_key,
            send_fn=lambda hdrs: self._request(
                job_spec.create_job_method,
                job_spec.create_job_path.format(entity=entity),
                json=job_body,
                headers=hdrs,
            ),
        )
        base_extra: dict[str, str] = {}
        if idempotency_key and getattr(self, "_supports_idempotency_key", True):
            base_extra["Idempotency-Key"] = idempotency_key
        if create_resp.status_code in {429, 502, 503, 504}:
            raise BatchRetryableError(
                f"Bulk job create transient HTTP {create_resp.status_code}",
                status_code=create_resp.status_code,
                retry_after=create_resp.headers.get("Retry-After"),
            )
        if create_resp.status_code >= 400:
            return [
                WriteOperationResult(
                    source_id=sid,
                    status="REJECTED",
                    status_code=create_resp.status_code,
                    error=f"HTTP {create_resp.status_code}: {create_resp.text}",
                )
                for sid in source_ids
            ]
        job_id = str(jmespath.search(job_spec.job_id_jmespath, create_resp.json()))

        # 2. Upload batch payload (CSV, NDJSON, or JSON)
        ent_schema = self._catalog.entities.get(entity) if self._catalog else None
        field_types = (
            {f.name: f.field_type for f in ent_schema.fields} if ent_schema is not None else {}
        )
        upload_headers = dict(base_extra)
        if job_spec.upload_format == "csv":
            csv_bytes = self._serialize_bulk_csv(
                fieldnames=fieldnames,
                rows=clean_rows,
                field_types=field_types,
            )
            upload_headers["Content-Type"] = "text/csv"
            up_resp = await self._request(
                job_spec.upload_method,
                job_spec.upload_path_template.format(job_id=job_id, entity=entity),
                content=csv_bytes,
                headers=upload_headers,
            )
        elif job_spec.upload_format == "ndjson":
            ndjson_body = "\n".join(json.dumps(r, default=str) for r in clean_rows)
            upload_headers["Content-Type"] = "application/x-ndjson"
            up_resp = await self._request(
                job_spec.upload_method,
                job_spec.upload_path_template.format(job_id=job_id, entity=entity),
                content=ndjson_body.encode("utf-8"),
                headers=upload_headers,
            )
        else:
            up_resp = await self._request(
                job_spec.upload_method,
                job_spec.upload_path_template.format(job_id=job_id, entity=entity),
                json=clean_rows,
                headers=upload_headers,
            )
        if up_resp.status_code in {429, 502, 503, 504}:
            raise BatchRetryableError(
                f"Bulk upload transient HTTP {up_resp.status_code}",
                status_code=up_resp.status_code,
                retry_after=up_resp.headers.get("Retry-After"),
            )
        if up_resp.status_code >= 400:
            return [
                WriteOperationResult(
                    source_id=sid,
                    status="REJECTED",
                    status_code=up_resp.status_code,
                    error=f"HTTP {up_resp.status_code}: {up_resp.text}",
                )
                for sid in source_ids
            ]

        # 3. Close job to trigger server-side processing
        close_resp = await self._request(
            job_spec.close_method,
            job_spec.close_path_template.format(job_id=job_id, entity=entity),
            json=job_spec.close_body,
            headers=base_extra,
        )
        if close_resp.status_code in {429, 502, 503, 504}:
            raise BatchRetryableError(
                f"Bulk close transient HTTP {close_resp.status_code}",
                status_code=close_resp.status_code,
                retry_after=close_resp.headers.get("Retry-After"),
            )
        close_resp.raise_for_status()

        # 4. Poll job status with exponential backoff
        final_status = ""
        poll_json: dict[str, Any] = {}
        for attempt in range(job_spec.max_poll_attempts):
            poll_resp = await self._request(
                "GET",
                job_spec.poll_path_template.format(job_id=job_id, entity=entity),
                headers=base_extra,
            )
            if poll_resp.status_code in {429, 502, 503, 504}:
                await self._sleep(min(5.0, job_spec.poll_interval_seconds * (1.5**attempt)))
                continue
            poll_resp.raise_for_status()
            poll_json = poll_resp.json() if poll_resp.content else {}
            final_status = str(jmespath.search(job_spec.status_jmespath, poll_json))
            if final_status in job_spec.complete_statuses:
                break
            if final_status in job_spec.failed_statuses:
                upstream_msg = str(
                    poll_json.get("errorMessage")
                    or poll_json.get("stateMessage")
                    or poll_json.get("error")
                    or ""
                ).strip()
                succ_rows, fail_rows = await self._fetch_async_bulk_results(
                    entity=entity,
                    job_id=job_id,
                    job_spec=job_spec,
                    headers=base_extra,
                    ignore_errors=True,
                )
                if fail_rows or succ_rows:
                    return _correlate_bulk_results(
                        source_ids=source_ids,
                        clean_rows=clean_rows,
                        succ_rows=succ_rows,
                        fail_rows=fail_rows,
                        external_id_field=ext_field if can_upsert else None,
                        result_id_field=job_spec.result_id_field,
                        result_created_field=job_spec.result_created_field,
                        result_error_field=job_spec.result_error_field,
                        field_types=field_types,
                    )
                raise BulkJobFailedError(
                    job_id=job_id,
                    state=final_status,
                    error_message=upstream_msg
                    or f"Async bulk job failed with state {final_status!r}",
                    entity=entity,
                )
            await self._sleep(min(5.0, job_spec.poll_interval_seconds * (1.5**attempt)))
        else:
            raise TimeoutError(f"Async bulk job {job_id!r} timed out (last state={final_status!r})")

        # 5. Fetch both succeeded and failed row streams
        succ_rows, fail_rows = await self._fetch_async_bulk_results(
            entity=entity,
            job_id=job_id,
            job_spec=job_spec,
            headers=base_extra,
            ignore_errors=False,
        )

        return _correlate_bulk_results(
            source_ids=source_ids,
            clean_rows=clean_rows,
            succ_rows=succ_rows,
            fail_rows=fail_rows,
            external_id_field=ext_field if can_upsert else None,
            result_id_field=job_spec.result_id_field,
            result_created_field=job_spec.result_created_field,
            result_error_field=job_spec.result_error_field,
            field_types=field_types,
        )

    async def _fetch_async_bulk_results(
        self,
        *,
        entity: str,
        job_id: str,
        job_spec: AsyncBulkJobSpec,
        headers: dict[str, str],
        ignore_errors: bool,
    ) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
        """Fetch succeeded and failed async bulk result streams cleanly."""
        succ_rows: list[dict[str, Any]] = []
        fail_rows: list[dict[str, Any]] = []
        for is_fail, tpl in (
            (False, job_spec.succeeded_results_path_template),
            (True, job_spec.failed_results_path_template),
        ):
            try:
                resp = await self._request(
                    "GET",
                    tpl.format(job_id=job_id, entity=entity),
                    headers=headers,
                )
                if ignore_errors and resp.status_code >= 400:
                    continue
                resp.raise_for_status()
                parsed = _parse_bulk_result_stream(resp, job_spec.result_format)
                if is_fail:
                    fail_rows = parsed
                else:
                    succ_rows = parsed
            except Exception:
                if not ignore_errors:
                    raise
        return succ_rows, fail_rows

    @staticmethod
    def _serialize_bulk_csv(
        *,
        fieldnames: list[str],
        rows: list[dict[str, Any]],
        field_types: dict[str, FieldType] | None = None,
    ) -> bytes:
        """Serialize Bulk API CSV strictly with LF line endings and normalized cell newlines."""
        ftypes = field_types or {}
        buf = io.StringIO()
        writer = csv.DictWriter(buf, fieldnames=fieldnames, lineterminator="\n")
        writer.writeheader()
        for r in rows:
            writer.writerow(
                {k: _format_csv_cell(r.get(k), field_type=ftypes.get(k)) for k in fieldnames}
            )
        normalized = buf.getvalue().replace("\r\n", "\n").replace("\r", "\n")
        return normalized.encode("utf-8")

    async def _compensate_single(
        self,
        entity: str,
        ent_spec: YAMLEntitySpec,
        *,
        action: Literal["delete", "patch_null"],
        target_id: str,
        patch_fields: dict[str, Any] | None = None,
    ) -> None:
        if action == "patch_null" and ent_spec.patch and patch_fields:
            path = ent_spec.patch.path.format(entity=entity, id=target_id)
            resp = await send_with_idempotency_fallback(
                self,
                idempotency_key=None,
                send_fn=lambda hdrs: self._request(
                    ent_spec.patch.method,
                    path,
                    headers=hdrs or None,
                    json=dict.fromkeys(patch_fields, None),
                ),
            )
            if not is_idempotent_absent_response(resp.status_code, resp.text):
                resp.raise_for_status()
        elif action == "delete" and ent_spec.delete:
            path = ent_spec.delete.path.format(entity=entity, id=target_id)
            resp = await send_with_idempotency_fallback(
                self,
                idempotency_key=None,
                send_fn=lambda hdrs: self._request(
                    ent_spec.delete.method,
                    path,
                    headers=hdrs or None,
                ),
            )
            if not is_idempotent_absent_response(resp.status_code, resp.text):
                resp.raise_for_status()
        else:
            raise ValueError("The destination profile lacks this compensation operation.")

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
        """Delete/unpatch records in declarative batches (200/call) or bounded concurrency."""
        clean_ids = list(dict.fromkeys(str(i) for i in target_ids if str(i)))
        if not clean_ids:
            return CompensateBatchResult()

        ent_spec = self._resolve_entity_spec(entity)
        succeeded_ids: list[str] = []
        failed_errors: dict[str, str] = {}

        async def _single_fallback(chunk_ids: list[str]) -> tuple[list[str], dict[str, str]]:
            sem = asyncio.Semaphore(max(1, concurrency))

            async def _one(tid: str) -> tuple[str, str | None]:
                async with sem:
                    try:
                        await self._compensate_single(
                            entity,
                            ent_spec,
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

            outcomes = await asyncio.gather(*(_one(tid) for tid in chunk_ids))
            c_ok: list[str] = []
            c_err: dict[str, str] = {}
            for tid, err in outcomes:
                if err is None:
                    c_ok.append(tid)
                else:
                    c_err[tid] = err
            return c_ok, c_err

        if action == "delete" and ent_spec.batch_delete is not None:
            bd = ent_spec.batch_delete
            chunk_sz = max(1, min(200, bd.chunk_size))
            base_path = bd.path.format(entity=entity)
            for start in range(0, len(clean_ids), chunk_sz):
                chunk = clean_ids[start : start + chunk_sz]
                ids_csv = ",".join(urllib.parse.quote(tid, safe="") for tid in chunk)
                qs_parts = [f"{bd.ids_param}={ids_csv}"]
                for pk, pv in bd.extra_params.items():
                    qs_parts.append(
                        f"{urllib.parse.quote(str(pk), safe='')}="
                        f"{urllib.parse.quote(str(pv), safe='')}"
                    )
                req_url = f"{base_path}?{'&'.join(qs_parts)}"
                resp = await send_with_idempotency_fallback(
                    self,
                    idempotency_key=None,
                    send_fn=lambda hdrs, url=req_url: self._request(
                        bd.method,
                        url,
                        headers=hdrs or None,
                    ),
                )
                if resp.status_code in {405, 501}:
                    chunk_ok, chunk_err = await _single_fallback(chunk)
                elif resp.status_code in {404, 410}:
                    chunk_ok, chunk_err = list(chunk), {}
                elif resp.status_code in {200, 204}:
                    chunk_ok, chunk_err = _parse_batch_delete_response(resp, chunk)
                elif is_idempotent_absent_response(resp.status_code, resp.text):
                    chunk_ok, chunk_err = list(chunk), {}
                else:
                    err_msg = f"HTTP {resp.status_code}: {resp.text}"
                    chunk_ok, chunk_err = [], {tid: err_msg for tid in chunk}

                succeeded_ids.extend(chunk_ok)
                failed_errors.update(chunk_err)
                if on_chunk_done is not None:
                    on_chunk_done(chunk_ok, chunk_err)
            return CompensateBatchResult(succeeded_ids=succeeded_ids, failed_errors=failed_errors)

        step = 200
        for start in range(0, len(clean_ids), step):
            chunk = clean_ids[start : start + step]
            chunk_ok, chunk_err = await _single_fallback(chunk)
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
        ent_spec = self._resolve_entity_spec(entity)
        await self._compensate_single(
            entity,
            ent_spec,
            action=action,
            target_id=target_id,
            patch_fields=patch_fields,
        )
        return None

    async def aclose(self) -> None:
        await self._client.aclose()
        await self._token_client.aclose()


def _parse_batch_delete_response(
    resp: httpx.Response, chunk: list[str]
) -> tuple[list[str], dict[str, str]]:
    """Parse per-ID batch delete results (e.g. Composite sObjects allOrNone=false)."""
    if resp.status_code == 204 or not resp.content:
        return list(chunk), {}
    try:
        payload = resp.json()
    except ValueError:
        return list(chunk), {}
    if not isinstance(payload, list):
        return list(chunk), {}

    chunk_ok: list[str] = []
    chunk_err: dict[str, str] = {}
    seen: set[str] = set()
    for idx, item in enumerate(payload):
        if not isinstance(item, dict):
            continue
        raw_id = item.get("id")
        tid = str(raw_id) if raw_id is not None and str(raw_id) else (
            chunk[idx] if idx < len(chunk) else ""
        )
        if not tid:
            continue
        seen.add(tid)
        if item.get("success") is True:
            chunk_ok.append(tid)
            continue
        errs = item.get("errors") or []
        if isinstance(errs, list) and errs:
            all_idempotent = True
            for e in errs:
                if isinstance(e, dict):
                    code = str(e.get("statusCode") or e.get("code") or "")
                    msg = str(e.get("message") or "")
                    if not is_idempotent_delete_error_code(code, msg):
                        all_idempotent = False
                        break
                else:
                    if not is_idempotent_delete_error_code(str(e)):
                        all_idempotent = False
                        break
            if all_idempotent:
                chunk_ok.append(tid)
            else:
                chunk_err[tid] = json.dumps(errs, default=str)
        elif is_idempotent_delete_error_code(str(item)):
            chunk_ok.append(tid)
        else:
            chunk_err[tid] = json.dumps(item, default=str)

    for tid in chunk:
        if tid not in seen:
            chunk_err[tid] = "Missing batch delete result for record ID"
    return chunk_ok, chunk_err


def _is_html_response(resp: httpx.Response) -> bool:
    ctype = resp.headers.get("content-type", "").lower()
    if "text/html" in ctype:
        return True
    head = resp.text[:1024].lower() if resp.content else ""
    return "<html" in head or "<!doctype html" in head


def _is_noise_object_name(name: str) -> bool:
    return name.endswith(
        ("__History", "__Share", "__Feed", "__Tag", "__ChangeEvent", "History")
    )


def _map_remote_field_type(raw_type: str | None) -> FieldType:
    return normalize_field_type(raw_type)


def _format_csv_cell(val: Any, field_type: FieldType | None = None) -> str:
    if val is None:
        return ""
    if isinstance(val, float) and math.isnan(val):
        return ""
    if isinstance(val, bool):
        return "true" if val else "false"
    if field_type == FieldType.DATE:
        if isinstance(val, datetime):
            return val.date().isoformat()
        if isinstance(val, date):
            return val.isoformat()
        txt = str(val).strip()
        if not txt:
            return ""
        if len(txt) >= 10 and re.match(r"^\d{4}-\d{2}-\d{2}(?:[T ]\d{2}:\d{2}:\d{2}.*)?$", txt):
            return txt[:10]
        return txt
    if field_type == FieldType.TIMESTAMP_UTC:
        if isinstance(val, datetime):
            dt_utc = val.astimezone(UTC) if val.tzinfo else val.replace(tzinfo=UTC)
            return dt_utc.strftime("%Y-%m-%dT%H:%M:%SZ")
        if isinstance(val, date):
            return f"{val.isoformat()}T00:00:00Z"
        return str(val).strip().replace("\r\n", "\n").replace("\r", "\n")
    if isinstance(val, datetime):
        return val.isoformat()
    if isinstance(val, date):
        return val.isoformat()
    if isinstance(val, (dict, list)):
        return json.dumps(val, default=str).replace("\r\n", "\n").replace("\r", "\n")
    return str(val).replace("\r\n", "\n").replace("\r", "\n")


def _norm_corr_cell(val: Any, field_type: FieldType | None = None) -> str:
    s = _format_csv_cell(val, field_type=field_type).strip()
    if not s:
        return ""
    low = s.lower()
    if field_type == FieldType.BOOLEAN or low in {"true", "false"}:
        return low
    if field_type == FieldType.DATE and re.match(
        r"^\d{4}-\d{2}-\d{2}[T ]00:00:00", s
    ):
        return s[:10]
    if re.match(r"^-?\d+\.\d+$", s):
        stripped = s.rstrip("0").rstrip(".")
        return stripped or "0"
    return s


def _coerce_arrow_value(val: Any, ft: FieldType) -> Any:
    if val is None:
        return None
    if ft == FieldType.STRING:
        if isinstance(val, str):
            return val
        if isinstance(val, (dict, list)):
            return json.dumps(val, default=str)
        return str(val)
    if ft == FieldType.JSON:
        return val if isinstance(val, str) else json.dumps(val, default=str)
    if ft == FieldType.BOOLEAN:
        if isinstance(val, bool):
            return val
        low = str(val).strip().lower()
        return low in {"true", "1", "yes", "y"}
    if ft == FieldType.INT64:
        try:
            return int(val)
        except (TypeError, ValueError):
            return None
    if ft == FieldType.FLOAT64:
        try:
            return float(val)
        except (TypeError, ValueError):
            return None
    if ft == FieldType.DATE:
        if isinstance(val, datetime):
            return val.date()
        if isinstance(val, date):
            return val
        try:
            return date.fromisoformat(str(val).strip()[:10])
        except ValueError:
            return None
    if ft == FieldType.TIMESTAMP_UTC:
        if isinstance(val, datetime):
            return val.astimezone(UTC) if val.tzinfo else val.replace(tzinfo=UTC)
        txt = str(val).strip()
        if txt.endswith("Z"):
            txt = txt[:-1] + "+00:00"
        elif len(txt) >= 5 and txt[-5] in {"+", "-"} and txt[-4:].isdigit():
            txt = f"{txt[:-2]}:{txt[-2:]}"
        try:
            dt = datetime.fromisoformat(txt)
            return dt.astimezone(UTC) if dt.tzinfo else dt.replace(tzinfo=UTC)
        except ValueError:
            return None
    if ft == FieldType.BINARY:
        if isinstance(val, (bytes, bytearray)):
            return bytes(val)
        return str(val).encode("utf-8")
    return val


def _reported_effect(value: Any, target_id: Any) -> WriteEffect:
    """Interpret only a configured boolean result, including CSV true/false."""
    if isinstance(value, str):
        value = value.strip().lower()
    if value is False or value == "false":
        return WriteEffect.UPDATED
    valid_id = type(target_id) in (str, int) and str(target_id).strip()
    if (value is True or value == "true") and valid_id:
        return WriteEffect.CREATED
    return WriteEffect.UNKNOWN


def _correlate_bulk_results(
    *,
    source_ids: list[str],
    clean_rows: list[dict[str, Any]],
    succ_rows: list[dict[str, Any]],
    fail_rows: list[dict[str, Any]],
    external_id_field: str | None,
    result_id_field: str,
    result_error_field: str,
    result_created_field: str | None = None,
    field_types: dict[str, FieldType] | None = None,
) -> list[WriteOperationResult]:
    """Correlate async bulk job succeeded/failed results cleanly back to source_ids."""
    ftypes = field_types or {}

    def success(row: dict[str, Any], sid: str = "") -> WriteOperationResult:
        tid = row.get(result_id_field)
        flag = row.get(result_created_field) if result_created_field else None
        return WriteOperationResult(
            source_id=sid,
            target_id=str(tid) if tid is not None else None,
            effect=_reported_effect(flag, tid),
            status="SUCCEEDED",
            status_code=200,
            created_payload=row,
        )

    if external_id_field:
        def ext_key(row: dict[str, Any]) -> str:
            return _norm_corr_cell(row.get(external_id_field), ftypes.get(external_id_field))

        submitted = Counter(map(ext_key, clean_rows))
        returned = Counter(map(ext_key, succ_rows + fail_rows))
        unmatched_success = any(ext_key(row) not in submitted for row in succ_rows)
        by_ext: dict[str, WriteOperationResult] = {}
        for r in succ_rows:
            ext_val = ext_key(r)
            result = success(r)
            unique_match = ext_val and submitted[ext_val] == returned[ext_val] == 1
            if unmatched_success or not unique_match:
                result.effect = WriteEffect.UNKNOWN
            by_ext[ext_val] = result
        for r in fail_rows:
            ext_val = ext_key(r)
            if ext_val in by_ext and by_ext[ext_val].status == "SUCCEEDED":
                continue
            by_ext[ext_val] = WriteOperationResult(
                source_id="",
                status="REJECTED",
                status_code=422,
                error=str(r.get(result_error_field, "Bulk row failed")),
            )
        out: list[WriteOperationResult] = []
        for sid, crow in zip(source_ids, clean_rows, strict=True):
            ext_val = ext_key(crow)
            matched = by_ext.get(ext_val)
            if matched is not None:
                out.append(matched.model_copy(update={"source_id": sid}))
            else:
                out.append(
                    WriteOperationResult(
                        source_id=sid,
                        # Keep an uncorrelated acknowledgement in the WAL without
                        # publishing a guessed destination ID to dependent rows.
                        status="SUCCEEDED" if unmatched_success else "REJECTED",
                        error="Missing correlated external-key result row",
                    )
                )
        return out

    # Fast exact path when every row succeeded or every row failed
    if len(succ_rows) == len(source_ids) and not fail_rows:
        return [
            success(r, sid)
            for sid, r in zip(source_ids, succ_rows, strict=True)
        ]
    if len(fail_rows) == len(source_ids) and not succ_rows:
        return [
            WriteOperationResult(
                source_id=sid,
                status="REJECTED",
                status_code=422,
                error=str(r.get(result_error_field, "Bulk row failed")),
            )
            for sid, r in zip(source_ids, fail_rows, strict=True)
        ]

    # Mixed insert results without external ID: FIFO queue per normalized echoed column tuple
    submitted_cols = list(clean_rows[0].keys()) if clean_rows else []
    all_echo_rows = [*succ_rows, *fail_rows]
    if all_echo_rows and submitted_cols:
        echoed_keys = set().union(*(r.keys() for r in all_echo_rows))
        corr_cols = [c for c in submitted_cols if c in echoed_keys] or submitted_cols
    else:
        corr_cols = submitted_cols

    buckets: dict[tuple[str, ...], deque[WriteOperationResult]] = {}
    ordered_results: list[WriteOperationResult] = []
    for r in succ_rows:
        sig = tuple(_norm_corr_cell(r.get(k), ftypes.get(k)) for k in corr_cols)
        op_res = success(r)
        buckets.setdefault(sig, deque()).append(op_res)
        ordered_results.append(op_res)
    for r in fail_rows:
        sig = tuple(_norm_corr_cell(r.get(k), ftypes.get(k)) for k in corr_cols)
        op_res = WriteOperationResult(
            source_id="",
            status="REJECTED",
            status_code=422,
            error=str(r.get(result_error_field, "Bulk row failed")),
        )
        buckets.setdefault(sig, deque()).append(op_res)
        ordered_results.append(op_res)

    consumed_ids: set[int] = set()
    correlated: list[WriteOperationResult | None] = [None] * len(source_ids)
    unmatched_positions: list[int] = []

    for idx, (sid, crow) in enumerate(zip(source_ids, clean_rows, strict=True)):
        sig = tuple(_norm_corr_cell(crow.get(k), ftypes.get(k)) for k in corr_cols)
        queue = buckets.get(sig)
        if queue:
            matched_op = queue.popleft()
            consumed_ids.add(id(matched_op))
            correlated[idx] = matched_op.model_copy(update={"source_id": sid})
        else:
            unmatched_positions.append(idx)

    if unmatched_positions:
        leftover_ops = [op for op in ordered_results if id(op) not in consumed_ids]
        for pos_idx, op in zip(unmatched_positions, leftover_ops, strict=False):
            correlated[pos_idx] = op.model_copy(update={"source_id": source_ids[pos_idx]})

    return [
        item
        if item is not None
        else WriteOperationResult(
            source_id=source_ids[i],
            status="REJECTED",
            status_code=422,
            error="Unmatched bulk result row",
        )
        for i, item in enumerate(correlated)
    ]


def _infer_semantic_hint(fname: str, raw_ftype: str) -> str | None:
    if raw_ftype in {"email", "phone", "url", "currency"}:
        return raw_ftype
    low = fname.lower()
    for token in ("email", "phone", "mobile"):
        if token in low:
            return "phone" if token == "mobile" else token
    return None


def _parse_bulk_result_stream(resp: httpx.Response, fmt: str) -> list[dict[str, Any]]:
    text = resp.text.strip()
    if not text:
        return []
    if fmt == "json":
        parsed = resp.json()
        return list(parsed) if isinstance(parsed, list) else list(parsed.get("items", []))
    reader = csv.DictReader(io.StringIO(text))
    return [dict(row) for row in reader]


def infer_fields_from_samples(samples: list[dict[str, Any]]) -> list[FieldSchema]:
    """Infer basic FieldSchema list from up to 3 redacted structural sample records."""
    if not samples:
        return [FieldSchema(name="id", field_type=FieldType.STRING, is_primary_key=True)]
    fields: list[FieldSchema] = []
    for k, v in samples[0].items():
        if isinstance(v, bool):
            ftype = FieldType.BOOLEAN
        elif isinstance(v, int):
            ftype = FieldType.INT64
        elif isinstance(v, float):
            ftype = FieldType.FLOAT64
        else:
            ftype = FieldType.STRING
        fields.append(FieldSchema(name=k, field_type=ftype, is_primary_key=(k == "id")))
    return fields
