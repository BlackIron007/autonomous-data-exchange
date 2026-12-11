"""Declarative YAML connector spec supporting REST CRUD, Arazzo chains, and Async Bulk Jobs."""

from __future__ import annotations

import asyncio
import csv
import io
import json
from collections.abc import AsyncIterator, Awaitable, Callable
from typing import Any, Literal

import httpx
import jmespath
import pyarrow as pa
import yaml
from pydantic import BaseModel, Field

from gtadx.auth.broker import ConnectionBroker
from gtadx.auth.oauth import execute_with_auth_refresh
from gtadx.connectors.base import BatchRetryableError, CredentialExpiredError, WriteOperationResult
from gtadx.schema.arrow_codec import entity_to_arrow_schema
from gtadx.schema.ir import (
    EntitySchema,
    FieldSchema,
    FieldType,
    ForeignKeyEdge,
    MappingSpec,
    SchemaCatalog,
    SideEffectDescriptor,
)
from gtadx.security.ssrf import create_guarded_async_client

SleepFn = Callable[[float], Awaitable[None]]


class EndpointOpSpec(BaseModel):
    """Declarative HTTP endpoint template with JMESPath extraction."""

    method: Literal["GET", "POST", "PUT", "PATCH", "DELETE"] = "GET"
    path: str
    items_jmespath: str = "@"
    next_cursor_jmespath: str | None = None
    cursor_param: str = "cursor"
    id_jmespath: str = "id"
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
    max_entities: int = 50
    max_described_entities: int = 25
    max_concurrent_describes: int = 8
    priority_entities: list[str] = Field(default_factory=list)


class YAMLEntitySpec(BaseModel):
    """Declarative schema & endpoint definition for a single entity."""

    name: str = ""
    primary_key: str = "id"
    external_id_field: str | None = None
    soft_delete_field: str | None = None
    fields: list[FieldSchema]
    foreign_keys: list[ForeignKeyEdge] = Field(default_factory=list)
    read: EndpointOpSpec | None = None
    insert: EndpointOpSpec | None = None
    patch: EndpointOpSpec | None = None
    upsert: EndpointOpSpec | None = None
    delete: EndpointOpSpec | None = None
    async_bulk_job: AsyncBulkJobSpec | None = None
    soft_delete_probe: EndpointOpSpec | None = None


class YAMLConnectorSpec(BaseModel):
    """Compile-once declarative YAML adapter executing with zero runtime LLM calls."""

    version: str = "1.0"
    system_name: str
    base_url: str
    auth_profile: str | None = None
    allow_private_network: bool = False
    probe_paths: list[str] = Field(default_factory=list)
    metadata_discovery: MetadataDiscoverySpec | None = None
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
        for ent in self.entities.values():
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
                    if op.next_cursor_jmespath:
                        jmespath.compile(op.next_cursor_jmespath)
            if ent.async_bulk_job is not None:
                jmespath.compile(ent.async_bulk_job.job_id_jmespath)
                jmespath.compile(ent.async_bulk_job.status_jmespath)


class YAMLSpecConnector:
    """Deterministic connector executing declarative YAMLConnectorSpecs."""

    def __init__(
        self,
        spec: YAMLConnectorSpec,
        *,
        broker: ConnectionBroker | None = None,
        inner_transport: httpx.AsyncBaseTransport | None = None,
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
        )
        self._token_client = create_guarded_async_client(
            base_url="",
            allow_private_network=spec.allow_private_network,
            inner_transport=inner_transport,
            follow_redirects=False,
            validate_base_url=False,
        )
        self._catalog: SchemaCatalog | None = None

    async def _request(
        self,
        method: str,
        url: str,
        *,
        headers: dict[str, str] | None = None,
        **kwargs: Any,
    ) -> httpx.Response:
        return await execute_with_auth_refresh(
            self._client,
            method,
            url,
            broker=self.broker,
            auth_profile=self.spec.auth_profile,
            token_client=self._token_client,
            headers=headers,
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
                    results_by_ent[ent].append(
                        WriteOperationResult(
                            source_id=sid,
                            target_id=str(body.get(pk, body.get("id", sid))),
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
        entities: dict[str, EntitySchema] = {}
        for name, ent in self.spec.entities.items():
            entities[name] = EntitySchema(
                name=name,
                primary_key=ent.primary_key,
                external_id_field=ent.external_id_field,
                soft_delete_field=ent.soft_delete_field,
                fields=ent.fields,
                foreign_keys=ent.foreign_keys,
                supports_patch=(ent.patch is not None),
                supports_delete=(ent.delete is not None),
                supports_upsert=(ent.upsert is not None or ent.async_bulk_job is not None),
            )
        if self.spec.metadata_discovery is not None:
            entities = await self._discover_live_metadata(
                md=self.spec.metadata_discovery,
                static_entities=entities,
            )
        self._catalog = SchemaCatalog(
            system_name=self.spec.system_name,
            protocol="yaml_spec",
            entities=entities,
        )
        return self._catalog

    async def _discover_live_metadata(
        self,
        *,
        md: MetadataDiscoverySpec,
        static_entities: dict[str, EntitySchema],
    ) -> dict[str, EntitySchema]:
        """Query live REST catalog and describe prioritized entities within strict latency caps."""
        resp = await self._request("GET", md.list_path)
        if resp.status_code == 404:
            return static_entities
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
            return static_entities
        if not isinstance(payload, dict):
            return static_entities
        raw_objects = jmespath.search(md.objects_jmespath, payload)
        if not isinstance(raw_objects, list) or not raw_objects:
            return static_entities

        candidates: list[dict[str, Any]] = []
        for item in raw_objects:
            if not isinstance(item, dict):
                continue
            obj_name = str(item.get(md.object_name_field) or "").strip()
            if obj_name:
                candidates.append(item)
        if not candidates:
            return static_entities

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
        selected_names = {str(item[md.object_name_field]).strip() for item in ordered}

        entities: dict[str, EntitySchema] = {}
        meta_by_name: dict[str, dict[str, Any]] = {}
        for item in ordered:
            obj_name = str(item[md.object_name_field]).strip()
            meta_by_name[obj_name] = item
            static_ent = static_entities.get(obj_name)
            if static_ent is not None:
                entities[obj_name] = static_ent.model_copy(deep=True)
            else:
                entities[obj_name] = EntitySchema(
                    name=obj_name,
                    primary_key="Id",
                    fields=[
                        FieldSchema(
                            name="Id",
                            field_type=FieldType.STRING,
                            nullable=False,
                            is_primary_key=True,
                            read_only=True,
                        )
                    ],
                    supports_patch=bool(item.get("updateable", False)),
                    supports_delete=bool(item.get("deletable", False)),
                    supports_upsert=False,
                )

        describe_targets = ordered[: max(0, md.max_described_entities)]
        if md.describe_path_template and describe_targets:
            sem = asyncio.Semaphore(max(1, md.max_concurrent_describes))

            async def _fetch_describe(obj_name: str) -> tuple[str, dict[str, Any] | None]:
                path = md.describe_path_template.format(object=obj_name)  # type: ignore[union-attr]
                async with sem:
                    try:
                        d_resp = await self._request("GET", path)
                        if d_resp.status_code != 200 or _is_html_response(d_resp):
                            return obj_name, None
                        data = d_resp.json()
                        return obj_name, data if isinstance(data, dict) else None
                    except CredentialExpiredError:
                        raise
                    except Exception:
                        return obj_name, None

            try:
                described_pairs = await asyncio.wait_for(
                    asyncio.gather(
                        *(
                            _fetch_describe(str(item[md.object_name_field]).strip())
                            for item in describe_targets
                        )
                    ),
                    timeout=3.5,
                )
            except TimeoutError:
                described_pairs = []

            for obj_name, d_payload in described_pairs:
                if not d_payload:
                    continue
                parsed_fields = jmespath.search(md.fields_jmespath, d_payload)
                if not isinstance(parsed_fields, list) or not parsed_fields:
                    continue
                built_fields: list[FieldSchema] = []
                built_fks: list[ForeignKeyEdge] = []
                pk_name = entities[obj_name].primary_key
                ext_id: str | None = entities[obj_name].external_id_field
                for f_item in parsed_fields:
                    if not isinstance(f_item, dict):
                        continue
                    fname = str(f_item.get(md.field_name_field) or "").strip()
                    if not fname:
                        continue
                    raw_ftype = str(f_item.get(md.field_type_field) or "string").strip().lower()
                    is_pk = fname.lower() == "id" or raw_ftype == "id"
                    is_auto = bool(f_item.get("autoNumber", False))
                    is_ext = bool(f_item.get("externalId", False))
                    createable = bool(f_item.get("createable", True))
                    if is_pk:
                        pk_name = fname
                    if is_ext and ext_id is None:
                        ext_id = fname
                    built_fields.append(
                        FieldSchema(
                            name=fname,
                            field_type=_map_remote_field_type(raw_ftype),
                            nullable=bool(f_item.get("nillable", True)),
                            is_primary_key=is_pk,
                            is_external_id=is_ext,
                            is_auto_number=is_auto,
                            read_only=(not createable) or is_pk or is_auto,
                            semantic_hint=_infer_semantic_hint(fname, raw_ftype),
                        )
                    )
                    ref_targets = f_item.get("referenceTo")
                    if isinstance(ref_targets, list):
                        for ref_target in ref_targets:
                            t_name = str(ref_target or "").strip()
                            if t_name and t_name in selected_names:
                                built_fks.append(
                                    ForeignKeyEdge(
                                        source_entity=obj_name,
                                        source_field=fname,
                                        target_entity=t_name,
                                        target_field="Id",
                                        nullable=bool(f_item.get("nillable", True)),
                                    )
                                )
                if built_fields:
                    obj_meta = meta_by_name.get(obj_name, {})
                    prev_ent = entities[obj_name]
                    entities[obj_name] = EntitySchema(
                        name=obj_name,
                        primary_key=pk_name,
                        external_id_field=ext_id,
                        soft_delete_field=prev_ent.soft_delete_field,
                        fields=built_fields,
                        foreign_keys=built_fks,
                        supports_patch=prev_ent.supports_patch or bool(obj_meta.get("updateable")),
                        supports_delete=prev_ent.supports_delete or bool(obj_meta.get("deletable")),
                        supports_upsert=prev_ent.supports_upsert or bool(ext_id),
                    )
        return entities

    async def inspect_side_effects(self) -> list[SideEffectDescriptor]:
        return []

    async def read_batches(
        self, entity: str, *, batch_size: int = 1000
    ) -> AsyncIterator[pa.Table]:
        catalog = self._catalog or await self.discover_schema()
        ent_spec = self.spec.entities[entity]
        if ent_spec.read is None:
            return
        arrow_schema = entity_to_arrow_schema(catalog.entities[entity])
        cursor: str | None = None

        while True:
            params = {ent_spec.read.cursor_param: cursor} if cursor else {}
            resp = await self._request(
                ent_spec.read.method,
                ent_spec.read.path,
                params=params,
            )
            resp.raise_for_status()
            payload = resp.json()
            records = jmespath.search(ent_spec.read.items_jmespath, payload) or []
            if records:
                cols = set(arrow_schema.names)
                norm = [{c: r.get(c) for c in cols} for r in records]
                for i in range(0, len(norm), batch_size):
                    yield pa.Table.from_pylist(norm[i : i + batch_size], schema=arrow_schema)
            if not ent_spec.read.next_cursor_jmespath:
                break
            cursor = jmespath.search(ent_spec.read.next_cursor_jmespath, payload)
            if not cursor:
                break

    async def probe_soft_deleted(
        self, entity: str, key_field: str, key_values: list[str]
    ) -> dict[str, str]:
        """Query soft-delete probe endpoint if declared in YAML spec."""
        ent_spec = self.spec.entities[entity]
        if ent_spec.soft_delete_probe is None:
            return {}
        resp = await self._request(
            ent_spec.soft_delete_probe.method,
            ent_spec.soft_delete_probe.path,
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
    ) -> list[WriteOperationResult]:
        if self._catalog is None:
            await self.discover_schema()
        ent_spec = self.spec.entities[entity]
        if mode == "insert" and ent_spec.async_bulk_job is not None:
            return await self._execute_async_bulk_job(
                ent_spec=ent_spec,
                batch=batch,
                source_id_field=source_id_field,
                idempotency_key=idempotency_key,
            )

        op = ent_spec.insert if mode == "insert" else ent_spec.patch
        if op is None:
            raise ValueError(f"YAML spec for {entity!r} defines no {mode!r} operation")

        extra_headers: dict[str, str] = {}
        if idempotency_key:
            extra_headers["Idempotency-Key"] = idempotency_key

        results: list[WriteOperationResult] = []
        for row in batch.to_pylist():
            payload = dict(row)
            src_id = str(payload.pop(source_id_field, ""))
            if mode == "patch":
                target_id = str(payload.pop(id_field))
                path = op.path.format(id=target_id, **payload)
            else:
                path = op.path.format(**payload)
            resp = await self._request(op.method, path, json=payload, headers=extra_headers)
            if resp.status_code in {429, 502, 503, 504}:
                raise BatchRetryableError(
                    f"YAML endpoint transient HTTP {resp.status_code}",
                    status_code=resp.status_code,
                    retry_after=resp.headers.get("Retry-After"),
                )
            if 200 <= resp.status_code < 300:
                data = resp.json() if resp.content else {}
                minted = jmespath.search(op.id_jmespath, data) if data else None
                results.append(
                    WriteOperationResult(
                        source_id=src_id,
                        target_id=str(minted) if minted is not None else src_id,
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
    ) -> list[WriteOperationResult]:
        """Execute declarative External-ID upsert or async bulk upsert job."""
        ent_spec = self.spec.entities[entity]
        if ent_spec.async_bulk_job is not None:
            return await self._execute_async_bulk_job(
                ent_spec=ent_spec,
                batch=batch,
                source_id_field=source_id_field,
                idempotency_key=idempotency_key,
            )
        op = ent_spec.upsert or ent_spec.patch
        if op is None:
            return await self.write_batch(
                entity,
                batch,
                mode="insert",
                id_field=id_field,
                source_id_field=source_id_field,
                idempotency_key=idempotency_key,
            )
        extra_headers: dict[str, str] = {}
        if idempotency_key:
            extra_headers["Idempotency-Key"] = idempotency_key

        results: list[WriteOperationResult] = []
        for row in batch.to_pylist():
            payload = dict(row)
            src_id = str(payload.pop(source_id_field, ""))
            ext_val = payload.get(external_id_field, payload.get(id_field, ""))
            path = op.path.format(
                id=payload.get(id_field, ext_val),
                external_id=ext_val,
                **payload,
            )
            resp = await self._request(op.method, path, json=payload, headers=extra_headers)
            if 200 <= resp.status_code < 300:
                data = resp.json() if resp.content else {}
                minted = jmespath.search(op.id_jmespath, data) if data else ext_val
                results.append(
                    WriteOperationResult(
                        source_id=src_id,
                        target_id=str(minted),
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
        ent_spec: YAMLEntitySpec,
        batch: pa.Table,
        source_id_field: str,
        idempotency_key: str | None,
    ) -> list[WriteOperationResult]:
        """Run create_job -> upload_batch -> close_job -> poll_status -> fetch_results."""
        job_spec = ent_spec.async_bulk_job
        assert job_spec is not None
        rows = batch.to_pylist()
        if not rows:
            return []

        source_ids = [str(r.get(source_id_field, "")) for r in rows]
        clean_rows = [{k: v for k, v in r.items() if k != source_id_field} for r in rows]

        base_extra: dict[str, str] = {}
        if idempotency_key:
            base_extra["Idempotency-Key"] = idempotency_key

        # 1. Create async bulk job
        create_resp = await self._request(
            job_spec.create_job_method,
            job_spec.create_job_path,
            json=job_spec.create_job_body,
            headers=base_extra,
        )
        create_resp.raise_for_status()
        job_id = str(jmespath.search(job_spec.job_id_jmespath, create_resp.json()))

        # 2. Upload batch payload (CSV, NDJSON, or JSON)
        upload_headers = dict(base_extra)
        if job_spec.upload_format == "csv":
            buf = io.StringIO()
            fieldnames = list(clean_rows[0].keys())
            writer = csv.DictWriter(buf, fieldnames=fieldnames)
            writer.writeheader()
            writer.writerows(clean_rows)
            upload_headers["Content-Type"] = "text/csv"
            up_resp = await self._request(
                job_spec.upload_method,
                job_spec.upload_path_template.format(job_id=job_id),
                content=buf.getvalue().encode("utf-8"),
                headers=upload_headers,
            )
        elif job_spec.upload_format == "ndjson":
            ndjson_body = "\n".join(json.dumps(r, default=str) for r in clean_rows)
            upload_headers["Content-Type"] = "application/x-ndjson"
            up_resp = await self._request(
                job_spec.upload_method,
                job_spec.upload_path_template.format(job_id=job_id),
                content=ndjson_body.encode("utf-8"),
                headers=upload_headers,
            )
        else:
            up_resp = await self._request(
                job_spec.upload_method,
                job_spec.upload_path_template.format(job_id=job_id),
                json=clean_rows,
                headers=upload_headers,
            )
        up_resp.raise_for_status()

        # 3. Close job to trigger server-side processing
        close_resp = await self._request(
            job_spec.close_method,
            job_spec.close_path_template.format(job_id=job_id),
            json=job_spec.close_body,
            headers=base_extra,
        )
        close_resp.raise_for_status()

        # 4. Poll job status with exponential backoff
        final_status = ""
        for attempt in range(job_spec.max_poll_attempts):
            poll_resp = await self._request(
                "GET",
                job_spec.poll_path_template.format(job_id=job_id),
                headers=base_extra,
            )
            poll_resp.raise_for_status()
            final_status = str(jmespath.search(job_spec.status_jmespath, poll_resp.json()))
            if final_status in job_spec.complete_statuses:
                break
            if final_status in job_spec.failed_statuses:
                raise RuntimeError(f"Async bulk job {job_id!r} failed with state {final_status!r}")
            await self._sleep(min(5.0, job_spec.poll_interval_seconds * (1.5**attempt)))
        else:
            raise TimeoutError(f"Async bulk job {job_id!r} timed out (last state={final_status!r})")

        # 5. Fetch both succeeded and failed row streams
        succ_resp = await self._request(
            "GET",
            job_spec.succeeded_results_path_template.format(job_id=job_id),
            headers=base_extra,
        )
        succ_resp.raise_for_status()
        fail_resp = await self._request(
            "GET",
            job_spec.failed_results_path_template.format(job_id=job_id),
            headers=base_extra,
        )
        fail_resp.raise_for_status()

        succ_rows = _parse_bulk_result_stream(succ_resp, job_spec.result_format)
        fail_rows = _parse_bulk_result_stream(fail_resp, job_spec.result_format)

        # Match rows back by external_id / match field or positional order.
        ext_field = ent_spec.external_id_field
        results_by_ext: dict[str, WriteOperationResult] = {}
        results_list: list[WriteOperationResult] = []

        if ext_field:
            for r in succ_rows:
                ext_val = str(r.get(ext_field, ""))
                results_by_ext[ext_val] = WriteOperationResult(
                    source_id="",
                    target_id=str(r.get(job_spec.result_id_field, "")),
                    status="SUCCEEDED",
                    status_code=200,
                    created_payload=r,
                )
            for r in fail_rows:
                ext_val = str(r.get(ext_field, ""))
                results_by_ext[ext_val] = WriteOperationResult(
                    source_id="",
                    status="REJECTED",
                    status_code=422,
                    error=str(r.get(job_spec.result_error_field, "Bulk row failed")),
                )
            for sid, crow in zip(source_ids, clean_rows, strict=True):
                ext_val = str(crow.get(ext_field, ""))
                matched = results_by_ext.get(ext_val)
                if matched is not None:
                    results_list.append(matched.model_copy(update={"source_id": sid}))
                else:
                    results_list.append(
                        WriteOperationResult(
                            source_id=sid,
                            status="REJECTED",
                            error=f"Missing result row for {ext_field}={ext_val}",
                        )
                    )
            return results_list

        # Fallback: order-preserving merge if external_id_field not set
        for idx, sid in enumerate(source_ids):
            if idx < len(succ_rows):
                r = succ_rows[idx]
                results_list.append(
                    WriteOperationResult(
                        source_id=sid,
                        target_id=str(r.get(job_spec.result_id_field, "")),
                        status="SUCCEEDED",
                        status_code=200,
                        created_payload=r,
                    )
                )
            else:
                f_idx = idx - len(succ_rows)
                err = (
                    str(fail_rows[f_idx].get(job_spec.result_error_field, "Bulk row failed"))
                    if f_idx < len(fail_rows)
                    else "Unknown bulk failure"
                )
                results_list.append(
                    WriteOperationResult(
                        source_id=sid, status="REJECTED", status_code=422, error=err
                    )
                )
        return results_list

    async def compensate(
        self,
        entity: str,
        *,
        action: Literal["delete", "patch_null"],
        target_id: str,
        patch_fields: dict[str, Any] | None = None,
    ) -> None:
        ent_spec = self.spec.entities[entity]
        if action == "patch_null" and ent_spec.patch and patch_fields:
            path = ent_spec.patch.path.format(id=target_id)
            resp = await self._request(
                ent_spec.patch.method,
                path,
                json=dict.fromkeys(patch_fields, None),
            )
            if resp.status_code not in {200, 204, 404}:
                resp.raise_for_status()
        elif action == "delete" and ent_spec.delete:
            path = ent_spec.delete.path.format(id=target_id)
            resp = await self._request(ent_spec.delete.method, path)
            if resp.status_code not in {200, 204, 404}:
                resp.raise_for_status()

    async def aclose(self) -> None:
        await self._client.aclose()
        await self._token_client.aclose()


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


def _map_remote_field_type(raw_type: str) -> FieldType:
    low = raw_type.strip().lower()
    if low in {"int", "integer", "long", "int64"}:
        return FieldType.INT64
    if low in {"double", "currency", "percent", "decimal", "float", "float64", "number"}:
        return FieldType.FLOAT64
    if low in {"boolean", "bool"}:
        return FieldType.BOOLEAN
    if low == "date":
        return FieldType.DATE
    if low in {"datetime", "timestamp"}:
        return FieldType.DATETIME
    return FieldType.STRING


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
