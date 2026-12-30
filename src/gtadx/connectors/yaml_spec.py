"""Declarative YAML connector spec supporting REST CRUD, Arazzo chains, and Async Bulk Jobs."""

from __future__ import annotations

import asyncio
import csv
import io
import json
import math
import re
import urllib.parse
from collections import Counter
from collections.abc import AsyncIterator, Awaitable, Callable
from datetime import UTC, date, datetime
from typing import Any, Literal

import httpx
import jmespath
import pyarrow as pa
import yaml
from pydantic import BaseModel, Field, StrictBool

from gtadx.auth.broker import ConnectionBroker
from gtadx.connectors.base import (
    BatchAtomicFailureError,
    BatchRetryableError,
    BulkJobFailedError,
    CompensateBatchResult,
    CompensationEvidence,
    CompensationReceipt,
    CredentialExpiredError,
    WriteEffect,
    WriteEvidence,
    WriteOperationResult,
    ambiguous_write_status,
    check_atomic_results,
    compensate_singly,
    compensation_request,
    destination_id,
    filter_writable_batch_columns,
    graph_edges_by_member,
    http_create_effect,
    uncertain_write,
)
from gtadx.connectors.http_receipts import CreationReceipt, compensation_response, receipt_body
from gtadx.connectors.http_resilience import (
    HTTPWritePolicy,
    request_with_transient_retry,
    resource_segment,
    write_headers,
)
from gtadx.connectors.identity import (
    DestinationCoverage,
    active_destination,
    fingerprint,
    validate_local_selectors,
)
from gtadx.connectors.probe import DISCOVERY_TIMEOUT
from gtadx.connectors.yaml_receipts import receipt_paths
from gtadx.schema.arrow_codec import (
    entity_to_arrow_schema,
    source_identities,
    source_records,
    source_scalar,
)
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
from gtadx.strict_json import DisputedRow, SourceEvidenceError, SourcePage, same_json, strict_json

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
    client_assigned_id: StrictBool = False
    write_policy: HTTPWritePolicy = HTTPWritePolicy()
    depends_on: list[str] = Field(default_factory=list)

    def receipt(
        self, id_field: str, schema: EntitySchema | None, *,
        upsert: bool = False, update_only: bool = False,
        patch_fields: tuple[str, ...] | None = None,
    ) -> CreationReceipt:
        paths = receipt_paths(self.id_jmespath, self.created_jmespath)
        relationships = tuple(e.source_field for e in schema.foreign_keys) if schema else ()
        return CreationReceipt(
            id_field=id_field, extract_id=paths.identity, extract_created=paths.created,
            layers=paths.layers,
            indexed_root=bool(paths.parent) and isinstance(paths.parent[0], int),
            relationships=patch_fields if patch_fields is not None else relationships,
            client_assigned=self.client_assigned_id, upsert=upsert, update_only=update_only,
        )


class AsyncBulkJobSpec(BaseModel):
    """Declarative multi-step Async Bulk Job (Salesforce Bulk 2.0 / Workday / Snowflake)."""

    create_job_path: str
    create_write_policy: HTTPWritePolicy = HTTPWritePolicy()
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
    processed_count_jmespath: str | None = None
    complete_statuses: list[str] = Field(default_factory=lambda: ["JobComplete", "COMPLETED"])
    failed_statuses: list[str] = Field(default_factory=lambda: ["Failed", "Aborted", "FAILED"])
    succeeded_results_path_template: str
    failed_results_path_template: str
    result_format: Literal["csv", "json"] = "csv"
    result_id_field: str = "sf__Id"
    result_created_field: str | None = None
    results_in_input_order: bool = Field(default=False, strict=True)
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
    absent_codes: frozenset[str] = frozenset()
    refusal_codes: frozenset[str] = frozenset()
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
            for op, write in (
                (ent.read, False), (ent.insert, True), (ent.patch, True),
                (ent.upsert, True), (ent.delete, False), (ent.soft_delete_probe, False),
            ):
                if op is not None:
                    jmespath.compile(op.items_jmespath)
                    if write:
                        receipt_paths(op.id_jmespath, op.created_jmespath)
                    else:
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
                if ent.async_bulk_job.processed_count_jmespath:
                    jmespath.compile(ent.async_bulk_job.processed_count_jmespath)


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

    def destination_address(self, schema: EntitySchema) -> str:
        spec = self._resolve_entity_spec(schema.name)
        batch = spec.batch_delete
        return fingerprint(
            str(self._client.base_url), self.spec.auth_profile, schema.name,
            [(op.method, op.path, op.id_jmespath) if op else None
             for op in (spec.insert, spec.upsert, spec.patch, spec.delete)],
            batch.model_dump(mode="json", exclude={"chunk_size", "absent_codes", "refusal_codes"})
            if batch else None,
            sorted(batch.absent_codes) if batch else [],
            sorted(batch.refusal_codes) if batch else [],
        )

    async def refresh_destination_catalog(self, entities: set[str]) -> SchemaCatalog:
        self._catalog_seeded = False
        self._described_cache.clear()
        catalog = await self.discover_schema()
        missing = [e for e in entities
                   if e in catalog.entities and not catalog.entities[e].is_described]
        if missing:
            await self.describe_entities(missing)
        return catalog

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

        if sum(map(len, rows_by_ent.values())) > cg.max_subrequests:
            raise BatchAtomicFailureError(
                "Atomic request exceeds configured capacity", evidence=WriteEvidence.NOT_APPLIED,
            )
        for ent in cluster_entities:
            ent_spec = self.spec.entities[ent]
            if ent_spec.insert is None:
                raise ValueError(f"Composite graph entity {ent!r} missing insert path")
            for row in rows_by_ent.get(ent, []):
                sid = str(row.get("__source_id", ""))
                ref_id = f"{cg.reference_prefix}{ent}_{sid}"
                if ref_id in meta_by_ref:
                    raise BatchAtomicFailureError(
                        "Duplicate graph reference", evidence=WriteEvidence.NOT_APPLIED,
                    )
                ref_lookup[(ent, sid)] = ref_id
                meta_by_ref[ref_id] = (ent, sid, ent_spec.primary_key)

        for ent in cluster_entities:
            ent_spec = self.spec.entities[ent]
            assert ent_spec.insert is not None
            tgt_schema = target_catalog.entities[ent]
            relationships = graph_edges_by_member(tgt_schema, mapping)
            for row in rows_by_ent.get(ent, []):
                sid = str(row.get("__source_id", ""))
                ref_id = f"{cg.reference_prefix}{ent}_{sid}"
                body = {k: v for k, v in row.items() if k != "__source_id"}
                for fk in relationships(sid):
                    raw_ref = body.get(fk.source_field)
                    if raw_ref is None:
                        continue
                    parent_ref_id = ref_lookup.get((fk.target_entity, str(raw_ref)))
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
        payload = receipt_body(resp)
        expected = {
            e: tuple(str(row["__source_id"]) for row in rows_by_ent.get(e, []))
            for e in cluster_entities
        }
        graphs = payload.get("graphs") if isinstance(payload, dict) else None
        if (
            not isinstance(graphs, list) or len(graphs) != 1 or not isinstance(graphs[0], dict)
            or graphs[0].get("graphId") != "g0" or ambiguous_write_status(resp.status_code)
            or type(graphs[0].get("isSuccessful")) is not bool
        ):
            return check_atomic_results(expected, None)

        graph = graphs[0]
        success = graph["isSuccessful"]
        response = graph.get("graphResponse", {})
        items = response.get("compositeResponse", []) if isinstance(response, dict) else None
        if not isinstance(items, list) or (success and (
            payload.get("errors") or graph.get("errors") or response.get("errors")
        )):
            return check_atomic_results(expected, None)
        results: dict[str, list[WriteOperationResult]] = {e: [] for e in cluster_entities}
        seen = set()
        for item in items:
            if not isinstance(item, dict):
                return check_atomic_results(expected, None)
            ref = item.get("referenceId")
            sc = item.get("httpStatusCode")
            if (
                not isinstance(ref, str) or ref not in meta_by_ref or ref in seen
                or type(sc) is not int or ambiguous_write_status(sc) or sc == 429
            ):
                return check_atomic_results(expected, None)
            seen.add(ref)
            ent, sid, pk = meta_by_ref[ref]
            body = item.get("body")
            if not success:
                details = body if isinstance(body, list) else [body]
                if not 400 <= sc < 500 or any(
                    isinstance(detail, dict) and (
                        detail.get("success") or detail.get("created")
                        or pk in detail or "id" in detail
                    ) for detail in details
                ):
                    return check_atomic_results(expected, None)
                continue
            if (
                not 200 <= sc < 300 or not isinstance(body, dict)
                or body.get("success", True) is not True or body.get("errors") or body.get("error")
                or (sc == 201 and body.get("created", True) is not True)
                or (pk in body and "id" in body and body[pk] != body["id"])
            ):
                return check_atomic_results(expected, None)
            minted = body.get(pk, body.get("id"))
            results[ent].append(WriteOperationResult(
                source_id=sid, target_id=destination_id(minted),
                effect=http_create_effect(sc, minted), status="SUCCEEDED",
                status_code=sc, created_payload=body,
            ))
        if not success:
            # The matching envelope proves rollback even if processing stopped early.
            for ent, sid, _ in meta_by_ref.values():
                results[ent].append(WriteOperationResult(
                    source_id=sid, status="REJECTED", evidence=WriteEvidence.NOT_APPLIED,
                    status_code=422, error="Atomic graph rolled back.",
                ))
        return check_atomic_results(expected, results)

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
            payload = strict_json(resp.content)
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
                    data = strict_json(d_resp.content)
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
            resp = await self._request(
                probe.method, probe.path, params=params or None, read_only=True
            )
            if resp.status_code == 401:
                raise CredentialExpiredError(
                    "Authentication expired while checking destination rules.",
                    profile_name=self.spec.auth_profile or "",
                    status_code=401,
                )
            # Restricted orgs (Tooling/Metadata 403/404/400) degrade cleanly to empty warnings
            if resp.status_code >= 400 or _is_html_response(resp):
                return []
            payload = strict_json(resp.content)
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

        def decode(column: str, value: Any) -> Any:
            return _coerce_arrow_value(value, field_types.get(column, FieldType.STRING))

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

        def read_page(raw: bytes) -> tuple[Any, list[dict[str, Any]]]:
            page = SourcePage(raw)
            selected = jmespath.search(read_op.items_jmespath, page.body)
            return page.body, page.rows(selected)

        def continuation(expr: str | None, payload: Any) -> str | None:
            if not expr:
                return None
            value = jmespath.search(expr, payload)
            if value is None or value == "":
                return None
            if type(value) is int and expr == read_op.next_cursor_jmespath:
                return str(value)
            if not isinstance(value, str):
                raise SourceEvidenceError("Invalid source pagination evidence")
            return value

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
                        read_only=True,
                        params=params or None,
                    )
                resp.raise_for_status()
                payload, records = read_page(resp.content)
                if records:
                    if cap is not None:
                        records = records[: max(0, cap - yielded)]
                    rows = records
                    for i in range(0, len(rows), batch_size):
                        yield source_records(rows[i : i + batch_size], arrow_schema, decode=decode)
                    yielded += len(rows)
                if cap is not None and yielded >= cap:
                    break
                next_url = continuation(read_op.next_url_jmespath, payload)
                if next_url:
                    continue
                cursor = continuation(read_op.next_cursor_jmespath, payload)
                if not cursor:
                    break
            return

        # Wide-object chunked read (>5,500 chars): execute field chunks cleanly and merge by PK
        merged_order: list[str] = []
        merged_by_pk: dict[str, dict[str, Any]] = {}
        pk_type = arrow_schema.field(pk_name).type
        owners = {name: i for i, chunk in enumerate(chunks) for name in chunk if name != pk_name}
        conflicts: dict[str, dict[str, list[Any]]] = {}
        identities = source_identities.get()
        staging = identities is not None

        def dispute(key: str, name: str, *observations: Any) -> None:
            values = conflicts.setdefault(key, {}).setdefault(name, [])
            if identities and name in identities:
                values.extend(v for v in observations if type(v) in (str, int))

        missing = object()
        for chunk_idx, chunk_cols in enumerate(chunks):
            seen: set[str] = set()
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
                        read_only=True,
                        params=params or None,
                    )
                resp.raise_for_status()
                payload, records = read_page(resp.content)
                if records:
                    if cap is not None:
                        records = records[: max(0, cap - chunk_yielded)]
                    repeats = []
                    for rec in records:
                        raw_pk = source_scalar(rec.get(pk_name), pk_type)
                        if raw_pk is None or not str(raw_pk).strip():
                            raise SourceEvidenceError(f"Invalid wide key {entity}.{pk_name}")
                        pk_key = str(raw_pk)
                        if pk_key in seen:
                            dispute(pk_key, pk_name)
                            # A second occurrence within one field request can
                            # carry a competing alternate. Stream it to staging
                            # instead of dropping its evidence during assembly.
                            if staging:
                                repeats.append(rec)
                            continue
                        seen.add(pk_key)
                        if pk_key not in merged_by_pk:
                            if chunk_idx:
                                raise SourceEvidenceError(
                                    f"Wide membership changed for {entity}.{pk_name}"
                                )
                            merged_by_pk[pk_key] = {}
                            merged_order.append(pk_key)
                        merged = merged_by_pk[pk_key]
                        if isinstance(rec, DisputedRow):
                            for name, observations in rec.disputed.items():
                                dispute(pk_key, name, *observations)
                        # The owning chunk must corroborate any unsolicited value.
                        # Omission from a disjoint chunk carries no information.
                        for name in chunk_cols:
                            if name in merged and name not in rec:
                                dispute(pk_key, name)
                        for name, value in rec.items():
                            previous = merged.get(name, missing)
                            if previous is missing:
                                if owners.get(name, chunk_idx) < chunk_idx:
                                    dispute(pk_key, name)
                                merged[name] = value
                            elif not same_json(previous, value):
                                # The assembled value stays in merged until finalization.
                                dispute(pk_key, name, value)
                    chunk_yielded += len(records)
                    for i in range(0, len(repeats), batch_size):
                        yield source_records(
                            repeats[i : i + batch_size], arrow_schema, decode=decode
                        )
                if cap is not None and chunk_yielded >= cap:
                    break
                next_url = continuation(read_op.next_url_jmespath, payload)
                if next_url:
                    continue
                cursor = continuation(read_op.next_cursor_jmespath, payload)
                if not cursor:
                    break

            if seen != merged_by_pk.keys():
                raise SourceEvidenceError(f"Wide membership changed for {entity}.{pk_name}")

        for key, fields in conflicts.items():
            merged_by_pk[key] = DisputedRow(merged_by_pk[key], fields)
            if staging and pk_name in fields:
                # Every fragment already validated to this same canonical key.
                # Keep the dispute bitmap and an address for the grouped hold.
                merged_by_pk[key][pk_name] = key
        for i in range(0, len(merged_order), batch_size):
            rows = [merged_by_pk[key] for key in merged_order[i : i + batch_size]]
            yield source_records(rows, arrow_schema, decode=decode)

    def can_read_destination(self, entity: str) -> bool:
        return self._resolve_entity_spec(entity).read is not None

    async def verify_records_exist(self, entity: str, target_ids: list[str]) -> int | None:
        """Verify how many of this run's target_ids exist in destination in bounded chunks."""
        clean_ids = list(
            dict.fromkeys(str(i) for i in target_ids if i is not None and str(i).strip())
        )
        read_op = self._resolve_entity_spec(entity).read
        if read_op is None:
            return None
        if not clean_ids:
            return 0
        catalog = self._catalog or await self.discover_schema()
        pk_name = catalog.entities[entity].primary_key

        coverage = DestinationCoverage(clean_ids)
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
                        resp = await self._request(
                            read_op.method, path, params=params, read_only=True
                        )
                    resp.raise_for_status()
                    payload = strict_json(resp.content)
                    records = jmespath.search(read_op.items_jmespath, payload) or []
                    for rec in records:
                        if isinstance(rec, dict) and pk_name in rec and rec[pk_name] is not None:
                            coverage.observe(destination_id(rec[pk_name]))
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
            return coverage.count()

        async for batch in self.read_batches(entity, batch_size=2000, columns=[pk_name]):
            if pk_name not in batch.column_names:
                continue
            for val in batch.column(pk_name).to_pylist():
                coverage.observe(destination_id(val))
        return coverage.count()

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
            read_only=True,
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

        if mode == "patch" and (
            "{id}" not in op.path or op.method not in {"PATCH", "PUT", "POST"}
        ):
            raise ValueError("A patch endpoint must address the destination key")
        # A cycle patch carries exactly the submitted relationship fields, even
        # when discovery supplied richer metadata than the endpoint template.
        receipt = op.receipt(
            id_field, ent_schema,
            patch_fields=tuple(filtered.column_names) if mode == "patch" else None,
        )
        results: list[WriteOperationResult] = []
        for idx, row in enumerate(filtered.to_pylist(), start=resume_offset):
            payload = dict(row)
            src_id = str(payload.pop(source_id_field, ""))
            if mode == "patch":
                target_id = destination_id(payload.pop(id_field))
                if target_id is None:
                    raise ValueError("Missing patch selector")
                path = op.path.format(entity=entity, id=resource_segment(target_id), **payload)
            else:
                path = op.path.format(entity=entity, **payload)
            row_idem = f"{idempotency_key}:{idx}" if idempotency_key else None
            resp = await op.write_policy.send_row(
                self._request, op.method, path, payload,
                row_idem if self._supports_idempotency_key else None, results,
                receipt=receipt, patch_request=mode == "patch",
            )
            results.append(receipt.result(
                src_id, resp, payload, op.write_policy, results,
                patch_selector=target_id if mode == "patch" else None,
            ))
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
        receipt = op.receipt(id_field, ent_schema, upsert=True, update_only=ent_spec.upsert is None)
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
            resp = await op.write_policy.send_row(
                self._request, op.method, path, payload,
                row_idem if self._supports_idempotency_key else None, results, receipt=receipt,
            )
            results.append(receipt.result(src_id, resp, payload, op.write_policy, results))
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
            except _InvalidBulkStreamError:
                # The job may have committed. Keep other chunks independently settled.
                chunk_res = [uncertain_write(sid) for sid in chunk_sids]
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
        key = idempotency_key if self._supports_idempotency_key else None
        base_extra = write_headers(key)
        extract_job = jmespath.compile(job_spec.job_id_jmespath).search
        job_receipt = CreationReceipt("id", extract_id=extract_job)
        create_resp = await self._request(
            job_spec.create_job_method,
            job_spec.create_job_path.format(entity=entity),
            json=job_body, headers=base_extra, write_policy=job_spec.create_write_policy,
            read_only=False, accept_refusal=job_receipt.allows_refusal,
        )
        if not create_resp.is_success:
            if not job_receipt.allows_refusal(create_resp):
                return [uncertain_write(sid) for sid in source_ids]
            job_spec.create_write_policy.check_rate_limit(create_resp)
            return [job_spec.create_write_policy.failure(sid, create_resp) for sid in source_ids]
        try:
            body = receipt_body(create_resp)
            job_id = destination_id(extract_job(body))
            if isinstance(body, dict) and (
                body.get("success", True) is not True or body.get("applied", True) is not True
                or body.get("errors") or body.get("error")
                or ("id" in body and destination_id(body["id"]) != job_id)
            ):
                job_id = None
        except (ValueError, TypeError):
            job_id = None
        # Templates interpolate one opaque path segment. Never follow a malformed receipt.
        if job_id is None or job_id in {".", ".."} or not re.fullmatch(
            r"[A-Za-z0-9._~!$&'()*+,;=:@-]+", job_id
        ):
            return [uncertain_write(sid) for sid in source_ids]

        # 2. Upload batch payload (CSV, NDJSON, or JSON)
        ent_schema = self._catalog.entities.get(entity) if self._catalog else None
        field_types = (
            {f.name: f.field_type for f in ent_schema.fields} if ent_schema is not None else {}
        )
        upload_headers = write_headers(f"{key}:upload" if key else None)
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
        # Never restart an existing job on a later step's refusal or lost reply.
        if not up_resp.is_success:
            return [uncertain_write(sid) for sid in source_ids]

        # 3. Close job to trigger server-side processing
        close_resp = await self._request(
            job_spec.close_method,
            job_spec.close_path_template.format(job_id=job_id, entity=entity),
            json=job_spec.close_body,
            headers=write_headers(f"{key}:close" if key else None),
        )
        if not close_resp.is_success:
            return [uncertain_write(sid) for sid in source_ids]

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
            poll_json = receipt_body(poll_resp)
            if not isinstance(poll_json, dict):
                return [uncertain_write(sid) for sid in source_ids]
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
                    submitted_fields=fieldnames,
                    ignore_errors=True,
                )
                count = (
                    jmespath.search(job_spec.processed_count_jmespath, poll_json)
                    if job_spec.processed_count_jmespath else None
                )
                confirmed_empty = type(count) is int and count == 0
                if confirmed_empty and succ_rows:
                    return [uncertain_write(sid) for sid in source_ids]
                if fail_rows or succ_rows:
                    return _correlate_bulk_results(
                        source_ids=source_ids,
                        clean_rows=clean_rows,
                        succ_rows=succ_rows,
                        fail_rows=fail_rows,
                        external_id_field=ext_field if can_upsert else None,
                        result_id_field=job_spec.result_id_field,
                        result_created_field=job_spec.result_created_field,
                        results_in_input_order=job_spec.results_in_input_order,
                        result_error_field=job_spec.result_error_field,
                        field_types=field_types,
                    )
                failure = BulkJobFailedError(
                    job_id=job_id,
                    state=final_status,
                    error_message=upstream_msg
                    or f"Async bulk job failed with state {final_status!r}",
                    entity=entity,
                )
                if confirmed_empty:
                    failure.confirmed_rejected_ids = tuple(source_ids)
                raise failure
            await self._sleep(min(5.0, job_spec.poll_interval_seconds * (1.5**attempt)))
        else:
            raise TimeoutError(f"Async bulk job {job_id!r} timed out (last state={final_status!r})")

        # 5. Fetch both succeeded and failed row streams
        succ_rows, fail_rows = await self._fetch_async_bulk_results(
            entity=entity,
            job_id=job_id,
            job_spec=job_spec,
            headers=base_extra,
            submitted_fields=fieldnames,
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
            results_in_input_order=job_spec.results_in_input_order,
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
        submitted_fields: list[str],
        ignore_errors: bool,
    ) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
        """Fetch succeeded and failed async bulk result streams cleanly."""
        succ_rows: list[dict[str, Any]] = []
        fail_rows: list[dict[str, Any]] = []
        missing = 0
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
                if ignore_errors and resp.status_code == 404:
                    missing += 1
                    continue
                resp.raise_for_status()
            except (httpx.HTTPError, BatchRetryableError) as exc:
                raise _InvalidBulkStreamError from exc
            # A malformed result stream cannot prove an empty failed job.
            try:
                required = job_spec.result_error_field if is_fail else job_spec.result_id_field
                parsed = _parse_bulk_result_stream(
                    resp, job_spec.result_format, required, submitted_fields,
                )
            except (ValueError, csv.Error, LookupError) as exc:
                raise _InvalidBulkStreamError from exc
            if is_fail:
                fail_rows = parsed
            else:
                succ_rows = parsed
        if missing == 1:
            raise _InvalidBulkStreamError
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

    def compensation_chunk_size(self, entity: str, action: str) -> int:
        batch = self._resolve_entity_spec(entity).batch_delete
        return max(1, min(200, batch.chunk_size)) if action == "delete" and batch else 200

    async def _compensate_single(
        self, entity: str, *, action: Literal["delete", "patch_null"],
        target_id: str, patch_fields: dict[str, Any] | None = None,
    ) -> CompensationReceipt:
        request = compensation_request(entity, action, target_id, patch_fields)
        spec = self._resolve_entity_spec(entity)
        op = spec.delete if action == "delete" else spec.patch
        if (
            not op or op.method != ("DELETE" if action == "delete" else "PATCH")
            or not op.path.endswith("/{id}") or spec.primary_key in request.fields
        ):
            return request.with_evidence(CompensationEvidence.UNSUPPORTED)
        path = op.path.format(entity=resource_segment(entity), id=resource_segment(target_id))
        kwargs = {"json": dict.fromkeys(request.fields)} if request.fields else {}
        response = await self._request(op.method, path, read_only=False, **kwargs)
        return compensation_response(request, response, spec.primary_key)

    async def compensate_batch(
        self, entity: str, *, action: Literal["delete", "patch_null"],
        target_ids: list[str], patch_fields_by_id: dict[str, dict[str, Any]] | None = None,
        on_chunk_done: Callable[[list[str], dict[str, str]], None] | None = None,
        concurrency: int = 8,
    ) -> CompensateBatchResult:
        spec = self._resolve_entity_spec(entity)
        if len(target_ids) != len(set(target_ids)):
            raise ValueError("Duplicate Undo selector")
        identity = active_destination.get()
        if identity is None:
            validate_local_selectors(
                EntitySchema(name=entity, primary_key=spec.primary_key, fields=spec.fields),
                target_ids,
            )
        if identity is not None and (
            not self._catalog or entity not in self._catalog.entities
            or identity.resource != self.destination_address(self._catalog.entities[entity])
            or len(identity.keys) != 1 or spec.primary_key != identity.keys[0][0]
        ):
            result = CompensateBatchResult()
            result.extend([
                compensation_request(
                    entity, action, tid, (patch_fields_by_id or {}).get(tid),
                ).with_evidence(CompensationEvidence.UNSUPPORTED) for tid in target_ids
            ], on_chunk_done)
            return result
        batch = spec.batch_delete if action == "delete" else None
        if not batch:
            return await compensate_singly(
                self._compensate_single, entity, action=action, target_ids=target_ids,
                patch_fields_by_id=patch_fields_by_id, on_chunk_done=on_chunk_done,
                concurrency=concurrency, chunk_size=200,
            )
        result = CompensateBatchResult()
        size = self.compensation_chunk_size(entity, action)
        path = batch.path.format(entity=resource_segment(entity))
        for start in range(0, len(target_ids), size):
            ids = target_ids[start:start + size]
            requests = [compensation_request(entity, action, tid) for tid in ids]
            if any("," in tid for tid in ids) or batch.ids_param in batch.extra_params:
                result.extend([
                    r.with_evidence(CompensationEvidence.UNSUPPORTED) for r in requests
                ], on_chunk_done)
                continue
            params = {batch.ids_param: ",".join(ids), **batch.extra_params}
            try:
                response = await self._request(batch.method, path, params=params, read_only=False)
                if response.status_code == 405 and not response.content:
                    fallback = await compensate_singly(
                        self._compensate_single, entity, action=action, target_ids=ids,
                        concurrency=concurrency,
                    )
                    receipts = fallback.receipts
                else:
                    receipts = _batch_delete_receipts(response, requests, batch)
            except Exception:
                receipts = requests
            result.extend(receipts, on_chunk_done)
        return result

    async def compensate(
        self, entity: str, *, action: Literal["delete", "patch_null"],
        target_id: str | None = None, target_ids: list[str] | None = None,
        patch_fields: dict[str, Any] | None = None,
    ) -> CompensateBatchResult | CompensationReceipt:
        if target_ids is not None:
            return await self.compensate_batch(
                entity, action=action, target_ids=target_ids,
                patch_fields_by_id=(dict.fromkeys(target_ids, patch_fields)
                                    if patch_fields else None),
            )
        if active_destination.get() is None:
            spec = self._resolve_entity_spec(entity)
            validate_local_selectors(
                EntitySchema(name=entity, primary_key=spec.primary_key, fields=spec.fields),
                [target_id or ""],
            )
        return await self._compensate_single(
            entity, action=action, target_id=target_id or "", patch_fields=patch_fields,
        )

    async def aclose(self) -> None:
        await self._client.aclose()
        await self._token_client.aclose()


def _batch_delete_receipts(
    response: httpx.Response, requests: list[CompensationReceipt], spec: BatchDeleteSpec,
) -> list[CompensationReceipt]:
    payload = receipt_body(response)
    if response.status_code != 200 or not isinstance(payload, list):
        return requests
    indexed = {}
    for item in payload:
        tid = destination_id(item.get("id")) if isinstance(item, dict) else None
        if not tid or tid in indexed:
            return requests
        indexed[tid] = item
    if indexed.keys() != {r.target_id for r in requests} or len(indexed) != len(requests):
        return requests

    def classify(item: dict) -> CompensationEvidence:
        if item.keys() - {"id", "success", "errors"}:
            return CompensationEvidence.UNCERTAIN
        errors = item.get("errors", [])
        if item.get("success") is True and errors == []:
            return CompensationEvidence.VERIFIED
        if item.get("success") is False and isinstance(errors, list) and errors:
            codes = set()
            for err in errors:
                if not isinstance(err, dict) or err.keys() - {
                    "code", "statusCode", "message", "fields",
                }:
                    return CompensationEvidence.UNCERTAIN
                values = [err[k] for k in ("code", "statusCode") if k in err]
                if len(values) != 1 or not isinstance(values[0], str) or not values[0].strip():
                    return CompensationEvidence.UNCERTAIN
                codes.add(values[0])
            if codes <= spec.absent_codes - spec.refusal_codes:
                return CompensationEvidence.ABSENT
            if codes <= spec.refusal_codes - spec.absent_codes:
                return CompensationEvidence.NOT_APPLIED
        return CompensationEvidence.UNCERTAIN

    return [r.with_evidence(classify(indexed[r.target_id])) for r in requests]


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
    results_in_input_order: bool = False,
    field_types: dict[str, FieldType] | None = None,
) -> list[WriteOperationResult]:
    """Correlate async bulk job succeeded/failed results cleanly back to source_ids."""
    ftypes = field_types or {}

    rows = succ_rows + fail_rows
    if not rows or len(clean_rows) != len(source_ids):
        return [uncertain_write(sid) for sid in source_ids]

    def conflicting_failure(row: dict[str, Any], original: dict[str, Any]) -> bool:
        # A failure can describe a lost receipt. Only discount an ID echoed
        # from this same input field. A creation claim still conflicts.
        flag = row.get(result_created_field) if result_created_field else None
        if isinstance(flag, str):
            flag = flag.strip().lower()
        if flag is not None and flag is not False and flag not in ("", "false"):
            return True
        tid = row.get(result_id_field)
        if tid is None or (isinstance(tid, str) and not tid.strip()):
            return False
        submitted_id = destination_id(original.get(result_id_field))
        return submitted_id is None or destination_id(tid) != submitted_id

    def result(input_index: int, index: int) -> WriteOperationResult:
        sid = source_ids[input_index]
        row = rows[index]
        if index >= len(succ_rows):
            if conflicting_failure(row, clean_rows[input_index]):
                return uncertain_write(sid)
            return WriteOperationResult(
                source_id=sid,
                status="REJECTED",
                evidence=WriteEvidence.NOT_APPLIED,
                status_code=422,
                error=str(row.get(result_error_field) or "Bulk row failed"),
            )
        tid = row.get(result_id_field)
        if type(tid) not in (int, str) or not str(tid).strip() or row.get(result_error_field):
            return uncertain_write(sid)
        flag = row.get(result_created_field) if result_created_field else None
        return WriteOperationResult(
            source_id=sid,
            target_id=str(tid),
            effect=_reported_effect(flag, tid),
            status="SUCCEEDED",
            status_code=200,
            created_payload=row,
        )

    if external_id_field:
        columns = [external_id_field]
    else:
        # Only compare submitted fields echoed by the service. Result metadata
        # cannot identify an input. Missing cells must not match empty values.
        echoed = {key for row in rows for key in row}
        echoed.difference_update({result_id_field, result_error_field, result_created_field})
        columns = [key for key in clean_rows[0] if key in echoed] if clean_rows else []

    def signature(row: dict[str, Any]) -> tuple[str, ...] | None:
        if not columns or any(key not in row for key in columns):
            return None
        values = tuple(
            _norm_corr_cell(row[k], ftypes[k])
            if ftypes.get(k) in {FieldType.BOOLEAN, FieldType.DATE, FieldType.FLOAT64}
            else _format_csv_cell(row[k], field_type=ftypes.get(k))
            for k in columns
        )
        # An explicitly echoed blank is meaningful for a validation failure.
        # A blank external key cannot establish identity.
        return None if external_id_field and not values[0].strip() else values

    inputs = [signature(row) for row in clean_rows]
    outputs = [signature(row) for row in rows]
    # Split streams lose their interleaving. A declared order can resolve
    # identical insert echoes only when every available signature agrees.
    if (
        results_in_input_order is True
        and not external_id_field
        and len(rows) == len(source_ids)
        and not (succ_rows and fail_rows)
        and (not columns or inputs == outputs)
    ):
        return [result(i, i) for i in range(len(source_ids))]
    submitted = Counter(inputs)
    returned = Counter(outputs)
    positions = {key: i for i, key in enumerate(outputs)}
    correlated = [
        result(i, positions[key])
        if (
            key is not None
            and submitted[key] == returned[key] == 1
            and (positions[key] >= len(succ_rows) or any(value.strip() for value in key))
        )
        else uncertain_write(source_ids[i])
        for i, key in enumerate(inputs)
    ]
    # A surplus possible write cannot disappear just because every input also matched.
    surplus = any(
        key not in submitted and (i < len(succ_rows) or conflicting_failure(rows[i], {}))
        for i, key in enumerate(outputs)
    )
    if surplus and not any(r.status == "UNCERTAIN" for r in correlated):
        return [uncertain_write(sid) for sid in source_ids]
    return correlated


def _infer_semantic_hint(fname: str, raw_ftype: str) -> str | None:
    if raw_ftype in {"email", "phone", "url", "currency"}:
        return raw_ftype
    low = fname.lower()
    for token in ("email", "phone", "mobile"):
        if token in low:
            return "phone" if token == "mobile" else token
    return None


class _InvalidBulkStreamError(ValueError):
    """Neither stream can settle the job when its companion is unreadable."""


def _parse_bulk_result_stream(
    resp: httpx.Response, fmt: str, required: str | None = None,
    submitted_fields: list[str] | None = None,
) -> list[dict[str, Any]]:
    if not resp.content:
        return []
    if fmt == "json":
        if not resp.content.strip():
            return []
        parsed = receipt_body(resp)
        rows = parsed.get("items") if isinstance(parsed, dict) else parsed
        if not isinstance(rows, list) or not all(isinstance(row, dict) for row in rows):
            raise ValueError("Invalid bulk result evidence")
        return rows

    # httpx.Response.text replaces undecodable bytes. Decode strictly and preserve
    # line endings inside fields, including the final unquoted field's spaces.
    text = resp.content.decode(resp.charset_encoding or "utf-8").removeprefix("\ufeff")
    if not text or text.isspace():
        return []
    # Even strict csv.reader accepts bare quotes inside unquoted fields. Consume
    # entire quoted fields (including doubled quotes) before checking boundaries.
    if '"' in text:
        for quoted in re.finditer(r'"[^"]*+(?:""[^"]*+)*+"|"', text):
            if (
                quoted.end() == quoted.start() + 1
                or (quoted.start() and text[quoted.start() - 1] not in ",\r\n")
                or (quoted.end() < len(text) and text[quoted.end()] not in ",\r\n")
            ):
                raise ValueError("Invalid bulk CSV quoting")
    reader = csv.reader(io.StringIO(text, newline=""), strict=True)
    header = next(reader)
    if not header or not all(k.strip() for k in header) or len(set(header)) != len(header):
        raise ValueError("Invalid bulk CSV header")
    if required and required not in header:
        # Empty companion streams may echo submitted column names without
        # an outcome field. An arbitrary diagnostic line cannot prove emptiness.
        if set(header).intersection(submitted_fields or ()) and next(reader, None) is None:
            return []
        raise ValueError("Missing bulk CSV result column")
    return [dict(zip(header, row, strict=True)) for row in reader]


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
