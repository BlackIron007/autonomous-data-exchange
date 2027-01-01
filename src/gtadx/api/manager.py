"""Control plane manager coordinating ConnectionBroker, Discovery, AI Mapper, and Runner."""

from __future__ import annotations

import asyncio
import contextlib
import csv
import inspect
import io
import json
import logging
import re
import secrets
import shutil
import socket
import tempfile
import time
import uuid
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any, ClassVar, Literal, NoReturn
from urllib.parse import urlparse

import httpx
import pyarrow as pa
import sqlalchemy as sa

from gtadx.api.models import (
    AddFieldRequest,
    AddFieldResponse,
    ApplyRuleRequest,
    ApplyRuleResponse,
    CompileBatchRequest,
    CompileBatchResponse,
    CompileMappingRequest,
    ConnectionSummary,
    CreateVirtualEntityRequest,
    DataReadinessIssue,
    EntityListItem,
    MappingPreviewRequest,
    MappingPreviewResponse,
    MergeVetoResponse,
    OAuthDiscoverResponse,
    OAuthProviderListResponse,
    OAuthStartRequest,
    OAuthStartResponse,
    OAuthStatusResponse,
    PaginatedEntitiesResponse,
    ProbeConnectionRequest,
    ProbeConnectionResponse,
    ProbeErrorDetail,
    ProbeStep,
    PromoteFKRequest,
    PromoteFKResponse,
    ReadinessQuickFixRequest,
    RegisterConnectionRequest,
    RemoveRuleResponse,
    RuleCompilePreviewRequest,
    RuleCompilePreviewResponse,
    RunRecordCrosswalkItem,
    RunRecordsResponse,
    SafetyPreviewResponse,
    SkippedEntityInfo,
    UpdateMappingRequest,
    UpdateMappingResponse,
)
from gtadx.auth.broker import AuthSessionStatus, ConnectionBroker
from gtadx.auth.oauth_registry import (
    OAuthProviderConfig,
    OAuthProviderRegistry,
    discover_oauth_metadata,
    resolve_provider_endpoints,
)
from gtadx.auth.vault import (
    KeyringVault,
    SecretReferenceResolver,
    SecretVault,
    open_local_vault,
)
from gtadx.config import RuntimeSettings
from gtadx.connectors import probe as _probe_mod
from gtadx.connectors.base import (
    CompensateBatchResult,
    CompensationReceipt,
    CredentialExpiredError,
    LazyDescribingConnector,
    ProtocolConnector,
    WriteOperationResult,
    call_compensate_batch,
    call_inspect_side_effects,
)
from gtadx.connectors.file_export import FileExportConnector, sanitize_formula_cell
from gtadx.connectors.file_upload import FileUploadConnector, FileUploadOptions
from gtadx.connectors.graphql import GraphQLConnector
from gtadx.connectors.http_resilience import UpstreamNetworkError
from gtadx.connectors.odata import ODataConnector
from gtadx.connectors.openapi import OpenAPIConnector
from gtadx.connectors.probe import (
    _derive_canonical_base,
    normalize_web_endpoint_url,
    probe_declared_profile_reachability,
    run_auto_protocol_probes,
)
from gtadx.connectors.sql import SQLConnector
from gtadx.connectors.yaml_spec import YAMLConnectorSpec, YAMLSpecConnector
from gtadx.engine.certificate import AuditCertificate, AuditCertificateGenerator
from gtadx.engine.duckdb_config import open_duckdb
from gtadx.engine.events import EventBus, RunEvent, RunEventType
from gtadx.engine.field_binding import Fields, bind_catalog, bind_entity, bind_mapping
from gtadx.engine.financial import prepare_columns
from gtadx.engine.runner import (
    MigrationResult,
    MigrationRunner,
    build_hygiene_gate_artifact,
    build_run_failure_detail,
    build_schema_gate_artifact,
    cleanup_run_stage_db,
    get_run_stage_db_path,
    profile_clean_table_readiness,
)
from gtadx.engine.self_heal import (
    QuarantineSelfHealer,
    SelfHealPlan,
    classify_quarantine_error,
    humanize_quarantine_error,
)
from gtadx.engine.source_identity import ISSUE, STAGE_VERSION, compile_identities
from gtadx.engine.sql_probe import humanize_sql_validation_error
from gtadx.engine.state import RecordStatus, StateStore
from gtadx.engine.transform import (
    build_field_expr_sql,
    build_field_projection_sql,
    pad_missing_source_fields,
    validate_field_mapping_sql,
)
from gtadx.hitl.gates import GateDecisionType, GateName, RunState, compute_artifact_hash
from gtadx.hygiene.dedup import MergeProposal
from gtadx.hygiene.normalize import (
    cleanse_table,
    standardize_table_for_mapping,
)
from gtadx.hygiene.readiness import invalid_date_sql_predicate, max_allowed_numeric_magnitude
from gtadx.hygiene.rule_compiler import (
    BusinessRuleCompiler,
    BusinessRuleEngine,
    BusinessRuleSpec,
    validate_business_rule_sql,
)
from gtadx.preflight.blast_radius import BlastRadiusReport
from gtadx.preflight.sequence_guard import SequenceGuard
from gtadx.profiles.loader import load_profile_template
from gtadx.schema.ai_mapper import (
    AIMetadataCompiler,
    CompiledMappingProposal,
    FieldMappingProposal,
    resolve_dedup_config,
    validate_safe_scalar_sql,
)
from gtadx.schema.arrow_codec import exact_text
from gtadx.schema.ddl_export import generate_target_field_snippets
from gtadx.schema.fk_forensics import ProposedForeignKeyEdge, RelationshipForensicsAnalyzer
from gtadx.schema.ir import (
    EntityMapping,
    EntitySchema,
    FieldMapping,
    FieldSchema,
    FieldType,
    FinancialControl,
    ForeignKeyEdge,
    MappingSpec,
    SchemaCatalog,
)
from gtadx.schema.llm_provider import AINotConfiguredError, LLMConfig, UniversalLLMClient
from gtadx.security.redactor import redact_text, redact_url
from gtadx.security.ssrf import (
    ResolverFn,
    SSRFBlockedError,
    SSRFGuardedTransport,
    SSRFResolutionError,
    create_guarded_async_client,
    normalize_sql_uri,
    skip_base_url_validation,
    use_ssrf_resolver,
    validate_sql_uri,
    validate_sql_uri_async,
    validate_url,
    validate_url_async,
)
from gtadx.strict_json import exact_scope

_SQL_SCHEMES = ("sqlite", "postgresql", "postgres", "mysql", "mariadb", "mssql", "oracle")


class RunConflictError(RuntimeError):
    """Raised when a concurrent resume/run request hits an already-executing run_id."""


class DuplicateSchemaError(RuntimeError):
    """Raised when a user adds a virtual entity or custom field that already exists."""


class QuotaExceededError(RuntimeError):
    """Raised when per-session connection count or storage budget limits are exceeded."""

    def __init__(self, status_code: int, detail: str) -> None:
        self.status_code = status_code
        self.detail = detail
        super().__init__(detail)


class ConnectionProbeError(RuntimeError):
    """Structured plain-English probe/registration error with HTTP status code."""

    def __init__(self, status_code: int, error_detail: ProbeErrorDetail) -> None:
        self.status_code = status_code
        self.error_detail = error_detail
        super().__init__(error_detail.plain_english_reason)


class _ExactEndpointAsyncClient(httpx.AsyncClient):
    """AsyncClient preserving exact endpoint paths (without httpx trailing-slash rewrite)."""

    def __init__(self, *args: Any, exact_path: str = "", **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self._exact_path = exact_path

    def build_request(self, method: str, url: Any, **kwargs: Any) -> httpx.Request:
        if url == "" and self._exact_path:
            url = self._exact_path
        return super().build_request(method, url, **kwargs)


def _build_exact_graphql_client(
    endpoint_url: str,
    *,
    allow_private_network: bool,
    inner_transport: httpx.AsyncBaseTransport | None,
    resolver: ResolverFn,
    timeout: float | httpx.Timeout,
) -> httpx.AsyncClient | None:
    parsed = urlparse(endpoint_url)
    path = parsed.path or ""
    if not path or path == "/":
        return None
    root_url = f"{parsed.scheme}://{parsed.netloc}"
    exact_path = f"{path}?{parsed.query}" if parsed.query else path
    transport = SSRFGuardedTransport(
        allow_private_network=allow_private_network,
        inner=inner_transport,
        resolver=resolver,
    )
    return _ExactEndpointAsyncClient(
        base_url=root_url,
        exact_path=exact_path,
        transport=transport,
        follow_redirects=True,
        timeout=timeout,
    )


async def _call_read_batches(
    inner: Any,
    entity: str,
    *,
    batch_size: int = 1000,
    max_rows: int | None = None,
    columns: list[str] | None = None,
) -> AsyncIterator[pa.Table]:
    """Invoke inner.read_batches forwarding max_rows/columns only when supported."""
    params = inspect.signature(inner.read_batches).parameters
    has_varkw = any(p.kind == inspect.Parameter.VAR_KEYWORD for p in params.values())
    kwargs: dict[str, Any] = {"batch_size": batch_size}
    if "max_rows" in params or has_varkw:
        kwargs["max_rows"] = max_rows
    if columns is not None and ("columns" in params or has_varkw):
        kwargs["columns"] = columns

    if "max_rows" in params or has_varkw:
        it = inner.read_batches(entity, **kwargs)
        async for batch in it:
            yield batch
        return

    yielded = 0
    async for batch in inner.read_batches(entity, **kwargs):
        if max_rows is not None and yielded >= max_rows:
            break
        if max_rows is not None and yielded + batch.num_rows > max_rows:
            batch = batch.slice(0, max_rows - yielded)
        yield batch
        yielded += batch.num_rows


class _SQLiteAutoincrementProxy:
    """Enriches SQLConnector discovery with SQLite AUTOINCREMENT sequence metadata."""

    def __init__(self, inner: SQLConnector) -> None:
        self._inner = inner

    @property
    def supports_atomic_graph(self) -> bool:
        return bool(getattr(self._inner, "supports_atomic_graph", False))

    async def discover_schema(self) -> SchemaCatalog:
        catalog = await self._inner.discover_schema()
        return _enrich_sqlite_autonumber(self._inner, catalog)

    async def inspect_side_effects(self, entities: list[str] | None = None):
        return await call_inspect_side_effects(self._inner, entities=entities)

    def read_batches(
        self,
        entity: str,
        *,
        batch_size: int = 1000,
        max_rows: int | None = None,
        columns: list[str] | None = None,
    ) -> AsyncIterator[pa.Table]:
        return _call_read_batches(
            self._inner,
            entity,
            batch_size=batch_size,
            max_rows=max_rows,
            columns=columns,
        )

    async def write_batch(
        self,
        entity: str,
        batch: pa.Table,
        *,
        mode: Literal["insert", "patch"],
        id_field: str = "id",
        source_id_field: str = "__source_id",
    ) -> list[WriteOperationResult]:
        return await self._inner.write_batch(
            entity,
            batch,
            mode=mode,
            id_field=id_field,
            source_id_field=source_id_field,
        )

    async def compensate(
        self,
        entity: str,
        *,
        action: Literal["delete", "patch_null"],
        target_id: str | None = None,
        target_ids: list[str] | None = None,
        patch_fields: dict[str, Any] | None = None,
    ) -> CompensateBatchResult | CompensationReceipt:
        return await self._inner.compensate(
            entity,
            action=action,
            target_id=target_id,
            target_ids=target_ids,
            patch_fields=patch_fields,
        )

    async def compensate_batch(
        self,
        entity: str,
        *,
        action: Literal["delete", "patch_null"],
        target_ids: list[str],
        patch_fields_by_id: dict[str, dict[str, Any]] | None = None,
        on_chunk_done: Any = None,
    ) -> CompensateBatchResult:
        return await self._inner.compensate_batch(
            entity,
            action=action,
            target_ids=target_ids,
            patch_fields_by_id=patch_fields_by_id,
            on_chunk_done=on_chunk_done,
        )

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)


def _enrich_sqlite_autonumber(sql_conn: SQLConnector, catalog: SchemaCatalog) -> SchemaCatalog:
    if sql_conn._engine.dialect.name != "sqlite":
        return catalog
    with sql_conn._engine.connect() as conn:
        rows = conn.execute(
            sa.text("SELECT name, sql FROM sqlite_master WHERE type = 'table' AND sql IS NOT NULL")
        ).fetchall()
    ddl_by_table = {str(name): str(ddl) for name, ddl in rows}
    enriched = catalog.model_copy(deep=True)
    for table_name, ent in enriched.entities.items():
        ddl = ddl_by_table.get(table_name, "")
        if not re.search(r"\bAUTOINCREMENT\b", ddl, re.IGNORECASE):
            continue
        for fld in ent.fields:
            if fld.is_primary_key:
                fld.is_auto_number = True
                fld.read_only = True
                fld.sequence_name = fld.sequence_name or f"{table_name}_{fld.name}_seq"
    return enriched


class _OverlayConnectorProxy:
    """Thin ProtocolConnector proxy applying persisted custom schema overlays on discovery."""

    def __init__(
        self,
        inner: ProtocolConnector,
        custom_entities: dict[str, EntitySchema],
        custom_fields: dict[str, list[FieldSchema]],
        custom_fks: dict[str, list[ForeignKeyEdge]] | None = None,
    ) -> None:
        self._inner = inner
        self._custom_entities = custom_entities
        self._custom_fields = custom_fields
        self._custom_fks = custom_fks or {}

    @property
    def supports_atomic_graph(self) -> bool:
        return bool(getattr(self._inner, "supports_atomic_graph", False))

    @staticmethod
    def apply_entity_overlays(
        ent: EntitySchema,
        added_fields: list[FieldSchema],
        added_fks: list[ForeignKeyEdge],
    ) -> EntitySchema:
        updated = ent.model_copy(deep=True)
        existing = {f.name for f in updated.fields}
        for fld in added_fields:
            if fld.name not in existing:
                updated.fields.append(fld.model_copy(deep=True))
                if fld.is_external_id and not updated.external_id_field:
                    updated.external_id_field = fld.name
                if fld.is_primary_key:
                    updated.primary_key = fld.name
        existing_edges = {
            (fk.source_entity, fk.source_field, fk.target_entity, fk.target_field)
            for fk in updated.foreign_keys
        }
        for fk in added_fks:
            key = (fk.source_entity, fk.source_field, fk.target_entity, fk.target_field)
            if key not in existing_edges:
                updated.foreign_keys.append(fk.model_copy(deep=True))
                existing_edges.add(key)
        return updated

    async def discover_schema(self) -> SchemaCatalog:
        base = await self._inner.discover_schema()
        merged = base.model_copy(deep=True)
        for ent_name, ent in self._custom_entities.items():
            if ent_name not in merged.entities:
                merged.entities[ent_name] = ent.model_copy(deep=True)
        for ent_name in list(merged.entities.keys()):
            added_f = self._custom_fields.get(ent_name, [])
            added_fk = self._custom_fks.get(ent_name, [])
            if added_f or added_fk:
                merged.entities[ent_name] = self.apply_entity_overlays(
                    merged.entities[ent_name], added_f, added_fk
                )
        return merged

    async def inspect_side_effects(self, entities: list[str] | None = None):
        return await call_inspect_side_effects(self._inner, entities=entities)

    def read_batches(
        self,
        entity: str,
        *,
        batch_size: int = 1000,
        max_rows: int | None = None,
        columns: list[str] | None = None,
    ) -> AsyncIterator[pa.Table]:
        return _call_read_batches(
            self._inner,
            entity,
            batch_size=batch_size,
            max_rows=max_rows,
            columns=columns,
        )

    async def write_batch(
        self,
        entity: str,
        batch: pa.Table,
        *,
        mode: Literal["insert", "patch"],
        id_field: str = "id",
        source_id_field: str = "__source_id",
    ) -> list[WriteOperationResult]:
        return await self._inner.write_batch(
            entity,
            batch,
            mode=mode,
            id_field=id_field,
            source_id_field=source_id_field,
        )

    async def compensate(
        self,
        entity: str,
        *,
        action: Literal["delete", "patch_null"],
        target_id: str | None = None,
        target_ids: list[str] | None = None,
        patch_fields: dict[str, Any] | None = None,
    ) -> CompensateBatchResult | CompensationReceipt:
        return await self._inner.compensate(
            entity,
            action=action,
            target_id=target_id,
            target_ids=target_ids,
            patch_fields=patch_fields,
        )

    async def compensate_batch(
        self,
        entity: str,
        *,
        action: Literal["delete", "patch_null"],
        target_ids: list[str],
        patch_fields_by_id: dict[str, dict[str, Any]] | None = None,
        on_chunk_done: Any = None,
    ) -> CompensateBatchResult:
        return await call_compensate_batch(
            self._inner,
            entity,
            action=action,
            target_ids=target_ids,
            patch_fields_by_id=patch_fields_by_id,
            on_chunk_done=on_chunk_done,
        )

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)


class StaleArtifactHashError(RuntimeError):
    """Raised when an operator submits an HITL approval for a superseded artifact hash."""

    def __init__(self, expected_hash: str, latest_hash: str) -> None:
        self.expected_hash = expected_hash
        self.latest_hash = latest_hash
        super().__init__(
            f"Stale artifact hash: expected={expected_hash[:12]}..., latest={latest_hash[:12]}..."
        )


def _sanitize_skipped_entity_reason(entity_name: str, exc: Exception) -> tuple[str, str]:
    """Return plain-English skipped reason plus sanitized technical diagnostic detail."""
    tech = redact_text(str(exc))
    low = tech.lower()
    cls_name = type(exc).__name__.lower()
    if "validationerror" in cls_name or "validation error" in low or "pydantic" in low:
        reason = (
            f"Some suggested field matches for '{entity_name}' used an unexpected format "
            "and could not be prepared."
        )
    elif "timeout" in low or "timed out" in low:
        reason = f"Timed out while reading columns for '{entity_name}'."
    elif any(tok in low for tok in ("permission", "403", "401", "unauthorized", "forbidden")):
        reason = f"Access was denied when reading '{entity_name}'."
    elif any(tok in low for tok in ("not found", "404")):
        reason = f"'{entity_name}' could not be found in the connected source or destination."
    else:
        reason = f"Could not automatically prepare column matches for '{entity_name}'."
    return reason, tech


class ControlPlaneManager:
    """Thread/async-safe orchestrator backing the FastAPI + WebSocket control plane."""

    def __init__(
        self,
        *,
        state_db_path: Path | str = ":memory:",
        vault: SecretVault | None = None,
        compiler: AIMetadataCompiler | None = None,
        transport_override: httpx.AsyncBaseTransport | None = None,
        resolver: ResolverFn = socket.getaddrinfo,
        settings: RuntimeSettings | None = None,
        oauth_registry: OAuthProviderRegistry | None = None,
    ) -> None:
        self.settings = settings or RuntimeSettings.from_env()
        if vault is None:
            vault = (
                open_local_vault(state_db_path.parent / "vault.enc", self.settings.vault_master_key)
                if isinstance(state_db_path, Path)
                else KeyringVault()
            )
        self.state = StateStore(state_db_path)
        self.event_bus = EventBus()
        self.cert_gen = AuditCertificateGenerator()
        self._transport_override = transport_override
        self._resolver = resolver
        self.oauth_registry = oauth_registry or OAuthProviderRegistry.from_env()

        self.broker = ConnectionBroker(
            vault,
            session_db_path=state_db_path,
            allow_private_network=self.settings.allow_private_network,
        )
        self.secret_resolver = SecretReferenceResolver(vault)
        self.llm_config = LLMConfig.from_env()
        default_llm = UniversalLLMClient(
            config=self.llm_config,
            secret_resolver=self.secret_resolver,
            inner_transport=self._transport_override,
        )
        self._compiler_overridden = compiler is not None
        self.compiler = compiler or AIMetadataCompiler(llm_client=default_llm)
        compiler_llm = getattr(compiler, "llm", None) if compiler is not None else None
        self.llm_client = (
            compiler_llm if isinstance(compiler_llm, UniversalLLMClient) else default_llm
        )
        self._run_progress: dict[str, dict[str, Any]] = {}
        self.runner = MigrationRunner(
            self.state,
            event_bus=self.event_bus,
            self_healer=QuarantineSelfHealer(compiler=self.compiler),
            on_progress=self._on_progress_event,
        )

        self._connections: dict[str, RegisterConnectionRequest] = {}
        self._injected_connectors: dict[str, ProtocolConnector] = {}
        self._file_connectors: dict[str, FileUploadConnector] = {}
        self._export_connectors: dict[str, FileExportConnector] = {}
        self._sqlite_staging_dirs: dict[str, Path] = {}
        self._conn_session: dict[str, str] = {}
        self._run_session: dict[str, str] = {}
        self._conn_storage_bytes: dict[str, int] = {}
        self._session_last_seen: dict[str, float] = {}
        self._last_ttl_sweep: float = time.monotonic()
        self._custom_entities: dict[str, dict[str, EntitySchema]] = {}
        self._custom_fields: dict[str, dict[str, list[FieldSchema]]] = {}
        self._custom_fks: dict[str, dict[str, list[ForeignKeyEdge]]] = {}
        self._mappings: dict[str, MappingSpec] = {}
        self._mapping_sources: dict[str, tuple[str, str]] = {}
        self._catalog_cache: dict[str, SchemaCatalog] = {}
        self._pooled_connectors: dict[str, ProtocolConnector] = {}
        self._preview_sample_cache: dict[tuple[str, str, str], tuple[pa.Table, frozenset[str]]] = {}
        self._describe_locks: dict[str, asyncio.Lock] = {}
        self._run_configs: dict[str, dict[str, Any]] = {}
        self._run_locks: dict[str, asyncio.Lock] = {}
        self._active_runs: set[str] = set()
        self._background_tasks: dict[str, asyncio.Task[Any]] = {}
        self._run_errors: dict[str, str] = {}
        self.forensics = RelationshipForensicsAnalyzer()
        self.rule_compiler = BusinessRuleCompiler(llm_client=self.llm_client)
        self.rule_engine = BusinessRuleEngine()

    def _on_progress_event(self, event: RunEvent) -> None:
        self._run_progress[event.run_id] = dict(event.payload)

    @staticmethod
    def _normalize_session_id(session_id: str | None) -> str:
        raw = (session_id or "default").strip()
        if not raw:
            return "default"
        return raw[:128]

    def _evict_connection(self, conn_id: str) -> None:
        fc = self._file_connectors.pop(conn_id, None)
        if fc is not None:
            fc.close()
        ec = self._export_connectors.pop(conn_id, None)
        if ec is not None:
            ec.close()
        self._injected_connectors.pop(conn_id, None)
        sdir = self._sqlite_staging_dirs.pop(conn_id, None)
        if sdir is not None:
            shutil.rmtree(sdir, ignore_errors=True)
        self._connections.pop(conn_id, None)
        self._conn_session.pop(conn_id, None)
        self._conn_storage_bytes.pop(conn_id, None)
        self._custom_entities.pop(conn_id, None)
        self._custom_fields.pop(conn_id, None)
        self._custom_fks.pop(conn_id, None)
        self._catalog_cache.pop(conn_id, None)
        self._describe_locks.pop(conn_id, None)

    def cleanup_expired_sessions(self, ttl_seconds: int | None = None) -> int:
        """Close and evict idle sessions + staging directories past TTL."""
        ttl = self.settings.session_ttl_seconds if ttl_seconds is None else ttl_seconds
        now = time.monotonic()
        active_sessions = {self._run_session.get(rid, "default") for rid in self._active_runs}
        expired = [
            sid
            for sid, last_ts in list(self._session_last_seen.items())
            if sid not in active_sessions and (ttl <= 0 or (now - last_ts) > ttl)
        ]
        for sid in expired:
            for cid in [c for c, owner in list(self._conn_session.items()) if owner == sid]:
                self._evict_connection(cid)
            for rid in [r for r, owner in list(self._run_session.items()) if owner == sid]:
                if rid not in self._active_runs:
                    self._run_configs.pop(rid, None)
                    self._run_locks.pop(rid, None)
                    self._run_session.pop(rid, None)
                    self._run_errors.pop(rid, None)
                    self._run_progress.pop(rid, None)
                    cleanup_run_stage_db(rid, self.settings)
            self._session_last_seen.pop(sid, None)
        return len(expired)

    def _touch_session(self, session_id: str | None) -> str:
        sid = self._normalize_session_id(session_id)
        now = time.monotonic()
        self._session_last_seen[sid] = now
        if now - self._last_ttl_sweep >= 30.0:
            self.cleanup_expired_sessions(self.settings.session_ttl_seconds)
            self._last_ttl_sweep = now
        return sid

    def _assert_conn_access(self, conn_id: str, session_id: str | None = None) -> str:
        sid = self._touch_session(session_id)
        if conn_id not in self._connections:
            raise KeyError(f"Unknown connection id: {conn_id!r}")
        if self._conn_session.get(conn_id, "default") != sid:
            raise KeyError(f"Unknown connection id: {conn_id!r}")
        return sid

    def _assert_conn_write_owner(self, conn_id: str, session_id: str | None = None) -> str:
        sid = self._touch_session(session_id)
        if conn_id in self._connections and self._conn_session.get(conn_id, "default") != sid:
            raise KeyError(f"Unknown connection id: {conn_id!r}")
        return sid

    def _enforce_connection_quota(
        self, session_id: str, conn_id: str, *, extra_bytes: int = 0
    ) -> None:
        sid = self._normalize_session_id(session_id)
        if conn_id not in self._connections:
            active_cnt = sum(
                1 for cid in self._connections if self._conn_session.get(cid, "default") == sid
            )
            if active_cnt >= self.settings.max_connections_per_session:
                raise QuotaExceededError(
                    429,
                    f"Maximum active connections per session "
                    f"({self.settings.max_connections_per_session}) reached.",
                )
        if extra_bytes > 0:
            used_other = sum(
                self._conn_storage_bytes.get(cid, 0)
                for cid, owner in self._conn_session.items()
                if owner == sid and cid != conn_id
            )
            if used_other + extra_bytes > self.settings.max_session_storage_bytes:
                raise QuotaExceededError(
                    413,
                    f"Session storage limit ({self.settings.max_session_storage_mb} MB) exceeded.",
                )

    def _assert_run_access(self, run_id: str, session_id: str | None = None) -> str:
        sid = self._touch_session(session_id)
        owner = self._run_session.get(run_id) or self.state.get_run_session_id(run_id)
        if owner is None or owner != sid:
            raise KeyError(f"Unknown run_id={run_id!r}")
        return sid

    def _enforce_private_network_policy(
        self, protocol: str, endpoint_url: str, requested_allow: bool
    ) -> bool:
        if self.settings.allow_private_network:
            return requested_allow
        if requested_allow:
            raise SSRFBlockedError(
                "Private or local network connections are disabled on this hosted deployment."
            )
        if protocol == "sql":
            cleaned = (endpoint_url or "").strip().strip('"').strip("'").lower()
            if cleaned.startswith("sqlite") or ("://" not in cleaned and bool(cleaned)):
                raise SSRFBlockedError(
                    "Direct server filesystem SQLite paths are disabled in hosted mode; "
                    "please upload your SQLite file directly."
                )
        return False

    def _lock_for_run(self, run_id: str) -> asyncio.Lock:
        if run_id not in self._run_locks:
            self._run_locks[run_id] = asyncio.Lock()
        return self._run_locks[run_id]

    def register_injected_connector(
        self,
        conn_id: str,
        connector: ProtocolConnector,
        *,
        summary: ConnectionSummary,
        session_id: str = "default",
    ) -> ConnectionSummary:
        """Register an already-instantiated connector (useful for tests or MCP sessions)."""
        sid = self._assert_conn_write_owner(conn_id, session_id)
        self._enforce_connection_quota(sid, conn_id)
        self._injected_connectors[conn_id] = connector
        self._connections[conn_id] = RegisterConnectionRequest(
            conn_id=conn_id,
            protocol="openapi3",
            endpoint_url=summary.endpoint_url,
            auth_profile=summary.auth_profile,
            allow_private_network=summary.allow_private_network,
        )
        self._conn_session[conn_id] = sid
        self._catalog_cache.pop(conn_id, None)
        return summary

    def _resolve_sql_uri(self, endpoint_url: str, auth_profile: str | None) -> str:
        db_uri = endpoint_url
        if auth_profile:
            cred = self.broker.vault.get(auth_profile)
            if cred and cred.db_uri and "://" in cred.db_uri:
                db_uri = cred.db_uri
        return normalize_sql_uri(db_uri)

    def _clear_connection_overlays(self, conn_id: str) -> None:
        self._custom_entities.pop(conn_id, None)
        self._custom_fields.pop(conn_id, None)
        self._custom_fks.pop(conn_id, None)

    def _friendly_connection_label(self, conn_id: str) -> str | None:
        req = self._connections.get(conn_id)
        if req is None:
            return None
        if req.protocol == "file_upload":
            return req.endpoint_url.removeprefix("upload://") or conn_id
        if req.protocol == "file_export":
            return f"Cleaned {req.export_format.upper()} export"
        if req.protocol == "sql" and req.endpoint_url.startswith("sqlite:"):
            clean = req.endpoint_url.split("?")[0]
            return Path(clean.replace("sqlite:////", "/").replace("sqlite:///", "")).name or conn_id
        return redact_url(req.endpoint_url)

    _CLOSE_TASKS: ClassVar[set[asyncio.Task[Any]]] = set()

    @classmethod
    def _close_connector_sync(cls, conn: Any) -> None:
        if conn is None:
            return
        inner = getattr(conn, "_inner", conn)
        if hasattr(inner, "aclose"):
            try:
                loop = asyncio.get_running_loop()
                task = loop.create_task(inner.aclose())
                cls._CLOSE_TASKS.add(task)
                task.add_done_callback(cls._CLOSE_TASKS.discard)
            except RuntimeError:
                with contextlib.suppress(Exception):
                    asyncio.run(inner.aclose())
        elif hasattr(conn, "close"):
            with contextlib.suppress(Exception):
                conn.close()

    def _invalidate_conn_caches(self, conn_id: str) -> None:
        pooled = self._pooled_connectors.pop(conn_id, None)
        if pooled is not None:
            self._close_connector_sync(pooled)
        for key in [k for k in self._preview_sample_cache if k[1] == conn_id]:
            self._preview_sample_cache.pop(key, None)

    def _release_connection_slot(self, replace_conn_id: str | None, *, session_id: str) -> None:
        """Close and release a session-owned connection slot prior to quota checks."""
        if not replace_conn_id:
            return
        if (
            replace_conn_id in self._connections
            and self._conn_session.get(replace_conn_id, "default") != session_id
        ):
            raise KeyError(f"Unknown connection id: {replace_conn_id!r}")
        self._invalidate_conn_caches(replace_conn_id)
        old_exp = self._export_connectors.pop(replace_conn_id, None)
        if old_exp is not None:
            with contextlib.suppress(Exception):
                old_exp.close()
        old_file = self._file_connectors.pop(replace_conn_id, None)
        if old_file is not None:
            with contextlib.suppress(Exception):
                old_file.close()
        old_inj = self._injected_connectors.pop(replace_conn_id, None)
        if old_inj is not None and hasattr(old_inj, "close"):
            with contextlib.suppress(Exception):
                old_inj.close()
        self._connections.pop(replace_conn_id, None)
        self._conn_session.pop(replace_conn_id, None)
        self._catalog_cache.pop(replace_conn_id, None)
        self._conn_storage_bytes.pop(replace_conn_id, None)
        self._clear_connection_overlays(replace_conn_id)

    def register_connection(
        self, req: RegisterConnectionRequest, *, session_id: str = "default"
    ) -> ConnectionSummary:
        """Validate SSRF rules / SQL URIs and register a connection profile."""
        sid = self._assert_conn_write_owner(req.conn_id, session_id)
        if req.replace_conn_id and req.replace_conn_id != req.conn_id:
            self._release_connection_slot(req.replace_conn_id, session_id=sid)
        self._enforce_connection_quota(sid, req.conn_id)
        self._invalidate_conn_caches(req.conn_id)
        self._clear_connection_overlays(req.conn_id)
        if req.protocol == "file_export":
            old_exp = self._export_connectors.pop(req.conn_id, None)
            if old_exp is not None:
                old_exp.close()
            old_file = self._file_connectors.pop(req.conn_id, None)
            if old_file is not None:
                old_file.close()
            self._injected_connectors.pop(req.conn_id, None)

            exp_conn = FileExportConnector(
                system_name=req.conn_id,
                export_format=req.export_format,
            )
            if req.target_mirror_conn_id and req.target_mirror_conn_id in self._connections:
                self._assert_conn_access(req.target_mirror_conn_id, sid)
                mirror_id = req.target_mirror_conn_id
                if mirror_id in self._file_connectors:
                    exp_conn.configure_from_source(self._file_connectors[mirror_id]._catalog)
                elif mirror_id in self._catalog_cache:
                    exp_conn.configure_from_source(self._catalog_cache[mirror_id])
            self._export_connectors[req.conn_id] = exp_conn
            stored_req = req.model_copy(
                update={
                    "endpoint_url": req.endpoint_url
                    or f"export://{req.conn_id}.{req.export_format}",
                    "role": req.role or "target",
                }
            )
            self._connections[req.conn_id] = stored_req
            self._conn_session[req.conn_id] = sid
            self._catalog_cache.pop(req.conn_id, None)
            return ConnectionSummary(
                conn_id=req.conn_id,
                protocol=req.protocol,
                endpoint_url=redact_url(stored_req.endpoint_url),
                auth_profile=req.auth_profile,
                profile_template=req.profile_template,
                allow_private_network=req.allow_private_network,
                sync_mode=req.sync_mode,
                watermark_column=req.watermark_column,
            )

        effective_allow = self._enforce_private_network_policy(
            req.protocol, req.endpoint_url, req.allow_private_network
        )
        if req.protocol == "sql":
            db_uri = self._resolve_sql_uri(req.endpoint_url, req.auth_profile)
            effective_allow = self._enforce_private_network_policy(
                "sql", db_uri, req.allow_private_network
            )
            normalized_uri = validate_sql_uri(
                db_uri,
                allow_private_network=effective_allow,
                must_exist_sqlite=(req.role == "source"),
                resolver=self._resolver,
            )
            req = req.model_copy(
                update={"endpoint_url": normalized_uri, "allow_private_network": effective_allow}
            )
        elif req.protocol != "file_upload":
            validate_url(
                req.endpoint_url,
                allow_private_network=effective_allow,
                resolver=self._resolver,
            )
            if req.auth_profile:
                cred = self.broker.vault.get(req.auth_profile)
                if cred and cred.token_url:
                    validate_url(
                        cred.token_url,
                        allow_private_network=effective_allow,
                        resolver=self._resolver,
                    )
            req = req.model_copy(update={"allow_private_network": effective_allow})

        self._connections[req.conn_id] = req
        self._conn_session[req.conn_id] = sid
        self._injected_connectors.pop(req.conn_id, None)
        old_file = self._file_connectors.pop(req.conn_id, None)
        if old_file is not None:
            old_file.close()
        old_exp = self._export_connectors.pop(req.conn_id, None)
        if old_exp is not None:
            old_exp.close()
        self._catalog_cache.pop(req.conn_id, None)
        return ConnectionSummary(
            conn_id=req.conn_id,
            protocol=req.protocol,
            endpoint_url=redact_url(req.endpoint_url),
            auth_profile=req.auth_profile,
            profile_template=req.profile_template,
            allow_private_network=req.allow_private_network,
            sync_mode=req.sync_mode,
            watermark_column=req.watermark_column,
        )

    async def configure_file_export_from_source(
        self,
        target_conn_id: str,
        source_conn_id: str,
        *,
        export_format: Literal["xlsx", "csv"] = "xlsx",
        session_id: str = "default",
    ) -> ConnectionSummary:
        """Register or update a FileExportConnector initialized from source_conn_id's schema."""
        sid = self._assert_conn_access(source_conn_id, session_id)
        self._assert_conn_write_owner(target_conn_id, sid)
        self._enforce_connection_quota(sid, target_conn_id)
        source_catalog = await self.get_catalog(source_conn_id, session_id=sid)
        exp_conn = self._export_connectors.get(target_conn_id)
        if exp_conn is None:
            exp_conn = FileExportConnector(
                system_name=target_conn_id,
                export_format=export_format,
            )
            self._export_connectors[target_conn_id] = exp_conn
        else:
            exp_conn.export_format = export_format
        exp_conn.configure_from_source(source_catalog)

        endpoint = f"export://{target_conn_id}.{export_format}"
        self._connections[target_conn_id] = RegisterConnectionRequest(
            conn_id=target_conn_id,
            protocol="file_export",
            endpoint_url=endpoint,
            role="target",
            export_format=export_format,
            target_mirror_conn_id=source_conn_id,
        )
        self._conn_session[target_conn_id] = sid
        self._injected_connectors.pop(target_conn_id, None)
        self._catalog_cache.pop(target_conn_id, None)
        return ConnectionSummary(
            conn_id=target_conn_id,
            protocol="file_export",
            endpoint_url=endpoint,
        )

    def _sync_mirroring_exports(self, source_conn_id: str, source_catalog: SchemaCatalog) -> None:
        src_owner = self._conn_session.get(source_conn_id, "default")
        for tgt_cid, tgt_req in list(self._connections.items()):
            if (
                self._conn_session.get(tgt_cid, "default") == src_owner
                and tgt_req.protocol == "file_export"
                and tgt_req.target_mirror_conn_id == source_conn_id
                and tgt_cid in self._export_connectors
            ):
                self._export_connectors[tgt_cid].configure_from_source(source_catalog)
                self._catalog_cache.pop(tgt_cid, None)

    def _sync_mirroring_exports_entities(
        self, source_conn_id: str, updated_entities: dict[str, EntitySchema]
    ) -> None:
        if not updated_entities:
            return
        src_owner = self._conn_session.get(source_conn_id, "default")
        for tgt_cid, tgt_req in list(self._connections.items()):
            if (
                self._conn_session.get(tgt_cid, "default") == src_owner
                and tgt_req.protocol == "file_export"
                and tgt_req.target_mirror_conn_id == source_conn_id
                and tgt_cid in self._export_connectors
            ):
                self._export_connectors[tgt_cid].sync_entities(updated_entities)
                self._catalog_cache.pop(tgt_cid, None)

    def register_file_upload(
        self,
        *,
        conn_id: str,
        filename: str,
        payload: bytes,
        options: FileUploadOptions | None = None,
        session_id: str = "default",
    ) -> ConnectionSummary:
        """Stage uploaded Excel/CSV/Parquet bytes into an ephemeral ZDR DuckDB connector."""
        sid = self._assert_conn_write_owner(conn_id, session_id)
        self._enforce_connection_quota(sid, conn_id, extra_bytes=len(payload))
        opts = options or FileUploadOptions(max_upload_bytes=self.settings.max_upload_bytes)
        if options is not None and options.max_upload_bytes > self.settings.max_upload_bytes:
            opts = options.model_copy(update={"max_upload_bytes": self.settings.max_upload_bytes})
        old_file = self._file_connectors.pop(conn_id, None)
        if old_file is not None:
            old_file.close()
        self._clear_connection_overlays(conn_id)
        connector = FileUploadConnector(
            filename=filename,
            payload=payload,
            system_name=conn_id,
            options=opts,
        )
        self._file_connectors[conn_id] = connector
        self._injected_connectors[conn_id] = connector
        self._connections[conn_id] = RegisterConnectionRequest(
            conn_id=conn_id,
            protocol="file_upload",
            endpoint_url=f"upload://{filename}",
            role="source",
            sync_mode=opts.sync_mode,
            watermark_column=opts.watermark_column,
        )
        self._conn_session[conn_id] = sid
        self._conn_storage_bytes[conn_id] = len(payload)
        self._invalidate_conn_caches(conn_id)
        self._catalog_cache.pop(conn_id, None)
        self._sync_mirroring_exports(conn_id, connector._catalog)
        return ConnectionSummary(
            conn_id=conn_id,
            protocol="file_upload",
            endpoint_url=f"upload://{filename}",
            sync_mode=opts.sync_mode,
            watermark_column=opts.watermark_column,
            upload_diagnostics=connector.diagnostics(),
        )

    async def register_file_upload_async(
        self,
        *,
        conn_id: str,
        filename: str,
        payload: bytes,
        options: FileUploadOptions | None = None,
        session_id: str = "default",
    ) -> ConnectionSummary:
        """Offload CPU/disk DuckDB file upload ingestion off the event loop."""
        return await asyncio.to_thread(
            self.register_file_upload,
            conn_id=conn_id,
            filename=filename,
            payload=payload,
            options=options,
            session_id=session_id,
        )

    async def register_sqlite_upload(
        self,
        *,
        conn_id: str,
        filename: str,
        payload: bytes,
        role: Literal["source", "target"] = "source",
        max_upload_bytes: int | None = None,
        session_id: str = "default",
    ) -> ConnectionSummary:
        """Stage uploaded .sqlite/.db/.sqlite3 database safely into ZDR temp storage."""
        sid = self._assert_conn_write_owner(conn_id, session_id)
        effective_max = (
            min(max_upload_bytes, self.settings.max_upload_bytes)
            if max_upload_bytes is not None
            else self.settings.max_upload_bytes
        )
        self._enforce_connection_quota(sid, conn_id, extra_bytes=len(payload))
        if not payload:
            raise ValueError("Uploaded SQLite database file is empty.")
        if len(payload) > effective_max:
            raise ValueError(
                f"Upload {filename!r} ({len(payload)} bytes) exceeds limit ({effective_max})"
            )
        if not payload.startswith(b"SQLite format 3\x00"):
            raise ValueError("Uploaded file is not a valid SQLite 3 database.")

        raw_name = Path(filename or "uploaded.sqlite").name
        safe_name = re.sub(r"[^A-Za-z0-9._-]", "_", raw_name) or "uploaded.sqlite"
        if not safe_name.lower().endswith((".sqlite", ".sqlite3", ".db")):
            safe_name = f"{safe_name}.sqlite"

        old_file = self._file_connectors.pop(conn_id, None)
        if old_file is not None:
            old_file.close()
        self._clear_connection_overlays(conn_id)
        self._injected_connectors.pop(conn_id, None)
        old_dir = self._sqlite_staging_dirs.pop(conn_id, None)
        if old_dir is not None:
            shutil.rmtree(old_dir, ignore_errors=True)
        self._clear_connection_overlays(conn_id)

        self.settings.temp_dir.mkdir(parents=True, exist_ok=True)
        staging_dir = Path(tempfile.mkdtemp(prefix="gtadx_sqlite_", dir=self.settings.temp_dir))
        dest_path = staging_dir / safe_name
        dest_path.write_bytes(payload)
        db_uri = normalize_sql_uri(str(dest_path))

        try:
            validate_sql_uri(db_uri, allow_private_network=True, must_exist_sqlite=True)
            req = RegisterConnectionRequest(
                conn_id=conn_id,
                role=role,
                protocol="sql",
                endpoint_url=db_uri,
                allow_private_network=True,
            )
            self._connections[conn_id] = req
            self._conn_session[conn_id] = sid
            self._conn_storage_bytes[conn_id] = len(payload)
            self._sqlite_staging_dirs[conn_id] = staging_dir
            self._invalidate_conn_caches(conn_id)
            self._catalog_cache.pop(conn_id, None)
            catalog = await self.get_catalog(conn_id, session_id=sid)
            row_counts = self._entity_row_counts(conn_id, sorted(catalog.entities.keys()))
            if role == "source":
                self._sync_mirroring_exports(conn_id, catalog)
        except Exception:
            self._connections.pop(conn_id, None)
            self._conn_session.pop(conn_id, None)
            self._conn_storage_bytes.pop(conn_id, None)
            self._sqlite_staging_dirs.pop(conn_id, None)
            shutil.rmtree(staging_dir, ignore_errors=True)
            raise

        return ConnectionSummary(
            conn_id=conn_id,
            protocol="sql",
            endpoint_url=db_uri,
            allow_private_network=True,
            upload_diagnostics={
                "filename": safe_name,
                "sqlite_staged": True,
                "entity_count": len(catalog.entities),
                "row_counts": row_counts,
            },
        )

    def list_connections(self, *, session_id: str = "default") -> list[ConnectionSummary]:
        sid = self._touch_session(session_id)
        return [
            ConnectionSummary(
                conn_id=cid,
                protocol=req.protocol,
                endpoint_url=redact_url(req.endpoint_url),
                auth_profile=req.auth_profile,
                profile_template=req.profile_template,
                allow_private_network=req.allow_private_network,
                sync_mode=req.sync_mode,
                watermark_column=req.watermark_column,
                upload_diagnostics=(
                    self._file_connectors[cid].diagnostics()
                    if cid in self._file_connectors
                    else None
                ),
            )
            for cid, req in sorted(self._connections.items())
            if self._conn_session.get(cid, "default") == sid
        ]

    def _wrap_overlays(self, conn_id: str, conn: ProtocolConnector) -> ProtocolConnector:
        custom_ents = self._custom_entities.get(conn_id, {})
        custom_flds = self._custom_fields.get(conn_id, {})
        custom_fks = self._custom_fks.get(conn_id, {})
        if not custom_ents and not custom_flds and not custom_fks:
            return conn
        return _OverlayConnectorProxy(conn, custom_ents, custom_flds, custom_fks)

    def build_connector(self, conn_id: str, *, use_pool: bool = True) -> ProtocolConnector:
        """Instantiate or reuse a pooled protocol connector for conn_id (with overlays)."""
        if conn_id in self._export_connectors:
            return self._wrap_overlays(conn_id, self._export_connectors[conn_id])
        if conn_id in self._injected_connectors:
            return self._wrap_overlays(conn_id, self._injected_connectors[conn_id])
        req = self._connections.get(conn_id)
        if req is None:
            raise KeyError(f"Unknown connection id: {conn_id!r}")

        if use_pool and conn_id in self._pooled_connectors:
            pooled = self._pooled_connectors[conn_id]
            cached_cat = self._catalog_cache.get(conn_id)
            if cached_cat is not None:
                seed_fn = getattr(pooled, "seed_catalog", None)
                if callable(seed_fn):
                    seed_fn(cached_cat)
            return self._wrap_overlays(conn_id, pooled)

        poolable = False
        with use_ssrf_resolver(self._resolver):
            conn: ProtocolConnector
            if req.protocol == "sql":
                db_uri = self._resolve_sql_uri(req.endpoint_url, req.auth_profile)
                sql_conn = SQLConnector(db_uri, system_name=conn_id)
                conn = (
                    _SQLiteAutoincrementProxy(sql_conn)
                    if sql_conn._engine.dialect.name == "sqlite"
                    else sql_conn
                )
            elif req.protocol == "openapi3":
                openapi_path = req.extra_vars.get("_openapi_path", "/openapi.json")
                conn = OpenAPIConnector(
                    req.endpoint_url,
                    openapi_path=openapi_path,
                    system_name=conn_id,
                    allow_private_network=req.allow_private_network,
                    auth_profile=req.auth_profile,
                    broker=self.broker,
                    inner_transport=self._transport_override,
                )
                poolable = True
            elif req.protocol == "odata":
                conn = ODataConnector(
                    req.endpoint_url,
                    system_name=conn_id,
                    allow_private_network=req.allow_private_network,
                    auth_profile=req.auth_profile,
                    broker=self.broker,
                    inner_transport=self._transport_override,
                )
                poolable = True
            elif req.protocol == "graphql":
                conn = GraphQLConnector(
                    req.endpoint_url,
                    system_name=conn_id,
                    sdl_text=req.sdl_text,
                    allow_private_network=req.allow_private_network,
                    auth_profile=req.auth_profile,
                    broker=self.broker,
                    inner_transport=self._transport_override,
                )
                exact_client = _build_exact_graphql_client(
                    req.endpoint_url,
                    allow_private_network=req.allow_private_network,
                    inner_transport=self._transport_override,
                    resolver=self._resolver,
                    timeout=30.0,
                )
                if exact_client is not None:
                    conn._client = exact_client
                poolable = True
            elif req.protocol == "yaml_profile":
                if not req.profile_template:
                    raise ValueError("yaml_profile connection requires profile_template")
                rendered = load_profile_template(
                    req.profile_template,
                    base_url=req.endpoint_url,
                    auth_profile=req.auth_profile,
                    api_version=req.api_version,
                    allow_private_network=req.allow_private_network,
                    extra_vars=req.extra_vars,
                )
                if rendered.get("protocol") == "odata":
                    odata_cfg = rendered.get("odata") or {}
                    conn = ODataConnector(
                        req.endpoint_url,
                        system_name=conn_id,
                        allow_private_network=req.allow_private_network,
                        auth_profile=req.auth_profile,
                        broker=self.broker,
                        inner_transport=self._transport_override,
                        batch_format=odata_cfg.get("batch_format", "multipart"),
                        enable_csrf_handshake=bool(odata_cfg.get("enable_csrf_handshake", True)),
                    )
                else:
                    spec = YAMLConnectorSpec.model_validate(rendered)
                    conn = YAMLSpecConnector(
                        spec,
                        broker=self.broker,
                        inner_transport=self._transport_override,
                        resolver=self._resolver,
                    )
                poolable = True
            elif req.protocol == "yaml_spec":
                if not req.yaml_spec_text:
                    raise ValueError("yaml_spec connection requires yaml_spec_text")
                spec = YAMLConnectorSpec.from_yaml(req.yaml_spec_text)
                conn = YAMLSpecConnector(
                    spec,
                    broker=self.broker,
                    inner_transport=self._transport_override,
                    resolver=self._resolver,
                )
                poolable = True
            else:
                raise ValueError(f"Unsupported protocol: {req.protocol!r}")
        if use_pool and poolable:
            self._pooled_connectors[conn_id] = conn
        cached_cat = self._catalog_cache.get(conn_id)
        if cached_cat is not None:
            seed_fn = getattr(conn, "seed_catalog", None)
            if callable(seed_fn):
                seed_fn(cached_cat)
        return self._wrap_overlays(conn_id, conn)

    def _entity_row_counts(self, conn_id: str, entity_names: list[str]) -> dict[str, int | None]:
        counts: dict[str, int | None] = {}
        if conn_id in self._file_connectors:
            sheets = self._file_connectors[conn_id].diagnostics().get("sheets", {})
            for name in entity_names:
                info = sheets.get(name)
                counts[name] = int(info["row_count"]) if info and "row_count" in info else None
            return counts
        if conn_id in self._export_connectors:
            exp = self._export_connectors[conn_id]
            for name in entity_names:
                counts[name] = exp.row_count(name)
            return counts
        req = self._connections.get(conn_id)
        if req is not None and req.protocol == "sql" and conn_id not in self._injected_connectors:
            db_uri = self._resolve_sql_uri(req.endpoint_url, req.auth_profile)
            sql_conn = SQLConnector(db_uri, system_name=conn_id)
            try:
                with sql_conn._engine.connect() as conn:
                    for name in entity_names:
                        try:
                            safe_tbl = name.replace('"', '""')
                            row = conn.execute(
                                sa.text(f'SELECT COUNT(*) FROM "{safe_tbl}"')
                            ).fetchone()
                            counts[name] = int(row[0]) if row else None
                        except Exception:
                            counts[name] = None
            finally:
                sql_conn.close()
            return counts
        return counts

    async def get_catalog(self, conn_id: str, *, session_id: str = "default") -> SchemaCatalog:
        self._assert_conn_access(conn_id, session_id)
        if conn_id not in self._catalog_cache:
            conn = self.build_connector(conn_id)
            ephemeral = (
                conn_id not in self._file_connectors
                and conn_id not in self._export_connectors
                and conn_id not in self._injected_connectors
                and conn_id not in self._pooled_connectors
            )
            try:
                self._catalog_cache[conn_id] = await conn.discover_schema()
            finally:
                if ephemeral and hasattr(conn, "close"):
                    conn.close()
        return self._catalog_cache[conn_id]

    @staticmethod
    def _visible_field_count(ent: EntitySchema) -> int:
        """Count user-facing columns excluding synthetic internal columns like __row_id."""
        return sum(1 for f in ent.fields if not f.name.startswith("__"))

    @classmethod
    def _to_entity_list_item(
        cls, ent: EntitySchema, *, row_count: int | None = None
    ) -> EntityListItem:
        return EntityListItem(
            name=ent.name,
            primary_key=ent.primary_key,
            field_count=cls._visible_field_count(ent),
            fk_count=len(ent.foreign_keys),
            side_effect_count=len(ent.side_effects),
            row_count=row_count,
            is_described=ent.is_described,
            writable=ent.writable,
        )

    async def list_entities(
        self,
        conn_id: str,
        *,
        search: str = "",
        limit: int = 50,
        offset: int = 0,
        writable_only: bool = False,
        session_id: str = "default",
    ) -> PaginatedEntitiesResponse:
        sid = self._assert_conn_access(conn_id, session_id)
        catalog = await self.get_catalog(conn_id, session_id=sid)
        needle = search.strip().lower()
        matching = [
            ent
            for name, ent in sorted(catalog.entities.items())
            if (not needle or needle in name.lower()) and (not writable_only or ent.writable)
        ]
        sliced = matching[offset : offset + limit]
        row_counts = self._entity_row_counts(conn_id, [e.name for e in sliced])
        return PaginatedEntitiesResponse(
            conn_id=conn_id,
            total=len(matching),
            limit=limit,
            offset=offset,
            entities=[
                self._to_entity_list_item(ent, row_count=row_counts.get(ent.name))
                for ent in sliced
            ],
        )

    async def ensure_entities_described(
        self, conn_id: str, entity_names: list[str], *, session_id: str = "default"
    ) -> list[EntitySchema]:
        """Phase 2 lazy discovery: hydrate fields/FKs on demand for selected entities only."""
        sid = self._assert_conn_access(conn_id, session_id)
        lock = self._describe_locks.setdefault(conn_id, asyncio.Lock())
        async with lock:
            catalog = await self.get_catalog(conn_id, session_id=sid)
            pending = [
                name
                for name in dict.fromkeys(entity_names)
                if name in catalog.entities and not catalog.entities[name].is_described
            ]
            if not pending:
                return [catalog.entities[n] for n in entity_names if n in catalog.entities]

            conn = self.build_connector(conn_id)
            ephemeral = (
                conn_id not in self._file_connectors
                and conn_id not in self._export_connectors
                and conn_id not in self._injected_connectors
                and conn_id not in self._pooled_connectors
            )
            inner_conn = getattr(conn, "_inner", conn)
            updated_map: dict[str, EntitySchema] = {}
            try:
                if isinstance(inner_conn, LazyDescribingConnector):
                    with use_ssrf_resolver(self._resolver):
                        hydrated = await asyncio.wait_for(
                            inner_conn.describe_entities(pending),
                            timeout=max(
                                _probe_mod.DISCOVERY_OVERALL_SECONDS,
                                min(90.0, len(pending) * 1.5),
                            ),
                        )
                    for ent in hydrated:
                        with_overlays = _OverlayConnectorProxy.apply_entity_overlays(
                            ent,
                            self._custom_fields.get(conn_id, {}).get(ent.name, []),
                            self._custom_fks.get(conn_id, {}).get(ent.name, []),
                        )
                        catalog.entities[ent.name] = with_overlays
                        updated_map[ent.name] = with_overlays
            finally:
                if ephemeral:
                    if hasattr(inner_conn, "aclose"):
                        await inner_conn.aclose()
                    elif hasattr(conn, "close"):
                        conn.close()

            if updated_map:
                self._sync_mirroring_exports_entities(conn_id, updated_map)
            return [catalog.entities[n] for n in entity_names if n in catalog.entities]

    async def get_entity_detail(
        self, conn_id: str, entity_name: str, *, session_id: str = "default"
    ) -> EntitySchema:
        sid = self._assert_conn_access(conn_id, session_id)
        await self.ensure_entities_described(conn_id, [entity_name], session_id=sid)
        catalog = await self.get_catalog(conn_id, session_id=sid)
        ent = catalog.entities.get(entity_name)
        if ent is None:
            raise KeyError(f"Entity {entity_name!r} not found on connection {conn_id!r}")
        return ent

    def _finalize_file_export_mappings(
        self,
        compiled: CompiledMappingProposal,
        *,
        target_conn_id: str,
        src_ent: EntitySchema,
        tgt_ent: EntitySchema,
    ) -> None:
        tgt_req = self._connections.get(target_conn_id)
        is_file_export = target_conn_id in self._export_connectors or (
            tgt_req is not None and tgt_req.protocol == "file_export"
        )
        if not is_file_export or not compiled.mapping_spec.entities:
            return
        em = compiled.mapping_spec.entities[0]
        mapped_targets = {fm.target_field for fm in em.field_mappings}
        mapped_sources = {fm.source_field for fm in em.field_mappings if fm.source_field}
        tgt_field_names = {f.name for f in tgt_ent.fields}
        proposals = compiled.field_proposals.setdefault(em.source_entity, [])
        for sf in src_ent.fields:
            if sf.name == "__row_id":
                continue
            if (
                sf.name in tgt_field_names
                and sf.name not in mapped_targets
                and sf.name not in mapped_sources
            ):
                em.field_mappings.append(
                    FieldMapping(
                        source_field=sf.name,
                        target_field=sf.name,
                        mapping_kind="direct",
                    )
                )
                proposals.append(
                    FieldMappingProposal(
                        source_field=sf.name,
                        target_field=sf.name,
                        confidence=1.0,
                        rationale=f"Direct 1:1 file-export column mapping for {sf.name!r}",
                        needs_review=False,
                    )
                )

    @staticmethod
    def _apply_financial_controls(
        spec: MappingSpec, controls: list[FinancialControl],
        source: EntitySchema, target: EntitySchema,
    ) -> None:
        if not controls:
            return
        if len(spec.entities) != 1:
            raise ValueError("Financial controls require one compiled mapping per pair")
        em = spec.entities[0].model_copy(update={"financial_controls": controls})
        spec.entities[0] = bind_entity(em, Fields(source), Fields(target))

    async def compile_mapping(
        self, req: CompileMappingRequest, *, session_id: str = "default"
    ) -> CompiledMappingProposal:
        sid = self._touch_session(session_id)
        await self.ensure_entities_described(
            req.source_conn_id, [req.source_entity], session_id=sid
        )
        await self.ensure_entities_described(
            req.target_conn_id, [req.target_entity], session_id=sid
        )
        src_ent = await self.get_entity_detail(
            req.source_conn_id, req.source_entity, session_id=sid
        )
        tgt_ent = await self.get_entity_detail(
            req.target_conn_id, req.target_entity, session_id=sid
        )
        src_sub = SchemaCatalog(
            system_name=req.source_conn_id,
            protocol="ir",
            entities={src_ent.name: src_ent},
        )
        tgt_sub = SchemaCatalog(
            system_name=req.target_conn_id,
            protocol="ir",
            entities={tgt_ent.name: tgt_ent},
        )
        samples = (
            {req.source_entity: req.sample_rows}
            if req.sample_rows and not req.financial_controls else {}
        )
        compiled = await self.compiler.compile_mapping(
            source_catalog=src_sub,
            target_catalog=tgt_sub,
            sample_rows_by_entity=samples,
        )
        self._finalize_file_export_mappings(
            compiled,
            target_conn_id=req.target_conn_id,
            src_ent=src_ent,
            tgt_ent=tgt_ent,
        )
        self._apply_financial_controls(
            compiled.mapping_spec, req.financial_controls, src_ent, tgt_ent,
        )
        return compiled

    async def compile_mapping_batch(
        self, req: CompileBatchRequest, *, session_id: str = "default"
    ) -> CompileBatchResponse:
        """Hydrate and compile multiple entity pairs in 1 round-trip with fault isolation."""
        sid = self._touch_session(session_id)
        src_names = list(dict.fromkeys(p.source_entity for p in req.pairs))
        tgt_names = list(dict.fromkeys(p.target_entity for p in req.pairs))

        await self.ensure_entities_described(req.source_conn_id, src_names, session_id=sid)
        await self.ensure_entities_described(req.target_conn_id, tgt_names, session_id=sid)

        src_cat = await self.get_catalog(req.source_conn_id, session_id=sid)
        tgt_cat = await self.get_catalog(req.target_conn_id, session_id=sid)

        sem = asyncio.Semaphore(8)

        paired_targets_by_source = {p.source_entity: p.target_entity for p in req.pairs}

        async def _compile_one(
            pair_idx: int, source_entity: str, target_entity: str
        ) -> tuple[int, CompiledMappingProposal | None, SkippedEntityInfo | None]:
            async with sem:
                src_ent = src_cat.entities.get(source_entity)
                tgt_ent = tgt_cat.entities.get(target_entity)
                if src_ent is None or tgt_ent is None:
                    return (
                        pair_idx,
                        None,
                        SkippedEntityInfo(
                            entity=source_entity,
                            reason=(
                                f"Table {source_entity!r} or {target_entity!r} could not be read."
                            ),
                        ),
                    )
                if not src_ent.fields or not tgt_ent.fields:
                    return (
                        pair_idx,
                        None,
                        SkippedEntityInfo(
                            entity=source_entity,
                            reason=f"Table {source_entity!r} returned no readable columns.",
                        ),
                    )
                try:
                    samples = (
                        {source_entity: req.sample_rows_by_entity[source_entity][:3]}
                        if source_entity in req.sample_rows_by_entity
                        and not req.pairs[pair_idx].financial_controls else {}
                    )
                    compiled = await self.compiler.compile_mapping(
                        source_catalog=SchemaCatalog(
                            system_name=req.source_conn_id,
                            protocol="ir",
                            entities={src_ent.name: src_ent},
                        ),
                        target_catalog=SchemaCatalog(
                            system_name=req.target_conn_id,
                            protocol="ir",
                            entities={tgt_ent.name: tgt_ent},
                        ),
                        sample_rows_by_entity=samples,
                        paired_targets_by_source=paired_targets_by_source,
                    )
                    self._finalize_file_export_mappings(
                        compiled,
                        target_conn_id=req.target_conn_id,
                        src_ent=src_ent,
                        tgt_ent=tgt_ent,
                    )
                    self._apply_financial_controls(
                        compiled.mapping_spec, req.pairs[pair_idx].financial_controls,
                        src_ent, tgt_ent,
                    )
                    return pair_idx, compiled, None
                except CredentialExpiredError:
                    raise
                except Exception as exc:
                    plain_reason, tech_detail = _sanitize_skipped_entity_reason(source_entity, exc)
                    return (
                        pair_idx,
                        None,
                        SkippedEntityInfo(
                            entity=source_entity,
                            reason=plain_reason,
                            technical_detail=tech_detail,
                        ),
                    )

        outcomes = await asyncio.gather(
            *(
                _compile_one(idx, pair.source_entity, pair.target_entity)
                for idx, pair in enumerate(req.pairs)
            )
        )
        outcomes.sort(key=lambda item: item[0])

        entities_spec: list[EntityMapping] = []
        proposals_by_entity: dict[str, list[Any]] = {}
        skipped: list[SkippedEntityInfo] = []
        any_review = False

        for _idx, compiled, skip in outcomes:
            if skip is not None:
                skipped.append(skip)
                continue
            if compiled is None:
                continue
            entities_spec.extend(compiled.mapping_spec.entities)
            for s_name, props in compiled.field_proposals.items():
                proposals_by_entity[s_name] = [p.model_dump(mode="json") for p in props]
            if compiled.requires_hitl_review:
                any_review = True

        if not entities_spec and skipped:
            raise ValueError(skipped[0].reason)

        spec = MappingSpec(entities=entities_spec)
        if req.mapping_id:
            self._mappings[req.mapping_id] = spec
            self._mapping_sources[req.mapping_id] = (sid, req.source_conn_id)

        return CompileBatchResponse(
            mapping_spec=spec,
            field_proposals=proposals_by_entity,
            compiled_count=len(entities_spec),
            skipped_entities=skipped,
            requires_hitl_review=any_review,
            llm_tokens_at_runtime=0,
        )

    async def _execute_run_locked(
        self,
        *,
        run_id: str,
        source_conn_id: str,
        target_conn_id: str,
        mapping: MappingSpec,
        auto_approve: bool,
        sid: str,
        rechecking: bool,
        already_claimed: bool = False,
    ) -> MigrationResult:
        lock = self._lock_for_run(run_id)
        if lock.locked():
            raise RunConflictError(f"Run {run_id!r} is already executing")
        async with lock:
            if not already_claimed:
                self._active_runs.add(run_id)
            self._run_session[run_id] = sid
            config = {
                "source_conn_id": source_conn_id,
                "target_conn_id": target_conn_id,
                "mapping": mapping,
            }
            try:
                if rechecking or self.runner.requires_numeric_recheck(run_id, mapping):
                    self._assert_conn_access(target_conn_id, sid)
                    with use_ssrf_resolver(self._resolver):
                        result = await self.runner.reverify_numeric(
                            run_id, mapping, self.build_connector(target_conn_id),
                        )
                    if result.error_message:
                        self._run_errors[run_id] = result.error_message
                    else:
                        self._run_configs[run_id] = config
                    return result
                self._run_configs[run_id] = config
                await self.ensure_entities_described(
                    source_conn_id,
                    [em.source_entity for em in mapping.entities],
                    session_id=sid,
                )
                await self.ensure_entities_described(
                    target_conn_id,
                    list(dict.fromkeys(em.target_entity for em in mapping.entities)),
                    session_id=sid,
                )
                source = self.build_connector(source_conn_id)
                target = self.build_connector(target_conn_id)
                with use_ssrf_resolver(self._resolver):
                    return await self.runner.run(
                        source=source,
                        target=target,
                        mapping=mapping,
                        run_id=run_id,
                        auto_approve=auto_approve,
                        session_id=sid,
                    )
            finally:
                self._active_runs.discard(run_id)

    async def _await_paused_background_teardown(self, run_id: str) -> None:
        """Let an already-paused background task finish its finally cleanup before resume."""
        bg_task = self._background_tasks.get(run_id)
        if bg_task is None or bg_task.done():
            return
        info = self.state.get_run_info(run_id)
        cur_state = str(info["state"]) if info else ""
        if cur_state.startswith("AWAITING_") or cur_state in {
            RunState.QUARANTINE_REVIEW.value,
            RunState.COMPLETED.value,
            RunState.FAILED.value,
        }:
            with contextlib.suppress(BaseException):
                await asyncio.wait_for(asyncio.shield(bg_task), timeout=2.0)

    async def start_or_resume_run(
        self,
        *,
        run_id: str,
        source_conn_id: str,
        target_conn_id: str,
        mapping: MappingSpec,
        auto_approve: bool = False,
        session_id: str = "default",
    ) -> MigrationResult:
        sid = self._assert_conn_access(target_conn_id, session_id)
        existing_owner = self._run_session.get(run_id) or self.state.get_run_session_id(run_id)
        if existing_owner is not None and existing_owner != sid:
            raise KeyError(f"Unknown run_id={run_id!r}")
        await self._await_paused_background_teardown(run_id)
        bg_task = self._background_tasks.get(run_id)
        if run_id in self._active_runs or (bg_task is not None and not bg_task.done()):
            raise RunConflictError(f"Run {run_id!r} is already executing")
        if self.state.has_repairs(run_id):
            raise RunConflictError("Resume the approved Gate 4 plan to finish repair work.")
        if self.state.unresolved_writes(run_id):
            raise RunConflictError("Review unresolved writes against destination history.")
        # Source credentials and temporary uploads may have expired. Only the
        # original session with access to the destination can request a recheck.
        rechecking = existing_owner == sid and self.runner.requires_numeric_recheck(run_id, mapping)
        if not rechecking or source_conn_id in self._connections:
            self._assert_conn_access(source_conn_id, sid)
        self._run_errors.pop(run_id, None)
        self._run_progress.pop(run_id, None)
        self.runner._live_progress.pop(run_id, None)
        return await self._execute_run_locked(
            run_id=run_id,
            source_conn_id=source_conn_id,
            target_conn_id=target_conn_id,
            mapping=mapping,
            auto_approve=auto_approve,
            sid=sid,
            rechecking=rechecking,
        )

    async def resume_existing_run(
        self, run_id: str, *, auto_approve: bool = False, session_id: str = "default"
    ) -> MigrationResult:
        sid = self._assert_run_access(run_id, session_id)
        cfg = self._run_configs.get(run_id)
        if cfg is None:
            raise KeyError(f"Unknown run configuration for run_id={run_id!r}")
        return await self.start_or_resume_run(
            run_id=run_id,
            source_conn_id=cfg["source_conn_id"],
            target_conn_id=cfg["target_conn_id"],
            mapping=cfg["mapping"],
            auto_approve=auto_approve,
            session_id=sid,
        )

    async def start_resume_background(
        self, run_id: str, *, auto_approve: bool = False, session_id: str = "default"
    ) -> dict[str, Any]:
        """Launch run resume in a tracked asyncio.Task and return HTTP 202 payload immediately."""
        sid = self._assert_run_access(run_id, session_id)
        if self.state.has_repairs(run_id):
            raise RunConflictError("Resume the approved Gate 4 plan to finish repair work.")
        if self.state.unresolved_writes(run_id):
            raise RunConflictError("Review unresolved writes against destination history.")
        cfg = self._run_configs.get(run_id)
        if cfg is None:
            raise KeyError(f"Unknown run configuration for run_id={run_id!r}")
        await self._await_paused_background_teardown(run_id)
        existing_task = self._background_tasks.get(run_id)
        if (
            run_id in self._active_runs
            or self._lock_for_run(run_id).locked()
            or (existing_task is not None and not existing_task.done())
        ):
            raise RunConflictError(f"Run {run_id!r} is already executing")

        self._run_errors.pop(run_id, None)
        self._run_progress.pop(run_id, None)
        self.runner._live_progress.pop(run_id, None)
        prev_info = self.state.get_run_info(run_id)
        rechecking = self.runner.requires_numeric_recheck(run_id, cfg["mapping"])
        if prev_info and prev_info.get("state") == RunState.FAILED.value and not rechecking:
            self.state.upsert_run(
                run_id=run_id,
                state=RunState.DISCOVERING,
                source_name=str(prev_info.get("source_name") or cfg["source_conn_id"]),
                target_name=str(prev_info.get("target_name") or cfg["target_conn_id"]),
                session_id=sid,
                clear_error_detail=True,
            )
        self._active_runs.add(run_id)

        async def _bg_worker() -> None:
            try:
                await self._execute_run_locked(
                    run_id=run_id,
                    source_conn_id=cfg["source_conn_id"],
                    target_conn_id=cfg["target_conn_id"],
                    mapping=cfg["mapping"],
                    auto_approve=auto_approve,
                    sid=sid,
                    rechecking=rechecking,
                    already_claimed=True,
                )
            except CredentialExpiredError as exc:
                self._run_errors[run_id] = str(exc)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                if rechecking:
                    self._run_errors[run_id] = (
                        "Destination verification was interrupted. Review the saved report."
                    )
                    return
                self._run_errors[run_id] = str(exc)
                logging.getLogger(__name__).exception("Background run %s failed", run_id)
                with contextlib.suppress(Exception):
                    existing_detail = self.state.get_run_failure_detail(run_id)
                    detail = existing_detail or build_run_failure_detail(exc)
                    self.state.upsert_run(
                        run_id=run_id,
                        state=RunState.FAILED,
                        source_name=cfg["source_conn_id"],
                        target_name=cfg["target_conn_id"],
                        session_id=sid,
                        error_detail=detail,
                    )
                    if existing_detail is None:
                        self.runner._emit(run_id, RunEventType.RUN_FAILED, detail)
            finally:
                self._active_runs.discard(run_id)
                self._background_tasks.pop(run_id, None)

        task = asyncio.create_task(_bg_worker())
        self._background_tasks[run_id] = task
        return {"run_id": run_id, "state": "RUNNING", "status": "RUNNING"}

    async def cancel_background_tasks(self) -> None:
        """Cancel and cleanly await any active background migration tasks during shutdown."""
        tasks = [t for t in self._background_tasks.values() if not t.done()]
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        self._background_tasks.clear()
        self._active_runs.clear()

    async def shutdown(self) -> None:
        await self.cancel_background_tasks()
        self.close()

    def approve_gate(
        self,
        *,
        run_id: str,
        gate: GateName,
        approver: str,
        expected_artifact_hash: str | None = None,
        policy_overrides: dict[str, Any] | None = None,
        notes: str = "",
        session_id: str = "default",
    ) -> None:
        self._assert_run_access(run_id, session_id)
        if gate == GateName.QUARANTINE_RESOLUTION and self._lock_for_run(run_id).locked():
            raise RunConflictError("Gate 4 execution is active.")
        if expected_artifact_hash is not None:
            artifact = self.runner.ledger.get_gate_artifact(run_id, gate)
            if artifact is None:
                raise KeyError(f"No pending artifact found for run={run_id!r}, gate={gate.value!r}")
            if artifact["artifact_hash"] != expected_artifact_hash:
                raise StaleArtifactHashError(expected_artifact_hash, artifact["artifact_hash"])
        self.runner.approve_gate(
            run_id=run_id,
            gate=gate,
            approver=approver,
            policy_overrides=policy_overrides,
            notes=notes,
        )

    def list_runs(self, *, session_id: str = "default") -> list[dict[str, Any]]:
        sid = self._touch_session(session_id)
        return self.state.list_runs(session_id=sid)

    def get_gate_artifact(
        self, run_id: str, gate: GateName, *, session_id: str = "default"
    ) -> dict[str, Any]:
        self._assert_run_access(run_id, session_id)
        artifact = self.runner.ledger.get_gate_artifact(run_id, gate)
        if artifact is None:
            raise KeyError(f"No gate artifact for run={run_id!r}, gate={gate.value!r}")
        decision = self.runner.ledger.has_valid_approval(
            run_id=run_id,
            gate=gate,
            expected_hash=artifact["artifact_hash"],
        )
        return {
            "run_id": run_id,
            "gate": gate.value,
            "artifact_hash": artifact["artifact_hash"],
            "approved": decision is not None,
            "decision": decision.model_dump(mode="json") if decision else None,
            "payload": artifact["payload"],
        }

    def get_run_records(
        self,
        run_id: str,
        *,
        entity: str | None = None,
        status: str | None = None,
        limit: int = 50,
        offset: int = 0,
        session_id: str = "default",
    ) -> RunRecordsResponse:
        """Return paginated per-record source_pk -> target_id audit crosswalk for Step 4."""
        self._assert_run_access(run_id, session_id)
        if self.state.get_run_state(run_id) is None:
            raise KeyError(f"Unknown run_id={run_id!r}")
        cfg = self._run_configs.get(run_id)
        ent_to_tgt: dict[str, str] = {}
        if cfg and cfg.get("mapping") is not None:
            ent_to_tgt = {
                em.source_entity: em.target_entity for em in cfg["mapping"].entities
            }
        total, items = self.state.list_run_record_crosswalk(
            run_id,
            entity=entity,
            status=status,
            limit=limit,
            offset=offset,
            entity_to_target=ent_to_tgt,
        )
        return RunRecordsResponse(
            run_id=run_id,
            total=total,
            items=[RunRecordCrosswalkItem(**row) for row in items],
        )

    def export_run_records_csv(
        self,
        run_id: str,
        *,
        entity: str | None = None,
        status: str | None = None,
        session_id: str = "default",
    ) -> str:
        """Export full run ID crosswalk as formula-safe CSV text."""
        self._assert_run_access(run_id, session_id)
        if self.state.get_run_state(run_id) is None:
            raise KeyError(f"Unknown run_id={run_id!r}")
        cfg = self._run_configs.get(run_id)
        ent_to_tgt: dict[str, str] = {}
        if cfg and cfg.get("mapping") is not None:
            ent_to_tgt = {
                em.source_entity: em.target_entity for em in cfg["mapping"].entities
            }
        _total, items = self.state.list_run_record_crosswalk(
            run_id,
            entity=entity,
            status=status,
            limit=None,
            offset=0,
            entity_to_target=ent_to_tgt,
        )
        buf = io.StringIO()
        writer = csv.writer(buf, lineterminator="\n")
        writer.writerow(
            ["entity", "target_entity", "source_pk", "target_id", "status", "error", "updated_at"]
        )
        for item in items:
            writer.writerow(
                [
                    sanitize_formula_cell(item["entity"]),
                    sanitize_formula_cell(item["target_entity"]),
                    sanitize_formula_cell(item["source_pk"]),
                    sanitize_formula_cell(item["target_id"] or ""),
                    sanitize_formula_cell(item["status"]),
                    sanitize_formula_cell(item["error"] or ""),
                    item["updated_at"],
                ]
            )
        return buf.getvalue()

    def get_quarantine_records(self, run_id: str, *, session_id: str = "default") -> dict[str, Any]:
        self._assert_run_access(run_id, session_id)
        if self.state.get_run_state(run_id) is None:
            raise KeyError(f"Unknown run_id={run_id!r}")
        records = self.state.list_record_states(run_id)
        gate = self.runner.ledger.get_gate_artifact(run_id, GateName.SCHEMA_APPROVAL)
        # A missing policy must never make a protected record visible.
        legacy = set()
        if gate and compute_artifact_hash(gate["payload"]) == gate["artifact_hash"] and (
            self.runner.ledger.has_valid_approval(
                run_id=run_id, gate=GateName.SCHEMA_APPROVAL, expected_hash=gate["artifact_hash"],
            )
        ):
            legacy = {
                em["source_entity"] for em in gate["payload"].get("mapping", {}).get("entities", [])
                if not em.get("financial_controls")
            }
        for record in records:
            if record["entity"] not in legacy:
                record.pop("payload_json", None)
        quarantined = [
            {
                **r,
                "error_category": classify_quarantine_error(r.get("error_message")),
                "human_summary": humanize_quarantine_error(r.get("error_message")),
            }
            for r in records
            if r["status"] == RecordStatus.QUARANTINED.value
        ]
        blocked = [r for r in records if r["status"] == RecordStatus.BLOCKED_ON_PARENT.value]
        return {
            "run_id": run_id,
            "quarantined": quarantined,
            "blocked_on_parent": blocked,
        }

    def get_rollback_preflight(self, run_id: str, *, session_id: str = "default") -> dict[str, Any]:
        self._assert_run_access(run_id, session_id)
        if self.state.get_run_state(run_id) is None:
            raise KeyError(f"Unknown run_id={run_id!r}")
        blast_artifact = self.runner.ledger.get_gate_artifact(run_id, GateName.EXECUTION_APPROVAL)
        seq_warnings: list[str] = []
        if blast_artifact is not None:
            report = BlastRadiusReport.model_validate(blast_artifact["payload"])
            seq_warnings = SequenceGuard.rollback_sequence_warnings(report.sequence_findings)
        wal_entries, blocker = self.state.rollback_preflight(run_id)
        return {
            "run_id": run_id,
            "applied_wal_count": len(wal_entries),
            "rollback_error": blocker,
            "sequence_gap_warnings": seq_warnings,
            "requires_sequence_confirmation": len(seq_warnings) > 0,
        }

    def get_run_summary(self, run_id: str, *, session_id: str = "default") -> dict[str, Any]:
        self._assert_run_access(run_id, session_id)
        state = self.state.get_run_state(run_id)
        if state is None:
            raise KeyError(f"Unknown run_id={run_id!r}")
        events = self.state.list_events(run_id)
        live_prog = self._run_progress.get(run_id) or self.runner._live_progress.get(run_id)
        latest_progress: dict[str, Any] | None = dict(live_prog) if live_prog is not None else None
        last_error = self._run_errors.get(run_id)
        for ev in reversed(events):
            if latest_progress is None and ev.event_type == RunEventType.PROGRESS_UPDATED:
                latest_progress = dict(ev.payload)
            if last_error is None and ev.payload.get("error"):
                last_error = str(ev.payload["error"])
            if latest_progress is not None and last_error is not None:
                break
        raw_err_detail = self.state.get_run_failure_detail(run_id)
        if (
            run_id not in self._active_runs and not self._lock_for_run(run_id).locked()
            and (state in (RunState.FAILED, RunState.ROLLING_BACK) or not raw_err_detail)
        ):
            # Preserve historical rows and events, but never advertise unverified completion.
            held = self.state.undo_blocker(run_id)
            if held:
                raw_err_detail = held
                if state in (RunState.ROLLED_BACK, RunState.ROLLING_BACK):
                    state = RunState.FAILED
        rollback_error = (
            raw_err_detail
            if (
                raw_err_detail
                and raw_err_detail.get("code") in {"ROLLBACK_PARTIAL", "ROLLBACK_BLOCKED"}
                and state != RunState.ROLLED_BACK
            )
            else None
        )
        failure_detail = raw_err_detail if (
            state == RunState.FAILED or (raw_err_detail or {}).get("code") == "EXECUTION_INCOMPLETE"
        ) else None
        if state == RunState.FAILED and failure_detail is None and last_error is not None:
            failure_detail = {
                "code": "TRANSFER_FAILED",
                "title": "Transfer stopped unexpectedly",
                "plain_english_reason": str(last_error),
                "suggested_fix": (
                    "Review the details below, adjust your field matches in Step 2 if needed, "
                    "or click Retry Transfer."
                ),
                "technical_detail": str(last_error),
            }
        if last_error is None and failure_detail is not None:
            last_error = str(
                failure_detail.get("plain_english_reason") or failure_detail.get("title") or ""
            )
        summary: dict[str, Any] = {
            "run_id": run_id,
            "state": state.value,
            "record_counts": self.state.count_record_statuses(run_id),
            "decisions": [
                d.model_dump(mode="json") for d in self.runner.ledger.list_decisions(run_id)
            ],
            "reconciliation": (
                self.runner.ledger.current_verification(run_id)
                if not rollback_error and self.state.reconciliation_current(run_id) else None
            ),
        }
        if latest_progress is not None:
            summary["progress"] = latest_progress
            summary["live_progress"] = latest_progress
        if last_error is not None:
            summary["error"] = last_error
        if failure_detail is not None:
            summary["failure_detail"] = failure_detail
        if rollback_error is not None:
            summary["rollback_error"] = rollback_error
        return summary

    def list_run_events(
        self, run_id: str, *, since_seq: int = 0, session_id: str = "default"
    ) -> list[RunEvent]:
        self._assert_run_access(run_id, session_id)
        return self.state.list_events(run_id, since_seq=since_seq)

    async def propose_self_heal(self, run_id: str, *, session_id: str = "default") -> SelfHealPlan:
        sid = self._assert_run_access(run_id, session_id)
        if self.state.pending_sources(run_id):
            raise RunConflictError("Revalidate source evidence before Gate 4 recovery.")
        cfg = self._run_configs.get(run_id)
        if cfg is None:
            raise KeyError(f"Unknown run_id={run_id!r}")
        lock = self._lock_for_run(run_id)
        if (
            lock.locked() or self.state.dispatching_count(run_id)
            or self.state.repair_conflicts(run_id) or self.state.undo_blocker(run_id)
        ):
            raise RunConflictError("Review outstanding writes before proposing repairs.")
        async with lock:
            if not self.state.has_repairs(run_id):
                self._require_ai_configured()
            target_catalog = await self.get_catalog(cfg["target_conn_id"], session_id=sid)
            return await self.runner.propose_self_heal(
                run_id=run_id,
                target_catalog=target_catalog,
                mapping=cfg["mapping"],
            )

    async def apply_self_heal(
        self, run_id: str, *, auto_approve: bool = False, session_id: str = "default"
    ) -> dict[str, int]:
        sid = self._assert_run_access(run_id, session_id)
        if self.state.pending_sources(run_id):
            raise RunConflictError("Revalidate source evidence before Gate 4 recovery.")
        if (
            self.state.dispatching_count(run_id) or self.state.incomplete_patches(run_id)
            or self.state.repair_conflicts(run_id) or self.state.undo_blocker(run_id)
        ):
            raise RunConflictError("Review outstanding writes against destination history.")
        cfg = self._run_configs.get(run_id)
        if cfg is None:
            raise KeyError(f"Unknown run_id={run_id!r}")
        lock = self._lock_for_run(run_id)
        if run_id in self._active_runs or lock.locked():
            raise RunConflictError(f"Run {run_id!r} is already executing")
        async with lock:
            target = self.build_connector(cfg["target_conn_id"])
            target_catalog = await self.get_catalog(cfg["target_conn_id"], session_id=sid)
            with use_ssrf_resolver(self._resolver):
                return await self.runner.apply_self_heal(
                    run_id=run_id,
                    target=target,
                    target_catalog=target_catalog,
                    mapping=cfg["mapping"],
                    auto_approve=auto_approve,
                )

    async def rollback_run(
        self,
        run_id: str,
        *,
        confirm_sequence_gaps: bool = False,
        session_id: str = "default",
    ) -> MigrationResult:
        sid = self._assert_run_access(run_id, session_id)
        lock = self._lock_for_run(run_id)
        if run_id in self._active_runs or lock.locked():
            raise RunConflictError(f"Run {run_id!r} is already executing")
        cfg = self._run_configs.get(run_id)
        if cfg is None:
            pre = self.get_rollback_preflight(run_id, session_id=sid)
            if pre["rollback_error"]:
                return self.runner.record_blocked_rollback(
                    run_id, pre["rollback_error"], pre["applied_wal_count"],
                    pre["sequence_gap_warnings"],
                )
            raise KeyError(f"Unknown run_id={run_id!r}")
        async with lock:
            target = self.build_connector(cfg["target_conn_id"])
            with use_ssrf_resolver(self._resolver):
                return await self.runner.rollback(
                    run_id=run_id,
                    target=target,
                    mapping=cfg["mapping"],
                    confirm_sequence_gaps=confirm_sequence_gaps,
                )

    async def start_rollback_background(
        self,
        run_id: str,
        *,
        confirm_sequence_gaps: bool = False,
        session_id: str = "default",
    ) -> dict[str, Any]:
        """Launch rollback in a tracked asyncio.Task and return HTTP 202 payload immediately."""
        sid = self._assert_run_access(run_id, session_id)
        await self._await_paused_background_teardown(run_id)
        existing_task = self._background_tasks.get(run_id)
        if (
            run_id in self._active_runs
            or self._lock_for_run(run_id).locked()
            or (existing_task is not None and not existing_task.done())
        ):
            raise RunConflictError(f"Run {run_id!r} is already executing")

        pre = self.get_rollback_preflight(run_id, session_id=sid)
        if pre["rollback_error"]:
            result = self.runner.record_blocked_rollback(
                run_id, pre["rollback_error"], pre["applied_wal_count"],
                pre["sequence_gap_warnings"],
            )
            return {
                **result.model_dump(mode="json"),
                "status": "ROLLBACK_BLOCKED",
                "rollback_error": pre["rollback_error"],
            }
        cfg = self._run_configs.get(run_id)
        if cfg is None:
            raise KeyError(f"Unknown run_id={run_id!r}")
        if pre["requires_sequence_confirmation"] and not confirm_sequence_gaps:
            return {
                "run_id": run_id,
                "state": (self.state.get_run_state(run_id) or RunState.COMPLETED).value,
                "status": "CONFIRMATION_REQUIRED",
                "sequence_gap_warnings": pre["sequence_gap_warnings"],
            }

        prev_state = self.state.get_run_state(run_id) or RunState.COMPLETED
        restore_state = (
            prev_state if prev_state != RunState.ROLLING_BACK else RunState.COMPLETED
        )
        run_info = self.state.get_run_info(run_id)
        src_label = str(run_info["source_name"]) if run_info else cfg["source_conn_id"]
        tgt_label = str(run_info["target_name"]) if run_info else cfg["target_conn_id"]

        self._run_errors.pop(run_id, None)
        self._run_progress.pop(run_id, None)
        self.runner._live_progress.pop(run_id, None)
        self.state.upsert_run(
            run_id=run_id,
            state=RunState.ROLLING_BACK,
            source_name=src_label,
            target_name=tgt_label,
            session_id=sid,
            clear_error_detail=True,
        )
        self._active_runs.add(run_id)

        async def _bg_rollback() -> None:
            lock = self._lock_for_run(run_id)
            async with lock:
                try:
                    target = self.build_connector(cfg["target_conn_id"])
                    with use_ssrf_resolver(self._resolver):
                        res = await self.runner.rollback(
                            run_id=run_id,
                            target=target,
                            mapping=cfg["mapping"],
                            confirm_sequence_gaps=confirm_sequence_gaps,
                        )
                    if res.error_message:
                        self._run_errors[run_id] = res.error_message
                except asyncio.CancelledError:
                    self.state.upsert_run(
                        run_id=run_id,
                        state=restore_state,
                        source_name=src_label,
                        target_name=tgt_label,
                        session_id=sid,
                    )
                    raise
                except Exception:
                    self._run_errors[run_id] = "Undo interrupted. Review destination history."
                    with contextlib.suppress(Exception):
                        cur_detail = self.state.undo_blocker(run_id) or {
                            "code": "ROLLBACK_PARTIAL",
                            "title": "Undo could not finish",
                            "plain_english_reason": self._run_errors[run_id],
                            "suggested_fix": "Check the connection and review Undo preflight.",
                            "technical_detail": "Undo interrupted.",
                        }
                        self.state.upsert_run(
                            run_id=run_id,
                            state=restore_state,
                            source_name=src_label,
                            target_name=tgt_label,
                            session_id=sid,
                            error_detail=cur_detail,
                        )
                finally:
                    self._active_runs.discard(run_id)
                    self._background_tasks.pop(run_id, None)

        task = asyncio.create_task(_bg_rollback())
        self._background_tasks[run_id] = task
        return {"run_id": run_id, "state": "ROLLING_BACK", "status": "ROLLING_BACK"}

    def generate_certificate(
        self, run_id: str, *, session_id: str = "default"
    ) -> tuple[AuditCertificate, str]:
        self._assert_run_access(run_id, session_id)
        cfg = self._run_configs.get(run_id)
        src_label = self._friendly_connection_label(cfg["source_conn_id"]) if cfg else None
        tgt_label = self._friendly_connection_label(cfg["target_conn_id"]) if cfg else None
        cert = self.cert_gen.generate(
            run_id=run_id,
            state_store=self.state,
            ledger=self.runner.ledger,
            source_label=src_label,
            target_label=tgt_label,
        )
        html_doc = self.cert_gen.render_html(cert)
        return cert, html_doc

    def get_run_state(self, run_id: str, *, session_id: str = "default") -> RunState | None:
        self._assert_run_access(run_id, session_id)
        return self.state.get_run_state(run_id)

    def _require_ai_configured(self) -> None:
        if self._compiler_overridden:
            return
        if self.llm_client.is_ai_enabled() or self.llm_client.is_explicit_deterministic():
            return
        raise AINotConfiguredError("AI features are not enabled on this server yet.")

    def get_ai_health_status(self) -> dict[str, Any]:
        """Return strictly non-secret AI capability mode without exposing keys or vault refs."""
        is_metadata_ai = self.llm_client.is_ai_enabled()
        return {
            "ai_enabled": is_metadata_ai,
            "ai_mode": "metadata_ai" if is_metadata_ai else "deterministic",
            "ai_status_label": (
                "0 GPU \u00b7 Metadata AI Active"
                if is_metadata_ai
                else "0 GPU \u00b7 Deterministic Mode"
            ),
        }

    async def _rehash_gate1_for_run(self, run_id: str) -> str | None:
        cfg = self._run_configs.get(run_id)
        if cfg is None:
            return None
        artifact = self.runner.ledger.get_gate_artifact(run_id, GateName.SCHEMA_APPROVAL)
        if artifact is None:
            return None
        run_sid = self._run_session.get(run_id, "default")
        source_catalog = await self.get_catalog(cfg["source_conn_id"], session_id=run_sid)
        target_catalog = await self.get_catalog(cfg["target_conn_id"], session_id=run_sid)
        mapping: MappingSpec = cfg["mapping"]
        target_conn = self.build_connector(cfg["target_conn_id"])
        target_entities = list(dict.fromkeys(em.target_entity for em in mapping.entities))
        source_catalog = bind_catalog(source_catalog, {em.source_entity for em in mapping.entities})
        target_catalog = bind_catalog(target_catalog, set(target_entities))
        plan = self.runner.planner.build_plan(
            target_catalog,
            target_entities,
            supports_atomic_graph=bool(getattr(target_conn, "supports_atomic_graph", False)),
        )
        schema_artifact = build_schema_gate_artifact(source_catalog, target_catalog, mapping, plan)
        new_hash = compute_artifact_hash(schema_artifact)
        self.runner.ledger.save_gate_artifact(
            run_id=run_id,
            gate=GateName.SCHEMA_APPROVAL,
            artifact_hash=new_hash,
            artifact_payload=schema_artifact,
        )
        return new_hash

    async def add_virtual_entity(
        self, conn_id: str, req: CreateVirtualEntityRequest, *, session_id: str = "default"
    ) -> EntitySchema:
        sid = self._assert_conn_access(conn_id, session_id)
        catalog = await self.get_catalog(conn_id, session_id=sid)
        if req.name in catalog.entities:
            raise DuplicateSchemaError(
                f"Entity {req.name!r} already exists on connection {conn_id!r}"
            )
        fields = list(req.fields)
        if not any(f.name == req.primary_key for f in fields):
            fields.insert(
                0,
                FieldSchema(
                    name=req.primary_key,
                    field_type="string",  # type: ignore[arg-type]
                    nullable=False,
                    is_primary_key=True,
                ),
            )
        ent = EntitySchema(
            name=req.name,
            primary_key=req.primary_key,
            natural_keys=list(req.natural_keys),
            external_id_field=req.external_id_field,
            fields=fields,
        )
        self._custom_entities.setdefault(conn_id, {})[req.name] = ent
        self._catalog_cache.pop(conn_id, None)
        for rid, cfg in list(self._run_configs.items()):
            if cfg["source_conn_id"] == conn_id or cfg["target_conn_id"] == conn_id:
                await self._rehash_gate1_for_run(rid)
        return ent

    async def add_entity_field(
        self, conn_id: str, entity_name: str, req: AddFieldRequest, *, session_id: str = "default"
    ) -> AddFieldResponse:
        sid = self._assert_conn_access(conn_id, session_id)
        if req.run_id:
            self._assert_run_access(req.run_id, sid)
        ent = await self.get_entity_detail(conn_id, entity_name, session_id=sid)
        if ent.get_field(req.name) is not None:
            raise DuplicateSchemaError(
                f"Field {req.name!r} already exists on {conn_id}.{entity_name}"
            )
        fld = FieldSchema(
            name=req.name,
            field_type=req.field_type,
            nullable=req.nullable,
            default=req.default_value,
            is_primary_key=req.is_primary_key,
            is_external_id=req.is_external_id,
            is_auto_number=req.is_auto_number,
            semantic_hint=req.semantic_hint,
        )
        self._custom_fields.setdefault(conn_id, {}).setdefault(entity_name, []).append(fld)
        self._catalog_cache.pop(conn_id, None)
        updated_ent = await self.get_entity_detail(conn_id, entity_name, session_id=sid)
        snippets = generate_target_field_snippets(entity_name, fld)

        invalidated: list[str] = []
        target_rids = (
            [req.run_id]
            if req.run_id
            else [
                rid
                for rid, cfg in self._run_configs.items()
                if cfg["source_conn_id"] == conn_id or cfg["target_conn_id"] == conn_id
            ]
        )
        for rid in target_rids:
            if await self._rehash_gate1_for_run(rid) is not None:
                invalidated.append(rid)

        return AddFieldResponse(
            conn_id=conn_id,
            entity=updated_ent,
            sql_ddl=snippets["sql_ddl"],
            salesforce_xml=snippets["salesforce_xml"],
            invalidated_run_ids=invalidated,
        )

    async def _resolve_source_entity_for_mapping(
        self,
        *,
        mapping_id: str,
        run_id: str | None,
        source_entity_name: str,
        session_id: str,
    ) -> EntitySchema | None:
        src_conn_id: str | None = None
        if run_id and run_id in self._run_configs:
            src_conn_id = str(self._run_configs[run_id]["source_conn_id"])
        elif mapping_id in self._mapping_sources:
            owner, cid = self._mapping_sources[mapping_id]
            if owner == session_id and cid in self._connections:
                src_conn_id = cid

        if src_conn_id:
            try:
                return await self.get_entity_detail(
                    src_conn_id, source_entity_name, session_id=session_id
                )
            except KeyError:
                pass

        # Fallback: locate a session-owned connection catalog containing source_entity_name
        candidates: list[tuple[int, str]] = []
        for cid, cat in self._catalog_cache.items():
            if self._conn_session.get(cid, "default") != session_id:
                continue
            if source_entity_name in cat.entities:
                req = self._connections.get(cid)
                rank = 0 if (req is not None and req.role == "source") else 1
                candidates.append((rank, cid))
        if candidates:
            candidates.sort()
            best_cid = candidates[0][1]
            ent = self._catalog_cache[best_cid].entities.get(source_entity_name)
            if ent is not None and ent.is_described:
                return ent
        return None

    async def update_mapping(
        self, mapping_id: str, req: UpdateMappingRequest, *, session_id: str = "default"
    ) -> UpdateMappingResponse:
        sid = self._touch_session(session_id)
        if req.run_id:
            self._assert_run_access(req.run_id, sid)
        cfg = self._run_configs.get(req.run_id) if req.run_id else None
        if cfg and any(
            m.financial_controls for spec in (req.mapping, cfg["mapping"]) for m in spec.entities
        ):
            if self.state.get_run_state(req.run_id) != RunState.AWAITING_SCHEMA_APPROVAL or (
                self.runner.ledger.get_latest_decision(req.run_id, GateName.SCHEMA_APPROVAL)
            ):
                raise ValueError("Financial mappings are frozen after schema review")
            for em in req.mapping.entities:
                old = cfg["mapping"].by_source(em.source_entity)
                if old and old.financial_controls and (
                    "financial_controls" not in em.model_fields_set
                ):
                    raise ValueError("Include the financial controls or explicitly clear them")
        for em in req.mapping.entities:
            src_ent = await self._resolve_source_entity_for_mapping(
                mapping_id=mapping_id,
                run_id=req.run_id,
                source_entity_name=em.source_entity,
                session_id=sid,
            )
            target = None
            if cfg and em.financial_controls:
                target = Fields(await self.get_entity_detail(
                    cfg["target_conn_id"], em.target_entity, session_id=sid,
                ))
            bound = bind_entity(em, Fields(src_ent), target) if src_ent is not None else em
            seen_targets: set[str] = set()
            for fm in bound.field_mappings:
                if fm.target_field in seen_targets:
                    raise ValueError(f"Duplicate target field mapping: {fm.target_field!r}")
                seen_targets.add(fm.target_field)
                try:
                    build_field_projection_sql(fm)
                    if src_ent is not None and (
                        (fm.transform_sql and fm.transform_sql.strip())
                        or (fm.default_if_empty is not None and fm.default_if_empty != "")
                    ):
                        validate_field_mapping_sql(fm, src_ent)
                except ValueError as exc:
                    raise ValueError(
                        humanize_sql_validation_error(exc, target_field=fm.target_field)
                    ) from exc

        self._mappings[mapping_id] = req.mapping
        new_hash: str | None = None
        if req.run_id and req.run_id in self._run_configs:
            prev_mapping: MappingSpec | None = self._run_configs[req.run_id].get("mapping")
            if prev_mapping is not None:
                prev_by_src = {e.source_entity: e for e in prev_mapping.entities}
                for em in req.mapping.entities:
                    prev_em = prev_by_src.get(em.source_entity)
                    if prev_em is not None:
                        if not em.business_rules and prev_em.business_rules:
                            em.business_rules = list(prev_em.business_rules)
                        if not em.excluded_cluster_ids and prev_em.excluded_cluster_ids:
                            em.excluded_cluster_ids = list(prev_em.excluded_cluster_ids)
                        if not em.included_cluster_ids and prev_em.included_cluster_ids:
                            em.included_cluster_ids = list(prev_em.included_cluster_ids)
            self._run_configs[req.run_id]["mapping"] = req.mapping
            self.runner._readiness_cache.pop(req.run_id, None)
            self.runner._readiness_dirty_runs.add(req.run_id)
            new_hash = await self._rehash_gate1_for_run(req.run_id)
        return UpdateMappingResponse(
            mapping_id=mapping_id,
            mapping=req.mapping,
            gate1_artifact_hash=new_hash,
        )

    async def preview_mapping(
        self, req: MappingPreviewRequest, *, session_id: str = "default"
    ) -> MappingPreviewResponse:
        sid = self._touch_session(session_id)
        src_ent = await self.get_entity_detail(
            req.source_conn_id, req.entity_mapping.source_entity, session_id=sid
        )
        tgt_ent = await self.get_entity_detail(
            req.target_conn_id, req.entity_mapping.target_entity, session_id=sid
        )

        bound = bind_entity(req.entity_mapping, Fields(src_ent), Fields(tgt_ent))
        limit = max(1, min(50, int(req.sample_size)))
        needed_cols_list: list[str] = []
        if src_ent.primary_key and src_ent.primary_key != "__row_id":
            needed_cols_list.append(src_ent.primary_key)
        src_field_names = {f.name for f in src_ent.fields if f.name != "__row_id"}
        for fm in bound.field_mappings:
            for s in fm.effective_source_fields():
                if s in src_field_names and s not in needed_cols_list:
                    needed_cols_list.append(s)
        if not needed_cols_list:
            needed_cols_list = [f.name for f in src_ent.fields if f.name != "__row_id"]
        needed_cols_set = frozenset(needed_cols_list)

        cache_key = (sid, req.source_conn_id, req.entity_mapping.source_entity)
        rows: list[dict[str, Any]]
        exact = bound.financial_inputs
        cached_entry = None if exact else self._preview_sample_cache.get(cache_key)
        if req.sample_rows:
            rows = [dict(r) for r in req.sample_rows[:limit]]
        elif (
            not req.refresh
            and cached_entry is not None
            and (not cached_entry[1] or needed_cols_set.issubset(cached_entry[1]))
            and (cached_entry[0].num_rows >= limit or cached_entry[0].num_rows == 0 or limit <= 10)
        ):
            rows = cached_entry[0].to_pylist()[:limit]
        elif not exact and req.source_conn_id in self._file_connectors:
            rows = await asyncio.to_thread(
                self._file_connectors[req.source_conn_id].sample_rows,
                req.entity_mapping.source_entity,
                limit=limit,
            )
            tbl = pa.Table.from_pylist(rows) if rows else pa.table({})
            self._preview_sample_cache[cache_key] = (
                tbl,
                frozenset(src_field_names),
            )
        else:
            fetch_cols = (
                sorted(needed_cols_set | cached_entry[1])
                if cached_entry is not None and not req.refresh
                else needed_cols_list
            )
            src_conn = self.build_connector(req.source_conn_id)
            rows = []
            with use_ssrf_resolver(self._resolver), exact_scope(exact):
                async for batch in src_conn.read_batches(
                    req.entity_mapping.source_entity,
                    batch_size=limit,
                    max_rows=limit,
                    columns=fetch_cols,
                ):
                    if exact:
                        batch = prepare_columns(batch, exact)
                    rows.extend(batch.to_pylist())
                    if len(rows) >= limit:
                        rows = rows[:limit]
                        break
            if not exact:
                tbl = pa.Table.from_pylist(rows) if rows else pa.table({})
                self._preview_sample_cache[cache_key] = (
                    tbl,
                    frozenset(fetch_cols),
                )

        if not rows:
            return MappingPreviewResponse(rows=[], warning_count=0, error_count=0)

        # Ensure any user-added source fields exist on sample dicts with default/None so SQL builds
        copied_rows = [dict(r) for r in rows[:limit]]
        for fld in src_ent.fields:
            for r in copied_rows:
                if fld.name in exact:
                    r[fld.name] = exact_text(r.get(fld.name))
                else:
                    r.setdefault(fld.name, fld.default)

        src_table = pa.Table.from_pylist(copied_rows)
        xray = await asyncio.to_thread(
            self.runner.transformer.preview_transform,
            source_table=src_table,
            mapping=bound,
            target_schema=tgt_ent,
            limit=limit,
            redact_pii=req.redact_pii,
        )
        return MappingPreviewResponse(
            rows=xray.rows,
            warning_count=xray.warning_count,
            error_count=xray.error_count,
            llm_tokens_at_runtime=xray.llm_tokens_at_runtime,
        )

    async def _sample_entity_table(
        self,
        conn_id: str,
        entity_name: str,
        *,
        limit: int = 50,
        columns: list[str] | None = None,
    ) -> pa.Table | None:
        if conn_id in self._file_connectors:
            rows = await asyncio.to_thread(
                self._file_connectors[conn_id].sample_rows, entity_name, limit=limit
            )
            if columns and rows:
                col_set = set(columns)
                rows = [{k: v for k, v in r.items() if k in col_set} for r in rows]
            return pa.Table.from_pylist(rows) if rows else None
        conn = self.build_connector(conn_id)
        ephemeral = (
            conn_id not in self._file_connectors
            and conn_id not in self._export_connectors
            and conn_id not in self._injected_connectors
            and conn_id not in self._pooled_connectors
        )
        rows: list[dict[str, Any]] = []
        supports_columns = "columns" in inspect.signature(conn.read_batches).parameters
        try:
            with use_ssrf_resolver(self._resolver):
                kwargs: dict[str, Any] = {
                    "batch_size": min(limit, 1000),
                    "max_rows": limit,
                }
                if supports_columns and columns:
                    kwargs["columns"] = columns
                async for batch in conn.read_batches(entity_name, **kwargs):
                    rows.extend(batch.to_pylist())
                    if len(rows) >= limit:
                        rows = rows[:limit]
                        break
        finally:
            if ephemeral and hasattr(conn, "close"):
                conn.close()
        return pa.Table.from_pylist(rows) if rows else None

    @staticmethod
    def _select_forensics_columns(ent: EntitySchema) -> list[str]:
        """Select ONLY PK and candidate unlinked ID/reference columns for fast forensics."""
        declared_fks = {fk.source_field for fk in ent.foreign_keys}
        cols: list[str] = []
        seen: set[str] = set()
        if ent.primary_key and ent.get_field(ent.primary_key) is not None:
            cols.append(ent.primary_key)
            seen.add(ent.primary_key)
        for fld in ent.fields:
            if fld.name in seen or fld.name.startswith("__"):
                continue
            if fld.field_type not in {FieldType.STRING, FieldType.INT64}:
                continue
            if fld.name in declared_fks:
                continue
            col_tokens = {
                tok
                for tok in re.split(
                    r"[^a-z0-9]+",
                    re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", fld.name).lower(),
                )
                if tok
            }
            is_candidate = (
                fld.is_primary_key
                or fld.is_natural_key
                or fld.is_external_id
                or bool(
                    re.search(
                        r"(?:^id$|(?:^|[\s_\-])(?:id|pk|key|code|ref|fk|num|number)(?:__c)?$)",
                        fld.name,
                        re.IGNORECASE,
                    )
                )
                or bool(
                    col_tokens
                    & {
                        "id",
                        "ref",
                        "code",
                        "key",
                        "fk",
                        "parent",
                        "account",
                        "user",
                        "owner",
                        "dealer",
                    }
                )
            )
            if is_candidate:
                cols.append(fld.name)
                seen.add(fld.name)
        return cols

    async def analyze_forensics(
        self,
        conn_id: str,
        *,
        entity_names: list[str] | None = None,
        max_scan_rows: int = 50,
        session_id: str = "default",
    ) -> list[ProposedForeignKeyEdge]:
        proposals, _note, _sampled, _skipped = await self.run_relationship_forensics(
            conn_id,
            entity_names=entity_names,
            max_scan_rows=max_scan_rows,
            session_id=session_id,
        )
        return proposals

    async def run_relationship_forensics(
        self,
        conn_id: str,
        *,
        entity_names: list[str] | None = None,
        max_scan_rows: int = 50,
        timeout_seconds: float = 15.0,
        max_entities: int = 10,
        session_id: str = "default",
    ) -> tuple[list[ProposedForeignKeyEdge], str | None, int, list[str]]:
        sid = self._assert_conn_access(conn_id, session_id)
        catalog = await self.get_catalog(conn_id, session_id=sid)

        all_names = list(catalog.entities.keys())
        if entity_names:
            requested_valid = [n for n in entity_names if n in catalog.entities]
            candidate_pool = requested_valid or all_names
        else:
            candidate_pool = all_names

        total_candidates = len(candidate_pool)
        scan_targets = candidate_pool[:max_entities]
        capped = total_candidates > len(scan_targets)

        tables: dict[str, pa.Table] = {}
        skipped_entities: list[str] = []
        timed_out = False

        async def _collect_samples() -> SchemaCatalog:
            to_describe = [
                name
                for name in scan_targets
                if name in catalog.entities and not catalog.entities[name].is_described
            ]
            if to_describe:
                with contextlib.suppress(Exception):
                    await self.ensure_entities_described(conn_id, to_describe, session_id=sid)
            fresh_catalog = await self.get_catalog(conn_id, session_id=sid)
            sem = asyncio.Semaphore(5)

            async def _fetch_one(ent_name: str) -> None:
                ent_schema = fresh_catalog.entities.get(ent_name)
                proj_cols = (
                    self._select_forensics_columns(ent_schema) if ent_schema is not None else None
                )
                async with sem:
                    try:
                        tbl = await asyncio.wait_for(
                            self._sample_entity_table(
                                conn_id,
                                ent_name,
                                limit=max_scan_rows,
                                columns=proj_cols or None,
                            ),
                            timeout=4.0,
                        )
                    except Exception:
                        skipped_entities.append(ent_name)
                        return
                    if tbl is not None and tbl.num_rows > 0:
                        tables[ent_name] = tbl

            await asyncio.gather(*(_fetch_one(ent_name) for ent_name in scan_targets))
            return fresh_catalog

        fresh_catalog = catalog
        try:
            fresh_catalog = await asyncio.wait_for(_collect_samples(), timeout=timeout_seconds)
        except TimeoutError:
            timed_out = True
            with contextlib.suppress(Exception):
                fresh_catalog = await self.get_catalog(conn_id, session_id=sid)

        sub_catalog = SchemaCatalog(
            system_name=fresh_catalog.system_name,
            protocol=fresh_catalog.protocol,
            entities={
                n: fresh_catalog.entities[n] for n in scan_targets if n in fresh_catalog.entities
            },
        )
        proposals = (
            self.forensics.analyze(catalog=sub_catalog, tables_by_entity=tables)
            if len(tables) > 0
            else []
        )
        note: str | None = None
        if len(tables) == 0 and total_candidates > 0:
            note = (
                "Could not sample rows from this endpoint to infer hidden links; "
                "existing declared relationships are preserved."
            )
        elif timed_out or capped:
            note = (
                f"Scanned top {len(scan_targets)} of {total_candidates} tables "
                f"in {int(timeout_seconds)}s"
            )
        elif skipped_entities and not proposals:
            note = (
                "Some endpoints could not be sampled automatically; "
                "existing declared relationships are preserved."
            )
        return proposals, note, len(tables), skipped_entities

    async def promote_foreign_key(
        self, conn_id: str, req: PromoteFKRequest, *, session_id: str = "default"
    ) -> PromoteFKResponse:
        sid = self._assert_conn_access(conn_id, session_id)
        if req.run_id:
            self._assert_run_access(req.run_id, sid)
        src_ent = await self.get_entity_detail(conn_id, req.source_entity, session_id=sid)
        tgt_ent = await self.get_entity_detail(conn_id, req.target_entity, session_id=sid)
        if src_ent.get_field(req.source_col) is None:
            raise KeyError(
                f"Source field {req.source_col!r} not found on {conn_id}.{req.source_entity}"
            )
        if tgt_ent.get_field(req.target_col) is None:
            raise KeyError(
                f"Target field {req.target_col!r} not found on {conn_id}.{req.target_entity}"
            )

        edge = ForeignKeyEdge(
            source_entity=req.source_entity,
            source_field=req.source_col,
            target_entity=req.target_entity,
            target_field=req.target_col,
            nullable=req.nullable,
        )
        self._custom_fks.setdefault(conn_id, {}).setdefault(req.source_entity, []).append(edge)
        self._catalog_cache.pop(conn_id, None)
        updated_ent = await self.get_entity_detail(conn_id, req.source_entity, session_id=sid)

        invalidated: list[str] = []
        target_rids = (
            [req.run_id]
            if req.run_id
            else [
                rid
                for rid, cfg in self._run_configs.items()
                if cfg["source_conn_id"] == conn_id or cfg["target_conn_id"] == conn_id
            ]
        )
        for rid in target_rids:
            if await self._rehash_gate1_for_run(rid) is not None:
                invalidated.append(rid)

        return PromoteFKResponse(
            conn_id=conn_id,
            entity=updated_ent,
            edge=edge,
            invalidated_run_ids=invalidated,
        )

    @staticmethod
    def _require_checked_stage(con: Any, idx: int, entity: str) -> None:
        # A raw table can also belong to an interrupted read or an older runner.
        if not con.execute(
            """SELECT 1 FROM _stage_meta WHERE idx=? AND source_entity=?
               AND extracted=1 AND starts_with(rules_hash, ?)""",
            [idx, entity, STAGE_VERSION],
        ).fetchall():
            raise RunConflictError("Resume extraction before rebuilding hygiene.")

    async def _rehash_gate2_for_run(self, run_id: str) -> str | None:
        cfg = self._run_configs.get(run_id)
        if cfg is None:
            return None
        artifact = self.runner.ledger.get_gate_artifact(run_id, GateName.HYGIENE_APPROVAL)
        if artifact is None:
            return None

        source_conn_id: str = cfg["source_conn_id"]
        target_conn_id: str = cfg["target_conn_id"]
        mapping: MappingSpec = cfg["mapping"]
        run_sid = self._run_session.get(run_id, "default")
        source_catalog = await self.get_catalog(source_conn_id, session_id=run_sid)
        target_catalog = await self.get_catalog(target_conn_id, session_id=run_sid)
        source_catalog = bind_catalog(source_catalog, {em.source_entity for em in mapping.entities})
        target_catalog = bind_catalog(target_catalog, {em.target_entity for em in mapping.entities})
        mapping = bind_mapping(mapping, source_catalog, target_catalog)
        identities = compile_identities(mapping, source_catalog, target_catalog)
        stage_db_path = get_run_stage_db_path(run_id, self.settings)
        if not stage_db_path.exists():
            # A source sample cannot establish entity-wide uniqueness.
            return None

        def _compute_rehash_sync() -> tuple[
            dict[str, int],
            dict[str, int],
            dict[str, int],
            dict[str, int],
            list[MergeProposal],
        ]:
            loc_raw: dict[str, int] = {}
            loc_excl: dict[str, int] = {}
            loc_merged: dict[str, int] = {}
            loc_clean = {
                "country_standardized": 0,
                "numeric_cleaned": 0,
                "dates_standardized": 0,
            }
            loc_props: list[MergeProposal] = []
            stage_con = open_duckdb(stage_db_path, read_only=True, settings=self.settings)
            try:
                for idx, em in enumerate(mapping.entities, start=1):
                    src_name = em.source_entity
                    src_schema = source_catalog.entities[src_name]
                    tgt_schema = target_catalog.entities.get(em.target_entity)
                    raw_stage_tbl = f"raw_{idx}"
                    self._require_checked_stage(stage_con, idx, src_name)
                    raw_tbl = stage_con.sql(
                        f'SELECT * FROM "{raw_stage_tbl}" LIMIT 50000'
                    ).to_arrow_table()

                    raw_tbl = pad_missing_source_fields(raw_tbl, src_schema)
                    loc_raw[src_name] = raw_tbl.num_rows
                    protected = set(identities[src_name].names) | em.financial_inputs
                    raw_tbl = raw_tbl.filter(raw_tbl[ISSUE].is_null()).drop([ISSUE])
                    if tgt_schema is not None:
                        raw_tbl, ent_clean = standardize_table_for_mapping(
                            raw_tbl,
                            mapping=em,
                            target_schema=tgt_schema,
                            source_schema=src_schema,
                            preserve=protected,
                        )
                        for k, v in ent_clean.items():
                            loc_clean[k] = loc_clean.get(k, 0) + v
                    excl_cnt = 0
                    if em.business_rules:
                        rules = [BusinessRuleSpec.model_validate(r) for r in em.business_rules]
                        raw_tbl, excl_cnt = self.rule_engine.apply_rules(
                            table=raw_tbl, rules=rules
                        )
                    loc_excl[src_name] = excl_cnt

                    fuzzy_fields, blocking, scope_fields = resolve_dedup_config(
                        em, src_schema, list(raw_tbl.column_names)
                    )
                    hints = {
                        f.name: f.semantic_hint
                        for f in src_schema.fields
                        if f.semantic_hint is not None
                    }
                    cleansed = cleanse_table(
                        raw_tbl,
                        semantic_hints=hints,
                        match_columns=fuzzy_fields or None,
                        preserve=protected,
                    )
                    dedup = self.runner.deduplicator.deduplicate(
                        entity=src_name,
                        table=cleansed,
                        primary_key=src_schema.primary_key,
                        fuzzy_fields=fuzzy_fields,
                        blocking_field=blocking,
                        threshold=em.fuzzy_threshold,
                        excluded_cluster_ids=set(em.excluded_cluster_ids) or None,
                        included_cluster_ids=set(em.included_cluster_ids) or None,
                        exact_scope_fields=scope_fields or None,
                        entity_schema=src_schema,
                    )
                    loc_merged[src_name] = dedup.input_row_count - dedup.output_row_count
                    loc_props.extend(dedup.proposals)
            finally:
                stage_con.close()
            return loc_raw, loc_excl, loc_merged, loc_clean, loc_props

        raw_counts, excluded_counts, merged_counts, total_clean_counts, proposals = (
            await asyncio.to_thread(_compute_rehash_sync)
        )

        entity_warnings = list((artifact.get("payload") or {}).get("entity_warnings") or [])
        hygiene_artifact = build_hygiene_gate_artifact(
            raw_counts=raw_counts,
            excluded_by_rule=excluded_counts,
            merged_duplicates=merged_counts,
            mapping=mapping,
            auto_clean_counts=total_clean_counts,
            proposals=proposals,
            entity_warnings=entity_warnings,
        )
        self.runner._hygiene_cache[run_id] = {
            "raw_counts": dict(raw_counts),
            "excluded_by_rule": dict(excluded_counts),
            "merged_duplicates": dict(merged_counts),
            "auto_clean_counts": dict(total_clean_counts),
            "entity_warnings": list(entity_warnings),
            "proposals": [p.model_copy(deep=True) for p in proposals],
        }
        self.runner._readiness_cache.pop(run_id, None)
        new_hash = compute_artifact_hash(hygiene_artifact)
        self.runner.ledger.save_gate_artifact(
            run_id=run_id,
            gate=GateName.HYGIENE_APPROVAL,
            artifact_hash=new_hash,
            artifact_payload=hygiene_artifact,
        )
        return new_hash

    async def _recompute_hygiene_from_cache(
        self, run_id: str, *, cleaned_set: set[str]
    ) -> str | None:
        """Update merge veto states in O(len(proposals)) without re-reading source data."""
        cfg = self._run_configs.get(run_id)
        if cfg is None:
            return None
        mapping: MappingSpec = cfg["mapping"]
        cached = self.runner._hygiene_cache.get(run_id)
        if cached is None:
            stage_db_path = get_run_stage_db_path(run_id, self.settings)
            if stage_db_path.exists():

                def _load_stage_cache() -> dict[str, Any] | None:
                    scon = open_duckdb(stage_db_path, read_only=True, settings=self.settings)
                    try:
                        tbls = {
                            str(r[0])
                            for r in scon.execute(
                                "SELECT table_name FROM information_schema.tables "
                                "WHERE table_schema = 'main'"
                            ).fetchall()
                        }
                        if "_stage_meta" not in tbls:
                            return None
                        rows = scon.execute("SELECT * FROM _stage_meta").fetchall()
                        cols = [d[0] for d in scon.description]
                        l_raw: dict[str, int] = {}
                        l_excl: dict[str, int] = {}
                        l_merged: dict[str, int] = {}
                        l_clean = {
                            "country_standardized": 0,
                            "numeric_cleaned": 0,
                            "dates_standardized": 0,
                        }
                        l_warn: list[dict[str, str]] = []
                        l_props: list[MergeProposal] = []
                        for r in rows:
                            rec = dict(zip(cols, r, strict=True))
                            sname = str(rec["source_entity"])
                            warn = rec.get("entity_warning")
                            if warn:
                                l_warn.append({"entity": sname, "reason": str(warn)})
                            l_raw[sname] = int(rec.get("raw_rows") or 0)
                            l_excl[sname] = int(rec.get("excluded_rows") or 0)
                            l_merged[sname] = int(rec.get("merged_rows") or 0)
                            l_clean["country_standardized"] += int(rec.get("country_cnt") or 0)
                            l_clean["numeric_cleaned"] += int(rec.get("numeric_cnt") or 0)
                            l_clean["dates_standardized"] += int(rec.get("dates_cnt") or 0)
                            for rp in json.loads(str(rec.get("proposals_json") or "[]")):
                                l_props.append(MergeProposal.model_validate(rp))
                        return {
                            "raw_counts": l_raw,
                            "excluded_by_rule": l_excl,
                            "merged_duplicates": l_merged,
                            "auto_clean_counts": l_clean,
                            "entity_warnings": l_warn,
                            "proposals": l_props,
                        }
                    finally:
                        scon.close()

                cached = await asyncio.to_thread(_load_stage_cache)
                if cached is not None:
                    self.runner._hygiene_cache[run_id] = cached

        if cached is None:
            prev_art = self.runner.ledger.get_gate_artifact(run_id, GateName.HYGIENE_APPROVAL)
            if prev_art is None:
                return None
            prev_payload = prev_art.get("payload") or {}
            cached = {
                "raw_counts": dict(prev_payload.get("raw_counts") or {}),
                "excluded_by_rule": dict(prev_payload.get("excluded_by_rule") or {}),
                "merged_duplicates": dict(prev_payload.get("merged_duplicates") or {}),
                "auto_clean_counts": dict(
                    prev_payload.get("auto_clean_counts")
                    or {"country_standardized": 0, "numeric_cleaned": 0, "dates_standardized": 0}
                ),
                "entity_warnings": list(prev_payload.get("entity_warnings") or []),
                "proposals": [
                    MergeProposal.model_validate(p)
                    for p in (prev_payload.get("proposals") or [])
                ],
            }
            self.runner._hygiene_cache[run_id] = cached

        updated_proposals: list[MergeProposal] = []
        merged_counts: dict[str, int] = {em.source_entity: 0 for em in mapping.entities}
        for prop in cached["proposals"]:
            is_excl = prop.cluster_id in cleaned_set
            p_copy = prop.model_copy(update={"excluded": is_excl})
            updated_proposals.append(p_copy)
            if not is_excl:
                c_size = p_copy.total_records_in_cluster or len(p_copy.merged_source_ids)
                merged_counts[p_copy.entity] = merged_counts.get(p_copy.entity, 0) + max(
                    0, c_size - 1
                )

        cached["proposals"] = updated_proposals
        cached["merged_duplicates"] = dict(merged_counts)

        hygiene_artifact = build_hygiene_gate_artifact(
            raw_counts=cached["raw_counts"],
            excluded_by_rule=cached["excluded_by_rule"],
            merged_duplicates=merged_counts,
            mapping=mapping,
            auto_clean_counts=cached["auto_clean_counts"],
            proposals=updated_proposals,
            entity_warnings=cached["entity_warnings"],
        )
        new_hash = compute_artifact_hash(hygiene_artifact)
        self.runner.ledger.save_gate_artifact(
            run_id=run_id,
            gate=GateName.HYGIENE_APPROVAL,
            artifact_hash=new_hash,
            artifact_payload=hygiene_artifact,
        )
        self.runner._dirty_veto_runs.add(run_id)
        return new_hash

    async def update_merge_vetoes(
        self, run_id: str, excluded_cluster_ids: list[str], *, session_id: str = "default"
    ) -> MergeVetoResponse:
        """Persist human merge vetoes/opt-ins on EntityMapping and refresh Gate 2 safety/hash."""
        self._assert_run_access(run_id, session_id)
        cfg = self._run_configs.get(run_id)
        if cfg is None:
            raise KeyError(f"Unknown run_id={run_id!r}")
        mapping: MappingSpec = cfg["mapping"]
        cached = self.runner._hygiene_cache.get(run_id)
        known_by_entity: dict[str, set[str]] = {}
        if cached is not None:
            for p_obj in cached["proposals"]:
                if p_obj.cluster_id and p_obj.entity:
                    known_by_entity.setdefault(p_obj.entity, set()).add(p_obj.cluster_id)
        else:
            prev_art = self.runner.ledger.get_gate_artifact(run_id, GateName.HYGIENE_APPROVAL)
            prev_props = list((prev_art or {}).get("payload", {}).get("proposals", []))
            for p in prev_props:
                cid_val = str(p.get("cluster_id") or "")
                ent_val = str(p.get("entity") or "")
                if cid_val and ent_val:
                    known_by_entity.setdefault(ent_val, set()).add(cid_val)

        cleaned_ids = sorted({str(cid) for cid in excluded_cluster_ids if str(cid).strip()})
        cleaned_set = set(cleaned_ids)
        for em in mapping.entities:
            entity_excl = [
                cid
                for cid in cleaned_ids
                if cid.startswith(f"{em.source_entity}:") or ":" not in cid
            ]
            em.excluded_cluster_ids = entity_excl
            entity_known = known_by_entity.get(em.source_entity, set())
            em.included_cluster_ids = sorted(cid for cid in entity_known if cid not in cleaned_set)

        gate2_hash = await self._recompute_hygiene_from_cache(run_id, cleaned_set=cleaned_set)
        art = self.runner.ledger.get_gate_artifact(run_id, GateName.HYGIENE_APPROVAL)
        payload = art["payload"] if art else {}
        return MergeVetoResponse(
            run_id=run_id,
            excluded_cluster_ids=list(payload.get("excluded_cluster_ids", cleaned_ids)),
            gate2_artifact_hash=gate2_hash,
            merged_duplicates=dict(payload.get("merged_duplicates", {})),
            auto_clean_summary=str(payload.get("auto_clean_summary", "")),
            proposals=list(payload.get("proposals", [])),
        )

    async def compile_preview_rule(
        self, req: RuleCompilePreviewRequest, *, session_id: str = "default"
    ) -> RuleCompilePreviewResponse:
        sid = self._assert_conn_access(req.source_conn_id, session_id)
        self._require_ai_configured()
        schema = await self.get_entity_detail(req.source_conn_id, req.entity, session_id=sid)
        rule = await self.rule_compiler.compile(schema=schema, rule_text=req.rule_text)

        if req.sample_rows:
            tbl = pa.Table.from_pylist(req.sample_rows)
        else:
            fetched = await self._sample_entity_table(req.source_conn_id, req.entity, limit=5000)
            tbl = fetched if fetched is not None else pa.table({})

        if tbl.num_rows == 0:
            return RuleCompilePreviewResponse(
                rule=rule, rows_before=0, rows_excluded=0, rows_modified=0, sample_diffs=[]
            )

        tbl = pad_missing_source_fields(tbl, schema)
        identity_map = EntityMapping(
            source_entity=schema.name,
            target_entity=schema.name,
            field_mappings=[
                FieldMapping(source_field=f.name, target_field=f.name)
                for f in schema.fields
                if f.name != "__row_id"
            ],
        )
        tbl, _ = standardize_table_for_mapping(
            tbl,
            mapping=identity_map,
            target_schema=schema,
            source_schema=schema,
        )
        impact = self.rule_engine.preview_impact(
            table=tbl,
            schema=schema,
            rule=rule,
            limit=10,
            redact_pii=req.redact_pii,
        )
        return RuleCompilePreviewResponse(
            rule=impact.rule,
            rows_before=impact.rows_before,
            rows_excluded=impact.rows_excluded,
            rows_modified=impact.rows_modified,
            sample_diffs=impact.sample_diffs,
            llm_tokens_at_runtime=impact.llm_tokens_at_runtime,
        )

    async def apply_business_rule(
        self, req: ApplyRuleRequest, *, session_id: str = "default"
    ) -> ApplyRuleResponse:
        sid = self._assert_run_access(req.run_id, session_id)
        cfg = self._run_configs.get(req.run_id)
        if cfg is None:
            raise KeyError(f"Unknown run_id={req.run_id!r}")
        self._require_ai_configured()
        source_conn_id = req.source_conn_id or cfg["source_conn_id"]
        self._assert_conn_access(source_conn_id, sid)
        schema = await self.get_entity_detail(source_conn_id, req.entity, session_id=sid)
        if req.rule is not None:
            rule = req.rule
            validate_business_rule_sql(rule, schema)
        else:
            rule = await self.rule_compiler.compile(schema=schema, rule_text=req.rule_text)

        mapping: MappingSpec = cfg["mapping"]
        em = mapping.by_source(req.entity)
        if em is None:
            raise KeyError(f"Entity {req.entity!r} not in mapping for run_id={req.run_id!r}")
        em.business_rules = [r for r in em.business_rules if r.get("rule_id") != rule.rule_id] + [
            rule.model_dump(mode="json")
        ]

        gate2_hash = await self._rehash_gate2_for_run(req.run_id)
        active = [BusinessRuleSpec.model_validate(r) for r in em.business_rules]
        return ApplyRuleResponse(
            run_id=req.run_id,
            entity=req.entity,
            rule=rule,
            gate2_artifact_hash=gate2_hash,
            active_rules=active,
        )

    def list_run_rules(self, run_id: str, *, session_id: str = "default") -> list[BusinessRuleSpec]:
        self._assert_run_access(run_id, session_id)
        cfg = self._run_configs.get(run_id)
        if cfg is None:
            raise KeyError(f"Unknown run_id={run_id!r}")
        mapping: MappingSpec = cfg["mapping"]
        rules: list[BusinessRuleSpec] = []
        for em in mapping.entities:
            for raw in em.business_rules:
                rules.append(BusinessRuleSpec.model_validate(raw))
        return rules

    async def remove_business_rule(
        self, run_id: str, rule_id: str, *, session_id: str = "default"
    ) -> RemoveRuleResponse:
        sid = self._assert_run_access(run_id, session_id)
        cfg = self._run_configs.get(run_id)
        if cfg is None:
            raise KeyError(f"Unknown run_id={run_id!r}")
        mapping: MappingSpec = cfg["mapping"]
        removed = False
        for em in mapping.entities:
            before_len = len(em.business_rules)
            em.business_rules = [r for r in em.business_rules if r.get("rule_id") != rule_id]
            if len(em.business_rules) != before_len:
                removed = True
        if not removed:
            raise KeyError(f"Unknown rule_id={rule_id!r} on run_id={run_id!r}")
        gate2_hash = await self._rehash_gate2_for_run(run_id)
        return RemoveRuleResponse(
            run_id=run_id,
            removed_rule_id=rule_id,
            gate2_artifact_hash=gate2_hash,
            remaining_rules=self.list_run_rules(run_id, session_id=sid),
        )

    def export_connection_data(
        self,
        conn_id: str,
        *,
        fmt: Literal["xlsx", "csv"] = "xlsx",
        entity: str | None = None,
        session_id: str = "default",
    ) -> tuple[bytes, str, str]:
        """Serialize staged target data from a file_export connection."""
        self._assert_conn_access(conn_id, session_id)
        exp_conn = self._export_connectors.get(conn_id)
        if exp_conn is None:
            raise ValueError(f"Connection {conn_id!r} is not a file_export connection")
        return exp_conn.export_bytes(fmt=fmt, entity=entity)

    async def export_connection_data_async(
        self,
        conn_id: str,
        *,
        fmt: Literal["xlsx", "csv"] = "xlsx",
        entity: str | None = None,
        session_id: str = "default",
    ) -> tuple[bytes, str, str]:
        """Serialize staged target data off the event loop."""
        self._assert_conn_access(conn_id, session_id)
        exp_conn = self._export_connectors.get(conn_id)
        if exp_conn is None:
            raise ValueError(f"Connection {conn_id!r} is not a file_export connection")
        return await exp_conn.export_bytes_async(fmt=fmt, entity=entity)

    async def get_safety_preview(
        self, run_id: str, *, session_id: str = "default"
    ) -> SafetyPreviewResponse:
        """Compute live SequenceGuard + target side effects + BlastRadiusReport on demand."""
        sid = self._assert_run_access(run_id, session_id)
        cfg = self._run_configs.get(run_id)
        if cfg is None:
            raise KeyError(f"Unknown run_id={run_id!r}")
        source_conn_id: str = cfg["source_conn_id"]
        target_conn_id: str = cfg["target_conn_id"]
        mapping: MappingSpec = cfg["mapping"]

        target_catalog = await self.get_catalog(target_conn_id, session_id=sid)
        target = self.build_connector(target_conn_id)
        target_entities = list(dict.fromkeys(em.target_entity for em in mapping.entities))
        side_effects = await call_inspect_side_effects(target, entities=target_entities)

        readiness_raw = self.runner._readiness_cache.get(run_id)
        if readiness_raw is None or run_id in self.runner._readiness_dirty_runs:
            stage_db_path = get_run_stage_db_path(run_id, self.settings)
            force_reprofile = run_id in self.runner._readiness_dirty_runs
            if stage_db_path.exists():
                source_catalog = await self.get_catalog(source_conn_id, session_id=sid)
                mapping = bind_mapping(mapping, source_catalog, target_catalog)

                def _load_or_compute_readiness() -> list[dict[str, Any]]:
                    scon = open_duckdb(stage_db_path, read_only=True, settings=self.settings)
                    try:
                        tbls = {
                            str(r[0])
                            for r in scon.execute(
                                "SELECT table_name FROM information_schema.tables "
                                "WHERE table_schema = 'main'"
                            ).fetchall()
                        }
                        if not force_reprofile and "_stage_readiness" in tbls:
                            r_row = scon.execute(
                                "SELECT issues_json FROM _stage_readiness WHERE run_id = ?",
                                [run_id],
                            ).fetchone()
                            if r_row and r_row[0]:
                                return list(json.loads(str(r_row[0])))
                        found: list[dict[str, Any]] = []
                        in_scope_targets = {em_item.target_entity for em_item in mapping.entities}
                        for idx, r_em in enumerate(mapping.entities, start=1):
                            c_tbl = f"clean_{idx}"
                            tgt_sch = target_catalog.entities.get(r_em.target_entity)
                            if tgt_sch is None or c_tbl not in tbls:
                                continue
                            found.extend(
                                profile_clean_table_readiness(
                                    scon,
                                    clean_table=c_tbl,
                                    entity_mapping=r_em,
                                    target_schema=tgt_sch,
                                    target_entities_in_scope=in_scope_targets,
                                )
                            )
                        return found
                    finally:
                        scon.close()

                readiness_raw = await asyncio.to_thread(_load_or_compute_readiness)
                self.runner._readiness_cache[run_id] = list(readiness_raw)
                self.runner._readiness_dirty_runs.discard(run_id)

        estimated_row_counts: dict[str, int] = {}
        hygiene_art = self.runner.ledger.get_gate_artifact(run_id, GateName.HYGIENE_APPROVAL)
        sampling_warnings: list[str] = []
        if hygiene_art is not None:
            payload = hygiene_art["payload"]
            raw_counts = payload.get("raw_counts", {})
            excl_counts = payload.get("excluded_by_rule", {})
            merged_counts = payload.get("merged_duplicates", {})
            for em in mapping.entities:
                src = em.source_entity
                raw_n = int(raw_counts.get(src, 0))
                excl_n = int(excl_counts.get(src, 0))
                merged_n = int(merged_counts.get(src, 0))
                estimated_row_counts[src] = max(0, raw_n - excl_n - merged_n)
            for w_item in payload.get("entity_warnings", []) or []:
                if isinstance(w_item, dict) and w_item.get("reason"):
                    sampling_warnings.append(f"{w_item.get('entity', 'Table')}: {w_item['reason']}")
        else:
            src_counts = self._entity_row_counts(
                source_conn_id, [em.source_entity for em in mapping.entities]
            )
            sample_sem = asyncio.Semaphore(6)

            async def _safe_count_entity(src_ent_name: str) -> tuple[str, int, str | None]:
                cnt = src_counts.get(src_ent_name)
                if cnt is not None:
                    return src_ent_name, cnt, None
                async with sample_sem:
                    try:
                        tbl = await self._sample_entity_table(
                            source_conn_id, src_ent_name, limit=5000
                        )
                        return src_ent_name, (tbl.num_rows if tbl is not None else 0), None
                    except CredentialExpiredError:
                        raise
                    except Exception as exc:
                        return (
                            src_ent_name,
                            0,
                            (
                                f"{src_ent_name}: skipped during safety preview "
                                f"({redact_text(str(exc))})"
                            ),
                        )

            count_outcomes = await asyncio.gather(
                *(_safe_count_entity(em.source_entity) for em in mapping.entities)
            )
            for ent_name, cnt, warn in count_outcomes:
                estimated_row_counts[ent_name] = cnt
                if warn:
                    sampling_warnings.append(warn)

        report = self.runner.blast_analyzer.analyze(
            target_catalog=target_catalog,
            mapping=mapping,
            estimated_row_counts=estimated_row_counts,
            extra_side_effects=side_effects,
        )
        for sw in sampling_warnings:
            if sw not in report.warnings:
                report.warnings.append(sw)

        total_writes = sum(report.estimated_inserts.values())
        summary_items: list[str] = [
            f"Estimated {total_writes} record(s) will be written across "
            f"{len(report.affected_entities)} destination table(s)."
        ]
        if report.side_effects:
            summary_items.append(
                f"{len(report.side_effects)} destination rule(s) or automation(s) "
                "may run during transfer."
            )
        if any(f.irreversible_on_rollback for f in report.sequence_findings):
            summary_items.append(
                "Destination uses auto-numbered IDs; undoing this transfer deletes "
                "new records without resetting numbering counters."
            )
        if not report.side_effects and not report.sequence_findings:
            summary_items.append("No destination automations or numbering conflicts detected.")

        return SafetyPreviewResponse(
            run_id=run_id,
            plain_english_summary=summary_items,
            gate2_artifact_hash=hygiene_art["artifact_hash"] if hygiene_art else None,
            data_readiness_issues=[
                DataReadinessIssue(**item) for item in (readiness_raw or [])
            ],
            **report.model_dump(),
        )

    async def quick_fix_readiness(
        self,
        run_id: str,
        req: ReadinessQuickFixRequest,
        *,
        session_id: str = "default",
    ) -> SafetyPreviewResponse:
        """Apply deterministic readiness fixes, refresh staged clean_{idx} & Gate 2/readiness."""
        sid = self._assert_run_access(run_id, session_id)
        cfg = self._run_configs.get(run_id)
        if cfg is None:
            raise KeyError(f"Unknown run_id={run_id!r}")
        mapping: MappingSpec = cfg["mapping"]
        source_catalog = await self.get_catalog(cfg["source_conn_id"], session_id=sid)
        target_catalog = await self.get_catalog(cfg["target_conn_id"], session_id=sid)

        source_catalog = bind_catalog(source_catalog, {em.source_entity for em in mapping.entities})
        target_catalog = bind_catalog(target_catalog, {em.target_entity for em in mapping.entities})
        prior_g1_decision = self.runner.ledger.has_valid_approval(
            run_id=run_id,
            gate=GateName.SCHEMA_APPROVAL,
            expected_hash=(
                (self.runner.ledger.get_gate_artifact(run_id, GateName.SCHEMA_APPROVAL) or {}).get(
                    "artifact_hash", ""
                )
            ),
        )

        applied_numeric_clears: set[tuple[str, str]] = set()
        rules_changed_sources: set[str] = set()

        for fix in req.fixes:
            if fix.source_entity:
                em = mapping.by_source(fix.source_entity)
                if not em or em.target_entity != fix.entity:
                    raise ValueError("The readiness fix no longer matches the source mapping.")
            elif len(mapping.for_target(fix.entity)) > 1:
                raise ValueError("Specify the source entity for this shared destination fix.")
            else:
                em = mapping.by_target(fix.entity) or mapping.by_source(fix.entity)
            if em is None:
                continue
            tgt_schema = target_catalog.entities.get(em.target_entity)
            tgt_f = tgt_schema.get_field(fix.field) if tgt_schema is not None else None
            fm = next((m for m in em.field_mappings if m.target_field == fix.field), None)
            if fm is None:
                continue

            if fix.field in em.financial_fields:
                raise ValueError("Review financial field changes in the approved mapping")

            if fix.action == "unmap_field":
                em.field_mappings = [m for m in em.field_mappings if m.target_field != fix.field]
                continue

            if fix.action == "fill_default":
                default_val = (
                    fix.default_value
                    if fix.default_value is not None and fix.default_value != ""
                    else "Unknown"
                )
                fm.default_if_empty = default_val
                continue

            if fix.action == "truncate":
                max_len = tgt_f.max_length if tgt_f and tgt_f.max_length else 255
                inner_expr = build_field_expr_sql(fm.model_copy(update={"default_if_empty": None}))
                trunc_sql = f"LEFT(CAST(({inner_expr}) AS VARCHAR), {int(max_len)})"
                validate_safe_scalar_sql(trunc_sql)
                fm.transform_sql = trunc_sql
                continue

            if fix.action == "clear_invalid":
                base_expr = build_field_expr_sql(fm.model_copy(update={"default_if_empty": None}))
                if fix.issue_type in {"INVALID_NUMERIC", "NUMERIC_OVERFLOW"} or (
                    tgt_f is not None and tgt_f.field_type in {FieldType.INT64, FieldType.FLOAT64}
                ):
                    num_key = (em.source_entity, fix.field)
                    if num_key in applied_numeric_clears:
                        continue
                    applied_numeric_clears.add(num_key)
                    max_mag = (
                        max_allowed_numeric_magnitude(tgt_f) if tgt_f is not None else 1e16
                    )
                    dbl_expr = f"TRY_CAST(CAST(({base_expr}) AS VARCHAR) AS DOUBLE)"
                    clear_sql = (
                        f"CASE WHEN {dbl_expr} IS NOT NULL "
                        f"AND ISFINITE({dbl_expr}) "
                        f"AND ABS({dbl_expr}) < {max_mag} "
                        f"THEN {dbl_expr} ELSE NULL END"
                    )
                elif fix.issue_type == "INVALID_EMAIL":
                    str_e = f"TRIM(CAST(({base_expr}) AS VARCHAR))"
                    email_rx = "'^[^@\\\\s]+@[^@\\\\s]+\\\\.[^@\\\\s]+$'"
                    clear_sql = (
                        f"CASE WHEN REGEXP_MATCHES({str_e}, {email_rx}) "
                        f"AND NOT CONTAINS({str_e}, '..') THEN {str_e} ELSE NULL END"
                    )
                elif fix.issue_type == "INVALID_DATE" or (
                    tgt_f is not None
                    and tgt_f.field_type in {FieldType.DATE, FieldType.TIMESTAMP_UTC}
                ):
                    str_e = f"TRIM(CAST(({base_expr}) AS VARCHAR))"
                    bad_pred = invalid_date_sql_predicate(base_expr, str_e)
                    clear_sql = f"CASE WHEN NOT ({bad_pred}) THEN {base_expr} ELSE NULL END"
                elif fix.issue_type == "INVALID_PICKLIST" and tgt_f and tgt_f.picklist_values:
                    allowed_sql = ", ".join(
                        "'" + pv.strip().lower().replace("'", "''") + "'"
                        for pv in tgt_f.picklist_values
                        if pv.strip()
                    )
                    str_e = f"TRIM(CAST(({base_expr}) AS VARCHAR))"
                    clear_sql = (
                        f"CASE WHEN LOWER({str_e}) IN ({allowed_sql}) "
                        f"THEN {str_e} ELSE NULL END"
                    )
                else:
                    str_e = f"TRIM(CAST(({base_expr}) AS VARCHAR))"
                    clear_sql = (
                        f"CASE WHEN REGEXP_MATCHES({str_e}, "
                        "'^(?:[A-Za-z0-9]{{15}}(?:[A-Za-z0-9]{{3}})?|"
                        "[0-9a-fA-F]{{8}}-[0-9a-fA-F]{{4}}-[0-9a-fA-F]{{4}}-"
                        "[0-9a-fA-F]{{4}}-[0-9a-fA-F]{{12}}|\\d+)$') "
                        f"THEN {str_e} ELSE NULL END"
                    ).format()
                validate_safe_scalar_sql(clear_sql)
                fm.transform_sql = clear_sql
                continue

            if fix.action == "skip_rows":
                base_expr = build_field_expr_sql(fm)
                str_e = f"TRIM(CAST(({base_expr}) AS VARCHAR))"
                if fix.issue_type == "REQUIRED_BLANK":
                    cond = f"({base_expr}) IS NULL OR {str_e} = ''"
                elif fix.issue_type in {"INVALID_NUMERIC", "NUMERIC_OVERFLOW"}:
                    max_mag = (
                        max_allowed_numeric_magnitude(tgt_f) if tgt_f is not None else 1e16
                    )
                    cond = (
                        f"({base_expr}) IS NOT NULL AND {str_e} != '' AND "
                        "(TRY_CAST(CAST(({0}) AS VARCHAR) AS DOUBLE) IS NULL OR "
                        "ABS(TRY_CAST(CAST(({0}) AS VARCHAR) AS DOUBLE)) >= {1})"
                    ).format(base_expr, max_mag)
                elif fix.issue_type == "INVALID_DATE":
                    bad_pred = invalid_date_sql_predicate(base_expr, str_e)
                    cond = f"({base_expr}) IS NOT NULL AND {str_e} != '' AND {bad_pred}"
                else:
                    cond = f"({base_expr}) IS NOT NULL AND {str_e} != ''"
                rule_id = f"readiness_skip_{em.target_entity}_{fix.field}_{fix.issue_type}"
                rule_spec = BusinessRuleSpec(
                    rule_id=rule_id,
                    description=(
                        f"Exclude rows with {fix.issue_type} on {em.target_entity}.{fix.field}"
                    ),
                    exclude_where_sql=cond,
                )
                em.business_rules = [
                    r for r in em.business_rules if r.get("rule_id") != rule_id
                ] + [rule_spec.model_dump(mode="json")]
                rules_changed_sources.add(em.source_entity)

        stage_db_path = get_run_stage_db_path(run_id, self.settings)
        if stage_db_path.exists():

            def _refresh_stage_and_readiness() -> tuple[list[dict[str, Any]], int]:
                scon = open_duckdb(stage_db_path, settings=self.settings)
                try:
                    tbls = {
                        str(r[0])
                        for r in scon.execute(
                            "SELECT table_name FROM information_schema.tables "
                            "WHERE table_schema = 'main'"
                        ).fetchall()
                    }
                    # Rebuild clean_{idx} from raw_{idx} if skip_rows added rules
                    bound = bind_mapping(mapping, source_catalog, target_catalog)
                    identities = compile_identities(bound, source_catalog, target_catalog)
                    for idx, r_em in enumerate(bound.entities, start=1):
                        if r_em.source_entity not in rules_changed_sources:
                            continue
                        raw_tbl_name = f"raw_{idx}"
                        clean_tbl_name = f"clean_{idx}"
                        if raw_tbl_name not in tbls:
                            continue
                        self._require_checked_stage(scon, idx, r_em.source_entity)
                        src_sch = source_catalog.entities[r_em.source_entity]
                        protected = set(identities[r_em.source_entity].names)
                        protected.update(r_em.financial_inputs)
                        tgt_sch = target_catalog.entities.get(r_em.target_entity)
                        raw_tbl = pad_missing_source_fields(
                            scon.sql(
                                f'SELECT * EXCLUDE ({ISSUE}) FROM "{raw_tbl_name}" '
                                f'WHERE {ISSUE} IS NULL'
                            ).to_arrow_table(),
                            src_sch,
                        )
                        excl_cnt = 0
                        if tgt_sch is not None:
                            raw_tbl, _ = standardize_table_for_mapping(
                                raw_tbl,
                                mapping=r_em,
                                target_schema=tgt_sch,
                                source_schema=src_sch,
                                preserve=protected,
                            )
                        if r_em.business_rules:
                            r_specs = [
                                BusinessRuleSpec.model_validate(r) for r in r_em.business_rules
                            ]
                            raw_tbl, excl_cnt = self.rule_engine.apply_rules(
                                table=raw_tbl, rules=r_specs
                            )
                        fuzzy_fields, blocking, scope_fields = resolve_dedup_config(
                            r_em, src_sch, list(raw_tbl.column_names)
                        )
                        hints = {
                            f.name: f.semantic_hint
                            for f in src_sch.fields
                            if f.semantic_hint is not None
                        }
                        cleansed = cleanse_table(
                            raw_tbl,
                            semantic_hints=hints,
                            match_columns=fuzzy_fields or None,
                            preserve=protected,
                        )
                        scon.register("_m76_qf_norm", cleansed)
                        try:
                            norm_tbl = f"_qf_norm_{idx}"
                            scon.execute(
                                f'CREATE OR REPLACE TABLE "{norm_tbl}" '
                                "AS SELECT * FROM _m76_qf_norm"
                            )
                        finally:
                            scon.unregister("_m76_qf_norm")
                        dedup_out = self.runner.deduplicator.deduplicate_duckdb(
                            con=scon,
                            entity=r_em.source_entity,
                            source_table=f"_qf_norm_{idx}",
                            dest_table=clean_tbl_name,
                            primary_key=src_sch.primary_key,
                            fuzzy_fields=fuzzy_fields,
                            blocking_field=blocking,
                            threshold=r_em.fuzzy_threshold,
                            excluded_cluster_ids=set(r_em.excluded_cluster_ids) or None,
                            included_cluster_ids=set(r_em.included_cluster_ids) or None,
                            exact_scope_fields=scope_fields or None,
                            entity_schema=src_sch,
                        )
                        scon.execute(f'DROP TABLE IF EXISTS "_qf_norm_{idx}"')
                        self.runner.state.record_hygiene_lineage(
                            run_id=run_id,
                            entity=r_em.source_entity,
                            golden_to_merged=dedup_out.golden_to_merged,
                        )
                        if "_stage_meta" in tbls:
                            merged_cnt = dedup_out.input_row_count - dedup_out.output_row_count
                            props_ser = json.dumps(
                                [p.model_dump(mode="json") for p in dedup_out.proposals],
                                default=str,
                            )
                            scon.execute(
                                """
                                UPDATE _stage_meta SET
                                    excluded_rows = ?,
                                    merged_rows = ?,
                                    clean_rows = ?,
                                    proposals_json = ?
                                WHERE source_entity = ?
                                """,
                                [
                                    excl_cnt,
                                    merged_cnt,
                                    dedup_out.output_row_count,
                                    props_ser,
                                    r_em.source_entity,
                                ],
                            )
                        tbls.add(clean_tbl_name)

                    in_scope_targets = {em_item.target_entity for em_item in mapping.entities}
                    found: list[dict[str, Any]] = []
                    for idx, r_em in enumerate(bound.entities, start=1):
                        c_tbl = f"clean_{idx}"
                        tgt_sch = target_catalog.entities.get(r_em.target_entity)
                        if tgt_sch is None or c_tbl not in tbls:
                            continue
                        found.extend(
                            profile_clean_table_readiness(
                                scon,
                                clean_table=c_tbl,
                                entity_mapping=r_em,
                                target_schema=tgt_sch,
                                target_entities_in_scope=in_scope_targets,
                            )
                        )
                    scon.execute(
                        """
                        CREATE TABLE IF NOT EXISTS _stage_readiness (
                            run_id VARCHAR PRIMARY KEY,
                            issues_json VARCHAR
                        )
                        """
                    )
                    scon.execute(
                        "INSERT OR REPLACE INTO _stage_readiness (run_id, issues_json) "
                        "VALUES (?, ?)",
                        [run_id, json.dumps(found)],
                    )
                    return found, len(found)
                finally:
                    scon.close()

            updated_issues, _ = await asyncio.to_thread(_refresh_stage_and_readiness)
            self.runner._readiness_cache[run_id] = list(updated_issues)
            self.runner._readiness_dirty_runs.discard(run_id)
        else:
            self.runner._readiness_cache.pop(run_id, None)
            self.runner._readiness_dirty_runs.add(run_id)

        # Keep Gate 1 synchronized (preserving existing prior approval so Stage 3 won't re-pause)
        new_g1_hash = await self._rehash_gate1_for_run(run_id)
        if prior_g1_decision is not None and new_g1_hash is not None:
            self.runner.ledger.record_decision(
                run_id=run_id,
                gate=GateName.SCHEMA_APPROVAL,
                decision=GateDecisionType.APPROVED,
                approver=prior_g1_decision.approver,
                artifact_hash=new_g1_hash,
                notes="Auto-refreshed after Step 3 readiness quick-fix",
            )

        if rules_changed_sources:
            await self._rehash_gate2_for_run(run_id)
        elif run_id in self.runner._hygiene_cache:
            cached = self.runner._hygiene_cache[run_id]
            new_art = build_hygiene_gate_artifact(
                raw_counts=cached["raw_counts"],
                excluded_by_rule=cached["excluded_by_rule"],
                merged_duplicates=cached["merged_duplicates"],
                mapping=mapping,
                auto_clean_counts=cached["auto_clean_counts"],
                proposals=cached["proposals"],
                entity_warnings=cached["entity_warnings"],
            )
            new_g2_hash = compute_artifact_hash(new_art)
            self.runner.ledger.save_gate_artifact(
                run_id=run_id,
                gate=GateName.HYGIENE_APPROVAL,
                artifact_hash=new_g2_hash,
                artifact_payload=new_art,
            )

        return await self.get_safety_preview(run_id, session_id=sid)

    @staticmethod
    def _fail_probe(
        status_code: int,
        *,
        title: str,
        reason: str,
        fix: str,
        technical: str,
        code: str,
        steps: list[ProbeStep],
    ) -> NoReturn:
        raise ConnectionProbeError(
            status_code,
            ProbeErrorDetail(
                error_title=title,
                plain_english_reason=redact_text(reason),
                suggested_fix=fix,
                technical_detail=redact_text(technical),
                code=code,
                steps=steps,
            ),
        )

    @staticmethod
    def _is_html_login_response(resp: httpx.Response) -> bool:
        ctype = resp.headers.get("content-type", "").lower()
        body_head = resp.text[:2048].lower() if resp.content else ""
        if "text/html" in ctype:
            return True
        return "<html" in body_head or "<!doctype html" in body_head

    async def probe_connection(
        self, req: ProbeConnectionRequest, *, session_id: str = "default"
    ) -> ProbeConnectionResponse:
        """Execute 3-step live handshake (Reachability -> Protocol -> Auth & Discovery)."""
        conn_id = req.conn_id or f"conn_{uuid.uuid4().hex[:8]}"
        sid = self._assert_conn_write_owner(conn_id, session_id)
        if req.replace_conn_id and req.replace_conn_id != conn_id:
            self._release_connection_slot(req.replace_conn_id, session_id=sid)
        self._enforce_connection_quota(sid, conn_id)
        self._invalidate_conn_caches(conn_id)

        if req.protocol == "file_export":
            if req.target_mirror_conn_id and req.target_mirror_conn_id in self._connections:
                summary = await self.configure_file_export_from_source(
                    conn_id,
                    req.target_mirror_conn_id,
                    export_format=req.export_format,
                    session_id=sid,
                )
            else:
                summary = self.register_connection(
                    RegisterConnectionRequest(
                        conn_id=conn_id,
                        protocol="file_export",
                        endpoint_url=req.endpoint_url or f"export://{conn_id}.{req.export_format}",
                        role=req.role,
                        export_format=req.export_format,
                        target_mirror_conn_id=req.target_mirror_conn_id,
                    ),
                    session_id=sid,
                )
            catalog = await self.get_catalog(conn_id, session_id=sid)
            row_counts = self._entity_row_counts(conn_id, list(catalog.entities.keys()))
            entities = [
                self._to_entity_list_item(ent, row_count=row_counts.get(ent.name))
                for _, ent in sorted(catalog.entities.items())
            ]
            steps = [
                ProbeStep(
                    step=1,
                    name="Network Reachability",
                    status="passed",
                    detail="Local file export workspace initialized.",
                ),
                ProbeStep(
                    step=2,
                    name="Protocol Detection",
                    status="passed",
                    detail=f"Export format set to {req.export_format.upper()}.",
                ),
                ProbeStep(
                    step=3,
                    name="Auth & Discovery",
                    status="passed",
                    detail=f"Prepared {len(entities)} destination table(s).",
                ),
            ]
            return ProbeConnectionResponse(
                status="connected",
                conn_id=conn_id,
                detected_protocol="file_export",
                endpoint_url=summary.endpoint_url,
                steps=steps,
                entity_count=len(entities),
                total_rows=0,
                entities=entities,
                summary=summary,
            )

        if req.protocol == "file_upload":
            if (
                conn_id not in self._file_connectors
                or self._conn_session.get(conn_id, "default") != sid
            ):
                self._fail_probe(
                    400,
                    title="No file uploaded yet",
                    reason="Please upload an Excel or CSV file before connecting.",
                    fix="Drag and drop your spreadsheet or CSV file into the upload box.",
                    technical=f"Unknown file_upload conn_id={conn_id!r}",
                    code="FILE_NOT_UPLOADED",
                    steps=[
                        ProbeStep(
                            step=1,
                            name="Network Reachability",
                            status="failed",
                            detail="No uploaded file found.",
                        ),
                        ProbeStep(
                            step=2,
                            name="Protocol Detection",
                            status="skipped",
                            detail="Skipped.",
                        ),
                        ProbeStep(
                            step=3,
                            name="Auth & Discovery",
                            status="skipped",
                            detail="Skipped.",
                        ),
                    ],
                )
            catalog = await self.get_catalog(conn_id, session_id=sid)
            row_counts = self._entity_row_counts(conn_id, list(catalog.entities.keys()))
            entities = [
                self._to_entity_list_item(ent, row_count=row_counts.get(ent.name))
                for _, ent in sorted(catalog.entities.items())
            ]
            known_counts = [c for c in row_counts.values() if c is not None]
            total_rows = sum(known_counts) if known_counts else None
            summary = ConnectionSummary(
                conn_id=conn_id,
                protocol="file_upload",
                endpoint_url=self._connections[conn_id].endpoint_url,
                upload_diagnostics=self._file_connectors[conn_id].diagnostics(),
            )
            return ProbeConnectionResponse(
                status="connected",
                conn_id=conn_id,
                detected_protocol="file_upload",
                endpoint_url=summary.endpoint_url,
                steps=[
                    ProbeStep(
                        step=1,
                        name="Network Reachability",
                        status="passed",
                        detail="Uploaded file ready in workspace.",
                    ),
                    ProbeStep(
                        step=2,
                        name="Protocol Detection",
                        status="passed",
                        detail="Spreadsheet/CSV structure verified.",
                    ),
                    ProbeStep(
                        step=3,
                        name="Auth & Discovery",
                        status="passed",
                        detail=f"Found {len(entities)} table(s)/sheet(s).",
                    ),
                ],
                entity_count=len(entities),
                total_rows=total_rows,
                entities=entities,
                summary=summary,
            )

        normalized_sql = normalize_sql_uri(req.endpoint_url)
        lower_url = normalized_sql.lower()
        is_sql = req.protocol == "sql" or (
            req.protocol == "auto"
            and any(
                lower_url.startswith(f"{scheme}://")
                or lower_url.startswith(f"{scheme}+")
                or lower_url.startswith("sqlite:")
                for scheme in _SQL_SCHEMES
            )
        )

        if is_sql:
            return await self._probe_sql_connection(conn_id, req, session_id=sid)

        return await self._probe_http_connection(conn_id, req, session_id=sid)

    async def _probe_sql_connection(
        self, conn_id: str, req: ProbeConnectionRequest, *, session_id: str = "default"
    ) -> ProbeConnectionResponse:
        db_uri = self._resolve_sql_uri(req.endpoint_url, req.auth_profile)
        try:
            effective_allow = self._enforce_private_network_policy(
                "sql", db_uri, req.allow_private_network
            )
            db_uri = await asyncio.wait_for(
                validate_sql_uri_async(
                    db_uri,
                    allow_private_network=effective_allow,
                    must_exist_sqlite=(req.role == "source"),
                    resolver=self._resolver,
                ),
                timeout=_probe_mod._PROBE_OVERALL_SECONDS,
            )
        except TimeoutError as exc:
            self._fail_probe(
                504,
                title="Database connection timed out",
                reason="Looking up the database server address took longer than 5 seconds.",
                fix="Check the server address and network connectivity, then try again.",
                technical=str(exc) or "DNS/validation timeout after 5.5s",
                code="PROBE_TIMEOUT",
                steps=[
                    ProbeStep(
                        step=1,
                        name="Network Reachability",
                        status="failed",
                        detail="Timed out resolving database address.",
                    ),
                    ProbeStep(
                        step=2, name="Protocol Detection", status="skipped", detail="Skipped."
                    ),
                    ProbeStep(step=3, name="Auth & Discovery", status="skipped", detail="Skipped."),
                ],
            )
        except SSRFResolutionError as exc:
            self._fail_probe(
                502,
                title="We couldn't reach that database server",
                reason="The database hostname could not be resolved on the network.",
                fix="Check the server address for typos and ensure the database is reachable.",
                technical=str(exc),
                code="DNS_RESOLUTION_FAILED",
                steps=[
                    ProbeStep(
                        step=1,
                        name="Network Reachability",
                        status="failed",
                        detail=redact_text(str(exc)),
                    ),
                    ProbeStep(
                        step=2, name="Protocol Detection", status="skipped", detail="Skipped."
                    ),
                    ProbeStep(step=3, name="Auth & Discovery", status="skipped", detail="Skipped."),
                ],
            )
        except SSRFBlockedError as exc:
            is_hosted_lockout = not self.settings.allow_private_network
            is_sqlite_err = "sqlite" in str(exc).lower()
            fix_msg = (
                "Upload your SQLite database file directly using Upload SQLite File."
                if (is_hosted_lockout and is_sqlite_err)
                else (
                    "Use a publicly reachable cloud database endpoint."
                    if is_hosted_lockout
                    else "Enable private network access if this database runs on your local "
                    "machine or internal network."
                )
            )
            self._fail_probe(
                400,
                title="Database address blocked by security policy",
                reason=redact_text(str(exc))
                if is_hosted_lockout
                else "Private or internal network addresses are blocked by default.",
                fix=fix_msg,
                technical=str(exc),
                code="PRIVATE_NETWORK_DISABLED" if is_hosted_lockout else "SSRF_BLOCKED",
                steps=[
                    ProbeStep(
                        step=1,
                        name="Network Reachability",
                        status="failed",
                        detail=redact_text(str(exc)),
                    ),
                    ProbeStep(
                        step=2, name="Protocol Detection", status="skipped", detail="Skipped."
                    ),
                    ProbeStep(step=3, name="Auth & Discovery", status="skipped", detail="Skipped."),
                ],
            )
        except FileNotFoundError as exc:
            self._fail_probe(
                400,
                title="Database file not found",
                reason="We couldn't find a SQLite database file at that location.",
                fix="Verify the file path exists on disk and try connecting again.",
                technical=str(exc),
                code="SQLITE_FILE_NOT_FOUND",
                steps=[
                    ProbeStep(
                        step=1,
                        name="Network Reachability",
                        status="failed",
                        detail=redact_text(str(exc)),
                    ),
                    ProbeStep(
                        step=2, name="Protocol Detection", status="skipped", detail="Skipped."
                    ),
                    ProbeStep(step=3, name="Auth & Discovery", status="skipped", detail="Skipped."),
                ],
            )
        except ValueError as exc:
            self._fail_probe(
                400,
                title="Invalid database connection string",
                reason="The database connection string is missing or formatted incorrectly.",
                fix="Provide a valid connection string such as sqlite:///path/to/file.db or postgresql://host/db.",
                technical=str(exc),
                code="INVALID_URI",
                steps=[
                    ProbeStep(
                        step=1,
                        name="Network Reachability",
                        status="failed",
                        detail=redact_text(str(exc)),
                    ),
                    ProbeStep(
                        step=2, name="Protocol Detection", status="skipped", detail="Skipped."
                    ),
                    ProbeStep(step=3, name="Auth & Discovery", status="skipped", detail="Skipped."),
                ],
            )

        step1 = ProbeStep(
            step=1,
            name="Network Reachability",
            status="passed",
            detail="Database location verified.",
        )
        step2 = ProbeStep(
            step=2,
            name="Protocol Detection",
            status="passed",
            detail="SQL database driver selected.",
        )

        sql_conn = SQLConnector(db_uri, system_name=conn_id)
        try:
            catalog = await asyncio.wait_for(
                sql_conn.discover_schema(), timeout=_probe_mod._PROBE_OVERALL_SECONDS
            )
            catalog = _enrich_sqlite_autonumber(sql_conn, catalog)
            row_counts: dict[str, int | None] = {}
            with sql_conn._engine.connect() as conn:
                for ent_name in catalog.entities:
                    try:
                        safe_tbl = ent_name.replace('"', '""')
                        r = conn.execute(sa.text(f'SELECT COUNT(*) FROM "{safe_tbl}"')).fetchone()
                        row_counts[ent_name] = int(r[0]) if r else None
                    except Exception:
                        row_counts[ent_name] = None
        except TimeoutError as exc:
            self._fail_probe(
                504,
                title="Database connection timed out",
                reason="The database did not respond within 5 seconds.",
                fix="Check that the database service is running and accepting connections.",
                technical=str(exc),
                code="TIMEOUT",
                steps=[
                    step1,
                    step2,
                    ProbeStep(
                        step=3, name="Auth & Discovery", status="failed", detail="Timed out."
                    ),
                ],
            )
        except Exception as exc:
            msg = str(exc).lower()
            is_auth = any(
                k in msg for k in ("password", "authentication", "access denied", "login failed")
            )
            status = 401 if is_auth else 502
            self._fail_probe(
                status,
                title="Database sign-in failed" if is_auth else "Unable to open database",
                reason=(
                    "The database rejected the supplied credentials."
                    if is_auth
                    else "We reached the database address, but could not inspect its tables."
                ),
                fix="Verify your username, password, and database name, then try again.",
                technical=str(exc),
                code="AUTH_REQUIRED" if is_auth else "CONNECTION_FAILED",
                steps=[
                    step1,
                    step2,
                    ProbeStep(
                        step=3,
                        name="Auth & Discovery",
                        status="action_required" if is_auth else "failed",
                        detail=redact_text(str(exc)),
                    ),
                ],
            )
        finally:
            sql_conn.close()

        reg_req = RegisterConnectionRequest(
            conn_id=conn_id,
            protocol="sql",
            endpoint_url=db_uri,
            role=req.role,
            auth_profile=req.auth_profile,
            allow_private_network=effective_allow,
        )
        if req.register_on_success:
            self._connections[conn_id] = reg_req
            self._conn_session[conn_id] = session_id
            self._injected_connectors.pop(conn_id, None)
            self._catalog_cache[conn_id] = catalog
            self._sync_mirroring_exports(conn_id, catalog)

        entities = [
            self._to_entity_list_item(ent, row_count=row_counts.get(ent.name))
            for _, ent in sorted(catalog.entities.items())
        ]
        known_counts = [c for c in row_counts.values() if c is not None]
        total_rows = sum(known_counts) if known_counts else None
        step3 = ProbeStep(
            step=3,
            name="Auth & Discovery",
            status="passed",
            detail=f"Discovered {len(entities)} table(s).",
        )
        summary = ConnectionSummary(
            conn_id=conn_id,
            protocol="sql",
            endpoint_url=redact_url(req.endpoint_url),
            auth_profile=req.auth_profile,
            allow_private_network=effective_allow,
        )
        return ProbeConnectionResponse(
            status="connected",
            conn_id=conn_id,
            detected_protocol="sql",
            endpoint_url=redact_url(req.endpoint_url),
            steps=[step1, step2, step3],
            entity_count=len(entities),
            total_rows=total_rows,
            entities=entities,
            summary=summary,
        )

    def _validate_frontend_origin(self, origin: str, callback_base_url: str) -> str:
        parsed = urlparse(origin.strip())
        if (
            parsed.scheme.lower() not in {"http", "https"}
            or not parsed.netloc
            or (parsed.path and parsed.path != "/")
            or parsed.query
            or parsed.fragment
        ):
            raise ValueError("Invalid frontend_origin: must be an http:// or https:// origin.")
        clean_origin = f"{parsed.scheme.lower()}://{parsed.netloc}"
        cb_parsed = urlparse(callback_base_url.strip())
        cb_origin = (
            f"{cb_parsed.scheme.lower()}://{cb_parsed.netloc}"
            if cb_parsed.scheme and cb_parsed.netloc
            else ""
        )
        allowed = {o.rstrip("/").lower() for o in self.settings.cors_origins if o.strip()}
        if allowed:
            if clean_origin.lower() not in allowed and clean_origin.lower() != cb_origin.lower():
                raise ValueError("Origin is not permitted to receive OAuth sign-in results.")
        elif (
            self.settings.is_production and cb_origin and clean_origin.lower() != cb_origin.lower()
        ):
            raise ValueError(
                "Cross-origin OAuth sign-in requires GTADX_CORS_ORIGINS "
                "configuration in production."
            )
        return clean_origin

    def list_oauth_providers(self) -> OAuthProviderListResponse:
        providers = [p.model_dump(mode="json") for p in self.oauth_registry.list_public_providers()]
        return OAuthProviderListResponse(providers=providers, byoa_enabled=True)

    async def discover_oauth(
        self, issuer_url: str, *, allow_private_network: bool = False
    ) -> OAuthDiscoverResponse:
        effective_allow = self._enforce_private_network_policy(
            "openapi3", issuer_url, allow_private_network
        )
        meta = await discover_oauth_metadata(
            issuer_url,
            allow_private_network=effective_allow,
            inner_transport=self._transport_override,
            resolver=self._resolver,
        )
        return OAuthDiscoverResponse(
            issuer=meta.issuer,
            authorization_endpoint=meta.authorization_endpoint,
            token_endpoint=meta.token_endpoint,
            scopes_supported=meta.scopes_supported,
            discovered_from=meta.discovered_from,
        )

    async def start_oauth_flow(
        self,
        req: OAuthStartRequest,
        *,
        callback_base_url: str,
        session_id: str = "default",
    ) -> OAuthStartResponse:
        sid = self._touch_session(session_id)
        validated_origin = self._validate_frontend_origin(req.frontend_origin, callback_base_url)

        provider: OAuthProviderConfig | None = None
        if req.provider_id:
            provider = self.oauth_registry.get(req.provider_id)
            if provider is None:
                raise KeyError(f"Unknown OAuth provider: {req.provider_id!r}")
        elif req.custom_oauth is not None:
            provider = OAuthProviderConfig(
                id="custom",
                label="Custom OAuth",
                authorize_url=req.custom_oauth.authorize_url,
                token_url=req.custom_oauth.token_url,
                issuer_url=req.custom_oauth.issuer_url,
                api_base_url=req.custom_oauth.api_base_url,
                client_id=req.custom_oauth.client_id,
                client_secret=req.custom_oauth.client_secret,
                scopes=list(req.custom_oauth.scopes),
                supports_custom_domain=True,
            )
        else:
            raise ValueError("Provide either provider_id or custom_oauth configuration.")

        if req.allow_private_network and not self.settings.allow_private_network:
            raise SSRFBlockedError(
                "Private network addresses are disabled in hosted/production deployments."
            )
        effective_allow = bool(req.allow_private_network and self.settings.allow_private_network)

        auth_url, token_url, api_base = await resolve_provider_endpoints(
            provider,
            req.instance_url,
            allow_private_network=effective_allow,
            inner_transport=self._transport_override,
            resolver=self._resolver,
        )

        clean_cb = (self.settings.public_base_url or callback_base_url).rstrip("/")
        redirect_uri = f"{clean_cb}/auth/oauth/callback"
        profile_name = f"oauth_{provider.id}_{secrets.token_hex(4)}"
        conn_id = req.conn_id or f"{req.side}_oauth_{secrets.token_hex(4)}"

        session = self.broker.start_pkce_session(
            profile_name=profile_name,
            auth_url=auth_url,
            token_url=token_url,
            client_id=provider.client_id,
            redirect_uri=redirect_uri,
            scopes=list(provider.scopes),
            client_secret=provider.client_secret,
            owner_session_id=sid,
            frontend_origin=validated_origin,
            side=req.side,
            conn_id=conn_id,
            provider_id=provider.id,
            instance_url=api_base
            or (req.instance_url.strip().rstrip("/") if req.instance_url else None),
            protocol=req.protocol or provider.default_protocol,
            profile_template=req.profile_template or provider.default_profile_template,
            api_version=req.api_version,
            allow_private_network=effective_allow,
            prompt=provider.prompt,
        )
        return OAuthStartResponse(
            state=session.state,
            authorize_url=session.authorization_url,
            profile_name=session.profile_name,
        )

    async def complete_oauth_callback(
        self,
        *,
        state: str,
        code: str | None = None,
        error: str | None = None,
        error_description: str | None = None,
    ) -> dict[str, Any]:
        session = self.broker.claim_pending_pkce_state(state)
        frontend_origin = session.frontend_origin or ""
        if error:
            reason = redact_text(f"{error}: {error_description}" if error_description else error)
            self.broker.mark_session_failed(session.session_id, reason)
            return {
                "state": state,
                "conn_id": None,
                "profile_name": session.profile_name,
                "status": "error",
                "error": reason,
                "frontend_origin": frontend_origin,
                "instance_url": session.instance_url,
            }
        if not code or not code.strip():
            reason = "Missing authorization code from identity provider."
            self.broker.mark_session_failed(session.session_id, reason)
            return {
                "state": state,
                "conn_id": None,
                "profile_name": session.profile_name,
                "status": "error",
                "error": reason,
                "frontend_origin": frontend_origin,
                "instance_url": session.instance_url,
            }

        effective_allow = bool(
            session.allow_private_network and self.settings.allow_private_network
        )
        token_client = create_guarded_async_client(
            base_url="",
            allow_private_network=effective_allow,
            inner_transport=self._transport_override,
            resolver=self._resolver,
            timeout=_probe_mod.DISCOVERY_TIMEOUT,
            validate_base_url=False,
            follow_redirects=False,
        )
        cred = None
        try:
            cred = await asyncio.wait_for(
                self.broker.complete_pkce_session(
                    session_id=session.session_id,
                    code=code.strip(),
                    state=state,
                    http_client=token_client,
                    preclaimed_session=session,
                ),
                timeout=_probe_mod.DISCOVERY_OVERALL_SECONDS,
            )
            raw_instance = (cred.extra.get("instance_url") or session.instance_url or "").strip()
            if raw_instance:
                norm_api = normalize_web_endpoint_url(raw_instance)
                await validate_url_async(
                    norm_api.normalized_url,
                    allow_private_network=effective_allow,
                    resolver=self._resolver,
                )
                self.broker.mark_session_completed(
                    session.session_id,
                    result_status="ready_to_probe",
                    result_conn_id=None,
                    instance_url=norm_api.normalized_url,
                    result_protocol=session.protocol,
                    result_entity_count=None,
                )
                return {
                    "state": state,
                    "conn_id": None,
                    "profile_name": cred.profile_name,
                    "auth_profile": cred.profile_name,
                    "protocol": session.protocol,
                    "profile_template": session.profile_template,
                    "side": session.side,
                    "entity_count": None,
                    "status": "ready_to_probe",
                    "error": None,
                    "error_detail": None,
                    "frontend_origin": frontend_origin,
                    "instance_url": norm_api.normalized_url,
                }

            self.broker.mark_session_completed(
                session.session_id,
                result_status="needs_url",
                result_conn_id=None,
                instance_url=None,
                result_protocol=session.protocol,
                result_entity_count=None,
                result_error_detail=None,
            )
            return {
                "state": state,
                "conn_id": None,
                "profile_name": cred.profile_name,
                "auth_profile": cred.profile_name,
                "protocol": session.protocol,
                "profile_template": session.profile_template,
                "side": session.side,
                "entity_count": None,
                "status": "needs_url",
                "error": None,
                "error_detail": None,
                "frontend_origin": frontend_origin,
                "instance_url": None,
            }
        except Exception as exc:
            err_msg = redact_text(str(exc)) or "OAuth sign-in could not complete."
            if cred is not None:
                with contextlib.suppress(Exception):
                    self.broker.vault.delete(cred.profile_name)
            self.broker.mark_session_failed(session.session_id, err_msg)
            return {
                "state": state,
                "conn_id": None,
                "profile_name": session.profile_name,
                "auth_profile": None,
                "protocol": session.protocol,
                "profile_template": session.profile_template,
                "side": session.side,
                "entity_count": None,
                "status": "error",
                "error": err_msg,
                "error_detail": None,
                "frontend_origin": frontend_origin,
                "instance_url": session.instance_url,
            }
        finally:
            await token_client.aclose()

    def get_oauth_status(self, state: str, *, session_id: str = "default") -> OAuthStatusResponse:
        sid = self._touch_session(session_id)
        session = self.broker.get_session_by_state(state)
        if session is None or session.owner_session_id != sid:
            raise KeyError(f"Unknown OAuth session state={state!r}")
        status_label = session.result_status or (
            "expired"
            if session.status == AuthSessionStatus.EXPIRED
            else "error"
            if session.status == AuthSessionStatus.FAILED
            else "pending"
        )
        raw_detail = session.result_error_detail
        parsed_detail = (
            ProbeErrorDetail.model_validate(raw_detail) if isinstance(raw_detail, dict) else None
        )
        return OAuthStatusResponse(
            state=session.state,
            status=status_label,
            conn_id=session.result_conn_id,
            profile_name=session.profile_name,
            auth_profile=(
                session.profile_name if session.status == AuthSessionStatus.COMPLETED else None
            ),
            instance_url=session.instance_url,
            protocol=session.result_protocol or session.protocol,
            profile_template=session.profile_template,
            side=session.side,
            entity_count=session.result_entity_count,
            error=session.result_error,
            error_detail=parsed_detail,
        )

    async def _probe_http_connection(
        self, conn_id: str, req: ProbeConnectionRequest, *, session_id: str = "default"
    ) -> ProbeConnectionResponse:
        is_authenticated_probe = bool(req.auth_profile)
        probe_timeout = (
            _probe_mod.DISCOVERY_TIMEOUT if is_authenticated_probe else _probe_mod._PROBE_TIMEOUT
        )
        probe_budget = (
            _probe_mod.DISCOVERY_OVERALL_SECONDS
            if is_authenticated_probe
            else _probe_mod._PROBE_OVERALL_SECONDS
        )
        transient_attempts = 2 if is_authenticated_probe else 1
        try:
            normalized = normalize_web_endpoint_url(req.endpoint_url)
            effective_allow = self._enforce_private_network_policy(
                req.protocol, normalized.normalized_url, req.allow_private_network
            )
            await asyncio.wait_for(
                validate_url_async(
                    normalized.normalized_url,
                    allow_private_network=effective_allow,
                    resolver=self._resolver,
                ),
                timeout=probe_budget,
            )
            if req.auth_profile:
                cred = self.broker.vault.get(req.auth_profile)
                if cred and cred.token_url:
                    await asyncio.wait_for(
                        validate_url_async(
                            cred.token_url,
                            allow_private_network=effective_allow,
                            resolver=self._resolver,
                        ),
                        timeout=probe_budget,
                    )
        except TimeoutError as exc:
            self._fail_probe(
                504,
                title="Connection timed out",
                reason="Looking up the server address took longer than 5 seconds.",
                fix="Check the server address and network connectivity, then try again.",
                technical=str(exc) or "DNS/validation timeout after 5.5s",
                code="PROBE_TIMEOUT",
                steps=[
                    ProbeStep(
                        step=1,
                        name="Network Reachability",
                        status="failed",
                        detail="Timed out resolving server address.",
                    ),
                    ProbeStep(
                        step=2, name="Protocol Detection", status="skipped", detail="Skipped."
                    ),
                    ProbeStep(step=3, name="Auth & Discovery", status="skipped", detail="Skipped."),
                ],
            )
        except SSRFResolutionError as exc:
            self._fail_probe(
                502,
                title="We couldn't reach that server address",
                reason="The web address could not be resolved on the network.",
                fix="Check the spelling of the address and confirm the service is online.",
                technical=str(exc),
                code="DNS_RESOLUTION_FAILED",
                steps=[
                    ProbeStep(
                        step=1,
                        name="Network Reachability",
                        status="failed",
                        detail=redact_text(str(exc)),
                    ),
                    ProbeStep(
                        step=2, name="Protocol Detection", status="skipped", detail="Skipped."
                    ),
                    ProbeStep(step=3, name="Auth & Discovery", status="skipped", detail="Skipped."),
                ],
            )
        except SSRFBlockedError as exc:
            is_hosted_lockout = not self.settings.allow_private_network
            self._fail_probe(
                400,
                title="Connection blocked by security policy",
                reason=redact_text(str(exc))
                if is_hosted_lockout
                else "Private, local, or restricted network addresses are blocked by default.",
                fix=(
                    "Use a publicly reachable HTTPS endpoint."
                    if is_hosted_lockout
                    else "Use a public HTTPS address, or enable private network access "
                    "for local testing."
                ),
                technical=str(exc),
                code="PRIVATE_NETWORK_DISABLED" if is_hosted_lockout else "SSRF_BLOCKED",
                steps=[
                    ProbeStep(
                        step=1,
                        name="Network Reachability",
                        status="failed",
                        detail=redact_text(str(exc)),
                    ),
                    ProbeStep(
                        step=2, name="Protocol Detection", status="skipped", detail="Skipped."
                    ),
                    ProbeStep(step=3, name="Auth & Discovery", status="skipped", detail="Skipped."),
                ],
            )
        except (ValueError, httpx.InvalidURL) as exc:
            self._fail_probe(
                400,
                title="Invalid web address",
                reason="The web address format or port number is not valid.",
                fix="Check the URL format (for example https://api.example.com) and try again.",
                technical=str(exc),
                code="INVALID_URI",
                steps=[
                    ProbeStep(
                        step=1,
                        name="Network Reachability",
                        status="failed",
                        detail=redact_text(str(exc)),
                    ),
                    ProbeStep(
                        step=2, name="Protocol Detection", status="skipped", detail="Skipped."
                    ),
                    ProbeStep(step=3, name="Auth & Discovery", status="skipped", detail="Skipped."),
                ],
            )

        step1 = ProbeStep(
            step=1,
            name="Network Reachability",
            status="passed",
            detail="Address verified and reachable.",
        )

        last_responses: list[httpx.Response] = []

        async def _capture_response(response: httpx.Response) -> None:
            last_responses.append(response)

        base_url = normalized.normalized_url.rstrip("/")
        try:
            probe_client = create_guarded_async_client(
                base_url="",
                allow_private_network=req.allow_private_network,
                inner_transport=self._transport_override,
                resolver=self._resolver,
                timeout=probe_timeout,
                validate_base_url=False,
            )
            probe_token_client = create_guarded_async_client(
                base_url="",
                allow_private_network=req.allow_private_network,
                inner_transport=self._transport_override,
                resolver=self._resolver,
                timeout=probe_timeout,
                validate_base_url=False,
                follow_redirects=False,
            )
        except (ValueError, httpx.InvalidURL) as exc:
            self._fail_probe(
                400,
                title="Invalid web address",
                reason="The web address format or port number is not valid.",
                fix="Check the URL format (for example https://api.example.com) and try again.",
                technical=str(exc),
                code="INVALID_URI",
                steps=[
                    ProbeStep(
                        step=1,
                        name="Network Reachability",
                        status="failed",
                        detail=redact_text(str(exc)),
                    ),
                    ProbeStep(
                        step=2, name="Protocol Detection", status="skipped", detail="Skipped."
                    ),
                    ProbeStep(step=3, name="Auth & Discovery", status="skipped", detail="Skipped."),
                ],
            )
        probe_client.event_hooks["response"] = [_capture_response]

        def _raise_auth_failure(
            status: int, *, step2_detail: str, technical: str, title: str | None = None
        ) -> NoReturn:
            if status == 401:
                self._fail_probe(
                    401,
                    title=title or "Sign-in required",
                    reason=(
                        "We reached the service, but it requires credentials before "
                        "sharing its structure."
                    ),
                    fix="Provide an API key, bearer token, or sign-in credentials and try again.",
                    technical=technical,
                    code="AUTH_REQUIRED",
                    steps=[
                        step1,
                        ProbeStep(
                            step=2,
                            name="Protocol Detection",
                            status="passed",
                            detail=step2_detail,
                        ),
                        ProbeStep(
                            step=3,
                            name="Auth & Discovery",
                            status="action_required",
                            detail="Authentication required (HTTP 401).",
                        ),
                    ],
                )
            self._fail_probe(
                403,
                title=title or "Access denied",
                reason="The server rejected access to this endpoint with the current credentials.",
                fix="Confirm your account has API metadata read permissions and try again.",
                technical=technical,
                code="AUTH_REQUIRED",
                steps=[
                    step1,
                    ProbeStep(
                        step=2,
                        name="Protocol Detection",
                        status="passed",
                        detail=step2_detail,
                    ),
                    ProbeStep(
                        step=3,
                        name="Auth & Discovery",
                        status="failed",
                        detail="Access forbidden (HTTP 403).",
                    ),
                ],
            )

        detected_protocol = req.protocol
        resolved_endpoint_url = base_url
        extra_vars = dict(req.extra_vars)
        step2_detail = f"Using {req.protocol} protocol."

        try:
            auth_headers: dict[str, str] = {}
            if req.auth_profile:
                try:
                    auth_headers = await asyncio.wait_for(
                        self.broker.get_auth_headers(req.auth_profile, probe_token_client),
                        timeout=probe_budget,
                    )
                except UpstreamNetworkError as exc:
                    self._fail_probe(
                        exc.status_code,
                        title=exc.error_title,
                        reason=exc.plain_english_reason,
                        fix="Verify network connectivity to the remote service and try again.",
                        technical=exc.technical_detail,
                        code=exc.code,
                        steps=[
                            step1,
                            ProbeStep(
                                step=2,
                                name="Protocol Detection",
                                status="passed",
                                detail=step2_detail,
                            ),
                            ProbeStep(
                                step=3,
                                name="Auth & Discovery",
                                status="failed",
                                detail=exc.code,
                            ),
                        ],
                    )
                except CredentialExpiredError as exc:
                    _raise_auth_failure(
                        exc.status_code,
                        step2_detail=step2_detail,
                        technical=str(exc),
                    )
                except SSRFBlockedError as exc:
                    self._fail_probe(
                        400,
                        title="Connection blocked by security policy",
                        reason="The token endpoint targets a restricted or internal address.",
                        fix="Use a public HTTPS token endpoint.",
                        technical=str(exc),
                        code="SSRF_BLOCKED",
                        steps=[
                            step1,
                            ProbeStep(
                                step=2,
                                name="Protocol Detection",
                                status="skipped",
                                detail="Skipped.",
                            ),
                            ProbeStep(
                                step=3,
                                name="Auth & Discovery",
                                status="failed",
                                detail=redact_text(str(exc)),
                            ),
                        ],
                    )
                except KeyError as exc:
                    self._fail_probe(
                        400,
                        title="Saved credentials not found",
                        reason="The referenced credential profile could not be found.",
                        fix="Re-enter your API key or sign-in credentials and try again.",
                        technical=str(exc),
                        code="MISSING_AUTH_PROFILE",
                        steps=[
                            step1,
                            ProbeStep(
                                step=2,
                                name="Protocol Detection",
                                status="skipped",
                                detail="Skipped.",
                            ),
                            ProbeStep(
                                step=3,
                                name="Auth & Discovery",
                                status="failed",
                                detail=redact_text(str(exc)),
                            ),
                        ],
                    )

            if req.protocol == "auto":
                try:
                    probe_outcomes = await run_auto_protocol_probes(
                        probe_client,
                        normalized=normalized,
                        auth_headers=auth_headers,
                        overall_timeout=probe_budget,
                    )
                except (TimeoutError, httpx.TimeoutException) as exc:
                    self._fail_probe(
                        504,
                        title="Connection timed out",
                        reason="The server did not finish responding within 5 seconds.",
                        fix=(
                            "Verify the server is healthy and accessible from this network, "
                            "then retry."
                        ),
                        technical=str(exc) or "Timeout after 5.5s",
                        code="TIMEOUT",
                        steps=[
                            step1,
                            ProbeStep(
                                step=2,
                                name="Protocol Detection",
                                status="failed",
                                detail="Timed out.",
                            ),
                            ProbeStep(
                                step=3, name="Auth & Discovery", status="skipped", detail="Skipped."
                            ),
                        ],
                    )

                for _, _, outcome in probe_outcomes:
                    if isinstance(outcome, SSRFResolutionError):
                        self._fail_probe(
                            502,
                            title="We couldn't reach that server address",
                            reason="A target or redirect host could not be resolved.",
                            fix="Check the server address and DNS configuration.",
                            technical=str(outcome),
                            code="DNS_RESOLUTION_FAILED",
                            steps=[
                                step1,
                                ProbeStep(
                                    step=2,
                                    name="Protocol Detection",
                                    status="failed",
                                    detail=redact_text(str(outcome)),
                                ),
                                ProbeStep(
                                    step=3,
                                    name="Auth & Discovery",
                                    status="skipped",
                                    detail="Skipped.",
                                ),
                            ],
                        )
                    if isinstance(outcome, SSRFBlockedError):
                        self._fail_probe(
                            400,
                            title="Redirect blocked by security policy",
                            reason=(
                                "The server redirected to a restricted or internal network address."
                            ),
                            fix=(
                                "Ensure the endpoint does not redirect to private or "
                                "metadata IP addresses."
                            ),
                            technical=str(outcome),
                            code="SSRF_BLOCKED",
                            steps=[
                                step1,
                                ProbeStep(
                                    step=2,
                                    name="Protocol Detection",
                                    status="failed",
                                    detail=redact_text(str(outcome)),
                                ),
                                ProbeStep(
                                    step=3,
                                    name="Auth & Discovery",
                                    status="skipped",
                                    detail="Skipped.",
                                ),
                            ],
                        )
                    if isinstance(outcome, UnicodeEncodeError):
                        self._fail_probe(
                            400,
                            title="Invalid characters in credential",
                            reason=(
                                "Access token or credential contains invalid characters, line "
                                "breaks, or terminal borders. Copy only the raw token text and "
                                "try again."
                            ),
                            fix="Re-paste only the raw ASCII token or API key.",
                            technical="Non-ASCII HTTP header encoding error",
                            code="INVALID_CREDENTIAL_FORMAT",
                            steps=[
                                step1,
                                ProbeStep(
                                    step=2,
                                    name="Protocol Detection",
                                    status="failed",
                                    detail="Invalid characters in credential header.",
                                ),
                                ProbeStep(
                                    step=3,
                                    name="Auth & Discovery",
                                    status="skipped",
                                    detail="Skipped.",
                                ),
                            ],
                        )

                matched = False
                for label, matched_root, outcome in probe_outcomes:
                    if not isinstance(outcome, httpx.Response):
                        continue
                    if outcome.status_code != 200:
                        continue
                    if label.startswith("openapi3:"):
                        try:
                            data = outcome.json()
                            if isinstance(data, dict) and (
                                ("openapi" in data or "swagger" in data) and "paths" in data
                            ):
                                detected_protocol = "openapi3"
                                matched_path = label.split(":", 1)[1]
                                resolved_endpoint_url = _derive_canonical_base(
                                    outcome, matched_path, matched_root
                                )
                                extra_vars["_openapi_path"] = matched_path
                                step2_detail = f"Detected OpenAPI schema at {matched_path}."
                                matched = True
                                break
                        except Exception:
                            pass
                    elif label.startswith("odata:"):
                        hdrs_low = {k.lower(): v for k, v in outcome.headers.items()}
                        body_low = outcome.text[:1024].lower()
                        if (
                            "odata-version" in hdrs_low
                            or "<edmx:edmx" in body_low
                            or "<edmx" in body_low
                        ):
                            detected_protocol = "odata"
                            resolved_endpoint_url = _derive_canonical_base(
                                outcome, "/$metadata", matched_root
                            )
                            step2_detail = "Detected OData service metadata."
                            matched = True
                            break
                    elif label.startswith("graphql:"):
                        try:
                            data = outcome.json()
                            if (
                                isinstance(data, dict)
                                and isinstance(data.get("data"), dict)
                                and "__schema" in data["data"]
                            ):
                                detected_protocol = "graphql"
                                matched_path = label.split(":", 1)[1]
                                canonical_base = _derive_canonical_base(
                                    outcome, matched_path, matched_root
                                )
                                resolved_endpoint_url = (
                                    f"{canonical_base}{matched_path}"
                                    if matched_path
                                    else canonical_base
                                )
                                step2_detail = "Detected GraphQL API schema."
                                matched = True
                                break
                        except Exception:
                            pass

                if not matched:
                    responses = [o for _, _, o in probe_outcomes if isinstance(o, httpx.Response)]
                    auth_401 = next((r for r in responses if r.status_code == 401), None)
                    auth_403 = next((r for r in responses if r.status_code == 403), None)
                    www_auth_resp = next(
                        (
                            r
                            for r in responses
                            if "www-authenticate" in {k.lower() for k in r.headers}
                        ),
                        None,
                    )
                    if auth_401 is not None or (auth_403 is None and www_auth_resp is not None):
                        target_r = auth_401 or www_auth_resp
                        assert target_r is not None
                        hdrs_low = {k.lower(): v for k, v in target_r.headers.items()}
                        hint = "Authentication challenge detected."
                        if "odata-version" in hdrs_low:
                            hint = "Detected OData service requiring sign-in."
                        elif www_auth_resp is not None:
                            hint = "Detected protected REST API endpoint requiring sign-in."
                        www_hdr = target_r.headers.get("www-authenticate", "")
                        _raise_auth_failure(
                            401,
                            step2_detail=hint,
                            technical=f"HTTP {target_r.status_code} {www_hdr}".strip(),
                        )
                    if auth_403 is not None:
                        hdrs_low = {k.lower(): v for k, v in auth_403.headers.items()}
                        hint = "Endpoint returned HTTP 403 Forbidden."
                        if "odata-version" in hdrs_low:
                            hint = "Detected OData service (access forbidden)."
                        www_hdr = auth_403.headers.get("www-authenticate", "")
                        _raise_auth_failure(
                            403,
                            step2_detail=hint,
                            technical=f"HTTP 403 {www_hdr}".strip(),
                        )
                    html_resp = next(
                        (
                            r
                            for r in responses
                            if r.status_code == 200 and self._is_html_login_response(r)
                        ),
                        None,
                    )
                    if html_resp is not None:
                        _raise_auth_failure(
                            401,
                            step2_detail="Web sign-in page returned instead of API metadata.",
                            technical="HTTP 200 text/html login page",
                            title="Sign-in page detected",
                        )

                    exceptions = [o for _, _, o in probe_outcomes if isinstance(o, BaseException)]
                    if not responses and any(
                        isinstance(e, httpx.TimeoutException) for e in exceptions
                    ):
                        self._fail_probe(
                            504,
                            title="Connection timed out",
                            reason="The server did not respond within 5 seconds.",
                            fix="Verify the server is online and reachable from this network.",
                            technical="; ".join(str(e) for e in exceptions[:2]),
                            code="TIMEOUT",
                            steps=[
                                step1,
                                ProbeStep(
                                    step=2,
                                    name="Protocol Detection",
                                    status="failed",
                                    detail="Timed out.",
                                ),
                                ProbeStep(
                                    step=3,
                                    name="Auth & Discovery",
                                    status="skipped",
                                    detail="Skipped.",
                                ),
                            ],
                        )
                    if not responses and exceptions:
                        self._fail_probe(
                            502,
                            title="Unable to reach server",
                            reason="We couldn't establish a connection to that address.",
                            fix="Check the server URL, port, and firewall rules, then try again.",
                            technical=str(exceptions[0]),
                            code="CONNECTION_FAILED",
                            steps=[
                                step1,
                                ProbeStep(
                                    step=2,
                                    name="Protocol Detection",
                                    status="failed",
                                    detail="Connection refused or unreachable.",
                                ),
                                ProbeStep(
                                    step=3,
                                    name="Auth & Discovery",
                                    status="skipped",
                                    detail="Skipped.",
                                ),
                            ],
                        )
                    self._fail_probe(
                        502,
                        title="No compatible data service found",
                        reason=(
                            "The server responded, but no supported REST, OData, or "
                            "GraphQL metadata was found."
                        ),
                        fix="Check the endpoint URL or select the specific system type manually.",
                        technical=f"Probe statuses: {[r.status_code for r in responses]}",
                        code="UNSUPPORTED_PROTOCOL",
                        steps=[
                            step1,
                            ProbeStep(
                                step=2,
                                name="Protocol Detection",
                                status="failed",
                                detail="No matching API schema endpoint.",
                            ),
                            ProbeStep(
                                step=3, name="Auth & Discovery", status="skipped", detail="Skipped."
                            ),
                        ],
                    )

            elif req.protocol in {"yaml_profile", "yaml_spec"}:
                probe_paths: list[str] = []
                if req.protocol == "yaml_profile":
                    if not req.profile_template:
                        self._fail_probe(
                            400,
                            title="Missing system template",
                            reason="Please select a cloud application template before connecting.",
                            fix="Choose a template such as Salesforce or SAP S/4HANA.",
                            technical="yaml_profile requires profile_template",
                            code="INVALID_CONFIG",
                            steps=[
                                step1,
                                ProbeStep(
                                    step=2,
                                    name="Protocol Detection",
                                    status="failed",
                                    detail="Missing profile_template.",
                                ),
                                ProbeStep(
                                    step=3,
                                    name="Auth & Discovery",
                                    status="skipped",
                                    detail="Skipped.",
                                ),
                            ],
                        )
                    try:
                        rendered = load_profile_template(
                            req.profile_template,
                            base_url=resolved_endpoint_url,
                            auth_profile=req.auth_profile,
                            api_version=req.api_version,
                            allow_private_network=req.allow_private_network,
                            extra_vars=extra_vars,
                        )
                    except (KeyError, ValueError) as exc:
                        self._fail_probe(
                            400,
                            title="Invalid system template",
                            reason="The selected system template could not be loaded.",
                            fix="Choose a valid system template and address.",
                            technical=str(exc),
                            code="INVALID_CONFIG",
                            steps=[
                                step1,
                                ProbeStep(
                                    step=2,
                                    name="Protocol Detection",
                                    status="failed",
                                    detail=redact_text(str(exc)),
                                ),
                                ProbeStep(
                                    step=3,
                                    name="Auth & Discovery",
                                    status="skipped",
                                    detail="Skipped.",
                                ),
                            ],
                        )
                    probe_paths = [str(p) for p in (rendered.get("probe_paths") or []) if p]
                    if rendered.get("protocol") == "odata":
                        detected_protocol = "odata"
                        step2_detail = f"Matched {req.profile_template} (OData)."
                    else:
                        step2_detail = f"Matched {req.profile_template} profile."
                else:
                    if not req.yaml_spec_text:
                        self._fail_probe(
                            400,
                            title="Missing API specification",
                            reason="Please provide a YAML connector specification.",
                            fix="Paste a valid connector YAML spec and retry.",
                            technical="yaml_spec requires yaml_spec_text",
                            code="INVALID_CONFIG",
                            steps=[
                                step1,
                                ProbeStep(
                                    step=2,
                                    name="Protocol Detection",
                                    status="failed",
                                    detail="Missing yaml_spec_text.",
                                ),
                                ProbeStep(
                                    step=3,
                                    name="Auth & Discovery",
                                    status="skipped",
                                    detail="Skipped.",
                                ),
                            ],
                        )
                    try:
                        parsed_spec = YAMLConnectorSpec.from_yaml(req.yaml_spec_text)
                        probe_paths = list(parsed_spec.probe_paths)
                    except Exception as exc:
                        self._fail_probe(
                            400,
                            title="Invalid connector specification",
                            reason="The supplied YAML specification has a syntax or schema error.",
                            fix="Review the YAML specification formatting and try again.",
                            technical=str(exc),
                            code="INVALID_SPEC",
                            steps=[
                                step1,
                                ProbeStep(
                                    step=2,
                                    name="Protocol Detection",
                                    status="failed",
                                    detail=redact_text(str(exc)),
                                ),
                                ProbeStep(
                                    step=3,
                                    name="Auth & Discovery",
                                    status="skipped",
                                    detail="Skipped.",
                                ),
                            ],
                        )
                    step2_detail = "Validated declarative connector specification."

                # Live HTTP reachability & auth check for yaml_profile (non-odata) and yaml_spec
                if detected_protocol in {"yaml_profile", "yaml_spec"}:
                    try:
                        (
                            live_resp,
                            resolved_endpoint_url,
                        ) = await probe_declared_profile_reachability(
                            probe_client,
                            normalized=normalized,
                            probe_paths=probe_paths,
                            auth_headers=auth_headers,
                            overall_timeout=probe_budget,
                            transient_attempts=transient_attempts,
                        )
                        if (
                            live_resp.status_code == 401
                            and req.auth_profile
                            and self.broker.can_auto_refresh(req.auth_profile)
                        ):
                            try:
                                auth_headers = await asyncio.wait_for(
                                    self.broker.force_refresh_auth_headers(
                                        req.auth_profile,
                                        probe_token_client,
                                        failed_headers=auth_headers,
                                    ),
                                    timeout=probe_budget,
                                )
                                (
                                    live_resp,
                                    resolved_endpoint_url,
                                ) = await probe_declared_profile_reachability(
                                    probe_client,
                                    normalized=normalized,
                                    probe_paths=probe_paths,
                                    auth_headers=auth_headers,
                                    overall_timeout=probe_budget,
                                    transient_attempts=transient_attempts,
                                )
                            except CredentialExpiredError:
                                pass
                    except SSRFResolutionError as exc:
                        self._fail_probe(
                            502,
                            title="We couldn't reach that server address",
                            reason="The address or redirect target could not be resolved.",
                            fix="Check the URL and try again.",
                            technical=str(exc),
                            code="DNS_RESOLUTION_FAILED",
                            steps=[
                                step1,
                                ProbeStep(
                                    step=2,
                                    name="Protocol Detection",
                                    status="failed",
                                    detail=redact_text(str(exc)),
                                ),
                                ProbeStep(
                                    step=3,
                                    name="Auth & Discovery",
                                    status="skipped",
                                    detail="Skipped.",
                                ),
                            ],
                        )
                    except SSRFBlockedError as exc:
                        self._fail_probe(
                            400,
                            title="Connection blocked by security policy",
                            reason="The server redirected to a restricted or internal address.",
                            fix=(
                                "Ensure the URL does not redirect to private or "
                                "metadata IP addresses."
                            ),
                            technical=str(exc),
                            code="SSRF_BLOCKED",
                            steps=[
                                step1,
                                ProbeStep(
                                    step=2,
                                    name="Protocol Detection",
                                    status="failed",
                                    detail=redact_text(str(exc)),
                                ),
                                ProbeStep(
                                    step=3,
                                    name="Auth & Discovery",
                                    status="skipped",
                                    detail="Skipped.",
                                ),
                            ],
                        )
                    except (TimeoutError, httpx.TimeoutException) as exc:
                        self._fail_probe(
                            504,
                            title="Connection timed out",
                            reason="The server did not respond within 5 seconds.",
                            fix="Check that the server is reachable and try again.",
                            technical=str(exc) or "Timeout",
                            code="TIMEOUT",
                            steps=[
                                step1,
                                ProbeStep(
                                    step=2,
                                    name="Protocol Detection",
                                    status="passed",
                                    detail=step2_detail,
                                ),
                                ProbeStep(
                                    step=3,
                                    name="Auth & Discovery",
                                    status="failed",
                                    detail="Timed out.",
                                ),
                            ],
                        )
                    except httpx.ConnectError as exc:
                        self._fail_probe(
                            502,
                            title="Unable to reach server",
                            reason="We couldn't establish a connection to that address.",
                            fix="Verify the server URL and network access, then retry.",
                            technical=str(exc),
                            code="CONNECTION_FAILED",
                            steps=[
                                step1,
                                ProbeStep(
                                    step=2,
                                    name="Protocol Detection",
                                    status="failed",
                                    detail=redact_text(str(exc)),
                                ),
                                ProbeStep(
                                    step=3,
                                    name="Auth & Discovery",
                                    status="skipped",
                                    detail="Skipped.",
                                ),
                            ],
                        )

                    if live_resp.status_code in {401, 403}:
                        _raise_auth_failure(
                            live_resp.status_code,
                            step2_detail=step2_detail,
                            technical=f"HTTP {live_resp.status_code}",
                        )
                    if live_resp.status_code == 200 and self._is_html_login_response(live_resp):
                        _raise_auth_failure(
                            401,
                            step2_detail=step2_detail,
                            technical="HTTP 200 text/html login page",
                            title="Sign-in page detected",
                        )
                    if live_resp.status_code >= 400:
                        self._fail_probe(
                            502,
                            title="Server returned an error",
                            reason=f"The service responded with status {live_resp.status_code}.",
                            fix="Verify the endpoint URL and service availability.",
                            technical=f"HTTP {live_resp.status_code}",
                            code="UPSTREAM_ERROR",
                            steps=[
                                step1,
                                ProbeStep(
                                    step=2,
                                    name="Protocol Detection",
                                    status="passed",
                                    detail=step2_detail,
                                ),
                                ProbeStep(
                                    step=3,
                                    name="Auth & Discovery",
                                    status="failed",
                                    detail=f"HTTP {live_resp.status_code}",
                                ),
                            ],
                        )

            step2 = ProbeStep(
                step=2,
                name="Protocol Detection",
                status="passed",
                detail=step2_detail,
            )

            # Build connector for Step 3 discovery (preserving sap_s4hana_odata_v4 via yaml_profile)
            reg_protocol: Literal[
                "sql",
                "openapi3",
                "odata",
                "graphql",
                "yaml_profile",
                "yaml_spec",
                "file_upload",
                "file_export",
            ]
            reg_protocol = (
                "yaml_profile" if req.protocol == "yaml_profile" else detected_protocol  # type: ignore[assignment]
            )

            temp_req = RegisterConnectionRequest(
                conn_id=conn_id,
                protocol=reg_protocol,
                endpoint_url=resolved_endpoint_url,
                role=req.role,
                auth_profile=req.auth_profile,
                profile_template=req.profile_template,
                api_version=req.api_version,
                allow_private_network=req.allow_private_network,
                sdl_text=req.sdl_text,
                yaml_spec_text=req.yaml_spec_text,
                extra_vars=extra_vars,
            )

            prev_req = self._connections.get(conn_id)
            self._connections[conn_id] = temp_req
            extra_discovery_client: httpx.AsyncClient | None = None
            if reg_protocol == "graphql":
                exact_gql_client = _build_exact_graphql_client(
                    resolved_endpoint_url,
                    allow_private_network=req.allow_private_network,
                    inner_transport=self._transport_override,
                    resolver=self._resolver,
                    timeout=_probe_mod.DISCOVERY_TIMEOUT,
                )
                if exact_gql_client is not None:
                    exact_gql_client.event_hooks["response"] = [_capture_response]
                    extra_discovery_client = exact_gql_client
                    discovery_client = exact_gql_client
                else:
                    discovery_client = create_guarded_async_client(
                        base_url=resolved_endpoint_url.rstrip("/"),
                        allow_private_network=req.allow_private_network,
                        inner_transport=self._transport_override,
                        resolver=self._resolver,
                        timeout=_probe_mod.DISCOVERY_TIMEOUT,
                        validate_base_url=False,
                    )
                    discovery_client.event_hooks["response"] = [_capture_response]
                    extra_discovery_client = discovery_client
            else:
                extra_discovery_client = create_guarded_async_client(
                    base_url=resolved_endpoint_url.rstrip("/"),
                    allow_private_network=req.allow_private_network,
                    inner_transport=self._transport_override,
                    resolver=self._resolver,
                    timeout=_probe_mod.DISCOVERY_TIMEOUT,
                    validate_base_url=False,
                )
                extra_discovery_client.event_hooks["response"] = [_capture_response]
                discovery_client = extra_discovery_client

            probe_succeeded = False
            last_responses.clear()
            self._catalog_cache.pop(conn_id, None)
            try:
                with skip_base_url_validation():
                    connector = self.build_connector(conn_id, use_pool=False)
                inner_conn = getattr(connector, "_inner", connector)
                if hasattr(inner_conn, "_client"):
                    old_inner_client = inner_conn._client
                    inner_conn._client = discovery_client
                    with contextlib.suppress(Exception):
                        await old_inner_client.aclose()
                for _attempt in range(transient_attempts):
                    try:
                        catalog = await asyncio.wait_for(
                            connector.discover_schema(),
                            timeout=_probe_mod.DISCOVERY_OVERALL_SECONDS,
                        )
                        break
                    except (
                        httpx.ConnectTimeout,
                        httpx.ConnectError,
                        httpx.RemoteProtocolError,
                    ):
                        if _attempt + 1 >= transient_attempts:
                            raise
                        await asyncio.sleep(0.5)
                if any(
                    r.status_code == 200 and self._is_html_login_response(r) for r in last_responses
                ):
                    _raise_auth_failure(
                        401,
                        step2_detail=step2_detail,
                        technical="HTML login page returned during discovery",
                        title="Sign-in page detected",
                    )
                probe_succeeded = True
            except UpstreamNetworkError as exc:
                self._fail_probe(
                    exc.status_code,
                    title=exc.error_title,
                    reason=exc.plain_english_reason,
                    fix="Verify network connectivity to the remote service and try again.",
                    technical=exc.technical_detail,
                    code=exc.code,
                    steps=[
                        step1,
                        step2,
                        ProbeStep(
                            step=3,
                            name="Auth & Discovery",
                            status="failed",
                            detail=exc.code,
                        ),
                    ],
                )
            except CredentialExpiredError as exc:
                _raise_auth_failure(
                    exc.status_code,
                    step2_detail=step2_detail,
                    technical=str(exc),
                )
            except SSRFResolutionError as exc:
                self._fail_probe(
                    502,
                    title="We couldn't reach that server address",
                    reason="A server address or redirect could not be resolved.",
                    fix="Verify the server address and DNS settings.",
                    technical=str(exc),
                    code="DNS_RESOLUTION_FAILED",
                    steps=[
                        step1,
                        step2,
                        ProbeStep(
                            step=3,
                            name="Auth & Discovery",
                            status="failed",
                            detail=redact_text(str(exc)),
                        ),
                    ],
                )
            except SSRFBlockedError as exc:
                self._fail_probe(
                    400,
                    title="Connection blocked by security policy",
                    reason="The server redirected to a restricted or internal network address.",
                    fix=(
                        "Ensure the endpoint does not redirect to private or metadata IP addresses."
                    ),
                    technical=str(exc),
                    code="SSRF_BLOCKED",
                    steps=[
                        step1,
                        step2,
                        ProbeStep(
                            step=3,
                            name="Auth & Discovery",
                            status="failed",
                            detail=redact_text(str(exc)),
                        ),
                    ],
                )
            except (TimeoutError, httpx.TimeoutException) as exc:
                self._fail_probe(
                    504,
                    title="Discovery timed out",
                    reason="Reading the service metadata took longer than 5 seconds.",
                    fix="Check server responsiveness and try again.",
                    technical=str(exc) or "Timeout",
                    code="TIMEOUT",
                    steps=[
                        step1,
                        step2,
                        ProbeStep(
                            step=3, name="Auth & Discovery", status="failed", detail="Timed out."
                        ),
                    ],
                )
            except httpx.HTTPStatusError as exc:
                sc = exc.response.status_code
                if sc in {401, 403}:
                    _raise_auth_failure(sc, step2_detail=step2_detail, technical=str(exc))
                self._fail_probe(
                    502,
                    title="Service returned an error",
                    reason=f"We could not read metadata because the server returned HTTP {sc}.",
                    fix="Verify the endpoint URL and service health.",
                    technical=str(exc),
                    code="UPSTREAM_ERROR",
                    steps=[
                        step1,
                        step2,
                        ProbeStep(
                            step=3, name="Auth & Discovery", status="failed", detail=f"HTTP {sc}"
                        ),
                    ],
                )
            except httpx.ConnectError as exc:
                self._fail_probe(
                    502,
                    title="Unable to reach server",
                    reason="We couldn't establish a connection to that address.",
                    fix="Check the server URL, port, and network connectivity.",
                    technical=str(exc),
                    code="CONNECTION_FAILED",
                    steps=[
                        step1,
                        step2,
                        ProbeStep(
                            step=3,
                            name="Auth & Discovery",
                            status="failed",
                            detail=redact_text(str(exc)),
                        ),
                    ],
                )
            except ConnectionProbeError:
                raise
            except Exception as exc:
                html_seen = any(
                    r.status_code == 200 and self._is_html_login_response(r) for r in last_responses
                )
                if html_seen:
                    _raise_auth_failure(
                        401,
                        step2_detail=step2_detail,
                        technical=f"HTML login page returned during discovery: {exc}",
                        title="Sign-in page detected",
                    )
                self._fail_probe(
                    502,
                    title="Could not read service metadata",
                    reason=(
                        "The server responded, but its metadata format was invalid or incomplete."
                    ),
                    fix="Confirm the URL points to a valid API metadata endpoint.",
                    technical=str(exc),
                    code="DISCOVERY_FAILED",
                    steps=[
                        step1,
                        step2,
                        ProbeStep(
                            step=3,
                            name="Auth & Discovery",
                            status="failed",
                            detail=redact_text(str(exc)),
                        ),
                    ],
                )
            finally:
                if extra_discovery_client is not None:
                    with contextlib.suppress(Exception):
                        await extra_discovery_client.aclose()
                if not probe_succeeded or not req.register_on_success:
                    if prev_req is None:
                        self._connections.pop(conn_id, None)
                    else:
                        self._connections[conn_id] = prev_req

            if req.register_on_success:
                self._connections[conn_id] = temp_req
                self._conn_session[conn_id] = session_id
                self._injected_connectors.pop(conn_id, None)
                self._catalog_cache[conn_id] = catalog
                self._sync_mirroring_exports(conn_id, catalog)

            entities = [
                self._to_entity_list_item(ent)
                for _, ent in sorted(catalog.entities.items())
            ]
            step3 = ProbeStep(
                step=3,
                name="Auth & Discovery",
                status="passed",
                detail=f"Discovered {len(entities)} table(s)/object(s).",
            )
            summary = ConnectionSummary(
                conn_id=conn_id,
                protocol=reg_protocol,
                endpoint_url=redact_url(resolved_endpoint_url),
                auth_profile=req.auth_profile,
                profile_template=req.profile_template,
                allow_private_network=req.allow_private_network,
            )
            return ProbeConnectionResponse(
                status="connected",
                conn_id=conn_id,
                detected_protocol=detected_protocol,
                endpoint_url=redact_url(resolved_endpoint_url),
                steps=[step1, step2, step3],
                entity_count=len(entities),
                total_rows=None,
                entities=entities,
                summary=summary,
            )
        finally:
            await probe_client.aclose()
            await probe_token_client.aclose()

    def close(self) -> None:
        for task in list(self._background_tasks.values()):
            if not task.done():
                task.cancel()
        self._background_tasks.clear()
        self._active_runs.clear()
        for rid in list(self._run_configs.keys()):
            cleanup_run_stage_db(rid, self.settings)
        with contextlib.suppress(Exception):
            self.runner.close()
        for pooled in list(self._pooled_connectors.values()):
            self._close_connector_sync(pooled)
        self._pooled_connectors.clear()
        self._preview_sample_cache.clear()
        for fc in self._file_connectors.values():
            fc.close()
        for ec in self._export_connectors.values():
            ec.close()
        for sdir in self._sqlite_staging_dirs.values():
            shutil.rmtree(sdir, ignore_errors=True)
        self._sqlite_staging_dirs.clear()
        self.broker.close()
        with contextlib.suppress(Exception):
            self.state.checkpoint_wal()
        self.state.close()
