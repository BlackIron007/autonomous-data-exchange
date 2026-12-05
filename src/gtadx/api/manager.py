"""Control plane manager coordinating ConnectionBroker, Discovery, AI Mapper, and Runner."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any, Literal

import httpx
import pyarrow as pa

from gtadx.api.models import (
    AddFieldRequest,
    AddFieldResponse,
    ApplyRuleRequest,
    ApplyRuleResponse,
    CompileMappingRequest,
    ConnectionSummary,
    CreateVirtualEntityRequest,
    EntityListItem,
    MappingPreviewRequest,
    MappingPreviewResponse,
    PaginatedEntitiesResponse,
    PromoteFKRequest,
    PromoteFKResponse,
    RegisterConnectionRequest,
    RemoveRuleResponse,
    RuleCompilePreviewRequest,
    RuleCompilePreviewResponse,
    UpdateMappingRequest,
    UpdateMappingResponse,
)
from gtadx.auth.broker import ConnectionBroker
from gtadx.auth.vault import (
    EncryptedEnvelopeVault,
    KeyringVault,
    SecretReferenceResolver,
    SecretVault,
)
from gtadx.connectors.base import ProtocolConnector, WriteOperationResult
from gtadx.connectors.file_upload import FileUploadConnector, FileUploadOptions
from gtadx.connectors.graphql import GraphQLConnector
from gtadx.connectors.odata import ODataConnector
from gtadx.connectors.openapi import OpenAPIConnector
from gtadx.connectors.sql import SQLConnector
from gtadx.connectors.yaml_spec import YAMLConnectorSpec, YAMLSpecConnector
from gtadx.engine.certificate import AuditCertificate, AuditCertificateGenerator
from gtadx.engine.events import EventBus, RunEvent
from gtadx.engine.runner import MigrationResult, MigrationRunner, build_schema_gate_artifact
from gtadx.engine.self_heal import SelfHealPlan
from gtadx.engine.state import RecordStatus, StateStore
from gtadx.engine.transform import build_field_projection_sql
from gtadx.hitl.gates import GateName, RunState, compute_artifact_hash
from gtadx.hygiene.normalize import cleanse_table
from gtadx.hygiene.rule_compiler import (
    BusinessRuleCompiler,
    BusinessRuleEngine,
    BusinessRuleSpec,
    validate_business_rule_sql,
)
from gtadx.preflight.blast_radius import BlastRadiusReport
from gtadx.preflight.sequence_guard import SequenceGuard
from gtadx.profiles.loader import load_yaml_profile_spec
from gtadx.schema.ai_mapper import AIMetadataCompiler, CompiledMappingProposal
from gtadx.schema.ddl_export import generate_target_field_snippets
from gtadx.schema.fk_forensics import ProposedForeignKeyEdge, RelationshipForensicsAnalyzer
from gtadx.schema.ir import EntitySchema, FieldSchema, ForeignKeyEdge, MappingSpec, SchemaCatalog
from gtadx.schema.llm_provider import LLMConfig, UniversalLLMClient
from gtadx.security.redactor import redact_url
from gtadx.security.ssrf import validate_url


class RunConflictError(RuntimeError):
    """Raised when a concurrent resume/run request hits an already-executing run_id."""


class DuplicateSchemaError(RuntimeError):
    """Raised when a user adds a virtual entity or custom field that already exists."""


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

    async def discover_schema(self) -> SchemaCatalog:
        base = await self._inner.discover_schema()
        merged = base.model_copy(deep=True)
        for ent_name, ent in self._custom_entities.items():
            if ent_name not in merged.entities:
                merged.entities[ent_name] = ent.model_copy(deep=True)
        for ent_name, added_fields in self._custom_fields.items():
            ent = merged.entities.get(ent_name)
            if ent is None:
                continue
            existing = {f.name for f in ent.fields}
            for fld in added_fields:
                if fld.name not in existing:
                    ent.fields.append(fld.model_copy(deep=True))
                    if fld.is_external_id and not ent.external_id_field:
                        ent.external_id_field = fld.name
                    if fld.is_primary_key:
                        ent.primary_key = fld.name
        for ent_name, added_fks in self._custom_fks.items():
            ent = merged.entities.get(ent_name)
            if ent is None:
                continue
            existing_edges = {
                (fk.source_entity, fk.source_field, fk.target_entity, fk.target_field)
                for fk in ent.foreign_keys
            }
            for fk in added_fks:
                key = (fk.source_entity, fk.source_field, fk.target_entity, fk.target_field)
                if key not in existing_edges:
                    ent.foreign_keys.append(fk.model_copy(deep=True))
                    existing_edges.add(key)
        return merged

    async def inspect_side_effects(self):
        return await self._inner.inspect_side_effects()

    def read_batches(self, entity: str, *, batch_size: int = 1000) -> AsyncIterator[pa.Table]:
        return self._inner.read_batches(entity, batch_size=batch_size)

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
        target_id: str,
        patch_fields: dict[str, Any] | None = None,
    ) -> None:
        await self._inner.compensate(
            entity, action=action, target_id=target_id, patch_fields=patch_fields
        )

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)


class StaleArtifactHashError(RuntimeError):
    """Raised when an operator submits an HITL approval for a superseded artifact hash."""

    def __init__(self, expected_hash: str, latest_hash: str) -> None:
        self.expected_hash = expected_hash
        self.latest_hash = latest_hash
        super().__init__(
            f"Stale artifact hash: expected={expected_hash[:12]}..., "
            f"latest={latest_hash[:12]}..."
        )


class ControlPlaneManager:
    """Thread/async-safe orchestrator backing the FastAPI + WebSocket control plane."""

    def __init__(
        self,
        *,
        state_db_path: Path | str = ":memory:",
        vault: SecretVault | None = None,
        compiler: AIMetadataCompiler | None = None,
        transport_override: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self.state = StateStore(state_db_path)
        self.event_bus = EventBus()
        self.runner = MigrationRunner(self.state, event_bus=self.event_bus)
        self.cert_gen = AuditCertificateGenerator()
        self._transport_override = transport_override

        resolved_vault: SecretVault
        if vault is not None:
            resolved_vault = vault
        elif isinstance(state_db_path, Path):
            resolved_vault = EncryptedEnvelopeVault(
                state_db_path.parent / "vault.enc",
                master_key="gtadx-local-dev-vault",
            )
        else:
            resolved_vault = KeyringVault()

        self.broker = ConnectionBroker(resolved_vault, session_db_path=state_db_path)
        self.secret_resolver = SecretReferenceResolver(resolved_vault)
        self.llm_config = LLMConfig.from_env()
        self.llm_client = UniversalLLMClient(
            config=self.llm_config,
            secret_resolver=self.secret_resolver,
            inner_transport=self._transport_override,
        )
        self._compiler_overridden = compiler is not None
        self.compiler = compiler or AIMetadataCompiler(llm_client=self.llm_client)

        self._connections: dict[str, RegisterConnectionRequest] = {}
        self._injected_connectors: dict[str, ProtocolConnector] = {}
        self._file_connectors: dict[str, FileUploadConnector] = {}
        self._custom_entities: dict[str, dict[str, EntitySchema]] = {}
        self._custom_fields: dict[str, dict[str, list[FieldSchema]]] = {}
        self._custom_fks: dict[str, dict[str, list[ForeignKeyEdge]]] = {}
        self._mappings: dict[str, MappingSpec] = {}
        self._catalog_cache: dict[str, SchemaCatalog] = {}
        self._run_configs: dict[str, dict[str, Any]] = {}
        self._run_locks: dict[str, asyncio.Lock] = {}
        self._active_runs: set[str] = set()
        self.forensics = RelationshipForensicsAnalyzer()
        self.rule_compiler = BusinessRuleCompiler(llm_client=self.llm_client)
        self.rule_engine = BusinessRuleEngine()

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
    ) -> ConnectionSummary:
        """Register an already-instantiated connector (useful for tests or MCP sessions)."""
        self._injected_connectors[conn_id] = connector
        self._connections[conn_id] = RegisterConnectionRequest(
            conn_id=conn_id,
            protocol="openapi3",
            endpoint_url=summary.endpoint_url,
            auth_profile=summary.auth_profile,
            allow_private_network=summary.allow_private_network,
        )
        self._catalog_cache.pop(conn_id, None)
        return summary

    def register_connection(self, req: RegisterConnectionRequest) -> ConnectionSummary:
        """Validate SSRF rules on HTTP endpoints and register a connection profile."""
        if req.protocol not in {"sql", "file_upload"}:
            validate_url(req.endpoint_url, allow_private_network=req.allow_private_network)
        self._connections[req.conn_id] = req
        self._injected_connectors.pop(req.conn_id, None)
        old_file = self._file_connectors.pop(req.conn_id, None)
        if old_file is not None:
            old_file.close()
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

    def register_file_upload(
        self,
        *,
        conn_id: str,
        filename: str,
        payload: bytes,
        options: FileUploadOptions | None = None,
    ) -> ConnectionSummary:
        """Stage uploaded Excel/CSV/Parquet bytes into an ephemeral ZDR DuckDB connector."""
        old_file = self._file_connectors.pop(conn_id, None)
        if old_file is not None:
            old_file.close()
        opts = options or FileUploadOptions()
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
            sync_mode=opts.sync_mode,
            watermark_column=opts.watermark_column,
        )
        self._catalog_cache.pop(conn_id, None)
        return ConnectionSummary(
            conn_id=conn_id,
            protocol="file_upload",
            endpoint_url=f"upload://{filename}",
            sync_mode=opts.sync_mode,
            watermark_column=opts.watermark_column,
            upload_diagnostics=connector.diagnostics(),
        )

    def list_connections(self) -> list[ConnectionSummary]:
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
        ]

    def _wrap_overlays(self, conn_id: str, conn: ProtocolConnector) -> ProtocolConnector:
        custom_ents = self._custom_entities.get(conn_id, {})
        custom_flds = self._custom_fields.get(conn_id, {})
        custom_fks = self._custom_fks.get(conn_id, {})
        if not custom_ents and not custom_flds and not custom_fks:
            return conn
        return _OverlayConnectorProxy(conn, custom_ents, custom_flds, custom_fks)

    def build_connector(self, conn_id: str) -> ProtocolConnector:
        """Instantiate the protocol connector for conn_id on demand (with custom overlays)."""
        if conn_id in self._injected_connectors:
            return self._wrap_overlays(conn_id, self._injected_connectors[conn_id])
        req = self._connections.get(conn_id)
        if req is None:
            raise KeyError(f"Unknown connection id: {conn_id!r}")

        conn: ProtocolConnector
        if req.protocol == "sql":
            db_uri = req.endpoint_url
            if req.auth_profile:
                cred = self.broker.vault.get(req.auth_profile)
                if cred and cred.db_uri:
                    db_uri = cred.db_uri
            conn = SQLConnector(db_uri, system_name=conn_id)
        elif req.protocol == "openapi3":
            conn = OpenAPIConnector(
                req.endpoint_url,
                system_name=conn_id,
                allow_private_network=req.allow_private_network,
                auth_profile=req.auth_profile,
                broker=self.broker,
                inner_transport=self._transport_override,
            )
        elif req.protocol == "odata":
            conn = ODataConnector(
                req.endpoint_url,
                system_name=conn_id,
                allow_private_network=req.allow_private_network,
                auth_profile=req.auth_profile,
                broker=self.broker,
                inner_transport=self._transport_override,
            )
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
        elif req.protocol == "yaml_profile":
            if not req.profile_template:
                raise ValueError("yaml_profile connection requires profile_template")
            spec = load_yaml_profile_spec(
                req.profile_template,
                base_url=req.endpoint_url,
                auth_profile=req.auth_profile,
                api_version=req.api_version,
                allow_private_network=req.allow_private_network,
                extra_vars=req.extra_vars,
            )
            conn = YAMLSpecConnector(
                spec,
                broker=self.broker,
                inner_transport=self._transport_override,
            )
        elif req.protocol == "yaml_spec":
            if not req.yaml_spec_text:
                raise ValueError("yaml_spec connection requires yaml_spec_text")
            spec = YAMLConnectorSpec.from_yaml(req.yaml_spec_text)
            conn = YAMLSpecConnector(
                spec,
                broker=self.broker,
                inner_transport=self._transport_override,
            )
        else:
            raise ValueError(f"Unsupported protocol: {req.protocol!r}")
        return self._wrap_overlays(conn_id, conn)

    async def get_catalog(self, conn_id: str) -> SchemaCatalog:
        if conn_id not in self._catalog_cache:
            conn = self.build_connector(conn_id)
            self._catalog_cache[conn_id] = await conn.discover_schema()
        return self._catalog_cache[conn_id]

    async def list_entities(
        self,
        conn_id: str,
        *,
        search: str = "",
        limit: int = 50,
        offset: int = 0,
    ) -> PaginatedEntitiesResponse:
        catalog = await self.get_catalog(conn_id)
        needle = search.strip().lower()
        matching = [
            ent
            for name, ent in sorted(catalog.entities.items())
            if not needle or needle in name.lower()
        ]
        sliced = matching[offset : offset + limit]
        return PaginatedEntitiesResponse(
            conn_id=conn_id,
            total=len(matching),
            limit=limit,
            offset=offset,
            entities=[
                EntityListItem(
                    name=ent.name,
                    primary_key=ent.primary_key,
                    field_count=len(ent.fields),
                    fk_count=len(ent.foreign_keys),
                    side_effect_count=len(ent.side_effects),
                )
                for ent in sliced
            ],
        )

    async def get_entity_detail(self, conn_id: str, entity_name: str) -> EntitySchema:
        catalog = await self.get_catalog(conn_id)
        ent = catalog.entities.get(entity_name)
        if ent is None:
            raise KeyError(f"Entity {entity_name!r} not found on connection {conn_id!r}")
        return ent

    async def compile_mapping(self, req: CompileMappingRequest) -> CompiledMappingProposal:
        src_ent = await self.get_entity_detail(req.source_conn_id, req.source_entity)
        tgt_ent = await self.get_entity_detail(req.target_conn_id, req.target_entity)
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
        samples = {req.source_entity: req.sample_rows} if req.sample_rows else {}
        return await self.compiler.compile_mapping(
            source_catalog=src_sub,
            target_catalog=tgt_sub,
            sample_rows_by_entity=samples,
        )

    async def start_or_resume_run(
        self,
        *,
        run_id: str,
        source_conn_id: str,
        target_conn_id: str,
        mapping: MappingSpec,
        auto_approve: bool = False,
    ) -> MigrationResult:
        if run_id in self._active_runs:
            raise RunConflictError(f"Run {run_id!r} is already executing")
        lock = self._lock_for_run(run_id)
        if lock.locked():
            raise RunConflictError(f"Run {run_id!r} is already executing")

        async with lock:
            self._active_runs.add(run_id)
            self._run_configs[run_id] = {
                "source_conn_id": source_conn_id,
                "target_conn_id": target_conn_id,
                "mapping": mapping,
            }
            try:
                source = self.build_connector(source_conn_id)
                target = self.build_connector(target_conn_id)
                return await self.runner.run(
                    source=source,
                    target=target,
                    mapping=mapping,
                    run_id=run_id,
                    auto_approve=auto_approve,
                )
            finally:
                self._active_runs.discard(run_id)

    async def resume_existing_run(
        self, run_id: str, *, auto_approve: bool = False
    ) -> MigrationResult:
        cfg = self._run_configs.get(run_id)
        if cfg is None:
            raise KeyError(f"Unknown run configuration for run_id={run_id!r}")
        return await self.start_or_resume_run(
            run_id=run_id,
            source_conn_id=cfg["source_conn_id"],
            target_conn_id=cfg["target_conn_id"],
            mapping=cfg["mapping"],
            auto_approve=auto_approve,
        )

    def approve_gate(
        self,
        *,
        run_id: str,
        gate: GateName,
        approver: str,
        expected_artifact_hash: str | None = None,
        policy_overrides: dict[str, Any] | None = None,
        notes: str = "",
    ) -> None:
        if expected_artifact_hash is not None:
            artifact = self.runner.ledger.get_gate_artifact(run_id, gate)
            if artifact is None:
                raise KeyError(
                    f"No pending artifact found for run={run_id!r}, gate={gate.value!r}"
                )
            if artifact["artifact_hash"] != expected_artifact_hash:
                raise StaleArtifactHashError(
                    expected_artifact_hash, artifact["artifact_hash"]
                )
        self.runner.approve_gate(
            run_id=run_id,
            gate=gate,
            approver=approver,
            policy_overrides=policy_overrides,
            notes=notes,
        )

    def list_runs(self) -> list[dict[str, Any]]:
        return self.state.list_runs()

    def get_gate_artifact(self, run_id: str, gate: GateName) -> dict[str, Any]:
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

    def get_quarantine_records(self, run_id: str) -> dict[str, Any]:
        if self.state.get_run_state(run_id) is None:
            raise KeyError(f"Unknown run_id={run_id!r}")
        records = self.state.list_record_states(run_id)
        quarantined = [
            r for r in records if r["status"] == RecordStatus.QUARANTINED.value
        ]
        blocked = [
            r for r in records if r["status"] == RecordStatus.BLOCKED_ON_PARENT.value
        ]
        return {
            "run_id": run_id,
            "quarantined": quarantined,
            "blocked_on_parent": blocked,
        }

    def get_rollback_preflight(self, run_id: str) -> dict[str, Any]:
        if self.state.get_run_state(run_id) is None:
            raise KeyError(f"Unknown run_id={run_id!r}")
        blast_artifact = self.runner.ledger.get_gate_artifact(
            run_id, GateName.EXECUTION_APPROVAL
        )
        seq_warnings: list[str] = []
        if blast_artifact is not None:
            report = BlastRadiusReport.model_validate(blast_artifact["payload"])
            seq_warnings = SequenceGuard.rollback_sequence_warnings(report.sequence_findings)
        wal_entries = self.state.get_applied_wal_reverse(run_id)
        return {
            "run_id": run_id,
            "applied_wal_count": len(wal_entries),
            "sequence_gap_warnings": seq_warnings,
            "requires_sequence_confirmation": len(seq_warnings) > 0,
        }

    def get_run_summary(self, run_id: str) -> dict[str, Any]:
        state = self.state.get_run_state(run_id)
        if state is None:
            raise KeyError(f"Unknown run_id={run_id!r}")
        return {
            "run_id": run_id,
            "state": state.value,
            "record_counts": self.state.count_record_statuses(run_id),
            "decisions": [
                d.model_dump(mode="json") for d in self.runner.ledger.list_decisions(run_id)
            ],
            "reconciliation": self.runner.ledger.get_reconciliation_report(run_id),
        }

    def list_run_events(self, run_id: str, *, since_seq: int = 0) -> list[RunEvent]:
        return self.state.list_events(run_id, since_seq=since_seq)

    async def propose_self_heal(self, run_id: str) -> SelfHealPlan:
        cfg = self._run_configs.get(run_id)
        if cfg is None:
            raise KeyError(f"Unknown run_id={run_id!r}")
        target_catalog = await self.get_catalog(cfg["target_conn_id"])
        return await self.runner.propose_self_heal(
            run_id=run_id,
            target_catalog=target_catalog,
            mapping=cfg["mapping"],
        )

    async def apply_self_heal(self, run_id: str, *, auto_approve: bool = False) -> dict[str, int]:
        cfg = self._run_configs.get(run_id)
        if cfg is None:
            raise KeyError(f"Unknown run_id={run_id!r}")
        target = self.build_connector(cfg["target_conn_id"])
        target_catalog = await self.get_catalog(cfg["target_conn_id"])
        return await self.runner.apply_self_heal(
            run_id=run_id,
            target=target,
            target_catalog=target_catalog,
            mapping=cfg["mapping"],
            auto_approve=auto_approve,
        )

    async def rollback_run(
        self, run_id: str, *, confirm_sequence_gaps: bool = False
    ) -> MigrationResult:
        cfg = self._run_configs.get(run_id)
        if cfg is None:
            raise KeyError(f"Unknown run_id={run_id!r}")
        target = self.build_connector(cfg["target_conn_id"])
        return await self.runner.rollback(
            run_id=run_id,
            target=target,
            mapping=cfg["mapping"],
            confirm_sequence_gaps=confirm_sequence_gaps,
        )

    def generate_certificate(self, run_id: str) -> tuple[AuditCertificate, str]:
        cert = self.cert_gen.generate(
            run_id=run_id,
            state_store=self.state,
            ledger=self.runner.ledger,
        )
        html_doc = self.cert_gen.render_html(cert)
        return cert, html_doc

    def get_run_state(self, run_id: str) -> RunState | None:
        return self.state.get_run_state(run_id)

    def get_ai_health_status(self) -> dict[str, str]:
        """Return strictly non-secret AI capability mode without exposing keys or vault refs."""
        secret, _ = self.llm_client.resolve_secret()
        is_metadata_ai = self.llm_config.provider != "deterministic" and (
            bool(secret) or self.llm_config.provider in {"ollama", "vllm"}
        )
        return {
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
        source_catalog = await self.get_catalog(cfg["source_conn_id"])
        target_catalog = await self.get_catalog(cfg["target_conn_id"])
        mapping: MappingSpec = cfg["mapping"]
        target_conn = self.build_connector(cfg["target_conn_id"])
        target_entities = [em.target_entity for em in mapping.entities]
        plan = self.runner.planner.build_plan(
            target_catalog,
            target_entities,
            supports_atomic_graph=bool(getattr(target_conn, "supports_atomic_graph", False)),
        )
        schema_artifact = build_schema_gate_artifact(
            source_catalog, target_catalog, mapping, plan
        )
        new_hash = compute_artifact_hash(schema_artifact)
        self.runner.ledger.save_gate_artifact(
            run_id=run_id,
            gate=GateName.SCHEMA_APPROVAL,
            artifact_hash=new_hash,
            artifact_payload=schema_artifact,
        )
        return new_hash

    async def add_virtual_entity(
        self, conn_id: str, req: CreateVirtualEntityRequest
    ) -> EntitySchema:
        catalog = await self.get_catalog(conn_id)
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
        self, conn_id: str, entity_name: str, req: AddFieldRequest
    ) -> AddFieldResponse:
        ent = await self.get_entity_detail(conn_id, entity_name)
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
        updated_ent = await self.get_entity_detail(conn_id, entity_name)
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

    async def update_mapping(
        self, mapping_id: str, req: UpdateMappingRequest
    ) -> UpdateMappingResponse:
        for em in req.mapping.entities:
            seen_targets: set[str] = set()
            for fm in em.field_mappings:
                if fm.target_field in seen_targets:
                    raise ValueError(f"Duplicate target field mapping: {fm.target_field!r}")
                seen_targets.add(fm.target_field)
                build_field_projection_sql(fm)

        self._mappings[mapping_id] = req.mapping
        new_hash: str | None = None
        if req.run_id and req.run_id in self._run_configs:
            self._run_configs[req.run_id]["mapping"] = req.mapping
            new_hash = await self._rehash_gate1_for_run(req.run_id)
        return UpdateMappingResponse(
            mapping_id=mapping_id,
            mapping=req.mapping,
            gate1_artifact_hash=new_hash,
        )

    async def preview_mapping(self, req: MappingPreviewRequest) -> MappingPreviewResponse:
        src_ent = await self.get_entity_detail(req.source_conn_id, req.entity_mapping.source_entity)
        tgt_ent = await self.get_entity_detail(req.target_conn_id, req.entity_mapping.target_entity)

        rows: list[dict[str, Any]]
        if req.sample_rows:
            rows = [dict(r) for r in req.sample_rows[:10]]
        elif req.source_conn_id in self._file_connectors:
            rows = self._file_connectors[req.source_conn_id].sample_rows(
                req.entity_mapping.source_entity, limit=10
            )
        else:
            src_conn = self.build_connector(req.source_conn_id)
            rows = []
            async for batch in src_conn.read_batches(
                req.entity_mapping.source_entity, batch_size=10
            ):
                rows.extend(batch.to_pylist())
                if len(rows) >= 10:
                    rows = rows[:10]
                    break

        if not rows:
            return MappingPreviewResponse(rows=[], warning_count=0, error_count=0)

        # Ensure any user-added source fields exist on sample dicts with default/None so SQL builds
        for fld in src_ent.fields:
            for r in rows:
                r.setdefault(fld.name, fld.default)

        src_table = pa.Table.from_pylist(rows)
        xray = self.runner.transformer.preview_transform(
            source_table=src_table,
            mapping=req.entity_mapping,
            target_schema=tgt_ent,
            limit=10,
            redact_pii=req.redact_pii,
        )
        return MappingPreviewResponse(
            rows=xray.rows,
            warning_count=xray.warning_count,
            error_count=xray.error_count,
            llm_tokens_at_runtime=xray.llm_tokens_at_runtime,
        )

    async def _sample_entity_table(
        self, conn_id: str, entity_name: str, *, limit: int = 5000
    ) -> pa.Table | None:
        if conn_id in self._file_connectors:
            rows = self._file_connectors[conn_id].sample_rows(entity_name, limit=limit)
            return pa.Table.from_pylist(rows) if rows else None
        conn = self.build_connector(conn_id)
        rows: list[dict[str, Any]] = []
        async for batch in conn.read_batches(entity_name, batch_size=min(limit, 1000)):
            rows.extend(batch.to_pylist())
            if len(rows) >= limit:
                rows = rows[:limit]
                break
        return pa.Table.from_pylist(rows) if rows else None

    async def analyze_forensics(
        self, conn_id: str, *, max_scan_rows: int = 5000
    ) -> list[ProposedForeignKeyEdge]:
        catalog = await self.get_catalog(conn_id)
        tables: dict[str, pa.Table] = {}
        for ent_name in catalog.entities:
            tbl = await self._sample_entity_table(conn_id, ent_name, limit=max_scan_rows)
            if tbl is not None and tbl.num_rows > 0:
                tables[ent_name] = tbl
        return self.forensics.analyze(catalog=catalog, tables_by_entity=tables)

    async def promote_foreign_key(
        self, conn_id: str, req: PromoteFKRequest
    ) -> PromoteFKResponse:
        src_ent = await self.get_entity_detail(conn_id, req.source_entity)
        tgt_ent = await self.get_entity_detail(conn_id, req.target_entity)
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
        updated_ent = await self.get_entity_detail(conn_id, req.source_entity)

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

    async def _rehash_gate2_for_run(self, run_id: str) -> str | None:
        cfg = self._run_configs.get(run_id)
        if cfg is None:
            return None
        artifact = self.runner.ledger.get_gate_artifact(run_id, GateName.HYGIENE_APPROVAL)
        if artifact is None:
            return None

        source_conn_id: str = cfg["source_conn_id"]
        mapping: MappingSpec = cfg["mapping"]
        source_catalog = await self.get_catalog(source_conn_id)
        raw_counts: dict[str, int] = {}
        excluded_counts: dict[str, int] = {}
        merged_counts: dict[str, int] = {}
        proposals = []

        for em in mapping.entities:
            src_name = em.source_entity
            src_schema = source_catalog.entities[src_name]
            raw_tbl = await self._sample_entity_table(source_conn_id, src_name, limit=50000)
            if raw_tbl is None:
                raw_counts[src_name] = 0
                excluded_counts[src_name] = 0
                merged_counts[src_name] = 0
                continue

            raw_counts[src_name] = raw_tbl.num_rows
            excl_cnt = 0
            if em.business_rules:
                rules = [BusinessRuleSpec.model_validate(r) for r in em.business_rules]
                raw_tbl, excl_cnt = self.rule_engine.apply_rules(table=raw_tbl, rules=rules)
            excluded_counts[src_name] = excl_cnt

            target_to_source = {fm.target_field: fm.source_field for fm in em.field_mappings}
            fuzzy_fields = [target_to_source.get(f, f) for f in em.fuzzy_match_fields]
            blocking = (
                target_to_source.get(em.fuzzy_blocking_key, em.fuzzy_blocking_key)
                if em.fuzzy_blocking_key
                else None
            )
            hints = {
                f.name: f.semantic_hint for f in src_schema.fields if f.semantic_hint is not None
            }
            cleansed = cleanse_table(
                raw_tbl,
                semantic_hints=hints,
                match_columns=fuzzy_fields or None,
            )
            dedup = self.runner.deduplicator.deduplicate(
                entity=src_name,
                table=cleansed,
                primary_key=src_schema.primary_key,
                fuzzy_fields=fuzzy_fields,
                blocking_field=blocking,
                threshold=em.fuzzy_threshold,
            )
            merged_counts[src_name] = dedup.input_row_count - dedup.output_row_count
            proposals.extend(dedup.proposals)

        hygiene_artifact = {
            "raw_counts": raw_counts,
            "excluded_by_rule": excluded_counts,
            "merged_duplicates": merged_counts,
            "applied_rules": {
                em.source_entity: em.business_rules
                for em in mapping.entities
                if em.business_rules
            },
            "proposals": [p.model_dump(mode="json") for p in proposals],
        }
        new_hash = compute_artifact_hash(hygiene_artifact)
        self.runner.ledger.save_gate_artifact(
            run_id=run_id,
            gate=GateName.HYGIENE_APPROVAL,
            artifact_hash=new_hash,
            artifact_payload=hygiene_artifact,
        )
        return new_hash

    async def compile_preview_rule(
        self, req: RuleCompilePreviewRequest
    ) -> RuleCompilePreviewResponse:
        schema = await self.get_entity_detail(req.source_conn_id, req.entity)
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

    async def apply_business_rule(self, req: ApplyRuleRequest) -> ApplyRuleResponse:
        cfg = self._run_configs.get(req.run_id)
        if cfg is None:
            raise KeyError(f"Unknown run_id={req.run_id!r}")
        source_conn_id = req.source_conn_id or cfg["source_conn_id"]
        schema = await self.get_entity_detail(source_conn_id, req.entity)
        if req.rule is not None:
            rule = req.rule
            validate_business_rule_sql(rule, schema)
        else:
            rule = await self.rule_compiler.compile(schema=schema, rule_text=req.rule_text)

        mapping: MappingSpec = cfg["mapping"]
        em = mapping.by_source(req.entity)
        if em is None:
            raise KeyError(f"Entity {req.entity!r} not in mapping for run_id={req.run_id!r}")
        em.business_rules = [
            r for r in em.business_rules if r.get("rule_id") != rule.rule_id
        ] + [rule.model_dump(mode="json")]

        gate2_hash = await self._rehash_gate2_for_run(req.run_id)
        active = [BusinessRuleSpec.model_validate(r) for r in em.business_rules]
        return ApplyRuleResponse(
            run_id=req.run_id,
            entity=req.entity,
            rule=rule,
            gate2_artifact_hash=gate2_hash,
            active_rules=active,
        )

    def list_run_rules(self, run_id: str) -> list[BusinessRuleSpec]:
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
        self, run_id: str, rule_id: str
    ) -> RemoveRuleResponse:
        cfg = self._run_configs.get(run_id)
        if cfg is None:
            raise KeyError(f"Unknown run_id={run_id!r}")
        mapping: MappingSpec = cfg["mapping"]
        removed = False
        for em in mapping.entities:
            before_len = len(em.business_rules)
            em.business_rules = [
                r for r in em.business_rules if r.get("rule_id") != rule_id
            ]
            if len(em.business_rules) != before_len:
                removed = True
        if not removed:
            raise KeyError(f"Unknown rule_id={rule_id!r} on run_id={run_id!r}")
        gate2_hash = await self._rehash_gate2_for_run(run_id)
        return RemoveRuleResponse(
            run_id=run_id,
            removed_rule_id=rule_id,
            gate2_artifact_hash=gate2_hash,
            remaining_rules=self.list_run_rules(run_id),
        )

    def close(self) -> None:
        for fc in self._file_connectors.values():
            fc.close()
        self.broker.close()
        self.state.close()
