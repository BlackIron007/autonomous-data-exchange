"""Control plane manager coordinating ConnectionBroker, Discovery, AI Mapper, and Runner."""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any

import httpx

from gtadx.api.models import (
    CompileMappingRequest,
    ConnectionSummary,
    EntityListItem,
    PaginatedEntitiesResponse,
    RegisterConnectionRequest,
)
from gtadx.auth.broker import ConnectionBroker
from gtadx.auth.vault import EncryptedEnvelopeVault, KeyringVault, SecretVault
from gtadx.connectors.base import ProtocolConnector
from gtadx.connectors.graphql import GraphQLConnector
from gtadx.connectors.odata import ODataConnector
from gtadx.connectors.openapi import OpenAPIConnector
from gtadx.connectors.sql import SQLConnector
from gtadx.connectors.yaml_spec import YAMLConnectorSpec, YAMLSpecConnector
from gtadx.engine.certificate import AuditCertificate, AuditCertificateGenerator
from gtadx.engine.events import EventBus, RunEvent
from gtadx.engine.runner import MigrationResult, MigrationRunner
from gtadx.engine.self_heal import SelfHealPlan
from gtadx.engine.state import RecordStatus, StateStore
from gtadx.hitl.gates import GateName, RunState
from gtadx.preflight.blast_radius import BlastRadiusReport
from gtadx.preflight.sequence_guard import SequenceGuard
from gtadx.profiles.loader import load_yaml_profile_spec
from gtadx.schema.ai_mapper import AIMetadataCompiler, CompiledMappingProposal
from gtadx.schema.ir import EntitySchema, MappingSpec, SchemaCatalog
from gtadx.security.redactor import redact_url
from gtadx.security.ssrf import validate_url


class RunConflictError(RuntimeError):
    """Raised when a concurrent resume/run request hits an already-executing run_id."""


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
        self.compiler = compiler or AIMetadataCompiler()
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
        self._connections: dict[str, RegisterConnectionRequest] = {}
        self._injected_connectors: dict[str, ProtocolConnector] = {}
        self._catalog_cache: dict[str, SchemaCatalog] = {}
        self._run_configs: dict[str, dict[str, Any]] = {}
        self._run_locks: dict[str, asyncio.Lock] = {}
        self._active_runs: set[str] = set()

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
        if req.protocol != "sql":
            validate_url(req.endpoint_url, allow_private_network=req.allow_private_network)
        self._connections[req.conn_id] = req
        self._injected_connectors.pop(req.conn_id, None)
        self._catalog_cache.pop(req.conn_id, None)
        return ConnectionSummary(
            conn_id=req.conn_id,
            protocol=req.protocol,
            endpoint_url=redact_url(req.endpoint_url),
            auth_profile=req.auth_profile,
            profile_template=req.profile_template,
            allow_private_network=req.allow_private_network,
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
            )
            for cid, req in sorted(self._connections.items())
        ]

    def build_connector(self, conn_id: str) -> ProtocolConnector:
        """Instantiate the protocol connector for conn_id on demand."""
        if conn_id in self._injected_connectors:
            return self._injected_connectors[conn_id]
        req = self._connections.get(conn_id)
        if req is None:
            raise KeyError(f"Unknown connection id: {conn_id!r}")

        if req.protocol == "sql":
            db_uri = req.endpoint_url
            if req.auth_profile:
                cred = self.broker.vault.get(req.auth_profile)
                if cred and cred.db_uri:
                    db_uri = cred.db_uri
            return SQLConnector(db_uri, system_name=conn_id)
        if req.protocol == "openapi3":
            return OpenAPIConnector(
                req.endpoint_url,
                system_name=conn_id,
                allow_private_network=req.allow_private_network,
                auth_profile=req.auth_profile,
                broker=self.broker,
                inner_transport=self._transport_override,
            )
        if req.protocol == "odata":
            return ODataConnector(
                req.endpoint_url,
                system_name=conn_id,
                allow_private_network=req.allow_private_network,
                auth_profile=req.auth_profile,
                broker=self.broker,
                inner_transport=self._transport_override,
            )
        if req.protocol == "graphql":
            return GraphQLConnector(
                req.endpoint_url,
                system_name=conn_id,
                sdl_text=req.sdl_text,
                allow_private_network=req.allow_private_network,
                auth_profile=req.auth_profile,
                broker=self.broker,
                inner_transport=self._transport_override,
            )
        if req.protocol == "yaml_profile":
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
            return YAMLSpecConnector(
                spec,
                broker=self.broker,
                inner_transport=self._transport_override,
            )
        if req.protocol == "yaml_spec":
            if not req.yaml_spec_text:
                raise ValueError("yaml_spec connection requires yaml_spec_text")
            spec = YAMLConnectorSpec.from_yaml(req.yaml_spec_text)
            return YAMLSpecConnector(
                spec,
                broker=self.broker,
                inner_transport=self._transport_override,
            )
        raise ValueError(f"Unsupported protocol: {req.protocol!r}")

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

    def close(self) -> None:
        self.broker.close()
        self.state.close()
