"""FastAPI + WebSocket Control Plane for GT-ADX."""

from __future__ import annotations

import os
import secrets
import uuid
from typing import Any, Literal

import httpx
from fastapi import (
    Depends,
    FastAPI,
    File,
    Form,
    Header,
    HTTPException,
    Query,
    UploadFile,
    WebSocket,
    WebSocketDisconnect,
)
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import HTMLResponse, JSONResponse, Response

from gtadx.api.manager import (
    ConnectionProbeError,
    ControlPlaneManager,
    DuplicateSchemaError,
    RunConflictError,
    StaleArtifactHashError,
)
from gtadx.api.models import (
    AddFieldRequest,
    AddFieldResponse,
    ApplyRuleRequest,
    ApplyRuleResponse,
    ApplySelfHealRequest,
    ApproveGateRequest,
    CompileMappingRequest,
    ConnectionSummary,
    CreateRunRequest,
    CreateVirtualEntityRequest,
    EntityDetailResponse,
    ForensicsResponse,
    MappingPreviewRequest,
    MappingPreviewResponse,
    MergeVetoRequest,
    MergeVetoResponse,
    PaginatedEntitiesResponse,
    PKCECompleteRequest,
    PKCEStartRequest,
    ProbeConnectionRequest,
    ProbeConnectionResponse,
    ProbeErrorDetail,
    PromoteFKRequest,
    PromoteFKResponse,
    RegisterConnectionRequest,
    RemoveRuleResponse,
    ResumeRunRequest,
    RollbackRequest,
    RuleCompilePreviewRequest,
    RuleCompilePreviewResponse,
    SafetyPreviewResponse,
    SFCliImportRequest,
    StaticAuthRequest,
    UpdateMappingRequest,
    UpdateMappingResponse,
)
from gtadx.connectors.file_upload import FileUploadOptions
from gtadx.hitl.gates import GateName
from gtadx.hygiene.rule_compiler import BusinessRuleSpec
from gtadx.profiles.loader import list_profiles
from gtadx.schema.ir import EntitySchema
from gtadx.security.redactor import redact_text
from gtadx.security.ssrf import SSRFBlockedError


def _verify_api_token(
    authorization: str | None = Header(default=None),
) -> None:
    expected = os.environ.get("GTADX_API_TOKEN", "").strip()
    if not expected:
        return
    if not authorization or not authorization.startswith("Bearer "):
        raise HTTPException(status_code=401, detail="Missing Bearer token")
    supplied = authorization.removeprefix("Bearer ").strip()
    if not secrets.compare_digest(supplied, expected):
        raise HTTPException(status_code=403, detail="Invalid GTADX_API_TOKEN")


def create_control_plane_app(
    manager: ControlPlaneManager | None = None,
    *,
    cors_origins: list[str] | None = None,
) -> FastAPI:
    """Create the decoupled GT-ADX FastAPI + WebSocket control plane application."""
    mgr = manager or ControlPlaneManager()
    app = FastAPI(title="GT-ADX Control Plane API", version="0.1.0")
    app.state.manager = mgr

    @app.exception_handler(ConnectionProbeError)
    async def _handle_probe_error(_request: Any, exc: ConnectionProbeError) -> JSONResponse:
        payload = exc.error_detail.model_dump(mode="json")
        return JSONResponse(
            status_code=exc.status_code,
            content={"detail": exc.error_detail.plain_english_reason, **payload},
        )

    origins = cors_origins or [
        o.strip()
        for o in os.environ.get(
            "GTADX_CORS_ORIGINS", "http://localhost:3000,http://127.0.0.1:3000"
        ).split(",")
        if o.strip()
    ]
    app.add_middleware(
        CORSMiddleware,
        allow_origins=origins,
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
    )

    auth_dep = [Depends(_verify_api_token)]

    @app.get("/health")
    async def health() -> dict[str, str]:
        return {"status": "ok", "service": "gt-adx", **mgr.get_ai_health_status()}

    @app.get("/profiles", dependencies=auth_dep)
    async def get_profiles() -> list[dict[str, str]]:
        return list_profiles()

    @app.post("/auth/static", dependencies=auth_dep)
    async def register_static_auth(req: StaticAuthRequest) -> dict[str, str]:
        rec = mgr.broker.register_static_profile(
            profile_name=req.profile_name,
            auth_type=req.auth_type,
            api_key=req.api_key,
            access_token=req.access_token,
            db_uri=req.db_uri,
            header_name=req.header_name,
            header_prefix=req.header_prefix,
        )
        return {"profile_name": rec.profile_name, "auth_type": rec.auth_type.value}

    @app.post("/auth/pkce/start", dependencies=auth_dep)
    async def start_pkce(req: PKCEStartRequest) -> dict[str, str]:
        sess = mgr.broker.start_pkce_session(
            profile_name=req.profile_name,
            auth_url=req.auth_url,
            token_url=req.token_url,
            client_id=req.client_id,
            redirect_uri=req.redirect_uri,
            scopes=req.scopes,
        )
        return {
            "session_id": sess.session_id,
            "authorization_url": sess.authorization_url,
            "state": sess.state,
            "expires_at_utc": sess.expires_at_utc,
        }

    @app.post("/auth/pkce/complete", dependencies=auth_dep)
    async def complete_pkce(req: PKCECompleteRequest) -> dict[str, str]:
        async with httpx.AsyncClient(timeout=30.0) as client:
            rec = await mgr.broker.complete_pkce_session(
                session_id=req.session_id,
                code=req.code,
                state=req.state,
                http_client=client,
            )
        return {"profile_name": rec.profile_name, "status": "COMPLETED"}

    @app.post("/auth/sf-cli-import", dependencies=auth_dep)
    async def import_sf_cli(req: SFCliImportRequest) -> dict[str, str]:
        try:
            rec = mgr.broker.import_sf_cli_session(
                profile_name=req.profile_name,
                sf_org_display_json=req.sf_org_display_json,
                api_version=req.api_version,
            )
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=redact_text(str(exc))) from exc
        return {
            "profile_name": rec.profile_name,
            "instance_url": rec.extra.get("instance_url", ""),
            "api_version": rec.extra.get("api_version", ""),
        }

    @app.post("/connections", response_model=ConnectionSummary, dependencies=auth_dep)
    async def create_connection(req: RegisterConnectionRequest) -> ConnectionSummary:
        try:
            summary = mgr.register_connection(req)
            if (
                req.protocol == "file_export"
                and req.target_mirror_conn_id
                and req.target_mirror_conn_id in mgr._connections
            ):
                summary = await mgr.configure_file_export_from_source(
                    req.conn_id,
                    req.target_mirror_conn_id,
                    export_format=req.export_format,
                )
            return summary
        except SSRFBlockedError as exc:
            err = ProbeErrorDetail(
                error_title="Connection blocked by security policy",
                plain_english_reason=(
                    "Private, local, or restricted network addresses are blocked by default."
                ),
                suggested_fix=(
                    "Use a public address or enable private network access for local servers."
                ),
                technical_detail=redact_text(str(exc)),
                code="SSRF_BLOCKED",
            )
            raise ConnectionProbeError(400, err) from exc
        except FileNotFoundError as exc:
            err = ProbeErrorDetail(
                error_title="Database file not found",
                plain_english_reason="We couldn't find a SQLite database file at that location.",
                suggested_fix="Check the file path and confirm the file exists on disk.",
                technical_detail=redact_text(str(exc)),
                code="SQLITE_FILE_NOT_FOUND",
            )
            raise ConnectionProbeError(400, err) from exc
        except ValueError as exc:
            err = ProbeErrorDetail(
                error_title="Invalid connection details",
                plain_english_reason=redact_text(str(exc)),
                suggested_fix="Review the connection settings and try again.",
                technical_detail=redact_text(str(exc)),
                code="INVALID_URI",
            )
            raise ConnectionProbeError(400, err) from exc

    @app.post("/connections/probe", response_model=ProbeConnectionResponse, dependencies=auth_dep)
    async def probe_connection(req: ProbeConnectionRequest) -> ProbeConnectionResponse:
        return await mgr.probe_connection(req)

    @app.get("/connections/{conn_id}/export", dependencies=auth_dep)
    async def export_connection(
        conn_id: str,
        format: Literal["xlsx", "csv"] = Query(default="xlsx"),
        entity: str | None = Query(default=None),
    ) -> Response:
        try:
            data, mime, fname = mgr.export_connection_data(conn_id, fmt=format, entity=entity)
            return Response(
                content=data,
                media_type=mime,
                headers={"Content-Disposition": f'attachment; filename="{fname}"'},
            )
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=redact_text(str(exc))) from exc

    @app.post("/connections/upload", response_model=ConnectionSummary, dependencies=auth_dep)
    async def upload_connection_file(
        file: UploadFile = File(...),
        conn_id: str = Form(default="file_source"),
        role: Literal["source", "target"] = Form(default="source"),
        header_row: int = Form(default=1),
        auto_detect_header: bool = Form(default=True),
        skip_footer_rows: int = Form(default=0),
        sync_mode: Literal["full", "incremental"] = Form(default="full"),
        watermark_column: str | None = Form(default=None),
    ) -> ConnectionSummary:
        payload = await file.read()
        fname = file.filename or "upload.csv"
        if fname.lower().endswith((".sqlite", ".sqlite3", ".db")):
            try:
                return await mgr.register_sqlite_upload(
                    conn_id=conn_id,
                    filename=fname,
                    payload=payload,
                    role=role,
                )
            except ValueError as exc:
                raise HTTPException(status_code=400, detail=redact_text(str(exc))) from exc

        opts = FileUploadOptions(
            header_row=max(1, header_row),
            auto_detect_header=auto_detect_header,
            skip_footer_rows=max(0, skip_footer_rows),
            sync_mode=sync_mode,
            watermark_column=watermark_column or None,
        )
        try:
            return mgr.register_file_upload(
                conn_id=conn_id,
                filename=fname,
                payload=payload,
                options=opts,
            )
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=redact_text(str(exc))) from exc

    @app.post("/connections/upload-sqlite", response_model=ConnectionSummary, dependencies=auth_dep)
    async def upload_sqlite_database(
        file: UploadFile = File(...),
        conn_id: str = Form(default="sqlite_upload"),
        role: Literal["source", "target"] = Form(default="source"),
    ) -> ConnectionSummary:
        payload = await file.read()
        try:
            return await mgr.register_sqlite_upload(
                conn_id=conn_id,
                filename=file.filename or "database.sqlite",
                payload=payload,
                role=role,
            )
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=redact_text(str(exc))) from exc

    @app.get("/connections", response_model=list[ConnectionSummary], dependencies=auth_dep)
    async def list_connections() -> list[ConnectionSummary]:
        return mgr.list_connections()

    @app.get(
        "/connections/{conn_id}/entities",
        response_model=PaginatedEntitiesResponse,
        dependencies=auth_dep,
    )
    async def list_connection_entities(
        conn_id: str,
        search: str = Query(default=""),
        limit: int = Query(default=50, ge=1, le=200),
        offset: int = Query(default=0, ge=0),
    ) -> PaginatedEntitiesResponse:
        try:
            return await mgr.list_entities(conn_id, search=search, limit=limit, offset=offset)
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc

    @app.get(
        "/connections/{conn_id}/entities/{entity_name}",
        response_model=EntityDetailResponse,
        dependencies=auth_dep,
    )
    async def get_connection_entity(conn_id: str, entity_name: str) -> EntityDetailResponse:
        try:
            ent = await mgr.get_entity_detail(conn_id, entity_name)
            return EntityDetailResponse(conn_id=conn_id, entity=ent)
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc

    @app.post(
        "/connections/{conn_id}/entities",
        response_model=EntitySchema,
        dependencies=auth_dep,
    )
    async def create_virtual_entity(conn_id: str, req: CreateVirtualEntityRequest) -> EntitySchema:
        try:
            return await mgr.add_virtual_entity(conn_id, req)
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except DuplicateSchemaError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc

    @app.post(
        "/connections/{conn_id}/entities/{entity_name}/fields",
        response_model=AddFieldResponse,
        dependencies=auth_dep,
    )
    async def add_connection_entity_field(
        conn_id: str, entity_name: str, req: AddFieldRequest
    ) -> AddFieldResponse:
        try:
            return await mgr.add_entity_field(conn_id, entity_name, req)
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except DuplicateSchemaError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc

    @app.post(
        "/connections/{conn_id}/forensics",
        response_model=ForensicsResponse,
        dependencies=auth_dep,
    )
    async def analyze_connection_forensics(conn_id: str) -> ForensicsResponse:
        try:
            proposals, note, sampled, skipped = await mgr.run_relationship_forensics(conn_id)
            return ForensicsResponse(
                conn_id=conn_id,
                proposals=proposals,
                note=note,
                sampled_entities=sampled,
                skipped_entities=skipped,
            )
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc

    @app.post(
        "/connections/{conn_id}/forensics/promote",
        response_model=PromoteFKResponse,
        dependencies=auth_dep,
    )
    async def promote_connection_fk(conn_id: str, req: PromoteFKRequest) -> PromoteFKResponse:
        try:
            return await mgr.promote_foreign_key(conn_id, req)
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc

    @app.post(
        "/rules/compile-preview",
        response_model=RuleCompilePreviewResponse,
        dependencies=auth_dep,
    )
    async def compile_preview_business_rule(
        req: RuleCompilePreviewRequest,
    ) -> RuleCompilePreviewResponse:
        try:
            return await mgr.compile_preview_rule(req)
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except (ValueError, SSRFBlockedError) as exc:
            raise HTTPException(status_code=400, detail=redact_text(str(exc))) from exc

    @app.post("/rules/apply", response_model=ApplyRuleResponse, dependencies=auth_dep)
    async def apply_business_rule(req: ApplyRuleRequest) -> ApplyRuleResponse:
        try:
            return await mgr.apply_business_rule(req)
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except (ValueError, SSRFBlockedError) as exc:
            raise HTTPException(status_code=400, detail=redact_text(str(exc))) from exc

    @app.get(
        "/runs/{run_id}/rules",
        response_model=list[BusinessRuleSpec],
        dependencies=auth_dep,
    )
    async def get_run_rules(run_id: str) -> list[BusinessRuleSpec]:
        try:
            return mgr.list_run_rules(run_id)
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc

    @app.delete(
        "/runs/{run_id}/rules/{rule_id}",
        response_model=RemoveRuleResponse,
        dependencies=auth_dep,
    )
    async def delete_run_rule(run_id: str, rule_id: str) -> RemoveRuleResponse:
        try:
            return await mgr.remove_business_rule(run_id, rule_id)
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc

    @app.put(
        "/runs/{run_id}/merge-vetoes",
        response_model=MergeVetoResponse,
        dependencies=auth_dep,
    )
    async def update_run_merge_vetoes(
        run_id: str, req: MergeVetoRequest
    ) -> MergeVetoResponse:
        try:
            return await mgr.update_merge_vetoes(run_id, req.excluded_cluster_ids)
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc

    @app.post("/mappings/compile", dependencies=auth_dep)
    async def compile_mapping(req: CompileMappingRequest) -> dict[str, Any]:
        try:
            compiled = await mgr.compile_mapping(req)
            return compiled.model_dump(mode="json")
        except (KeyError, ValueError) as exc:
            raise HTTPException(status_code=400, detail=redact_text(str(exc))) from exc

    @app.put("/mappings/{mapping_id}", response_model=UpdateMappingResponse, dependencies=auth_dep)
    async def update_mapping(mapping_id: str, req: UpdateMappingRequest) -> UpdateMappingResponse:
        try:
            return await mgr.update_mapping(mapping_id, req)
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=redact_text(str(exc))) from exc

    @app.post("/mappings/preview", response_model=MappingPreviewResponse, dependencies=auth_dep)
    async def preview_mapping(req: MappingPreviewRequest) -> MappingPreviewResponse:
        try:
            return await mgr.preview_mapping(req)
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=redact_text(str(exc))) from exc

    @app.post("/runs", dependencies=auth_dep)
    async def create_and_start_run(req: CreateRunRequest) -> dict[str, Any]:
        run_id = req.run_id or f"run-{uuid.uuid4().hex[:10]}"
        try:
            result = await mgr.start_or_resume_run(
                run_id=run_id,
                source_conn_id=req.source_conn_id,
                target_conn_id=req.target_conn_id,
                mapping=req.mapping,
                auto_approve=req.auto_approve,
            )
            return result.model_dump(mode="json")
        except RunConflictError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        except (KeyError, ValueError) as exc:
            raise HTTPException(status_code=400, detail=redact_text(str(exc))) from exc

    @app.get("/runs", dependencies=auth_dep)
    async def list_runs() -> list[dict[str, Any]]:
        return mgr.list_runs()

    @app.get("/runs/{run_id}", dependencies=auth_dep)
    async def get_run(run_id: str) -> dict[str, Any]:
        try:
            return mgr.get_run_summary(run_id)
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc

    @app.get("/runs/{run_id}/gates/{gate}", dependencies=auth_dep)
    async def get_run_gate(run_id: str, gate: GateName) -> dict[str, Any]:
        try:
            return mgr.get_gate_artifact(run_id, gate)
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc

    @app.get("/runs/{run_id}/quarantine", dependencies=auth_dep)
    async def get_run_quarantine(run_id: str) -> dict[str, Any]:
        try:
            return mgr.get_quarantine_records(run_id)
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc

    @app.get("/runs/{run_id}/rollback/preflight", dependencies=auth_dep)
    async def get_rollback_preflight(run_id: str) -> dict[str, Any]:
        try:
            return mgr.get_rollback_preflight(run_id)
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc

    @app.get(
        "/runs/{run_id}/safety-preview",
        response_model=SafetyPreviewResponse,
        dependencies=auth_dep,
    )
    async def get_safety_preview(run_id: str) -> SafetyPreviewResponse:
        try:
            return await mgr.get_safety_preview(run_id)
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc

    @app.get("/runs/{run_id}/events", dependencies=auth_dep)
    async def get_run_events(
        run_id: str, since_seq: int = Query(default=0, ge=0)
    ) -> list[dict[str, Any]]:
        return [e.model_dump(mode="json") for e in mgr.list_run_events(run_id, since_seq=since_seq)]

    @app.post("/runs/{run_id}/approve", dependencies=auth_dep)
    async def approve_gate(run_id: str, req: ApproveGateRequest) -> dict[str, str]:
        try:
            mgr.approve_gate(
                run_id=run_id,
                gate=req.gate,
                approver=req.approver,
                expected_artifact_hash=req.expected_artifact_hash,
                policy_overrides=req.policy_overrides,
                notes=req.notes,
            )
            return {"run_id": run_id, "gate": req.gate.value, "status": "APPROVED"}
        except StaleArtifactHashError as exc:
            raise HTTPException(
                status_code=409,
                detail={
                    "message": str(exc),
                    "expected_artifact_hash": exc.expected_hash,
                    "latest_artifact_hash": exc.latest_hash,
                },
            ) from exc
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc

    @app.post("/runs/{run_id}/resume", dependencies=auth_dep)
    async def resume_run(run_id: str, req: ResumeRunRequest) -> dict[str, Any]:
        try:
            result = await mgr.resume_existing_run(run_id, auto_approve=req.auto_approve)
            return result.model_dump(mode="json")
        except RunConflictError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc

    @app.post("/runs/{run_id}/self-heal/propose", dependencies=auth_dep)
    async def propose_self_heal(run_id: str) -> dict[str, Any]:
        try:
            plan = await mgr.propose_self_heal(run_id)
            return plan.model_dump(mode="json")
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc

    @app.post("/runs/{run_id}/self-heal/apply", dependencies=auth_dep)
    async def apply_self_heal(run_id: str, req: ApplySelfHealRequest) -> dict[str, int]:
        try:
            return await mgr.apply_self_heal(run_id, auto_approve=req.auto_approve)
        except PermissionError as exc:
            raise HTTPException(status_code=403, detail=str(exc)) from exc
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc

    @app.post("/runs/{run_id}/rollback", dependencies=auth_dep)
    async def rollback_run(run_id: str, req: RollbackRequest) -> dict[str, Any]:
        try:
            res = await mgr.rollback_run(run_id, confirm_sequence_gaps=req.confirm_sequence_gaps)
            return res.model_dump(mode="json")
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc

    @app.get("/runs/{run_id}/certificate", dependencies=auth_dep)
    async def get_certificate(
        run_id: str,
        format: Literal["json", "html"] = Query(default="json"),
    ):
        try:
            cert, html_doc = mgr.generate_certificate(run_id)
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        if format == "html":
            return HTMLResponse(content=html_doc)
        return cert.model_dump(mode="json")

    @app.websocket("/ws/runs/{run_id}")
    async def stream_run_events(
        websocket: WebSocket,
        run_id: str,
        since_seq: int = Query(default=0, ge=0),
        token: str | None = Query(default=None),
    ) -> None:
        expected = os.environ.get("GTADX_API_TOKEN", "").strip()
        if expected and (not token or not secrets.compare_digest(token, expected)):
            await websocket.close(code=4401)
            return
        await websocket.accept()
        last_sent = since_seq
        try:
            async with mgr.event_bus.subscribe(run_id) as queue:
                # Replay any historical events missed prior to subscription.
                for ev in mgr.list_run_events(run_id, since_seq=since_seq):
                    await websocket.send_json(ev.model_dump(mode="json"))
                    last_sent = max(last_sent, ev.seq_no)

                while True:
                    ev = await queue.get()
                    if ev.seq_no > last_sent:
                        await websocket.send_json(ev.model_dump(mode="json"))
                        last_sent = ev.seq_no
        except WebSocketDisconnect:
            return

    return app
