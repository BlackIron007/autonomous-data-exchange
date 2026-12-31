"""FastAPI + WebSocket Control Plane for GT-ADX."""

from __future__ import annotations

import asyncio
import contextlib
import hmac
import html
import json
import logging
import os
import re
import secrets
import time
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any, Literal

import httpx
from fastapi import (
    Body,
    Depends,
    FastAPI,
    File,
    Form,
    Header,
    HTTPException,
    Query,
    Request,
    UploadFile,
    WebSocket,
    WebSocketDisconnect,
)
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import HTMLResponse, JSONResponse, Response
from pydantic import BaseModel

from gtadx.api.manager import (
    ConnectionProbeError,
    ControlPlaneManager,
    DuplicateSchemaError,
    QuotaExceededError,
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
    CompileBatchRequest,
    CompileMappingRequest,
    ConnectionSummary,
    CreateRunRequest,
    CreateVirtualEntityRequest,
    EntityDetailResponse,
    ForensicsRequest,
    ForensicsResponse,
    MappingPreviewRequest,
    MappingPreviewResponse,
    MergeVetoRequest,
    MergeVetoResponse,
    OAuthDiscoverRequest,
    OAuthDiscoverResponse,
    OAuthProviderListResponse,
    OAuthStartRequest,
    OAuthStartResponse,
    OAuthStatusResponse,
    PaginatedEntitiesResponse,
    PKCECompleteRequest,
    PKCEStartRequest,
    ProbeConnectionRequest,
    ProbeConnectionResponse,
    ProbeErrorDetail,
    PromoteFKRequest,
    PromoteFKResponse,
    ReadinessQuickFixRequest,
    RegisterConnectionRequest,
    RemoveRuleResponse,
    ResumeRunRequest,
    RollbackRequest,
    RuleCompilePreviewRequest,
    RuleCompilePreviewResponse,
    RunRecordsResponse,
    SafetyPreviewResponse,
    SFCliImportRequest,
    StaticAuthRequest,
    UpdateMappingRequest,
    UpdateMappingResponse,
)
from gtadx.config import RuntimeSettings
from gtadx.connectors.base import CredentialExpiredError
from gtadx.connectors.file_upload import FileUploadOptions
from gtadx.connectors.http_resilience import UpstreamNetworkError
from gtadx.engine.duckdb_config import open_duckdb
from gtadx.engine.events import RunEventType
from gtadx.hitl.gates import GateName
from gtadx.hygiene.rule_compiler import BusinessRuleSpec
from gtadx.profiles.loader import list_profiles
from gtadx.schema.ir import EntitySchema
from gtadx.schema.llm_provider import AINotConfiguredError, AIProviderError
from gtadx.security.redactor import redact_text
from gtadx.security.ssrf import SSRFBlockedError, SSRFResolutionError, validate_url_async

logger = logging.getLogger(__name__)
_UPLOAD_CHUNK_BYTES = 1024 * 1024
_PASSCODE_WINDOW_SECONDS = 300.0
_PASSCODE_MAX_FAILURES = 10
_WS_TICKET_TTL_SECONDS = 30.0


class PasscodeVerifyRequest(BaseModel):
    passcode: str = ""


class WsTicketRequest(BaseModel):
    run_id: str


def _get_session_id(
    x_gtadx_session: str | None = Header(default=None, alias="X-GTADX-Session"),
) -> str:
    raw = (x_gtadx_session or "default").strip()
    return raw[:128] if raw else "default"


async def _read_upload_bounded(file: UploadFile, max_bytes: int) -> bytes:
    """Read UploadFile strictly in 1 MiB chunks, aborting early with HTTP 413 on overflow."""
    chunks: list[bytes] = []
    total = 0
    while True:
        chunk = await file.read(_UPLOAD_CHUNK_BYTES)
        if not chunk:
            break
        total += len(chunk)
        if total > max_bytes:
            max_mb = max(1, max_bytes // (1024 * 1024))
            raise HTTPException(
                status_code=413,
                detail=f"Uploaded file exceeds maximum allowed size ({max_mb} MB).",
            )
        chunks.append(chunk)
    return b"".join(chunks)


def _client_ip(request: Request) -> str:
    if request.client and request.client.host:
        return request.client.host
    return "unknown"


def _safe_json_for_html(value: Any) -> str:
    raw = json.dumps(value, separators=(",", ":"))
    return (
        raw.replace("<", "\\u003c")
        .replace(">", "\\u003e")
        .replace("&", "\\u0026")
        .replace("/", "\\u002f")
    )


def _resolve_callback_base_url(request: Request, public_base_url: str) -> str:
    if public_base_url:
        return public_base_url.rstrip("/")
    fwd_proto = (request.headers.get("x-forwarded-proto") or "").split(",")[0].strip().lower()
    fwd_host = (request.headers.get("x-forwarded-host") or "").split(",")[0].strip()
    if fwd_proto in {"http", "https"} and fwd_host and not any(c.isspace() for c in fwd_host):
        return f"{fwd_proto}://{fwd_host}"
    return str(request.base_url).rstrip("/")


def create_control_plane_app(
    manager: ControlPlaneManager | None = None,
    *,
    cors_origins: list[str] | None = None,
) -> FastAPI:
    """Create the decoupled GT-ADX FastAPI + WebSocket control plane application."""
    owns_manager = manager is None
    settings = manager.settings if manager is not None else RuntimeSettings.from_env()
    mgr = manager or ControlPlaneManager(
        state_db_path=settings.state_db_path,
        settings=settings,
    )
    failed_passcode_attempts: dict[str, list[float]] = {}
    ws_tickets: dict[str, tuple[str, str, float]] = {}

    def _active_passcode() -> str:
        return settings.access_passcode or os.environ.get("GTADX_ACCESS_PASSCODE", "").strip()

    def _active_api_token() -> str:
        return settings.api_token or os.environ.get("GTADX_API_TOKEN", "").strip()

    def _check_passcode(client_ip: str, supplied: str | None) -> bool:
        expected = _active_passcode()
        if not expected:
            return False
        now = time.monotonic()
        history = [
            ts
            for ts in failed_passcode_attempts.get(client_ip, [])
            if now - ts < _PASSCODE_WINDOW_SECONDS
        ]
        failed_passcode_attempts[client_ip] = history
        if len(history) >= _PASSCODE_MAX_FAILURES:
            raise HTTPException(
                status_code=429,
                detail="Too many failed passcode attempts. Please wait 5 minutes and try again.",
            )
        matched = bool(supplied) and hmac.compare_digest(
            supplied.encode("utf-8"), expected.encode("utf-8")
        )
        if not matched:
            history.append(now)
            failed_passcode_attempts[client_ip] = history
            raise HTTPException(status_code=401, detail="Workspace passcode required or invalid.")
        return True

    def _verify_request_auth(
        request: Request,
        authorization: str | None = Header(default=None),
        x_gtadx_passcode: str | None = Header(default=None, alias="X-GTADX-Passcode"),
    ) -> None:
        expected_token = _active_api_token()
        if expected_token:
            if not authorization or not authorization.startswith("Bearer "):
                raise HTTPException(status_code=401, detail="Missing Bearer token")
            supplied = authorization.removeprefix("Bearer ").strip()
            if not hmac.compare_digest(supplied, expected_token):
                raise HTTPException(status_code=403, detail="Invalid GTADX_API_TOKEN")
        _check_passcode(_client_ip(request), x_gtadx_passcode)

    @asynccontextmanager
    async def _lifespan(_app: FastAPI) -> AsyncIterator[None]:
        try:
            yield
        finally:
            if owns_manager:
                await mgr.shutdown()
            else:
                await mgr.cancel_background_tasks()
                with contextlib.suppress(Exception):
                    mgr.state.checkpoint_wal()

    app = FastAPI(title="GT-ADX Control Plane API", version="0.1.0", lifespan=_lifespan)
    app.state.manager = mgr

    @app.exception_handler(ConnectionProbeError)
    async def _handle_probe_error(_request: Any, exc: ConnectionProbeError) -> JSONResponse:
        payload = exc.error_detail.model_dump(mode="json")
        return JSONResponse(
            status_code=exc.status_code,
            content={"detail": exc.error_detail.plain_english_reason, **payload},
        )

    @app.exception_handler(QuotaExceededError)
    async def _handle_quota_error(_request: Any, exc: QuotaExceededError) -> JSONResponse:
        return JSONResponse(
            status_code=exc.status_code,
            content={"detail": exc.detail},
        )

    @app.exception_handler(AINotConfiguredError)
    async def _handle_ai_not_configured(_request: Any, exc: AINotConfiguredError) -> JSONResponse:
        return JSONResponse(
            status_code=503,
            content={
                "code": exc.code,
                "error_title": "AI Not Enabled",
                "plain_english_reason": exc.plain_english_reason,
                "detail": exc.plain_english_reason,
            },
        )

    @app.exception_handler(AIProviderError)
    async def _handle_ai_provider_error(_request: Any, exc: AIProviderError) -> JSONResponse:
        return JSONResponse(
            status_code=exc.status_code,
            content={
                "code": exc.code,
                "error_title": "AI Service Unavailable",
                "plain_english_reason": exc.plain_english_reason,
                "technical_detail": exc.technical_detail,
                "detail": exc.plain_english_reason,
            },
        )

    @app.exception_handler(UpstreamNetworkError)
    async def _handle_upstream_network_error(
        _request: Any, exc: UpstreamNetworkError
    ) -> JSONResponse:
        return JSONResponse(
            status_code=exc.status_code,
            content={
                "code": exc.code,
                "error_title": exc.error_title,
                "plain_english_reason": exc.plain_english_reason,
                "suggested_fix": "Check network connectivity to the target system and try again.",
                "technical_detail": exc.technical_detail,
                "detail": exc.plain_english_reason,
            },
        )

    @app.middleware("http")
    async def _security_headers_middleware(request: Request, call_next: Any) -> Response:
        try:
            response: Response = await call_next(request)
        except Exception:
            # Handle inside CORSMiddleware so 500 responses still carry CORS + security headers.
            logger.exception(
                "Unhandled error while serving %s %s", request.method, request.url.path
            )
            response = JSONResponse(
                status_code=500,
                content={
                    "detail": "Unexpected server error while processing your request.",
                    "error_title": "Unexpected Server Error",
                    "plain_english_reason": (
                        "The transfer engine hit an unexpected internal error. "
                        "Please review your configuration and try again."
                    ),
                },
            )
        response.headers.setdefault("X-Content-Type-Options", "nosniff")
        response.headers.setdefault("X-Frame-Options", "DENY")
        response.headers.setdefault("Referrer-Policy", "no-referrer")
        response.headers.setdefault(
            "Permissions-Policy", "camera=(), microphone=(), geolocation=()"
        )
        return response

    origins = cors_origins or settings.cors_origins or [
        "http://localhost:3000",
        "http://127.0.0.1:3000",
    ]
    app.add_middleware(
        CORSMiddleware,
        allow_origins=origins,
        allow_credentials=False,
        allow_methods=["GET", "POST", "PUT", "DELETE", "OPTIONS"],
        allow_headers=[
            "Content-Type",
            "Authorization",
            "X-GTADX-Session",
            "X-GTADX-Passcode",
        ],
        expose_headers=["Content-Disposition"],
    )

    auth_dep = [Depends(_verify_request_auth)]

    @app.get("/health")
    async def health() -> dict[str, Any]:
        return {
            "ok": True,
            "status": "ok",
            "service": "gt-adx",
            "env": settings.env,
            "passcode_required": bool(_active_passcode()),
            "private_network_allowed": settings.allow_private_network,
            "max_upload_mb": settings.max_upload_mb,
            **mgr.get_ai_health_status(),
        }

    @app.get("/health/live")
    async def health_live() -> dict[str, str]:
        return {"status": "ok"}

    @app.get("/favicon.ico", include_in_schema=False)
    async def favicon() -> Response:
        return Response(status_code=204)

    @app.get("/health/ready")
    async def health_ready() -> Response:
        try:
            mgr.state.get_run_state("__health_probe__")
            con = open_duckdb(":memory:", settings=settings)
            try:
                con.execute("SELECT 1").fetchone()
            finally:
                con.close()
        except Exception:
            return JSONResponse(status_code=503, content={"status": "unready"})
        return JSONResponse(status_code=200, content={"status": "ready"})

    @app.post("/auth/passcode")
    async def verify_workspace_passcode(
        request: Request,
        req: PasscodeVerifyRequest,
    ) -> dict[str, Any]:
        required = _check_passcode(_client_ip(request), req.passcode)
        return {"ok": True, "passcode_required": required}

    @app.post("/auth/ws-ticket", dependencies=auth_dep)
    async def issue_ws_ticket(
        req: WsTicketRequest,
        session_id: str = Depends(_get_session_id),
    ) -> dict[str, Any]:
        try:
            sid = mgr._assert_run_access(req.run_id, session_id=session_id)
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        now = time.monotonic()
        expired = [tok for tok, (_, _, exp) in ws_tickets.items() if exp < now]
        for tok in expired:
            ws_tickets.pop(tok, None)
        ticket = secrets.token_urlsafe(24)
        ws_tickets[ticket] = (sid, req.run_id, now + _WS_TICKET_TTL_SECONDS)
        return {"ticket": ticket, "expires_in_seconds": int(_WS_TICKET_TTL_SECONDS)}

    @app.get("/profiles", dependencies=auth_dep)
    async def get_profiles() -> list[dict[str, str]]:
        return list_profiles()

    @app.post("/auth/static", dependencies=auth_dep)
    async def register_static_auth(req: StaticAuthRequest) -> dict[str, str]:
        if req.token_url:
            if req.allow_private_network and not settings.allow_private_network:
                raise HTTPException(
                    status_code=400,
                    detail=(
                        "Private network addresses are disabled in hosted/production deployments."
                    ),
                )
            effective_allow = bool(req.allow_private_network and settings.allow_private_network)
            try:
                await validate_url_async(
                    req.token_url,
                    allow_private_network=effective_allow,
                    resolver=mgr._resolver,
                )
            except SSRFResolutionError as exc:
                raise HTTPException(status_code=502, detail=redact_text(str(exc))) from exc
            except SSRFBlockedError as exc:
                raise HTTPException(status_code=400, detail=redact_text(str(exc))) from exc
            except ValueError as exc:
                raise HTTPException(status_code=400, detail=redact_text(str(exc))) from exc
        try:
            rec = mgr.broker.register_static_profile(
                profile_name=req.profile_name,
                auth_type=req.auth_type,
                api_key=req.api_key,
                access_token=req.access_token,
                db_uri=req.db_uri,
                header_name=req.header_name,
                header_prefix=req.header_prefix,
                client_id=req.client_id,
                client_secret=req.client_secret,
                token_url=req.token_url,
                scopes=req.scopes,
            )
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=redact_text(str(exc))) from exc
        return {"profile_name": rec.profile_name, "auth_type": rec.auth_type.value}

    @app.get(
        "/auth/oauth/providers",
        response_model=OAuthProviderListResponse,
        dependencies=auth_dep,
    )
    async def list_oauth_providers() -> OAuthProviderListResponse:
        return mgr.list_oauth_providers()

    @app.post(
        "/auth/oauth/discover",
        response_model=OAuthDiscoverResponse,
        dependencies=auth_dep,
    )
    async def discover_oauth(req: OAuthDiscoverRequest) -> OAuthDiscoverResponse:
        try:
            return await mgr.discover_oauth(
                req.issuer_url, allow_private_network=req.allow_private_network
            )
        except SSRFResolutionError as exc:
            raise HTTPException(status_code=502, detail=redact_text(str(exc))) from exc
        except SSRFBlockedError as exc:
            raise HTTPException(status_code=400, detail=redact_text(str(exc))) from exc
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=redact_text(str(exc))) from exc

    @app.post(
        "/auth/oauth/start",
        response_model=OAuthStartResponse,
        dependencies=auth_dep,
    )
    async def start_oauth_flow(
        request: Request,
        req: OAuthStartRequest,
        session_id: str = Depends(_get_session_id),
    ) -> OAuthStartResponse:
        callback_base_url = _resolve_callback_base_url(request, settings.public_base_url)
        try:
            return await mgr.start_oauth_flow(
                req,
                callback_base_url=callback_base_url,
                session_id=session_id,
            )
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=redact_text(str(exc))) from exc
        except SSRFResolutionError as exc:
            raise HTTPException(status_code=502, detail=redact_text(str(exc))) from exc
        except SSRFBlockedError as exc:
            raise HTTPException(status_code=400, detail=redact_text(str(exc))) from exc
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=redact_text(str(exc))) from exc

    @app.get("/auth/oauth/callback")
    async def oauth_callback(
        state: str = Query(...),
        code: str | None = Query(default=None),
        error: str | None = Query(default=None),
        error_description: str | None = Query(default=None),
    ) -> HTMLResponse:
        try:
            outcome = await mgr.complete_oauth_callback(
                state=state,
                code=code,
                error=error,
                error_description=error_description,
            )
        except (KeyError, ValueError, TimeoutError) as exc:
            safe_err = html.escape(redact_text(str(exc)))
            return HTMLResponse(
                status_code=400,
                content=(
                    "<!doctype html><html lang='en'><head><meta charset='utf-8'>"
                    "<title>GT-ADX Sign-In Error</title></head>"
                    "<body style='font-family:system-ui,-apple-system,sans-serif;padding:24px;'>"
                    "<h1 style='font-size:18px;margin:0 0 8px'>Sign-in could not be completed</h1>"
                    f"<p style='font-size:14px;color:#4b5563'>{safe_err}</p>"
                    "</body></html>"
                ),
            )

        status_val = outcome.get("status", "error")
        is_ok = status_val in {"ready_to_probe", "needs_url", "connected", "authenticated"}
        heading = (
            "Sign-in complete — returning to GT-ADX..."
            if is_ok
            else "Sign-in could not be completed"
        )
        body_text = (
            "You can close this window if it does not close automatically."
            if is_ok
            else str(outcome.get("error") or "Please return to GT-ADX Studio and try again.")
        )
        msg_payload = {
            "type": "gtadx_oauth_complete",
            "state": outcome.get("state"),
            "conn_id": outcome.get("conn_id"),
            "profile_name": outcome.get("profile_name"),
            "auth_profile": outcome.get("auth_profile") or outcome.get("profile_name"),
            "protocol": outcome.get("protocol"),
            "profile_template": outcome.get("profile_template"),
            "side": outcome.get("side"),
            "entity_count": outcome.get("entity_count"),
            "status": status_val,
            "error": outcome.get("error"),
            "error_detail": outcome.get("error_detail"),
            "instance_url": outcome.get("instance_url"),
        }
        target_origin = str(outcome.get("frontend_origin") or "")
        html_doc = (
            "<!doctype html><html lang='en'><head><meta charset='utf-8'>"
            "<title>GT-ADX Sign-In</title></head>"
            "<body style='margin:0;min-height:100vh;display:flex;align-items:center;"
            "justify-content:center;background:#f7f6f4;color:#2b144d;"
            "font-family:system-ui,-apple-system,sans-serif;padding:24px;'>"
            "<div style='max-width:420px;text-align:center;'>"
            f"<h1 style='font-size:18px;margin:0 0 8px;color:#2b144d'>{html.escape(heading)}</h1>"
            f"<p style='font-size:14px;color:#4b5563;margin:0 0 16px'>{html.escape(body_text)}</p>"
            "<button type='button' onclick='window.close()' "
            "style='padding:8px 14px;border-radius:6px;border:1px solid #d1d5db;"
            "background:#ffffff;color:#2b144d;font-size:13px;font-weight:600;cursor:pointer'>"
            "Close window</button>"
            "</div>"
            "<script>(function(){"
            f"var msg={_safe_json_for_html(msg_payload)};"
            f"var targetOrigin={_safe_json_for_html(target_origin)};"
            "try{if(window.opener&&targetOrigin){window.opener.postMessage(msg,targetOrigin);}}"
            "catch(e){}"
            "try{window.close();}catch(e){}"
            "})();</script>"
            "</body></html>"
        )
        return HTMLResponse(status_code=200, content=html_doc)

    @app.get(
        "/auth/oauth/status/{state}",
        response_model=OAuthStatusResponse,
        dependencies=auth_dep,
    )
    async def get_oauth_status(
        state: str,
        session_id: str = Depends(_get_session_id),
    ) -> OAuthStatusResponse:
        try:
            return mgr.get_oauth_status(state, session_id=session_id)
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc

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
    async def create_connection(
        req: RegisterConnectionRequest,
        session_id: str = Depends(_get_session_id),
    ) -> ConnectionSummary:
        try:
            summary = mgr.register_connection(req, session_id=session_id)
            if (
                req.protocol == "file_export"
                and req.target_mirror_conn_id
                and req.target_mirror_conn_id in mgr._connections
            ):
                summary = await mgr.configure_file_export_from_source(
                    req.conn_id,
                    req.target_mirror_conn_id,
                    export_format=req.export_format,
                    session_id=session_id,
                )
            return summary
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except SSRFBlockedError as exc:
            is_hosted_lockout = not settings.allow_private_network
            err = ProbeErrorDetail(
                error_title="Connection blocked by security policy",
                plain_english_reason=(
                    redact_text(str(exc))
                    if is_hosted_lockout
                    else "Private, local, or restricted network addresses are blocked by default."
                ),
                suggested_fix=(
                    "Use a publicly reachable endpoint or upload your SQLite file."
                    if is_hosted_lockout
                    else "Use a public address or enable private network access for local servers."
                ),
                technical_detail=redact_text(str(exc)),
                code="PRIVATE_NETWORK_DISABLED" if is_hosted_lockout else "SSRF_BLOCKED",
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
    async def probe_connection(
        req: ProbeConnectionRequest,
        session_id: str = Depends(_get_session_id),
    ) -> ProbeConnectionResponse:
        try:
            return await mgr.probe_connection(req, session_id=session_id)
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except (ValueError, UnicodeEncodeError) as exc:
            raise HTTPException(status_code=400, detail=redact_text(str(exc))) from exc

    @app.get("/connections/{conn_id}/export", dependencies=auth_dep)
    async def export_connection(
        conn_id: str,
        format: Literal["xlsx", "csv"] = Query(default="xlsx"),
        entity: str | None = Query(default=None),
        session_id: str = Depends(_get_session_id),
    ) -> Response:
        try:
            data, mime, fname = await mgr.export_connection_data_async(
                conn_id, fmt=format, entity=entity, session_id=session_id
            )
            safe_fname = re.sub(r"[^A-Za-z0-9_.-]+", "_", fname).strip("._") or f"export.{format}"
            return Response(
                content=data,
                media_type=mime,
                headers={"Content-Disposition": f'attachment; filename="{safe_fname}"'},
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
        session_id: str = Depends(_get_session_id),
    ) -> ConnectionSummary:
        payload = await _read_upload_bounded(file, settings.max_upload_bytes)
        fname = file.filename or "upload.csv"
        if fname.lower().endswith((".sqlite", ".sqlite3", ".db")):
            try:
                return await mgr.register_sqlite_upload(
                    conn_id=conn_id,
                    filename=fname,
                    payload=payload,
                    role=role,
                    session_id=session_id,
                )
            except KeyError as exc:
                raise HTTPException(status_code=404, detail=str(exc)) from exc
            except ValueError as exc:
                raise HTTPException(status_code=400, detail=redact_text(str(exc))) from exc

        opts = FileUploadOptions(
            header_row=max(1, header_row),
            auto_detect_header=auto_detect_header,
            skip_footer_rows=max(0, skip_footer_rows),
            sync_mode=sync_mode,
            watermark_column=watermark_column or None,
            max_upload_bytes=settings.max_upload_bytes,
        )
        try:
            return await mgr.register_file_upload_async(
                conn_id=conn_id,
                filename=fname,
                payload=payload,
                options=opts,
                session_id=session_id,
            )
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=redact_text(str(exc))) from exc

    @app.post("/connections/upload-sqlite", response_model=ConnectionSummary, dependencies=auth_dep)
    async def upload_sqlite_database(
        file: UploadFile = File(...),
        conn_id: str = Form(default="sqlite_upload"),
        role: Literal["source", "target"] = Form(default="source"),
        session_id: str = Depends(_get_session_id),
    ) -> ConnectionSummary:
        payload = await _read_upload_bounded(file, settings.max_upload_bytes)
        try:
            return await mgr.register_sqlite_upload(
                conn_id=conn_id,
                filename=file.filename or "database.sqlite",
                payload=payload,
                role=role,
                session_id=session_id,
            )
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=redact_text(str(exc))) from exc

    @app.get("/connections", response_model=list[ConnectionSummary], dependencies=auth_dep)
    async def list_connections(
        session_id: str = Depends(_get_session_id),
    ) -> list[ConnectionSummary]:
        return mgr.list_connections(session_id=session_id)

    @app.get(
        "/connections/{conn_id}/entities",
        response_model=PaginatedEntitiesResponse,
        dependencies=auth_dep,
    )
    async def list_connection_entities(
        conn_id: str,
        search: str = Query(default=""),
        limit: int = Query(default=100, ge=1, le=500),
        offset: int = Query(default=0, ge=0),
        writable_only: bool = Query(default=False),
        session_id: str = Depends(_get_session_id),
    ) -> PaginatedEntitiesResponse:
        try:
            return await mgr.list_entities(
                conn_id,
                search=search,
                limit=limit,
                offset=offset,
                writable_only=writable_only,
                session_id=session_id,
            )
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc

    @app.get(
        "/connections/{conn_id}/entities/{entity_name}",
        response_model=EntityDetailResponse,
        dependencies=auth_dep,
    )
    async def get_connection_entity(
        conn_id: str,
        entity_name: str,
        session_id: str = Depends(_get_session_id),
    ) -> EntityDetailResponse:
        try:
            ent = await mgr.get_entity_detail(conn_id, entity_name, session_id=session_id)
            return EntityDetailResponse(conn_id=conn_id, entity=ent)
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc

    @app.post(
        "/connections/{conn_id}/entities",
        response_model=EntitySchema,
        dependencies=auth_dep,
    )
    async def create_virtual_entity(
        conn_id: str,
        req: CreateVirtualEntityRequest,
        session_id: str = Depends(_get_session_id),
    ) -> EntitySchema:
        try:
            return await mgr.add_virtual_entity(conn_id, req, session_id=session_id)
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
        conn_id: str,
        entity_name: str,
        req: AddFieldRequest,
        session_id: str = Depends(_get_session_id),
    ) -> AddFieldResponse:
        try:
            return await mgr.add_entity_field(conn_id, entity_name, req, session_id=session_id)
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except DuplicateSchemaError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc

    @app.post(
        "/connections/{conn_id}/forensics",
        response_model=ForensicsResponse,
        dependencies=auth_dep,
    )
    async def analyze_connection_forensics(
        conn_id: str,
        req: ForensicsRequest | None = Body(default=None),
        session_id: str = Depends(_get_session_id),
    ) -> ForensicsResponse:
        try:
            proposals, note, sampled, skipped = await mgr.run_relationship_forensics(
                conn_id,
                entity_names=req.entity_names if req else None,
                session_id=session_id,
            )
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
    async def promote_connection_fk(
        conn_id: str,
        req: PromoteFKRequest,
        session_id: str = Depends(_get_session_id),
    ) -> PromoteFKResponse:
        try:
            return await mgr.promote_foreign_key(conn_id, req, session_id=session_id)
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc

    @app.post(
        "/rules/compile-preview",
        response_model=RuleCompilePreviewResponse,
        dependencies=auth_dep,
    )
    async def compile_preview_business_rule(
        req: RuleCompilePreviewRequest,
        session_id: str = Depends(_get_session_id),
    ) -> RuleCompilePreviewResponse:
        try:
            return await mgr.compile_preview_rule(req, session_id=session_id)
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except (ValueError, SSRFBlockedError) as exc:
            raise HTTPException(status_code=400, detail=redact_text(str(exc))) from exc

    @app.post("/rules/apply", response_model=ApplyRuleResponse, dependencies=auth_dep)
    async def apply_business_rule(
        req: ApplyRuleRequest,
        session_id: str = Depends(_get_session_id),
    ) -> ApplyRuleResponse:
        try:
            return await mgr.apply_business_rule(req, session_id=session_id)
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except (ValueError, SSRFBlockedError) as exc:
            raise HTTPException(status_code=400, detail=redact_text(str(exc))) from exc

    @app.get(
        "/runs/{run_id}/rules",
        response_model=list[BusinessRuleSpec],
        dependencies=auth_dep,
    )
    async def get_run_rules(
        run_id: str,
        session_id: str = Depends(_get_session_id),
    ) -> list[BusinessRuleSpec]:
        try:
            return mgr.list_run_rules(run_id, session_id=session_id)
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc

    @app.delete(
        "/runs/{run_id}/rules/{rule_id}",
        response_model=RemoveRuleResponse,
        dependencies=auth_dep,
    )
    async def delete_run_rule(
        run_id: str,
        rule_id: str,
        session_id: str = Depends(_get_session_id),
    ) -> RemoveRuleResponse:
        try:
            return await mgr.remove_business_rule(run_id, rule_id, session_id=session_id)
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc

    @app.put(
        "/runs/{run_id}/merge-vetoes",
        response_model=MergeVetoResponse,
        dependencies=auth_dep,
    )
    async def update_run_merge_vetoes(
        run_id: str,
        req: MergeVetoRequest,
        session_id: str = Depends(_get_session_id),
    ) -> MergeVetoResponse:
        try:
            return await mgr.update_merge_vetoes(
                run_id, req.excluded_cluster_ids, session_id=session_id
            )
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc

    @app.post("/mappings/compile", dependencies=auth_dep)
    async def compile_mapping(
        req: CompileMappingRequest,
        session_id: str = Depends(_get_session_id),
    ) -> dict[str, Any]:
        try:
            compiled = await mgr.compile_mapping(req, session_id=session_id)
            return compiled.model_dump(mode="json")
        except (KeyError, ValueError) as exc:
            raise HTTPException(status_code=400, detail=redact_text(str(exc))) from exc

    @app.post("/mappings/compile-batch", dependencies=auth_dep)
    async def compile_mapping_batch(
        req: CompileBatchRequest,
        session_id: str = Depends(_get_session_id),
    ) -> dict[str, Any]:
        try:
            res = await mgr.compile_mapping_batch(req, session_id=session_id)
            return res.model_dump(mode="json")
        except CredentialExpiredError as exc:
            return JSONResponse(
                status_code=401,
                content={
                    "detail": redact_text(str(exc)),
                    "code": "CREDENTIAL_EXPIRED",
                    "reauth_required": True,
                    "profile_name": exc.profile_name,
                },
            )
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=redact_text(str(exc))) from exc

    @app.put("/mappings/{mapping_id}", response_model=UpdateMappingResponse, dependencies=auth_dep)
    async def update_mapping(
        mapping_id: str,
        req: UpdateMappingRequest,
        session_id: str = Depends(_get_session_id),
    ) -> UpdateMappingResponse:
        try:
            return await mgr.update_mapping(mapping_id, req, session_id=session_id)
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=redact_text(str(exc))) from exc

    @app.post("/mappings/preview", response_model=MappingPreviewResponse, dependencies=auth_dep)
    async def preview_mapping(
        req: MappingPreviewRequest,
        session_id: str = Depends(_get_session_id),
    ) -> MappingPreviewResponse:
        try:
            return await mgr.preview_mapping(req, session_id=session_id)
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=redact_text(str(exc))) from exc

    @app.post("/runs", dependencies=auth_dep)
    async def create_and_start_run(
        req: CreateRunRequest,
        session_id: str = Depends(_get_session_id),
    ) -> dict[str, Any]:
        run_id = req.run_id or f"run-{uuid.uuid4().hex[:10]}"
        try:
            result = await mgr.start_or_resume_run(
                run_id=run_id,
                source_conn_id=req.source_conn_id,
                target_conn_id=req.target_conn_id,
                mapping=req.mapping,
                auto_approve=req.auto_approve,
                session_id=session_id,
            )
            return result.model_dump(mode="json")
        except CredentialExpiredError as exc:
            return JSONResponse(
                status_code=401,
                content={
                    "detail": redact_text(str(exc)),
                    "code": "CREDENTIAL_EXPIRED",
                    "reauth_required": True,
                    "profile_name": exc.profile_name,
                },
            )
        except RunConflictError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        except (KeyError, ValueError) as exc:
            raise HTTPException(status_code=400, detail=redact_text(str(exc))) from exc

    @app.get("/runs", dependencies=auth_dep)
    async def list_runs(session_id: str = Depends(_get_session_id)) -> list[dict[str, Any]]:
        return mgr.list_runs(session_id=session_id)

    @app.get("/runs/{run_id}", dependencies=auth_dep)
    async def get_run(
        run_id: str,
        session_id: str = Depends(_get_session_id),
    ) -> dict[str, Any]:
        try:
            return mgr.get_run_summary(run_id, session_id=session_id)
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc

    @app.get("/runs/{run_id}/gates/{gate}", dependencies=auth_dep)
    async def get_run_gate(
        run_id: str,
        gate: GateName,
        session_id: str = Depends(_get_session_id),
    ) -> dict[str, Any]:
        try:
            return mgr.get_gate_artifact(run_id, gate, session_id=session_id)
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc

    @app.get("/runs/{run_id}/records", dependencies=auth_dep)
    async def get_run_records(
        run_id: str,
        entity: str | None = Query(default=None),
        status: str | None = Query(default=None),
        limit: int = Query(default=50, ge=1, le=500),
        offset: int = Query(default=0, ge=0),
        format: Literal["json", "csv"] = Query(default="json"),
        session_id: str = Depends(_get_session_id),
    ):
        try:
            if format == "csv":
                csv_text = await asyncio.to_thread(
                    mgr.export_run_records_csv,
                    run_id,
                    entity=entity,
                    status=status,
                    session_id=session_id,
                )
                safe_id = re.sub(r"[^A-Za-z0-9_.-]+", "_", run_id).strip("_") or "run"
                return Response(
                    content=csv_text,
                    media_type="text/csv; charset=utf-8",
                    headers={
                        "Content-Disposition": (
                            f'attachment; filename="GT-ADX-Crosswalk-{safe_id}.csv"'
                        )
                    },
                )
            resp: RunRecordsResponse = await asyncio.to_thread(
                mgr.get_run_records,
                run_id,
                entity=entity,
                status=status,
                limit=limit,
                offset=offset,
                session_id=session_id,
            )
            return resp
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc

    @app.get("/runs/{run_id}/quarantine", dependencies=auth_dep)
    async def get_run_quarantine(
        run_id: str,
        session_id: str = Depends(_get_session_id),
    ) -> dict[str, Any]:
        try:
            return mgr.get_quarantine_records(run_id, session_id=session_id)
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc

    @app.get("/runs/{run_id}/rollback/preflight", dependencies=auth_dep)
    async def get_rollback_preflight(
        run_id: str,
        session_id: str = Depends(_get_session_id),
    ) -> dict[str, Any]:
        try:
            return mgr.get_rollback_preflight(run_id, session_id=session_id)
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc

    @app.get(
        "/runs/{run_id}/safety-preview",
        response_model=SafetyPreviewResponse,
        dependencies=auth_dep,
    )
    async def get_safety_preview(
        run_id: str,
        session_id: str = Depends(_get_session_id),
    ) -> SafetyPreviewResponse:
        try:
            return await mgr.get_safety_preview(run_id, session_id=session_id)
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc

    @app.post(
        "/runs/{run_id}/readiness/quick-fix",
        response_model=SafetyPreviewResponse,
        dependencies=auth_dep,
    )
    async def quick_fix_readiness(
        run_id: str,
        req: ReadinessQuickFixRequest,
        session_id: str = Depends(_get_session_id),
    ) -> SafetyPreviewResponse:
        try:
            return await mgr.quick_fix_readiness(run_id, req, session_id=session_id)
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=redact_text(str(exc))) from exc

    @app.get("/runs/{run_id}/events", dependencies=auth_dep)
    async def get_run_events(
        run_id: str,
        since_seq: int = Query(default=0, ge=0),
        session_id: str = Depends(_get_session_id),
    ) -> list[dict[str, Any]]:
        try:
            return [
                e.model_dump(mode="json")
                for e in mgr.list_run_events(run_id, since_seq=since_seq, session_id=session_id)
            ]
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc

    @app.post("/runs/{run_id}/approve", dependencies=auth_dep)
    async def approve_gate(
        run_id: str,
        req: ApproveGateRequest,
        session_id: str = Depends(_get_session_id),
    ) -> dict[str, str]:
        try:
            mgr.approve_gate(
                run_id=run_id,
                gate=req.gate,
                approver=req.approver,
                expected_artifact_hash=req.expected_artifact_hash,
                policy_overrides=req.policy_overrides,
                notes=req.notes,
                session_id=session_id,
            )
            return {"run_id": run_id, "gate": req.gate.value, "status": "APPROVED"}
        except RunConflictError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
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
    async def resume_run(
        run_id: str,
        req: ResumeRunRequest,
        session_id: str = Depends(_get_session_id),
    ) -> Any:
        try:
            if req.background:
                payload = await mgr.start_resume_background(
                    run_id, auto_approve=req.auto_approve, session_id=session_id
                )
                return JSONResponse(status_code=202, content=payload)
            result = await mgr.resume_existing_run(
                run_id, auto_approve=req.auto_approve, session_id=session_id
            )
            return result.model_dump(mode="json")
        except CredentialExpiredError as exc:
            return JSONResponse(
                status_code=401,
                content={
                    "detail": redact_text(str(exc)),
                    "code": "CREDENTIAL_EXPIRED",
                    "reauth_required": True,
                    "profile_name": exc.profile_name,
                },
            )
        except RunConflictError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc

    @app.post("/runs/{run_id}/self-heal/propose", dependencies=auth_dep)
    async def propose_self_heal(
        run_id: str,
        session_id: str = Depends(_get_session_id),
    ) -> dict[str, Any]:
        try:
            plan = await mgr.propose_self_heal(run_id, session_id=session_id)
            return plan.model_dump(mode="json")
        except (RunConflictError, PermissionError) as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except (AIProviderError, ValueError) as exc:
            detail = (
                str(exc)
                if isinstance(exc, AIProviderError)
                else "AI repair suggestion failed to return a valid fix. "
                "Review the paused records manually or adjust values and retry."
            )
            tech = getattr(exc, "technical_detail", None) or str(exc)
            return JSONResponse(
                status_code=502,
                content={
                    "detail": redact_text(detail),
                    "code": "AI_SYNTHESIS_FAILED",
                    "technical_detail": redact_text(str(tech)),
                },
            )

    @app.post("/runs/{run_id}/self-heal/apply", dependencies=auth_dep)
    async def apply_self_heal(
        run_id: str,
        req: ApplySelfHealRequest,
        session_id: str = Depends(_get_session_id),
    ) -> dict[str, int]:
        try:
            return await mgr.apply_self_heal(
                run_id, auto_approve=req.auto_approve, session_id=session_id
            )
        except RunConflictError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        except CredentialExpiredError as exc:
            return JSONResponse(
                status_code=401,
                content={
                    "detail": redact_text(str(exc)),
                    "code": "CREDENTIAL_EXPIRED",
                    "reauth_required": True,
                    "profile_name": exc.profile_name,
                },
            )
        except PermissionError as exc:
            raise HTTPException(status_code=403, detail=str(exc)) from exc
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc

    @app.post("/runs/{run_id}/rollback", dependencies=auth_dep)
    async def rollback_run(
        run_id: str,
        req: RollbackRequest,
        background: bool = Query(default=False),
        session_id: str = Depends(_get_session_id),
    ) -> Any:
        try:
            is_bg = bool(req.background or background)
            if is_bg:
                payload = await mgr.start_rollback_background(
                    run_id,
                    confirm_sequence_gaps=req.confirm_sequence_gaps,
                    session_id=session_id,
                )
                status_code = 202 if payload.get("status") == "ROLLING_BACK" else 200
                return JSONResponse(status_code=status_code, content=payload)
            res = await mgr.rollback_run(
                run_id,
                confirm_sequence_gaps=req.confirm_sequence_gaps,
                session_id=session_id,
            )
            return res.model_dump(mode="json")
        except RunConflictError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc

    @app.get("/runs/{run_id}/certificate", dependencies=auth_dep)
    async def get_certificate(
        run_id: str,
        format: Literal["json", "html", "pdf"] = Query(default="json"),
        session_id: str = Depends(_get_session_id),
    ):
        try:
            cert, html_doc = await asyncio.to_thread(
                mgr.generate_certificate, run_id, session_id=session_id
            )
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        if format == "html":
            return HTMLResponse(content=html_doc)
        if format == "pdf":
            pdf_bytes = await asyncio.to_thread(mgr.cert_gen.render_pdf, cert)
            safe_id = re.sub(r"[^A-Za-z0-9_.-]+", "_", run_id).strip("_") or "report"
            return Response(
                content=pdf_bytes,
                media_type="application/pdf",
                headers={
                    "Content-Disposition": (
                        f'attachment; filename="GT-ADX-Transfer-Report-{safe_id}.pdf"'
                    )
                },
            )
        return cert.model_dump(mode="json")

    @app.websocket("/ws/runs/{run_id}")
    async def stream_run_events(
        websocket: WebSocket,
        run_id: str,
        since_seq: int = Query(default=0, ge=0),
        token: str | None = Query(default=None),
        ticket: str | None = Query(default=None),
        session_id: str = Query(default="default"),
    ) -> None:
        ws_session_id = mgr._normalize_session_id(session_id)
        if ticket is not None:
            now_mono = time.monotonic()
            ticket_info = ws_tickets.pop(ticket, None)
            if (
                ticket_info is None
                or ticket_info[2] < now_mono
                or ticket_info[1] != run_id
            ):
                await websocket.close(code=4401)
                return
            ws_session_id = ticket_info[0]
        else:
            if settings.access_passcode:
                await websocket.close(code=4401)
                return
            expected = settings.api_token
            if expected and (not token or not hmac.compare_digest(token, expected)):
                await websocket.close(code=4401)
                return

        try:
            mgr.get_run_state(run_id, session_id=ws_session_id)
        except KeyError:
            await websocket.close(code=4404)
            return

        last_sent = since_seq
        try:
            async with mgr.event_bus.subscribe(run_id) as queue:
                # Subscribe before the first await. A replacement can also commit
                # while a slow client is receiving the earlier part of the replay.
                await websocket.accept()
                version = mgr.state.data_version()
                for ev in mgr.list_run_events(
                    run_id, since_seq=since_seq, session_id=ws_session_id,
                ):
                    current = mgr.state.current_event(ev, version=version)
                    if current:
                        await websocket.send_json(current.model_dump(mode="json"))
                    last_sent = max(last_sent, ev.seq_no)

                while True:
                    ev = await queue.get()
                    if ev.event_type == RunEventType.PROGRESS_UPDATED:
                        await websocket.send_json(ev.model_dump(mode="json"))
                    elif ev.seq_no > last_sent:
                        current = mgr.state.current_event(ev)
                        if current:
                            await websocket.send_json(current.model_dump(mode="json"))
                        last_sent = ev.seq_no
        except (WebSocketDisconnect, asyncio.CancelledError):
            return

    return app


app = create_control_plane_app()
