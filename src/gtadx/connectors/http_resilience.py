"""Shared HTTP connection pooling and transient transport retry helpers."""

from __future__ import annotations

import asyncio
import re
from collections.abc import Awaitable, Callable
from typing import TYPE_CHECKING, Any
from urllib.parse import quote

import httpx
from pydantic import StrictInt, field_validator

from gtadx.auth.oauth import execute_with_auth_refresh
from gtadx.connectors.base import (
    BatchRetryableError,
    CredentialExpiredError,
    WriteCapabilities,
    WriteEffect,
    WriteEvidence,
    WriteOperationResult,
    WriteRetry,
    destination_id,
    uncertain_write,
)
from gtadx.security.redactor import redact_text
from gtadx.strict_json import strict_json

if TYPE_CHECKING:
    from gtadx.auth.broker import ConnectionBroker

SleepFn = Callable[[float], Awaitable[Any]]

DEFAULT_TRANSIENT_BACKOFF: tuple[float, ...] = (0.5, 1.5)
POOL_LIMITS = httpx.Limits(max_connections=20, max_keepalive_connections=10)

_TRANSIENT_ERRORS = (httpx.TimeoutException, httpx.NetworkError, httpx.RemoteProtocolError)
_IDEMPOTENT_METHODS = frozenset({"GET", "HEAD", "OPTIONS"})


class HTTPWritePolicy(WriteCapabilities):
    """Trusted operation metadata. Header support alone grants no retry permission."""

    non_application_statuses: frozenset[StrictInt] = frozenset()

    @field_validator("non_application_statuses")
    @classmethod
    def validate_refusals(cls, codes: frozenset[int]) -> frozenset[int]:
        if any(not 400 <= code < 500 or code == 408 for code in codes):
            raise ValueError("Only explicit client refusals can prove non-application")
        return codes

    def evidence(self, response: httpx.Response) -> WriteEvidence:
        if response.status_code in self.non_application_statuses and not response.extensions.get(
            "write_replayed"
        ):
            return WriteEvidence.NOT_APPLIED
        return WriteEvidence.UNKNOWN

    async def send_row(
        self,
        request: Callable[..., Awaitable[httpx.Response]],
        method: str,
        path: str,
        payload: dict[str, Any],
        key: str | None,
        prefix: list[WriteOperationResult],
        *, patch: bool = False,
    ) -> httpx.Response:
        """Keep completed operations outside any retry of this row."""
        try:
            response = await request(
                method,
                path,
                json=payload,
                read_only=False,
                write_policy=self,
                patch_request=patch,
                headers=write_headers(key),
            )
        except UpstreamNetworkError as exc:
            if not prefix:
                raise
            raise BatchRetryableError(
                "Unacknowledged write", status_code=exc.status_code, completed_results=prefix
            ) from exc
        if not patch:  # Check an addressed update for conflicting evidence first.
            self.check_rate_limit(response, prefix)
        return response

    def check_rate_limit(
        self, response: httpx.Response, prefix: list[WriteOperationResult] | None = None
    ) -> None:
        if response.status_code == 429:
            raise BatchRetryableError(
                "Write rate limited",
                status_code=429,
                evidence=self.evidence(response),
                retry_after=response.headers.get("Retry-After"),
                completed_results=prefix,
            )

    def failure(self, sid: str, response: httpx.Response) -> WriteOperationResult:
        if self.evidence(response) is not WriteEvidence.NOT_APPLIED:
            return uncertain_write(sid)
        # Keep a diagnostic identifier for repair grouping only after proving refusal.
        # Free-form details can echo submitted values.
        try:
            error = response.json()
        except ValueError:
            error = None
        if isinstance(error, list) and error:
            error = error[0]
        reason = "Write refused by destination"
        if isinstance(error, dict):
            code = error.get("code") or error.get("errorCode")
            if not code and isinstance(error.get("detail"), str):
                prefix, sep, _ = error["detail"].partition(":")
                code = prefix if sep else None
            if isinstance(code, str) and re.fullmatch(r"[A-Za-z][\w.()-]{0,95}", code):
                reason = code
        return WriteOperationResult(
            source_id=sid,
            status="REJECTED",
            status_code=response.status_code,
            evidence=WriteEvidence.NOT_APPLIED,
            error=f"HTTP {response.status_code}: {reason}",
        )


def resource_segment(value: Any) -> str:
    """Preserve the whole scalar key as one path segment."""
    key = destination_id(value)
    if key is None or key in {".", ".."}:
        raise ValueError("Invalid destination selector")
    return quote(key, safe="")


def patch_receipt(
    sid: str, selector: str, response: httpx.Response, policy: HTTPWritePolicy,
    id_field: str, prefix: list[WriteOperationResult], *,
    extract_id: Callable[[Any], Any] | None = None,
    extract_created: Callable[[Any], Any] | None = None,
) -> WriteOperationResult:
    """An addressed update can return no representation, never a conflicting one."""
    try:
        data = strict_json(response.content) if response.content else {}
    except ValueError:
        return uncertain_write(sid)
    if not isinstance(data, dict):
        return uncertain_write(sid)
    key = extract_id(data) if extract_id else data.get(id_field)
    created = extract_created(data) if extract_created else None
    if any(flag is not None and flag is not False for flag in (created, data.get("created"))):
        return uncertain_write(sid)
    code = response.status_code
    if code not in (200, 204):
        if key is not None or id_field in data or data.get("success", False) is not False:
            return uncertain_write(sid)
        policy.check_rate_limit(response, prefix)
        return policy.failure(sid, response)
    if (
        (key is not None and destination_id(key) != selector)
        or (id_field in data and destination_id(data[id_field]) != selector)
        or data.get("success", True) is not True or data.get("errors") or data.get("error")
    ):
        return uncertain_write(sid)
    return WriteOperationResult(
        source_id=sid, target_id=selector, status="SUCCEEDED", status_code=code,
        effect=WriteEffect.UPDATED, created_payload=data,
    )


DEFAULT_HTTP_WRITE = HTTPWritePolicy()
OperationPolicies = dict[tuple[str, str], HTTPWritePolicy]


class UpstreamNetworkError(RuntimeError):
    """Typed error raised after exhausting transient transport retries against an upstream API."""

    def __init__(
        self,
        message: str,
        *,
        status_code: int = 502,
        error_title: str = "Unable to reach upstream server",
        technical_detail: str = "",
        code: str = "CONNECTION_FAILED",
    ) -> None:
        self.status_code = status_code
        self.error_title = error_title
        self.plain_english_reason = message
        self.technical_detail = technical_detail or message
        self.code = code
        super().__init__(message)


def _patch_challenge(response: httpx.Response) -> bool:
    """Do not refresh and resend over a contradictory patch acknowledgement."""
    if not response.content:
        return True
    try:
        body = strict_json(response.content)
    except ValueError:
        return False
    return isinstance(body, dict) and not body.keys() - {
        "error", "errors", "odata.error", "error_description", "message", "code", "detail",
    }


async def request_with_transient_retry(
    client: httpx.AsyncClient,
    method: str,
    url: str,
    *,
    broker: ConnectionBroker | None = None,
    auth_profile: str | None = None,
    token_client: httpx.AsyncClient | None = None,
    headers: dict[str, str] | None = None,
    max_attempts: int = 3,
    backoff_delays: tuple[float, ...] = DEFAULT_TRANSIENT_BACKOFF,
    idempotent: bool = False,
    write_policy: HTTPWritePolicy = DEFAULT_HTTP_WRITE,
    patch_request: bool = False,
    read_only: bool | None = None,
    sleep_fn: SleepFn = asyncio.sleep,
    **request_kwargs: Any,
) -> httpx.Response:
    """Execute HTTP request with OAuth 401 auto-refresh and bounded transient transport retries."""
    attempts = max(1, int(max_attempts))
    # Keep this per request, including a 401 refresh. A redirect can replay the
    # mutation or replace its acknowledgement with an unrelated receipt.
    if read_only is None:
        read_only = method.upper() in _IDEMPOTENT_METHODS
    replay = False
    if not read_only:
        request_kwargs["follow_redirects"] = False
        # A legacy idempotent hint or HTTP verb cannot authorize a mutation retry.
        headers = dict(headers or {})
        key = httpx.Headers(headers).get("Idempotency-Key")
        replay = write_policy.decide(WriteEvidence.UNKNOWN, key=key) is WriteRetry.REPLAY_EXACT
        if replay:
            # Freeze the serialized bytes once. Never rewind streams or rebuild a batch.
            if "json" in request_kwargs:
                body = httpx.Request(method, url, json=request_kwargs.pop("json"))
                request_kwargs["content"] = body.content
                headers.setdefault("Content-Type", "application/json")
            if not isinstance(request_kwargs.get("content"), bytes) or any(
                arg in request_kwargs for arg in ("files", "data", "params")
            ):
                replay = False
    last_exc: Exception | None = None

    for attempt in range(attempts):
        try:
            response = await execute_with_auth_refresh(
                client,
                method,
                url,
                broker=broker,
                auth_profile=auth_profile,
                token_client=token_client,
                accept_challenge=_patch_challenge if patch_request else None,
                headers=headers,
                **request_kwargs,
            )
            if read_only or not replay:
                return response
            if attempt:
                response.extensions["write_replayed"] = True
            # Let the adapter inspect any patch evidence before considering a retry.
            if patch_request and response.content:
                return response
            if (
                response.status_code not in {408, 429, 500, 502, 503, 504}
                or write_policy.evidence(response) is WriteEvidence.NOT_APPLIED
                or attempt + 1 >= attempts
            ):
                return response
            # Do not issue an early replay against a server-imposed wait.
            wait = response.headers.get("Retry-After", "0")
            if not wait.isascii() or not wait.isdecimal() or len(wait) > 2:
                return response
            minimum_delay = int(wait)
        except CredentialExpiredError as exc:
            if attempt and replay:
                # A later authentication refusal says nothing about the original send.
                raise UpstreamNetworkError("Replay outcome unresolved") from exc
            raise
        except _TRANSIENT_ERRORS as exc:
            last_exc = exc
            if not read_only and not replay:
                break
            minimum_delay = 0

        if attempt + 1 >= attempts:
            break
        delay = backoff_delays[min(attempt, len(backoff_delays) - 1)] if backoff_delays else 0.0
        delay = max(delay, minimum_delay)
        if delay > 0:
            await sleep_fn(delay)

    is_timeout = isinstance(last_exc, httpx.TimeoutException)
    detail = redact_text(str(last_exc)) if last_exc is not None else "Upstream transport error"
    raise UpstreamNetworkError(
        (
            "The remote service did not respond in time after multiple attempts. "
            "Please check network connectivity and try again."
            if is_timeout
            else "We could not maintain a network connection to the remote service. "
            "Please try again shortly."
        ),
        status_code=504 if is_timeout else 502,
        error_title="Upstream connection timed out" if is_timeout else "Upstream connection error",
        technical_detail=detail,
        code="TIMEOUT" if is_timeout else "CONNECTION_FAILED",
    ) from last_exc


def write_headers(key: str | None) -> dict[str, str]:
    """Send the configured key unchanged. Never negotiate against a mutation."""
    return {"Idempotency-Key": key} if key else {}
