"""Shared HTTP connection pooling and transient transport retry helpers."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from typing import TYPE_CHECKING, Any

import httpx

from gtadx.auth.oauth import execute_with_auth_refresh
from gtadx.security.redactor import redact_text

if TYPE_CHECKING:
    from gtadx.auth.broker import ConnectionBroker

SleepFn = Callable[[float], Awaitable[Any]]

DEFAULT_TRANSIENT_BACKOFF: tuple[float, ...] = (0.5, 1.5)
POOL_LIMITS = httpx.Limits(max_connections=20, max_keepalive_connections=10)

_ALWAYS_RETRYABLE_ERRORS = (
    httpx.ConnectTimeout,
    httpx.ConnectError,
    httpx.RemoteProtocolError,
)
_IDEMPOTENT_METHODS = frozenset({"GET", "HEAD", "OPTIONS"})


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
    read_only: bool | None = None,
    sleep_fn: SleepFn = asyncio.sleep,
    **request_kwargs: Any,
) -> httpx.Response:
    """Execute HTTP request with OAuth 401 auto-refresh and bounded transient transport retries."""
    attempts = max(1, int(max_attempts))
    can_retry_read_timeout = idempotent or method.upper() in _IDEMPOTENT_METHODS
    # Keep this per request, including a 401 refresh. A redirect can replay the
    # mutation or replace its acknowledgement with an unrelated receipt.
    if read_only is None:
        read_only = method.upper() in _IDEMPOTENT_METHODS
    if not read_only:
        request_kwargs["follow_redirects"] = False
    last_exc: Exception | None = None

    for attempt in range(attempts):
        try:
            return await execute_with_auth_refresh(
                client,
                method,
                url,
                broker=broker,
                auth_profile=auth_profile,
                token_client=token_client,
                headers=headers,
                **request_kwargs,
            )
        except _ALWAYS_RETRYABLE_ERRORS as exc:
            last_exc = exc
            if isinstance(exc, httpx.RemoteProtocolError) and not can_retry_read_timeout:
                # The peer may have committed before closing the connection.
                break
        except httpx.ReadTimeout as exc:
            if not can_retry_read_timeout:
                raise UpstreamNetworkError(
                    "The remote service took too long to reply to a write request.",
                    status_code=504,
                    error_title="Upstream service timed out",
                    technical_detail=redact_text(str(exc)),
                    code="TIMEOUT",
                ) from exc
            last_exc = exc
        except httpx.TimeoutException as exc:
            last_exc = exc
            if not can_retry_read_timeout:
                raise UpstreamNetworkError(
                    "The remote service timed out while processing the request.",
                    status_code=504,
                    error_title="Upstream service timed out",
                    technical_detail=redact_text(str(exc)),
                    code="TIMEOUT",
                ) from exc

        if attempt + 1 >= attempts:
            break
        delay = backoff_delays[min(attempt, len(backoff_delays) - 1)] if backoff_delays else 0.0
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


def is_idempotency_unsupported_response(resp: Any) -> bool:
    """Return True when HTTP 400/422 indicates the endpoint rejects Idempotency-Key."""
    status_code = getattr(resp, "status_code", None)
    if status_code not in {400, 422}:
        return False
    try:
        raw_text = str(getattr(resp, "text", "") or "")
    except Exception:
        raw_text = ""
    low = raw_text.lower()
    if "idempotency_not_supported" in low:
        return True
    return "idempotency" in low and (
        "not supported" in low
        or "unsupported" in low
        or "not_supported" in low
        or "invalid" in low
    )


async def send_with_idempotency_fallback(
    connector: Any,
    *,
    idempotency_key: str | None,
    send_fn: Callable[[dict[str, str]], Awaitable[Any]],
) -> Any:
    """Attach Idempotency-Key when supported; cache False and retry once if rejected."""
    use_idem = bool(idempotency_key and getattr(connector, "_supports_idempotency_key", True))
    headers = {"Idempotency-Key": str(idempotency_key)} if use_idem else {}
    resp = await send_fn(headers)
    if use_idem and is_idempotency_unsupported_response(resp):
        connector._supports_idempotency_key = False
        resp = await send_fn({})
    return resp
