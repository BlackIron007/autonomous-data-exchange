"""DNS-rebinding-safe SSRF protection for outbound connector HTTP calls."""

from __future__ import annotations

import asyncio
import contextlib
import contextvars
import ipaddress
import re
import socket
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any
from urllib.parse import quote, unquote, urlparse

import httpx
from sqlalchemy.engine.url import make_url

_WIN_DRIVE_RE = re.compile(r"^[A-Za-z]:[/\\]")
_SQLITE_EXT_RE = re.compile(r"\.(?:sqlite|sqlite3|db)$", re.IGNORECASE)

_CGNAT_NETWORK = ipaddress.ip_network("100.64.0.0/10")
_IPV6_UNIQUE_LOCAL = ipaddress.ip_network("fc00::/7")

ResolverFn = Callable[..., list[tuple[Any, Any, Any, Any, tuple[Any, ...]]]]
_ACTIVE_RESOLVER: contextvars.ContextVar[ResolverFn | None] = contextvars.ContextVar(
    "gtadx_active_resolver", default=None
)
_SKIP_BASE_URL_VALIDATION: contextvars.ContextVar[bool] = contextvars.ContextVar(
    "gtadx_skip_base_url_validation", default=False
)


@contextlib.contextmanager
def use_ssrf_resolver(resolver: ResolverFn | None) -> Iterator[None]:
    """Bind a task-local DNS resolver for SSRF validation when callers omit resolver."""
    if resolver is None:
        yield
        return
    token = _ACTIVE_RESOLVER.set(resolver)
    try:
        yield
    finally:
        _ACTIVE_RESOLVER.reset(token)


@contextlib.contextmanager
def skip_base_url_validation() -> Iterator[None]:
    """Skip synchronous base_url validation when async validation already ran."""
    token = _SKIP_BASE_URL_VALIDATION.set(True)
    try:
        yield
    finally:
        _SKIP_BASE_URL_VALIDATION.reset(token)


def _resolve_fn(resolver: ResolverFn | None) -> ResolverFn:
    return resolver or _ACTIVE_RESOLVER.get() or socket.getaddrinfo


_SQL_DEFAULT_PORTS: dict[str, int] = {
    "postgresql": 5432,
    "postgres": 5432,
    "mysql": 3306,
    "mariadb": 3306,
    "mssql": 1433,
    "oracle": 1521,
    "redshift": 5439,
    "clickhouse": 8123,
}


class SSRFBlockedError(PermissionError):
    """Raised when an outbound request targets a private, loopback, or link-local address."""


class SSRFResolutionError(SSRFBlockedError):
    """Raised when DNS resolution fails or returns no addresses for a public hostname."""


def is_ip_restricted(ip: ipaddress.IPv4Address | ipaddress.IPv6Address) -> bool:
    """Return True if IP falls in loopback, private, link-local, CGNAT, or reserved ranges."""
    if isinstance(ip, ipaddress.IPv6Address) and ip.ipv4_mapped is not None:
        ip = ip.ipv4_mapped
    if (
        ip.is_private
        or ip.is_loopback
        or ip.is_link_local
        or ip.is_multicast
        or ip.is_reserved
        or ip.is_unspecified
    ):
        return True
    if isinstance(ip, ipaddress.IPv4Address) and ip in _CGNAT_NETWORK:
        return True
    return isinstance(ip, ipaddress.IPv6Address) and ip in _IPV6_UNIQUE_LOCAL


def _validate_host_against_ssrf(
    hostname: str,
    port: int,
    *,
    resolver: ResolverFn | None = None,
) -> None:
    """Validate literal IP or DNS-resolved IPs against restricted SSRF ranges."""
    try:
        literal_ip = ipaddress.ip_address(hostname)
    except ValueError:
        literal_ip = None

    if literal_ip is not None:
        if is_ip_restricted(literal_ip):
            raise SSRFBlockedError(
                f"Blocked restricted IP literal {literal_ip} "
                "(pass --allow-private-network to override)"
            )
        return

    active_resolver = _resolve_fn(resolver)
    try:
        addr_infos = active_resolver(hostname, port, type=socket.SOCK_STREAM)
    except OSError as exc:
        raise SSRFResolutionError(f"DNS resolution failed for {hostname!r}: {exc}") from exc

    if not addr_infos:
        raise SSRFResolutionError(f"DNS returned no addresses for {hostname!r}")

    for info in addr_infos:
        sockaddr = info[4]
        raw_ip = str(sockaddr[0]).split("%")[0]
        resolved_ip = ipaddress.ip_address(raw_ip)
        if is_ip_restricted(resolved_ip):
            raise SSRFBlockedError(
                f"Blocked host {hostname!r} resolving to restricted IP {resolved_ip} "
                "(pass --allow-private-network to override)"
            )


def validate_url(
    url: str,
    *,
    allow_private_network: bool = False,
    resolver: ResolverFn | None = None,
) -> str:
    """Validate URL scheme and resolved IP addresses against SSRF policy."""
    parsed = urlparse(url)
    if parsed.scheme not in {"http", "https"}:
        raise SSRFBlockedError(f"Unsupported URL scheme for connector: {parsed.scheme!r}")
    hostname = parsed.hostname
    if not hostname:
        raise SSRFBlockedError("URL has no hostname")

    if allow_private_network:
        return url

    port = parsed.port or (443 if parsed.scheme == "https" else 80)
    _validate_host_against_ssrf(hostname, port, resolver=resolver)
    return url


async def validate_url_async(
    url: str,
    *,
    allow_private_network: bool = False,
    resolver: ResolverFn | None = None,
) -> str:
    """Non-blocking async wrapper around validate_url using asyncio.to_thread."""
    active_resolver = _resolve_fn(resolver)
    return await asyncio.to_thread(
        validate_url,
        url,
        allow_private_network=allow_private_network,
        resolver=active_resolver,
    )


def _format_sqlite_path_uri(raw_path: str) -> str:
    """Canonicalize Windows, macOS, and Linux SQLite paths into valid SQLAlchemy URIs."""
    decoded = unquote(raw_path).replace("\\", "/").strip()
    if decoded.startswith("file:"):
        decoded = decoded[5:]
    # Strip extra leading slashes in ///~ or //~ while preserving genuine POSIX /Users/...
    if decoded.startswith("/~"):
        decoded = decoded.lstrip("/")
    if decoded.startswith("~"):
        decoded = str(Path(decoded).expanduser()).replace("\\", "/")
    # Normalize spurious leading slash before Windows drive letter (e.g., /C:/path -> C:/path)
    if len(decoded) >= 3 and decoded[0] == "/" and decoded[2] == ":" and decoded[1].isalpha():
        decoded = decoded[1:]
    if len(decoded) >= 2 and decoded[1] == ":" and decoded[0].isalpha():
        return f"sqlite:///{quote(decoded, safe='/:')}"
    if decoded.startswith("/"):
        # POSIX absolute path requires 4 slashes: sqlite:////Users/alice/My%20Data/app.sqlite
        trimmed = "/" + decoded.lstrip("/")
        return f"sqlite:///{quote(trimmed, safe='/:')}"
    return f"sqlite:///{quote(decoded, safe='/:')}"


def normalize_sql_uri(uri: str) -> str:
    """Normalize quotes, OS paths (Windows/macOS/Linux), tilde expansion & URL spacing."""
    cleaned = (uri or "").strip()
    if len(cleaned) >= 2 and (
        (cleaned.startswith('"') and cleaned.endswith('"'))
        or (cleaned.startswith("'") and cleaned.endswith("'"))
    ):
        cleaned = cleaned[1:-1].strip()
    if not cleaned:
        return cleaned

    lower = cleaned.lower()
    if lower.startswith("sqlite:"):
        rest = cleaned[len("sqlite:") :]
        if rest == ":memory:" or rest == "///:memory:" or rest.startswith("///file::memory:"):
            return "sqlite:///:memory:" if rest == ":memory:" else f"sqlite:///{rest.lstrip('/')}"
        if rest.startswith("////"):
            return _format_sqlite_path_uri("/" + rest[4:].lstrip("/"))
        if rest.startswith("///"):
            tail = rest[3:]
            # Keep / prefix only when POSIX path starts right after sqlite:/// (i.e. sqlite:////)
            return _format_sqlite_path_uri(tail)
        if rest.startswith("//") and len(rest) >= 4 and rest[3] == ":":
            return _format_sqlite_path_uri(rest[2:])
        if rest.startswith("/") and not rest.startswith("//"):
            return _format_sqlite_path_uri(rest)
        return cleaned

    if "://" not in cleaned and (
        _WIN_DRIVE_RE.match(cleaned)
        or _SQLITE_EXT_RE.search(cleaned)
        or cleaned == "~"
        or cleaned.startswith(("/", "./", "../", "~/", "~\\", ".\\", "..\\"))
    ):
        return _format_sqlite_path_uri(cleaned)

    return cleaned


def validate_sql_uri(
    uri: str,
    *,
    allow_private_network: bool = False,
    must_exist_sqlite: bool = False,
    resolver: ResolverFn | None = None,
) -> str:
    """Validate SQL URI syntax, SSRF host safety, and optional source SQLite file existence."""
    if not uri or not uri.strip():
        raise ValueError("Database connection string cannot be empty")
    normalized_uri = normalize_sql_uri(uri)
    if not normalized_uri:
        raise ValueError("Database connection string cannot be empty")
    try:
        parsed_url = make_url(normalized_uri)
    except Exception as exc:
        raise ValueError(f"Invalid database connection string: {exc}") from exc

    backend = parsed_url.get_backend_name().lower()
    if backend == "sqlite" or parsed_url.drivername.lower().startswith("sqlite"):
        db_raw = parsed_url.database
        mode = str(parsed_url.query.get("mode", "")).lower()
        if db_raw in {None, "", ":memory:"} or mode == "memory":
            if db_raw in {None, ""} and mode != "memory":
                raise ValueError("SQLite connection string must specify a database file path")
            return normalized_uri
        if db_raw.startswith("file::memory:"):
            return normalized_uri
        db_str = unquote(db_raw)
        if db_str.startswith("file:"):
            db_str = db_str[5:]
        if len(db_str) >= 3 and db_str[0] in {"/", "\\"} and db_str[2] == ":":
            db_str = db_str[1:]
        db_path = Path(db_str).expanduser()
        if must_exist_sqlite and not db_path.is_file():
            raise FileNotFoundError(f"SQLite database file not found: {db_path}")
        return normalized_uri

    if allow_private_network:
        return normalized_uri

    host = parsed_url.host
    if not host:
        raise SSRFBlockedError(f"Database URI for {backend!r} has no hostname")
    port = parsed_url.port or _SQL_DEFAULT_PORTS.get(backend, 5432)
    _validate_host_against_ssrf(host, port, resolver=resolver)
    return normalized_uri


async def validate_sql_uri_async(
    uri: str,
    *,
    allow_private_network: bool = False,
    must_exist_sqlite: bool = False,
    resolver: ResolverFn | None = None,
) -> str:
    """Non-blocking async wrapper around validate_sql_uri using asyncio.to_thread."""
    active_resolver = _resolve_fn(resolver)
    return await asyncio.to_thread(
        validate_sql_uri,
        uri,
        allow_private_network=allow_private_network,
        must_exist_sqlite=must_exist_sqlite,
        resolver=active_resolver,
    )


_POOL_LIMITS = httpx.Limits(max_connections=20, max_keepalive_connections=10)


class SSRFGuardedTransport(httpx.AsyncBaseTransport):
    """httpx AsyncBaseTransport validating every request and redirect hop against SSRF."""

    def __init__(
        self,
        *,
        allow_private_network: bool = False,
        inner: httpx.AsyncBaseTransport | None = None,
        resolver: ResolverFn | None = None,
    ) -> None:
        self.allow_private_network = allow_private_network
        self._inner = inner or httpx.AsyncHTTPTransport(limits=_POOL_LIMITS)
        self._resolver = resolver

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        await validate_url_async(
            str(request.url),
            allow_private_network=self.allow_private_network,
            resolver=self._resolver,
        )
        return await self._inner.handle_async_request(request)

    async def aclose(self) -> None:
        await self._inner.aclose()


SSRFGuardedAsyncTransport = SSRFGuardedTransport


def create_guarded_async_client(
    *,
    base_url: str = "",
    allow_private_network: bool = False,
    inner_transport: httpx.AsyncBaseTransport | None = None,
    resolver: ResolverFn | None = None,
    timeout: float | httpx.Timeout = 30.0,
    limits: httpx.Limits = _POOL_LIMITS,
    validate_base_url: bool = True,
    follow_redirects: bool = True,
) -> httpx.AsyncClient:
    """Create an httpx.AsyncClient protected by SSRFGuardedTransport (including redirect hops)."""
    if base_url and validate_base_url and not _SKIP_BASE_URL_VALIDATION.get():
        validate_url(
            base_url,
            allow_private_network=allow_private_network,
            resolver=resolver,
        )
    inner = (
        inner_transport
        if inner_transport is not None
        else httpx.AsyncHTTPTransport(limits=limits)
    )
    transport = SSRFGuardedTransport(
        allow_private_network=allow_private_network,
        inner=inner,
        resolver=resolver,
    )
    return httpx.AsyncClient(
        base_url=base_url,
        transport=transport,
        follow_redirects=follow_redirects,
        timeout=timeout,
        limits=limits,
    )
