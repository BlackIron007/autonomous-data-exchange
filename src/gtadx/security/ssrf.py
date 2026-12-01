"""DNS-rebinding-safe SSRF protection for outbound connector HTTP calls."""

from __future__ import annotations

import ipaddress
import socket
from collections.abc import Callable
from typing import Any
from urllib.parse import urlparse

import httpx

_CGNAT_NETWORK = ipaddress.ip_network("100.64.0.0/10")
_IPV6_UNIQUE_LOCAL = ipaddress.ip_network("fc00::/7")

ResolverFn = Callable[..., list[tuple[Any, Any, Any, Any, tuple[Any, ...]]]]


class SSRFBlockedError(PermissionError):
    """Raised when an outbound request targets a private, loopback, or link-local address."""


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


def validate_url(
    url: str,
    *,
    allow_private_network: bool = False,
    resolver: ResolverFn = socket.getaddrinfo,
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
        return url

    try:
        addr_infos = resolver(hostname, port, type=socket.SOCK_STREAM)
    except OSError as exc:
        raise SSRFBlockedError(f"DNS resolution failed for {hostname!r}: {exc}") from exc

    if not addr_infos:
        raise SSRFBlockedError(f"DNS returned no addresses for {hostname!r}")

    for info in addr_infos:
        sockaddr = info[4]
        raw_ip = str(sockaddr[0]).split("%")[0]
        resolved_ip = ipaddress.ip_address(raw_ip)
        if is_ip_restricted(resolved_ip):
            raise SSRFBlockedError(
                f"Blocked host {hostname!r} resolving to restricted IP {resolved_ip} "
                "(pass --allow-private-network to override)"
            )
    return url


class SSRFGuardedTransport(httpx.AsyncBaseTransport):
    """httpx AsyncBaseTransport validating every request and redirect hop against SSRF."""

    def __init__(
        self,
        *,
        allow_private_network: bool = False,
        inner: httpx.AsyncBaseTransport | None = None,
        resolver: ResolverFn = socket.getaddrinfo,
    ) -> None:
        self.allow_private_network = allow_private_network
        self._inner = inner or httpx.AsyncHTTPTransport()
        self._resolver = resolver

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        validate_url(
            str(request.url),
            allow_private_network=self.allow_private_network,
            resolver=self._resolver,
        )
        return await self._inner.handle_async_request(request)

    async def aclose(self) -> None:
        await self._inner.aclose()


def create_guarded_async_client(
    *,
    base_url: str = "",
    allow_private_network: bool = False,
    inner_transport: httpx.AsyncBaseTransport | None = None,
    resolver: ResolverFn = socket.getaddrinfo,
    timeout: float = 30.0,
) -> httpx.AsyncClient:
    """Create an httpx.AsyncClient protected by SSRFGuardedTransport (including redirect hops)."""
    if base_url:
        validate_url(
            base_url,
            allow_private_network=allow_private_network,
            resolver=resolver,
        )
    transport = SSRFGuardedTransport(
        allow_private_network=allow_private_network,
        inner=inner_transport,
        resolver=resolver,
    )
    return httpx.AsyncClient(
        base_url=base_url,
        transport=transport,
        follow_redirects=True,
        timeout=timeout,
    )
