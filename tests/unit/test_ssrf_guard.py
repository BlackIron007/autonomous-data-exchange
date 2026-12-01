"""Unit tests for SSRF protection and secret redaction."""

from __future__ import annotations

import socket

import httpx
import pytest

from gtadx.security.redactor import redact_dict, redact_url
from gtadx.security.ssrf import (
    SSRFBlockedError,
    create_guarded_async_client,
    validate_url,
)


def test_ssrf_blocks_private_loopback_link_local_and_cgnat() -> None:
    for blocked in [
        "http://127.0.0.1:8000/openapi.json",
        "http://10.0.0.1/api",
        "http://172.16.5.4/api",
        "http://192.168.1.10/api",
        "http://169.254.169.254/latest/meta-data/",
        "http://100.64.1.2/internal",
        "http://[::1]:8080/api",
    ]:
        with pytest.raises(SSRFBlockedError):
            validate_url(blocked, allow_private_network=False)
        assert validate_url(blocked, allow_private_network=True) == blocked


def test_ssrf_blocks_dns_rebinding_to_private_ip() -> None:
    def fake_resolver(host: str, port: int, type: int = 0):
        return [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("169.254.169.254", port))]

    with pytest.raises(SSRFBlockedError):
        validate_url("https://evil-rebind.example.com/data", resolver=fake_resolver)


@pytest.mark.asyncio
async def test_ssrf_guarded_transport_blocks_redirect_to_metadata() -> None:
    def fake_public_dns(host: str, port: int, type: int = 0):
        return [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("93.184.216.34", port))]

    async def redirect_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            302,
            headers={"Location": "http://169.254.169.254/latest/meta-data/"},
        )

    async with create_guarded_async_client(
        base_url="https://api.example.com",
        allow_private_network=False,
        inner_transport=httpx.MockTransport(redirect_handler),
        resolver=fake_public_dns,
    ) as client:
        with pytest.raises(SSRFBlockedError):
            await client.get("/start")


def test_secret_redactor_strips_credentials() -> None:
    assert redact_url("postgresql://admin:s3cr3t@db.example.com:5432/prod") == (
        "postgresql://***:***@db.example.com:5432/prod"
    )
    cleaned = redact_dict(
        {
            "api_key": "abc-123",
            "nested": {"authorization": "Bearer eyJ123", "uri": "postgres://u:p@host/db"},
        }
    )
    assert cleaned["api_key"] == "[REDACTED]"
    assert cleaned["nested"]["authorization"] == "[REDACTED]"
    assert cleaned["nested"]["uri"] == "postgres://***:***@host/db"
