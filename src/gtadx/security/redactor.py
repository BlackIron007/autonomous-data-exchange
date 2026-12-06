"""Secret and sensitive payload redaction helpers."""

from __future__ import annotations

import re
from typing import Any
from urllib.parse import urlparse, urlunparse

_SENSITIVE_KEYS = frozenset(
    {
        "password",
        "passwd",
        "secret",
        "client_secret",
        "token",
        "access_token",
        "refresh_token",
        "api_key",
        "apikey",
        "authorization",
        "private_key",
        "connection_string",
    }
)

_BEARER_RE = re.compile(r"(Bearer\s+)[A-Za-z0-9\-._~+/]+=*", re.IGNORECASE)
_CREDENTIAL_URL_RE = re.compile(r"([a-zA-Z][a-zA-Z0-9+.-]*://)([^/\s:@]+):([^\s@]+)@")


def redact_url(url: str) -> str:
    """Strip userinfo credentials from a database or HTTP URL."""
    parsed = urlparse(url)
    if parsed.password is None and parsed.username is None:
        return url
    host = parsed.hostname or ""
    if ":" in host:
        host = f"[{host}]"
    netloc = f"{host}:{parsed.port}" if parsed.port else host
    if parsed.username:
        netloc = f"***:***@{netloc}"
    return urlunparse(parsed._replace(netloc=netloc))


def redact_text(text: str) -> str:
    """Redact inline Bearer tokens and credentialed URLs from text."""
    cleaned = _BEARER_RE.sub(r"\1[REDACTED]", text)
    return _CREDENTIAL_URL_RE.sub(r"\1***:***@", cleaned)


def redact_dict(payload: dict[str, Any]) -> dict[str, Any]:
    """Recursively mask sensitive keys in a mapping for safe logging or metadata output."""
    redacted: dict[str, Any] = {}
    for key, value in payload.items():
        if key.lower() in _SENSITIVE_KEYS:
            redacted[key] = "[REDACTED]"
        elif isinstance(value, dict):
            redacted[key] = redact_dict(value)
        elif isinstance(value, list):
            redacted[key] = [
                redact_dict(item) if isinstance(item, dict) else item for item in value
            ]
        elif isinstance(value, str):
            redacted[key] = redact_text(redact_url(value) if "://" in value else value)
        else:
            redacted[key] = value
    return redacted
