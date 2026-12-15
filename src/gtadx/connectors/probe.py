"""Universal HTTP endpoint normalization, redirect resolution, and protocol probing."""

from __future__ import annotations

import asyncio
from typing import Any
from urllib.parse import urlparse

import httpx
from pydantic import BaseModel

_UI_CONSOLE_SEGMENTS = frozenset(
    {
        "lightning",
        "app",
        "ui",
        "ui2",
        "flp",
        "console",
        "portal",
        "dashboard",
        "home",
        "login",
        "signin",
        "sign-in",
        "sso",
        "settings",
        "setup",
        "one",
        "index.html",
        "flp.html",
        "nav_to.do",
    }
)
_UI_FILE_SUFFIXES = (".do", ".html", ".htm", ".aspx", ".jsp")
_PROBE_OVERALL_SECONDS = 12.0
_PROBE_TIMEOUT = httpx.Timeout(connect=6.0, read=8.0, write=8.0, pool=6.0)
DISCOVERY_OVERALL_SECONDS = 30.0
DISCOVERY_TIMEOUT = httpx.Timeout(connect=10.0, read=25.0, write=15.0, pool=10.0)


class NormalizedEndpoint(BaseModel):
    """Canonicalized HTTP endpoint alongside ordered fallback roots for probing."""

    raw_url: str
    origin: str
    normalized_url: str
    stripped_console_path: bool = False
    candidate_roots: list[str]


def normalize_web_endpoint_url(raw_url: str) -> NormalizedEndpoint:
    """Strip browser UI paths, fragments, and query strings from pasted web URLs."""
    text = raw_url.strip()
    parsed = urlparse(text)
    scheme = parsed.scheme.lower()
    if scheme not in {"http", "https"} or not parsed.netloc:
        raise ValueError(
            f"Endpoint URL must use http:// or https:// with a valid host: {raw_url!r}"
        )

    origin = f"{scheme}://{parsed.netloc}"
    segments = [seg for seg in parsed.path.split("/") if seg]
    stripped_console_path = False
    clean_segments = list(segments)

    for idx, seg in enumerate(segments):
        low = seg.lower()
        if low in _UI_CONSOLE_SEGMENTS or any(low.endswith(sfx) for sfx in _UI_FILE_SUFFIXES):
            clean_segments = segments[:idx]
            stripped_console_path = True
            break

    clean_path = ("/" + "/".join(clean_segments)) if clean_segments else ""
    normalized_url = f"{origin}{clean_path}"
    raw_without_qf = f"{origin}{'/' + '/'.join(segments) if segments else ''}"

    candidates: list[str] = [normalized_url]
    if normalized_url != origin:
        candidates.append(origin)
    if raw_without_qf and raw_without_qf not in candidates and not stripped_console_path:
        candidates.append(raw_without_qf)

    return NormalizedEndpoint(
        raw_url=text,
        origin=origin,
        normalized_url=normalized_url,
        stripped_console_path=stripped_console_path,
        candidate_roots=list(dict.fromkeys(candidates)),
    )


def _join_root(root: str, suffix: str) -> str:
    clean_root = root.rstrip("/")
    if not suffix:
        return clean_root or "/"
    return f"{clean_root}{suffix}"


def _derive_canonical_base(
    response: httpx.Response,
    matched_suffix: str,
    fallback_base: str,
) -> str:
    """Resolve canonical base URL when SSRF-guarded redirects land on a different origin/path."""
    if not getattr(response, "history", None):
        return fallback_base
    final_str = str(response.url).rstrip("/")
    if matched_suffix and final_str.endswith(matched_suffix.rstrip("/")):
        derived = final_str[: len(final_str) - len(matched_suffix.rstrip("/"))].rstrip("/")
        if derived:
            return derived
    parsed = urlparse(final_str)
    if parsed.scheme and parsed.netloc:
        base = f"{parsed.scheme.lower()}://{parsed.netloc}"
        return f"{base}{parsed.path}".rstrip("/") if not matched_suffix else base
    return fallback_base


async def run_auto_protocol_probes(
    probe_client: httpx.AsyncClient,
    *,
    normalized: NormalizedEndpoint,
    auth_headers: dict[str, str],
    overall_timeout: float = _PROBE_OVERALL_SECONDS,
) -> list[tuple[str, str, Any]]:
    """Probe OpenAPI, OData, and GraphQL endpoints concurrently across candidate roots."""
    probe_plan: list[tuple[str, str, Any]] = []
    # Deduplicate resolved URL targets so we never probe the exact same URL twice.
    seen_targets: set[tuple[str, str]] = set()

    for root in normalized.candidate_roots:
        for proto_tag, suffix, method, body in (
            ("openapi3:/openapi.json", "/openapi.json", "GET", None),
            ("openapi3:/swagger.json", "/swagger.json", "GET", None),
            ("openapi3:/v3/api-docs", "/v3/api-docs", "GET", None),
            ("odata:/$metadata", "/$metadata", "GET", None),
            ("graphql:", "", "POST", {"query": "{ __schema { queryType { name } } }"}),
        ):
            target = _join_root(root, suffix)
            key = (proto_tag, target)
            if key in seen_targets:
                continue
            seen_targets.add(key)
            if method == "GET":
                probe_plan.append(
                    (proto_tag, root, probe_client.get(target, headers=auth_headers))
                )
            else:
                probe_plan.append(
                    (proto_tag, root, probe_client.post(target, json=body, headers=auth_headers))
                )

        if not root.rstrip("/").endswith("/graphql"):
            gql_target = _join_root(root, "/graphql")
            gql_key = ("graphql:/graphql", gql_target)
            if gql_key not in seen_targets:
                seen_targets.add(gql_key)
                probe_plan.append(
                    (
                        "graphql:/graphql",
                        root,
                        probe_client.post(
                            gql_target,
                            json={"query": "{ __schema { queryType { name } } }"},
                            headers=auth_headers,
                        ),
                    )
                )

    base_target = normalized.normalized_url.rstrip("/") or "/"
    probe_plan.append(
        (
            "base:/",
            normalized.normalized_url,
            probe_client.get(base_target, headers=auth_headers),
        )
    )

    raw_res = await asyncio.wait_for(
        asyncio.gather(*(coro for _, _, coro in probe_plan), return_exceptions=True),
        timeout=overall_timeout,
    )
    return [
        (label, root, res)
        for (label, root, _), res in zip(probe_plan, raw_res, strict=True)
    ]


async def probe_declared_profile_reachability(
    probe_client: httpx.AsyncClient,
    *,
    normalized: NormalizedEndpoint,
    probe_paths: list[str],
    auth_headers: dict[str, str],
    overall_timeout: float = _PROBE_OVERALL_SECONDS,
    transient_attempts: int = 1,
) -> tuple[httpx.Response, str]:
    """Probe declarative profile probe_paths first (avoiding root HTML login traps), then base."""
    base_root = normalized.normalized_url.rstrip("/")
    targets: list[tuple[str, str]] = []
    for path in probe_paths:
        suffix = path if path.startswith("/") else f"/{path}"
        targets.append((suffix, _join_root(base_root, suffix)))
    targets.append(("", base_root or "/"))

    attempts = max(1, int(transient_attempts))
    live_resp: httpx.Response | None = None
    resolved_base = base_root
    for suffix, target in targets:
        candidate_resp: httpx.Response | None = None
        for attempt in range(attempts):
            try:
                candidate_resp = await asyncio.wait_for(
                    probe_client.get(target, headers=auth_headers),
                    timeout=overall_timeout,
                )
                break
            except UnicodeEncodeError as exc:
                raise ValueError(
                    "Access token or credential contains invalid characters, line breaks, or "
                    "terminal borders. Copy only the raw token text and try again."
                ) from exc
            except (httpx.ConnectTimeout, httpx.ConnectError, httpx.RemoteProtocolError):
                if attempt + 1 >= attempts:
                    raise
                await asyncio.sleep(0.5)
        assert candidate_resp is not None
        live_resp = candidate_resp
        resolved_base = _derive_canonical_base(candidate_resp, suffix, base_root)
        if candidate_resp.status_code != 404:
            break
    assert live_resp is not None
    return live_resp, resolved_base or base_root
