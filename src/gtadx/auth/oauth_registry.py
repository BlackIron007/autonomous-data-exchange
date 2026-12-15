"""Universal config-driven OAuth 2.0 / OIDC provider registry and RFC 8414 discovery."""

from __future__ import annotations

import json
import os
import re
from importlib.resources import files
from typing import Any
from urllib.parse import urlparse, urlunparse

import httpx
import yaml
from pydantic import BaseModel, Field

from gtadx.security.ssrf import (
    ResolverFn,
    SSRFBlockedError,
    SSRFResolutionError,
    create_guarded_async_client,
    validate_url_async,
)

_ENV_PROVIDER_CLIENT_RE = re.compile(r"^GTADX_OAUTH_([A-Z0-9_]+)_CLIENT_ID$")
_DISCOVERY_TIMEOUT = httpx.Timeout(connect=3.0, read=5.0, write=5.0, pool=3.0)


def _split_csv_or_space(raw: str | None) -> list[str]:
    if not raw:
        return []
    tokens = [tok.strip() for tok in re.split(r"[\s,]+", raw.strip()) if tok.strip()]
    return list(dict.fromkeys(tokens))


def _parse_bool(raw: str | bool | None, default: bool = False) -> bool:
    if isinstance(raw, bool):
        return raw
    if raw is None:
        return default
    norm = str(raw).strip().lower()
    if norm in {"1", "true", "yes", "on"}:
        return True
    if norm in {"0", "false", "no", "off"}:
        return False
    return default


def _normalize_prompt(raw: Any) -> str | None:
    if raw is None:
        return None
    return str(raw).strip() or None


def _load_declarative_templates() -> dict[str, dict[str, Any]]:
    """Load optional non-secret public OAuth endpoint templates from package YAML."""
    try:
        resource = files("gtadx.profiles").joinpath("oauth_templates.yaml")
        raw = resource.read_text(encoding="utf-8")
    except Exception:
        return {}
    parsed = yaml.safe_load(raw) or {}
    if not isinstance(parsed, dict):
        return {}
    raw_templates = parsed.get("templates", parsed)
    if not isinstance(raw_templates, dict):
        return {}
    out: dict[str, dict[str, Any]] = {}
    for slug, cfg in raw_templates.items():
        if isinstance(slug, str) and isinstance(cfg, dict):
            out[slug.strip().lower()] = dict(cfg)
    return out


class OAuthPublicProvider(BaseModel):
    """Non-secret OAuth provider summary safe for browser / UI rendering."""

    id: str
    label: str
    supports_custom_domain: bool = False
    tile_hints: list[str] = Field(default_factory=list)
    scopes: list[str] = Field(default_factory=list)
    default_protocol: str | None = None
    default_profile_template: str | None = None
    prompt: str | None = "login"
    api_base_url: str | None = None
    install_url: str | None = None
    requires_discovery: bool = False


def _validate_https_install_url(raw_url: Any) -> str | None:
    """Validate optional 1-click connector install URLs strictly as HTTPS URLs."""
    if raw_url is None:
        return None
    candidate = str(raw_url).strip()
    if not candidate:
        return None
    parsed = urlparse(candidate)
    if parsed.scheme.lower() != "https" or not parsed.netloc:
        return None
    return candidate


class OAuthProviderConfig(BaseModel):
    """Internal config-driven OAuth 2.0 / OIDC provider definition."""

    id: str
    label: str
    authorize_url: str = ""
    token_url: str = ""
    issuer_url: str | None = None
    api_base_url: str | None = None
    install_url: str | None = None
    client_id: str
    client_secret: str | None = Field(default=None, repr=False)
    scopes: list[str] = Field(default_factory=list)
    supports_custom_domain: bool = False
    custom_domain_replaces_oauth_host: bool = False
    tile_hints: list[str] = Field(default_factory=list)
    default_protocol: str | None = None
    default_profile_template: str | None = None
    prompt: str | None = "login"

    def to_public(self) -> OAuthPublicProvider:
        return OAuthPublicProvider(
            id=self.id,
            label=self.label,
            supports_custom_domain=self.supports_custom_domain,
            tile_hints=list(self.tile_hints),
            scopes=list(self.scopes),
            default_protocol=self.default_protocol,
            default_profile_template=self.default_profile_template,
            api_base_url=self.api_base_url,
            install_url=_validate_https_install_url(self.install_url),
            requires_discovery=bool(
                (not self.authorize_url or not self.token_url or "{instance}" in self.authorize_url)
                and (self.issuer_url or self.supports_custom_domain)
            ),
        )


class OAuthDiscoveryMetadata(BaseModel):
    """Validated RFC 8414 / OIDC discovery endpoints."""

    issuer: str | None = None
    authorization_endpoint: str
    token_endpoint: str
    scopes_supported: list[str] = Field(default_factory=list)
    discovered_from: str


def _build_well_known_candidates(issuer_url: str) -> list[str]:
    parsed = urlparse(issuer_url.strip())
    scheme = parsed.scheme.lower()
    netloc = parsed.netloc
    base_path = parsed.path.rstrip("/")
    candidates: list[str] = []
    # OIDC Discovery appends /.well-known/openid-configuration cleanly after issuer path.
    candidates.append(f"{scheme}://{netloc}{base_path}/.well-known/openid-configuration")
    if base_path:
        # Path-inserted variants (RFC 8414 Section 3 and OIDC fallback).
        candidates.append(f"{scheme}://{netloc}/.well-known/openid-configuration{base_path}")
        candidates.append(
            f"{scheme}://{netloc}/.well-known/oauth-authorization-server{base_path}"
        )
    candidates.append(f"{scheme}://{netloc}{base_path}/.well-known/oauth-authorization-server")
    return list(dict.fromkeys(candidates))


def _ensure_http_https(url: str) -> str:
    parsed = urlparse(url.strip())
    if parsed.scheme.lower() not in {"http", "https"} or not parsed.netloc:
        raise ValueError(f"OAuth URL must use http or https with a valid host: {url!r}")
    return url.strip()


async def discover_oauth_metadata(
    issuer_url: str,
    *,
    allow_private_network: bool = False,
    inner_transport: httpx.AsyncBaseTransport | None = None,
    resolver: ResolverFn | None = None,
) -> OAuthDiscoveryMetadata:
    """Query OIDC / RFC 8414 .well-known metadata and validate all endpoints against SSRF."""
    clean_issuer = _ensure_http_https(issuer_url).rstrip("/")
    await validate_url_async(
        clean_issuer,
        allow_private_network=allow_private_network,
        resolver=resolver,
    )
    candidates = _build_well_known_candidates(clean_issuer)
    last_error: str | None = None

    async with create_guarded_async_client(
        base_url="",
        allow_private_network=allow_private_network,
        inner_transport=inner_transport,
        resolver=resolver,
        follow_redirects=True,
        validate_base_url=False,
        timeout=_DISCOVERY_TIMEOUT,
    ) as client:
        for candidate in candidates:
            await validate_url_async(
                candidate,
                allow_private_network=allow_private_network,
                resolver=resolver,
            )
            try:
                resp = await client.get(
                    candidate,
                    headers={"Accept": "application/json"},
                )
            except (SSRFBlockedError, SSRFResolutionError):
                raise
            except httpx.HTTPError as exc:
                last_error = f"{candidate}: {exc}"
                continue
            if resp.status_code != 200:
                last_error = f"{candidate}: HTTP {resp.status_code}"
                continue
            try:
                data = resp.json()
            except ValueError:
                last_error = f"{candidate}: response is not valid JSON"
                continue
            if not isinstance(data, dict):
                last_error = f"{candidate}: expected JSON object metadata"
                continue
            auth_ep = str(data.get("authorization_endpoint") or "").strip()
            token_ep = str(data.get("token_endpoint") or "").strip()
            if not auth_ep or not token_ep:
                last_error = f"{candidate}: missing authorization_endpoint or token_endpoint"
                continue

            # Guard against second-order SSRF from untrusted .well-known metadata payloads.
            auth_ep = _ensure_http_https(auth_ep)
            token_ep = _ensure_http_https(token_ep)
            await validate_url_async(
                auth_ep,
                allow_private_network=allow_private_network,
                resolver=resolver,
            )
            await validate_url_async(
                token_ep,
                allow_private_network=allow_private_network,
                resolver=resolver,
            )
            raw_scopes = data.get("scopes_supported")
            scopes_supported = (
                [str(s) for s in raw_scopes if str(s).strip()]
                if isinstance(raw_scopes, list)
                else []
            )
            raw_issuer = str(data.get("issuer") or clean_issuer).strip() or clean_issuer
            return OAuthDiscoveryMetadata(
                issuer=raw_issuer,
                authorization_endpoint=auth_ep,
                token_endpoint=token_ep,
                scopes_supported=scopes_supported,
                discovered_from=str(resp.url) if resp.url else candidate,
            )

    detail = f" ({last_error})" if last_error else ""
    raise ValueError(
        f"Could not discover OAuth 2.0 / OIDC metadata from {clean_issuer}{detail}"
    )


def _rewrite_origin(endpoint_url: str, target_origin_url: str) -> str:
    ep = urlparse(endpoint_url)
    origin = urlparse(target_origin_url)
    return urlunparse(
        (
            origin.scheme.lower(),
            origin.netloc,
            ep.path or "/",
            ep.params,
            ep.query,
            "",
        )
    )


async def resolve_provider_endpoints(
    provider: OAuthProviderConfig,
    instance_url: str | None = None,
    *,
    allow_private_network: bool = False,
    inner_transport: httpx.AsyncBaseTransport | None = None,
    resolver: ResolverFn | None = None,
) -> tuple[str, str, str | None]:
    """Resolve SSRF-validated (authorize_url, token_url, api_base_url) for a provider."""
    clean_instance: str | None = None
    if instance_url and instance_url.strip():
        clean_instance = _ensure_http_https(instance_url).rstrip("/")
        await validate_url_async(
            clean_instance,
            allow_private_network=allow_private_network,
            resolver=resolver,
        )

    auth_url = provider.authorize_url.strip()
    token_url = provider.token_url.strip()

    if clean_instance and provider.supports_custom_domain:
        instance_host = urlparse(clean_instance).netloc
        if "{instance}" in auth_url or "{instance}" in token_url:
            auth_url = auth_url.replace("{instance}", instance_host)
            token_url = token_url.replace("{instance}", instance_host)
        elif provider.custom_domain_replaces_oauth_host:
            if auth_url:
                auth_url = _rewrite_origin(auth_url, clean_instance)
            if token_url:
                token_url = _rewrite_origin(token_url, clean_instance)

    if (
        not auth_url
        or not token_url
        or "{instance}" in auth_url
        or "{instance}" in token_url
    ):
        discovery_target = provider.issuer_url or clean_instance
        if not discovery_target:
            raise ValueError(
                f"Provider {provider.id!r} requires an instance/issuer URL or explicit "
                "authorize_url and token_url."
            )
        discovered = await discover_oauth_metadata(
            discovery_target,
            allow_private_network=allow_private_network,
            inner_transport=inner_transport,
            resolver=resolver,
        )
        auth_url = (
            auth_url
            if (auth_url and "{instance}" not in auth_url)
            else discovered.authorization_endpoint
        )
        token_url = (
            token_url
            if (token_url and "{instance}" not in token_url)
            else discovered.token_endpoint
        )

    auth_url = _ensure_http_https(auth_url)
    token_url = _ensure_http_https(token_url)
    await validate_url_async(
        auth_url,
        allow_private_network=allow_private_network,
        resolver=resolver,
    )
    await validate_url_async(
        token_url,
        allow_private_network=allow_private_network,
        resolver=resolver,
    )

    api_base = clean_instance or (
        provider.api_base_url.rstrip("/") if provider.api_base_url else None
    )
    if api_base:
        api_base = _ensure_http_https(api_base)
        await validate_url_async(
            api_base,
            allow_private_network=allow_private_network,
            resolver=resolver,
        )
    return auth_url, token_url, api_base


class OAuthProviderRegistry:
    """Config-driven registry of configured OAuth providers loaded strictly from env + YAML."""

    def __init__(self, providers: dict[str, OAuthProviderConfig] | None = None) -> None:
        self._providers: dict[str, OAuthProviderConfig] = dict(providers or {})

    @classmethod
    def from_env(cls, env: dict[str, str] | None = None) -> OAuthProviderRegistry:
        """Build registry from GTADX_OAUTH_PROVIDERS JSON + GTADX_OAUTH_<ID>_* env vars."""
        environ = os.environ if env is None else env
        templates = _load_declarative_templates()
        providers: dict[str, OAuthProviderConfig] = {}

        # 1. Parse optional GTADX_OAUTH_PROVIDERS JSON array first.
        raw_json = (environ.get("GTADX_OAUTH_PROVIDERS") or "").strip()
        if raw_json:
            try:
                decoded = json.loads(raw_json)
            except ValueError as exc:
                raise ValueError("GTADX_OAUTH_PROVIDERS must be valid JSON array") from exc
            if not isinstance(decoded, list):
                raise ValueError("GTADX_OAUTH_PROVIDERS must be a JSON list of provider objects")
            for entry in decoded:
                if not isinstance(entry, dict):
                    continue
                pid = str(entry.get("id") or "").strip().lower()
                client_id = str(entry.get("client_id") or "").strip()
                if not pid or not client_id:
                    continue
                tmpl = templates.get(pid, {})
                scopes = entry.get("scopes")
                if isinstance(scopes, str):
                    scope_list = _split_csv_or_space(scopes)
                elif isinstance(scopes, list):
                    scope_list = [str(s).strip() for s in scopes if str(s).strip()]
                else:
                    scope_list = list(tmpl.get("scopes") or [])
                hints = entry.get("tile_hints")
                hint_list = (
                    _split_csv_or_space(hints)
                    if isinstance(hints, str)
                    else (
                        [str(h).strip() for h in hints if str(h).strip()]
                        if isinstance(hints, list)
                        else list(tmpl.get("tile_hints") or ["api"])
                    )
                )
                authorize_url = str(
                    entry.get("authorize_url") or tmpl.get("authorize_url") or ""
                ).strip()
                token_url = str(entry.get("token_url") or tmpl.get("token_url") or "").strip()
                issuer_url = (
                    str(entry.get("issuer_url") or tmpl.get("issuer_url") or "").strip() or None
                )
                if not ((authorize_url and token_url) or issuer_url):
                    continue
                default_label = pid.replace("_", " ").title()
                if "prompt" in entry:
                    json_prompt = _normalize_prompt(entry.get("prompt"))
                elif "prompt" in tmpl:
                    json_prompt = _normalize_prompt(tmpl.get("prompt"))
                else:
                    json_prompt = "login"
                providers[pid] = OAuthProviderConfig(
                    id=pid,
                    label=str(entry.get("label") or tmpl.get("label") or default_label),
                    authorize_url=authorize_url,
                    token_url=token_url,
                    issuer_url=issuer_url,
                    api_base_url=(
                        str(entry.get("api_base_url") or tmpl.get("api_base_url") or "").strip()
                        or None
                    ),
                    install_url=_validate_https_install_url(
                        entry.get("install_url") or tmpl.get("install_url")
                    ),
                    client_id=client_id,
                    client_secret=str(entry.get("client_secret") or "").strip() or None,
                    scopes=scope_list,
                    supports_custom_domain=_parse_bool(
                        entry.get("supports_custom_domain"),
                        _parse_bool(tmpl.get("supports_custom_domain"), False),
                    ),
                    custom_domain_replaces_oauth_host=_parse_bool(
                        entry.get("custom_domain_replaces_oauth_host"),
                        _parse_bool(tmpl.get("custom_domain_replaces_oauth_host"), False),
                    ),
                    tile_hints=hint_list,
                    default_protocol=(
                        str(
                            entry.get("default_protocol")
                            or tmpl.get("default_protocol")
                            or ""
                        ).strip()
                        or None
                    ),
                    default_profile_template=(
                        str(
                            entry.get("default_profile_template")
                            or tmpl.get("default_profile_template")
                            or ""
                        ).strip()
                        or None
                    ),
                    prompt=json_prompt,
                )

        # 2. Scan standardized GTADX_OAUTH_<ID>_CLIENT_ID env variables dynamically.
        for key, value in sorted(environ.items()):
            match = _ENV_PROVIDER_CLIENT_RE.match(key)
            if not match:
                continue
            raw_id = match.group(1)
            client_id = value.strip()
            if not client_id:
                continue
            pid = raw_id.lower()
            prefix = f"GTADX_OAUTH_{raw_id}_"
            tmpl = templates.get(pid, {})
            existing = providers.get(pid)

            def _get(suffix: str, fallback: Any = None, *, pfx: str = prefix) -> Any:
                raw_val = environ.get(f"{pfx}{suffix}")
                if raw_val is not None and raw_val.strip() != "":
                    return raw_val.strip()
                return fallback

            authorize_url = str(
                _get(
                    "AUTHORIZE_URL",
                    existing.authorize_url if existing else tmpl.get("authorize_url", ""),
                )
                or ""
            ).strip()
            token_url = str(
                _get(
                    "TOKEN_URL",
                    existing.token_url if existing else tmpl.get("token_url", ""),
                )
                or ""
            ).strip()
            issuer_url_raw = _get(
                "ISSUER_URL",
                existing.issuer_url if existing else tmpl.get("issuer_url"),
            )
            issuer_url = str(issuer_url_raw).strip() if issuer_url_raw else None
            if not ((authorize_url and token_url) or issuer_url):
                continue

            raw_scopes = environ.get(f"{prefix}SCOPES")
            scopes = (
                _split_csv_or_space(raw_scopes)
                if raw_scopes is not None and raw_scopes.strip()
                else (existing.scopes if existing else list(tmpl.get("scopes") or []))
            )
            raw_hints = environ.get(f"{prefix}TILE_HINTS")
            tile_hints = (
                _split_csv_or_space(raw_hints)
                if raw_hints is not None and raw_hints.strip()
                else (existing.tile_hints if existing else list(tmpl.get("tile_hints") or ["api"]))
            )
            allow_custom = _get(
                "ALLOW_CUSTOM_DOMAIN",
                _get(
                    "SUPPORTS_CUSTOM_DOMAIN",
                    existing.supports_custom_domain
                    if existing
                    else tmpl.get("supports_custom_domain", False),
                ),
            )
            replaces_host = _get(
                "CUSTOM_DOMAIN_REPLACES_OAUTH_HOST",
                existing.custom_domain_replaces_oauth_host
                if existing
                else tmpl.get("custom_domain_replaces_oauth_host", False),
            )
            env_prompt_key = f"{prefix}PROMPT"
            if env_prompt_key in environ:
                env_prompt = environ[env_prompt_key].strip() or None
            elif existing is not None:
                env_prompt = existing.prompt
            elif "prompt" in tmpl:
                raw_prompt = tmpl.get("prompt")
                env_prompt = str(raw_prompt).strip() or None if raw_prompt is not None else None
            else:
                env_prompt = "login"
            providers[pid] = OAuthProviderConfig(
                id=pid,
                label=str(
                    _get(
                        "LABEL",
                        existing.label
                        if existing
                        else tmpl.get("label", pid.replace("_", " ").title()),
                    )
                ),
                authorize_url=authorize_url,
                token_url=token_url,
                issuer_url=issuer_url,
                api_base_url=str(
                    _get(
                        "API_BASE_URL",
                        existing.api_base_url if existing else tmpl.get("api_base_url", ""),
                    )
                    or ""
                ).strip()
                or None,
                install_url=_validate_https_install_url(
                    _get(
                        "INSTALL_URL",
                        existing.install_url if existing else tmpl.get("install_url"),
                    )
                ),
                client_id=client_id,
                client_secret=str(
                    _get("CLIENT_SECRET", existing.client_secret if existing else None) or ""
                ).strip()
                or None,
                scopes=scopes,
                supports_custom_domain=_parse_bool(allow_custom, False),
                custom_domain_replaces_oauth_host=_parse_bool(replaces_host, False),
                tile_hints=tile_hints,
                default_protocol=str(
                    _get(
                        "DEFAULT_PROTOCOL",
                        existing.default_protocol if existing else tmpl.get("default_protocol", ""),
                    )
                    or ""
                ).strip()
                or None,
                default_profile_template=str(
                    _get(
                        "DEFAULT_PROFILE_TEMPLATE",
                        existing.default_profile_template
                        if existing
                        else tmpl.get("default_profile_template", ""),
                    )
                    or ""
                ).strip()
                or None,
                prompt=env_prompt,
            )

        return cls(providers)

    def get(self, provider_id: str) -> OAuthProviderConfig | None:
        return self._providers.get(provider_id.strip().lower())

    def list_public_providers(self) -> list[OAuthPublicProvider]:
        return [cfg.to_public() for _, cfg in sorted(self._providers.items())]
