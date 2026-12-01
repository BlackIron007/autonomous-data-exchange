"""Zero-code parameterized enterprise profile templates for Salesforce and SAP S/4HANA."""

from __future__ import annotations

from pathlib import Path
from string import Template
from typing import Any

import yaml

from gtadx.connectors.yaml_spec import YAMLConnectorSpec

_PROFILES_DIR = Path(__file__).resolve().parent

_PROFILE_CATALOG: dict[str, dict[str, str]] = {
    "salesforce_bulk_v2": {
        "file": "salesforce_bulk_v2.yaml",
        "protocol": "yaml_spec",
        "description": "Salesforce Bulk API 2.0 async ingest & upsert profile",
    },
    "salesforce_composite_graph": {
        "file": "salesforce_composite_graph.yaml",
        "protocol": "yaml_spec",
        "description": "Salesforce Composite Graph atomic multi-entity cycle profile",
    },
    "sap_s4hana_odata_v4": {
        "file": "sap_s4hana_odata_v4.yaml",
        "protocol": "odata",
        "description": "SAP S/4HANA OData V4 $metadata + $batch + x-csrf-token profile",
    },
}


def list_profiles() -> list[dict[str, str]]:
    """Return metadata for all built-in declarative enterprise profiles."""
    return [
        {"name": name, "protocol": meta["protocol"], "description": meta["description"]}
        for name, meta in sorted(_PROFILE_CATALOG.items())
    ]


def load_profile_template(
    profile_name: str,
    *,
    base_url: str,
    auth_profile: str | None = None,
    api_version: str = "v61.0",
    allow_private_network: bool = False,
    extra_vars: dict[str, str] | None = None,
) -> dict[str, Any]:
    """Render a parameterized profile YAML template with runtime instance URL and version."""
    meta = _PROFILE_CATALOG.get(profile_name)
    if meta is None:
        raise KeyError(f"Unknown enterprise profile: {profile_name!r}")
    if not base_url:
        raise ValueError("base_url / instance_url must be supplied at runtime")

    raw_text = (_PROFILES_DIR / meta["file"]).read_text(encoding="utf-8")
    subs: dict[str, str] = {
        "base_url": base_url.rstrip("/"),
        "instance_url": base_url.rstrip("/"),
        "api_version": api_version,
        "auth_profile": auth_profile or "",
        "sap_client": "100",
        "object_name": "Account",
        "external_id_field": "External_Id__c",
    }
    if extra_vars:
        subs.update(extra_vars)

    rendered = Template(raw_text).safe_substitute(subs)
    parsed = dict(yaml.safe_load(rendered))
    parsed["allow_private_network"] = allow_private_network
    if not auth_profile:
        parsed.pop("auth_profile", None)
    return parsed


def load_yaml_profile_spec(
    profile_name: str,
    *,
    base_url: str,
    auth_profile: str | None = None,
    api_version: str = "v61.0",
    allow_private_network: bool = False,
    extra_vars: dict[str, str] | None = None,
) -> YAMLConnectorSpec:
    """Render and validate a YAML-based enterprise profile into YAMLConnectorSpec."""
    rendered = load_profile_template(
        profile_name,
        base_url=base_url,
        auth_profile=auth_profile,
        api_version=api_version,
        allow_private_network=allow_private_network,
        extra_vars=extra_vars,
    )
    return YAMLConnectorSpec.model_validate(rendered)
