"""Pydantic request and redacted response models for the GT-ADX FastAPI Control Plane."""

from __future__ import annotations

from typing import Any, Literal

from pydantic import BaseModel, Field

from gtadx.auth.vault import AuthType
from gtadx.hitl.gates import GateName
from gtadx.schema.ir import EntitySchema, MappingSpec


class StaticAuthRequest(BaseModel):
    """Store API key, Bearer token, or DB URI in encrypted vault (never returned in responses)."""

    profile_name: str
    auth_type: AuthType
    api_key: str | None = None
    access_token: str | None = None
    db_uri: str | None = None
    header_name: str = "Authorization"
    header_prefix: str = "Bearer"


class PKCEStartRequest(BaseModel):
    profile_name: str
    auth_url: str
    token_url: str
    client_id: str
    redirect_uri: str
    scopes: list[str] = Field(default_factory=list)


class PKCECompleteRequest(BaseModel):
    session_id: str
    code: str
    state: str


class SFCliImportRequest(BaseModel):
    profile_name: str
    sf_org_display_json: str | dict[str, Any]
    api_version: str = "v61.0"


class RegisterConnectionRequest(BaseModel):
    """Register a source or target connection endpoint (references auth_profile, never secrets)."""

    conn_id: str
    protocol: Literal["sql", "openapi3", "odata", "graphql", "yaml_profile", "yaml_spec"]
    endpoint_url: str
    auth_profile: str | None = None
    profile_template: str | None = None
    api_version: str = "v61.0"
    allow_private_network: bool = False
    sdl_text: str | None = None
    yaml_spec_text: str | None = None
    extra_vars: dict[str, str] = Field(default_factory=dict)


class ConnectionSummary(BaseModel):
    """Safe public representation of a registered connection (zero raw credentials)."""

    conn_id: str
    protocol: str
    endpoint_url: str
    auth_profile: str | None = None
    profile_template: str | None = None
    allow_private_network: bool = False


class EntityListItem(BaseModel):
    name: str
    primary_key: str
    field_count: int
    fk_count: int
    side_effect_count: int


class PaginatedEntitiesResponse(BaseModel):
    conn_id: str
    total: int
    limit: int
    offset: int
    entities: list[EntityListItem]


class EntityDetailResponse(BaseModel):
    conn_id: str
    entity: EntitySchema


class CompileMappingRequest(BaseModel):
    source_conn_id: str
    source_entity: str
    target_conn_id: str
    target_entity: str
    sample_rows: list[dict[str, Any]] = Field(default_factory=list, max_length=3)


class CreateRunRequest(BaseModel):
    run_id: str | None = None
    source_conn_id: str
    target_conn_id: str
    mapping: MappingSpec
    auto_approve: bool = False


class ApproveGateRequest(BaseModel):
    gate: GateName
    approver: str
    expected_artifact_hash: str | None = None
    policy_overrides: dict[str, Any] = Field(default_factory=dict)
    notes: str = ""


class ResumeRunRequest(BaseModel):
    auto_approve: bool = False


class ApplySelfHealRequest(BaseModel):
    auto_approve: bool = False


class RollbackRequest(BaseModel):
    confirm_sequence_gaps: bool = False
