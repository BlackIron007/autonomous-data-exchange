"""Pydantic request and redacted response models for the GT-ADX FastAPI Control Plane."""

from __future__ import annotations

from typing import Any, Literal

from pydantic import BaseModel, Field

from gtadx.auth.vault import AuthType
from gtadx.engine.transform import XRayPreviewRow
from gtadx.hitl.gates import GateName
from gtadx.hygiene.rule_compiler import BusinessRuleSpec, RuleSampleDiff
from gtadx.preflight.sequence_guard import SequenceFinding
from gtadx.schema.fk_forensics import ProposedForeignKeyEdge
from gtadx.schema.ir import (
    EntityMapping,
    EntitySchema,
    FieldSchema,
    FieldType,
    FinancialControl,
    ForeignKeyEdge,
    MappingSpec,
    SideEffectDescriptor,
)


class StaticAuthRequest(BaseModel):
    """Store API key, Bearer token, DB URI, or client_credentials in vault."""

    profile_name: str
    auth_type: AuthType
    api_key: str | None = None
    access_token: str | None = None
    db_uri: str | None = None
    header_name: str = "Authorization"
    header_prefix: str | None = None
    client_id: str | None = None
    client_secret: str | None = None
    token_url: str | None = None
    scopes: list[str] = Field(default_factory=list)
    allow_private_network: bool = False


class CustomOAuthConfig(BaseModel):
    """Bring-Your-Own-OAuth-App configuration supplied from Step 1 Studio."""

    authorize_url: str = ""
    token_url: str = ""
    issuer_url: str | None = None
    api_base_url: str | None = None
    client_id: str
    client_secret: str | None = Field(default=None, repr=False)
    scopes: list[str] = Field(default_factory=list)


class OAuthDiscoverRequest(BaseModel):
    issuer_url: str
    allow_private_network: bool = False


class OAuthDiscoverResponse(BaseModel):
    issuer: str | None = None
    authorization_endpoint: str
    token_endpoint: str
    scopes_supported: list[str] = Field(default_factory=list)
    discovered_from: str


class OAuthStartRequest(BaseModel):
    provider_id: str | None = None
    custom_oauth: CustomOAuthConfig | None = None
    instance_url: str | None = None
    side: Literal["source", "target"] = "source"
    conn_id: str | None = None
    protocol: str | None = None
    profile_template: str | None = None
    api_version: str = "v61.0"
    allow_private_network: bool = False
    frontend_origin: str


class OAuthStartResponse(BaseModel):
    state: str
    authorize_url: str
    profile_name: str


class OAuthStatusResponse(BaseModel):
    state: str
    status: str
    conn_id: str | None = None
    profile_name: str
    auth_profile: str | None = None
    instance_url: str | None = None
    protocol: str | None = None
    profile_template: str | None = None
    side: str | None = None
    entity_count: int | None = None
    error: str | None = None
    error_detail: ProbeErrorDetail | None = None


class OAuthProviderListResponse(BaseModel):
    providers: list[dict[str, Any]]
    byoa_enabled: bool = True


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
    replace_conn_id: str | None = None
    protocol: Literal[
        "sql",
        "openapi3",
        "odata",
        "graphql",
        "yaml_profile",
        "yaml_spec",
        "file_upload",
        "file_export",
    ]
    endpoint_url: str
    role: Literal["source", "target"] | None = None
    auth_profile: str | None = None
    profile_template: str | None = None
    api_version: str = "v61.0"
    allow_private_network: bool = False
    sdl_text: str | None = None
    yaml_spec_text: str | None = None
    sync_mode: Literal["full", "incremental"] = "full"
    watermark_column: str | None = None
    export_format: Literal["xlsx", "csv"] = "xlsx"
    target_mirror_conn_id: str | None = None
    extra_vars: dict[str, str] = Field(default_factory=dict)


class ConnectionSummary(BaseModel):
    """Safe public representation of a registered connection (zero raw credentials)."""

    conn_id: str
    protocol: str
    endpoint_url: str
    auth_profile: str | None = None
    profile_template: str | None = None
    allow_private_network: bool = False
    sync_mode: str = "full"
    watermark_column: str | None = None
    upload_diagnostics: dict[str, Any] | None = None


class EntityListItem(BaseModel):
    name: str
    primary_key: str
    field_count: int
    fk_count: int
    side_effect_count: int
    row_count: int | None = None
    is_described: bool = True
    writable: bool = True


class ProbeStep(BaseModel):
    """Single step in the 3-step live connection probe handshake."""

    step: int
    name: Literal["Network Reachability", "Protocol Detection", "Auth & Discovery"]
    status: Literal["passed", "failed", "action_required", "skipped"]
    detail: str


class ProbeErrorDetail(BaseModel):
    """Structured plain-English error payload returned on connection or probe failures."""

    error_title: str
    plain_english_reason: str
    suggested_fix: str
    technical_detail: str
    code: str = "CONNECTION_FAILED"
    steps: list[ProbeStep] = Field(default_factory=list)


class ProbeConnectionRequest(BaseModel):
    """Request to run a live 3-step connection probe and optionally register the connection."""

    conn_id: str | None = None
    replace_conn_id: str | None = None
    role: Literal["source", "target"] = "source"
    protocol: Literal[
        "auto",
        "sql",
        "openapi3",
        "odata",
        "graphql",
        "yaml_profile",
        "yaml_spec",
        "file_upload",
        "file_export",
    ] = "auto"
    endpoint_url: str
    auth_profile: str | None = None
    profile_template: str | None = None
    api_version: str = "v61.0"
    allow_private_network: bool = False
    sdl_text: str | None = None
    yaml_spec_text: str | None = None
    register_on_success: bool = True
    export_format: Literal["xlsx", "csv"] = "xlsx"
    target_mirror_conn_id: str | None = None
    extra_vars: dict[str, str] = Field(default_factory=dict)


class ProbeConnectionResponse(BaseModel):
    """Successful 3-step connection probe response with entity & row summaries."""

    status: Literal["connected"] = "connected"
    conn_id: str
    detected_protocol: str
    endpoint_url: str
    steps: list[ProbeStep]
    entity_count: int
    total_rows: int | None = None
    entities: list[EntityListItem] = Field(default_factory=list)
    summary: ConnectionSummary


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
    financial_controls: list[FinancialControl] = Field(default_factory=list)
    source_conn_id: str
    source_entity: str
    target_conn_id: str
    target_entity: str
    sample_rows: list[dict[str, Any]] = Field(default_factory=list, max_length=3)


class BatchCompilePair(BaseModel):
    financial_controls: list[FinancialControl] = Field(default_factory=list)
    source_entity: str
    target_entity: str


class CompileBatchRequest(BaseModel):
    source_conn_id: str
    target_conn_id: str
    pairs: list[BatchCompilePair] = Field(min_length=1)
    mapping_id: str | None = None
    sample_rows_by_entity: dict[str, list[dict[str, Any]]] = Field(default_factory=dict)


class SkippedEntityInfo(BaseModel):
    entity: str
    reason: str
    technical_detail: str | None = None


class CompileBatchResponse(BaseModel):
    mapping_spec: MappingSpec
    field_proposals: dict[str, list[Any]] = Field(default_factory=dict)
    compiled_count: int
    skipped_entities: list[SkippedEntityInfo] = Field(default_factory=list)
    requires_hitl_review: bool = False
    llm_tokens_at_runtime: int = 0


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
    background: bool = False


class ApplySelfHealRequest(BaseModel):
    auto_approve: bool = False


class RollbackRequest(BaseModel):
    confirm_sequence_gaps: bool = False
    background: bool = False


class CreateVirtualEntityRequest(BaseModel):
    name: str
    primary_key: str = "Id"
    natural_keys: list[str] = Field(default_factory=list)
    external_id_field: str | None = None
    fields: list[FieldSchema] = Field(default_factory=list)


class AddFieldRequest(BaseModel):
    name: str
    field_type: FieldType = FieldType.STRING
    nullable: bool = True
    default_value: Any = None
    is_primary_key: bool = False
    is_external_id: bool = False
    is_auto_number: bool = False
    semantic_hint: str | None = None
    run_id: str | None = None


class AddFieldResponse(BaseModel):
    conn_id: str
    entity: EntitySchema
    sql_ddl: str
    salesforce_xml: str
    invalidated_run_ids: list[str] = Field(default_factory=list)


class UpdateMappingRequest(BaseModel):
    mapping: MappingSpec
    run_id: str | None = None


class UpdateMappingResponse(BaseModel):
    mapping_id: str
    mapping: MappingSpec
    gate1_artifact_hash: str | None = None


class MappingPreviewRequest(BaseModel):
    source_conn_id: str
    target_conn_id: str
    entity_mapping: EntityMapping
    sample_rows: list[dict[str, Any]] = Field(default_factory=list, max_length=50)
    sample_size: int = Field(default=10, ge=1, le=50)
    refresh: bool = False
    redact_pii: bool = True


class MappingPreviewResponse(BaseModel):
    rows: list[XRayPreviewRow]
    warning_count: int = 0
    error_count: int = 0
    llm_tokens_at_runtime: int = 0


class PromoteFKRequest(BaseModel):
    source_entity: str
    source_col: str
    target_entity: str
    target_col: str
    nullable: bool = True
    run_id: str | None = None


class PromoteFKResponse(BaseModel):
    conn_id: str
    entity: EntitySchema
    edge: ForeignKeyEdge
    invalidated_run_ids: list[str] = Field(default_factory=list)


class ForensicsRequest(BaseModel):
    entity_names: list[str] = Field(default_factory=list)


class ForensicsResponse(BaseModel):
    conn_id: str
    proposals: list[ProposedForeignKeyEdge] = Field(default_factory=list)
    note: str | None = None
    sampled_entities: int = 0
    skipped_entities: list[str] = Field(default_factory=list)


class MergeVetoRequest(BaseModel):
    excluded_cluster_ids: list[str] = Field(default_factory=list)


class MergeVetoResponse(BaseModel):
    run_id: str
    excluded_cluster_ids: list[str]
    gate2_artifact_hash: str | None = None
    merged_duplicates: dict[str, int] = Field(default_factory=dict)
    auto_clean_summary: str = ""
    proposals: list[dict[str, Any]] = Field(default_factory=list)


class RuleCompilePreviewRequest(BaseModel):
    source_conn_id: str
    entity: str
    rule_text: str
    sample_rows: list[dict[str, Any]] = Field(default_factory=list, max_length=200)
    redact_pii: bool = True


class RuleCompilePreviewResponse(BaseModel):
    rule: BusinessRuleSpec
    rows_before: int
    rows_excluded: int
    rows_modified: int
    sample_diffs: list[RuleSampleDiff] = Field(default_factory=list)
    llm_tokens_at_runtime: int = 0


class ApplyRuleRequest(BaseModel):
    run_id: str
    source_conn_id: str | None = None
    entity: str
    rule_text: str
    rule: BusinessRuleSpec | None = None


class ApplyRuleResponse(BaseModel):
    run_id: str
    entity: str
    rule: BusinessRuleSpec
    gate2_artifact_hash: str | None = None
    active_rules: list[BusinessRuleSpec] = Field(default_factory=list)


class RemoveRuleResponse(BaseModel):
    run_id: str
    removed_rule_id: str
    gate2_artifact_hash: str | None = None
    remaining_rules: list[BusinessRuleSpec] = Field(default_factory=list)


class DataReadinessIssue(BaseModel):
    """Full-dataset pre-transfer readiness warning computed in staged DuckDB."""

    source_entity: str | None = None
    entity: str
    field: str
    issue_type: Literal[
        "REQUIRED_BLANK",
        "MAX_LENGTH",
        "INVALID_NUMERIC",
        "NUMERIC_OVERFLOW",
        "INVALID_EMAIL",
        "INVALID_DATE",
        "INVALID_PICKLIST",
        "INVALID_REFERENCE_ID",
    ]
    affected_rows: int = Field(ge=0)
    summary: str
    suggested_action: Literal[
        "fill_default", "truncate", "clear_invalid", "skip_rows", "unmap_field"
    ] = "clear_invalid"
    suggested_label: str = "Fix automatically"


class ReadinessFixItem(BaseModel):
    """Single deterministic pre-transfer readiness fix instruction."""

    source_entity: str | None = None
    entity: str
    field: str
    issue_type: str
    action: Literal["fill_default", "truncate", "clear_invalid", "skip_rows", "unmap_field"]
    default_value: str | None = None


class ReadinessQuickFixRequest(BaseModel):
    """Batch of deterministic readiness fixes applied before Stage 3 execution."""

    fixes: list[ReadinessFixItem] = Field(default_factory=list)


class SafetyPreviewResponse(BaseModel):
    """Live pre-transfer safety check response wrapping BlastRadiusReport."""

    run_id: str
    affected_entities: list[str]
    estimated_inserts: dict[str, int]
    estimated_updates: dict[str, int] = Field(default_factory=dict)
    sequence_findings: list[SequenceFinding] = Field(default_factory=list)
    side_effects: list[SideEffectDescriptor] = Field(default_factory=list)
    parent_lock_order_applied: bool = True
    irreversible_risk_score: int = Field(ge=0, le=100)
    warnings: list[str] = Field(default_factory=list)
    data_readiness_issues: list[DataReadinessIssue] = Field(default_factory=list)
    requires_confirmation: bool = True
    plain_english_summary: list[str] = Field(default_factory=list)
    gate2_artifact_hash: str | None = None


class RunRecordCrosswalkItem(BaseModel):
    """Auditable per-record source-to-destination ID crosswalk entry."""

    entity: str
    target_entity: str
    source_pk: str
    target_id: str | None = None
    status: str
    error: str | None = None
    updated_at: str


class RunRecordsResponse(BaseModel):
    """Paginated run crosswalk response for Step 4 audit verification."""

    run_id: str
    total: int
    items: list[RunRecordCrosswalkItem] = Field(default_factory=list)
