export type StudioStep = 1 | 2 | 3 | 4;

export type GateName =
  | "schema_approval"
  | "hygiene_approval"
  | "execution_approval"
  | "quarantine_resolution";

export type RunState =
  | "DISCOVERING"
  | "AWAITING_SCHEMA_APPROVAL"
  | "PROFILING"
  | "AWAITING_HYGIENE_APPROVAL"
  | "SIMULATING"
  | "AWAITING_EXECUTION_APPROVAL"
  | "EXECUTING"
  | "RUNNING"
  | "QUARANTINE_REVIEW"
  | "COMPLETED"
  | "ROLLING_BACK"
  | "ROLLED_BACK"
  | "FAILED";

export type RunEventType =
  | "PHASE_STARTED"
  | "SCHEMA_DISCOVERED"
  | "GATE_PAUSED"
  | "PROGRESS_UPDATED"
  | "BATCH_PROGRESS"
  | "CYCLE_PATCH_APPLIED"
  | "PASS2_PATCHED"
  | "ROW_QUARANTINED"
  | "SELF_HEAL_PROPOSED"
  | "PARITY_VERIFIED"
  | "ROLLBACK_COMPLETED"
  | "RUN_COMPLETED"
  | "RUN_FAILED";

export interface RunFailureDetail {
  code: string;
  title: string;
  plain_english_reason: string;
  suggested_fix: string;
  technical_detail?: string;
}

export interface InScopeFkLink {
  child_entity: string;
  child_field: string;
  parent_entity: string;
  parent_field: string;
}

export interface RunProgress {
  phase: "profiling" | "transferring" | "rolling_back";
  completed_tables: number;
  total_tables: number;
  current_entity?: string;
  rows_processed?: number;
  total_rows?: number;
}

export type ConnectorProtocol =
  | "auto"
  | "sql"
  | "openapi3"
  | "odata"
  | "graphql"
  | "yaml_profile"
  | "yaml_spec"
  | "file_upload"
  | "file_export";

export interface ProbeStep {
  step: number;
  name: "Network Reachability" | "Protocol Detection" | "Auth & Discovery";
  status: "passed" | "failed" | "action_required" | "skipped";
  detail: string;
}

export interface ProbeErrorDetail {
  error_title: string;
  plain_english_reason: string;
  suggested_fix: string;
  technical_detail: string;
  code: string;
  steps: ProbeStep[];
}

export class ProbeError extends Error {
  readonly status: number;
  readonly detail: ProbeErrorDetail;

  constructor(status: number, detail: ProbeErrorDetail) {
    super(detail.plain_english_reason || detail.error_title);
    this.name = "ProbeError";
    this.status = status;
    this.detail = detail;
  }
}

export interface ProbeConnectionRequest {
  conn_id?: string;
  replace_conn_id?: string;
  role: "source" | "target";
  protocol?: ConnectorProtocol;
  endpoint_url: string;
  auth_profile?: string;
  profile_template?: string;
  api_version?: string;
  allow_private_network?: boolean;
  sdl_text?: string;
  yaml_spec_text?: string;
  register_on_success?: boolean;
  extra_vars?: Record<string, string>;
}

export interface ProbeConnectionResponse {
  status: "connected";
  conn_id: string;
  detected_protocol: string;
  endpoint_url: string;
  steps: ProbeStep[];
  entity_count: number;
  total_rows?: number | null;
  entities: EntityListItem[];
  summary: ConnectionSummary;
}

export interface ConnectionSummary {
  conn_id: string;
  protocol: string;
  endpoint_url: string;
  auth_profile?: string | null;
  profile_template?: string | null;
  allow_private_network: boolean;
  sync_mode?: string;
  watermark_column?: string | null;
  upload_diagnostics?: Record<string, unknown> | null;
}

export interface RegisterConnectionInput {
  conn_id: string;
  replace_conn_id?: string;
  role?: "source" | "target";
  protocol:
    | "sql"
    | "openapi3"
    | "odata"
    | "graphql"
    | "yaml_profile"
    | "yaml_spec"
    | "file_upload"
    | "file_export";
  endpoint_url: string;
  auth_profile?: string;
  profile_template?: string;
  api_version?: string;
  allow_private_network?: boolean;
  sdl_text?: string;
  yaml_spec_text?: string;
  sync_mode?: "full" | "incremental";
  watermark_column?: string;
  export_format?: "xlsx" | "csv";
  target_mirror_conn_id?: string;
}

export interface StaticAuthInput {
  profile_name: string;
  auth_type: "api_key" | "bearer" | "db_uri" | "client_credentials";
  api_key?: string;
  access_token?: string;
  db_uri?: string;
  header_name?: string;
  header_prefix?: string;
  client_id?: string;
  client_secret?: string;
  token_url?: string;
  scopes?: string[];
  allow_private_network?: boolean;
}

export interface OAuthProviderInfo {
  id: string;
  label: string;
  supports_custom_domain: boolean;
  tile_hints: string[];
  scopes: string[];
  default_protocol?: string | null;
  default_profile_template?: string | null;
  api_base_url?: string | null;
  install_url?: string | null;
  requires_discovery?: boolean;
}

export interface CustomOAuthConfigInput {
  authorize_url?: string;
  token_url?: string;
  issuer_url?: string;
  api_base_url?: string;
  client_id: string;
  client_secret?: string;
  scopes?: string[];
}

export interface OAuthStartInput {
  provider_id?: string;
  custom_oauth?: CustomOAuthConfigInput;
  instance_url?: string;
  side: "source" | "target";
  conn_id?: string;
  protocol?: string;
  profile_template?: string;
  api_version?: string;
  allow_private_network?: boolean;
  frontend_origin: string;
}

export interface OAuthStartResult {
  state: string;
  authorize_url: string;
  profile_name: string;
}

export interface OAuthStatusResult {
  state: string;
  status:
    | "pending"
    | "ready_to_probe"
    | "needs_url"
    | "connected"
    | "authenticated"
    | "discovery_failed"
    | "error"
    | "expired";
  conn_id?: string | null;
  profile_name: string;
  auth_profile?: string | null;
  instance_url?: string | null;
  protocol?: string | null;
  profile_template?: string | null;
  side?: "source" | "target" | null;
  entity_count?: number | null;
  error?: string | null;
  error_detail?: ProbeErrorDetail | null;
}

export interface OAuthDiscoveryResult {
  issuer?: string | null;
  authorization_endpoint: string;
  token_endpoint: string;
  scopes_supported: string[];
  discovered_from: string;
}

export interface EntityListItem {
  name: string;
  primary_key: string;
  field_count: number;
  fk_count: number;
  side_effect_count: number;
  row_count?: number | null;
  is_described?: boolean;
  writable?: boolean;
}

export interface PaginatedEntitiesResponse {
  conn_id: string;
  total: number;
  limit: number;
  offset: number;
  entities: EntityListItem[];
}

export interface FieldSchema {
  name: string;
  field_type: string;
  nullable: boolean;
  is_primary_key: boolean;
  is_natural_key: boolean;
  is_external_id?: boolean;
  is_auto_number: boolean;
  sequence_name?: string | null;
  sequence_strategy?: string;
  read_only: boolean;
  writable?: boolean;
  default?: string | number | boolean | null;
  semantic_hint?: string | null;
  picklist_values?: string[];
  restricted_picklist?: boolean;
  is_reference?: boolean;
  reference_to?: string[];
  max_length?: number | null;
}

export interface ForeignKeyEdge {
  source_entity: string;
  source_field: string;
  target_entity: string;
  target_field: string;
  nullable: boolean;
}

export interface SideEffectDescriptor {
  kind: string;
  name: string;
  entity: string;
  blocking: boolean;
  severity: "low" | "medium" | "high" | "critical";
  description: string;
}

export interface EntitySchema {
  name: string;
  primary_key: string;
  natural_keys: string[];
  external_id_field?: string | null;
  fields: FieldSchema[];
  foreign_keys: ForeignKeyEdge[];
  side_effects: SideEffectDescriptor[];
  writable?: boolean;
}

export interface PicklistValueMapping {
  source_value: string;
  target_value: string;
  confidence: number;
  rationale: string;
}

export interface FieldMappingProposal {
  source_field: string;
  target_field: string;
  confidence: number;
  rationale: string;
  needs_review: boolean;
  transform_sql?: string | null;
  picklist_maps: PicklistValueMapping[];
}

export type MappingKind =
  | "direct"
  | "merge"
  | "split"
  | "constant"
  | "sql_expr"
  | "picklist";

export interface EditableFieldMapping {
  source_field: string;
  source_fields?: string[];
  target_field: string;
  mapping_kind?: MappingKind;
  transform_sql?: string | null;
  default_if_empty?: string | null;
  constant_value?: string | number | boolean | null;
  picklist_map?: Record<string, string>;
  picklist_default?: string | null;
  split_delimiter?: string;
  split_index?: number;
  confidence?: number;
  rationale?: string;
  needs_review?: boolean;
  editedManually?: boolean;
}

export interface StudioHealthStatus {
  ok: boolean;
  service: string;
  ai_enabled?: boolean;
  ai_mode: "metadata_ai" | "deterministic";
  ai_status_label: string;
  env?: string;
  passcode_required?: boolean;
  private_network_allowed?: boolean;
  max_upload_mb?: number;
}

export interface ProposedForeignKeyEdge {
  source_entity: string;
  source_col: string;
  target_entity: string;
  target_col: string;
  overlap_ratio: number;
  confidence: number;
  source_distinct_count: number;
  target_distinct_count: number;
  rationale: string;
}

export interface ForensicsResponse {
  conn_id: string;
  proposals: ProposedForeignKeyEdge[];
  note?: string | null;
  sampled_entities?: number;
  skipped_entities?: string[];
}

export interface PromoteFKInput {
  source_entity: string;
  source_col: string;
  target_entity: string;
  target_col: string;
  nullable?: boolean;
  run_id?: string | null;
}

export interface PromoteFKResponse {
  conn_id: string;
  entity: EntitySchema;
  edge: {
    source_entity: string;
    source_field: string;
    target_entity: string;
    target_field: string;
    nullable: boolean;
  };
  invalidated_run_ids: string[];
}

export interface BusinessRuleSpec {
  rule_id: string;
  entity: string;
  rule_text: string;
  exclude_where_sql?: string | null;
  column_updates: Record<string, string>;
  rationale: string;
  used_fallback: boolean;
  llm_tokens_at_runtime: number;
}

export interface RuleSampleDiff {
  row_index: number;
  status: "EXCLUDED" | "MODIFIED" | "UNCHANGED";
  before_row: Record<string, unknown>;
  after_row: Record<string, unknown>;
}

export interface RuleCompilePreviewResponse {
  rule: BusinessRuleSpec;
  rows_before: number;
  rows_excluded: number;
  rows_modified: number;
  sample_diffs: RuleSampleDiff[];
  llm_tokens_at_runtime: number;
}

export interface ApplyRuleInput {
  run_id: string;
  source_conn_id?: string | null;
  entity: string;
  rule_text: string;
  rule?: BusinessRuleSpec | null;
}

export interface ApplyRuleResponse {
  run_id: string;
  entity: string;
  rule: BusinessRuleSpec;
  gate2_artifact_hash: string | null;
  active_rules: BusinessRuleSpec[];
}

export interface RemoveRuleResponse {
  run_id: string;
  removed_rule_id: string;
  gate2_artifact_hash: string | null;
  remaining_rules: BusinessRuleSpec[];
}

export interface MergeVetoResponse {
  run_id: string;
  excluded_cluster_ids: string[];
  gate2_artifact_hash: string | null;
  merged_duplicates: Record<string, number>;
  auto_clean_summary: string;
  proposals: MergeProposal[];
}

export interface CreateVirtualEntityInput {
  name: string;
  primary_key: string;
  natural_keys?: string[];
  external_id_field?: string | null;
  fields?: FieldSchema[];
}

export interface AddFieldInput {
  name: string;
  field_type: string;
  nullable?: boolean;
  default_value?: string | number | boolean | null;
  is_primary_key?: boolean;
  is_external_id?: boolean;
  is_auto_number?: boolean;
  semantic_hint?: string | null;
  run_id?: string | null;
}

export interface AddFieldResponse {
  conn_id: string;
  entity: EntitySchema;
  sql_ddl: string;
  salesforce_xml: string;
  invalidated_run_ids: string[];
}

export interface XRayCellWarning {
  target_field: string;
  severity: "warning" | "error";
  code: string;
  message: string;
}

export interface XRayPreviewRow {
  row_index: number;
  source_row: Record<string, unknown>;
  target_row: Record<string, unknown>;
  cell_warnings: Record<string, XRayCellWarning[]>;
}

export interface MappingPreviewResponse {
  rows: XRayPreviewRow[];
  warning_count: number;
  error_count: number;
  llm_tokens_at_runtime: number;
}

export interface UpdateMappingResponse {
  mapping_id: string;
  mapping: CompiledMappingProposal["mapping_spec"];
  gate1_artifact_hash: string | null;
}

export interface FinancialControl {
  amount_field: string;
  precision: number;
  scale: number;
  currency_field?: string | null;
  fixed_currency?: string | null;
}

export interface FinancialCheck extends FinancialControl {
  verification_status: "VERIFIED" | "FAILED" | "UNAVAILABLE";
  expected_count: number;
  observed_count: number | null;
  mismatch_count: number | null;
  reasons: string[];
  buckets: Array<{
    currency: string;
    expected_sum: string;
    expected_count: number;
    observed_sum: string | null;
    observed_count: number | null;
  }>;
}

export interface CompiledMappingProposal {
  mapping_spec: {
    entities: Array<{
      source_entity: string;
      target_entity: string;
      field_mappings: EditableFieldMapping[];
      match_keys: string[];
      fuzzy_match_fields: string[];
      numeric_reconcile_fields: string[];
      financial_controls?: FinancialControl[];
      business_rules?: Array<Record<string, unknown>>;
    }>;
  };
  field_proposals: Record<string, FieldMappingProposal[]>;
  requires_hitl_review: boolean;
  llm_tokens_at_runtime: number;
}

export interface CompileBatchPair {
  financial_controls?: FinancialControl[];
  source_entity: string;
  target_entity: string;
}

export interface CompileBatchRequest {
  source_conn_id: string;
  target_conn_id: string;
  pairs: CompileBatchPair[];
  mapping_id?: string | null;
}

export interface CompileBatchResponse {
  mapping_spec: CompiledMappingProposal["mapping_spec"];
  field_proposals: Record<string, FieldMappingProposal[]>;
  compiled_count: number;
  skipped_entities: Array<{
    entity: string;
    reason: string;
    technical_detail?: string | null;
  }>;
  requires_hitl_review: boolean;
  llm_tokens_at_runtime: number;
}

export interface CreateRunInput {
  run_id?: string;
  source_conn_id: string;
  target_conn_id: string;
  mapping: CompiledMappingProposal["mapping_spec"];
  auto_approve?: boolean;
}

export interface MigrationResult {
  run_id: string;
  state: RunState;
  paused_gate?: GateName | null;
  paused_artifact_hash?: string | null;
  plan?: MigrationPlan | null;
  merge_proposals?: MergeProposal[];
  blast_radius?: BlastRadiusReport | null;
  reconciliation?: RunSummary["reconciliation"];
  quarantined_count?: number;
  blocked_count?: number;
  succeeded_count?: number;
  compensated_count?: number;
  sequence_gap_warnings?: string[];
}

export interface WritePhase {
  phase_index: number;
  mode: "insert" | "patch" | "atomic_graph";
  entity: string;
  cluster_entities: string[];
  deferred_fk_fields: string[];
  depends_on_entities: string[];
}

export interface MigrationPlan {
  sccs: string[][];
  phases: WritePhase[];
  rollback_order: string[];
  blocking_warnings: string[];
}

export interface MergeProposal {
  cluster_id?: string;
  entity: string;
  golden_source_id: string;
  display_label?: string;
  merged_source_ids: string[];
  match_score: number;
  blocking_key: string;
  reason: string;
  auto_selected?: boolean;
  excluded?: boolean;
  before_records?: Array<Record<string, string | number | null>>;
  golden_record?: Record<string, string | number | null>;
  total_records_in_cluster?: number;
}

export interface SequenceFinding {
  entity: string;
  field: string;
  sequence_name?: string | null;
  strategy: string;
  is_read_only: boolean;
  irreversible_on_rollback: boolean;
  warning: string;
  recommended_action: string;
}

export type ReadinessIssueAction =
  | "fill_default"
  | "truncate"
  | "clear_invalid"
  | "skip_rows"
  | "unmap_field";

export interface DataReadinessIssue {
  source_entity?: string;
  entity: string;
  field: string;
  issue_type: string;
  affected_rows: number;
  summary: string;
  suggested_action?: ReadinessIssueAction;
  suggested_label?: string;
}

export interface ReadinessFixItem {
  source_entity?: string;
  entity: string;
  field: string;
  issue_type: string;
  action: ReadinessIssueAction;
  default_value?: string | null;
}

export interface BlastRadiusReport {
  affected_entities: string[];
  estimated_inserts: Record<string, number>;
  sequence_findings: SequenceFinding[];
  side_effects: SideEffectDescriptor[];
  parent_lock_order_applied: boolean;
  irreversible_risk_score: number;
  warnings: string[];
  data_readiness_issues?: DataReadinessIssue[];
  gate2_artifact_hash?: string | null;
}

export interface QuarantinedRecord {
  entity: string;
  source_id: string;
  status: string;
  error_message: string | null;
  error_category?: "data_validation" | "system_protocol";
  human_summary?: string | null;
  payload?: Record<string, unknown>;
  heal_attempt?: number;
}

export interface QuarantineSnapshot {
  run_id: string;
  quarantined: QuarantinedRecord[];
  blocked_on_parent: QuarantinedRecord[];
}

export interface SelfHealProposal {
  source_entity: string;
  target_entity: string;
  error_signature: string;
  affected_source_ids: string[];
  target_field: string;
  repair_sql: string;
  confidence: number;
  rationale: string;
  human_summary?: string | null;
  human_fix_summary?: string | null;
}

export interface SelfHealPlan {
  run_id: string;
  proposals: SelfHealProposal[];
  unrepairable_reasons?: string[];
  artifact_hash: string;
}

export interface RollbackPreflight {
  run_id: string;
  rollback_error?: RunFailureDetail | null;
  applied_wal_count: number;
  sequence_gap_warnings: string[];
  requires_sequence_confirmation: boolean;
}

export interface GateArtifactSnapshot {
  run_id: string;
  gate: GateName;
  artifact_hash: string;
  approved: boolean;
  payload: Record<string, unknown>;
}

export interface RunEvent {
  run_id: string;
  seq_no: number;
  event_type: RunEventType;
  payload: Record<string, unknown>;
  timestamp_utc: string;
}

export interface RunSummary {
  run_id: string;
  state: RunState;
  progress?: RunProgress | null;
  live_progress?: RunProgress | null;
  error?: string | null;
  failure_detail?: RunFailureDetail | null;
  rollback_error?: RunFailureDetail | null;
  record_counts: Record<string, number>;
  decisions: Array<{
    gate: GateName;
    decision: string;
    approver: string;
    decided_at_utc: string;
    artifact_hash: string;
  }>;
  reconciliation: {
    report_revision?: string;
    numeric_evidence_version?: number;
    execution_status?: "COMPLETE" | "HELD" | "INCOMPLETE" | null;
    verification_status?: "VERIFIED" | "FAILED" | "UNAVAILABLE";
    passed: boolean;
    entities: Array<{
      source_entity: string;
      target_entity: string;
      source_total_rows: number;
      merged_duplicates_count: number;
      quarantined_or_blocked_count: number;
      expected_target_rows: number;
      actual_target_rows: number | null;
      execution_status?: "COMPLETE" | "HELD" | "INCOMPLETE" | null;
      verification_status?: "VERIFIED" | "FAILED" | "UNAVAILABLE";
      financial_checks?: FinancialCheck[];
      check_issues?: Array<{
        kind: "unitless" | "financial" | "coverage" | "relationship" | "mapping";
        field: string | null;
        observation: "FAILED" | "UNAVAILABLE";
        retained_from: string | null;
        message: string;
      }>;
      numeric_reason?: string;
      source_numeric_sums?: Record<string, string | number>;
      target_numeric_sums?: Record<string, string | number>;
      orphaned_fk_count: number;
      passed: boolean;
    }>;
  } | null;
}

export interface AuditCertificatePayload {
  reconciliation?: RunSummary["reconciliation"];
  certificate_id: string;
  run_id: string;
  generated_at_utc: string;
  run_state: RunState;
  source_system: string;
  target_system: string;
  certificate_sha256: string;
  wal_entries_total: number;
  wal_compensated_total: number;
  record_status_counts: Record<string, number>;
}

export interface RunRecordCrosswalkItem {
  entity: string;
  target_entity: string;
  source_pk: string;
  target_id: string | null;
  status: string;
  error: string | null;
  updated_at: string;
}

export interface RunRecordsResponse {
  run_id: string;
  total: number;
  items: RunRecordCrosswalkItem[];
}

export class StaleArtifactHashError extends Error {
  readonly expectedHash: string;
  readonly latestHash: string;

  constructor(message: string, expectedHash: string, latestHash: string) {
    super(message);
    this.name = "StaleArtifactHashError";
    this.expectedHash = expectedHash;
    this.latestHash = latestHash;
  }
}

export interface StudioTransport {
  checkHealth(): Promise<StudioHealthStatus>;
  listProfiles(): Promise<Array<{ name: string; protocol: string; description: string }>>;
  registerStaticAuth(input: StaticAuthInput): Promise<{ profile_name: string }>;
  listConnections(): Promise<ConnectionSummary[]>;
  listRuns(): Promise<RunSummary[]>;
  registerConnection(input: RegisterConnectionInput): Promise<ConnectionSummary>;
  probeConnection(input: ProbeConnectionRequest): Promise<ProbeConnectionResponse>;
  listEntities(
    connId: string,
    params: { search?: string; limit?: number; offset?: number; writableOnly?: boolean }
  ): Promise<PaginatedEntitiesResponse>;
  getEntityDetail(connId: string, entityName: string): Promise<EntitySchema>;
  compileMapping(input: CompileBatchPair & {
    source_conn_id: string;
    target_conn_id: string;
  }): Promise<CompiledMappingProposal>;
  compileBatch?(input: CompileBatchRequest): Promise<CompileBatchResponse>;
  createRun(input: CreateRunInput): Promise<MigrationResult>;
  getRunSummary(runId: string): Promise<RunSummary>;
  getGateArtifact(runId: string, gate: GateName): Promise<GateArtifactSnapshot>;
  getSafetyPreview(runId: string): Promise<BlastRadiusReport>;
  quickFixReadiness?(runId: string, fixes: ReadinessFixItem[]): Promise<BlastRadiusReport>;
  approveGate(
    runId: string,
    input: { gate: GateName; approver: string; expected_artifact_hash?: string; notes?: string }
  ): Promise<void>;
  resumeRun(runId: string, options?: { background?: boolean }): Promise<RunSummary>;
  getQuarantine(runId: string): Promise<QuarantineSnapshot>;
  proposeSelfHeal(runId: string): Promise<SelfHealPlan>;
  applySelfHeal(
    runId: string
  ): Promise<{ repaired_succeeded: number; still_quarantined: number; unblocked_succeeded?: number }>;
  getRollbackPreflight(runId: string): Promise<RollbackPreflight>;
  rollbackRun(
    runId: string,
    confirmSequenceGaps: boolean,
    options?: { background?: boolean }
  ): Promise<{
    state: RunState;
    compensated_count?: number;
    total_wal_count?: number;
    failed_count?: number;
    error_message?: string | null;
    status?: string;
    sequence_gap_warnings?: string[];
  }>;
  getRunEvents(runId: string, sinceSeq?: number): Promise<RunEvent[]>;
  getRunRecords?(
    runId: string,
    params?: { entity?: string; status?: string; limit?: number; offset?: number }
  ): Promise<RunRecordsResponse>;
  downloadRunRecordsCsv?(
    runId: string,
    params?: { entity?: string; status?: string }
  ): Promise<{ blob: Blob; filename: string }>;
  getCertificate(runId: string): Promise<{ json: AuditCertificatePayload; html: string }>;
  downloadCertificatePdf?(runId: string): Promise<{ blob: Blob; filename: string }>;
  analyzeForensics(connId: string, entityNames?: string[]): Promise<ForensicsResponse>;
  promoteForeignKey(connId: string, input: PromoteFKInput): Promise<PromoteFKResponse>;
  compilePreviewRule(input: {
    source_conn_id: string;
    entity: string;
    rule_text: string;
    sample_rows?: Array<Record<string, unknown>>;
    redact_pii?: boolean;
  }): Promise<RuleCompilePreviewResponse>;
  applyRule(input: ApplyRuleInput): Promise<ApplyRuleResponse>;
  listRunRules(runId: string): Promise<BusinessRuleSpec[]>;
  removeRule(runId: string, ruleId: string): Promise<RemoveRuleResponse>;
  uploadConnectionFile(input: {
    file: File;
    conn_id: string;
    role?: "source" | "target";
    header_row: number;
    auto_detect_header?: boolean;
    skip_footer_rows: number;
    sync_mode: "full" | "incremental";
    watermark_column?: string;
  }): Promise<ConnectionSummary>;
  uploadSqliteFile(input: {
    file: File;
    conn_id: string;
    role?: "source" | "target";
  }): Promise<ConnectionSummary>;
  updateMergeVetoes(runId: string, excludedClusterIds: string[]): Promise<MergeVetoResponse>;
  downloadExportFile(
    connId: string,
    format: "xlsx" | "csv"
  ): Promise<{ blob: Blob; filename: string }>;
  addVirtualEntity(connId: string, input: CreateVirtualEntityInput): Promise<EntitySchema>;
  addEntityField(connId: string, entityName: string, input: AddFieldInput): Promise<AddFieldResponse>;
  updateMapping(
    mappingId: string,
    input: { mapping: CompiledMappingProposal["mapping_spec"]; run_id?: string | null }
  ): Promise<UpdateMappingResponse>;
  previewMapping(input: {
    source_conn_id: string;
    target_conn_id: string;
    entity_mapping: CompiledMappingProposal["mapping_spec"]["entities"][number];
    sample_rows?: Array<Record<string, unknown>>;
    redact_pii?: boolean;
    sample_size?: number;
    refresh?: boolean;
  }): Promise<MappingPreviewResponse>;
  verifyPasscode?(passcode: string): Promise<{ ok: boolean; passcode_required: boolean }>;
  setPasscode?(passcode: string): void;
  issueWsTicket?(runId: string): Promise<string>;
  subscribeEvents?: (runId: string, onEvent: (ev: RunEvent) => void) => () => void;
  listOAuthProviders?(): Promise<{ providers: OAuthProviderInfo[]; byoa_enabled: boolean }>;
  discoverOAuth?(issuerUrl: string, allowPrivateNetwork?: boolean): Promise<OAuthDiscoveryResult>;
  startOAuth?(input: OAuthStartInput): Promise<OAuthStartResult>;
  getOAuthStatus?(state: string): Promise<OAuthStatusResult>;
  getApiOrigin?(): string;
}
