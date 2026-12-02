export type StudioMode = "live" | "sandbox";

export type DrawerTab = "connect" | "schema" | "preflight" | "cutover" | null;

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
  | "QUARANTINE_REVIEW"
  | "COMPLETED"
  | "ROLLING_BACK"
  | "ROLLED_BACK"
  | "FAILED";

export type RunEventType =
  | "PHASE_STARTED"
  | "SCHEMA_DISCOVERED"
  | "GATE_PAUSED"
  | "BATCH_PROGRESS"
  | "CYCLE_PATCH_APPLIED"
  | "ROW_QUARANTINED"
  | "SELF_HEAL_PROPOSED"
  | "PARITY_VERIFIED"
  | "ROLLBACK_COMPLETED";

export interface ConnectionSummary {
  conn_id: string;
  protocol: string;
  endpoint_url: string;
  auth_profile?: string | null;
  profile_template?: string | null;
  allow_private_network: boolean;
}

export interface RegisterConnectionInput {
  conn_id: string;
  protocol: "sql" | "openapi3" | "odata" | "graphql" | "yaml_profile" | "yaml_spec";
  endpoint_url: string;
  auth_profile?: string;
  profile_template?: string;
  api_version?: string;
  allow_private_network?: boolean;
  sdl_text?: string;
  yaml_spec_text?: string;
}

export interface StaticAuthInput {
  profile_name: string;
  auth_type: "api_key" | "bearer" | "db_uri";
  api_key?: string;
  access_token?: string;
  db_uri?: string;
}

export interface EntityListItem {
  name: string;
  primary_key: string;
  field_count: number;
  fk_count: number;
  side_effect_count: number;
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
  is_auto_number: boolean;
  sequence_name?: string | null;
  sequence_strategy?: string;
  read_only: boolean;
  semantic_hint?: string | null;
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

export interface CompiledMappingProposal {
  mapping_spec: {
    entities: Array<{
      source_entity: string;
      target_entity: string;
      field_mappings: Array<{
        source_field: string;
        target_field: string;
        transform_sql?: string | null;
      }>;
      match_keys: string[];
      fuzzy_match_fields: string[];
      numeric_reconcile_fields: string[];
    }>;
  };
  field_proposals: Record<string, FieldMappingProposal[]>;
  requires_hitl_review: boolean;
  llm_tokens_at_runtime: number;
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
  entity: string;
  golden_source_id: string;
  merged_source_ids: string[];
  match_score: number;
  blocking_key: string;
  reason: string;
  before_records?: Array<Record<string, string | number | null>>;
  golden_record?: Record<string, string | number | null>;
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

export interface BlastRadiusReport {
  affected_entities: string[];
  estimated_inserts: Record<string, number>;
  sequence_findings: SequenceFinding[];
  side_effects: SideEffectDescriptor[];
  parent_lock_order_applied: boolean;
  irreversible_risk_score: number;
  warnings: string[];
}

export interface QuarantinedRecord {
  entity: string;
  source_id: string;
  status: string;
  error_message: string | null;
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
}

export interface SelfHealPlan {
  run_id: string;
  proposals: SelfHealProposal[];
  artifact_hash: string;
}

export interface RollbackPreflight {
  run_id: string;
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
  record_counts: Record<string, number>;
  decisions: Array<{
    gate: GateName;
    decision: string;
    approver: string;
    decided_at_utc: string;
    artifact_hash: string;
  }>;
  reconciliation: {
    passed: boolean;
    entities: Array<{
      source_entity: string;
      target_entity: string;
      source_total_rows: number;
      merged_duplicates_count: number;
      quarantined_or_blocked_count: number;
      expected_target_rows: number;
      actual_target_rows: number;
      orphaned_fk_count: number;
      passed: boolean;
    }>;
  } | null;
}

export interface AuditCertificatePayload {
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
  readonly mode: StudioMode;
  checkHealth(): Promise<{ ok: boolean; service: string }>;
  listProfiles(): Promise<Array<{ name: string; protocol: string; description: string }>>;
  registerStaticAuth(input: StaticAuthInput): Promise<{ profile_name: string }>;
  startPkce(input: {
    profile_name: string;
    auth_url: string;
    token_url: string;
    client_id: string;
    redirect_uri: string;
    scopes: string[];
  }): Promise<{ session_id: string; authorization_url: string; state: string }>;
  listConnections(): Promise<ConnectionSummary[]>;
  listRuns(): Promise<RunSummary[]>;
  registerConnection(input: RegisterConnectionInput): Promise<ConnectionSummary>;
  listEntities(
    connId: string,
    params: { search?: string; limit?: number; offset?: number }
  ): Promise<PaginatedEntitiesResponse>;
  getEntityDetail(connId: string, entityName: string): Promise<EntitySchema>;
  compileMapping(input: {
    source_conn_id: string;
    source_entity: string;
    target_conn_id: string;
    target_entity: string;
  }): Promise<CompiledMappingProposal>;
  getRunSummary(runId: string): Promise<RunSummary>;
  getGateArtifact(runId: string, gate: GateName): Promise<GateArtifactSnapshot>;
  approveGate(
    runId: string,
    input: { gate: GateName; approver: string; expected_artifact_hash?: string; notes?: string }
  ): Promise<void>;
  resumeRun(runId: string): Promise<RunSummary>;
  getQuarantine(runId: string): Promise<QuarantineSnapshot>;
  proposeSelfHeal(runId: string): Promise<SelfHealPlan>;
  applySelfHeal(runId: string): Promise<{ repaired_succeeded: number; still_quarantined: number }>;
  getRollbackPreflight(runId: string): Promise<RollbackPreflight>;
  rollbackRun(runId: string, confirmSequenceGaps: boolean): Promise<{ state: RunState; compensated_count: number }>;
  getRunEvents(runId: string, sinceSeq?: number): Promise<RunEvent[]>;
  getCertificate(runId: string): Promise<{ json: AuditCertificatePayload; html: string }>;
  simulateArtifactDrift?(runId: string, gate: GateName): Promise<string>;
}
