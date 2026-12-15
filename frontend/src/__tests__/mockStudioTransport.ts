import {
  AddFieldInput,
  AddFieldResponse,
  ApplyRuleInput,
  ApplyRuleResponse,
  AuditCertificatePayload,
  BlastRadiusReport,
  BusinessRuleSpec,
  CompiledMappingProposal,
  ConnectionSummary,
  CreateRunInput,
  CreateVirtualEntityInput,
  EntityListItem,
  EntitySchema,
  ForensicsResponse,
  GateArtifactSnapshot,
  GateName,
  MappingPreviewResponse,
  MergeVetoResponse,
  MigrationResult,
  OAuthDiscoveryResult,
  OAuthProviderInfo,
  OAuthStartInput,
  OAuthStartResult,
  OAuthStatusResult,
  PaginatedEntitiesResponse,
  ProbeConnectionRequest,
  ProbeConnectionResponse,
  ProbeError,
  PromoteFKInput,
  PromoteFKResponse,
  QuarantineSnapshot,
  RegisterConnectionInput,
  RemoveRuleResponse,
  RollbackPreflight,
  RuleCompilePreviewResponse,
  RunEvent,
  RunRecordsResponse,
  RunState,
  RunSummary,
  SelfHealPlan,
  StaleArtifactHashError,
  StaticAuthInput,
  StudioHealthStatus,
  StudioTransport,
  UpdateMappingResponse,
} from "@/types/studio";

export class MockStudioTransport implements StudioTransport {
  readonly calls: Array<{ method: string; args: unknown[] }> = [];
  readonly savedAuthProfiles = new Map<string, StaticAuthInput>();
  readonly connections = new Map<string, ConnectionSummary>();
  readonly entitiesByConn = new Map<string, EntitySchema[]>();
  readonly rowCountsByConnEntity = new Map<string, number>();

  private eventListeners = new Map<string, Set<(ev: RunEvent) => void>>();
  private eventsByRun = new Map<string, RunEvent[]>();
  private runStates = new Map<string, RunState>();
  private runMappings = new Map<string, CompiledMappingProposal["mapping_spec"]>();
  private gateHashes = new Map<string, string>();
  private rulesByRun = new Map<string, BusinessRuleSpec[]>();
  private excludedClustersByRun = new Map<string, string[]>();
  private quarantineCleared = new Set<string>();
  private rolledBackRuns = new Set<string>();

  failNextProbeWith: { status: number; code: string } | null = null;
  simulateGate1Drift = false;
  simulateGate2Drift = false;
  simulateGate3Drift = false;
  healthOverrides: Partial<StudioHealthStatus> = {};
  expectedPasscode = "";
  oauthProviders: OAuthProviderInfo[] = [];
  oauthStartBehavior: ((input: OAuthStartInput) => OAuthStartResult) | null = null;
  oauthStatuses = new Map<string, OAuthStatusResult>();

  async listOAuthProviders() {
    this.record("listOAuthProviders");
    return { providers: this.oauthProviders, byoa_enabled: true };
  }

  async discoverOAuth(
    issuerUrl: string,
    allowPrivateNetwork = false
  ): Promise<OAuthDiscoveryResult> {
    this.record("discoverOAuth", issuerUrl, allowPrivateNetwork);
    const clean = issuerUrl.replace(/\/+$/, "");
    return {
      issuer: clean,
      authorization_endpoint: `${clean}/oauth/authorize`,
      token_endpoint: `${clean}/oauth/token`,
      scopes_supported: ["openid", "api"],
      discovered_from: `${clean}/.well-known/openid-configuration`,
    };
  }

  async startOAuth(input: OAuthStartInput): Promise<OAuthStartResult> {
    this.record("startOAuth", input);
    if (this.oauthStartBehavior) {
      return this.oauthStartBehavior(input);
    }
    const state = `st_${Math.random().toString(36).slice(2, 10)}`;
    const profileName = `oauth_${input.provider_id ?? "custom"}_1`;
    const connId = input.conn_id ?? `${input.side}_oauth_1`;
    if (!this.entitiesByConn.has(connId)) {
      this.seedDefaultTargetSchema(connId);
    }
    const seededCount = this.entitiesByConn.get(connId)?.length ?? 0;
    this.oauthStatuses.set(state, {
      state,
      status: "connected",
      conn_id: connId,
      profile_name: profileName,
      auth_profile: profileName,
      instance_url: input.instance_url ?? "https://api.example.com",
      protocol: input.protocol ?? "openapi3",
      entity_count: seededCount,
    });
    this.connections.set(connId, {
      conn_id: connId,
      protocol: input.protocol ?? "openapi3",
      endpoint_url: input.instance_url ?? "https://api.example.com",
      auth_profile: profileName,
      profile_template: input.profile_template ?? null,
      allow_private_network: Boolean(input.allow_private_network),
    });
    return {
      state,
      authorize_url: `https://login.example.com/authorize?state=${state}`,
      profile_name: profileName,
    };
  }

  async getOAuthStatus(state: string): Promise<OAuthStatusResult> {
    this.record("getOAuthStatus", state);
    return (
      this.oauthStatuses.get(state) ?? {
        state,
        status: "pending",
        profile_name: "oauth_pending",
      }
    );
  }

  getApiOrigin(): string {
    return typeof window !== "undefined" ? window.location.origin : "http://localhost:8000";
  }

  constructor() {
    this.seedDefaultTargetSchema("default_target");
  }

  private record(method: string, ...args: unknown[]) {
    this.calls.push({ method, args });
  }

  private seedDefaultTargetSchema(connId: string) {
    this.entitiesByConn.set(connId, [
      {
        name: "Departments",
        primary_key: "ID",
        natural_keys: ["DEPT_CODE"],
        fields: [
          {
            name: "ID",
            field_type: "string",
            nullable: false,
            is_primary_key: true,
            is_natural_key: false,
            is_auto_number: true,
            read_only: false,
          },
          {
            name: "DEPT_CODE",
            field_type: "string",
            nullable: false,
            is_primary_key: false,
            is_natural_key: true,
            is_auto_number: false,
            read_only: false,
          },
          {
            name: "DEPT_NAME",
            field_type: "string",
            nullable: false,
            is_primary_key: false,
            is_natural_key: false,
            is_auto_number: false,
            read_only: false,
          },
        ],
        foreign_keys: [],
        side_effects: [],
      },
      {
        name: "Employees",
        primary_key: "ID",
        natural_keys: ["EMAIL"],
        fields: [
          {
            name: "ID",
            field_type: "string",
            nullable: false,
            is_primary_key: true,
            is_natural_key: false,
            is_auto_number: true,
            read_only: false,
          },
          {
            name: "EMP_NAME",
            field_type: "string",
            nullable: false,
            is_primary_key: false,
            is_natural_key: false,
            is_auto_number: false,
            read_only: false,
          },
          {
            name: "STATUS",
            field_type: "string",
            nullable: true,
            is_primary_key: false,
            is_natural_key: false,
            is_auto_number: false,
            read_only: false,
          },
          {
            name: "DEPT_REF",
            field_type: "string",
            nullable: true,
            is_primary_key: false,
            is_natural_key: false,
            is_auto_number: false,
            read_only: false,
          },
        ],
        foreign_keys: [
          {
            source_entity: "Employees",
            source_field: "DEPT_REF",
            target_entity: "Departments",
            target_field: "ID",
            nullable: true,
          },
        ],
        side_effects: [],
      },
    ]);
  }

  async checkHealth(): Promise<StudioHealthStatus> {
    this.record("checkHealth");
    return {
      ok: true,
      service: "gt-adx",
      ai_enabled: true,
      ai_mode: "metadata_ai",
      ai_status_label: "Ready",
      ...this.healthOverrides,
    };
  }

  async verifyPasscode(
    passcode: string
  ): Promise<{ ok: boolean; passcode_required: boolean }> {
    this.record("verifyPasscode", passcode ? "[REDACTED]" : "");
    if (this.expectedPasscode && passcode !== this.expectedPasscode) {
      throw new Error("Workspace passcode required or invalid.");
    }
    return { ok: true, passcode_required: Boolean(this.expectedPasscode) };
  }

  async issueWsTicket(runId: string): Promise<string> {
    this.record("issueWsTicket", runId);
    return `ticket_${runId}`;
  }

  async listProfiles() {
    this.record("listProfiles");
    return [];
  }

  async registerStaticAuth(input: StaticAuthInput) {
    this.record("registerStaticAuth", input);
    this.savedAuthProfiles.set(input.profile_name, input);
    return { profile_name: input.profile_name };
  }

  async listConnections(): Promise<ConnectionSummary[]> {
    this.record("listConnections");
    return Array.from(this.connections.values());
  }

  async listRuns(): Promise<RunSummary[]> {
    this.record("listRuns");
    return [];
  }

  async registerConnection(input: RegisterConnectionInput): Promise<ConnectionSummary> {
    this.record("registerConnection", input);
    const summary: ConnectionSummary = {
      conn_id: input.conn_id,
      protocol: input.protocol,
      endpoint_url: input.endpoint_url,
      auth_profile: input.auth_profile ?? null,
      profile_template: input.profile_template ?? null,
      allow_private_network: Boolean(input.allow_private_network),
      sync_mode: input.sync_mode ?? "full",
      watermark_column: input.watermark_column ?? null,
    };
    this.connections.set(input.conn_id, summary);
    if (input.protocol === "file_export" && input.target_mirror_conn_id) {
      const mirrored = this.entitiesByConn.get(input.target_mirror_conn_id) ?? [];
      this.entitiesByConn.set(input.conn_id, mirrored);
    } else if (!this.entitiesByConn.has(input.conn_id)) {
      this.seedDefaultTargetSchema(input.conn_id);
    }
    return summary;
  }

  async probeConnection(input: ProbeConnectionRequest): Promise<ProbeConnectionResponse> {
    this.record("probeConnection", input);

    if (input.endpoint_url.includes("nonexistent.invalid")) {
      throw new ProbeError(502, {
        error_title: "We couldn't reach that server address",
        plain_english_reason:
          "The address nonexistent.invalid could not be resolved on the network.",
        suggested_fix: "Check the web address spelling and confirm the server is reachable.",
        technical_detail: "DNS lookup failed for nonexistent.invalid (getaddrinfo ENOTFOUND)",
        code: "DNS_RESOLUTION_FAILED",
        steps: [
          {
            step: 1,
            name: "Network Reachability",
            status: "failed",
            detail: "Address could not be resolved",
          },
          { step: 2, name: "Protocol Detection", status: "skipped", detail: "Skipped" },
          { step: 3, name: "Auth & Discovery", status: "skipped", detail: "Skipped" },
        ],
      });
    }

    if (
      (this.failNextProbeWith?.status === 401 || input.endpoint_url.includes("auth-gated")) &&
      !input.auth_profile
    ) {
      this.failNextProbeWith = null;
      throw new ProbeError(401, {
        error_title: "Sign-in required",
        plain_english_reason: "This endpoint responded with HTTP 401 and requires credentials.",
        suggested_fix: "Enter an access token or API key below and retry.",
        technical_detail: "HTTP 401 Unauthorized (WWW-Authenticate: Bearer)",
        code: "AUTH_REQUIRED",
        steps: [
          { step: 1, name: "Network Reachability", status: "passed", detail: "Host reachable" },
          { step: 2, name: "Protocol Detection", status: "passed", detail: "REST / OpenAPI" },
          {
            step: 3,
            name: "Auth & Discovery",
            status: "action_required",
            detail: "Credentials required",
          },
        ],
      });
    }

    const connId = input.conn_id ?? "conn_probe_1";
    const summary: ConnectionSummary = {
      conn_id: connId,
      protocol: input.protocol === "sql" ? "sql" : "openapi3",
      endpoint_url: input.endpoint_url,
      auth_profile: input.auth_profile ?? null,
      profile_template: input.profile_template ?? null,
      allow_private_network: Boolean(input.allow_private_network),
    };
    this.connections.set(connId, summary);
    if (!this.entitiesByConn.has(connId)) {
      this.seedDefaultTargetSchema(connId);
    }
    const ents = this.entitiesByConn.get(connId) ?? [];
    return {
      status: "connected",
      conn_id: connId,
      detected_protocol: summary.protocol,
      endpoint_url: input.endpoint_url,
      steps: [
        { step: 1, name: "Network Reachability", status: "passed", detail: "Host reachable" },
        { step: 2, name: "Protocol Detection", status: "passed", detail: "Verified" },
        {
          step: 3,
          name: "Auth & Discovery",
          status: "passed",
          detail: `${ents.length} tables found`,
        },
      ],
      entity_count: ents.length,
      total_rows: 12,
      entities: ents.map((e) => ({
        name: e.name,
        primary_key: e.primary_key,
        field_count: e.fields.length,
        fk_count: e.foreign_keys.length,
        side_effect_count: e.side_effects.length,
        row_count: 6,
      })),
      summary,
    };
  }

  async uploadConnectionFile(input: {
    file: File;
    conn_id: string;
    role?: "source" | "target";
    header_row: number;
    auto_detect_header?: boolean;
    skip_footer_rows: number;
    sync_mode: "full" | "incremental";
    watermark_column?: string;
  }): Promise<ConnectionSummary> {
    this.record("uploadConnectionFile", { conn_id: input.conn_id, name: input.file.name });
    const summary: ConnectionSummary = {
      conn_id: input.conn_id,
      protocol: "file_upload",
      endpoint_url: `upload://${input.file.name}`,
      allow_private_network: false,
      sync_mode: input.sync_mode,
      watermark_column: input.watermark_column ?? null,
      upload_diagnostics: input.file.name.includes("messy")
        ? { detected_header_row: 3, detected_delimiter: ";" }
        : { detected_header_row: input.header_row, detected_delimiter: "," },
    };
    this.connections.set(input.conn_id, summary);
    this.seedDefaultTargetSchema(input.conn_id);
    this.rowCountsByConnEntity.set(`${input.conn_id}:Departments`, 4);
    this.rowCountsByConnEntity.set(`${input.conn_id}:Employees`, 6);
    return summary;
  }

  async uploadSqliteFile(input: {
    file: File;
    conn_id: string;
    role?: "source" | "target";
  }): Promise<ConnectionSummary> {
    this.record("uploadSqliteFile", { conn_id: input.conn_id, name: input.file.name, role: input.role });
    const summary: ConnectionSummary = {
      conn_id: input.conn_id,
      protocol: "sql",
      endpoint_url: `sqlite:///${input.file.name}`,
      allow_private_network: true,
      upload_diagnostics: { filename: input.file.name, sqlite_staged: true, entity_count: 2 },
    };
    this.connections.set(input.conn_id, summary);
    this.seedDefaultTargetSchema(input.conn_id);
    this.rowCountsByConnEntity.set(`${input.conn_id}:Departments`, 4);
    this.rowCountsByConnEntity.set(`${input.conn_id}:Employees`, 6);
    return summary;
  }

  async listEntities(
    connId: string,
    params: { search?: string; limit?: number; offset?: number; writableOnly?: boolean } = {}
  ): Promise<PaginatedEntitiesResponse> {
    this.record("listEntities", connId, params);
    const needle = (params.search ?? "").trim().toLowerCase();
    const ents = (this.entitiesByConn.get(connId) ?? []).filter(
      (e) =>
        (!needle || e.name.toLowerCase().includes(needle)) &&
        (!params.writableOnly || e.writable !== false)
    );
    const items: EntityListItem[] = ents.map((e) => ({
      name: e.name,
      primary_key: e.primary_key,
      field_count: e.fields.filter((f) => !f.name.startsWith("__")).length,
      fk_count: e.foreign_keys.length,
      side_effect_count: e.side_effects.length,
      row_count: this.rowCountsByConnEntity.get(`${connId}:${e.name}`) ?? 6,
      is_described: e.fields.length > 0,
      writable: e.writable !== false,
    }));
    const offset = params.offset ?? 0;
    const limit = params.limit ?? 50;
    return {
      conn_id: connId,
      total: items.length,
      limit,
      offset,
      entities: items.slice(offset, offset + limit),
    };
  }

  async getEntityDetail(connId: string, entityName: string): Promise<EntitySchema> {
    this.record("getEntityDetail", connId, entityName);
    const ents = this.entitiesByConn.get(connId) ?? [];
    const found = ents.find((e) => e.name === entityName);
    if (!found) {
      throw new Error(`Entity ${entityName} not found`);
    }
    return found;
  }

  private async _compileSingle(input: {
    source_conn_id: string;
    source_entity: string;
    target_conn_id: string;
    target_entity: string;
  }): Promise<CompiledMappingProposal> {
    const src = await this.getEntityDetail(input.source_conn_id, input.source_entity);
    const fieldMappings = src.fields.map((f, idx) => ({
      source_field: f.name,
      source_fields: [f.name],
      target_field: f.name,
      mapping_kind: "direct" as const,
      confidence: idx === src.fields.length - 1 ? 0.82 : 1.0,
      needs_review: idx === src.fields.length - 1,
      rationale: idx === src.fields.length - 1 ? "Verify column match" : "Exact name match",
    }));
    return {
      mapping_spec: {
        entities: [
          {
            source_entity: input.source_entity,
            target_entity: input.target_entity,
            field_mappings: fieldMappings,
            match_keys: src.natural_keys,
            fuzzy_match_fields: [],
            numeric_reconcile_fields: [],
          },
        ],
      },
      field_proposals: {
        [input.source_entity]: fieldMappings.map((fm) => ({
          source_field: fm.source_field,
          target_field: fm.target_field,
          confidence: fm.confidence,
          rationale: fm.rationale,
          needs_review: fm.needs_review,
          picklist_maps: [],
        })),
      },
      requires_hitl_review: true,
      llm_tokens_at_runtime: 0,
    };
  }

  async compileMapping(input: {
    source_conn_id: string;
    source_entity: string;
    target_conn_id: string;
    target_entity: string;
  }): Promise<CompiledMappingProposal> {
    this.record("compileMapping", input);
    return this._compileSingle(input);
  }

  async compileBatch(input: {
    source_conn_id: string;
    target_conn_id: string;
    pairs: Array<{ source_entity: string; target_entity: string }>;
  }) {
    this.record("compileBatch", input);
    const results = await Promise.all(
      input.pairs.map((p) =>
        this._compileSingle({
          source_conn_id: input.source_conn_id,
          source_entity: p.source_entity,
          target_conn_id: input.target_conn_id,
          target_entity: p.target_entity,
        })
      )
    );
    const entities = results.flatMap((r) => r.mapping_spec.entities);
    const fieldProposals: Record<string, CompiledMappingProposal["field_proposals"][string]> = {};
    results.forEach((r) => {
      Object.assign(fieldProposals, r.field_proposals);
    });
    return {
      mapping_spec: { entities },
      field_proposals: fieldProposals,
      compiled_count: entities.length,
      skipped_entities: [] as Array<{
        entity: string;
        reason: string;
        technical_detail?: string | null;
      }>,
      requires_hitl_review: results.some((r) => r.requires_hitl_review),
      llm_tokens_at_runtime: 0,
    };
  }

  async createRun(input: CreateRunInput): Promise<MigrationResult> {
    this.record("createRun", input);
    const runId = input.run_id ?? "run-mock-001";
    this.runStates.set(runId, "AWAITING_SCHEMA_APPROVAL");
    this.runMappings.set(runId, input.mapping);
    this.gateHashes.set(`${runId}:schema_approval`, "hash_g1_initial");
    this.gateHashes.set(`${runId}:hygiene_approval`, "hash_g2_initial");
    this.gateHashes.set(`${runId}:execution_approval`, "hash_g3_initial");
    this.eventsByRun.set(runId, [
      {
        run_id: runId,
        seq_no: 1,
        event_type: "PHASE_STARTED",
        payload: { stage: "DISCOVERING" },
        timestamp_utc: "2026-12-06T06:00:00Z",
      },
      {
        run_id: runId,
        seq_no: 2,
        event_type: "SCHEMA_DISCOVERED",
        payload: { entities: input.mapping.entities.map((e) => e.source_entity) },
        timestamp_utc: "2026-12-06T06:00:01Z",
      },
    ]);
    return {
      run_id: runId,
      state: "AWAITING_SCHEMA_APPROVAL",
      paused_gate: "schema_approval",
      paused_artifact_hash: "hash_g1_initial",
      plan: {
        sccs: [],
        phases: input.mapping.entities.map((em, i) => ({
          phase_index: i,
          mode: "insert",
          entity: em.target_entity,
          cluster_entities: [],
          deferred_fk_fields: [],
          depends_on_entities: [],
        })),
        rollback_order: input.mapping.entities.map((em) => em.target_entity).reverse(),
        blocking_warnings: [],
      },
    };
  }

  async getRunSummary(runId: string): Promise<RunSummary> {
    this.record("getRunSummary", runId);
    const state = this.runStates.get(runId) ?? "QUARANTINE_REVIEW";
    const healed = this.quarantineCleared.has(runId);
    const rolledBack = this.rolledBackRuns.has(runId);
    return {
      run_id: runId,
      state,
      record_counts: rolledBack
        ? { SUCCEEDED: 0, QUARANTINED: 0, BLOCKED_ON_PARENT: 0 }
        : healed
          ? { SUCCEEDED: 10, QUARANTINED: 0, BLOCKED_ON_PARENT: 0 }
          : { SUCCEEDED: 8, QUARANTINED: 1, BLOCKED_ON_PARENT: 1 },
      decisions: [],
      reconciliation: {
        passed: healed && !rolledBack,
        entities: [
          {
            source_entity: "Departments",
            target_entity: "Departments",
            source_total_rows: 4,
            merged_duplicates_count: 1,
            quarantined_or_blocked_count: healed ? 0 : 1,
            expected_target_rows: healed ? 3 : 2,
            actual_target_rows: healed ? 3 : 2,
            orphaned_fk_count: 0,
            passed: healed,
          },
        ],
      },
    };
  }

  async getGateArtifact(runId: string, gate: GateName): Promise<GateArtifactSnapshot> {
    this.record("getGateArtifact", runId, gate);
    if (gate === "schema_approval" && this.simulateGate1Drift) {
      this.simulateGate1Drift = false;
      this.gateHashes.set(`${runId}:schema_approval`, "hash_g1_fresh");
    }
    if (gate === "hygiene_approval" && this.simulateGate2Drift) {
      this.simulateGate2Drift = false;
      this.gateHashes.set(`${runId}:hygiene_approval`, "hash_g2_fresh");
    }
    if (gate === "execution_approval" && this.simulateGate3Drift) {
      this.simulateGate3Drift = false;
      this.gateHashes.set(`${runId}:execution_approval`, "hash_g3_fresh");
    }

    const hash = this.gateHashes.get(`${runId}:${gate}`) ?? `hash_${gate}`;
    if (gate === "hygiene_approval") {
      const excl = this.excludedClustersByRun.get(runId) ?? [];
      const isExcluded = excl.includes("Departments:D001");
      return {
        run_id: runId,
        gate,
        artifact_hash: hash,
        approved: false,
        payload: {
          merged_duplicates: { Departments: isExcluded ? 0 : 1 },
          excluded_cluster_ids: excl,
          auto_clean_summary: isExcluded
            ? "Standardized 2 country values"
            : "Standardized 2 country values and proposed merging 1 duplicate group",
          proposals: [
            {
              cluster_id: "Departments:D001",
              entity: "Departments",
              golden_source_id: "D001",
              merged_source_ids: ["D001", "D001_DUP"],
              match_score: 0.96,
              blocking_key: "FIN",
              reason: "Matching department code and name",
              excluded: isExcluded,
              before_records: [
                { ID: "D001", DEPT_CODE: "FIN", DEPT_NAME: "Finance" },
                { ID: "D001_DUP", DEPT_CODE: "FIN", DEPT_NAME: "Finance Dept" },
              ],
              golden_record: { ID: "D001", DEPT_CODE: "FIN", DEPT_NAME: "Finance" },
              total_records_in_cluster: 2,
            },
          ],
        },
      };
    }

    return {
      run_id: runId,
      gate,
      artifact_hash: hash,
      approved: false,
      payload: {
        in_scope_links: [
          {
            child_entity: "Employees",
            child_field: "DEPT_CODE",
            parent_entity: "Departments",
            parent_field: "DEPT_CODE",
          },
        ],
        plan: {
          sccs: [],
          phases: [
            {
              phase_index: 0,
              mode: "insert",
              entity: "Departments",
              cluster_entities: [],
              deferred_fk_fields: [],
              depends_on_entities: [],
            },
            {
              phase_index: 1,
              mode: "insert",
              entity: "Employees",
              cluster_entities: [],
              deferred_fk_fields: [],
              depends_on_entities: ["Departments"],
            },
          ],
          rollback_order: ["Employees", "Departments"],
          blocking_warnings: [],
        },
      },
    };
  }

  async getSafetyPreview(runId: string): Promise<BlastRadiusReport> {
    this.record("getSafetyPreview", runId);
    const rules = this.rulesByRun.get(runId) ?? [];
    const empCount = rules.length > 0 ? 5 : 6;
    return {
      affected_entities: ["Departments", "Employees"],
      estimated_inserts: { Departments: 3, Employees: empCount },
      sequence_findings: [
        {
          entity: "Departments",
          field: "ID",
          sequence_name: "departments_id_seq",
          strategy: "read_only_skip",
          is_read_only: true,
          irreversible_on_rollback: true,
          warning: "Destination auto-number IDs are assigned automatically on insert.",
          recommended_action: "Keep automatic numbering.",
        },
      ],
      side_effects: [
        {
          kind: "validation_rule",
          name: "Require positive budget",
          entity: "Departments",
          blocking: true,
          severity: "medium",
          description: "Validates department records before saving.",
        },
      ],
      parent_lock_order_applied: true,
      irreversible_risk_score: 25,
      warnings: [],
    };
  }

  async quickFixReadiness(
    runId: string,
    _fixes: Array<{ entity: string; field: string; issue_type: string; action: string }>
  ): Promise<BlastRadiusReport> {
    this.record("quickFixReadiness", runId, _fixes);
    const preview = await this.getSafetyPreview(runId);
    return { ...preview, data_readiness_issues: [] };
  }

  async approveGate(
    runId: string,
    input: { gate: GateName; approver: string; expected_artifact_hash?: string; notes?: string }
  ): Promise<void> {
    this.record("approveGate", runId, input);
    const latest = this.gateHashes.get(`${runId}:${input.gate}`);
    if (input.expected_artifact_hash && latest && input.expected_artifact_hash !== latest) {
      throw new StaleArtifactHashError("Hash changed", input.expected_artifact_hash, latest);
    }
  }

  async resumeRun(runId: string, options?: { background?: boolean }): Promise<RunSummary> {
    this.record("resumeRun", runId, options);
    const current = this.runStates.get(runId);
    if (current === "AWAITING_SCHEMA_APPROVAL") {
      this.runStates.set(runId, "AWAITING_HYGIENE_APPROVAL");
    } else if (current === "AWAITING_HYGIENE_APPROVAL") {
      this.runStates.set(runId, "AWAITING_EXECUTION_APPROVAL");
    } else {
      this.runStates.set(runId, "QUARANTINE_REVIEW");
      const existing = this.eventsByRun.get(runId) ?? [];
      this.eventsByRun.set(runId, [
        ...existing,
        {
          run_id: runId,
          seq_no: 3,
          event_type: "BATCH_PROGRESS",
          payload: { entity: "Departments", succeeded: 2, total: 3 },
          timestamp_utc: "2026-12-06T06:00:02Z",
        },
        {
          run_id: runId,
          seq_no: 4,
          event_type: "ROW_QUARANTINED",
          payload: { entity: "Departments", source_id: "D003" },
          timestamp_utc: "2026-12-06T06:00:03Z",
        },
      ]);
    }
    return this.getRunSummary(runId);
  }

  async getQuarantine(runId: string): Promise<QuarantineSnapshot> {
    this.record("getQuarantine", runId);
    if (this.quarantineCleared.has(runId)) {
      return { run_id: runId, quarantined: [], blocked_on_parent: [] };
    }
    return {
      run_id: runId,
      quarantined: [
        {
          entity: "Departments",
          source_id: "D003",
          status: "QUARANTINED",
          error_message: "Budget value must be positive",
          human_summary:
            "Budget must be zero or positive — record 'D003' had a negative value that failed destination rules.",
        },
      ],
      blocked_on_parent: [
        {
          entity: "Employees",
          source_id: "E009",
          status: "BLOCKED_ON_PARENT",
          error_message: "Parent department paused",
        },
      ],
    };
  }

  async proposeSelfHeal(runId: string): Promise<SelfHealPlan> {
    this.record("proposeSelfHeal", runId);
    this.gateHashes.set(`${runId}:quarantine_resolution`, "hash_g4_plan");
    return {
      run_id: runId,
      proposals: [
        {
          source_entity: "Departments",
          target_entity: "Departments",
          error_signature: "NEGATIVE_BUDGET",
          affected_source_ids: ["D003"],
          target_field: "BUDGET",
          repair_sql: "ABS(BUDGET)",
          confidence: 0.95,
          rationale: "Convert negative budget amount to positive before retrying.",
          human_summary: "1 record paused due to a negative budget value.",
          human_fix_summary: "Change negative budget values to positive numbers and retry.",
        },
      ],
      artifact_hash: "hash_g4_plan",
    };
  }

  async applySelfHeal(runId: string) {
    this.record("applySelfHeal", runId);
    this.quarantineCleared.add(runId);
    this.runStates.set(runId, "COMPLETED");
    const ev: RunEvent = {
      run_id: runId,
      seq_no: 5,
      event_type: "PARITY_VERIFIED",
      payload: { passed: true },
      timestamp_utc: "2026-12-06T06:00:05Z",
    };
    const existing = this.eventsByRun.get(runId) ?? [];
    this.eventsByRun.set(runId, [...existing, ev]);
    this.emitEvent(ev);
    return { repaired_succeeded: 1, still_quarantined: 0, unblocked_succeeded: 1 };
  }

  async getRollbackPreflight(runId: string): Promise<RollbackPreflight> {
    this.record("getRollbackPreflight", runId);
    return {
      run_id: runId,
      applied_wal_count: this.rolledBackRuns.has(runId) ? 0 : 10,
      sequence_gap_warnings: [
        "Departments.ID auto-numbers will keep a numbering gap if removed.",
      ],
      requires_sequence_confirmation: true,
    };
  }

  async rollbackRun(runId: string, confirmSequenceGaps: boolean) {
    this.record("rollbackRun", runId, confirmSequenceGaps);
    this.rolledBackRuns.add(runId);
    this.runStates.set(runId, "ROLLED_BACK");
    return { state: "ROLLED_BACK" as const, compensated_count: 10 };
  }

  async getRunEvents(runId: string): Promise<RunEvent[]> {
    this.record("getRunEvents", runId);
    return this.eventsByRun.get(runId) ?? [];
  }

  async getCertificate(
    runId: string
  ): Promise<{ json: AuditCertificatePayload; html: string }> {
    this.record("getCertificate", runId);
    return {
      json: {
        certificate_id: `cert-${runId}`,
        run_id: runId,
        generated_at_utc: "2026-12-06T06:00:10Z",
        run_state: this.runStates.get(runId) ?? "COMPLETED",
        source_system: "source",
        target_system: "target",
        certificate_sha256: "abc123",
        wal_entries_total: 10,
        wal_compensated_total: 0,
        record_status_counts: { SUCCEEDED: 10 },
      },
      html: "<html><body><h1>Grant Thornton Bharat LLP Final Report</h1></body></html>",
    };
  }

  async downloadCertificatePdf(
    runId: string
  ): Promise<{ blob: Blob; filename: string }> {
    this.record("downloadCertificatePdf", runId);
    return {
      blob: new Blob(["%PDF-1.4\n%GT-ADX Assurance Report\n"], {
        type: "application/pdf",
      }),
      filename: `GT-ADX-Transfer-Report-${runId}.pdf`,
    };
  }

  async analyzeForensics(connId: string, entityNames?: string[]): Promise<ForensicsResponse> {
    this.record("analyzeForensics", connId, entityNames);
    return {
      conn_id: connId,
      proposals: [
        {
          source_entity: "Employees",
          source_col: "DEPT_REF",
          target_entity: "Departments",
          target_col: "ID",
          overlap_ratio: 1.0,
          confidence: 0.98,
          source_distinct_count: 3,
          target_distinct_count: 3,
          rationale: "Every employee department reference matches a department ID.",
        },
      ],
    };
  }

  async promoteForeignKey(connId: string, input: PromoteFKInput): Promise<PromoteFKResponse> {
    this.record("promoteForeignKey", connId, input);
    const ent = await this.getEntityDetail(connId, input.source_entity);
    return {
      conn_id: connId,
      entity: ent,
      edge: {
        source_entity: input.source_entity,
        source_field: input.source_col,
        target_entity: input.target_entity,
        target_field: input.target_col,
        nullable: true,
      },
      invalidated_run_ids: [],
    };
  }

  async compilePreviewRule(input: {
    source_conn_id: string;
    entity: string;
    rule_text: string;
  }): Promise<RuleCompilePreviewResponse> {
    this.record("compilePreviewRule", input);
    return {
      rule: {
        rule_id: "rule_archived",
        entity: input.entity,
        rule_text: input.rule_text,
        exclude_where_sql: "STATUS = 'Archived'",
        column_updates: {},
        rationale: "Excludes archived rows",
        used_fallback: false,
        llm_tokens_at_runtime: 0,
      },
      rows_before: 6,
      rows_excluded: 1,
      rows_modified: 0,
      sample_diffs: [
        {
          row_index: 1,
          status: "EXCLUDED",
          before_row: { EMP_NAME: "A***", STATUS: "Archived" },
          after_row: {},
        },
      ],
      llm_tokens_at_runtime: 0,
    };
  }

  async applyRule(input: ApplyRuleInput): Promise<ApplyRuleResponse> {
    this.record("applyRule", input);
    const spec: BusinessRuleSpec = input.rule ?? {
      rule_id: "rule_archived",
      entity: input.entity,
      rule_text: input.rule_text,
      exclude_where_sql: "STATUS = 'Archived'",
      column_updates: {},
      rationale: "Excludes archived rows",
      used_fallback: false,
      llm_tokens_at_runtime: 0,
    };
    const next = [...(this.rulesByRun.get(input.run_id) ?? []), spec];
    this.rulesByRun.set(input.run_id, next);
    this.gateHashes.set(`${input.run_id}:hygiene_approval`, "hash_g2_after_rule");
    return {
      run_id: input.run_id,
      entity: input.entity,
      rule: spec,
      gate2_artifact_hash: "hash_g2_after_rule",
      active_rules: next,
    };
  }

  async listRunRules(runId: string): Promise<BusinessRuleSpec[]> {
    this.record("listRunRules", runId);
    return this.rulesByRun.get(runId) ?? [];
  }

  async removeRule(runId: string, ruleId: string): Promise<RemoveRuleResponse> {
    this.record("removeRule", runId, ruleId);
    const remaining = (this.rulesByRun.get(runId) ?? []).filter((r) => r.rule_id !== ruleId);
    this.rulesByRun.set(runId, remaining);
    this.gateHashes.set(`${runId}:hygiene_approval`, "hash_g2_after_remove");
    return {
      run_id: runId,
      removed_rule_id: ruleId,
      gate2_artifact_hash: "hash_g2_after_remove",
      remaining_rules: remaining,
    };
  }

  async updateMergeVetoes(runId: string, excludedClusterIds: string[]): Promise<MergeVetoResponse> {
    this.record("updateMergeVetoes", runId, excludedClusterIds);
    this.excludedClustersByRun.set(runId, excludedClusterIds);
    this.gateHashes.set(`${runId}:hygiene_approval`, "hash_g2_after_veto");
    const gate = await this.getGateArtifact(runId, "hygiene_approval");
    return {
      run_id: runId,
      excluded_cluster_ids: excludedClusterIds,
      gate2_artifact_hash: "hash_g2_after_veto",
      merged_duplicates: (gate.payload.merged_duplicates as Record<string, number>) ?? {},
      auto_clean_summary: String(gate.payload.auto_clean_summary ?? ""),
      proposals: (gate.payload.proposals as MergeVetoResponse["proposals"]) ?? [],
    };
  }

  async downloadExportFile(connId: string, format: "xlsx" | "csv") {
    this.record("downloadExportFile", connId, format);
    return {
      blob: new Blob(["mock-export-bytes"], { type: "application/octet-stream" }),
      filename: `cleaned-export.${format}`,
    };
  }

  async addVirtualEntity(connId: string, input: CreateVirtualEntityInput): Promise<EntitySchema> {
    this.record("addVirtualEntity", connId, input);
    const ent: EntitySchema = {
      name: input.name,
      primary_key: input.primary_key,
      natural_keys: input.natural_keys ?? [],
      external_id_field: input.external_id_field ?? null,
      fields: input.fields ?? [],
      foreign_keys: [],
      side_effects: [],
    };
    const cur = this.entitiesByConn.get(connId) ?? [];
    this.entitiesByConn.set(connId, [...cur, ent]);
    return ent;
  }

  async addEntityField(
    connId: string,
    entityName: string,
    input: AddFieldInput
  ): Promise<AddFieldResponse> {
    this.record("addEntityField", connId, entityName, input);
    const ents = this.entitiesByConn.get(connId) ?? [];
    const target = ents.find((e) => e.name === entityName);
    if (!target) throw new Error("Entity not found");
    target.fields.push({
      name: input.name,
      field_type: input.field_type,
      nullable: input.nullable ?? true,
      is_primary_key: Boolean(input.is_primary_key),
      is_natural_key: false,
      is_auto_number: Boolean(input.is_auto_number),
      read_only: false,
      default: input.default_value ?? null,
    });
    return {
      conn_id: connId,
      entity: target,
      sql_ddl: `ALTER TABLE "${entityName}" ADD COLUMN "${input.name}" TEXT;`,
      salesforce_xml: `<CustomField><fullName>${input.name}</fullName></CustomField>`,
      invalidated_run_ids: input.run_id ? [input.run_id] : [],
    };
  }

  async updateMapping(
    mappingId: string,
    input: { mapping: CompiledMappingProposal["mapping_spec"]; run_id?: string | null }
  ): Promise<UpdateMappingResponse> {
    this.record("updateMapping", mappingId, input);
    if (input.run_id) {
      this.runMappings.set(input.run_id, input.mapping);
      this.gateHashes.set(`${input.run_id}:schema_approval`, "hash_g1_updated");
    }
    return {
      mapping_id: mappingId,
      mapping: input.mapping,
      gate1_artifact_hash: input.run_id ? "hash_g1_updated" : null,
    };
  }

  async previewMapping(input: {
    source_conn_id: string;
    target_conn_id: string;
    entity_mapping: CompiledMappingProposal["mapping_spec"]["entities"][number];
    sample_rows?: Array<Record<string, unknown>>;
    redact_pii?: boolean;
    sample_size?: number;
    refresh?: boolean;
  }): Promise<MappingPreviewResponse> {
    this.record("previewMapping", input);
    const rows = Array.from({ length: 10 }, (_, idx) => {
      const targetRow: Record<string, unknown> = {};
      for (const fm of input.entity_mapping.field_mappings) {
        targetRow[fm.target_field] =
          fm.mapping_kind === "constant" ? fm.constant_value : `Val_${idx + 1}`;
      }
      return {
        row_index: idx + 1,
        source_row: {
          ID: `S-${idx + 1}`,
          DEPT_CODE: `D0${idx + 1}`,
          DEPT_NAME: `Department ${idx + 1}`,
          EMP_NAME: `Person ${idx + 1}`,
          STATUS: "Active",
          DEPT_REF: `D0${idx + 1}`,
        },
        target_row: targetRow,
        cell_warnings:
          idx === 0 && input.entity_mapping.field_mappings[0]
            ? {
                [input.entity_mapping.field_mappings[0].target_field]: [
                  {
                    target_field: input.entity_mapping.field_mappings[0].target_field,
                    severity: "warning" as const,
                    code: "CHECK_LENGTH",
                    message: "Shortened to fit column width",
                  },
                ],
              }
            : {},
      };
    });
    return {
      rows,
      warning_count: 1,
      error_count: 0,
      llm_tokens_at_runtime: 0,
    };
  }

  async getRunRecords(
    runId: string,
    _params?: { entity?: string; status?: string; limit?: number; offset?: number }
  ): Promise<RunRecordsResponse> {
    this.record("getRunRecords", runId);
    const rolledBack = this.runStates.get(runId) === "ROLLED_BACK";
    return {
      run_id: runId,
      total: 2,
      items: [
        {
          entity: "Departments",
          target_entity: "Departments",
          source_pk: "D01",
          target_id: "dep-tgt-1",
          status: rolledBack ? "ROLLED_BACK" : "SUCCEEDED",
          error: null,
          updated_at: "2026-12-15T00:00:00Z",
        },
        {
          entity: "Employees",
          target_entity: "Employees",
          source_pk: "E01",
          target_id: "emp-tgt-1",
          status: rolledBack ? "ROLLED_BACK" : "SUCCEEDED",
          error: null,
          updated_at: "2026-12-15T00:00:00Z",
        },
      ],
    };
  }

  emitEvent(ev: RunEvent) {
    const set = this.eventListeners.get(ev.run_id);
    if (!set) return;
    for (const cb of set) {
      cb(ev);
    }
  }

  subscribeEvents = (runId: string, onEvent: (ev: RunEvent) => void): (() => void) => {
    let set = this.eventListeners.get(runId);
    if (!set) {
      set = new Set();
      this.eventListeners.set(runId, set);
    }
    set.add(onEvent);
    return () => {
      set?.delete(onEvent);
    };
  };
}
