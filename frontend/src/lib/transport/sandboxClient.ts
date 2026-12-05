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
  CreateVirtualEntityInput,
  EditableFieldMapping,
  EntityListItem,
  EntitySchema,
  ForensicsResponse,
  GateArtifactSnapshot,
  GateName,
  MappingPreviewResponse,
  MergeProposal,
  MigrationPlan,
  PaginatedEntitiesResponse,
  PromoteFKInput,
  PromoteFKResponse,
  ProposedForeignKeyEdge,
  QuarantineSnapshot,
  RegisterConnectionInput,
  RemoveRuleResponse,
  RollbackPreflight,
  RuleCompilePreviewResponse,
  RuleSampleDiff,
  RunEvent,
  RunState,
  RunSummary,
  SelfHealPlan,
  StaleArtifactHashError,
  StaticAuthInput,
  StudioHealthStatus,
  StudioTransport,
  UpdateMappingResponse,
  XRayCellWarning,
  XRayPreviewRow,
} from "@/types/studio";

const CORE_SOURCE_ENTITIES: EntitySchema[] = [
  {
    name: "Departments",
    primary_key: "DEPT_PK",
    natural_keys: ["DEPT_TITLE"],
    fields: [
      {
        name: "DEPT_PK",
        field_type: "int64",
        nullable: false,
        is_primary_key: true,
        is_natural_key: false,
        is_auto_number: true,
        sequence_name: "DEPT_PK_SEQ",
        read_only: true,
      },
      {
        name: "DEPT_TITLE",
        field_type: "string",
        nullable: false,
        is_primary_key: false,
        is_natural_key: true,
        is_auto_number: false,
        read_only: false,
      },
      {
        name: "COST_CENTER_BUDGET",
        field_type: "float64",
        nullable: false,
        is_primary_key: false,
        is_natural_key: false,
        is_auto_number: false,
        read_only: false,
      },
      {
        name: "COUNTRY_RAW",
        field_type: "string",
        nullable: true,
        is_primary_key: false,
        is_natural_key: false,
        is_auto_number: false,
        read_only: false,
        semantic_hint: "country",
      },
      {
        name: "MGR_EMP_ID",
        field_type: "int64",
        nullable: true,
        is_primary_key: false,
        is_natural_key: false,
        is_auto_number: false,
        read_only: false,
      },
    ],
    foreign_keys: [
      {
        source_entity: "Departments",
        source_field: "MGR_EMP_ID",
        target_entity: "Employees",
        target_field: "EMP_PK",
        nullable: true,
      },
    ],
    side_effects: [],
  },
  {
    name: "Employees",
    primary_key: "EMP_PK",
    natural_keys: ["WORK_EMAIL"],
    fields: [
      {
        name: "EMP_PK",
        field_type: "int64",
        nullable: false,
        is_primary_key: true,
        is_natural_key: false,
        is_auto_number: true,
        sequence_name: "EMP_PK_SEQ",
        read_only: true,
      },
      {
        name: "FIRST_NAME",
        field_type: "string",
        nullable: false,
        is_primary_key: false,
        is_natural_key: false,
        is_auto_number: false,
        read_only: false,
      },
      {
        name: "LAST_NAME",
        field_type: "string",
        nullable: false,
        is_primary_key: false,
        is_natural_key: false,
        is_auto_number: false,
        read_only: false,
      },
      {
        name: "WORK_EMAIL",
        field_type: "string",
        nullable: true,
        is_primary_key: false,
        is_natural_key: true,
        is_auto_number: false,
        read_only: false,
        semantic_hint: "email",
      },
      {
        name: "PHONE_RAW",
        field_type: "string",
        nullable: true,
        is_primary_key: false,
        is_natural_key: false,
        is_auto_number: false,
        read_only: false,
        semantic_hint: "phone",
      },
      {
        name: "DEPT_REF_ID",
        field_type: "int64",
        nullable: false,
        is_primary_key: false,
        is_natural_key: false,
        is_auto_number: false,
        read_only: false,
      },
    ],
    foreign_keys: [
      {
        source_entity: "Employees",
        source_field: "DEPT_REF_ID",
        target_entity: "Departments",
        target_field: "DEPT_PK",
        nullable: false,
      },
    ],
    side_effects: [],
  },
];

const CORE_TARGET_ENTITIES: EntitySchema[] = [
  {
    name: "Department__c",
    primary_key: "Id",
    natural_keys: ["Name"],
    external_id_field: "Legacy_External_Id__c",
    fields: [
      {
        name: "Id",
        field_type: "string",
        nullable: false,
        is_primary_key: true,
        is_natural_key: false,
        is_auto_number: true,
        sequence_name: "Department__c.Id",
        read_only: true,
      },
      {
        name: "Legacy_Sequence__c",
        field_type: "string",
        nullable: false,
        is_primary_key: false,
        is_natural_key: true,
        is_auto_number: true,
        sequence_name: "DEPT-0001_SEQ",
        sequence_strategy: "rebase_via_temp_text",
        read_only: true,
      },
      {
        name: "Name",
        field_type: "string",
        nullable: false,
        is_primary_key: false,
        is_natural_key: true,
        is_auto_number: false,
        read_only: false,
      },
      {
        name: "Annual_Budget__c",
        field_type: "float64",
        nullable: false,
        is_primary_key: false,
        is_natural_key: false,
        is_auto_number: false,
        read_only: false,
      },
      {
        name: "ISO_Country__c",
        field_type: "string",
        nullable: true,
        is_primary_key: false,
        is_natural_key: false,
        is_auto_number: false,
        read_only: false,
        semantic_hint: "country",
      },
      {
        name: "Manager__c",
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
        source_entity: "Department__c",
        source_field: "Manager__c",
        target_entity: "Employee__c",
        target_field: "Id",
        nullable: true,
      },
    ],
    side_effects: [
      {
        kind: "validation_rule",
        name: "DepartmentBudgetPolicy",
        entity: "Department__c",
        blocking: true,
        severity: "high",
        description: "Rejects negative Annual_Budget__c values mid-batch",
      },
      {
        kind: "trigger",
        name: "DeptAuditLedgerTrigger",
        entity: "Department__c",
        blocking: false,
        severity: "medium",
        description: "Emits downstream ERP webhook on department creation",
      },
    ],
  },
  {
    name: "Employee__c",
    primary_key: "Id",
    natural_keys: ["Email__c"],
    external_id_field: "Legacy_External_Id__c",
    fields: [
      {
        name: "Id",
        field_type: "string",
        nullable: false,
        is_primary_key: true,
        is_natural_key: false,
        is_auto_number: true,
        sequence_name: "Employee__c.Id",
        read_only: true,
      },
      {
        name: "Full_Name__c",
        field_type: "string",
        nullable: false,
        is_primary_key: false,
        is_natural_key: false,
        is_auto_number: false,
        read_only: false,
      },
      {
        name: "Email__c",
        field_type: "string",
        nullable: true,
        is_primary_key: false,
        is_natural_key: true,
        is_auto_number: false,
        read_only: false,
        semantic_hint: "email",
      },
      {
        name: "Phone_E164__c",
        field_type: "string",
        nullable: true,
        is_primary_key: false,
        is_natural_key: false,
        is_auto_number: false,
        read_only: false,
        semantic_hint: "phone",
      },
      {
        name: "Department__c",
        field_type: "string",
        nullable: false,
        is_primary_key: false,
        is_natural_key: false,
        is_auto_number: false,
        read_only: false,
      },
    ],
    foreign_keys: [
      {
        source_entity: "Employee__c",
        source_field: "Department__c",
        target_entity: "Department__c",
        target_field: "Id",
        nullable: false,
      },
    ],
    side_effects: [
      {
        kind: "duplicate_rule",
        name: "EmployeeEmailDuplicateRule",
        entity: "Employee__c",
        blocking: false,
        severity: "medium",
        description: "Flags non-canonical duplicate Email__c inserts",
      },
      {
        kind: "audit_field_perm",
        name: "SetAuditFieldsOnCreate",
        entity: "Employee__c",
        blocking: false,
        severity: "low",
        description: "Preserves CreatedDate / CreatedById when permitted",
      },
    ],
  },
];

function buildCatalogList(core: EntitySchema[], totalCount: number, prefix: string): EntityListItem[] {
  const items: EntityListItem[] = core.map((e) => ({
    name: e.name,
    primary_key: e.primary_key,
    field_count: e.fields.length,
    fk_count: e.foreign_keys.length,
    side_effect_count: e.side_effects.length,
  }));
  const domains = [
    "Ledger",
    "Invoice",
    "CostCenter",
    "Territory",
    "Contract",
    "Asset",
    "Quote",
    "Vendor",
    "PurchaseOrder",
    "Entitlement",
  ];
  for (let i = items.length; i < totalCount; i += 1) {
    const dom = domains[i % domains.length];
    items.push({
      name: `${prefix}${dom}_${String(i).padStart(3, "0")}`,
      primary_key: "Id",
      field_count: 14 + (i % 25),
      fk_count: (i % 4) + 1,
      side_effect_count: i % 3,
    });
  }
  return items;
}

export class InteractiveSandboxTransport implements StudioTransport {
  readonly mode = "sandbox" as const;

  private connections: ConnectionSummary[] = [
    {
      conn_id: "src_legacy_sap_sql",
      protocol: "sql",
      endpoint_url: "postgresql://***:***@erp-core.internal:5432/fin_hr",
      auth_profile: "sap_sql_readonly",
      allow_private_network: true,
    },
    {
      conn_id: "tgt_salesforce_odata",
      protocol: "yaml_profile",
      endpoint_url: "https://gt-client.my.salesforce.com",
      auth_profile: "sf_oauth_pkce",
      profile_template: "salesforce_composite_graph",
      allow_private_network: false,
    },
  ];

  private sourceList = buildCatalogList(CORE_SOURCE_ENTITIES, 854, "ERP_");
  private targetList = buildCatalogList(CORE_TARGET_ENTITIES, 862, "SF_");
  private customEntities: Record<string, Record<string, EntitySchema>> = {};
  private customFields: Record<string, Record<string, EntitySchema["fields"]>> = {};
  private customFks: Record<string, Record<string, EntitySchema["foreign_keys"]>> = {};
  private promotedProposals = new Set<string>();
  private activeRulesByRun: Record<string, BusinessRuleSpec[]> = {};
  private uploadedRows: Record<string, Record<string, Array<Record<string, unknown>>>> = {};
  private savedMapping: CompiledMappingProposal["mapping_spec"] | null = null;

  private runState: RunState = "AWAITING_SCHEMA_APPROVAL";
  private gateHashes: Record<GateName, string> = {
    schema_approval: "8f4b2c1a90d4e55f71c28e33a09b4e11d722ca8b9910f4c12a3488e77bc19204",
    hygiene_approval: "3a7e19c804bd12aa90e5c21f44b8901d63a0ef22c81749d0aa223f11805d319c",
    execution_approval: "e19d44b072fa8801cd320b9e56a41129f0803c1b29927108de6412bb7120c31a",
    quarantine_resolution: "7c2208f1aa9831bd054e9211d8a3f07c645210ee9482ab31c0981ff27104e829",
  };
  private approvedGates = new Set<GateName>();
  private decisions: RunSummary["decisions"] = [];
  private selfHealProposed = false;
  private selfHealApplied = false;
  private rolledBack = false;
  private events: RunEvent[] = [
    {
      run_id: "ADX-2026-089",
      seq_no: 1,
      event_type: "PHASE_STARTED",
      payload: { stage: "DISCOVERING" },
      timestamp_utc: "2026-12-02T13:20:00Z",
    },
    {
      run_id: "ADX-2026-089",
      seq_no: 2,
      event_type: "SCHEMA_DISCOVERED",
      payload: {
        source_entities: ["Departments", "Employees"],
        target_entities: ["Department__c", "Employee__c"],
        sccs: [["Department__c", "Employee__c"]],
      },
      timestamp_utc: "2026-12-02T13:20:02Z",
    },
    {
      run_id: "ADX-2026-089",
      seq_no: 3,
      event_type: "GATE_PAUSED",
      payload: {
        gate: "schema_approval",
        state: "AWAITING_SCHEMA_APPROVAL",
        artifact_hash: "8f4b2c1a90d4e55f71c28e33a09b4e11d722ca8b9910f4c12a3488e77bc19204",
      },
      timestamp_utc: "2026-12-02T13:20:03Z",
    },
  ];

  private listeners = new Set<(ev: RunEvent) => void>();

  subscribeSandboxEvents(listener: (ev: RunEvent) => void): () => void {
    this.listeners.add(listener);
    return () => {
      this.listeners.delete(listener);
    };
  }

  private emitEvent(eventType: RunEvent["event_type"], payload: Record<string, unknown>) {
    const ev: RunEvent = {
      run_id: "ADX-2026-089",
      seq_no: this.events.length + 1,
      event_type: eventType,
      payload,
      timestamp_utc: new Date().toISOString(),
    };
    this.events.push(ev);
    this.listeners.forEach((fn) => fn(ev));
  }

  async checkHealth(): Promise<StudioHealthStatus> {
    return {
      ok: true,
      service: "gt-adx-sandbox",
      ai_mode: "deterministic",
      ai_status_label: "0 GPU \u00b7 Deterministic Mode",
    };
  }

  async listProfiles() {
    return [
      {
        name: "salesforce_bulk_v2",
        protocol: "yaml_spec",
        description: "Salesforce Bulk API 2.0 async ingest & upsert profile",
      },
      {
        name: "salesforce_composite_graph",
        protocol: "yaml_spec",
        description: "Salesforce Composite Graph atomic multi-entity cycle profile",
      },
      {
        name: "sap_s4hana_odata_v4",
        protocol: "odata",
        description: "SAP S/4HANA OData V4 $metadata + $batch + x-csrf-token profile",
      },
    ];
  }

  async registerStaticAuth(input: StaticAuthInput) {
    return { profile_name: input.profile_name };
  }

  async startPkce(input: {
    profile_name: string;
    auth_url: string;
    token_url: string;
    client_id: string;
    redirect_uri: string;
    scopes: string[];
  }) {
    const state = "sandbox-pkce-state-991";
    const qs = new URLSearchParams({
      response_type: "code",
      client_id: input.client_id,
      redirect_uri: input.redirect_uri,
      state,
      code_challenge_method: "S256",
    });
    return {
      session_id: "sess-sandbox-01",
      authorization_url: `${input.auth_url}?${qs.toString()}`,
      state,
    };
  }

  async listConnections() {
    return [...this.connections];
  }

  async listRuns(): Promise<RunSummary[]> {
    return [await this.getRunSummary("ADX-2026-089")];
  }

  async registerConnection(input: RegisterConnectionInput): Promise<ConnectionSummary> {
    if (
      input.protocol !== "sql" &&
      !input.allow_private_network &&
      (input.endpoint_url.includes("169.254.") ||
        input.endpoint_url.includes("127.0.0.1") ||
        input.endpoint_url.includes("10.0."))
    ) {
      throw new Error(
        "SSRFBlockedError: Private/link-local target blocked unless allow_private_network is enabled"
      );
    }
    const summary: ConnectionSummary = {
      conn_id: input.conn_id,
      protocol: input.protocol,
      endpoint_url: input.endpoint_url,
      auth_profile: input.auth_profile ?? null,
      profile_template: input.profile_template ?? null,
      allow_private_network: Boolean(input.allow_private_network),
    };
    this.connections = [
      ...this.connections.filter((c) => c.conn_id !== input.conn_id),
      summary,
    ];
    return summary;
  }

  async listEntities(
    connId: string,
    params: { search?: string; limit?: number; offset?: number }
  ): Promise<PaginatedEntitiesResponse> {
    const uploaded = this.customEntities[connId];
    const base: EntityListItem[] =
      uploaded && !connId.startsWith("src") && !connId.startsWith("tgt")
        ? Object.values(uploaded).map((e) => ({
            name: e.name,
            primary_key: e.primary_key,
            field_count: e.fields.length,
            fk_count: e.foreign_keys.length,
            side_effect_count: e.side_effects.length,
          }))
        : [
            ...(connId.startsWith("src") ? this.sourceList : this.targetList),
            ...Object.values(uploaded ?? {}).map((e) => ({
              name: e.name,
              primary_key: e.primary_key,
              field_count: e.fields.length,
              fk_count: e.foreign_keys.length,
              side_effect_count: e.side_effects.length,
            })),
          ];
    const needle = (params.search ?? "").trim().toLowerCase();
    const filtered = needle ? base.filter((e) => e.name.toLowerCase().includes(needle)) : base;
    const offset = params.offset ?? 0;
    const limit = params.limit ?? 50;
    return {
      conn_id: connId,
      total: filtered.length,
      limit,
      offset,
      entities: filtered.slice(offset, offset + limit),
    };
  }

  async getEntityDetail(connId: string, entityName: string): Promise<EntitySchema> {
    const customEnt = this.customEntities[connId]?.[entityName];
    const pool = [...CORE_SOURCE_ENTITIES, ...CORE_TARGET_ENTITIES];
    const baseFound = customEnt ?? pool.find((e) => e.name === entityName);
    const added = this.customFields[connId]?.[entityName] ?? [];
    const addedFks = this.customFks[connId]?.[entityName] ?? [];
    if (baseFound) {
      return {
        ...baseFound,
        fields: [...baseFound.fields, ...added],
        foreign_keys: [...baseFound.foreign_keys, ...addedFks],
      };
    }
    return {
      name: entityName,
      primary_key: "Id",
      natural_keys: ["External_Key__c"],
      fields: [
        {
          name: "Id",
          field_type: "string",
          nullable: false,
          is_primary_key: true,
          is_natural_key: false,
          is_auto_number: true,
          sequence_name: `${entityName}.Id`,
          read_only: true,
        },
        {
          name: "External_Key__c",
          field_type: "string",
          nullable: false,
          is_primary_key: false,
          is_natural_key: true,
          is_auto_number: false,
          read_only: false,
        },
        {
          name: "Name",
          field_type: "string",
          nullable: false,
          is_primary_key: false,
          is_natural_key: false,
          is_auto_number: false,
          read_only: false,
        },
        ...added,
      ],
      foreign_keys: [...addedFks],
      side_effects: [],
    };
  }

  async compileMapping(input: {
    source_conn_id: string;
    source_entity: string;
    target_conn_id: string;
    target_entity: string;
  }): Promise<CompiledMappingProposal> {
    return {
      mapping_spec: {
        entities: [
          {
            source_entity: input.source_entity,
            target_entity: input.target_entity,
            field_mappings: [
              { source_field: "DEPT_TITLE", target_field: "Name" },
              { source_field: "COST_CENTER_BUDGET", target_field: "Annual_Budget__c" },
              {
                source_field: "COUNTRY_RAW",
                target_field: "ISO_Country__c",
                transform_sql: "UPPER(TRIM(COUNTRY_RAW))",
              },
              { source_field: "MGR_EMP_ID", target_field: "Manager__c" },
            ],
            match_keys: ["Name"],
            fuzzy_match_fields: ["Name"],
            numeric_reconcile_fields: ["Annual_Budget__c"],
          },
        ],
      },
      field_proposals: {
        [input.source_entity]: [
          {
            source_field: "DEPT_TITLE",
            target_field: "Name",
            confidence: 0.97,
            rationale: "Semantic synonym match ('TITLE' -> 'Name') + non-null primary label",
            needs_review: false,
            picklist_maps: [],
          },
          {
            source_field: "COST_CENTER_BUDGET",
            target_field: "Annual_Budget__c",
            confidence: 0.94,
            rationale: "Numeric currency semantics match ('BUDGET' -> 'Annual_Budget__c')",
            needs_review: false,
            picklist_maps: [],
          },
          {
            source_field: "COUNTRY_RAW",
            target_field: "ISO_Country__c",
            confidence: 0.89,
            rationale: "ISO-3166 alpha-2 normalization with picklist mapping",
            needs_review: false,
            transform_sql: "UPPER(TRIM(COUNTRY_RAW))",
            picklist_maps: [
              {
                source_value: "united states",
                target_value: "US",
                confidence: 0.99,
                rationale: "ISO-3166 alpha-2 standard",
              },
              {
                source_value: "Bharat / IN",
                target_value: "IN",
                confidence: 0.95,
                rationale: "ISO-3166 alpha-2 standard",
              },
            ],
          },
          {
            source_field: "FIRST_NAME + LAST_NAME",
            target_field: "Full_Name__c",
            confidence: 0.92,
            rationale: "Multi-column merge via DuckDB scalar concatenation",
            needs_review: false,
            transform_sql: "TRIM(FIRST_NAME || ' ' || LAST_NAME)",
            picklist_maps: [],
          },
          {
            source_field: "MGR_EMP_ID",
            target_field: "Manager__c",
            confidence: 0.78,
            rationale: "Cyclic FK lookup deferred to Phase 2 micro-PATCH via key_map",
            needs_review: true,
            picklist_maps: [],
          },
        ],
      },
      requires_hitl_review: true,
      llm_tokens_at_runtime: 0,
    };
  }

  async getRunSummary(runId: string): Promise<RunSummary> {
    let counts: Record<string, number> = { PENDING: 12 };
    if (this.rolledBack) {
      counts = { COMPENSATED: 12 };
    } else if (this.runState === "QUARANTINE_REVIEW") {
      counts = { SUCCEEDED: 9, QUARANTINED: 1, BLOCKED_ON_PARENT: 2 };
    } else if (this.runState === "COMPLETED") {
      counts = { SUCCEEDED: 12 };
    }

    return {
      run_id: runId,
      state: this.runState,
      record_counts: counts,
      decisions: [...this.decisions],
      reconciliation:
        this.runState === "QUARANTINE_REVIEW" ||
        this.runState === "COMPLETED" ||
        this.runState === "ROLLED_BACK"
          ? {
              passed: this.runState === "COMPLETED",
              entities: [
                {
                  source_entity: "Departments",
                  target_entity: "Department__c",
                  source_total_rows: 5,
                  merged_duplicates_count: 1,
                  quarantined_or_blocked_count: this.runState === "QUARANTINE_REVIEW" ? 1 : 0,
                  expected_target_rows: this.runState === "QUARANTINE_REVIEW" ? 3 : 4,
                  actual_target_rows:
                    this.rolledBack ? 0 : this.runState === "QUARANTINE_REVIEW" ? 3 : 4,
                  orphaned_fk_count: 0,
                  passed: !this.rolledBack,
                },
                {
                  source_entity: "Employees",
                  target_entity: "Employee__c",
                  source_total_rows: 10,
                  merged_duplicates_count: 2,
                  quarantined_or_blocked_count: this.runState === "QUARANTINE_REVIEW" ? 2 : 0,
                  expected_target_rows: this.runState === "QUARANTINE_REVIEW" ? 6 : 8,
                  actual_target_rows:
                    this.rolledBack ? 0 : this.runState === "QUARANTINE_REVIEW" ? 6 : 8,
                  orphaned_fk_count: 0,
                  passed: !this.rolledBack,
                },
              ],
            }
          : null,
    };
  }

  async getGateArtifact(runId: string, gate: GateName): Promise<GateArtifactSnapshot> {
    const hash = this.gateHashes[gate];
    if (gate === "schema_approval") {
      const plan: MigrationPlan = {
        sccs: [["Department__c", "Employee__c"]],
        phases: [
          {
            phase_index: 0,
            mode: "insert",
            entity: "Department__c",
            cluster_entities: [],
            deferred_fk_fields: ["Manager__c"],
            depends_on_entities: [],
          },
          {
            phase_index: 1,
            mode: "insert",
            entity: "Employee__c",
            cluster_entities: [],
            deferred_fk_fields: [],
            depends_on_entities: ["Department__c"],
          },
          {
            phase_index: 2,
            mode: "patch",
            entity: "Department__c",
            cluster_entities: [],
            deferred_fk_fields: ["Manager__c"],
            depends_on_entities: [],
          },
        ],
        rollback_order: ["Employee__c", "Department__c"],
        blocking_warnings: [],
      };
      return {
        run_id: runId,
        gate,
        artifact_hash: hash,
        approved: this.approvedGates.has(gate),
        payload: { plan },
      };
    }

    if (gate === "hygiene_approval") {
      const proposals: MergeProposal[] = [
        {
          entity: "Employees",
          golden_source_id: "EMP-10",
          merged_source_ids: ["EMP-10", "EMP-20"],
          match_score: 0.942,
          blocking_key: "alice smith jones",
          reason: "DuckDB jaro_winkler_similarity=0.942 on canonicalized lower/trimmed key",
          before_records: [
            {
              EMP_PK: "EMP-10",
              Full_Name__c: "ALICE   SMITH-JONES",
              Email__c: "Alice@Acme.com",
              Phone_E164__c: null,
            },
            {
              EMP_PK: "EMP-20",
              Full_Name__c: "alice smith jones",
              Email__c: null,
              Phone_E164__c: "(415) 555-0100",
            },
          ],
          golden_record: {
            EMP_PK: "EMP-10 (Crosswalk: EMP-10, EMP-20 -> Id)",
            Full_Name__c: "Alice Smith-Jones",
            Email__c: "alice@acme.com",
            Phone_E164__c: "+14155550100",
          },
        },
      ];
      return {
        run_id: runId,
        gate,
        artifact_hash: hash,
        approved: this.approvedGates.has(gate),
        payload: { proposals, crosswalk_links_preserved: 2 },
      };
    }

    if (gate === "execution_approval") {
      const report: BlastRadiusReport = {
        affected_entities: ["Department__c", "Employee__c"],
        estimated_inserts: { Department__c: 4, Employee__c: 8 },
        sequence_findings: [
          {
            entity: "Department__c",
            field: "Legacy_Sequence__c",
            sequence_name: "DEPT-0001_SEQ",
            strategy: "rebase_via_temp_text",
            is_read_only: true,
            irreversible_on_rollback: true,
            warning:
              "Target Auto-Number Legacy_Sequence__c advances irreversibly; WAL rollback leaves permanent sequence gaps.",
            recommended_action: "Rebase post-cutover or preserve legacy key in External_Id__c",
          },
        ],
        side_effects: [
          ...(CORE_TARGET_ENTITIES[0].side_effects ?? []),
          ...(CORE_TARGET_ENTITIES[1].side_effects ?? []),
        ],
        parent_lock_order_applied: true,
        irreversible_risk_score: 74,
        warnings: [
          "Parent-ID batch sort enabled on Employee__c.Department__c to prevent row-lock contention.",
        ],
      };
      return {
        run_id: runId,
        gate,
        artifact_hash: hash,
        approved: this.approvedGates.has(gate),
        payload: report as unknown as Record<string, unknown>,
      };
    }

    return {
      run_id: runId,
      gate,
      artifact_hash: hash,
      approved: this.approvedGates.has(gate),
      payload: (await this.proposeSelfHeal(runId)) as unknown as Record<string, unknown>,
    };
  }

  async approveGate(
    _runId: string,
    input: { gate: GateName; approver: string; expected_artifact_hash?: string; notes?: string }
  ) {
    const latest = this.gateHashes[input.gate];
    if (input.expected_artifact_hash && input.expected_artifact_hash !== latest) {
      throw new StaleArtifactHashError(
        `Stale artifact hash for ${input.gate}: expected ${input.expected_artifact_hash.slice(0, 12)}, latest ${latest.slice(0, 12)}`,
        input.expected_artifact_hash,
        latest
      );
    }
    this.approvedGates.add(input.gate);
    this.decisions.push({
      gate: input.gate,
      decision: "APPROVED",
      approver: input.approver,
      decided_at_utc: new Date().toISOString(),
      artifact_hash: latest,
    });
  }

  async simulateArtifactDrift(_runId: string, gate: GateName): Promise<string> {
    const mutated = `${Date.now().toString(16)}f910ab34c8812d9e4421a90b7712e55481ca2019f012bc4a`;
    this.gateHashes[gate] = mutated.slice(0, 64).padEnd(64, "a");
    this.approvedGates.delete(gate);
    return this.gateHashes[gate];
  }

  async resumeRun(runId: string): Promise<RunSummary> {
    if (this.runState === "AWAITING_SCHEMA_APPROVAL" && this.approvedGates.has("schema_approval")) {
      this.runState = "AWAITING_HYGIENE_APPROVAL";
      this.emitEvent("GATE_PAUSED", {
        gate: "hygiene_approval",
        state: this.runState,
        artifact_hash: this.gateHashes.hygiene_approval,
      });
    } else if (
      this.runState === "AWAITING_HYGIENE_APPROVAL" &&
      this.approvedGates.has("hygiene_approval")
    ) {
      this.runState = "AWAITING_EXECUTION_APPROVAL";
      this.emitEvent("GATE_PAUSED", {
        gate: "execution_approval",
        state: this.runState,
        artifact_hash: this.gateHashes.execution_approval,
      });
    } else if (
      this.runState === "AWAITING_EXECUTION_APPROVAL" &&
      this.approvedGates.has("execution_approval")
    ) {
      this.emitEvent("BATCH_PROGRESS", {
        entity: "Department__c",
        mode: "insert",
        succeeded: 3,
        total: 4,
      });
      this.emitEvent("ROW_QUARANTINED", {
        entity: "Departments",
        source_id: "DEPT-204",
        error: "ValidationRule(DepartmentBudgetPolicy): negative budget -25000",
      });
      this.emitEvent("BATCH_PROGRESS", {
        entity: "Employee__c",
        mode: "insert",
        succeeded: 6,
        total: 8,
      });
      this.emitEvent("CYCLE_PATCH_APPLIED", {
        entity: "Department__c",
        fields: ["Manager__c"],
        patched: 3,
      });
      this.runState = "QUARANTINE_REVIEW";
      this.emitEvent("PARITY_VERIFIED", {
        passed: false,
        state: "QUARANTINE_REVIEW",
      });
    }
    return this.getRunSummary(runId);
  }

  async getQuarantine(runId: string): Promise<QuarantineSnapshot> {
    if (this.selfHealApplied || this.rolledBack) {
      return { run_id: runId, quarantined: [], blocked_on_parent: [] };
    }
    return {
      run_id: runId,
      quarantined: [
        {
          entity: "Departments",
          source_id: "DEPT-204",
          status: "QUARANTINED",
          error_message: "ValidationRule(DepartmentBudgetPolicy): rejected negative budget -25000",
          payload: { Name: "NegativeOps", Annual_Budget__c: -25000, ISO_Country__c: "US" },
          heal_attempt: 0,
        },
      ],
      blocked_on_parent: [
        {
          entity: "Employees",
          source_id: "EMP-301",
          status: "BLOCKED_ON_PARENT",
          error_message:
            "Blocked locally on parent Department__c (source_id=DEPT-204, status=QUARANTINED)",
        },
        {
          entity: "Employees",
          source_id: "EMP-302",
          status: "BLOCKED_ON_PARENT",
          error_message:
            "Blocked locally on parent Department__c (source_id=DEPT-204, status=QUARANTINED)",
        },
      ],
    };
  }

  async proposeSelfHeal(runId: string): Promise<SelfHealPlan> {
    this.selfHealProposed = true;
    const plan: SelfHealPlan = {
      run_id: runId,
      artifact_hash: this.gateHashes.quarantine_resolution,
      proposals: [
        {
          source_entity: "Departments",
          target_entity: "Department__c",
          error_signature:
            "ValidationRule(DepartmentBudgetPolicy): rejected negative budget -<NUM>",
          affected_source_ids: ["DEPT-204"],
          target_field: "Annual_Budget__c",
          repair_sql: 'ABS("Annual_Budget__c")',
          confidence: 0.92,
          rationale:
            "Coerce negative Annual_Budget__c (-25000 -> 25000) via safe scalar ABS() before replay",
        },
      ],
    };
    this.emitEvent("SELF_HEAL_PROPOSED", {
      proposal_count: 1,
      artifact_hash: plan.artifact_hash,
    });
    return plan;
  }

  async applySelfHeal(runId: string) {
    if (!this.approvedGates.has("quarantine_resolution")) {
      throw new Error("Gate quarantine_resolution requires HITL approval before replay");
    }
    this.selfHealApplied = true;
    this.runState = "COMPLETED";
    this.emitEvent("BATCH_PROGRESS", {
      entity: "Department__c",
      mode: "self_heal_replay",
      succeeded: 1,
      total: 1,
    });
    this.emitEvent("PARITY_VERIFIED", { passed: true, state: "COMPLETED" });
    void runId;
    return { repaired_succeeded: 1, still_quarantined: 0 };
  }

  async getRollbackPreflight(runId: string): Promise<RollbackPreflight> {
    return {
      run_id: runId,
      applied_wal_count: this.rolledBack ? 0 : this.selfHealApplied ? 15 : 11,
      sequence_gap_warnings: [
        "SEQUENCE GAP WARNING [Department__c.Legacy_Sequence__c]: Target sequence 'DEPT-0001_SEQ' advanced during load; compensating DELETE rollback leaves permanent numbering gaps.",
      ],
      requires_sequence_confirmation: true,
    };
  }

  async rollbackRun(_runId: string, confirmSequenceGaps: boolean) {
    if (!confirmSequenceGaps) {
      return { state: this.runState, compensated_count: 0 };
    }
    const count = this.selfHealApplied ? 15 : 11;
    this.rolledBack = true;
    this.runState = "ROLLED_BACK";
    this.emitEvent("ROLLBACK_COMPLETED", { compensated_count: count });
    return { state: this.runState, compensated_count: count };
  }

  async getRunEvents(_runId: string, sinceSeq = 0) {
    return this.events.filter((e) => e.seq_no > sinceSeq);
  }

  async getCertificate(runId: string) {
    const summary = await this.getRunSummary(runId);
    const cert: AuditCertificatePayload = {
      certificate_id: `cert-${runId}`,
      run_id: runId,
      generated_at_utc: new Date().toISOString(),
      run_state: summary.state,
      source_system: "src_legacy_sap_sql",
      target_system: "tgt_salesforce_odata",
      certificate_sha256: "9b1e7c4420a18fd9c340b712a98e120f55c88e12a908d4b71a20ee8841c09d12",
      wal_entries_total: this.selfHealApplied ? 15 : 11,
      wal_compensated_total: this.rolledBack ? (this.selfHealApplied ? 15 : 11) : 0,
      record_status_counts: summary.record_counts,
    };
    const html = `<!DOCTYPE html>
<html lang="en"><head><meta charset="utf-8" />
<style>
  body { font-family: Inter, system-ui, sans-serif; padding: 24px; color: #161326; background: #ffffff; }
  .hdr { border-bottom: 3px solid #4f2d7f; padding-bottom: 12px; margin-bottom: 16px; }
  .brand { font-size: 11px; letter-spacing: 0.08em; text-transform: uppercase; color: #4f2d7f; font-weight: 700; }
  h1 { font-size: 18px; margin: 4px 0 0; color: #2b144d; }
  table { width: 100%; border-collapse: collapse; margin-top: 12px; font-size: 12px; }
  th, td { border: 1px solid #e0dcd7; padding: 8px 10px; text-align: left; }
  th { background: #f7f6f4; color: #2b144d; }
  code { font-family: monospace; font-size: 11px; background: #f7f6f4; padding: 2px 4px; }
</style></head><body>
  <div class="hdr">
    <div class="brand">Grant Thornton Bharat LLP — Enterprise Applications &amp; Transformation</div>
    <h1>GT-ADX Migration Audit &amp; Parity Certificate</h1>
  </div>
  <p><strong>Run ID:</strong> ${cert.run_id} | <strong>State:</strong> ${cert.run_state}</p>
  <p><strong>Integrity SHA-256:</strong> <code>${cert.certificate_sha256}</code></p>
  <p><strong>WAL Entries:</strong> ${cert.wal_entries_total} (Compensated: ${cert.wal_compensated_total})</p>
  <table>
    <thead><tr><th>Entity</th><th>Expected</th><th>Actual</th><th>Orphan FKs</th><th>Status</th></tr></thead>
    <tbody>
      ${(summary.reconciliation?.entities ?? [])
        .map(
          (e) =>
            `<tr><td>${e.source_entity} -&gt; ${e.target_entity}</td><td>${e.expected_target_rows}</td><td>${e.actual_target_rows}</td><td>${e.orphaned_fk_count}</td><td>${e.passed ? "PASS" : "FAIL"}</td></tr>`
        )
        .join("")}
    </tbody>
  </table>
</body></html>`;
    return { json: cert, html };
  }

  async analyzeForensics(connId: string): Promise<ForensicsResponse> {
    const candidates: ProposedForeignKeyEdge[] = [
      {
        source_entity: "Employees",
        source_col: "COST_CENTER_REF",
        target_entity: "Departments",
        target_col: "DEPT_PK",
        overlap_ratio: 1.0,
        confidence: 0.97,
        source_distinct_count: 8,
        target_distinct_count: 10,
        rationale:
          "DuckDB set inclusion: 8/8 non-null child values exist in Departments.DEPT_PK (overlap=100%)",
      },
      {
        source_entity: "Employees",
        source_col: "MGR_EMP_PK",
        target_entity: "Employees",
        target_col: "EMP_PK",
        overlap_ratio: 0.94,
        confidence: 0.91,
        source_distinct_count: 16,
        target_distinct_count: 20,
        rationale:
          "Nullable hierarchy FK: non-null TRIM overlap=94% with Employees.EMP_PK",
      },
    ];
    const filtered = candidates.filter((p) => {
      const k = `${connId}:${p.source_entity}.${p.source_col}->${p.target_entity}.${p.target_col}`;
      return !this.promotedProposals.has(k);
    });
    return { conn_id: connId, proposals: filtered };
  }

  async promoteForeignKey(
    connId: string,
    input: PromoteFKInput
  ): Promise<PromoteFKResponse> {
    const edge = {
      source_entity: input.source_entity,
      source_field: input.source_col,
      target_entity: input.target_entity,
      target_field: input.target_col,
      nullable: input.nullable ?? true,
    };
    const byConn = this.customFks[connId] ?? {};
    this.customFks[connId] = {
      ...byConn,
      [input.source_entity]: [...(byConn[input.source_entity] ?? []), edge],
    };
    this.promotedProposals.add(
      `${connId}:${input.source_entity}.${input.source_col}->${input.target_entity}.${input.target_col}`
    );
    const rid = input.run_id ?? "ADX-2026-089";
    this.gateHashes.schema_approval = `${Date.now().toString(16).padStart(16, "0")}e7b2c1a90d4e55f71c28e33a09b4e11d722ca8b9910f4c12`;
    this.approvedGates.delete("schema_approval");
    this.emitEvent("SCHEMA_DISCOVERED", {
      promoted_fk: `${input.source_entity}.${input.source_col} -> ${input.target_entity}.${input.target_col}`,
      invalidated_gate: "schema_approval",
    });
    return {
      conn_id: connId,
      entity: await this.getEntityDetail(connId, input.source_entity),
      edge,
      invalidated_run_ids: [rid],
    };
  }

  private compileRuleDeterministic(entity: string, ruleText: string): BusinessRuleSpec {
    const text = ruleText.trim();
    const excludeMatch = text.match(
      /exclude\s+(?:all\s+)?(?:records\s+)?where\s+([A-Za-z_][A-Za-z0-9_]*)\s*(?:=|is)\s*'([^']+)'/i
    );
    const excludeYearMatch = text.match(/before\s+(\d{4})/i);
    const excludeSql = excludeMatch
      ? `"${excludeMatch[1]}" = '${excludeMatch[2]}'`
      : excludeYearMatch
        ? `EXTRACT(YEAR FROM TRY_CAST("CREATED_AT" AS TIMESTAMP)) < ${excludeYearMatch[1]}`
        : null;

    const updates: Record<string, string> = {};
    const setMatch = text.match(
      /set\s+([A-Za-z_][A-Za-z0-9_]*)\s*(?:=|to)\s*'([^']+)'(?:\s+when\s+([A-Za-z_][A-Za-z0-9_]*)\s*(?:=|is)\s*'([^']+)')?/i
    );
    if (setMatch) {
      const tgtCol = setMatch[1];
      const val = `'${setMatch[2]}'`;
      if (setMatch[3] && setMatch[4]) {
        const cond = `"${setMatch[3]}" = '${setMatch[4]}'`;
        updates[tgtCol] = `CASE WHEN COALESCE((${cond}), FALSE) THEN ${val} ELSE "${tgtCol}" END`;
      } else {
        updates[tgtCol] = val;
      }
    }

    if (!excludeSql && Object.keys(updates).length === 0) {
      throw new Error(
        "Unable to parse plain-English rule in offline Sandbox mode. Try: Exclude records where STATUS = 'Archived', and set ISO_Country__c = 'IN' when COUNTRY_RAW = 'Bharat'"
      );
    }

    const digest = Array.from(text).reduce((acc, ch) => (acc * 31 + ch.charCodeAt(0)) >>> 0, 7);
    return {
      rule_id: `rule-${digest.toString(16).slice(0, 8)}`,
      entity,
      rule_text: text,
      exclude_where_sql: excludeSql,
      column_updates: updates,
      rationale: "Deterministic offline compiler (0 runtime LLM tokens)",
      used_fallback: true,
      llm_tokens_at_runtime: 0,
    };
  }

  async compilePreviewRule(input: {
    source_conn_id: string;
    entity: string;
    rule_text: string;
    sample_rows?: Array<Record<string, unknown>>;
    redact_pii?: boolean;
  }): Promise<RuleCompilePreviewResponse> {
    const rule = this.compileRuleDeterministic(input.entity, input.rule_text);
    const baseSamples: Array<Record<string, unknown>> =
      input.sample_rows?.slice(0, 10) ??
      this.uploadedRows[input.source_conn_id]?.[input.entity]?.slice(0, 10) ??
      Array.from({ length: 10 }, (_, idx) => ({
        EMP_PK: `EMP-${100 + idx}`,
        FIRST_NAME: ["Ananya", "Rohan", "Kavya", "Vikram", "Neha", "Arjun", "Meera", "Kabir", "Ishaan", "Diya"][idx],
        STATUS: idx < 2 ? "Archived" : idx === 5 ? null : "Active",
        COUNTRY_RAW: idx % 2 === 0 ? "Bharat" : "US",
        ISO_Country__c: idx % 2 === 0 ? "IN" : "US",
        CREATED_AT: idx === 1 ? "2019-04-12" : "2024-06-15",
        ssn: `123-45-${1001 + idx}`,
      }));

    let rowsExcluded = 0;
    let rowsModified = 0;
    const sampleDiffs: RuleSampleDiff[] = baseSamples.map((raw, idx) => {
      const before = { ...raw };
      if (input.redact_pii !== false && before.ssn) {
        before.ssn = `***${String(before.ssn).slice(-4)}`;
      }
      let excluded = false;
      if (rule.exclude_where_sql) {
        const m = rule.exclude_where_sql.match(/^"([^"]+)"\s*=\s*'([^']+)'$/);
        const y = rule.exclude_where_sql.match(/<\s*(\d{4})$/);
        if (m) {
          excluded = before[m[1]] === m[2];
        } else if (y) {
          const yr = Number(String(before.CREATED_AT ?? "9999").slice(0, 4));
          excluded = yr < Number(y[1]);
        }
      }
      if (excluded) {
        rowsExcluded += 1;
        return { row_index: idx + 1, status: "EXCLUDED", before_row: before, after_row: {} };
      }

      const after = { ...before };
      let modified = false;
      for (const [col, expr] of Object.entries(rule.column_updates)) {
        const cm = expr.match(/^CASE WHEN COALESCE\(\("([^"]+)"\s*=\s*'([^']+)'\), FALSE\) THEN '([^']+)' ELSE /);
        if (cm) {
          if (before[cm[1]] === cm[2] && after[col] !== cm[3]) {
            after[col] = cm[3];
            modified = true;
          }
        } else if (expr.startsWith("'") && expr.endsWith("'")) {
          const val = expr.slice(1, -1);
          if (after[col] !== val) {
            after[col] = val;
            modified = true;
          }
        }
      }
      if (modified) rowsModified += 1;
      return {
        row_index: idx + 1,
        status: modified ? "MODIFIED" : "UNCHANGED",
        before_row: before,
        after_row: after,
      };
    });

    return {
      rule,
      rows_before: baseSamples.length,
      rows_excluded: rowsExcluded,
      rows_modified: rowsModified,
      sample_diffs: sampleDiffs,
      llm_tokens_at_runtime: 0,
    };
  }

  async applyRule(input: ApplyRuleInput): Promise<ApplyRuleResponse> {
    const rule = input.rule ?? this.compileRuleDeterministic(input.entity, input.rule_text);
    const existing = this.activeRulesByRun[input.run_id] ?? [];
    const next = [...existing.filter((r) => r.rule_id !== rule.rule_id), rule];
    this.activeRulesByRun[input.run_id] = next;
    this.gateHashes.hygiene_approval = `${Date.now().toString(16).padStart(16, "0")}b8c9d0e1f2a3b4c5d6e7f8a9b0c1d2e3f4a5b6c7d8e9f0a1`;
    this.approvedGates.delete("hygiene_approval");
    return {
      run_id: input.run_id,
      entity: input.entity,
      rule,
      gate2_artifact_hash: this.gateHashes.hygiene_approval,
      active_rules: next,
    };
  }

  async listRunRules(runId: string): Promise<BusinessRuleSpec[]> {
    return [...(this.activeRulesByRun[runId] ?? [])];
  }

  async removeRule(runId: string, ruleId: string): Promise<RemoveRuleResponse> {
    const next = (this.activeRulesByRun[runId] ?? []).filter((r) => r.rule_id !== ruleId);
    this.activeRulesByRun[runId] = next;
    this.gateHashes.hygiene_approval = `${Date.now().toString(16).padStart(16, "0")}d1e2f3a4b5c6d7e8f9a0b1c2d3e4f5a6b7c8d9e0f1a2b3c4`;
    this.approvedGates.delete("hygiene_approval");
    return {
      run_id: runId,
      removed_rule_id: ruleId,
      gate2_artifact_hash: this.gateHashes.hygiene_approval,
      remaining_rules: next,
    };
  }

  async uploadConnectionFile(input: {
    file: File;
    conn_id: string;
    header_row: number;
    skip_footer_rows: number;
    sync_mode: "full" | "incremental";
    watermark_column?: string;
  }): Promise<ConnectionSummary> {
    const ext = input.file.name.split(".").pop()?.toLowerCase() ?? "csv";
    const entityName = input.file.name.replace(/\.[^.]+$/, "") || "UploadedSheet";
    let headers = ["EMP_CODE", "DEPT_TITLE", "COST_CENTER_BUDGET", "COUNTRY_RAW"];
    const sampleRows: Array<Record<string, unknown>> = [];

    if (ext === "csv" || ext === "tsv") {
      const delim = ext === "tsv" ? "\t" : ",";
      const text =
        typeof input.file.text === "function"
          ? await input.file.text()
          : await new Promise<string>((resolve) => {
              const reader = new FileReader();
              reader.onload = () => resolve(String(reader.result ?? ""));
              reader.readAsText(input.file);
            });
      const lines = text.split(/\r?\n/).filter((l) => l.trim().length > 0);
      const hIdx = Math.max(0, input.header_row - 1);
      if (hIdx < lines.length) {
        headers = lines[hIdx].split(delim).map((h, i) => h.trim() || `column_${i + 1}`);
        const end = input.skip_footer_rows > 0 ? lines.length - input.skip_footer_rows : lines.length;
        for (const rowLine of lines.slice(hIdx + 1, end)) {
          const vals = rowLine.split(delim);
          const obj: Record<string, unknown> = {};
          headers.forEach((h, i) => {
            obj[h] = vals[i]?.trim() ?? null;
          });
          sampleRows.push(obj);
        }
      }
    }

    const schema: EntitySchema = {
      name: entityName,
      primary_key: headers[0] ?? "__row_id",
      natural_keys: [headers[0] ?? "__row_id"],
      fields: headers.map((h, idx) => ({
        name: h,
        field_type: "string",
        nullable: idx !== 0,
        is_primary_key: idx === 0,
        is_natural_key: idx === 0,
        is_auto_number: false,
        read_only: false,
      })),
      foreign_keys: [],
      side_effects: [],
    };
    this.customEntities[input.conn_id] = { [entityName]: schema };
    if (sampleRows.length > 0) {
      this.uploadedRows[input.conn_id] = { [entityName]: sampleRows };
    }
    const summary: ConnectionSummary = {
      conn_id: input.conn_id,
      protocol: "file_upload",
      endpoint_url: `upload://${input.file.name}`,
      allow_private_network: false,
      sync_mode: input.sync_mode,
      watermark_column: input.watermark_column ?? null,
      upload_diagnostics: {
        filename: input.file.name,
        sheets: { [entityName]: { row_count: sampleRows.length || 12, columns: headers } },
      },
    };
    this.connections = [...this.connections.filter((c) => c.conn_id !== input.conn_id), summary];
    return summary;
  }

  async addVirtualEntity(connId: string, input: CreateVirtualEntityInput): Promise<EntitySchema> {
    if (this.customEntities[connId]?.[input.name]) {
      throw new Error(`Entity '${input.name}' already exists on '${connId}'`);
    }
    const ent: EntitySchema = {
      name: input.name,
      primary_key: input.primary_key,
      natural_keys: input.natural_keys ?? [],
      external_id_field: input.external_id_field ?? null,
      fields: input.fields ?? [
        {
          name: input.primary_key,
          field_type: "string",
          nullable: false,
          is_primary_key: true,
          is_natural_key: false,
          is_auto_number: false,
          read_only: false,
        },
      ],
      foreign_keys: [],
      side_effects: [],
    };
    this.customEntities[connId] = { ...(this.customEntities[connId] ?? {}), [input.name]: ent };
    this.gateHashes.schema_approval = `${Date.now().toString(16).padStart(16, "0")}b4f21a90d4e55f71c28e33a09b4e11d722ca8b9910f4c12`;
    return ent;
  }

  async addEntityField(
    connId: string,
    entityName: string,
    input: AddFieldInput
  ): Promise<AddFieldResponse> {
    const existing = await this.getEntityDetail(connId, entityName);
    if (existing.fields.some((f) => f.name === input.name)) {
      throw new Error(`Field '${input.name}' already exists on '${entityName}'`);
    }
    const newField: EntitySchema["fields"][number] = {
      name: input.name,
      field_type: input.field_type,
      nullable: input.nullable ?? true,
      default: input.default_value ?? null,
      is_primary_key: Boolean(input.is_primary_key),
      is_natural_key: false,
      is_external_id: Boolean(input.is_external_id),
      is_auto_number: Boolean(input.is_auto_number),
      read_only: false,
      semantic_hint: input.semantic_hint ?? null,
    };
    const byConn = this.customFields[connId] ?? {};
    this.customFields[connId] = {
      ...byConn,
      [entityName]: [...(byConn[entityName] ?? []), newField],
    };
    const updated = await this.getEntityDetail(connId, entityName);
    const sqlType =
      input.field_type === "float64"
        ? "DOUBLE PRECISION"
        : input.field_type === "int64"
          ? "BIGINT"
          : input.field_type === "boolean"
            ? "BOOLEAN"
            : "VARCHAR(255)";
    const sqlDdl = `ALTER TABLE "${entityName}" ADD COLUMN "${input.name}" ${sqlType}${input.nullable === false ? " NOT NULL" : ""}${input.is_external_id ? " UNIQUE" : ""};`;
    const esc = (s: string) =>
      s.replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;");
    const sfXml = [
      '<?xml version="1.0" encoding="UTF-8"?>',
      '<CustomField xmlns="http://soap.sforce.com/2006/04/metadata">',
      `  <fullName>${esc(input.name)}</fullName>`,
      `  <label>${esc(input.name.replace(/__c$/, "").replace(/_/g, " "))}</label>`,
      `  <type>${input.field_type === "float64" || input.field_type === "int64" ? "Number" : input.field_type === "boolean" ? "Checkbox" : "Text"}</type>`,
      ...(input.is_external_id ? ["  <externalId>true</externalId>", "  <unique>true</unique>"] : []),
      `  <required>${input.nullable === false ? "true" : "false"}</required>`,
      "</CustomField>",
    ].join("\n");
    this.gateHashes.schema_approval = `${Date.now().toString(16).padStart(16, "0")}f9b2c1a90d4e55f71c28e33a09b4e11d722ca8b9910f4c12`;
    return {
      conn_id: connId,
      entity: updated,
      sql_ddl: sqlDdl,
      salesforce_xml: sfXml,
      invalidated_run_ids: ["ADX-2026-089"],
    };
  }

  async updateMapping(
    mappingId: string,
    input: { mapping: CompiledMappingProposal["mapping_spec"]; run_id?: string | null }
  ): Promise<UpdateMappingResponse> {
    this.savedMapping = input.mapping;
    this.gateHashes.schema_approval = `${Date.now().toString(16).padStart(16, "0")}a1c2d3e4f5061728394a5b6c7d8e9f001122334455667788`;
    return {
      mapping_id: mappingId,
      mapping: input.mapping,
      gate1_artifact_hash: this.gateHashes.schema_approval,
    };
  }

  async previewMapping(input: {
    source_conn_id: string;
    target_conn_id: string;
    entity_mapping: CompiledMappingProposal["mapping_spec"]["entities"][number];
    sample_rows?: Array<Record<string, unknown>>;
    redact_pii?: boolean;
  }): Promise<MappingPreviewResponse> {
    const tgtSchema = await this.getEntityDetail(
      input.target_conn_id,
      input.entity_mapping.target_entity
    );
    const defaultSamples: Array<Record<string, unknown>> = Array.from({ length: 10 }, (_, idx) => ({
      DEPT_PK: `000${100 + idx}`,
      DEPT_TITLE: idx === 1 ? null : ["Finance HQ", "", "Risk & Tax", "ERP Cloud", "Treasury", "People Ops", "Legal", "Advisory", "Audit Core", "Digital"][idx],
      COST_CENTER_BUDGET: idx === 2 ? -25000 : 120000 + idx * 15000,
      COUNTRY_RAW: idx % 2 === 0 ? "bharat / in" : "united states",
      FIRST_NAME: ["Ananya", "Rohan", "Kavya", "Vikram", "Neha", "Arjun", "Meera", "Kabir", "Ishaan", "Diya"][idx],
      LAST_NAME: ["Sharma", "Mehta", "Nair", "Iyer", "Kapoor", "Rao", "Verma", "Joshi", "Sen", "Das"][idx],
      MGR_EMP_ID: `EMP-${10 + idx}`,
      ssn: `123-45-${1001 + idx}`,
    }));
    const raw =
      input.sample_rows?.slice(0, 10) ??
      this.uploadedRows[input.source_conn_id]?.[input.entity_mapping.source_entity]?.slice(0, 10) ??
      defaultSamples;

    let warningCount = 0;
    let errorCount = 0;
    const rows: XRayPreviewRow[] = raw.slice(0, 10).map((src, idx) => {
      const targetRow: Record<string, unknown> = {};
      const cellWarnings: Record<string, XRayCellWarning[]> = {};
      const fms: EditableFieldMapping[] = input.entity_mapping.field_mappings;

      for (const fm of fms) {
        const kind = fm.mapping_kind ?? "direct";
        let val: unknown = null;
        if (kind === "constant") {
          val = fm.constant_value ?? null;
        } else if (kind === "merge") {
          const cols = fm.source_fields?.length ? fm.source_fields : [fm.source_field];
          val = cols
            .map((c) => src[c])
            .filter((v) => v !== null && v !== undefined && String(v).trim() !== "")
            .join(" ");
        } else if (kind === "split") {
          const s = src[fm.source_field];
          val = s == null ? null : String(s).trim().split(/\s+/)[0] ?? null;
        } else if (kind === "picklist") {
          const s = src[fm.source_field];
          const key = s == null ? "" : String(s);
          val = fm.picklist_map?.[key] ?? fm.picklist_default ?? (s ?? null);
        } else {
          const rawVal = src[fm.source_field];
          if (fm.transform_sql?.toUpperCase().includes("UPPER")) {
            val = rawVal == null ? null : String(rawVal).trim().toUpperCase();
          } else if (fm.transform_sql?.toUpperCase().includes("ABS") && typeof rawVal === "number") {
            val = Math.abs(rawVal);
          } else {
            val = rawVal ?? null;
          }
        }
        targetRow[fm.target_field] = val;
        const meta = tgtSchema.fields.find((f) => f.name === fm.target_field);
        if (meta && !meta.nullable && (val === null || val === "")) {
          cellWarnings[fm.target_field] = [
            {
              target_field: fm.target_field,
              severity: "error",
              code: "null_into_non_nullable",
              message: `${fm.target_field} is non-nullable on target`,
            },
          ];
          errorCount += 1;
        } else if (typeof val === "number" && val < 0) {
          cellWarnings[fm.target_field] = [
            {
              target_field: fm.target_field,
              severity: "warning",
              code: "negative_numeric",
              message: "Negative currency value flagged by validation preview",
            },
          ];
          warningCount += 1;
        }
      }

      const maskedSrc = { ...src };
      if (input.redact_pii !== false && maskedSrc.ssn) {
        maskedSrc.ssn = `***${String(maskedSrc.ssn).slice(-4)}`;
      }
      return {
        row_index: idx + 1,
        source_row: maskedSrc,
        target_row: targetRow,
        cell_warnings: cellWarnings,
      };
    });

    void this.savedMapping;
    return {
      rows,
      warning_count: warningCount,
      error_count: errorCount,
      llm_tokens_at_runtime: 0,
    };
  }
}
