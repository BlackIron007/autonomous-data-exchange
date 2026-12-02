import {
  AuditCertificatePayload,
  BlastRadiusReport,
  CompiledMappingProposal,
  ConnectionSummary,
  EntityListItem,
  EntitySchema,
  GateArtifactSnapshot,
  GateName,
  MergeProposal,
  MigrationPlan,
  PaginatedEntitiesResponse,
  QuarantineSnapshot,
  RegisterConnectionInput,
  RollbackPreflight,
  RunEvent,
  RunState,
  RunSummary,
  SelfHealPlan,
  StaleArtifactHashError,
  StaticAuthInput,
  StudioTransport,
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

  async checkHealth() {
    return { ok: true, service: "gt-adx-sandbox" };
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
    const base = connId.startsWith("src") ? this.sourceList : this.targetList;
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
    const pool = [...CORE_SOURCE_ENTITIES, ...CORE_TARGET_ENTITIES];
    const found = pool.find((e) => e.name === entityName);
    if (found) {
      return found;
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
      ],
      foreign_keys: [],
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
}
