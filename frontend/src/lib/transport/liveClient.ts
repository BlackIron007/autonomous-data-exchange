import {
  AddFieldInput,
  AddFieldResponse,
  ApplyRuleInput,
  ApplyRuleResponse,
  AuditCertificatePayload,
  BusinessRuleSpec,
  CompiledMappingProposal,
  ConnectionSummary,
  CreateVirtualEntityInput,
  EntitySchema,
  ForensicsResponse,
  GateArtifactSnapshot,
  GateName,
  MappingPreviewResponse,
  PaginatedEntitiesResponse,
  PromoteFKInput,
  PromoteFKResponse,
  QuarantineSnapshot,
  RegisterConnectionInput,
  RemoveRuleResponse,
  RollbackPreflight,
  RuleCompilePreviewResponse,
  RunEvent,
  RunState,
  RunSummary,
  SelfHealPlan,
  StaleArtifactHashError,
  StaticAuthInput,
  StudioHealthStatus,
  StudioTransport,
  UpdateMappingResponse,
} from "@/types/studio";

export class LiveEngineTransport implements StudioTransport {
  readonly mode = "live" as const;
  private readonly baseUrl: string;
  private readonly apiToken: string;

  constructor(baseUrl?: string, apiToken = "") {
    this.baseUrl = (
      baseUrl ??
      process.env.NEXT_PUBLIC_GTADX_API_URL ??
      "http://localhost:8000"
    ).replace(/\/+$/, "");
    this.apiToken = apiToken;
  }

  get wsBaseUrl(): string {
    return this.baseUrl.replace(/^http/, "ws");
  }

  get token(): string {
    return this.apiToken;
  }

  private async request<T>(path: string, init?: RequestInit): Promise<T> {
    const headers: Record<string, string> = {
      "Content-Type": "application/json",
      ...(init?.headers as Record<string, string> | undefined),
    };
    if (this.apiToken) {
      headers.Authorization = `Bearer ${this.apiToken}`;
    }
    const resp = await fetch(`${this.baseUrl}${path}`, { ...init, headers });
    if (!resp.ok) {
      let detail: unknown = resp.statusText;
      try {
        const parsed = await resp.json();
        detail = parsed?.detail ?? detail;
      } catch {
        // ignore non-json error bodies
      }
      if (
        resp.status === 409 &&
        typeof detail === "object" &&
        detail !== null &&
        "latest_artifact_hash" in detail
      ) {
        const d = detail as {
          message?: string;
          expected_artifact_hash?: string;
          latest_artifact_hash: string;
        };
        throw new StaleArtifactHashError(
          d.message ?? "Stale HITL artifact hash",
          d.expected_artifact_hash ?? "",
          d.latest_artifact_hash
        );
      }
      throw new Error(typeof detail === "string" ? detail : JSON.stringify(detail));
    }
    return (await resp.json()) as T;
  }

  async checkHealth(): Promise<StudioHealthStatus> {
    try {
      const data = await this.request<{
        status: string;
        service: string;
        ai_mode?: "metadata_ai" | "deterministic";
        ai_status_label?: string;
      }>("/health");
      return {
        ok: data.status === "ok",
        service: data.service,
        ai_mode: data.ai_mode ?? "deterministic",
        ai_status_label: data.ai_status_label ?? "0 GPU \u00b7 Deterministic Mode",
      };
    } catch {
      return {
        ok: false,
        service: "unreachable",
        ai_mode: "deterministic",
        ai_status_label: "0 GPU \u00b7 Deterministic Mode",
      };
    }
  }

  listProfiles() {
    return this.request<Array<{ name: string; protocol: string; description: string }>>(
      "/profiles"
    );
  }

  registerStaticAuth(input: StaticAuthInput) {
    return this.request<{ profile_name: string }>("/auth/static", {
      method: "POST",
      body: JSON.stringify(input),
    });
  }

  startPkce(input: {
    profile_name: string;
    auth_url: string;
    token_url: string;
    client_id: string;
    redirect_uri: string;
    scopes: string[];
  }) {
    return this.request<{ session_id: string; authorization_url: string; state: string }>(
      "/auth/pkce/start",
      {
        method: "POST",
        body: JSON.stringify(input),
      }
    );
  }

  listConnections() {
    return this.request<ConnectionSummary[]>("/connections");
  }

  async listRuns(): Promise<RunSummary[]> {
    const res = await this.request<
      Array<{ run_id: string; state: RunState }> | { runs: Array<{ run_id: string; state: RunState }> }
    >("/runs");
    const runList = Array.isArray(res) ? res : res.runs ?? [];
    if (runList.length === 0) return [];
    const summaries = await Promise.all(runList.map((r) => this.getRunSummary(r.run_id)));
    return summaries;
  }

  registerConnection(input: RegisterConnectionInput) {
    return this.request<ConnectionSummary>("/connections", {
      method: "POST",
      body: JSON.stringify(input),
    });
  }

  listEntities(
    connId: string,
    params: { search?: string; limit?: number; offset?: number }
  ): Promise<PaginatedEntitiesResponse> {
    const qs = new URLSearchParams({
      search: params.search ?? "",
      limit: String(params.limit ?? 50),
      offset: String(params.offset ?? 0),
    });
    return this.request<PaginatedEntitiesResponse>(
      `/connections/${encodeURIComponent(connId)}/entities?${qs.toString()}`
    );
  }

  async getEntityDetail(connId: string, entityName: string): Promise<EntitySchema> {
    const res = await this.request<{ conn_id: string; entity: EntitySchema }>(
      `/connections/${encodeURIComponent(connId)}/entities/${encodeURIComponent(entityName)}`
    );
    return res.entity;
  }

  compileMapping(input: {
    source_conn_id: string;
    source_entity: string;
    target_conn_id: string;
    target_entity: string;
  }) {
    return this.request<CompiledMappingProposal>("/mappings/compile", {
      method: "POST",
      body: JSON.stringify(input),
    });
  }

  getRunSummary(runId: string) {
    return this.request<RunSummary>(`/runs/${encodeURIComponent(runId)}`);
  }

  getGateArtifact(runId: string, gate: GateName) {
    return this.request<GateArtifactSnapshot>(
      `/runs/${encodeURIComponent(runId)}/gates/${encodeURIComponent(gate)}`
    );
  }

  async approveGate(
    runId: string,
    input: { gate: GateName; approver: string; expected_artifact_hash?: string; notes?: string }
  ): Promise<void> {
    await this.request(`/runs/${encodeURIComponent(runId)}/approve`, {
      method: "POST",
      body: JSON.stringify(input),
    });
  }

  async resumeRun(runId: string): Promise<RunSummary> {
    await this.request(`/runs/${encodeURIComponent(runId)}/resume`, {
      method: "POST",
      body: JSON.stringify({ auto_approve: false }),
    });
    return this.getRunSummary(runId);
  }

  getQuarantine(runId: string) {
    return this.request<QuarantineSnapshot>(`/runs/${encodeURIComponent(runId)}/quarantine`);
  }

  proposeSelfHeal(runId: string) {
    return this.request<SelfHealPlan>(`/runs/${encodeURIComponent(runId)}/self-heal/propose`, {
      method: "POST",
    });
  }

  applySelfHeal(runId: string) {
    return this.request<{ repaired_succeeded: number; still_quarantined: number }>(
      `/runs/${encodeURIComponent(runId)}/self-heal/apply`,
      {
        method: "POST",
        body: JSON.stringify({ auto_approve: false }),
      }
    );
  }

  getRollbackPreflight(runId: string) {
    return this.request<RollbackPreflight>(
      `/runs/${encodeURIComponent(runId)}/rollback/preflight`
    );
  }

  rollbackRun(runId: string, confirmSequenceGaps: boolean) {
    return this.request<{ state: RunState; compensated_count: number }>(
      `/runs/${encodeURIComponent(runId)}/rollback`,
      {
        method: "POST",
        body: JSON.stringify({ confirm_sequence_gaps: confirmSequenceGaps }),
      }
    );
  }

  getRunEvents(runId: string, sinceSeq = 0) {
    return this.request<RunEvent[]>(
      `/runs/${encodeURIComponent(runId)}/events?since_seq=${sinceSeq}`
    );
  }

  async getCertificate(
    runId: string
  ): Promise<{ json: AuditCertificatePayload; html: string }> {
    const json = await this.request<AuditCertificatePayload>(
      `/runs/${encodeURIComponent(runId)}/certificate?format=json`
    );
    const headers: Record<string, string> = {};
    if (this.apiToken) {
      headers.Authorization = `Bearer ${this.apiToken}`;
    }
    const htmlResp = await fetch(
      `${this.baseUrl}/runs/${encodeURIComponent(runId)}/certificate?format=html`,
      { headers }
    );
    const html = htmlResp.ok ? await htmlResp.text() : "<p>Certificate unavailable</p>";
    return { json, html };
  }

  analyzeForensics(connId: string) {
    return this.request<ForensicsResponse>(`/connections/${encodeURIComponent(connId)}/forensics`, {
      method: "POST",
    });
  }

  promoteForeignKey(connId: string, input: PromoteFKInput) {
    return this.request<PromoteFKResponse>(
      `/connections/${encodeURIComponent(connId)}/forensics/promote`,
      {
        method: "POST",
        body: JSON.stringify(input),
      }
    );
  }

  compilePreviewRule(input: {
    source_conn_id: string;
    entity: string;
    rule_text: string;
    sample_rows?: Array<Record<string, unknown>>;
    redact_pii?: boolean;
  }) {
    return this.request<RuleCompilePreviewResponse>("/rules/compile-preview", {
      method: "POST",
      body: JSON.stringify(input),
    });
  }

  applyRule(input: ApplyRuleInput) {
    return this.request<ApplyRuleResponse>("/rules/apply", {
      method: "POST",
      body: JSON.stringify(input),
    });
  }

  listRunRules(runId: string) {
    return this.request<BusinessRuleSpec[]>(`/runs/${encodeURIComponent(runId)}/rules`);
  }

  removeRule(runId: string, ruleId: string) {
    return this.request<RemoveRuleResponse>(
      `/runs/${encodeURIComponent(runId)}/rules/${encodeURIComponent(ruleId)}`,
      { method: "DELETE" }
    );
  }

  async uploadConnectionFile(input: {
    file: File;
    conn_id: string;
    header_row: number;
    skip_footer_rows: number;
    sync_mode: "full" | "incremental";
    watermark_column?: string;
  }): Promise<ConnectionSummary> {
    const form = new FormData();
    form.append("file", input.file);
    form.append("conn_id", input.conn_id);
    form.append("header_row", String(input.header_row));
    form.append("skip_footer_rows", String(input.skip_footer_rows));
    form.append("sync_mode", input.sync_mode);
    if (input.watermark_column) {
      form.append("watermark_column", input.watermark_column);
    }
    const headers: Record<string, string> = {};
    if (this.apiToken) {
      headers.Authorization = `Bearer ${this.apiToken}`;
    }
    const resp = await fetch(`${this.baseUrl}/connections/upload`, {
      method: "POST",
      headers,
      body: form,
    });
    if (!resp.ok) {
      const text = await resp.text();
      throw new Error(text || resp.statusText);
    }
    return (await resp.json()) as ConnectionSummary;
  }

  addVirtualEntity(connId: string, input: CreateVirtualEntityInput) {
    return this.request<EntitySchema>(`/connections/${encodeURIComponent(connId)}/entities`, {
      method: "POST",
      body: JSON.stringify(input),
    });
  }

  addEntityField(connId: string, entityName: string, input: AddFieldInput) {
    return this.request<AddFieldResponse>(
      `/connections/${encodeURIComponent(connId)}/entities/${encodeURIComponent(entityName)}/fields`,
      {
        method: "POST",
        body: JSON.stringify(input),
      }
    );
  }

  updateMapping(
    mappingId: string,
    input: { mapping: CompiledMappingProposal["mapping_spec"]; run_id?: string | null }
  ) {
    return this.request<UpdateMappingResponse>(`/mappings/${encodeURIComponent(mappingId)}`, {
      method: "PUT",
      body: JSON.stringify(input),
    });
  }

  previewMapping(input: {
    source_conn_id: string;
    target_conn_id: string;
    entity_mapping: CompiledMappingProposal["mapping_spec"]["entities"][number];
    sample_rows?: Array<Record<string, unknown>>;
    redact_pii?: boolean;
  }) {
    return this.request<MappingPreviewResponse>("/mappings/preview", {
      method: "POST",
      body: JSON.stringify(input),
    });
  }
}
