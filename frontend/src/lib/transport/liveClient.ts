import {
  AddFieldInput,
  AddFieldResponse,
  ApplyRuleInput,
  ApplyRuleResponse,
  AuditCertificatePayload,
  BlastRadiusReport,
  BusinessRuleSpec,
  CompileBatchRequest,
  CompileBatchResponse,
  CompiledMappingProposal,
  ConnectionSummary,
  CreateRunInput,
  CreateVirtualEntityInput,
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
  ProbeErrorDetail,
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

function resolveOrCreateSessionId(): string {
  if (typeof window === "undefined") {
    return "sess_ssr";
  }
  try {
    const existing = window.sessionStorage.getItem("gtadx_session_id");
    if (existing && existing.trim()) {
      return existing.trim();
    }
    const generated =
      typeof crypto !== "undefined" && typeof crypto.randomUUID === "function"
        ? `sess_${crypto.randomUUID().replace(/-/g, "").slice(0, 16)}`
        : `sess_${Date.now().toString(36)}_${Math.random().toString(36).slice(2, 10)}`;
    window.sessionStorage.setItem("gtadx_session_id", generated);
    return generated;
  } catch {
    return `sess_${Math.random().toString(36).slice(2, 12)}`;
  }
}

export class ApiHttpError extends Error {
  readonly status: number;
  readonly code?: string;

  constructor(message: string, status: number, code?: string) {
    super(message);
    this.name = "ApiHttpError";
    this.status = status;
    this.code = code;
  }
}

export function getErrorStatus(err: unknown): number | undefined {
  if (err instanceof ProbeError) return err.status;
  if (err instanceof ApiHttpError) return err.status;
  if (typeof err === "object" && err !== null && "status" in err) {
    const raw = (err as { status?: unknown }).status;
    if (typeof raw === "number") return raw;
  }
  return undefined;
}

export class LiveEngineTransport implements StudioTransport {
  private readonly baseUrl: string;
  private readonly apiToken: string;
  private readonly _sessionId: string;
  private passcodeValue: string;

  constructor(baseUrl?: string, apiToken = "") {
    this.baseUrl = (
      baseUrl ??
      process.env.NEXT_PUBLIC_API_BASE_URL ??
      process.env.NEXT_PUBLIC_GTADX_API_URL ??
      "http://localhost:8000"
    ).replace(/\/+$/, "");
    this.apiToken = apiToken;
    this._sessionId = resolveOrCreateSessionId();
    try {
      this.passcodeValue =
        typeof window !== "undefined"
          ? (window.sessionStorage.getItem("gtadx_passcode") ?? "")
          : "";
    } catch {
      this.passcodeValue = "";
    }
  }

  get wsBaseUrl(): string {
    return this.baseUrl.replace(/^http(s?):\/\//i, (_, s) => (s ? "wss://" : "ws://"));
  }

  get token(): string {
    return this.apiToken;
  }

  get sessionId(): string {
    return this._sessionId;
  }

  setPasscode(code: string): void {
    this.passcodeValue = code;
    if (typeof window !== "undefined") {
      try {
        if (code) {
          window.sessionStorage.setItem("gtadx_passcode", code);
        } else {
          window.sessionStorage.removeItem("gtadx_passcode");
        }
      } catch {
        // ignore storage failures
      }
    }
  }

  private authHeaders(extra?: Record<string, string>): Record<string, string> {
    const headers: Record<string, string> = {
      "X-GTADX-Session": this._sessionId,
      ...extra,
    };
    if (this.passcodeValue) {
      headers["X-GTADX-Passcode"] = this.passcodeValue;
    }
    if (this.apiToken) {
      headers.Authorization = `Bearer ${this.apiToken}`;
    }
    return headers;
  }

  private async request<T>(path: string, init?: RequestInit): Promise<T> {
    const headers = this.authHeaders({
      "Content-Type": "application/json",
      ...(init?.headers as Record<string, string> | undefined),
    });
    const resp = await fetch(`${this.baseUrl}${path}`, { ...init, headers });
    if (!resp.ok) {
      let parsed: Record<string, unknown> | null = null;
      let detail: unknown = resp.statusText;
      try {
        parsed = (await resp.json()) as Record<string, unknown>;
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
          d.message ?? "Approval snapshot changed before confirmation",
          d.expected_artifact_hash ?? "",
          d.latest_artifact_hash
        );
      }
      if (parsed && ("error_title" in parsed || "plain_english_reason" in parsed)) {
        const errDetail = parsed as unknown as ProbeErrorDetail;
        throw new ProbeError(resp.status, {
          error_title: errDetail.error_title ?? "Connection failed",
          plain_english_reason:
            errDetail.plain_english_reason ??
            (typeof detail === "string" ? detail : "Unable to complete request."),
          suggested_fix:
            errDetail.suggested_fix ?? "Check your address and credentials, then try again.",
          technical_detail:
            errDetail.technical_detail ?? (typeof detail === "string" ? detail : resp.statusText),
          code: errDetail.code ?? "CONNECTION_FAILED",
          steps: Array.isArray(errDetail.steps) ? errDetail.steps : [],
        });
      }
      const msg = typeof detail === "string" ? detail : JSON.stringify(detail);
      const code =
        parsed && typeof parsed.code === "string" ? parsed.code : undefined;
      throw new ApiHttpError(msg, resp.status, code);
    }
    return (await resp.json()) as T;
  }

  async checkHealth(): Promise<StudioHealthStatus> {
    const controller = typeof AbortController !== "undefined" ? new AbortController() : null;
    const timer = controller ? setTimeout(() => controller.abort(), 8000) : null;
    try {
      const data = await this.request<{
        ok?: boolean;
        status?: string;
        service: string;
        env?: string;
        passcode_required?: boolean;
        private_network_allowed?: boolean;
        max_upload_mb?: number;
        ai_enabled?: boolean;
        ai_mode?: "metadata_ai" | "deterministic";
        ai_status_label?: string;
      }>("/health", controller ? { signal: controller.signal } : undefined);
      return {
        ok: Boolean(data.ok ?? data.status === "ok"),
        service: data.service,
        env: data.env,
        passcode_required: Boolean(data.passcode_required),
        private_network_allowed: data.private_network_allowed ?? true,
        max_upload_mb: data.max_upload_mb ?? 50,
        ai_enabled: data.ai_enabled ?? data.ai_mode === "metadata_ai",
        ai_mode: data.ai_mode ?? "deterministic",
        ai_status_label: data.ai_status_label ?? "Standard Mode",
      };
    } catch {
      return {
        ok: false,
        service: "unreachable",
        ai_enabled: false,
        ai_mode: "deterministic",
        ai_status_label: "Offline",
      };
    } finally {
      if (timer) clearTimeout(timer);
    }
  }

  async verifyPasscode(
    passcode: string
  ): Promise<{ ok: boolean; passcode_required: boolean }> {
    const res = await this.request<{ ok: boolean; passcode_required: boolean }>(
      "/auth/passcode",
      {
        method: "POST",
        body: JSON.stringify({ passcode }),
      }
    );
    if (res.ok) {
      this.setPasscode(passcode);
    }
    return res;
  }

  async issueWsTicket(runId: string): Promise<string> {
    const res = await this.request<{ ticket: string; expires_in_seconds: number }>(
      "/auth/ws-ticket",
      {
        method: "POST",
        body: JSON.stringify({ run_id: runId }),
      }
    );
    return res.ticket;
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

  getApiOrigin(): string {
    try {
      return new URL(this.baseUrl).origin;
    } catch {
      return typeof window !== "undefined" ? window.location.origin : this.baseUrl;
    }
  }

  listOAuthProviders() {
    return this.request<{ providers: OAuthProviderInfo[]; byoa_enabled: boolean }>(
      "/auth/oauth/providers"
    );
  }

  discoverOAuth(issuerUrl: string, allowPrivateNetwork = false) {
    return this.request<OAuthDiscoveryResult>("/auth/oauth/discover", {
      method: "POST",
      body: JSON.stringify({
        issuer_url: issuerUrl,
        allow_private_network: allowPrivateNetwork,
      }),
    });
  }

  startOAuth(input: OAuthStartInput) {
    return this.request<OAuthStartResult>("/auth/oauth/start", {
      method: "POST",
      body: JSON.stringify(input),
    });
  }

  getOAuthStatus(state: string) {
    return this.request<OAuthStatusResult>(
      `/auth/oauth/status/${encodeURIComponent(state)}`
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

  async probeConnection(input: ProbeConnectionRequest): Promise<ProbeConnectionResponse> {
    try {
      return await this.request<ProbeConnectionResponse>("/connections/probe", {
        method: "POST",
        body: JSON.stringify(input),
      });
    } catch (err) {
      if (err instanceof ProbeError) {
        throw err;
      }
      if (err instanceof ApiHttpError) {
        const isQuota = err.status === 429;
        throw new ProbeError(err.status, {
          error_title: isQuota ? "Too many active connections" : "Connection check failed",
          plain_english_reason:
            err.message ||
            (isQuota
              ? "Maximum active connections for this session reached."
              : "Could not complete connection check."),
          suggested_fix: isQuota
            ? "Refresh or close unused connections and try again."
            : "Verify the web address or database path and try again.",
          technical_detail: err.message,
          code: err.code ?? (isQuota ? "QUOTA_EXCEEDED" : "CONNECTION_FAILED"),
          steps: [],
        });
      }
      const message = err instanceof Error ? err.message : String(err);
      throw new ProbeError(502, {
        error_title: "Could not reach the server",
        plain_english_reason:
          "We could not complete the connection check to this system or the local transfer service.",
        suggested_fix:
          "Verify the web address or database path is correct and that the service is running, then try again.",
        technical_detail: message,
        code: "CONNECTION_FAILED",
        steps: [
          {
            step: 1,
            name: "Network Reachability",
            status: "failed",
            detail: message,
          },
          {
            step: 2,
            name: "Protocol Detection",
            status: "skipped",
            detail: "Skipped after reachability check failed.",
          },
          {
            step: 3,
            name: "Auth & Discovery",
            status: "skipped",
            detail: "Skipped after reachability check failed.",
          },
        ],
      });
    }
  }

  listEntities(
    connId: string,
    params: { search?: string; limit?: number; offset?: number; writableOnly?: boolean }
  ): Promise<PaginatedEntitiesResponse> {
    const clampedLimit = Math.min(500, Math.max(1, params.limit ?? 50));
    const qs = new URLSearchParams({
      search: params.search ?? "",
      limit: String(clampedLimit),
      offset: String(params.offset ?? 0),
    });
    if (params.writableOnly) {
      qs.set("writable_only", "true");
    }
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

  compileMapping(input: Parameters<StudioTransport["compileMapping"]>[0]) {
    return this.request<CompiledMappingProposal>("/mappings/compile", {
      method: "POST",
      body: JSON.stringify(input),
    });
  }

  compileBatch(input: CompileBatchRequest): Promise<CompileBatchResponse> {
    return this.request<CompileBatchResponse>("/mappings/compile-batch", {
      method: "POST",
      body: JSON.stringify(input),
    });
  }

  createRun(input: CreateRunInput) {
    return this.request<MigrationResult>("/runs", {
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

  getSafetyPreview(runId: string) {
    return this.request<BlastRadiusReport>(
      `/runs/${encodeURIComponent(runId)}/safety-preview`
    );
  }

  quickFixReadiness(runId: string, fixes: import("@/types/studio").ReadinessFixItem[]) {
    return this.request<BlastRadiusReport>(
      `/runs/${encodeURIComponent(runId)}/readiness/quick-fix`,
      {
        method: "POST",
        body: JSON.stringify({ fixes }),
      }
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

  async resumeRun(runId: string, options?: { background?: boolean }): Promise<RunSummary> {
    const res = await this.request<{ state?: string; status?: string }>(
      `/runs/${encodeURIComponent(runId)}/resume`,
      {
        method: "POST",
        body: JSON.stringify({
          auto_approve: false,
          background: Boolean(options?.background),
        }),
      }
    );
    const summary = await this.getRunSummary(runId);
    if (options?.background && res?.status === "RUNNING" && summary.state.startsWith("AWAITING_")) {
      return { ...summary, state: "RUNNING" };
    }
    return summary;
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
    return this.request<{
      repaired_succeeded: number;
      still_quarantined: number;
      unblocked_succeeded?: number;
    }>(`/runs/${encodeURIComponent(runId)}/self-heal/apply`, {
      method: "POST",
      body: JSON.stringify({ auto_approve: false }),
    });
  }

  getRollbackPreflight(runId: string) {
    return this.request<RollbackPreflight>(
      `/runs/${encodeURIComponent(runId)}/rollback/preflight`
    );
  }

  rollbackRun(
    runId: string,
    confirmSequenceGaps: boolean,
    options?: { background?: boolean }
  ) {
    return this.request<{
      state: RunState;
      compensated_count?: number;
      total_wal_count?: number;
      failed_count?: number;
      error_message?: string | null;
      status?: string;
      sequence_gap_warnings?: string[];
    }>(
      `/runs/${encodeURIComponent(runId)}/rollback`,
      {
        method: "POST",
        body: JSON.stringify({
          confirm_sequence_gaps: confirmSequenceGaps,
          background: Boolean(options?.background),
        }),
      }
    );
  }

  getRunEvents(runId: string, sinceSeq = 0) {
    return this.request<RunEvent[]>(
      `/runs/${encodeURIComponent(runId)}/events?since_seq=${sinceSeq}`
    );
  }

  getRunRecords(
    runId: string,
    params?: { entity?: string; status?: string; limit?: number; offset?: number }
  ) {
    const qs = new URLSearchParams({ format: "json" });
    if (params?.entity) qs.set("entity", params.entity);
    if (params?.status) qs.set("status", params.status);
    if (params?.limit != null) qs.set("limit", String(params.limit));
    if (params?.offset != null) qs.set("offset", String(params.offset));
    return this.request<RunRecordsResponse>(
      `/runs/${encodeURIComponent(runId)}/records?${qs.toString()}`
    );
  }

  async downloadRunRecordsCsv(
    runId: string,
    params?: { entity?: string; status?: string }
  ): Promise<{ blob: Blob; filename: string }> {
    const qs = new URLSearchParams({ format: "csv" });
    if (params?.entity) qs.set("entity", params.entity);
    if (params?.status) qs.set("status", params.status);
    const headers = this.authHeaders();
    const resp = await fetch(
      `${this.baseUrl}/runs/${encodeURIComponent(runId)}/records?${qs.toString()}`,
      { headers }
    );
    if (!resp.ok) {
      throw new ApiHttpError(
        `Could not download record mapping CSV (${resp.statusText}).`,
        resp.status
      );
    }
    const disp = resp.headers.get("Content-Disposition") ?? "";
    const match = /filename="?([^";]+)"?/i.exec(disp);
    const filename = match?.[1] ?? `GT-ADX-Crosswalk-${runId}.csv`;
    const blob = await resp.blob();
    return { blob, filename };
  }

  async getCertificate(
    runId: string
  ): Promise<{ json: AuditCertificatePayload; html: string }> {
    const json = await this.request<AuditCertificatePayload>(
      `/runs/${encodeURIComponent(runId)}/certificate?format=json`
    );
    const headers = this.authHeaders();
    const htmlResp = await fetch(
      `${this.baseUrl}/runs/${encodeURIComponent(runId)}/certificate?format=html`,
      { headers }
    );
    const html = htmlResp.ok ? await htmlResp.text() : "<p>Final report unavailable</p>";
    if (htmlResp.ok && json.certificate_sha256 && !html.includes(json.certificate_sha256)) {
      throw new Error("The report changed during download. Refresh to load its latest version.");
    }
    return { json, html };
  }

  analyzeForensics(connId: string, entityNames?: string[]) {
    return this.request<ForensicsResponse>(`/connections/${encodeURIComponent(connId)}/forensics`, {
      method: "POST",
      ...(entityNames && entityNames.length > 0
        ? { body: JSON.stringify({ entity_names: entityNames }) }
        : {}),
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
    role?: "source" | "target";
    header_row: number;
    auto_detect_header?: boolean;
    skip_footer_rows: number;
    sync_mode: "full" | "incremental";
    watermark_column?: string;
  }): Promise<ConnectionSummary> {
    const form = new FormData();
    form.append("file", input.file);
    form.append("conn_id", input.conn_id);
    if (input.role) {
      form.append("role", input.role);
    }
    form.append("header_row", String(input.header_row));
    form.append(
      "auto_detect_header",
      String(input.auto_detect_header ?? true)
    );
    form.append("skip_footer_rows", String(input.skip_footer_rows));
    form.append("sync_mode", input.sync_mode);
    if (input.watermark_column) {
      form.append("watermark_column", input.watermark_column);
    }
    const headers = this.authHeaders();
    const resp = await fetch(`${this.baseUrl}/connections/upload`, {
      method: "POST",
      headers,
      body: form,
    });
    if (!resp.ok) {
      let msg = resp.statusText;
      try {
        const parsed = (await resp.json()) as { detail?: string; plain_english_reason?: string };
        msg = parsed.plain_english_reason ?? parsed.detail ?? msg;
      } catch {
        const text = await resp.text().catch(() => "");
        if (text) msg = text;
      }
      throw new ApiHttpError(msg, resp.status);
    }
    return (await resp.json()) as ConnectionSummary;
  }

  async uploadSqliteFile(input: {
    file: File;
    conn_id: string;
    role?: "source" | "target";
  }): Promise<ConnectionSummary> {
    const form = new FormData();
    form.append("file", input.file);
    form.append("conn_id", input.conn_id);
    form.append("role", input.role ?? "source");
    const headers = this.authHeaders();
    const resp = await fetch(`${this.baseUrl}/connections/upload-sqlite`, {
      method: "POST",
      headers,
      body: form,
    });
    if (!resp.ok) {
      let msg = resp.statusText;
      try {
        const parsed = (await resp.json()) as { detail?: string; plain_english_reason?: string };
        msg = parsed.plain_english_reason ?? parsed.detail ?? msg;
      } catch {
        const text = await resp.text().catch(() => "");
        if (text) msg = text;
      }
      throw new ApiHttpError(msg, resp.status);
    }
    return (await resp.json()) as ConnectionSummary;
  }

  updateMergeVetoes(runId: string, excludedClusterIds: string[]) {
    return this.request<MergeVetoResponse>(
      `/runs/${encodeURIComponent(runId)}/merge-vetoes`,
      {
        method: "PUT",
        body: JSON.stringify({ excluded_cluster_ids: excludedClusterIds }),
      }
    );
  }

  async downloadExportFile(
    connId: string,
    format: "xlsx" | "csv"
  ): Promise<{ blob: Blob; filename: string }> {
    const headers = this.authHeaders();
    const resp = await fetch(
      `${this.baseUrl}/connections/${encodeURIComponent(connId)}/export?format=${encodeURIComponent(format)}`,
      { headers }
    );
    if (!resp.ok) {
      throw new ApiHttpError(`Could not download exported file (${resp.statusText}).`, resp.status);
    }
    const disp = resp.headers.get("Content-Disposition") ?? "";
    const match = /filename="?([^";]+)"?/i.exec(disp);
    const filename = match?.[1] ?? `cleaned-export.${format}`;
    const blob = await resp.blob();
    return { blob, filename };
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

  async downloadCertificatePdf(
    runId: string
  ): Promise<{ blob: Blob; filename: string }> {
    const headers = this.authHeaders();
    const resp = await fetch(
      `${this.baseUrl}/runs/${encodeURIComponent(runId)}/certificate?format=pdf`,
      { headers }
    );
    if (!resp.ok) {
      throw new ApiHttpError(
        `Could not download assurance report PDF (${resp.statusText}).`,
        resp.status
      );
    }
    const disp = resp.headers.get("Content-Disposition") ?? "";
    const match = /filename="?([^";]+)"?/i.exec(disp);
    const filename = match?.[1] ?? `GT-ADX-Transfer-Report-${runId}.pdf`;
    const blob = await resp.blob();
    return { blob, filename };
  }

  previewMapping(input: {
    source_conn_id: string;
    target_conn_id: string;
    entity_mapping: CompiledMappingProposal["mapping_spec"]["entities"][number];
    sample_rows?: Array<Record<string, unknown>>;
    redact_pii?: boolean;
    sample_size?: number;
    refresh?: boolean;
  }) {
    return this.request<MappingPreviewResponse>("/mappings/preview", {
      method: "POST",
      body: JSON.stringify(input),
    });
  }
}
