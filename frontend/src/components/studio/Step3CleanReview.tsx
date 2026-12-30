"use client";

import { useCallback, useEffect, useRef, useState } from "react";
import {
  AlertCircle,
  AlertTriangle,
  ArrowLeft,
  Check,
  CheckCircle2,
  ChevronDown,
  ChevronRight,
  Eye,
  Loader2,
  ShieldCheck,
  Trash2,
} from "lucide-react";
import {
  BlastRadiusReport,
  BusinessRuleSpec,
  DataReadinessIssue,
  MergeProposal,
  ReadinessFixItem,
  RuleCompilePreviewResponse,
  RunSummary,
  StaleArtifactHashError,
  StudioTransport,
} from "@/types/studio";
import { getErrorStatus } from "@/lib/transport/liveClient";
import { FooterErrorBanner, splitErrorMessage } from "./FooterErrorBanner";

const DUP_PAGE_SIZE = 5;
const IDENTITY_FIELD_HINT_RE =
  /(?:name|email|phone|mobile|code|title|company|account|country|city|number|external)/i;

function pickDuplicateDisplayKeys(
  beforeRecords: Array<Record<string, unknown>> | undefined,
  goldenRecord: Record<string, unknown> | undefined,
  showAll: boolean
): { keys: string[]; totalKeys: number; hiddenCount: number } {
  const allKeys = Array.from(
    new Set([
      ...Object.keys(goldenRecord ?? {}),
      ...(beforeRecords ?? []).flatMap((r) => Object.keys(r)),
    ])
  );
  if (showAll || allKeys.length <= 6) {
    return { keys: allKeys, totalKeys: allKeys.length, hiddenCount: 0 };
  }
  const kept = allKeys.filter((k) => {
    const vals = (beforeRecords ?? []).map((r) => (r[k] == null ? "" : String(r[k])));
    const distinct = new Set(vals);
    if (distinct.size > 1) return true;
    const gv = goldenRecord && goldenRecord[k] != null ? String(goldenRecord[k]) : "";
    if (gv && vals.some((v) => v !== gv)) return true;
    return IDENTITY_FIELD_HINT_RE.test(k);
  });
  const finalKeys = kept.length > 0 ? kept.slice(0, 8) : allKeys.slice(0, 6);
  return {
    keys: finalKeys,
    totalKeys: allKeys.length,
    hiddenCount: Math.max(0, allKeys.length - finalKeys.length),
  };
}

function projectRecordKeys(
  rec: Record<string, unknown>,
  keys: string[]
): Record<string, unknown> {
  const out: Record<string, unknown> = {};
  for (const k of keys) {
    if (k in rec) out[k] = rec[k];
  }
  return out;
}

interface Step3CleanReviewProps {
  transport: StudioTransport;
  runId: string;
  sourceConnId: string;
  entityNames: string[];
  aiEnabled?: boolean;
  onBack: () => void;
  onFixInStep2?: () => void;
  onToast?: (message: string, tone?: "success" | "info" | "error") => void;
  onCompleteStep3: (runSummary: RunSummary) => void;
}

function renderDiffPills(
  row: Record<string, unknown>,
  compareWith?: Record<string, unknown>
) {
  const entries = Object.entries(row);
  if (entries.length === 0) {
    return <span className="text-gt-slate italic">None</span>;
  }
  return (
    <div className="flex flex-wrap gap-1.5">
      {entries.map(([k, v]) => {
        const valText = v == null ? "Empty" : String(v);
        const changed =
          compareWith != null &&
          String(compareWith[k] ?? "") !== String(v ?? "");
        return (
          <span
            key={k}
            className={`inline-flex items-center gap-1 px-2 py-0.5 rounded border text-[11px] ${
              changed
                ? "border-gt-teal/60 bg-teal-50/70 text-gt-ink font-semibold"
                : "border-gt-border bg-gt-canvas/50 text-gt-slate"
            }`}
          >
            <span className="opacity-80">{k}:</span>
            <span className="text-gt-ink">{valText}</span>
          </span>
        );
      })}
    </div>
  );
}

function sanitizeRuleError(
  err: unknown,
  fallback: string
): { summary: string; technical: string | null } {
  const raw = err instanceof Error ? err.message.trim() : "";
  if (!raw) return { summary: fallback, technical: null };
  const hasSqlDetails =
    /\b(BinderException|ParserException|ConversionException|CatalogException|Invalid DuckDB|COALESCE|TRY_CAST|VARCHAR|DOUBLE|BOOLEAN|SELECT|WHERE|FROM|LINE\s+\d+|Cannot mix values)\b/i.test(
      raw
    );
  if (hasSqlDetails) {
    if (/not found|unknown field|referenced column/i.test(raw)) {
      return {
        summary:
          "That rule referenced a column that could not be matched on this table. Try using the exact column name from your spreadsheet or database.",
        technical: raw,
      };
    }
    if (/cannot mix values|conversion|type/i.test(raw)) {
      return {
        summary:
          "That rule could not compare the selected column values cleanly. Try rephrasing the condition in plain English.",
        technical: raw,
      };
    }
    return {
      summary:
        "Could not compile that cleanup rule for this table. Try rephrasing it more simply (for example, \"Remove rows where Status is Completed\").",
      technical: raw,
    };
  }
  return splitErrorMessage(err, fallback);
}

export function Step3CleanReview({
  transport,
  runId,
  sourceConnId,
  entityNames,
  aiEnabled = true,
  onBack,
  onFixInStep2,
  onToast,
  onCompleteStep3,
}: Step3CleanReviewProps) {
  const [selectedEntity, setSelectedEntity] = useState(entityNames[0] ?? "");
  const [merges, setMerges] = useState<MergeProposal[]>([]);
  const [excludedClusterIds, setExcludedClusterIds] = useState<string[]>([]);
  const [autoCleanSummary, setAutoCleanSummary] = useState<string>("");
  const [gateLoadError, setGateLoadError] = useState<{
    summary: string;
    technical: string | null;
  } | null>(null);
  const [dupTableFilter, setDupTableFilter] = useState<string>("all");
  const [dupPage, setDupPage] = useState<number>(0);
  const [expandedDupFields, setExpandedDupFields] = useState<Record<string, boolean>>({});
  const [inspectedClusters, setInspectedClusters] = useState<Record<string, boolean>>({});
  const [mergeBusy, setMergeBusy] = useState(false);
  const [quickFixingKey, setQuickFixingKey] = useState<string | null>(null);
  const [safety, setSafety] = useState<BlastRadiusReport | null>(null);
  const [showAllWarnings, setShowAllWarnings] = useState(false);
  const [activeRules, setActiveRules] = useState<BusinessRuleSpec[]>([]);
  const [loading, setLoading] = useState(true);

  // Filter & cleanup rule state
  const [ruleText, setRuleText] = useState("");
  const [rulePreview, setRulePreview] = useState<RuleCompilePreviewResponse | null>(null);
  const [ruleBusy, setRuleBusy] = useState(false);
  const [ruleStatus, setRuleStatus] = useState<string | null>(null);
  const [ruleError, setRuleError] = useState<{
    summary: string;
    technical: string | null;
  } | null>(null);

  // Approve & start transfer
  const [starting, setStarting] = useState(false);
  const [startError, setStartError] = useState<{
    summary: string;
    technical: string | null;
  } | null>(null);
  const startingRef = useRef(false);

  useEffect(() => {
    if (entityNames.length > 0 && !entityNames.includes(selectedEntity)) {
      setSelectedEntity(entityNames[0]);
    }
  }, [entityNames, selectedEntity]);

  const loadStep3Data = useCallback(async () => {
    if (!runId) return;
    setLoading(true);
    setGateLoadError(null);
    try {
      const safetyAndRulesPromise = Promise.all([
        transport.getSafetyPreview(runId).catch(() => null),
        transport.listRunRules(runId).catch(() => []),
      ]);
      const hygieneGate = await transport.getGateArtifact(runId, "hygiene_approval");
      const [safetyPreview, rules] = await safetyAndRulesPromise;
      const proposals =
        (hygieneGate?.payload?.proposals as MergeProposal[] | undefined) ?? [];
      const excl =
        (hygieneGate?.payload?.excluded_cluster_ids as string[] | undefined) ?? [];
      const summaryText =
        (hygieneGate?.payload?.auto_clean_summary as string | undefined) ?? "";
      setMerges(proposals);
      setExcludedClusterIds(excl);
      setAutoCleanSummary(summaryText);
      setDupPage(0);
      setSafety(safetyPreview);
      setActiveRules(rules);
    } catch (err) {
      const status = getErrorStatus(err);
      if (status === 404) {
        setGateLoadError({
          summary:
            "Field mapping approval is not complete yet — return to Step 2 and click Continue.",
          technical: err instanceof Error ? err.message : "Gate artifact not found (HTTP 404).",
        });
      } else {
        setGateLoadError(
          splitErrorMessage(err, "Could not load duplicate review details from the server.")
        );
      }
      setMerges([]);
    } finally {
      setLoading(false);
    }
  }, [transport, runId]);

  useEffect(() => {
    void loadStep3Data();
  }, [loadStep3Data]);

  const handlePreviewImpact = async () => {
    if (!ruleText.trim() || !selectedEntity) return;
    setRuleBusy(true);
    setRuleError(null);
    setRuleStatus(null);
    try {
      const res = await transport.compilePreviewRule({
        source_conn_id: sourceConnId,
        entity: selectedEntity,
        rule_text: ruleText.trim(),
        redact_pii: true,
      });
      setRulePreview(res);
    } catch (err) {
      setRulePreview(null);
      setRuleError(sanitizeRuleError(err, "Could not preview that cleanup rule."));
    } finally {
      setRuleBusy(false);
    }
  };

  const handleApplyRule = async () => {
    if (!runId || !ruleText.trim() || !selectedEntity) return;
    setRuleBusy(true);
    setRuleError(null);
    setRuleStatus(null);
    try {
      const res = await transport.applyRule({
        run_id: runId,
        source_conn_id: sourceConnId,
        entity: selectedEntity,
        rule_text: ruleText.trim(),
        rule: rulePreview?.rule ?? null,
      });
      setActiveRules(res.active_rules);
      setRuleStatus("Cleanup rule applied. Transfer counts and safety check updated.");
      onToast?.("Cleanup rule applied", "success");
      setRuleText("");
      setRulePreview(null);
      const updatedSafety = await transport.getSafetyPreview(runId).catch(() => null);
      if (updatedSafety) setSafety(updatedSafety);
      const hygieneGate = await transport.getGateArtifact(runId, "hygiene_approval").catch(() => null);
      if (hygieneGate?.payload?.proposals) {
        setMerges(hygieneGate.payload.proposals as MergeProposal[]);
      }
      if (typeof hygieneGate?.payload?.auto_clean_summary === "string") {
        setAutoCleanSummary(hygieneGate.payload.auto_clean_summary);
      }
    } catch (err) {
      setRuleError(sanitizeRuleError(err, "Could not apply rule."));
    } finally {
      setRuleBusy(false);
    }
  };

  const handleToggleMergeCluster = async (clusterId: string) => {
    if (!runId || mergeBusy) return;
    const isCurrentlyExcluded = excludedClusterIds.includes(clusterId);
    const nextExcluded = isCurrentlyExcluded
      ? excludedClusterIds.filter((c) => c !== clusterId)
      : [...excludedClusterIds, clusterId];
    setExcludedClusterIds(nextExcluded);
    setMergeBusy(true);
    try {
      const res = await transport.updateMergeVetoes(runId, nextExcluded);
      setExcludedClusterIds(res.excluded_cluster_ids);
      setMerges(res.proposals);
      if (typeof res.auto_clean_summary === "string") {
        setAutoCleanSummary(res.auto_clean_summary);
      }
      const updatedSafety = await transport.getSafetyPreview(runId).catch(() => null);
      if (updatedSafety) setSafety(updatedSafety);
      onToast?.(
        isCurrentlyExcluded
          ? "Records scheduled to merge"
          : "Records kept separate",
        "info"
      );
    } catch (err) {
      setExcludedClusterIds(excludedClusterIds);
      setRuleError(sanitizeRuleError(err, "Could not update duplicate selection."));
    } finally {
      setMergeBusy(false);
    }
  };

  const handleQuickFixIssues = async (issuesToFix: DataReadinessIssue[], busyKey: string) => {
    if (!runId || !transport.quickFixReadiness || issuesToFix.length === 0 || quickFixingKey) return;
    setQuickFixingKey(busyKey);
    try {
      const payload: ReadinessFixItem[] = issuesToFix.map((issue) => ({
        entity: issue.entity,
        source_entity: issue.source_entity,
        field: issue.field,
        issue_type: issue.issue_type,
        action: issue.suggested_action ?? "clear_invalid",
        default_value: issue.suggested_action === "fill_default" ? "Unknown" : undefined,
      }));
      const updated = await transport.quickFixReadiness(runId, payload);
      setSafety(updated);
      const hygieneGate = await transport.getGateArtifact(runId, "hygiene_approval").catch(() => null);
      if (hygieneGate?.payload?.proposals) {
        setMerges(hygieneGate.payload.proposals as MergeProposal[]);
      }
      if (typeof hygieneGate?.payload?.auto_clean_summary === "string") {
        setAutoCleanSummary(hygieneGate.payload.auto_clean_summary);
      }
      const remaining = updated.data_readiness_issues?.length ?? 0;
      onToast?.(
        remaining === 0
          ? "All data readiness issues prepared for transfer"
          : `Applied fix (${remaining} remaining)`,
        remaining === 0 ? "success" : "info"
      );
    } catch (err) {
      onToast?.(
        err instanceof Error ? err.message : "Could not apply automatic fix.",
        "error"
      );
    } finally {
      setQuickFixingKey(null);
    }
  };

  const handleRemoveRule = async (ruleId: string) => {
    if (!runId) return;
    setRuleBusy(true);
    setRuleError(null);
    setRuleStatus(null);
    try {
      const res = await transport.removeRule(runId, ruleId);
      setActiveRules(res.remaining_rules);
      setRuleStatus("Rule removed. Safety check refreshed.");
      onToast?.("Rule removed", "info");
      const updatedSafety = await transport.getSafetyPreview(runId).catch(() => null);
      if (updatedSafety) setSafety(updatedSafety);
    } catch (err) {
      setRuleError(sanitizeRuleError(err, "Could not remove rule."));
    } finally {
      setRuleBusy(false);
    }
  };

  const handleBulkMergeSelection = async (includeAll: boolean) => {
    if (!runId || mergeBusy || merges.length === 0) return;
    const allClusterIds = merges.map((m) => m.cluster_id || `${m.entity}:${m.golden_source_id}`);
    const nextExcluded = includeAll ? [] : allClusterIds;
    const prevExcluded = excludedClusterIds;
    setExcludedClusterIds(nextExcluded);
    setMergeBusy(true);
    try {
      const res = await transport.updateMergeVetoes(runId, nextExcluded);
      setExcludedClusterIds(res.excluded_cluster_ids);
      setMerges(res.proposals);
      if (typeof res.auto_clean_summary === "string") {
        setAutoCleanSummary(res.auto_clean_summary);
      }
      const updatedSafety = await transport.getSafetyPreview(runId).catch(() => null);
      if (updatedSafety) setSafety(updatedSafety);
      onToast?.(
        includeAll
          ? "All matching duplicate groups scheduled to merge"
          : "All duplicate groups kept separate",
        "info"
      );
    } catch (err) {
      setExcludedClusterIds(prevExcluded);
      setRuleError(sanitizeRuleError(err, "Could not update duplicate selection."));
    } finally {
      setMergeBusy(false);
    }
  };

  const approveWithFreshHash = async (gate: "hygiene_approval" | "execution_approval") => {
    const latest = await transport.getGateArtifact(runId, gate);
    try {
      await transport.approveGate(runId, {
        gate,
        approver: "studio-operator",
        expected_artifact_hash: latest.artifact_hash,
      });
    } catch (err) {
      if (err instanceof StaleArtifactHashError) {
        const refreshed = await transport.getGateArtifact(runId, gate);
        await transport.approveGate(runId, {
          gate,
          approver: "studio-operator",
          expected_artifact_hash: refreshed.artifact_hash,
        });
      } else {
        throw err;
      }
    }
  };

  const handleApproveAndStart = async () => {
    if (startingRef.current) return;
    startingRef.current = true;
    setStarting(true);
    setStartError(null);
    try {
      let current = await transport.getRunSummary(runId);

      if (current.state === "AWAITING_SCHEMA_APPROVAL") {
        throw new Error(
          "Field matches need to be confirmed again because a connection changed. Go back to Step 2 and click Continue."
        );
      }

      if (current.state === "AWAITING_HYGIENE_APPROVAL") {
        await approveWithFreshHash("hygiene_approval");
        current = await transport.resumeRun(runId);
      } else if (
        current.state === "PROFILING" ||
        current.state === "SIMULATING" ||
        current.state === "DISCOVERING"
      ) {
        current = await transport.resumeRun(runId);
      }

      if (current.state === "AWAITING_EXECUTION_APPROVAL") {
        await approveWithFreshHash("execution_approval");
        current = await transport.resumeRun(runId, { background: true });
      } else if (current.state === "EXECUTING" || current.state === "RUNNING") {
        onCompleteStep3(current);
        return;
      }

      onCompleteStep3(current);
    } catch (err) {
      const split = splitErrorMessage(err, "Could not start the data transfer.");
      setStartError(split);
      onToast?.(split.summary, "error");
    } finally {
      startingRef.current = false;
      setStarting(false);
    }
  };

  const totalEstimatedWrites = Object.values(safety?.estimated_inserts ?? {}).reduce(
    (sum, n) => sum + n,
    0
  );

  const readinessCount = safety?.data_readiness_issues?.length ?? 0;
  const riskBadge =
    readinessCount > 0
      ? {
          label: `Needs review (${readinessCount} ${readinessCount === 1 ? "issue" : "issues"})`,
          cls: "bg-amber-50 border-gt-amber text-amber-900",
        }
      : (safety?.irreversible_risk_score ?? 0) >= 60
        ? { label: "Needs review", cls: "bg-amber-50 border-gt-amber text-amber-900" }
        : (safety?.irreversible_risk_score ?? 0) >= 30
          ? { label: "Moderate impact", cls: "bg-purple-50 border-gt-purple/30 text-gt-purpleDark" }
          : { label: "Safe to proceed", cls: "bg-teal-50 border-gt-teal/50 text-gt-teal" };

  const dupEntities = Array.from(new Set(merges.map((m) => m.entity)));
  const activeDupFilter =
    dupTableFilter === "all" || dupEntities.includes(dupTableFilter) ? dupTableFilter : "all";
  const filteredMerges =
    activeDupFilter === "all" ? merges : merges.filter((m) => m.entity === activeDupFilter);
  const dupTotalPages = Math.max(1, Math.ceil(filteredMerges.length / DUP_PAGE_SIZE));
  const safeDupPage = Math.min(dupPage, dupTotalPages - 1);
  const pagedMerges = filteredMerges.slice(
    safeDupPage * DUP_PAGE_SIZE,
    (safeDupPage + 1) * DUP_PAGE_SIZE
  );

  return (
    <div className="flex-1 flex flex-col gap-8">
      <div className="flex-1 space-y-8 pb-4">
        {/* Page Title */}
      <div className="space-y-1.5">
        <h1 className="text-2xl font-semibold text-gt-ink tracking-tight">Clean and review</h1>
        <p className="text-sm text-gt-slate">
          Check for duplicate records, add optional filter or cleanup rules, and review the final
          safety check before transferring.
        </p>
      </div>

      {/* Card 1: Duplicate Cleanup */}
      <section
        data-testid="card-duplicate-cleanup"
        className="bg-white border border-gt-border rounded-lg p-6 space-y-4"
      >
        <div className="space-y-1">
          <h2 className="text-base font-semibold text-gt-ink">Duplicate Cleanup</h2>
          <p className="text-sm text-gt-slate">
            Similar records found in your source data are combined so your destination stays clean.
          </p>
        </div>

        {loading ? (
          <div className="text-xs text-gt-slate flex items-center gap-2">
            <Loader2 className="w-4 h-4 animate-spin" strokeWidth={1.5} />
            <span>Checking for duplicate records...</span>
          </div>
        ) : (
          <div className="space-y-4">
            {autoCleanSummary && (
              <div
                data-testid="auto-clean-summary-banner"
                className="border border-gt-teal/50 bg-teal-50/40 rounded-md px-3.5 py-2.5 flex items-center gap-2 text-xs text-gt-ink"
              >
                <CheckCircle2 className="w-4 h-4 text-gt-teal shrink-0" strokeWidth={1.75} />
                <span>{autoCleanSummary}</span>
              </div>
            )}

            {gateLoadError ? (
              <div
                data-testid="step3-gate-error"
                className="border border-gt-coral bg-gt-coralTint/50 rounded-md p-3.5 text-sm text-gt-ink space-y-2"
              >
                <div className="flex items-start gap-2">
                  <AlertCircle className="w-4 h-4 text-gt-coral shrink-0 mt-0.5" strokeWidth={1.75} />
                  <span>{gateLoadError.summary}</span>
                </div>
                {gateLoadError.technical && (
                  <details className="text-xs text-gt-slate pl-6">
                    <summary className="cursor-pointer font-medium hover:text-gt-ink">
                      Show technical details
                    </summary>
                    <pre className="mt-1 p-2 rounded bg-white/80 border border-gt-border whitespace-pre-wrap break-all font-mono text-[11px]">
                      {gateLoadError.technical}
                    </pre>
                  </details>
                )}
              </div>
            ) : merges.length === 0 ? (
              <div
                data-testid="no-duplicates-banner"
                className="border border-gt-teal/50 bg-teal-50/50 rounded-md p-3.5 flex items-center gap-2 text-sm text-gt-ink"
              >
                <CheckCircle2 className="w-4 h-4 text-gt-teal shrink-0" strokeWidth={1.75} />
                <span>No duplicates found</span>
              </div>
            ) : (
              <div className="space-y-4">
                <div
                  data-testid="dup-review-toolbar"
                  className="flex flex-wrap items-center justify-between gap-2 pb-2 border-b border-gt-border"
                >
                  <div className="flex flex-wrap items-center gap-1.5">
                    {dupEntities.length <= 6 ? (
                      <>
                        <button
                          type="button"
                          onClick={() => {
                            setDupTableFilter("all");
                            setDupPage(0);
                          }}
                          data-testid="dup-filter-all-btn"
                          className={`px-2.5 py-1 rounded-full text-xs font-medium border ${
                            activeDupFilter === "all"
                              ? "bg-gt-purple text-white border-gt-purple"
                              : "bg-white text-gt-ink border-gt-border hover:bg-gt-canvas"
                          }`}
                        >
                          All tables ({merges.length})
                        </button>
                        {dupEntities.map((entName) => {
                          const cnt = merges.filter((m) => m.entity === entName).length;
                          return (
                            <button
                              key={entName}
                              type="button"
                              onClick={() => {
                                setDupTableFilter(entName);
                                setDupPage(0);
                              }}
                              data-testid={`dup-filter-entity-${entName}`}
                              className={`px-2.5 py-1 rounded-full text-xs font-medium border ${
                                activeDupFilter === entName
                                  ? "bg-gt-purple text-white border-gt-purple"
                                  : "bg-white text-gt-ink border-gt-border hover:bg-gt-canvas"
                              }`}
                            >
                              {entName} ({cnt})
                            </button>
                          );
                        })}
                      </>
                    ) : (
                      <select
                        value={activeDupFilter}
                        onChange={(e) => {
                          setDupTableFilter(e.target.value);
                          setDupPage(0);
                        }}
                        data-testid="dup-table-filter-select"
                        aria-label="Filter duplicates by table"
                        className="border border-gt-border rounded-md px-2.5 py-1 text-xs bg-white text-gt-ink"
                      >
                        <option value="all">All tables ({merges.length})</option>
                        {dupEntities.map((entName) => {
                          const cnt = merges.filter((m) => m.entity === entName).length;
                          return (
                            <option key={entName} value={entName}>
                              {entName} ({cnt})
                            </option>
                          );
                        })}
                      </select>
                    )}
                  </div>

                  <div className="flex items-center gap-2">
                    <button
                      type="button"
                      disabled={mergeBusy}
                      onClick={() => void handleBulkMergeSelection(true)}
                      data-testid="bulk-include-all-dups"
                      className="px-2.5 py-1 rounded border border-gt-border bg-white text-xs font-medium text-gt-ink hover:bg-gt-canvas disabled:opacity-40"
                    >
                      Merge all
                    </button>
                    <button
                      type="button"
                      disabled={mergeBusy}
                      onClick={() => void handleBulkMergeSelection(false)}
                      data-testid="bulk-exclude-all-dups"
                      className="px-2.5 py-1 rounded border border-gt-border bg-white text-xs font-medium text-gt-ink hover:bg-gt-canvas disabled:opacity-40"
                    >
                      Keep all separate
                    </button>
                  </div>
                </div>

                <div className="border border-gt-border rounded-md max-h-[480px] overflow-y-auto divide-y divide-gt-border bg-white">
                  {pagedMerges.map((m) => {
                    const cid = m.cluster_id || `${m.entity}:${m.golden_source_id}`;
                    const willMerge = !m.excluded && !excludedClusterIds.includes(cid);
                    const isInspected = Boolean(inspectedClusters[cid]);
                    const showAllFields = Boolean(expandedDupFields[cid]);
                    const { keys: displayKeys, totalKeys, hiddenCount } = pickDuplicateDisplayKeys(
                      m.before_records,
                      m.golden_record,
                      showAllFields
                    );
                    const sampleRec = m.golden_record ?? m.before_records?.[0] ?? {};
                    const displayName =
                      (m.display_label && m.display_label.trim()) ||
                      String(
                        sampleRec.Name ??
                          sampleRec.AccountName ??
                          sampleRec.DEPT_NAME ??
                          sampleRec.Title ??
                          sampleRec.Subject ??
                          sampleRec.Email ??
                          m.golden_source_id
                      );
                    const clusterSize =
                      m.total_records_in_cluster ?? m.merged_source_ids.length;
                    const sampleCount = m.before_records?.length ?? 0;
                    const remainingRecords = Math.max(0, clusterSize - sampleCount);
                    return (
                      <div
                        key={`${m.entity}-${m.golden_source_id}`}
                        data-testid={`duplicate-merge-${m.golden_source_id}`}
                        className={`p-3 space-y-3 transition-colors ${
                          willMerge ? "bg-white" : "bg-gt-canvas/35"
                        }`}
                      >
                        <div className="flex flex-wrap items-center justify-between gap-2 text-xs">
                          <div className="flex flex-wrap items-center gap-2 min-w-0">
                            <input
                              type="checkbox"
                              checked={willMerge}
                              disabled={mergeBusy}
                              onChange={() => void handleToggleMergeCluster(cid)}
                              data-testid={`merge-toggle-${m.golden_source_id}`}
                              aria-label={`Merge duplicate group ${m.golden_source_id}`}
                              className="rounded border-gt-border text-gt-purple focus:ring-gt-purple"
                            />
                            <span className="font-semibold text-gt-ink truncate">
                              {m.entity} · {displayName} · {clusterSize} matching records → 1
                            </span>
                            <span
                              className={`px-2 py-0.5 rounded-full border font-medium shrink-0 ${
                                willMerge
                                  ? "bg-teal-50 border-gt-teal/40 text-gt-teal"
                                  : m.auto_selected === false
                                    ? "bg-amber-50 border-gt-amber text-amber-900"
                                    : "bg-white border-gt-border text-gt-slate"
                              }`}
                            >
                              {willMerge
                                ? `${Math.round(m.match_score * 100)}% match`
                                : m.auto_selected === false
                                  ? "Needs review — kept separate"
                                  : "Kept separate"}
                            </span>
                          </div>

                          <button
                            type="button"
                            onClick={() =>
                              setInspectedClusters((prev) => ({
                                ...prev,
                                [cid]: !isInspected,
                              }))
                            }
                            data-testid={`inspect-dup-${m.golden_source_id}`}
                            className="inline-flex items-center gap-1 px-2.5 py-1 rounded border border-gt-border bg-white text-xs font-medium text-gt-ink hover:bg-gt-canvas shrink-0"
                          >
                            <span>Inspect</span>
                            {isInspected ? (
                              <ChevronDown className="w-3.5 h-3.5" strokeWidth={1.5} />
                            ) : (
                              <ChevronRight className="w-3.5 h-3.5" strokeWidth={1.5} />
                            )}
                          </button>
                        </div>

                        {isInspected && m.before_records && m.golden_record && (
                          <div className="space-y-2 pt-2 border-t border-gt-border">
                            <div className="grid grid-cols-1 md:grid-cols-2 gap-3 text-xs">
                              <div className="border border-gt-border rounded-md p-3 bg-gt-canvas/50 space-y-2">
                                <div className="font-semibold text-gt-slate">
                                  Before (Duplicate rows)
                                </div>
                                {m.before_records.slice(0, 5).map((rec, idx) => {
                                  const projected = projectRecordKeys(rec, displayKeys);
                                  return (
                                    <div
                                      key={idx}
                                      className="bg-white border border-gt-border rounded p-2 space-y-1"
                                    >
                                      {Object.entries(projected).map(([k, v]) => (
                                        <div key={k} className="flex justify-between gap-2">
                                          <span className="text-gt-slate">{k}</span>
                                          <span className="text-gt-ink font-medium truncate max-w-[200px]">
                                            {v === null ? "Empty" : String(v)}
                                          </span>
                                        </div>
                                      ))}
                                    </div>
                                  );
                                })}
                                {clusterSize > 5 && remainingRecords > 0 && (
                                  <div className="text-[11px] font-medium text-gt-slate pt-1">
                                    + {remainingRecords.toLocaleString()} more matching records
                                  </div>
                                )}
                              </div>

                              <div className="border border-gt-teal/60 rounded-md p-3 bg-teal-50/30 space-y-2">
                                <div className="font-semibold text-gt-teal">
                                  After (Combined record)
                                </div>
                                <div className="bg-white border border-gt-border rounded p-2 space-y-1">
                                  {Object.entries(
                                    projectRecordKeys(m.golden_record, displayKeys)
                                  ).map(([k, v]) => (
                                    <div key={k} className="flex justify-between gap-2">
                                      <span className="text-gt-slate">{k}</span>
                                      <span className="text-gt-ink font-semibold truncate max-w-[200px]">
                                        {v === null ? "Empty" : String(v)}
                                      </span>
                                    </div>
                                  ))}
                                </div>
                                <p className="text-gt-slate">{m.reason}</p>
                              </div>
                            </div>

                            {(hiddenCount > 0 || showAllFields) && totalKeys > 6 && (
                              <div>
                                <button
                                  type="button"
                                  onClick={() =>
                                    setExpandedDupFields((prev) => ({
                                      ...prev,
                                      [cid]: !showAllFields,
                                    }))
                                  }
                                  data-testid={`toggle-dup-all-fields-${m.golden_source_id}`}
                                  className="text-[11px] font-semibold text-gt-purple hover:underline"
                                >
                                  {showAllFields
                                    ? "Show key differences only"
                                    : `Show all ${totalKeys} fields`}
                                </button>
                              </div>
                            )}
                          </div>
                        )}
                      </div>
                    );
                  })}
                </div>

                {dupTotalPages > 1 && (
                  <div
                    data-testid="dup-pagination-bar"
                    className="flex items-center justify-between pt-2 border-t border-gt-border text-xs text-gt-slate"
                  >
                    <span>
                      Showing {safeDupPage * DUP_PAGE_SIZE + 1}–
                      {Math.min((safeDupPage + 1) * DUP_PAGE_SIZE, filteredMerges.length)} of{" "}
                      {filteredMerges.length} duplicate groups
                    </span>
                    <div className="flex items-center gap-2">
                      <button
                        type="button"
                        disabled={safeDupPage === 0}
                        onClick={() => setDupPage((p) => Math.max(0, p - 1))}
                        data-testid="dup-page-prev-btn"
                        className="px-2.5 py-1 rounded border border-gt-border bg-white text-gt-ink font-medium disabled:opacity-40 hover:bg-gt-canvas"
                      >
                        Prev
                      </button>
                      <button
                        type="button"
                        disabled={safeDupPage >= dupTotalPages - 1}
                        onClick={() => setDupPage((p) => Math.min(dupTotalPages - 1, p + 1))}
                        data-testid="dup-page-next-btn"
                        className="px-2.5 py-1 rounded border border-gt-border bg-white text-gt-ink font-medium disabled:opacity-40 hover:bg-gt-canvas"
                      >
                        Next
                      </button>
                    </div>
                  </div>
                )}
              </div>
            )}
          </div>
        )}
      </section>

      {/* Card 2: Optional Filter & Cleanup Rules */}
      <section
        data-testid="card-filter-rules"
        className="bg-white border border-gt-border rounded-lg p-6 space-y-4"
      >
        <div className="flex flex-wrap items-center justify-between gap-3">
          <div className="space-y-1">
            <h2 className="text-base font-semibold text-gt-ink">
              Optional Filter &amp; Cleanup Rules
            </h2>
            <p className="text-sm text-gt-slate">
              Describe records to skip or standardize in plain English before transferring.
            </p>
          </div>

          {entityNames.length >= 2 && (
            <div className="flex items-center gap-2 text-xs">
              <span className="text-gt-slate">Table:</span>
              <select
                value={selectedEntity}
                onChange={(e) => setSelectedEntity(e.target.value)}
                data-testid="rule-entity-select"
                aria-label="Choose table for rule"
                className="border border-gt-border rounded-md px-2.5 py-1.5 bg-white text-xs text-gt-ink"
              >
                {entityNames.map((name) => (
                  <option key={name} value={name}>
                    {name}
                  </option>
                ))}
              </select>
            </div>
          )}
        </div>

        <div className="space-y-3">
          {!aiEnabled && (
            <div
              data-testid="rule-ai-disabled-note"
              className="border border-gt-border bg-gt-canvas/60 rounded-md px-3.5 py-2.5 text-xs text-gt-slate"
            >
              Plain-English rules require an AI model to be configured on the server.
            </div>
          )}

          <input
            type="text"
            disabled={!aiEnabled || ruleBusy}
            value={ruleText}
            onChange={(e) => setRuleText(e.target.value)}
            data-testid="rule-input"
            placeholder="e.g. Exclude records where STATUS = 'Archived'"
            className="w-full border border-gt-border rounded-md px-3.5 py-2.5 text-sm text-gt-ink bg-white focus:outline-none focus:border-gt-purple disabled:bg-gt-canvas/70 disabled:text-gt-slate disabled:cursor-not-allowed"
          />

          <div className="flex flex-wrap items-center justify-end gap-2">
            <button
              type="button"
              disabled={!aiEnabled || ruleBusy || !ruleText.trim()}
              onClick={() => void handlePreviewImpact()}
              data-testid="rule-preview-btn"
              className="px-3.5 py-2 rounded-md border border-gt-purple text-gt-purple bg-white hover:bg-purple-50 text-xs font-semibold inline-flex items-center gap-1.5 disabled:opacity-40 disabled:cursor-not-allowed"
            >
              <Eye className="w-3.5 h-3.5" strokeWidth={1.5} />
              <span>Preview Impact</span>
            </button>
            <button
              type="button"
              disabled={!aiEnabled || ruleBusy || !ruleText.trim()}
              onClick={() => void handleApplyRule()}
              data-testid="rule-apply-btn"
              className="px-3.5 py-2 rounded-md bg-gt-purple hover:bg-gt-purpleDark text-white text-xs font-semibold inline-flex items-center gap-1.5 disabled:opacity-40 disabled:cursor-not-allowed"
            >
              <Check className="w-3.5 h-3.5" strokeWidth={1.75} />
              <span>Apply</span>
            </button>
          </div>
        </div>

        {ruleError && (
          <div
            data-testid="rule-error-banner"
            className="border border-gt-coral/60 bg-red-50/60 rounded-md p-3 text-xs text-gt-ink space-y-1.5"
          >
            <div className="flex items-start gap-2">
              <AlertCircle className="w-4 h-4 text-gt-coral shrink-0 mt-0.5" strokeWidth={1.75} />
              <span>{ruleError.summary}</span>
            </div>
            {ruleError.technical && (
              <details className="pl-6 text-[11px] text-gt-slate">
                <summary className="cursor-pointer font-medium hover:text-gt-ink">
                  Show technical details
                </summary>
                <pre
                  data-testid="rule-error-tech-detail"
                  className="mt-1.5 p-2 rounded bg-white border border-gt-border font-mono text-[11px] whitespace-pre-wrap break-all"
                >
                  {ruleError.technical}
                </pre>
              </details>
            )}
          </div>
        )}

        {ruleStatus && (
          <div
            data-testid="rule-status-msg"
            className="border border-gt-teal/50 bg-teal-50/50 rounded-md p-3 text-xs text-gt-ink flex items-center gap-2"
          >
            <CheckCircle2 className="w-4 h-4 text-gt-teal shrink-0" strokeWidth={1.75} />
            <span>{ruleStatus}</span>
          </div>
        )}

        {rulePreview && (
          <div
            data-testid="rule-impact-preview"
            className="border border-gt-border rounded-md p-4 bg-gt-canvas/50 space-y-3"
          >
            <div className="grid grid-cols-3 gap-3 text-center">
              <div className="bg-white border border-gt-border rounded-md p-3">
                <div className="text-[11px] text-gt-slate">Rows checked</div>
                <div
                  data-testid="rule-rows-before"
                  className="text-lg font-semibold text-gt-ink mt-0.5"
                >
                  {rulePreview.rows_before}
                </div>
              </div>
              <div className="bg-white border border-gt-border rounded-md p-3">
                <div className="text-[11px] text-gt-slate">Rows skipped</div>
                <div
                  data-testid="rule-rows-excluded"
                  className="text-lg font-semibold text-gt-coral mt-0.5"
                >
                  {rulePreview.rows_excluded}
                </div>
              </div>
              <div className="bg-white border border-gt-border rounded-md p-3">
                <div className="text-[11px] text-gt-slate">Rows updated</div>
                <div
                  data-testid="rule-rows-modified"
                  className="text-lg font-semibold text-gt-teal mt-0.5"
                >
                  {rulePreview.rows_modified}
                </div>
              </div>
            </div>

            {rulePreview.sample_diffs.length > 0 && (
              <div className="border border-gt-border rounded-md overflow-x-auto bg-white">
                <table className="w-full text-left text-xs border-collapse">
                  <thead className="bg-gt-canvas/70 border-b border-gt-border text-[11px] text-gt-slate">
                    <tr>
                      <th className="px-3 py-2">Row</th>
                      <th className="px-3 py-2">Result</th>
                      <th className="px-3 py-2">Before</th>
                      <th className="px-3 py-2">After</th>
                    </tr>
                  </thead>
                  <tbody className="divide-y divide-gt-border">
                    {rulePreview.sample_diffs.slice(0, 6).map((diff) => (
                      <tr key={diff.row_index}>
                        <td className="px-3 py-2 text-gt-slate">#{diff.row_index}</td>
                        <td className="px-3 py-2">
                          <span
                            className={`px-2 py-0.5 rounded-full text-[11px] font-medium ${
                              diff.status === "EXCLUDED"
                                ? "bg-red-50 text-gt-coral"
                                : diff.status === "MODIFIED"
                                  ? "bg-teal-50 text-gt-teal"
                                  : "bg-gt-canvas text-gt-slate"
                            }`}
                          >
                            {diff.status === "EXCLUDED"
                              ? "Skipped"
                              : diff.status === "MODIFIED"
                                ? "Updated"
                                : "Unchanged"}
                          </span>
                        </td>
                        <td className="px-3 py-2 text-[11px] align-top">
                          {renderDiffPills(diff.before_row)}
                        </td>
                        <td className="px-3 py-2 text-[11px] align-top">
                          {diff.status === "EXCLUDED" ? (
                            <span className="inline-block px-2 py-0.5 rounded bg-red-50 border border-gt-coral/40 text-gt-coral font-medium">
                              Excluded from transfer
                            </span>
                          ) : (
                            renderDiffPills(diff.after_row, diff.before_row)
                          )}
                        </td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            )}
          </div>
        )}

        {activeRules.length > 0 && (
          <div className="space-y-2 pt-2 border-t border-gt-border" data-testid="active-rules-list">
            <div className="text-xs font-semibold text-gt-slate">
              Active Rules ({activeRules.length})
            </div>
            {activeRules.map((r) => (
              <div
                key={r.rule_id}
                data-testid={`active-rule-${r.rule_id}`}
                className="flex items-center justify-between gap-3 bg-gt-canvas/60 border border-gt-border rounded-md px-3.5 py-2.5 text-xs"
              >
                <div className="min-w-0">
                  <span className="font-semibold text-gt-purple mr-1.5">[{r.entity}]</span>
                  <span className="text-gt-ink">{r.rule_text}</span>
                </div>
                <button
                  type="button"
                  disabled={ruleBusy}
                  onClick={() => void handleRemoveRule(r.rule_id)}
                  data-testid={`remove-rule-btn-${r.rule_id}`}
                  className="px-2.5 py-1 rounded border border-gt-coral/40 text-gt-coral hover:bg-red-50 text-xs font-medium inline-flex items-center gap-1 shrink-0"
                >
                  <Trash2 className="w-3.5 h-3.5" strokeWidth={1.5} />
                  <span>Remove</span>
                </button>
              </div>
            ))}
          </div>
        )}
      </section>

      {/* Card 3: Pre-Transfer Safety Check */}
      <section
        data-testid="card-safety-check"
        className="bg-white border border-gt-border rounded-lg p-6 space-y-4"
      >
        <div className="flex flex-wrap items-center justify-between gap-2">
          <div className="space-y-1">
            <h2 className="text-base font-semibold text-gt-ink flex items-center gap-2">
              <ShieldCheck className="w-4 h-4 text-gt-teal" strokeWidth={1.75} />
              <span>Pre-Transfer Safety Check</span>
            </h2>
            <p className="text-sm text-gt-slate">
              Live check of destination automations, auto-numbering fields, and record counts.
            </p>
          </div>
          {safety && (
            <span
              data-testid="safety-risk-badge"
              className={`px-3 py-1 rounded-full border text-xs font-medium ${riskBadge.cls}`}
            >
              {riskBadge.label}
            </span>
          )}
        </div>

        {safety ? (
          <div className="space-y-4 text-xs">
            <div className="grid grid-cols-1 sm:grid-cols-3 gap-3">
              <div className="border border-gt-border rounded-md p-3.5 bg-gt-canvas/40">
                <div className="text-gt-slate">Records to transfer</div>
                <div className="text-2xl font-bold tabular-nums text-gt-ink mt-1">
                  {totalEstimatedWrites.toLocaleString()}
                </div>
              </div>
              <div className="border border-gt-border rounded-md p-3.5 bg-gt-canvas/40">
                <div className="text-gt-slate">Destination tables</div>
                <div className="text-2xl font-bold tabular-nums text-gt-ink mt-1">
                  {safety.affected_entities.length}
                </div>
              </div>
              <div className="border border-gt-border rounded-md p-3.5 bg-gt-canvas/40">
                <div className="text-gt-slate">Target rules &amp; triggers</div>
                <div
                  className={`text-2xl font-bold tabular-nums mt-1 ${
                    safety.side_effects.length === 0 ? "text-gt-teal" : "text-gt-amber"
                  }`}
                >
                  {safety.side_effects.length}
                </div>
              </div>
            </div>

            {safety.sequence_findings.length > 0 && (
              <div className="space-y-2">
                <div className="font-semibold text-gt-ink">Auto-number notes</div>
                {safety.sequence_findings.map((sf) => (
                  <div
                    key={`${sf.entity}.${sf.field}`}
                    className="border border-gt-amber/60 bg-amber-50/50 rounded-md p-3 space-y-1"
                  >
                    <div className="font-semibold text-gt-ink">
                      {sf.entity} ({sf.field})
                    </div>
                    <p className="text-gt-slate">
                      Destination IDs on {sf.entity} increment automatically; undoing a transfer
                      removes the created rows without resetting future ID numbers.
                    </p>
                  </div>
                ))}
              </div>
            )}

            {(safety.data_readiness_issues?.length ?? 0) > 0 && (() => {
              const readinessList = safety.data_readiness_issues ?? [];
              return (
              <div
                data-testid="data-readiness-warnings-card"
                className="border border-gt-amber/70 bg-amber-50/70 rounded-md p-3.5 space-y-2.5"
              >
                <div className="flex flex-wrap items-center justify-between gap-2">
                  <div className="flex items-center gap-2 font-semibold text-gt-ink">
                    <AlertTriangle
                      className="w-4 h-4 text-gt-amber shrink-0"
                      strokeWidth={1.75}
                    />
                    <span>Data Readiness Warnings</span>
                  </div>
                  <div className="flex flex-wrap items-center gap-2">
                    {transport.quickFixReadiness && (
                      <button
                        type="button"
                        disabled={quickFixingKey !== null}
                        onClick={() => void handleQuickFixIssues(readinessList, "all")}
                        data-testid="auto-prepare-all-btn"
                        className="px-3 py-1 rounded-md bg-gt-purple hover:bg-gt-purpleDark text-white text-xs font-semibold shrink-0 disabled:opacity-50"
                      >
                        {quickFixingKey === "all"
                          ? "Preparing..."
                          : `Auto-Prepare All (${readinessList.length})`}
                      </button>
                    )}
                    <button
                      type="button"
                      onClick={() => (onFixInStep2 ?? onBack)()}
                      data-testid="fix-in-step2-btn"
                      title="Open Step 2 (Match Fields) to change column matches or blank fallbacks"
                      className="px-3 py-1 rounded-md border border-gt-amber/60 bg-white text-xs font-semibold text-gt-ink hover:bg-amber-50 shrink-0"
                    >
                      Adjust column matches (Step 2)
                    </button>
                  </div>
                </div>
                <ul className="space-y-1.5 text-gt-ink">
                  {readinessList.map((issue, idx) => {
                    const rowKey = `${issue.entity}-${issue.field}-${issue.issue_type}-${idx}`;
                    return (
                    <li
                      key={rowKey}
                      className="flex flex-wrap items-center justify-between gap-2"
                    >
                      <span className="flex items-start gap-2">
                        <span className="text-gt-amber font-bold">·</span>
                        <span>
                          {issue.source_entity && issue.source_entity !== issue.entity
                            ? `${issue.source_entity} → ` : ""}
                          {issue.summary}
                        </span>
                      </span>
                      {transport.quickFixReadiness && (
                        <button
                          type="button"
                          disabled={quickFixingKey !== null}
                          onClick={() => void handleQuickFixIssues([issue], rowKey)}
                          data-testid={`quick-fix-issue-${idx}`}
                          className="px-2.5 py-0.5 rounded border border-gt-border bg-white text-[11px] font-medium text-gt-purple hover:bg-gt-canvas shrink-0 disabled:opacity-50"
                        >
                          {quickFixingKey === rowKey
                            ? "Fixing..."
                            : (issue.suggested_label ?? "Fix automatically")}
                        </button>
                      )}
                    </li>
                    );
                  })}
                </ul>
                <p className="text-[11px] text-gt-slate">
                  Fix row-level values in 1 click with Auto-Prepare All, adjust column matches or blank fallbacks in Step 2, or proceed and fix paused rows after transfer.
                </p>
              </div>
              );
            })()}

            {(() => {
              const filteredWarnings =
                safety.sequence_findings.length > 0
                  ? safety.warnings.filter((w) => !/auto.?number|sequence/i.test(w))
                  : safety.warnings;
              const combinedNotices: Array<{ id: string; text: string }> = filteredWarnings.map(
                (w, idx) => ({ id: `warn-${idx}-${w}`, text: w })
              );
              for (const eff of safety.side_effects) {
                const prefix =
                  eff.entity && eff.entity !== "*" ? `${eff.entity}: ` : "";
                const line = `${prefix}${eff.description || eff.name}`;
                const alreadyMentioned = combinedNotices.some(
                  (n) => n.text.includes(eff.name) || n.text === line
                );
                if (!alreadyMentioned) {
                  combinedNotices.push({
                    id: `eff-${eff.entity}-${eff.name}`,
                    text: line,
                  });
                }
              }
              if (combinedNotices.length === 0) return null;
              const isCollapsible = combinedNotices.length > 3;
              const visibleNotices =
                isCollapsible && !showAllWarnings
                  ? combinedNotices.slice(0, 2)
                  : combinedNotices;
              return (
                <div
                  data-testid="safety-notices-box"
                  className="border border-gt-amber/60 bg-amber-50/50 rounded-md p-3.5 space-y-2"
                >
                  <div className="flex items-center justify-between gap-2">
                    <span className="font-semibold text-gt-ink">
                      Destination rules &amp; notices ({combinedNotices.length})
                    </span>
                    {isCollapsible && (
                      <button
                        type="button"
                        onClick={() => setShowAllWarnings((prev) => !prev)}
                        data-testid="toggle-safety-warnings-btn"
                        className="text-xs font-medium text-gt-purple hover:underline shrink-0"
                      >
                        {showAllWarnings
                          ? "Show fewer notices"
                          : `Show all ${combinedNotices.length} notices`}
                      </button>
                    )}
                  </div>
                  <div className="max-h-[260px] overflow-y-auto space-y-1.5 pr-1">
                    {visibleNotices.map((item) => (
                      <div key={item.id} className="flex items-start gap-2 text-gt-ink">
                        <AlertTriangle
                          className="w-4 h-4 text-gt-amber shrink-0 mt-0.5"
                          strokeWidth={1.75}
                        />
                        <span>{item.text}</span>
                      </div>
                    ))}
                  </div>
                </div>
              );
            })()}
          </div>
        ) : (
          <div className="text-xs text-gt-slate">Loading safety check...</div>
        )}
      </section>
      </div>

      {/* Bottom Action Bar */}
      <div
        data-testid="step3-footer-bar"
        className="mt-auto sticky bottom-0 bg-gt-canvas/95 backdrop-blur-sm border-t border-gt-border py-4 z-10 flex flex-col gap-2.5"
      >
        {startError && (
          <FooterErrorBanner
            testId="step3-footer-error"
            message={startError.summary}
            technicalDetail={startError.technical}
          />
        )}
        <div className="flex items-center justify-between">
          <button
            type="button"
            onClick={onBack}
            data-testid="step3-back-btn"
            className="px-4 py-2 rounded-md border border-gt-border bg-white text-sm font-medium text-gt-ink hover:bg-gt-canvas inline-flex items-center gap-1.5"
          >
            <ArrowLeft className="w-4 h-4" strokeWidth={1.5} />
            <span>Back</span>
          </button>

          <button
            type="button"
            disabled={starting || Boolean(gateLoadError)}
            onClick={() => void handleApproveAndStart()}
            data-testid="approve-start-transfer-btn"
            className="px-5 py-2.5 rounded-md bg-gt-purple hover:bg-gt-purpleDark text-white text-sm font-semibold inline-flex items-center gap-2 disabled:opacity-50"
          >
            {starting && <Loader2 className="w-4 h-4 animate-spin" strokeWidth={1.5} />}
            <span>Approve &amp; Start Transfer →</span>
          </button>
        </div>
      </div>
    </div>
  );
}
