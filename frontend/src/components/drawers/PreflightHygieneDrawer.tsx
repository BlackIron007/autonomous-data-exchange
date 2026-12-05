"use client";

import { useCallback, useEffect, useState } from "react";
import {
  AlertTriangle,
  CheckCircle2,
  Eye,
  Layers,
  Lock,
  ShieldAlert,
  Sparkles,
  Trash2,
} from "lucide-react";
import { DrawerShell } from "@/components/drawers/DrawerShell";
import {
  BlastRadiusReport,
  BusinessRuleSpec,
  ConnectionSummary,
  MergeProposal,
  RuleCompilePreviewResponse,
  StudioTransport,
} from "@/types/studio";

interface PreflightHygieneDrawerProps {
  transport: StudioTransport;
  runId: string;
  connections?: ConnectionSummary[];
  onHygieneUpdated?: () => Promise<void> | void;
  onClose: () => void;
}

export function PreflightHygieneDrawer({
  transport,
  runId,
  connections = [],
  onHygieneUpdated,
  onClose,
}: PreflightHygieneDrawerProps) {
  const [merges, setMerges] = useState<MergeProposal[]>([]);
  const [blast, setBlast] = useState<BlastRadiusReport | null>(null);
  const [sourceConnId, setSourceConnId] = useState(
    connections[0]?.conn_id ?? "src_legacy_sap_sql"
  );
  const [entities, setEntities] = useState<string[]>(["Employees", "Departments"]);
  const [ruleEntity, setRuleEntity] = useState("Employees");
  const [ruleText, setRuleText] = useState(
    "Exclude records where STATUS = 'Archived', and set ISO_Country__c = 'IN' when COUNTRY_RAW = 'Bharat'"
  );
  const [preview, setPreview] = useState<RuleCompilePreviewResponse | null>(null);
  const [activeRules, setActiveRules] = useState<BusinessRuleSpec[]>([]);
  const [ruleBusy, setRuleBusy] = useState(false);
  const [ruleStatusMsg, setRuleStatusMsg] = useState<string | null>(null);

  useEffect(() => {
    if (connections.length >= 1) {
      setSourceConnId((prev) =>
        connections.some((c) => c.conn_id === prev) ? prev : connections[0].conn_id
      );
    }
  }, [connections]);

  const loadRules = useCallback(async () => {
    if (!runId) {
      setActiveRules([]);
      return;
    }
    const rules = await transport.listRunRules(runId).catch(() => []);
    setActiveRules(rules);
  }, [transport, runId]);

  useEffect(() => {
    let active = true;
    void transport
      .listEntities(sourceConnId, { limit: 50, offset: 0 })
      .then((res) => {
        if (!active || res.entities.length === 0) return;
        const names = res.entities.map((e) => e.name);
        setEntities(names);
        setRuleEntity((prev) => (names.includes(prev) ? prev : names[0]));
      })
      .catch(() => {});
    return () => {
      active = false;
    };
  }, [transport, sourceConnId]);

  useEffect(() => {
    let active = true;
    if (!runId) {
      setMerges([]);
      setBlast(null);
      setActiveRules([]);
      return;
    }
    void Promise.all([
      transport.getGateArtifact(runId, "hygiene_approval").catch(() => null),
      transport.getGateArtifact(runId, "execution_approval").catch(() => null),
      transport.listRunRules(runId).catch(() => []),
    ]).then(([hyg, exec, rules]) => {
      if (!active) return;
      const m = (hyg?.payload?.proposals as MergeProposal[] | undefined) ?? [];
      setMerges(m);
      setBlast((exec?.payload as BlastRadiusReport | undefined) ?? null);
      setActiveRules(rules);
    });
    return () => {
      active = false;
    };
  }, [transport, runId]);

  const handleCompilePreview = async () => {
    if (!ruleText.trim()) return;
    setRuleBusy(true);
    setRuleStatusMsg(null);
    try {
      const res = await transport.compilePreviewRule({
        source_conn_id: sourceConnId,
        entity: ruleEntity,
        rule_text: ruleText.trim(),
        redact_pii: true,
      });
      setPreview(res);
    } catch (err) {
      setPreview(null);
      setRuleStatusMsg(err instanceof Error ? err.message : "Failed to compile business rule.");
    } finally {
      setRuleBusy(false);
    }
  };

  const handleApplyRule = async () => {
    if (!runId || !ruleText.trim()) return;
    setRuleBusy(true);
    setRuleStatusMsg(null);
    try {
      const res = await transport.applyRule({
        run_id: runId,
        source_conn_id: sourceConnId,
        entity: ruleEntity,
        rule_text: ruleText.trim(),
        rule: preview?.rule ?? null,
      });
      setActiveRules(res.active_rules);
      setRuleStatusMsg(
        `Applied rule ${res.rule.rule_id}. Gate 2 SHA-256 updated: ${res.gate2_artifact_hash?.slice(0, 12) ?? "ready"}`
      );
      await loadRules();
      await onHygieneUpdated?.();
    } catch (err) {
      setRuleStatusMsg(err instanceof Error ? err.message : "Failed to apply business rule.");
    } finally {
      setRuleBusy(false);
    }
  };

  const handleRemoveRule = async (ruleId: string) => {
    if (!runId) return;
    setRuleBusy(true);
    setRuleStatusMsg(null);
    try {
      const res = await transport.removeRule(runId, ruleId);
      setActiveRules(res.remaining_rules);
      setRuleStatusMsg(
        `Removed rule ${res.removed_rule_id}. Gate 2 SHA-256 refreshed: ${res.gate2_artifact_hash?.slice(0, 12) ?? "ready"}`
      );
      await onHygieneUpdated?.();
    } catch (err) {
      setRuleStatusMsg(err instanceof Error ? err.message : "Failed to remove rule.");
    } finally {
      setRuleBusy(false);
    }
  };

  return (
    <DrawerShell
      stageNum="03"
      title="Pre-Flight Hygiene, Sequence Guard & Blast-Radius"
      subtitle="Golden-Record Jaro-Winkler deduplication diff, Auto-Number protection, and target side-effect matrix"
      onClose={onClose}
      wide
    >
      {/* Before vs After Golden Record Diff */}
      <section className="space-y-3">
        <h3 className="text-xs font-semibold uppercase tracking-wider text-gt-slate flex items-center gap-1.5">
          <Layers className="w-3.5 h-3.5 text-gt-teal" strokeWidth={1.5} />
          <span>Golden-Record Deduplication & Crosswalk Lineage</span>
        </h3>

        {merges.length === 0 ? (
          <div className="border border-gt-border rounded-lg p-3 text-xs text-gt-slate bg-gt-canvas">
            No fuzzy duplicates detected in current batch.
          </div>
        ) : (
          merges.map((m) => (
            <div key={m.golden_source_id} className="border border-gt-border rounded-lg p-3.5 space-y-3">
              <div className="flex items-center justify-between text-xs">
                <span className="font-mono font-semibold text-gt-ink">
                  {m.entity}: Merged [{m.merged_source_ids.join(", ")}] -&gt; {m.golden_source_id}
                </span>
                <span className="font-mono text-[11px] px-2 py-0.5 rounded bg-gt-canvas border border-gt-border text-gt-purple">
                  Jaro-Winkler {m.match_score.toFixed(3)}
                </span>
              </div>

              {m.before_records && m.golden_record && (
                <div className="grid grid-cols-1 md:grid-cols-2 gap-3 text-[11px]">
                  <div className="border border-gt-border rounded p-2.5 bg-gt-canvas/60">
                    <div className="font-semibold text-gt-slate uppercase text-[10px] mb-1.5">
                      Before (Duplicate Source Rows)
                    </div>
                    {m.before_records.map((rec, i) => (
                      <div
                        key={i}
                        className="font-mono bg-white border border-gt-border rounded p-2 mb-1.5 last:mb-0 space-y-0.5"
                      >
                        {Object.entries(rec).map(([k, v]) => (
                          <div key={k} className="flex justify-between gap-2">
                            <span className="text-gt-slate">{k}:</span>
                            <span className="text-gt-ink">{v === null ? "NULL" : String(v)}</span>
                          </div>
                        ))}
                      </div>
                    ))}
                  </div>

                  <div className="border border-gt-teal rounded p-2.5 bg-teal-50/30">
                    <div className="font-semibold text-gt-teal uppercase text-[10px] mb-1.5">
                      After (Surviving Golden Record + Multi-ID key_map)
                    </div>
                    <div className="font-mono bg-white border border-gt-border rounded p-2 space-y-1">
                      {Object.entries(m.golden_record).map(([k, v]) => (
                        <div key={k} className="flex justify-between gap-2">
                          <span className="text-gt-slate">{k}:</span>
                          <span className="text-gt-ink font-semibold">
                            {v === null ? "NULL" : String(v)}
                          </span>
                        </div>
                      ))}
                    </div>
                    <p className="text-[11px] text-gt-slate mt-2">{m.reason}</p>
                  </div>
                </div>
              )}
            </div>
          ))
        )}
      </section>

      {/* Auto-Number & Sequence Guard */}
      <section className="space-y-2.5">
        <h3 className="text-xs font-semibold uppercase tracking-wider text-gt-slate flex items-center gap-1.5">
          <AlertTriangle className="w-3.5 h-3.5 text-gt-amber" strokeWidth={1.5} />
          <span>Auto-Number & SQL Sequence Guard</span>
        </h3>
        {(blast?.sequence_findings ?? []).map((sf) => (
          <div
            key={`${sf.entity}.${sf.field}`}
            className="border border-gt-amber rounded-lg p-3 bg-amber-50/40 text-xs space-y-1"
          >
            <div className="flex items-center justify-between font-mono font-semibold text-gt-ink">
              <span>
                {sf.entity}.{sf.field} ({sf.sequence_name ?? "auto-number"})
              </span>
              <span className="text-[10px] px-2 py-0.5 rounded bg-white border border-gt-border text-gt-purple">
                {sf.strategy}
              </span>
            </div>
            <p className="text-gt-slate text-[11px]">{sf.warning}</p>
            <p className="text-[11px] font-medium text-gt-purpleDark">
              Mitigation: {sf.recommended_action}
            </p>
          </div>
        ))}
      </section>

      {/* 4-Point Target Side-Effect & Lock Matrix */}
      <section className="space-y-2.5">
        <div className="flex items-center justify-between">
          <h3 className="text-xs font-semibold uppercase tracking-wider text-gt-slate flex items-center gap-1.5">
            <ShieldAlert className="w-3.5 h-3.5 text-gt-purple" strokeWidth={1.5} />
            <span>Target Side-Effect & Row-Lock Contention Matrix</span>
          </h3>
          <span className="text-[11px] font-mono text-gt-teal flex items-center gap-1">
            <Lock className="w-3 h-3" strokeWidth={1.5} />
            Parent-ID Batch Sort Active
          </span>
        </div>

        <div className="grid grid-cols-1 sm:grid-cols-2 gap-2.5">
          {(blast?.side_effects ?? []).map((eff) => (
            <div
              key={`${eff.entity}-${eff.name}`}
              className="border border-gt-border rounded-md p-3 bg-white text-xs space-y-1"
            >
              <div className="flex items-center justify-between">
                <span className="font-mono font-semibold text-gt-ink">{eff.name}</span>
                <span
                  className={`text-[10px] font-mono uppercase px-1.5 py-0.5 rounded border ${
                    eff.severity === "high" || eff.severity === "critical"
                      ? "bg-red-50 border-gt-coral text-gt-coral"
                      : "bg-gt-canvas border-gt-border text-gt-slate"
                  }`}
                >
                  {eff.kind} / {eff.severity}
                </span>
              </div>
              <div className="text-[11px] text-gt-slate">{eff.description}</div>
            </div>
          ))}
        </div>
      </section>

      {/* Plain-English Business Rule Compiler + Live Impact Diff */}
      <section className="space-y-3" data-testid="business-rule-panel">
        <div className="flex flex-wrap items-center justify-between gap-2">
          <h3 className="text-xs font-semibold uppercase tracking-wider text-gt-slate flex items-center gap-1.5">
            <Sparkles className="w-3.5 h-3.5 text-gt-purple" strokeWidth={1.5} />
            <span>Plain-English Business Rule Compiler (Zero Runtime LLM Tokens)</span>
          </h3>
          <div className="flex items-center gap-1.5 text-[11px]">
            <span className="text-gt-slate">Target Entity:</span>
            <select
              value={ruleEntity}
              onChange={(e) => setRuleEntity(e.target.value)}
              data-testid="rule-entity-select"
              className="border border-gt-border rounded px-2 py-0.5 bg-white font-mono text-[11px]"
            >
              {entities.map((name) => (
                <option key={name} value={name}>
                  {name}
                </option>
              ))}
            </select>
          </div>
        </div>

        <div className="border border-gt-border rounded-lg p-3 bg-white space-y-2.5 text-xs">
          <textarea
            rows={2}
            value={ruleText}
            onChange={(e) => setRuleText(e.target.value)}
            data-testid="rule-input"
            placeholder="Describe a filter or normalization rule in plain English (e.g. Exclude records where STATUS = 'Archived', and set COUNTRY = 'GLOBAL' when COUNTRY IS NULL)..."
            className="w-full border border-gt-border rounded px-2.5 py-2 text-xs text-gt-ink focus:outline-none focus:border-gt-purple"
          />

          <div className="flex flex-wrap items-center justify-between gap-2">
            <span className="text-[11px] text-gt-slate">
              Compiles schema-only metadata into AST-validated DuckDB SQL with NULL-safe exclusion.
            </span>
            <div className="flex items-center gap-2">
              <button
                type="button"
                disabled={ruleBusy || !ruleText.trim()}
                onClick={() => void handleCompilePreview()}
                data-testid="rule-preview-btn"
                className="px-2.5 py-1.5 rounded bg-gt-teal hover:bg-[#008e9b] text-gt-purpleDark text-[11px] font-semibold inline-flex items-center gap-1 disabled:opacity-50"
              >
                <Eye className="w-3.5 h-3.5" strokeWidth={1.5} />
                <span>Compile & Preview Impact</span>
              </button>
              <button
                type="button"
                disabled={ruleBusy || !runId || !ruleText.trim()}
                onClick={() => void handleApplyRule()}
                data-testid="rule-apply-btn"
                className="px-2.5 py-1.5 rounded bg-gt-purple hover:bg-gt-purpleDark text-white text-[11px] font-semibold disabled:opacity-50"
              >
                Apply Rule & Update Gate 2 Hash
              </button>
            </div>
          </div>

          {ruleStatusMsg && (
            <div
              data-testid="rule-status-msg"
              className="p-2 rounded bg-gt-canvas border border-gt-teal/40 text-[11px] font-mono text-gt-ink flex items-center gap-1.5"
            >
              <CheckCircle2 className="w-3.5 h-3.5 text-gt-teal shrink-0" strokeWidth={1.5} />
              <span>{ruleStatusMsg}</span>
            </div>
          )}

          {preview && (
            <div
              data-testid="rule-impact-preview"
              className="border border-gt-border rounded-md p-2.5 bg-gt-canvas/60 space-y-2.5"
            >
              <div className="grid grid-cols-3 gap-2 text-center">
                <div className="bg-white border border-gt-border rounded p-2">
                  <div className="text-[10px] uppercase text-gt-slate">Rows Evaluated</div>
                  <div data-testid="rule-rows-before" className="text-sm font-mono font-semibold text-gt-ink">
                    {preview.rows_before}
                  </div>
                </div>
                <div className="bg-white border border-gt-border rounded p-2">
                  <div className="text-[10px] uppercase text-gt-slate">Rows Excluded</div>
                  <div data-testid="rule-rows-excluded" className="text-sm font-mono font-semibold text-gt-coral">
                    {preview.rows_excluded}
                  </div>
                </div>
                <div className="bg-white border border-gt-border rounded p-2">
                  <div className="text-[10px] uppercase text-gt-slate">Rows Modified</div>
                  <div data-testid="rule-rows-modified" className="text-sm font-mono font-semibold text-gt-teal">
                    {preview.rows_modified}
                  </div>
                </div>
              </div>

              <div className="bg-white border border-gt-border rounded p-2 font-mono text-[11px] space-y-1">
                {preview.rule.exclude_where_sql && (
                  <div>
                    <span className="text-gt-coral font-semibold">EXCLUDE WHERE:</span>{" "}
                    <span>{preview.rule.exclude_where_sql}</span>
                  </div>
                )}
                {Object.entries(preview.rule.column_updates).map(([col, expr]) => (
                  <div key={col}>
                    <span className="text-gt-purple font-semibold">SET {col} =</span>{" "}
                    <span>{expr}</span>
                  </div>
                ))}
              </div>

              <div className="max-h-40 overflow-y-auto border border-gt-border rounded bg-white">
                <table className="w-full text-[11px] text-left">
                  <thead className="bg-gt-canvas text-gt-slate uppercase text-[10px]">
                    <tr>
                      <th className="px-2 py-1">Row</th>
                      <th className="px-2 py-1">Impact</th>
                      <th className="px-2 py-1">Before (PII Redacted)</th>
                      <th className="px-2 py-1">After</th>
                    </tr>
                  </thead>
                  <tbody className="divide-y divide-gt-border/60 font-mono">
                    {preview.sample_diffs.slice(0, 6).map((diff) => (
                      <tr key={diff.row_index}>
                        <td className="px-2 py-1 text-gt-slate">#{diff.row_index}</td>
                        <td className="px-2 py-1">
                          <span
                            className={`px-1.5 py-0.5 rounded text-[10px] font-semibold ${
                              diff.status === "EXCLUDED"
                                ? "bg-red-50 text-gt-coral"
                                : diff.status === "MODIFIED"
                                  ? "bg-gt-teal/15 text-gt-purpleDark"
                                  : "bg-gt-canvas text-gt-slate"
                            }`}
                          >
                            {diff.status}
                          </span>
                        </td>
                        <td className="px-2 py-1 text-[10px] truncate max-w-[200px]">
                          {JSON.stringify(diff.before_row)}
                        </td>
                        <td className="px-2 py-1 text-[10px] truncate max-w-[200px]">
                          {diff.status === "EXCLUDED" ? "DROPPED" : JSON.stringify(diff.after_row)}
                        </td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            </div>
          )}

          {activeRules.length > 0 && (
            <div className="space-y-1.5 pt-1 border-t border-gt-border" data-testid="active-rules-list">
              <div className="text-[10px] font-semibold uppercase tracking-wider text-gt-slate">
                Active Rules Bound to Gate 2 SHA-256 ({activeRules.length})
              </div>
              {activeRules.map((r) => (
                <div
                  key={r.rule_id}
                  data-testid={`active-rule-${r.rule_id}`}
                  className="flex items-center justify-between gap-2 bg-gt-canvas border border-gt-border rounded px-2.5 py-1.5 text-[11px]"
                >
                  <div className="min-w-0">
                    <div className="font-semibold text-gt-ink truncate">
                      <span className="font-mono text-gt-purple">[{r.entity}]</span> {r.rule_text}
                    </div>
                    <div className="font-mono text-[10px] text-gt-slate truncate">
                      ID: {r.rule_id}
                      {r.exclude_where_sql ? ` | EXCLUDE: ${r.exclude_where_sql}` : ""}
                    </div>
                  </div>
                  <button
                    type="button"
                    disabled={ruleBusy}
                    onClick={() => void handleRemoveRule(r.rule_id)}
                    data-testid={`remove-rule-btn-${r.rule_id}`}
                    className="px-2 py-1 rounded border border-gt-coral/40 text-gt-coral hover:bg-red-50 text-[10px] font-semibold inline-flex items-center gap-1 shrink-0"
                  >
                    <Trash2 className="w-3 h-3" strokeWidth={1.5} />
                    <span>Remove</span>
                  </button>
                </div>
              ))}
            </div>
          )}
        </div>
      </section>
    </DrawerShell>
  );
}
