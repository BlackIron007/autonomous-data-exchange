"use client";

import { useEffect, useState } from "react";
import { AlertTriangle, Layers, Lock, ShieldAlert } from "lucide-react";
import { DrawerShell } from "@/components/drawers/DrawerShell";
import {
  BlastRadiusReport,
  MergeProposal,
  StudioTransport,
} from "@/types/studio";

interface PreflightHygieneDrawerProps {
  transport: StudioTransport;
  runId: string;
  onClose: () => void;
}

export function PreflightHygieneDrawer({
  transport,
  runId,
  onClose,
}: PreflightHygieneDrawerProps) {
  const [merges, setMerges] = useState<MergeProposal[]>([]);
  const [blast, setBlast] = useState<BlastRadiusReport | null>(null);

  useEffect(() => {
    let active = true;
    if (!runId) {
      setMerges([]);
      setBlast(null);
      return;
    }
    void Promise.all([
      transport.getGateArtifact(runId, "hygiene_approval").catch(() => null),
      transport.getGateArtifact(runId, "execution_approval").catch(() => null),
    ]).then(([hyg, exec]) => {
      if (!active) return;
      const m = (hyg?.payload?.proposals as MergeProposal[] | undefined) ?? [];
      setMerges(m);
      setBlast((exec?.payload as BlastRadiusReport | undefined) ?? null);
    });
    return () => {
      active = false;
    };
  }, [transport, runId]);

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
    </DrawerShell>
  );
}
