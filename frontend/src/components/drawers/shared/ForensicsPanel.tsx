"use client";

import { useEffect, useState } from "react";
import { ArrowRight, CheckCircle2, Link2, Search } from "lucide-react";
import { ProposedForeignKeyEdge, StudioTransport } from "@/types/studio";

interface ForensicsPanelProps {
  transport: StudioTransport;
  connId: string;
  runId?: string;
  onPromoted?: () => Promise<void> | void;
}

export function ForensicsPanel({
  transport,
  connId,
  runId,
  onPromoted,
}: ForensicsPanelProps) {
  const [proposals, setProposals] = useState<ProposedForeignKeyEdge[]>([]);
  const [scanning, setScanning] = useState(false);
  const [promotingKey, setPromotingKey] = useState<string | null>(null);
  const [hasScanned, setHasScanned] = useState(false);
  const [statusMsg, setStatusMsg] = useState<string | null>(null);

  useEffect(() => {
    setProposals([]);
    setHasScanned(false);
    setStatusMsg(null);
  }, [connId, transport]);

  const handleScan = async () => {
    if (!connId) return;
    setScanning(true);
    setStatusMsg(null);
    try {
      const res = await transport.analyzeForensics(connId);
      setProposals(res.proposals);
      setHasScanned(true);
      if (res.proposals.length === 0) {
        setStatusMsg(`No hidden FK candidates detected on '${connId}' above 90% overlap threshold.`);
      }
    } catch (err) {
      setStatusMsg(err instanceof Error ? err.message : "Forensics scan failed.");
    } finally {
      setScanning(false);
    }
  };

  const handlePromote = async (edge: ProposedForeignKeyEdge) => {
    const key = `${edge.source_entity}.${edge.source_col}->${edge.target_entity}.${edge.target_col}`;
    setPromotingKey(key);
    setStatusMsg(null);
    try {
      const res = await transport.promoteForeignKey(connId, {
        source_entity: edge.source_entity,
        source_col: edge.source_col,
        target_entity: edge.target_entity,
        target_col: edge.target_col,
        nullable: true,
        run_id: runId || undefined,
      });
      setProposals((prev) =>
        prev.filter(
          (p) =>
            !(
              p.source_entity === edge.source_entity &&
              p.source_col === edge.source_col &&
              p.target_entity === edge.target_entity &&
              p.target_col === edge.target_col
            )
        )
      );
      const runsInfo = res.invalidated_run_ids.length
        ? ` Refreshed Tarjan SCC & Gate 1 SHA-256 for ${res.invalidated_run_ids.join(", ")}.`
        : "";
      setStatusMsg(
        `Promoted ${edge.source_entity}.${edge.source_col} -> ${edge.target_entity}.${edge.target_col}.${runsInfo}`
      );
      await onPromoted?.();
    } catch (err) {
      setStatusMsg(err instanceof Error ? err.message : "Failed to promote FK edge.");
    } finally {
      setPromotingKey(null);
    }
  };

  return (
    <div
      className="border border-gt-border rounded-lg p-3 bg-white space-y-2.5"
      data-testid="forensics-panel"
    >
      <div className="flex flex-wrap items-center justify-between gap-2">
        <div>
          <h4 className="text-xs font-semibold text-gt-ink flex items-center gap-1.5">
            <Link2 className="w-3.5 h-3.5 text-gt-teal" strokeWidth={1.5} />
            <span>Hidden Relationship Forensics (DuckDB Overlap &ge; 90%)</span>
          </h4>
          <p className="text-[11px] text-gt-slate mt-0.5">
            Scans non-null TRIM distinct values across entities on <span className="font-mono">{connId || "—"}</span> to uncover undeclared foreign keys.
          </p>
        </div>

        <button
          type="button"
          disabled={!connId || scanning}
          onClick={() => void handleScan()}
          data-testid="scan-forensics-btn"
          className="px-2.5 py-1 rounded bg-gt-teal hover:bg-[#008e9b] text-gt-purpleDark text-[11px] font-semibold inline-flex items-center gap-1 disabled:opacity-50"
        >
          <Search className="w-3 h-3" strokeWidth={1.5} />
          <span>{scanning ? "Scanning DuckDB..." : "Scan Hidden FKs"}</span>
        </button>
      </div>

      {statusMsg && (
        <div
          data-testid="forensics-status-msg"
          className="p-2 rounded bg-gt-canvas border border-gt-teal/40 text-[11px] text-gt-ink flex items-center gap-1.5"
        >
          <CheckCircle2 className="w-3.5 h-3.5 text-gt-teal shrink-0" strokeWidth={1.5} />
          <span>{statusMsg}</span>
        </div>
      )}

      {proposals.length > 0 && (
        <div className="space-y-2">
          {proposals.map((p, idx) => {
            const key = `${p.source_entity}.${p.source_col}->${p.target_entity}.${p.target_col}`;
            return (
              <div
                key={key}
                data-testid={`forensics-proposal-${idx}`}
                className="border border-gt-border rounded-md p-2.5 bg-gt-canvas/60 flex flex-wrap items-center justify-between gap-2 text-xs"
              >
                <div className="space-y-0.5 min-w-0">
                  <div className="font-mono font-semibold text-gt-ink flex items-center gap-1.5 flex-wrap">
                    <span>{p.source_entity}.{p.source_col}</span>
                    <ArrowRight className="w-3.5 h-3.5 text-gt-teal" strokeWidth={1.5} />
                    <span className="text-gt-purple">{p.target_entity}.{p.target_col}</span>
                  </div>
                  <div className="text-[11px] text-gt-slate">{p.rationale}</div>
                  <div className="flex items-center gap-2 text-[10px] font-mono text-gt-slate">
                    <span className="px-1.5 py-0.5 rounded bg-emerald-50 border border-emerald-200 text-emerald-700 font-semibold">
                      Overlap: {Math.round(p.overlap_ratio * 100)}%
                    </span>
                    <span className="px-1.5 py-0.5 rounded bg-white border border-gt-border text-gt-purple font-semibold">
                      Confidence: {Math.round(p.confidence * 100)}%
                    </span>
                    <span>
                      Keys: {p.source_distinct_count} / {p.target_distinct_count}
                    </span>
                  </div>
                </div>

                <button
                  type="button"
                  disabled={promotingKey === key}
                  onClick={() => void handlePromote(p)}
                  data-testid={`promote-fk-btn-${idx}`}
                  className="px-2.5 py-1.5 rounded bg-gt-purple hover:bg-gt-purpleDark text-white text-[11px] font-semibold shrink-0 disabled:opacity-50"
                >
                  {promotingKey === key ? "Promoting..." : "Promote to FK Graph"}
                </button>
              </div>
            );
          })}
        </div>
      )}

      {hasScanned && proposals.length === 0 && !statusMsg && (
        <div className="text-[11px] text-gt-slate font-mono">
          All discovered FK edges have been promoted to Schema IR.
        </div>
      )}
    </div>
  );
}
