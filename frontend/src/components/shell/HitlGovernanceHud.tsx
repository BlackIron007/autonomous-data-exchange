"use client";

import {
  AlertTriangle,
  CheckCircle2,
  Lock,
  RefreshCw,
  ShieldAlert,
} from "lucide-react";
import { GateName, RunState } from "@/types/studio";

interface HitlGovernanceHudProps {
  runState: RunState;
  activeGate: GateName | null;
  artifactHash: string;
  riskScore: number;
  staleError: { expected: string; latest: string } | null;
  busy: boolean;
  onApproveAndAdvance: () => void;
  onRefreshStaleHash: () => void;
  onInspectActiveStage: () => void;
}

const GATE_LABELS: Record<GateName, string> = {
  schema_approval: "Gate 1: Schema, Sequence & Tarjan SCC Sign-Off",
  hygiene_approval: "Gate 2: Hygiene & Golden-Record Merge Review",
  execution_approval: "Gate 3: Shadow Dry-Run & Blast-Radius Approval",
  quarantine_resolution: "Gate 4: Quarantine Remediation & Self-Heal Replay",
};

export function HitlGovernanceHud({
  runState,
  activeGate,
  artifactHash,
  riskScore,
  staleError,
  busy,
  onApproveAndAdvance,
  onRefreshStaleHash,
  onInspectActiveStage,
}: HitlGovernanceHudProps) {
  const isCompleted = runState === "COMPLETED";
  const isRolledBack = runState === "ROLLED_BACK";
  const isQuarantine = runState === "QUARANTINE_REVIEW";

  const borderColor = staleError || isQuarantine
    ? "#ff5149"
    : isCompleted
      ? "#00a4b3"
      : "#ffc23d";

  return (
    <div
      data-testid="hitl-governance-hud"
      className="bg-white border border-gt-border rounded-lg px-4 py-3 max-w-md"
      style={{ borderLeftWidth: "3px", borderLeftColor: borderColor }}
    >
      <div className="flex items-start justify-between gap-3">
        <div className="min-w-0">
          <div className="flex items-center gap-1.5 text-[11px] font-semibold uppercase tracking-wider text-gt-slate">
            {isCompleted ? (
              <CheckCircle2 className="w-3.5 h-3.5 text-gt-teal" strokeWidth={1.5} />
            ) : isQuarantine || staleError ? (
              <ShieldAlert className="w-3.5 h-3.5 text-gt-coral" strokeWidth={1.5} />
            ) : (
              <Lock className="w-3.5 h-3.5 text-gt-amber" strokeWidth={1.5} />
            )}
            <span>{runState.replaceAll("_", " ")}</span>
          </div>

          <div className="text-xs font-semibold text-gt-ink mt-1">
            {activeGate
              ? GATE_LABELS[activeGate]
              : isCompleted
                ? "All HITL Gates Locked & Parity Verified"
                : isRolledBack
                  ? "Surgical WAL Compensation Completed"
                  : "Migration Pipeline Ready"}
          </div>
        </div>

        <div className="text-right shrink-0">
          <div className="text-[10px] uppercase tracking-wide text-gt-slate">
            Irreversible Risk
          </div>
          <div
            className={`text-xs font-mono font-bold ${
              riskScore >= 60 ? "text-gt-coral" : "text-gt-purple"
            }`}
          >
            {riskScore}/100
          </div>
        </div>
      </div>

      <div className="mt-2 flex items-center justify-between gap-2 text-[11px] font-mono bg-gt-canvas border border-gt-border rounded px-2.5 py-1 text-gt-slate">
        <span className="truncate">
          SHA-256: {artifactHash ? `${artifactHash.slice(0, 18)}...` : "pending"}
        </span>
        <button
          type="button"
          onClick={onInspectActiveStage}
          className="text-gt-purple font-sans font-semibold hover:underline shrink-0"
        >
          Inspect
        </button>
      </div>

      {staleError && (
        <div
          data-testid="stale-hash-banner"
          className="mt-2.5 p-2.5 rounded border border-gt-amber bg-amber-50 text-xs text-gt-ink"
        >
          <div className="flex items-start gap-2">
            <AlertTriangle className="w-4 h-4 text-amber-600 shrink-0 mt-0.5" strokeWidth={1.5} />
            <div className="min-w-0">
              <div className="font-semibold">Stale Artifact Hash Detected (HTTP 409)</div>
              <div className="text-[11px] text-gt-slate mt-0.5 font-mono truncate">
                Expected {staleError.expected.slice(0, 12)} != Latest{" "}
                {staleError.latest.slice(0, 12)}
              </div>
              <button
                type="button"
                onClick={onRefreshStaleHash}
                data-testid="refresh-stale-hash-btn"
                className="mt-1.5 inline-flex items-center gap-1.5 px-2.5 py-1 rounded bg-gt-amber text-gt-purpleDark font-semibold text-[11px]"
              >
                <RefreshCw className="w-3 h-3" strokeWidth={1.5} />
                <span>Refresh Metadata & Re-Lock Hash</span>
              </button>
            </div>
          </div>
        </div>
      )}

      {activeGate && !isCompleted && !isRolledBack && !staleError && (
        <div className="mt-2.5 flex items-center gap-2">
          <button
            type="button"
            disabled={busy}
            onClick={onApproveAndAdvance}
            data-testid="hud-approve-gate-btn"
            className="flex-1 px-3 py-1.5 rounded-md bg-gt-purple hover:bg-gt-purpleDark disabled:opacity-50 text-white text-xs font-semibold flex items-center justify-center gap-1.5 transition-colors"
          >
            <CheckCircle2 className="w-3.5 h-3.5 text-gt-teal" strokeWidth={1.5} />
            <span>
              {busy
                ? "Advancing..."
                : activeGate === "quarantine_resolution"
                  ? "Inspect Quarantine & Self-Heal"
                  : "Approve & Lock Gate"}
            </span>
          </button>
        </div>
      )}
    </div>
  );
}
