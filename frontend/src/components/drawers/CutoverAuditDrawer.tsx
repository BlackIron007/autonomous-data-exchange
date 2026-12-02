"use client";

import { useEffect, useState } from "react";
import {
  Activity,
  AlertOctagon,
  Download,
  FileCheck2,
  RotateCcw,
  Sparkles,
} from "lucide-react";
import { DrawerShell } from "@/components/drawers/DrawerShell";
import {
  AuditCertificatePayload,
  QuarantineSnapshot,
  RollbackPreflight,
  RunEvent,
  RunSummary,
  SelfHealPlan,
  StudioTransport,
} from "@/types/studio";

interface CutoverAuditDrawerProps {
  transport: StudioTransport;
  runId: string;
  events: RunEvent[];
  wsStatus: string;
  runSummary: RunSummary | null;
  onStateChanged: () => Promise<void>;
  onClose: () => void;
}

export function CutoverAuditDrawer({
  transport,
  runId,
  events,
  wsStatus,
  runSummary,
  onStateChanged,
  onClose,
}: CutoverAuditDrawerProps) {
  const [quarantine, setQuarantine] = useState<QuarantineSnapshot | null>(null);
  const [healPlan, setHealPlan] = useState<SelfHealPlan | null>(null);
  const [rollbackPre, setRollbackPre] = useState<RollbackPreflight | null>(null);
  const [certData, setCertData] = useState<{
    json: AuditCertificatePayload;
    html: string;
  } | null>(null);
  const [showRollbackModal, setShowRollbackModal] = useState(false);
  const [ackSeqGap, setAckSeqGap] = useState(false);
  const [busy, setBusy] = useState(false);
  const [actionNote, setActionNote] = useState<string | null>(null);

  const refreshDetails = async () => {
    if (!runId) {
      setQuarantine(null);
      setRollbackPre(null);
      setCertData(null);
      return;
    }
    const [q, pre, cert] = await Promise.all([
      transport.getQuarantine(runId).catch(() => null),
      transport.getRollbackPreflight(runId).catch(() => null),
      transport.getCertificate(runId).catch(() => null),
    ]);
    setQuarantine(q);
    setRollbackPre(pre);
    setCertData(cert);
  };

  useEffect(() => {
    void refreshDetails();
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [runId, runSummary?.state]);

  const handleProposeHeal = async () => {
    setBusy(true);
    setActionNote(null);
    try {
      const plan = await transport.proposeSelfHeal(runId);
      setHealPlan(plan);
    } finally {
      setBusy(false);
    }
  };

  const handleApproveAndReplayHeal = async () => {
    setBusy(true);
    setActionNote(null);
    try {
      const activePlan = healPlan ?? (await transport.proposeSelfHeal(runId));
      await transport.approveGate(runId, {
        gate: "quarantine_resolution",
        approver: "studio-operator",
        expected_artifact_hash: activePlan.artifact_hash,
      });
      const res = await transport.applySelfHeal(runId);
      setActionNote(
        `Self-heal replayed: ${res.repaired_succeeded} succeeded, ${res.still_quarantined} still quarantined.`
      );
      await onStateChanged();
      await refreshDetails();
    } catch (err) {
      setActionNote(err instanceof Error ? err.message : String(err));
    } finally {
      setBusy(false);
    }
  };

  const handleOpenRollbackModal = async () => {
    const pre = await transport.getRollbackPreflight(runId);
    setRollbackPre(pre);
    setAckSeqGap(!pre.requires_sequence_confirmation);
    setShowRollbackModal(true);
  };

  const handleConfirmRollback = async () => {
    setBusy(true);
    try {
      const res = await transport.rollbackRun(runId, ackSeqGap);
      setShowRollbackModal(false);
      setActionNote(
        `WAL rollback completed (${res.state}, compensated=${res.compensated_count} operations).`
      );
      await onStateChanged();
      await refreshDetails();
    } finally {
      setBusy(false);
    }
  };

  const downloadBlob = (content: string, filename: string, mime: string) => {
    const blob = new Blob([content], { type: mime });
    const url = URL.createObjectURL(blob);
    const a = document.createElement("a");
    a.href = url;
    a.download = filename;
    a.click();
    URL.revokeObjectURL(url);
  };

  return (
    <DrawerShell
      stageNum="04"
      title="Live Cutover Telemetry, Self-Healer & Audit Certificate"
      subtitle="WebSocket stream, cascading parent->child quarantine remediation, WAL rollback, and Grant Thornton certificate"
      onClose={onClose}
      wide
    >
      {/* Real-time WebSocket Event Stream */}
      <section className="space-y-2">
        <div className="flex items-center justify-between">
          <h3 className="text-xs font-semibold uppercase tracking-wider text-gt-slate flex items-center gap-1.5">
            <Activity className="w-3.5 h-3.5 text-gt-teal" strokeWidth={1.5} />
            <span>Real-Time Lifecycle Event Stream</span>
          </h3>
          <span className="text-[11px] font-mono px-2 py-0.5 rounded bg-gt-canvas border border-gt-border text-gt-purple">
            stream: {wsStatus} ({events.length} events)
          </span>
        </div>

        <div className="max-h-40 overflow-y-auto border border-gt-border rounded-lg bg-gt-canvas/50 divide-y divide-gt-border/70 font-mono text-[11px]">
          {events.map((ev) => (
            <div key={ev.seq_no} className="px-3 py-1.5 flex items-start justify-between gap-2">
              <div className="min-w-0">
                <span className="text-gt-slate mr-2">#{ev.seq_no}</span>
                <span className="font-semibold text-gt-purpleDark">{ev.event_type}</span>
                <span className="text-gt-slate ml-2 truncate">
                  {JSON.stringify(ev.payload)}
                </span>
              </div>
            </div>
          ))}
        </div>
      </section>

      {/* Parent -> Child Cascading Quarantine Tree & Self-Healer */}
      <section className="space-y-3 border border-gt-border rounded-lg p-3.5">
        <div className="flex items-center justify-between">
          <h3 className="text-xs font-semibold uppercase tracking-wider text-gt-slate flex items-center gap-1.5">
            <AlertOctagon className="w-3.5 h-3.5 text-gt-coral" strokeWidth={1.5} />
            <span>Quarantine & Cascading Child Block Tree</span>
          </h3>
          {(quarantine?.quarantined.length ?? 0) > 0 && (
            <button
              type="button"
              disabled={busy}
              onClick={handleProposeHeal}
              data-testid="propose-self-heal-btn"
              className="px-2.5 py-1 rounded bg-gt-purple text-white text-xs font-semibold flex items-center gap-1.5"
            >
              <Sparkles className="w-3.5 h-3.5 text-gt-teal" strokeWidth={1.5} />
              <span>Propose AI Self-Heal</span>
            </button>
          )}
        </div>

        {(quarantine?.quarantined.length ?? 0) === 0 &&
        (quarantine?.blocked_on_parent.length ?? 0) === 0 ? (
          <div className="text-xs text-gt-slate bg-gt-canvas rounded p-2.5">
            Zero quarantined or blocked records.
          </div>
        ) : (
          <div className="space-y-2 text-xs">
            {quarantine?.quarantined.map((q) => (
              <div
                key={q.source_id}
                className="border border-gt-coral rounded p-2.5 bg-red-50/40 space-y-1.5"
              >
                <div className="font-mono font-semibold text-gt-coral">
                  [QUARANTINED] {q.entity} #{q.source_id}
                </div>
                <div className="text-[11px] text-gt-ink">{q.error_message}</div>

                <div className="pl-4 border-l-2 border-gt-amber space-y-1">
                  {quarantine.blocked_on_parent.map((child) => (
                    <div
                      key={child.source_id}
                      className="text-[11px] font-mono text-gt-slate bg-white border border-gt-border rounded px-2 py-1"
                    >
                      [BLOCKED_ON_PARENT] {child.entity} #{child.source_id} — skipped doomed target write
                    </div>
                  ))}
                </div>
              </div>
            ))}
          </div>
        )}

        {healPlan && healPlan.proposals.length > 0 && (
          <div
            data-testid="self-heal-proposal-card"
            className="border border-gt-purpleBright rounded-md p-3 bg-purple-50/40 space-y-2 text-xs"
          >
            {healPlan.proposals.map((p) => (
              <div key={p.error_signature} className="space-y-1">
                <div className="font-semibold text-gt-purpleDark">
                  AI-Synthesized DuckDB Repair Rule ({(p.confidence * 100).toFixed(0)}% confidence)
                </div>
                <div className="font-mono text-[11px] bg-white border border-gt-border rounded px-2.5 py-1.5 text-gt-ink">
                  SET {p.target_field} = {p.repair_sql}
                </div>
                <div className="text-[11px] text-gt-slate">{p.rationale}</div>
              </div>
            ))}
            <button
              type="button"
              disabled={busy}
              onClick={handleApproveAndReplayHeal}
              data-testid="apply-self-heal-btn"
              className="px-3 py-1.5 rounded bg-gt-teal text-gt-purpleDark font-semibold text-xs"
            >
              Approve & Replay Self-Heal (Gate 4)
            </button>
          </div>
        )}

        {actionNote && (
          <div className="p-2 rounded bg-gt-canvas border border-gt-border text-xs font-mono text-gt-ink">
            {actionNote}
          </div>
        )}
      </section>

      {/* Grant Thornton Audit & Parity Certificate */}
      <section className="space-y-2.5 border border-gt-border rounded-lg p-3.5">
        <div className="flex items-center justify-between gap-2">
          <h3 className="text-xs font-semibold uppercase tracking-wider text-gt-slate flex items-center gap-1.5">
            <FileCheck2 className="w-3.5 h-3.5 text-gt-purple" strokeWidth={1.5} />
            <span>Grant Thornton Bharat LLP Audit & Parity Certificate</span>
          </h3>
          {certData && (
            <div className="flex items-center gap-1.5">
              <button
                type="button"
                onClick={() =>
                  downloadBlob(
                    JSON.stringify(certData.json, null, 2),
                    `${runId}-audit-certificate.json`,
                    "application/json"
                  )
                }
                className="px-2 py-1 rounded border border-gt-border bg-white hover:bg-gt-canvas text-[11px] font-medium flex items-center gap-1"
              >
                <Download className="w-3 h-3" strokeWidth={1.5} />
                JSON
              </button>
              <button
                type="button"
                onClick={() =>
                  downloadBlob(certData.html, `${runId}-audit-certificate.html`, "text/html")
                }
                className="px-2 py-1 rounded border border-gt-border bg-white hover:bg-gt-canvas text-[11px] font-medium flex items-center gap-1"
              >
                <Download className="w-3 h-3" strokeWidth={1.5} />
                HTML
              </button>
            </div>
          )}
        </div>

        {certData && (
          <iframe
            title="GT-ADX Audit Certificate Preview"
            srcDoc={certData.html}
            sandbox=""
            className="w-full h-56 border border-gt-border rounded bg-white"
          />
        )}
      </section>

      {/* 1-Click Surgical WAL Rollback */}
      <section className="border border-gt-coral/50 rounded-lg p-3.5 bg-red-50/20 flex items-center justify-between gap-3">
        <div>
          <div className="text-xs font-semibold text-gt-ink">
            1-Click Surgical WAL Rollback
          </div>
          <div className="text-[11px] text-gt-slate">
            Executes reverse-dependency compensation (NULL cyclic FKs, then leaf-first DELETE) across{" "}
            <span className="font-mono">{rollbackPre?.applied_wal_count ?? 0}</span> WAL entries.
          </div>
        </div>
        <button
          type="button"
          disabled={busy || (rollbackPre?.applied_wal_count ?? 0) === 0}
          onClick={handleOpenRollbackModal}
          data-testid="trigger-rollback-btn"
          className="px-3 py-1.5 rounded-md bg-gt-coral hover:bg-red-600 disabled:opacity-40 text-white text-xs font-semibold flex items-center gap-1.5 shrink-0"
        >
          <RotateCcw className="w-3.5 h-3.5" strokeWidth={1.5} />
          <span>WAL Rollback</span>
        </button>
      </section>

      {showRollbackModal && rollbackPre && (
        <div
          data-testid="rollback-confirm-modal"
          className="fixed inset-0 z-50 bg-gt-purpleDark/50 flex items-center justify-center p-4"
        >
          <div className="bg-white border border-gt-border rounded-lg max-w-md w-full p-5 space-y-3">
            <div className="text-sm font-semibold text-gt-ink">
              Confirm Surgical WAL Rollback
            </div>
            {rollbackPre.sequence_gap_warnings.map((w) => (
              <div
                key={w}
                className="p-2.5 rounded border border-gt-amber bg-amber-50 text-xs text-gt-ink"
              >
                {w}
              </div>
            ))}
            {rollbackPre.requires_sequence_confirmation && (
              <label className="flex items-start gap-2 text-xs text-gt-ink cursor-pointer">
                <input
                  type="checkbox"
                  checked={ackSeqGap}
                  onChange={(e) => setAckSeqGap(e.target.checked)}
                  data-testid="ack-seq-gap-checkbox"
                />
                <span>
                  I acknowledge that rolled-back target auto-number sequences leave permanent gaps.
                </span>
              </label>
            )}
            <div className="flex justify-end gap-2 pt-2">
              <button
                type="button"
                onClick={() => setShowRollbackModal(false)}
                className="px-3 py-1.5 rounded border border-gt-border text-xs"
              >
                Cancel
              </button>
              <button
                type="button"
                disabled={busy || !ackSeqGap}
                onClick={handleConfirmRollback}
                data-testid="confirm-rollback-btn"
                className="px-3 py-1.5 rounded bg-gt-coral text-white text-xs font-semibold disabled:opacity-40"
              >
                Execute WAL Rollback
              </button>
            </div>
          </div>
        </div>
      )}
    </DrawerShell>
  );
}
