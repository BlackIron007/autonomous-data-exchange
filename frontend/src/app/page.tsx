"use client";

import { useCallback, useEffect, useMemo, useState } from "react";
import { PipelineCanvas } from "@/components/canvas/PipelineCanvas";
import { ConnectDrawer } from "@/components/drawers/ConnectDrawer";
import { CutoverAuditDrawer } from "@/components/drawers/CutoverAuditDrawer";
import { PreflightHygieneDrawer } from "@/components/drawers/PreflightHygieneDrawer";
import { SchemaGraphDrawer } from "@/components/drawers/SchemaGraphDrawer";
import { CommandPalette } from "@/components/shell/CommandPalette";
import { ExecutiveCommandBar } from "@/components/shell/ExecutiveCommandBar";
import { HitlGovernanceHud } from "@/components/shell/HitlGovernanceHud";
import { LLMSettingsModal } from "@/components/shell/LLMSettingsModal";
import { LiveEngineTransport } from "@/lib/transport/liveClient";
import { InteractiveSandboxTransport } from "@/lib/transport/sandboxClient";
import { useRunEventStream } from "@/lib/transport/useRunEventStream";
import {
  BlastRadiusReport,
  ConnectionSummary,
  DrawerTab,
  GateName,
  RunState,
  RunSummary,
  StaleArtifactHashError,
  StudioMode,
} from "@/types/studio";

const DEFAULT_RUN_ID = "ADX-2026-089";

function gateForState(state: RunState): GateName | null {
  switch (state) {
    case "AWAITING_SCHEMA_APPROVAL":
      return "schema_approval";
    case "AWAITING_HYGIENE_APPROVAL":
      return "hygiene_approval";
    case "AWAITING_EXECUTION_APPROVAL":
      return "execution_approval";
    case "QUARANTINE_REVIEW":
      return "quarantine_resolution";
    default:
      return null;
  }
}

export default function SpatialStudioPage() {
  const [mode, setMode] = useState<StudioMode>("sandbox");
  const [activeDrawer, setActiveDrawer] = useState<DrawerTab>(null);
  const [paletteOpen, setPaletteOpen] = useState(false);
  const [llmModalOpen, setLlmModalOpen] = useState(false);
  const [llmLabel, setLlmLabel] = useState("llama-3-8b");
  const [liveHealthy, setLiveHealthy] = useState<boolean | null>(null);

  const liveClient = useMemo(() => new LiveEngineTransport(), []);
  const sandboxClient = useMemo(() => new InteractiveSandboxTransport(), []);
  const transport = mode === "live" ? liveClient : sandboxClient;

  const [runId, setRunId] = useState(DEFAULT_RUN_ID);
  const [connections, setConnections] = useState<ConnectionSummary[]>([]);
  const [sourceEntityCount, setSourceEntityCount] = useState(854);
  const [targetEntityCount, setTargetEntityCount] = useState(862);
  const [runSummary, setRunSummary] = useState<RunSummary | null>(null);
  const [artifactHash, setArtifactHash] = useState("");
  const [riskScore, setRiskScore] = useState(74);
  const [staleError, setStaleError] = useState<{ expected: string; latest: string } | null>(null);
  const [busy, setBusy] = useState(false);

  const { events, wsStatus } = useRunEventStream(runId, transport);

  useEffect(() => {
    const onGlobalKey = (e: KeyboardEvent) => {
      if ((e.metaKey || e.ctrlKey) && e.key.toLowerCase() === "k") {
        e.preventDefault();
        setPaletteOpen((prev) => !prev);
      }
    };
    window.addEventListener("keydown", onGlobalKey);
    return () => window.removeEventListener("keydown", onGlobalKey);
  }, []);

  useEffect(() => {
    let active = true;
    void liveClient.checkHealth().then((h) => {
      if (active) setLiveHealthy(h.ok);
    });
    return () => {
      active = false;
    };
  }, [liveClient]);

  const refreshState = useCallback(async () => {
    setStaleError(null);
    const conns = await transport.listConnections().catch(() => []);
    setConnections(conns);
    void transport
      .getLLMSettings()
      .then((s) => {
        const shortModel = s.model.split("/").pop() ?? s.model;
        setLlmLabel(shortModel.slice(0, 14));
      })
      .catch(() => {});
    if (conns.length >= 1) {
      const srcRes = await transport
        .listEntities(conns[0].conn_id, { limit: 1, offset: 0 })
        .catch(() => null);
      setSourceEntityCount(srcRes?.total ?? 0);
    } else {
      setSourceEntityCount(0);
    }
    if (conns.length >= 2) {
      const tgtRes = await transport
        .listEntities(conns[1].conn_id, { limit: 1, offset: 0 })
        .catch(() => null);
      setTargetEntityCount(tgtRes?.total ?? 0);
    } else {
      setTargetEntityCount(0);
    }

    const runs = await transport.listRuns().catch(() => []);
    if (runs.length === 0) {
      setRunId("");
      setRunSummary(null);
      setArtifactHash("");
      setRiskScore(0);
      return;
    }

    const activeRun = runs[0];
    setRunId(activeRun.run_id);
    setRunSummary(activeRun);
    const gate = gateForState(activeRun.state);
    if (gate) {
      const artifact = await transport.getGateArtifact(activeRun.run_id, gate).catch(() => null);
      setArtifactHash(artifact?.artifact_hash ?? "");
    } else {
      setArtifactHash("");
    }
    const execGate = await transport
      .getGateArtifact(activeRun.run_id, "execution_approval")
      .catch(() => null);
    const blast = execGate?.payload as BlastRadiusReport | undefined;
    if (blast?.irreversible_risk_score !== undefined) {
      setRiskScore(blast.irreversible_risk_score);
    }
  }, [transport]);

  useEffect(() => {
    void refreshState();
  }, [refreshState]);

  const runState: RunState = runSummary?.state ?? (mode === "live" ? "DISCOVERING" : "AWAITING_SCHEMA_APPROVAL");
  const activeGate = runSummary ? gateForState(runState) : null;

  const handleApproveAndAdvance = async () => {
    if (!activeGate) return;
    if (activeGate === "quarantine_resolution") {
      setActiveDrawer("cutover");
      return;
    }
    setBusy(true);
    try {
      await transport.approveGate(runId, {
        gate: activeGate,
        approver: "studio-architect",
        expected_artifact_hash: artifactHash || undefined,
      });
      await transport.resumeRun(runId);
      await refreshState();
    } catch (err) {
      if (err instanceof StaleArtifactHashError) {
        setStaleError({ expected: err.expectedHash, latest: err.latestHash });
      }
    } finally {
      setBusy(false);
    }
  };

  const handleRefreshStaleHash = async () => {
    if (!activeGate) return;
    const fresh = await transport.getGateArtifact(runId, activeGate);
    setArtifactHash(fresh.artifact_hash);
    setStaleError(null);
  };

  const handleInspectActiveStage = () => {
    if (activeGate === "schema_approval") setActiveDrawer("schema");
    else if (activeGate === "hygiene_approval" || activeGate === "execution_approval")
      setActiveDrawer("preflight");
    else setActiveDrawer("cutover");
  };

  return (
    <div className="h-screen w-screen flex flex-col overflow-hidden bg-gt-canvas">
      <ExecutiveCommandBar
        runId={runId}
        activeDrawer={activeDrawer}
        onSelectDrawer={setActiveDrawer}
        onOpenPalette={() => setPaletteOpen(true)}
        onOpenLLMModal={() => setLlmModalOpen(true)}
        llmLabel={llmLabel}
        mode={mode}
        onToggleMode={(next) => {
          setMode(next);
          setActiveDrawer(null);
        }}
        liveHealthy={liveHealthy}
        onExportCertificate={() => setActiveDrawer("cutover")}
      />

      <main className="relative flex-1 overflow-hidden">
        <PipelineCanvas
          runState={runState}
          runSummary={runSummary}
          sourceConnLabel={
            connections[0]?.conn_id ??
            (mode === "live" ? "No Source Connected" : "src_legacy_sap_sql")
          }
          targetConnLabel={
            connections[1]?.conn_id ??
            (mode === "live" ? "No Target Connected" : "tgt_salesforce_odata")
          }
          sourceEntityCount={sourceEntityCount}
          targetEntityCount={targetEntityCount}
          onSelectDrawer={setActiveDrawer}
        />

        {/* Floating Bottom-Right HITL Governance HUD Pill (shifts left when drawer opens) */}
        <div
          className={`fixed bottom-4 z-20 transition-all ${
            activeDrawer ? "right-[676px]" : "right-4"
          }`}
        >
          <HitlGovernanceHud
            runState={runState}
            activeGate={activeGate}
            artifactHash={artifactHash}
            riskScore={riskScore}
            staleError={staleError}
            busy={busy}
            onApproveAndAdvance={handleApproveAndAdvance}
            onRefreshStaleHash={handleRefreshStaleHash}
            onInspectActiveStage={handleInspectActiveStage}
          />
          {mode === "live" && liveHealthy === false && (
            <div className="mt-2 bg-white border border-gt-amber rounded-md px-3 py-2 text-[11px] text-gt-ink max-w-md flex items-center justify-between gap-2">
              <span>Live Engine unreachable on http://localhost:8000.</span>
              <button
                type="button"
                onClick={() => setMode("sandbox")}
                className="font-semibold text-gt-purple underline shrink-0"
              >
                Use Sandbox
              </button>
            </div>
          )}
        </div>
      </main>

      {activeDrawer === "connect" && (
        <ConnectDrawer
          transport={transport}
          connections={connections}
          onConnectionAdded={(c) => {
            setConnections((prev) => [...prev.filter((x) => x.conn_id !== c.conn_id), c]);
            void refreshState();
          }}
          onClose={() => setActiveDrawer(null)}
        />
      )}

      {activeDrawer === "schema" && (
        <SchemaGraphDrawer
          transport={transport}
          runId={runId}
          connections={connections}
          onSchemaOrMappingSaved={refreshState}
          onClose={() => setActiveDrawer(null)}
        />
      )}

      {activeDrawer === "preflight" && (
        <PreflightHygieneDrawer
          transport={transport}
          runId={runId}
          onClose={() => setActiveDrawer(null)}
        />
      )}

      {activeDrawer === "cutover" && (
        <CutoverAuditDrawer
          transport={transport}
          runId={runId}
          events={events}
          wsStatus={wsStatus}
          runSummary={runSummary}
          onStateChanged={refreshState}
          onClose={() => setActiveDrawer(null)}
        />
      )}

      <CommandPalette
        open={paletteOpen}
        onClose={() => setPaletteOpen(false)}
        onSelectDrawer={setActiveDrawer}
        onApproveCurrentGate={() => void handleApproveAndAdvance()}
        onExportCertificate={() => setActiveDrawer("cutover")}
        onOpenLLMModal={() => setLlmModalOpen(true)}
        mode={mode}
        onToggleMode={setMode}
      />

      <LLMSettingsModal
        open={llmModalOpen}
        transport={transport}
        onClose={() => setLlmModalOpen(false)}
        onUpdated={(view) => {
          const shortModel = view.model.split("/").pop() ?? view.model;
          setLlmLabel(shortModel.slice(0, 14));
        }}
      />
    </div>
  );
}
