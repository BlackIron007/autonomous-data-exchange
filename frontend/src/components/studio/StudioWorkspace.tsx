"use client";

import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { AlertCircle, ArrowRight, CheckCircle2, Info, Loader2, Lock, X } from "lucide-react";
import { LiveEngineTransport } from "@/lib/transport/liveClient";
import { useRunEventStream } from "@/lib/transport/useRunEventStream";
import {
  CompiledMappingProposal,
  FieldMappingProposal,
  MigrationPlan,
  RunSummary,
  StudioHealthStatus,
  StudioStep,
  StudioTransport,
} from "@/types/studio";
import { Step1Connect, Step1ConnectState } from "./Step1Connect";
import { Step2MatchFields } from "./Step2MatchFields";
import { Step3CleanReview } from "./Step3CleanReview";
import { Step4TransferReport } from "./Step4TransferReport";
import { StudioHeader } from "./StudioHeader";

interface StudioWorkspaceProps {
  transport?: StudioTransport;
  healthRetryIntervalMs?: number;
  healthRetryMaxAttempts?: number;
}

const EMPTY_STEP1_STATE: Step1ConnectState = {
  sourceConn: null,
  targetConn: null,
  sourceEntities: [],
  targetEntities: [],
  targetExportFormat: "xlsx",
  selectedPairs: [],
};

interface PersistedWorkspaceSnapshot {
  currentStep: StudioStep;
  maxReachedStep: StudioStep;
  step1State: Step1ConnectState;
  runId: string;
  mappingSpec: CompiledMappingProposal["mapping_spec"];
  proposalsByEntity: Record<string, Record<string, FieldMappingProposal[]>>;
  plan: MigrationPlan | null;
  runSummary: RunSummary | null;
}

function describeConnection(
  conn: Step1ConnectState["sourceConn"],
  exportFormat: "xlsx" | "csv",
  isTarget: boolean
): string {
  if (!conn) return "Not connected";
  if (conn.protocol === "file_upload") {
    return conn.endpoint_url.replace(/^upload:\/\//, "") || "Spreadsheet";
  }
  if (conn.protocol === "file_export") {
    return `Cleaned ${exportFormat.toUpperCase()} export`;
  }
  if (conn.protocol === "sql") {
    const raw = conn.endpoint_url.trim().replace(/^['"]+|['"]+$/g, "").split("?")[0];
    if (raw.startsWith("sqlite:") || /\.(sqlite3?|db)$/i.test(raw)) {
      const parts = raw.split(/[\\/]/);
      return parts[parts.length - 1] || "SQLite database";
    }
    return "SQL Database";
  }
  if (conn.profile_template?.includes("salesforce")) return "Salesforce";
  if (conn.protocol === "odata") return "SAP / OData";
  return isTarget ? "Destination App" : "Source App";
}

export function StudioWorkspace({
  transport: injectedTransport,
  healthRetryIntervalMs = 3000,
  healthRetryMaxAttempts,
}: StudioWorkspaceProps) {
  const transport = useMemo(
    () => injectedTransport ?? new LiveEngineTransport(),
    [injectedTransport]
  );

  const [liveHealthy, setLiveHealthy] = useState<boolean | null>(null);
  const [wakingEngine, setWakingEngine] = useState(false);
  const [healthMeta, setHealthMeta] = useState<StudioHealthStatus | null>(null);

  const [passcodeLocked, setPasscodeLocked] = useState(false);
  const [authChecked, setAuthChecked] = useState(
    () => injectedTransport !== undefined
  );
  const [passcodeInput, setPasscodeInput] = useState("");
  const [passcodeError, setPasscodeError] = useState<string | null>(null);
  const [unlockingPasscode, setUnlockingPasscode] = useState(false);

  const [currentStep, setCurrentStep] = useState<StudioStep>(1);
  const [maxReachedStep, setMaxReachedStep] = useState<StudioStep>(1);

  const [step1State, setStep1State] = useState<Step1ConnectState>(EMPTY_STEP1_STATE);
  const [runId, setRunId] = useState("");
  const [mappingSpec, setMappingSpec] = useState<CompiledMappingProposal["mapping_spec"]>({
    entities: [],
  });
  const [proposalsByEntity, setProposalsByEntity] = useState<
    Record<string, Record<string, FieldMappingProposal[]>>
  >({});
  const [plan, setPlan] = useState<MigrationPlan | null>(null);
  const [runSummary, setRunSummary] = useState<RunSummary | null>(null);
  // Only entering from a transfer start can initiate a new repair proposal.
  // History, navigation and session restoration only load retained evidence.
  const [reviewAfterStart, setReviewAfterStart] = useState(false);

  const [toast, setToast] = useState<{ message: string; tone: "success" | "info" | "error" } | null>(
    null
  );
  const toastTimerRef = useRef<ReturnType<typeof setTimeout> | null>(null);
  const hydratedRef = useRef(false);

  const showToast = useCallback(
    (
      message: string,
      tone: "success" | "info" | "error" = "info",
      durationMs?: number
    ) => {
      if (toastTimerRef.current) clearTimeout(toastTimerRef.current);
      setToast({ message, tone });
      const ttl = durationMs ?? (tone === "info" || tone === "error" ? 5000 : 3500);
      toastTimerRef.current = setTimeout(() => setToast(null), ttl);
    },
    []
  );

  useEffect(() => {
    return () => {
      if (toastTimerRef.current) clearTimeout(toastTimerRef.current);
    };
  }, []);

  const storageKey = useMemo(() => {
    if (transport instanceof LiveEngineTransport) {
      return `gtadx_studio_state_${transport.sessionId}`;
    }
    return null;
  }, [transport]);

  const handleRunExpired = useCallback(() => {
    if (storageKey && typeof window !== "undefined") {
      try {
        window.sessionStorage.removeItem(storageKey);
      } catch {
        // ignore storage errors
      }
    }
    setRunId("");
    setRunSummary(null);
    setStep1State(EMPTY_STEP1_STATE);
    setMappingSpec({ entities: [] });
    setProposalsByEntity({});
    setPlan(null);
    setCurrentStep(1);
    setMaxReachedStep(1);
    showToast("Your previous session expired — start a new transfer.", "info", 6000);
  }, [storageKey, showToast]);

  const handleStreamAuthError = useCallback(() => {
    if (healthMeta?.passcode_required) {
      setPasscodeLocked(true);
    }
  }, [healthMeta]);

  const { events, wsStatus, liveProgress } = useRunEventStream(runId, transport, {
    onRunExpired: handleRunExpired,
    onAuthError: handleStreamAuthError,
  });

  const hydrateFromStorage = useCallback(
    async (isActive: () => boolean) => {
      if (!storageKey || typeof window === "undefined" || hydratedRef.current) return;
      hydratedRef.current = true;
      try {
        const raw = window.sessionStorage.getItem(storageKey);
        if (!raw) return;
        const parsed = JSON.parse(raw) as PersistedWorkspaceSnapshot;
        const conns = await transport.listConnections().catch(() => []);
        const connIds = new Set(conns.map((c) => c.conn_id));
        const srcOk =
          !parsed.step1State.sourceConn || connIds.has(parsed.step1State.sourceConn.conn_id);
        const tgtOk =
          !parsed.step1State.targetConn || connIds.has(parsed.step1State.targetConn.conn_id);

        let runOk = true;
        let liveSummary = parsed.runSummary;
        if (parsed.runId) {
          try {
            liveSummary = await transport.getRunSummary(parsed.runId);
          } catch {
            runOk = false;
          }
        }

        if (!isActive()) return;
        if (srcOk && tgtOk && runOk) {
          setStep1State(parsed.step1State);
          setRunId(parsed.runId);
          setMappingSpec(parsed.mappingSpec);
          setProposalsByEntity(parsed.proposalsByEntity);
          setPlan(parsed.plan);
          setRunSummary(liveSummary);
          setCurrentStep(parsed.currentStep);
          setMaxReachedStep(parsed.maxReachedStep);
        } else {
          window.sessionStorage.removeItem(storageKey);
          setRunId("");
          setRunSummary(null);
          setStep1State(EMPTY_STEP1_STATE);
          setMappingSpec({ entities: [] });
          setProposalsByEntity({});
          setPlan(null);
          setCurrentStep(1);
          setMaxReachedStep(1);
          showToast("Your previous session expired — start a new transfer.", "info", 6000);
        }
      } catch {
        window.sessionStorage.removeItem(storageKey);
      }
    },
    [storageKey, transport, showToast]
  );

  useEffect(() => {
    let active = true;
    const maxAttempts =
      healthRetryMaxAttempts ?? (transport instanceof LiveEngineTransport ? 15 : 1);

    const bootstrap = async () => {
      let latestHealth: StudioHealthStatus | null = null;
      for (let attempt = 1; attempt <= maxAttempts; attempt += 1) {
        if (!active) return;
        try {
          const h = await transport.checkHealth();
          if (h.ok) {
            latestHealth = h;
            break;
          }
        } catch {
          // continue retry budget
        }
        if (attempt < maxAttempts) {
          if (active) setWakingEngine(true);
          await new Promise((resolve) => setTimeout(resolve, healthRetryIntervalMs));
        }
      }

      if (!active) return;
      setWakingEngine(false);

      if (!latestHealth || !latestHealth.ok) {
        setLiveHealthy(false);
        setAuthChecked(true);
        return;
      }

      setHealthMeta(latestHealth);
      setLiveHealthy(true);

      if (latestHealth.passcode_required) {
        try {
          await transport.listConnections();
          if (active) {
            setPasscodeLocked(false);
            setAuthChecked(true);
          }
        } catch {
          if (active) {
            setPasscodeLocked(true);
            setAuthChecked(true);
          }
          return;
        }
      } else if (active) {
        setAuthChecked(true);
      }

      await hydrateFromStorage(() => active);
    };

    void bootstrap();
    return () => {
      active = false;
    };
  }, [
    transport,
    healthRetryIntervalMs,
    healthRetryMaxAttempts,
    hydrateFromStorage,
  ]);

  useEffect(() => {
    if (!storageKey || typeof window === "undefined") return;
    if (!liveHealthy || passcodeLocked) return;
    if (!step1State.sourceConn && !runId) return;
    try {
      const snapshot: PersistedWorkspaceSnapshot = {
        currentStep,
        maxReachedStep,
        step1State,
        runId,
        mappingSpec,
        proposalsByEntity,
        plan,
        runSummary,
      };
      window.sessionStorage.setItem(storageKey, JSON.stringify(snapshot));
    } catch {
      // ignore storage quota errors
    }
  }, [
    storageKey,
    liveHealthy,
    passcodeLocked,
    currentStep,
    maxReachedStep,
    step1State,
    runId,
    mappingSpec,
    proposalsByEntity,
    plan,
    runSummary,
  ]);

  const handleUnlockPasscode = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!passcodeInput.trim()) {
      setPasscodeError("Please enter the workspace passcode.");
      return;
    }
    setUnlockingPasscode(true);
    setPasscodeError(null);
    try {
      if (typeof transport.verifyPasscode === "function") {
        await transport.verifyPasscode(passcodeInput);
      }
      setPasscodeLocked(false);
      setPasscodeInput("");
      showToast("Workspace unlocked.", "success");
      await hydrateFromStorage(() => true);
    } catch (err) {
      setPasscodeError(
        err instanceof Error ? err.message : "Could not verify workspace passcode."
      );
    } finally {
      setUnlockingPasscode(false);
    }
  };

  const handleResetDownstream = useCallback(() => {
    setMaxReachedStep(1);
    setRunId("");
    setRunSummary(null);
    setMappingSpec({ entities: [] });
    setProposalsByEntity({});
    setPlan(null);
    if (storageKey && typeof window !== "undefined") {
      window.sessionStorage.removeItem(storageKey);
    }
  }, [storageKey]);

  const handleStartNewTransfer = useCallback(() => {
    setStep1State(EMPTY_STEP1_STATE);
    setCurrentStep(1);
    handleResetDownstream();
  }, [handleResetDownstream]);

  const advanceToStep = (next: StudioStep) => {
    setCurrentStep(next);
    setMaxReachedStep((prev) => (next > prev ? next : prev));
  };

  return (
    <div className="min-h-screen flex flex-col bg-gt-canvas text-gt-ink">
      <StudioHeader
        currentStep={currentStep}
        maxReachedStep={maxReachedStep}
        onSelectStep={(step) => {
          setReviewAfterStart(false);
          setCurrentStep(step);
        }}
        liveHealthy={liveHealthy}
        wakingEngine={wakingEngine}
      />

      {!authChecked ? (
        <main className="flex-1 flex items-center justify-center px-6 py-12">
          <div className="flex items-center gap-2.5 text-sm text-gt-slate">
            <Loader2 className="w-4 h-4 animate-spin text-gt-purple" strokeWidth={1.5} />
            <span>Connecting to workspace...</span>
          </div>
        </main>
      ) : passcodeLocked ? (
        <main className="flex-1 flex items-center justify-center px-6 py-12">
          <div
            data-testid="passcode-unlock-card"
            className="max-w-md w-full bg-white border border-gt-border rounded-lg p-8 space-y-5"
          >
            <div className="flex items-center gap-3">
              <div className="w-10 h-10 rounded-md bg-gt-purple/10 border border-gt-purple/20 text-gt-purple flex items-center justify-center shrink-0">
                <Lock className="w-5 h-5" strokeWidth={1.5} />
              </div>
              <div>
                <p className="text-[11px] font-semibold uppercase tracking-wide text-gt-purple">
                  Grant Thornton Bharat LLP
                </p>
                <h1 className="text-lg font-semibold text-gt-ink">Enter Workspace Passcode</h1>
              </div>
            </div>

            <p className="text-xs text-gt-slate leading-relaxed">
              This shared preview workspace requires an access passcode. Enter the passcode provided
              by your team to continue.
            </p>

            <form onSubmit={(e) => void handleUnlockPasscode(e)} className="space-y-4">
              <div>
                <label
                  htmlFor="gt-passcode-input"
                  className="block text-xs font-medium text-gt-slate mb-1"
                >
                  Workspace Passcode
                </label>
                <input
                  id="gt-passcode-input"
                  type="password"
                  autoComplete="off"
                  value={passcodeInput}
                  onChange={(e) => setPasscodeInput(e.target.value)}
                  data-testid="passcode-input"
                  placeholder="Enter access passcode"
                  className="w-full border border-gt-border rounded-md px-3 py-2 text-sm text-gt-ink bg-white focus:outline-none focus:border-gt-purple"
                />
              </div>

              {passcodeError && (
                <div
                  data-testid="passcode-error"
                  className="text-xs text-gt-coral bg-red-50/70 border border-gt-coral/50 rounded-md px-3 py-2"
                >
                  {passcodeError}
                </div>
              )}

              <button
                type="submit"
                disabled={unlockingPasscode}
                data-testid="passcode-submit-btn"
                className="w-full py-2.5 rounded-md bg-gt-purple hover:bg-gt-purpleDark text-white text-sm font-semibold inline-flex items-center justify-center gap-2 disabled:opacity-50"
              >
                {unlockingPasscode && <Loader2 className="w-4 h-4 animate-spin" strokeWidth={1.5} />}
                <span>{unlockingPasscode ? "Verifying..." : "Unlock Studio"}</span>
              </button>
            </form>
          </div>
        </main>
      ) : (
        <main className="flex-1 flex flex-col w-full max-w-[1600px] mx-auto px-6 lg:px-10 xl:px-12 pt-8 pb-0 gap-6">
          {currentStep >= 2 && step1State.sourceConn && step1State.targetConn && (
            <div
              data-testid="transfer-context-strip"
              className="bg-white border border-gt-border rounded-md px-4 py-2.5 flex flex-wrap items-center justify-between gap-3 text-xs"
            >
              <div className="flex flex-wrap items-center gap-2 text-gt-ink font-medium">
                <span>
                  {describeConnection(step1State.sourceConn, step1State.targetExportFormat, false)}
                </span>
                <ArrowRight className="w-3.5 h-3.5 text-gt-teal shrink-0" strokeWidth={1.75} />
                <span>
                  {describeConnection(step1State.targetConn, step1State.targetExportFormat, true)}
                </span>
                {(() => {
                  const activeEntityNames =
                    mappingSpec && mappingSpec.entities.length > 0
                      ? mappingSpec.entities.map((em) => em.source_entity)
                      : step1State.selectedPairs.map((p) => p.sourceEntity);
                  if (activeEntityNames.length === 0) return null;
                  const selectedRowTotal = step1State.sourceEntities
                    .filter((se) => activeEntityNames.includes(se.name))
                    .reduce(
                      (sum, se) => sum + (typeof se.row_count === "number" ? se.row_count : 0),
                      0
                    );
                  return (
                    <>
                      <span className="text-gt-border">•</span>
                      <span className="text-gt-slate font-normal">
                        {activeEntityNames.length === 1
                          ? activeEntityNames[0]
                          : `${activeEntityNames.length} tables`}
                      </span>
                      {selectedRowTotal > 0 && (
                        <>
                          <span className="text-gt-border">•</span>
                          <span className="text-gt-slate font-normal">
                            {selectedRowTotal.toLocaleString()} rows
                          </span>
                        </>
                      )}
                    </>
                  );
                })()}
              </div>
              <button
                type="button"
                onClick={() => setCurrentStep(1)}
                className="text-gt-purple font-medium hover:underline"
              >
                Change connections
              </button>
            </div>
          )}

          <div key={currentStep} className="gt-step-enter flex-1 flex flex-col">
            {currentStep === 1 && (
              <Step1Connect
                transport={transport}
                initialState={step1State}
                privateNetworkAllowed={healthMeta?.private_network_allowed ?? true}
                maxUploadMb={healthMeta?.max_upload_mb ?? 50}
                onConnectionReset={handleResetDownstream}
                onToast={showToast}
                onCompleteStep1={({
                  state,
                  runResult,
                  mappingSpec: nextSpec,
                  proposalsByEntity: props,
                }) => {
                  setStep1State(state);
                  setRunId(runResult.run_id);
                  setMappingSpec(nextSpec);
                  setProposalsByEntity(props);
                  setPlan(runResult.plan ?? null);
                  advanceToStep(2);
                }}
              />
            )}

            {currentStep === 2 && step1State.sourceConn && step1State.targetConn && (
              <Step2MatchFields
                transport={transport}
                runId={runId}
                sourceConnId={step1State.sourceConn.conn_id}
                targetConnId={step1State.targetConn.conn_id}
                sourceProtocol={step1State.sourceConn.protocol}
                targetProtocol={step1State.targetConn.protocol}
                targetProfileTemplate={step1State.targetConn.profile_template}
                initialMappingSpec={mappingSpec}
                proposalsByEntity={proposalsByEntity}
                initialPlan={plan}
                events={events}
                liveProgress={liveProgress}
                onBack={() => setCurrentStep(1)}
                onToast={showToast}
                onCompleteStep2={({ mappingSpec: updatedSpec, runSummary: summary }) => {
                  setMappingSpec(updatedSpec);
                  setRunSummary(summary);
                  advanceToStep(3);
                }}
              />
            )}

            {currentStep === 3 && step1State.sourceConn && (
              <Step3CleanReview
                transport={transport}
                runId={runId}
                sourceConnId={step1State.sourceConn.conn_id}
                entityNames={mappingSpec.entities.map((e) => e.source_entity)}
                aiEnabled={Boolean(healthMeta?.ai_enabled)}
                onBack={() => setCurrentStep(2)}
                onFixInStep2={() => setCurrentStep(2)}
                onToast={showToast}
                onCompleteStep3={(summary, started) => {
                  setRunSummary(summary);
                  setReviewAfterStart(started);
                  advanceToStep(4);
                }}
              />
            )}

            {currentStep === 4 && step1State.targetConn && (
              <Step4TransferReport
                transport={transport}
                runId={runId}
                targetConnId={step1State.targetConn.conn_id}
                targetProtocol={step1State.targetConn.protocol}
                targetExportFormat={step1State.targetExportFormat}
                events={events}
                wsStatus={wsStatus}
                liveProgress={liveProgress}
                initialRunSummary={runSummary}
                reviewAfterStart={reviewAfterStart}
                aiEnabled={Boolean(healthMeta?.ai_enabled)}
                onStartNewTransfer={handleStartNewTransfer}
                onEditMappings={() => setCurrentStep(2)}
                onBack={() => setCurrentStep(3)}
                onToast={showToast}
                onRunSummaryChange={setRunSummary}
              />
            )}
          </div>
        </main>
      )}

      {toast && (
        <div
          role="status"
          data-testid="studio-toast"
          className="fixed bottom-24 right-6 z-50 bg-gt-purpleDark text-white px-4 py-2.5 rounded-lg border border-white/15 flex items-center gap-2.5 text-xs shadow-lg"
        >
          {toast.tone === "success" ? (
            <CheckCircle2 className="w-4 h-4 text-gt-teal shrink-0" strokeWidth={1.75} />
          ) : toast.tone === "error" ? (
            <AlertCircle className="w-4 h-4 text-gt-coral shrink-0" strokeWidth={1.75} />
          ) : (
            <Info className="w-4 h-4 text-white/80 shrink-0" strokeWidth={1.75} />
          )}
          <span>{toast.message}</span>
          <button
            type="button"
            onClick={() => setToast(null)}
            aria-label="Dismiss message"
            className="text-white/70 hover:text-white ml-1"
          >
            <X className="w-3.5 h-3.5" strokeWidth={1.5} />
          </button>
        </div>
      )}
    </div>
  );
}
