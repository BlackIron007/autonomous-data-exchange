"use client";

import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { ArrowRight, CheckCircle2, Info, X } from "lucide-react";
import { LiveEngineTransport } from "@/lib/transport/liveClient";
import { useRunEventStream } from "@/lib/transport/useRunEventStream";
import {
  CompiledMappingProposal,
  FieldMappingProposal,
  MigrationPlan,
  RunSummary,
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
}

const EMPTY_STEP1_STATE: Step1ConnectState = {
  sourceConn: null,
  targetConn: null,
  sourceEntities: [],
  targetEntities: [],
  targetExportFormat: "xlsx",
  selectedPairs: [],
};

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

export function StudioWorkspace({ transport: injectedTransport }: StudioWorkspaceProps) {
  const transport = useMemo(
    () => injectedTransport ?? new LiveEngineTransport(),
    [injectedTransport]
  );

  const [liveHealthy, setLiveHealthy] = useState<boolean | null>(null);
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

  const [toast, setToast] = useState<{ message: string; tone: "success" | "info" | "error" } | null>(
    null
  );
  const toastTimerRef = useRef<ReturnType<typeof setTimeout> | null>(null);
  const showToast = useCallback(
    (message: string, tone: "success" | "info" | "error" = "info") => {
      if (toastTimerRef.current) clearTimeout(toastTimerRef.current);
      setToast({ message, tone });
      toastTimerRef.current = setTimeout(() => setToast(null), 3000);
    },
    []
  );

  useEffect(() => {
    return () => {
      if (toastTimerRef.current) clearTimeout(toastTimerRef.current);
    };
  }, []);

  const { events, wsStatus } = useRunEventStream(runId, transport);

  useEffect(() => {
    let active = true;
    void transport
      .checkHealth()
      .then((h) => {
        if (active) setLiveHealthy(h.ok);
      })
      .catch(() => {
        if (active) setLiveHealthy(false);
      });
    return () => {
      active = false;
    };
  }, [transport]);

  const advanceToStep = (next: StudioStep) => {
    setCurrentStep(next);
    setMaxReachedStep((prev) => (next > prev ? next : prev));
  };

  return (
    <div className="min-h-screen flex flex-col bg-gt-canvas text-gt-ink">
      <StudioHeader
        currentStep={currentStep}
        maxReachedStep={maxReachedStep}
        onSelectStep={setCurrentStep}
        liveHealthy={liveHealthy}
      />

      <main className="flex-1 w-full max-w-7xl mx-auto px-6 lg:px-10 py-8 space-y-6">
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
              {step1State.selectedPairs.length > 0 && (
                <>
                  <span className="text-gt-border">•</span>
                  <span className="text-gt-slate font-normal">
                    {step1State.selectedPairs.length === 1
                      ? step1State.selectedPairs[0].sourceEntity
                      : `${step1State.selectedPairs.length} tables`}
                  </span>
                </>
              )}
              {(() => {
                const selectedRowTotal = step1State.sourceEntities
                  .filter((se) =>
                    step1State.selectedPairs.some((p) => p.sourceEntity === se.name)
                  )
                  .reduce((sum, se) => sum + (typeof se.row_count === "number" ? se.row_count : 0), 0);
                if (selectedRowTotal <= 0) return null;
                return (
                  <>
                    <span className="text-gt-border">•</span>
                    <span className="text-gt-slate font-normal">
                      {selectedRowTotal.toLocaleString()} rows
                    </span>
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

        <div key={currentStep} className="gt-step-enter">
          {currentStep === 1 && (
            <Step1Connect
              transport={transport}
              initialState={step1State}
              onToast={showToast}
              onCompleteStep1={({ state, runResult, mappingSpec: nextSpec, proposalsByEntity: props }) => {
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
              onBack={() => setCurrentStep(2)}
              onToast={showToast}
              onCompleteStep3={(summary) => {
                setRunSummary(summary);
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
              initialRunSummary={runSummary}
              onBack={() => setCurrentStep(3)}
              onToast={showToast}
              onRunSummaryChange={setRunSummary}
            />
          )}
        </div>
      </main>

      {toast && (
        <div
          role="status"
          data-testid="studio-toast"
          className="fixed bottom-5 right-5 z-50 bg-gt-purpleDark text-white px-4 py-2.5 rounded-lg border border-white/15 flex items-center gap-2.5 text-xs shadow-lg"
        >
          {toast.tone === "success" ? (
            <CheckCircle2 className="w-4 h-4 text-gt-teal shrink-0" strokeWidth={1.75} />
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
