"use client";

import { useEffect, useMemo, useState } from "react";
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

      <main className="flex-1 w-full max-w-6xl mx-auto px-6 py-8">
        {currentStep === 1 && (
          <Step1Connect
            transport={transport}
            initialState={step1State}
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
            initialMappingSpec={mappingSpec}
            proposalsByEntity={proposalsByEntity}
            initialPlan={plan}
            onBack={() => setCurrentStep(1)}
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
            onRunSummaryChange={setRunSummary}
          />
        )}
      </main>
    </div>
  );
}
