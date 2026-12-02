"use client";

import { useMemo } from "react";
import {
  Background,
  BackgroundVariant,
  Controls,
  Edge,
  Node,
  ReactFlow,
} from "@xyflow/react";
import { directionalEdgeTypes } from "@/components/canvas/DirectionalEdge";
import { StageNodeData, stageNodeTypes } from "@/components/canvas/StageNodes";
import { DrawerTab, RunState, RunSummary } from "@/types/studio";

interface PipelineCanvasProps {
  runState: RunState;
  runSummary: RunSummary | null;
  sourceConnLabel: string;
  targetConnLabel: string;
  sourceEntityCount: number;
  targetEntityCount: number;
  onSelectDrawer: (tab: DrawerTab) => void;
}

export function PipelineCanvas({
  runState,
  runSummary,
  sourceConnLabel,
  targetConnLabel,
  sourceEntityCount,
  targetEntityCount,
  onSelectDrawer,
}: PipelineCanvasProps) {
  const isQuarantined = runState === "QUARANTINE_REVIEW";
  const isCompleted = runState === "COMPLETED";
  const isPausedGate = runState.startsWith("AWAITING_");

  const nodes = useMemo<Node<StageNodeData>[]>(
    () => [
      {
        id: "source",
        type: "sourceEndpoint",
        position: { x: 20, y: 195 },
        data: {
          stageNum: "01",
          title: sourceConnLabel,
          subtitle: "SQLAlchemy / OpenAPI / OData / GraphQL / MCP Introspection",
          metricLabel: "Discovered Objects",
          metricValue: String(sourceEntityCount),
          badgeText: "Canonical Schema IR",
          accentColor: "#00a4b3",
          kind: "source",
          onOpen: () => onSelectDrawer("connect"),
        },
      },
      {
        id: "scc",
        type: "tarjanCycleBreaker",
        position: { x: 470, y: 65 },
        data: {
          stageNum: "02",
          title: "AI Mapper & Tarjan SCC",
          subtitle: "Breaks Department__c <-> Employee__c circular FK via 2-phase PATCH",
          metricLabel: "LLM Runtime Tokens",
          metricValue: "0 tokens",
          badgeText: "SCC Wave 1 + Phase 2",
          accentColor: "#a06dff",
          kind: "scc",
          onOpen: () => onSelectDrawer("schema"),
        },
      },
      {
        id: "hygiene",
        type: "hygieneSurvivorship",
        position: { x: 470, y: 325 },
        data: {
          stageNum: "03",
          title: "DuckDB Hygiene & Guard",
          subtitle: "Jaro-Winkler Golden Record survivorship + Legacy_Sequence__c guard",
          metricLabel: "Crosswalk Merged",
          metricValue: "EMP-10, EMP-20 -> 1",
          badgeText: "Blast-Radius Risk: 74",
          accentColor: "#ffc23d",
          kind: "hygiene",
          onOpen: () => onSelectDrawer("preflight"),
        },
      },
      {
        id: "target",
        type: "targetEndpoint",
        position: { x: 920, y: 195 },
        data: {
          stageNum: "04",
          title: targetConnLabel,
          subtitle: "BulkDispatcher + Quarantine Self-Healer + WAL Parity Reconciler",
          metricLabel: "Succeeded / Quarantined",
          metricValue: `${runSummary?.record_counts.SUCCEEDED ?? 0} / ${
            (runSummary?.record_counts.QUARANTINED ?? 0) +
            (runSummary?.record_counts.BLOCKED_ON_PARENT ?? 0)
          }`,
          badgeText: isCompleted
            ? "100% Parity Verified"
            : isQuarantined
              ? "Quarantine Hold"
              : runState,
          accentColor: isQuarantined ? "#ff5149" : isCompleted ? "#00a4b3" : "#4f2d7f",
          kind: "target",
          onOpen: () => onSelectDrawer("cutover"),
        },
      },
    ],
    [
      isCompleted,
      isQuarantined,
      onSelectDrawer,
      runState,
      runSummary,
      sourceConnLabel,
      sourceEntityCount,
      targetConnLabel,
    ]
  );

  const edges = useMemo<Edge[]>(
    () => [
      {
        id: "e-src-scc",
        source: "source",
        target: "scc",
        type: "directional",
        data: { color: "#a06dff", label: "Metadata-Only AI Map" },
      },
      {
        id: "e-src-hygiene",
        source: "source",
        target: "hygiene",
        type: "directional",
        data: { color: "#00a4b3", label: "Arrow Columnar Batch" },
      },
      {
        id: "e-scc-target",
        source: "scc",
        target: "target",
        type: "directional",
        data: {
          color: isQuarantined ? "#ff5149" : isPausedGate ? "#ffc23d" : "#00a4b3",
          label: isQuarantined ? "Cycle + Quarantine Hold" : "Cycle-Broken Waves",
        },
      },
      {
        id: "e-hygiene-target",
        source: "hygiene",
        target: "target",
        type: "directional",
        data: {
          color: isPausedGate ? "#ffc23d" : "#00a4b3",
          label: isPausedGate ? "HITL Gate Hold" : "Sorted Parent-ID Load",
        },
      },
    ],
    [isPausedGate, isQuarantined]
  );

  // targetEntityCount retained for future quick-stat overlays
  void targetEntityCount;

  return (
    <div className="w-full h-full bg-gt-canvas" data-testid="pipeline-canvas">
      <ReactFlow
        nodes={nodes}
        edges={edges}
        nodeTypes={stageNodeTypes}
        edgeTypes={directionalEdgeTypes}
        fitView
        fitViewOptions={{ padding: 0.28 }}
        proOptions={{ hideAttribution: true }}
      >
        <Background
          variant={BackgroundVariant.Dots}
          gap={20}
          size={1}
          color="#e0dcd7"
        />
        <Controls className="!bg-white !border !border-gt-border !shadow-none" />
      </ReactFlow>
    </div>
  );
}
