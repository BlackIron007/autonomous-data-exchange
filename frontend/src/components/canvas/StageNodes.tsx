"use client";

import { Handle, Position } from "@xyflow/react";
import {
  Activity,
  Database,
  GitBranch,
  Layers,
  ShieldCheck,
} from "lucide-react";

export interface StageNodeData extends Record<string, unknown> {
  stageNum: string;
  title: string;
  subtitle: string;
  metricLabel: string;
  metricValue: string;
  badgeText: string;
  accentColor: string;
  kind: "source" | "hygiene" | "scc" | "target";
  onOpen: () => void;
}

function StageCard({ data }: { data: StageNodeData }) {
  const Icon =
    data.kind === "source"
      ? Database
      : data.kind === "hygiene"
        ? Layers
        : data.kind === "scc"
          ? GitBranch
          : Activity;

  return (
    <div
      onClick={data.onOpen}
      data-testid={`canvas-node-${data.kind}`}
      className="w-[248px] bg-white border border-gt-border hover:border-gt-purple rounded-lg p-3.5 cursor-pointer transition-colors"
      style={{ borderTopWidth: "3px", borderTopColor: data.accentColor }}
    >
      <Handle type="target" position={Position.Left} className="!w-2 !h-2 !bg-gt-purple !border-white" />

      <div className="flex items-start justify-between gap-2">
        <div className="flex items-center gap-2 min-w-0">
          <div className="w-7 h-7 rounded-md bg-gt-canvas border border-gt-border flex items-center justify-center shrink-0">
            <Icon className="w-4 h-4 text-gt-purple" strokeWidth={1.5} />
          </div>
          <div className="min-w-0">
            <div className="text-[10px] font-mono uppercase tracking-wider text-gt-slate">
              Stage {data.stageNum}
            </div>
            <div className="text-xs font-semibold text-gt-ink truncate">{data.title}</div>
          </div>
        </div>
        <ShieldCheck className="w-3.5 h-3.5 text-gt-teal shrink-0" strokeWidth={1.5} />
      </div>

      <p className="text-[11px] text-gt-slate mt-2 line-clamp-2">{data.subtitle}</p>

      <div className="mt-3 pt-2.5 border-t border-gt-border flex items-center justify-between text-[11px]">
        <span className="text-gt-slate">{data.metricLabel}</span>
        <span className="font-mono font-semibold text-gt-ink">{data.metricValue}</span>
      </div>

      <div className="mt-2">
        <span
          className="inline-block text-[10px] font-mono px-2 py-0.5 rounded bg-gt-canvas border border-gt-border text-gt-purpleDark"
        >
          {data.badgeText}
        </span>
      </div>

      <Handle type="source" position={Position.Right} className="!w-2 !h-2 !bg-gt-teal !border-white" />
    </div>
  );
}

export const stageNodeTypes = {
  sourceEndpoint: StageCard,
  hygieneSurvivorship: StageCard,
  tarjanCycleBreaker: StageCard,
  targetEndpoint: StageCard,
};
