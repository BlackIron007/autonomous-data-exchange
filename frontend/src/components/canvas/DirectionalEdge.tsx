"use client";

import { BaseEdge, EdgeLabelRenderer, EdgeProps, getBezierPath } from "@xyflow/react";

export interface DirectionalEdgeData extends Record<string, unknown> {
  color: string;
  label: string;
}

export function DirectionalEdge({
  id,
  sourceX,
  sourceY,
  targetX,
  targetY,
  sourcePosition,
  targetPosition,
  data,
}: EdgeProps) {
  const [edgePath, labelX, labelY] = getBezierPath({
    sourceX,
    sourceY,
    sourcePosition,
    targetX,
    targetY,
    targetPosition,
  });
  const edgeData = (data as DirectionalEdgeData | undefined) ?? {
    color: "#00a4b3",
    label: "Flow",
  };

  return (
    <>
      <BaseEdge
        id={id}
        path={edgePath}
        className="gt-animated-edge"
        style={{ stroke: edgeData.color, strokeWidth: 2 }}
      />
      <EdgeLabelRenderer>
        <div
          style={{
            position: "absolute",
            transform: `translate(-50%, -50%) translate(${labelX}px,${labelY}px)`,
            pointerEvents: "none",
          }}
          className="z-10 px-2 py-0.5 rounded bg-white border border-gt-border text-[10px] font-mono text-gt-ink whitespace-nowrap"
        >
          <span
            className="inline-block w-1.5 h-1.5 rounded-full mr-1.5 align-middle"
            style={{ backgroundColor: edgeData.color }}
          />
          {edgeData.label}
        </div>
      </EdgeLabelRenderer>
    </>
  );
}

export const directionalEdgeTypes = {
  directional: DirectionalEdge,
};
