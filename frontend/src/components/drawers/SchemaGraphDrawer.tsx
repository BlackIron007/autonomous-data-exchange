"use client";

import { useEffect, useState } from "react";
import {
  AlertCircle,
  ArrowRight,
  GitBranch,
  Search,
  Sparkles,
} from "lucide-react";
import { DrawerShell } from "@/components/drawers/DrawerShell";
import {
  CompiledMappingProposal,
  FieldMappingProposal,
  MigrationPlan,
  StudioTransport,
} from "@/types/studio";

interface SchemaGraphDrawerProps {
  transport: StudioTransport;
  runId: string;
  onClose: () => void;
}

export function SchemaGraphDrawer({ transport, runId, onClose }: SchemaGraphDrawerProps) {
  const [compiled, setCompiled] = useState<CompiledMappingProposal | null>(null);
  const [plan, setPlan] = useState<MigrationPlan | null>(null);
  const [fieldFilter, setFieldFilter] = useState("");
  const [picklistEdits, setPicklistEdits] = useState<Record<string, string>>({});

  useEffect(() => {
    let active = true;
    if (!runId) {
      setCompiled(null);
      setPlan(null);
      return;
    }
    void Promise.all([
      transport
        .compileMapping({
          source_conn_id: "src_legacy_sap_sql",
          source_entity: "Departments",
          target_conn_id: "tgt_salesforce_odata",
          target_entity: "Department__c",
        })
        .catch(() => null),
      transport.getGateArtifact(runId, "schema_approval").catch(() => null),
    ]).then(([comp, gate]) => {
      if (!active) return;
      setCompiled(comp);
      const p = (gate?.payload?.plan as MigrationPlan | undefined) ?? null;
      setPlan(p);
    });
    return () => {
      active = false;
    };
  }, [transport, runId]);

  const proposals: FieldMappingProposal[] = compiled
    ? Object.values(compiled.field_proposals).flat()
    : [];
  const q = fieldFilter.trim().toLowerCase();
  const visibleProposals = q
    ? proposals.filter(
        (p) =>
          p.source_field.toLowerCase().includes(q) ||
          p.target_field.toLowerCase().includes(q) ||
          p.rationale.toLowerCase().includes(q)
      )
    : proposals;

  return (
    <DrawerShell
      stageNum="02"
      title="AI Schema Mapper & Tarjan SCC Cycle Breaker"
      subtitle="Compile-once metadata-only field/picklist proposals ($0.00 runtime LLM cost) and dependency waves"
      onClose={onClose}
      wide
    >
      {/* Visual 3-Step Tarjan SCC Cycle Breaker */}
      <section className="border border-gt-border rounded-lg p-4 bg-gt-canvas/60 space-y-3">
        <div className="flex items-center justify-between">
          <h3 className="text-xs font-semibold uppercase tracking-wider text-gt-slate flex items-center gap-1.5">
            <GitBranch className="w-3.5 h-3.5 text-gt-purple" strokeWidth={1.5} />
            <span>Tarjan SCC Circular Dependency Plan</span>
          </h3>
          <span className="text-[11px] font-mono px-2 py-0.5 rounded bg-white border border-gt-border text-gt-purple">
            {plan?.sccs.length ? `Cycle: ${plan.sccs[0].join(" <-> ")}` : "Acyclic DAG"}
          </span>
        </div>

        <div className="grid grid-cols-1 sm:grid-cols-3 gap-2.5">
          {(plan?.phases ?? []).map((phase) => (
            <div
              key={phase.phase_index}
              className="bg-white border border-gt-border rounded-md p-2.5 text-xs"
            >
              <div className="text-[10px] font-mono uppercase text-gt-teal font-semibold">
                {phase.mode === "insert"
                  ? `Wave ${phase.phase_index + 1} Insert`
                  : phase.mode === "atomic_graph"
                    ? "Atomic Composite Graph"
                    : "Phase 2 Micro-PATCH"}
              </div>
              <div className="font-mono font-semibold text-gt-ink mt-1">{phase.entity}</div>
              <div className="text-[11px] text-gt-slate mt-1">
                {phase.deferred_fk_fields.length > 0
                  ? `${phase.mode === "insert" ? "Deferred NULL" : "Back-populate"}: ${phase.deferred_fk_fields.join(", ")}`
                  : "Parent FK resolved from key_map"}
              </div>
            </div>
          ))}
        </div>

        {plan?.blocking_warnings && plan.blocking_warnings.length > 0 && (
          <div className="p-2.5 rounded border border-gt-coral bg-red-50 text-xs text-gt-ink flex items-start gap-2">
            <AlertCircle className="w-4 h-4 text-gt-coral shrink-0 mt-0.5" strokeWidth={1.5} />
            <div>{plan.blocking_warnings.join(" | ")}</div>
          </div>
        )}
      </section>

      {/* Field Mapping Matrix + Picklist Editor */}
      <section className="space-y-3">
        <div className="flex items-center justify-between gap-2">
          <h3 className="text-xs font-semibold uppercase tracking-wider text-gt-slate flex items-center gap-1.5">
            <Sparkles className="w-3.5 h-3.5 text-gt-purpleBright" strokeWidth={1.5} />
            <span>Field & Picklist Mapping Matrix ({visibleProposals.length})</span>
          </h3>
          <div className="flex items-center gap-1.5 border border-gt-border rounded px-2.5 py-1 bg-white">
            <Search className="w-3.5 h-3.5 text-gt-slate" strokeWidth={1.5} />
            <input
              value={fieldFilter}
              onChange={(e) => setFieldFilter(e.target.value)}
              placeholder="Filter 500+ fields..."
              className="text-xs focus:outline-none w-40"
            />
          </div>
        </div>

        <div className="border border-gt-border rounded-lg overflow-hidden divide-y divide-gt-border">
          {visibleProposals.map((item) => (
            <div key={`${item.source_field}-${item.target_field}`} className="p-3 bg-white space-y-2">
              <div className="flex items-center justify-between gap-2">
                <div className="flex items-center gap-2 font-mono text-xs font-semibold text-gt-ink">
                  <span>{item.source_field}</span>
                  <ArrowRight className="w-3.5 h-3.5 text-gt-teal" strokeWidth={1.5} />
                  <span className="text-gt-purple">{item.target_field}</span>
                </div>
                <div className="flex items-center gap-2">
                  {item.needs_review && (
                    <span className="text-[10px] font-semibold px-2 py-0.5 rounded bg-amber-50 border border-gt-amber text-amber-800">
                      HITL Review
                    </span>
                  )}
                  <span className="text-[11px] font-mono px-2 py-0.5 rounded bg-gt-canvas border border-gt-border text-gt-ink">
                    {(item.confidence * 100).toFixed(0)}% conf
                  </span>
                </div>
              </div>

              <div className="text-[11px] text-gt-slate">{item.rationale}</div>

              {item.transform_sql && (
                <div className="text-[11px] font-mono bg-gt-canvas border border-gt-border rounded px-2 py-1 text-gt-purpleDark">
                  DuckDB SQL: {item.transform_sql}
                </div>
              )}

              {item.picklist_maps.length > 0 && (
                <div className="grid grid-cols-1 sm:grid-cols-2 gap-1.5 pt-1">
                  {item.picklist_maps.map((pm) => {
                    const key = `${item.target_field}:${pm.source_value}`;
                    return (
                      <div
                        key={key}
                        className="flex items-center justify-between gap-2 bg-gt-canvas border border-gt-border rounded px-2 py-1 text-[11px]"
                      >
                        <span className="font-mono text-gt-slate truncate">
                          {pm.source_value}
                        </span>
                        <input
                          value={picklistEdits[key] ?? pm.target_value}
                          onChange={(e) =>
                            setPicklistEdits((prev) => ({ ...prev, [key]: e.target.value }))
                          }
                          aria-label={`Target picklist value for ${pm.source_value}`}
                          className="w-20 border border-gt-border rounded px-1.5 py-0.5 font-mono text-xs bg-white text-right"
                        />
                      </div>
                    );
                  })}
                </div>
              )}
            </div>
          ))}
        </div>
      </section>
    </DrawerShell>
  );
}
