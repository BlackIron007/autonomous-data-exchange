"use client";

import { useCallback, useEffect, useState } from "react";
import {
  AlertCircle,
  ArrowLeftRight,
  ArrowRight,
  Download,
  Eye,
  GitBranch,
  Plus,
  Redo2,
  Save,
  Search,
  Sparkles,
  Trash2,
  Undo2,
  Upload,
} from "lucide-react";
import { DrawerShell } from "@/components/drawers/DrawerShell";
import { SchemaCustomizerPanel } from "@/components/drawers/mapping/SchemaCustomizerPanel";
import { XRayPreviewTab } from "@/components/drawers/mapping/XRayPreviewTab";
import { ForensicsPanel } from "@/components/drawers/shared/ForensicsPanel";
import {
  ConnectionSummary,
  EditableFieldMapping,
  EntitySchema,
  MappingKind,
  MigrationPlan,
  StudioTransport,
} from "@/types/studio";

interface SchemaGraphDrawerProps {
  transport: StudioTransport;
  runId: string;
  connections?: ConnectionSummary[];
  onSchemaOrMappingSaved?: () => Promise<void> | void;
  onClose: () => void;
}

type WorkbenchTab = "matrix" | "customizer" | "xray";

const MAPPING_KINDS: Array<{ value: MappingKind; label: string }> = [
  { value: "direct", label: "Direct 1:1" },
  { value: "merge", label: "Multi-Col Merge (N:1)" },
  { value: "split", label: "Column Split (1:N)" },
  { value: "constant", label: "Static Constant" },
  { value: "sql_expr", label: "DuckDB SQL Expr" },
  { value: "picklist", label: "Picklist Map" },
];

export function SchemaGraphDrawer({
  transport,
  runId,
  connections = [],
  onSchemaOrMappingSaved,
  onClose,
}: SchemaGraphDrawerProps) {
  const [activeTab, setActiveTab] = useState<WorkbenchTab>("matrix");
  const [sourceConnId, setSourceConnId] = useState(
    connections[0]?.conn_id ?? "src_legacy_sap_sql"
  );
  const [targetConnId, setTargetConnId] = useState(
    connections[1]?.conn_id ?? "tgt_salesforce_odata"
  );
  const [sourceEntities, setSourceEntities] = useState<string[]>([]);
  const [targetEntities, setTargetEntities] = useState<string[]>([]);
  const [sourceEntityName, setSourceEntityName] = useState("Departments");
  const [targetEntityName, setTargetEntityName] = useState("Department__c");
  const [sourceSchema, setSourceSchema] = useState<EntitySchema | null>(null);
  const [targetSchema, setTargetSchema] = useState<EntitySchema | null>(null);

  const [plan, setPlan] = useState<MigrationPlan | null>(null);
  const [history, setHistory] = useState<EditableFieldMapping[][]>([[]]);
  const [historyIdx, setHistoryIdx] = useState(0);
  const [fieldFilter, setFieldFilter] = useState("");
  const [showImportBox, setShowImportBox] = useState(false);
  const [importJsonText, setImportJsonText] = useState("");
  const [statusMsg, setStatusMsg] = useState<string | null>(null);
  const [saving, setSaving] = useState(false);

  const mappings = history[historyIdx] ?? [];

  const pushHistory = useCallback((nextRows: EditableFieldMapping[]) => {
    setHistory((prev) => {
      const sliced = prev.slice(0, historyIdx + 1);
      const bounded = [...sliced, nextRows].slice(-50);
      setHistoryIdx(bounded.length - 1);
      return bounded;
    });
  }, [historyIdx]);

  useEffect(() => {
    if (connections.length >= 1) {
      setSourceConnId((prev) =>
        connections.some((c) => c.conn_id === prev) ? prev : connections[0].conn_id
      );
    }
    if (connections.length >= 2) {
      setTargetConnId((prev) =>
        connections.some((c) => c.conn_id === prev) ? prev : connections[1].conn_id
      );
    }
  }, [connections]);

  const loadEntityListsAndSchemas = useCallback(async () => {
    const [srcList, tgtList] = await Promise.all([
      transport.listEntities(sourceConnId, { limit: 50, offset: 0 }).catch(() => null),
      transport.listEntities(targetConnId, { limit: 50, offset: 0 }).catch(() => null),
    ]);
    const sNames = srcList?.entities.map((e) => e.name) ?? [];
    const tNames = tgtList?.entities.map((e) => e.name) ?? [];
    setSourceEntities(sNames);
    setTargetEntities(tNames);
    const activeSrc = sNames.includes(sourceEntityName) ? sourceEntityName : (sNames[0] ?? "");
    const activeTgt = tNames.includes(targetEntityName) ? targetEntityName : (tNames[0] ?? "");
    if (activeSrc && activeSrc !== sourceEntityName) setSourceEntityName(activeSrc);
    if (activeTgt && activeTgt !== targetEntityName) setTargetEntityName(activeTgt);

    const [sDetail, tDetail] = await Promise.all([
      activeSrc ? transport.getEntityDetail(sourceConnId, activeSrc).catch(() => null) : Promise.resolve(null),
      activeTgt ? transport.getEntityDetail(targetConnId, activeTgt).catch(() => null) : Promise.resolve(null),
    ]);
    setSourceSchema(sDetail);
    setTargetSchema(tDetail);
  }, [sourceConnId, targetConnId, sourceEntityName, targetEntityName, transport]);

  useEffect(() => {
    void loadEntityListsAndSchemas();
  }, [loadEntityListsAndSchemas]);

  useEffect(() => {
    let active = true;
    if (!sourceEntityName || !targetEntityName) return;
    void Promise.all([
      transport
        .compileMapping({
          source_conn_id: sourceConnId,
          source_entity: sourceEntityName,
          target_conn_id: targetConnId,
          target_entity: targetEntityName,
        })
        .catch(() => null),
      runId ? transport.getGateArtifact(runId, "schema_approval").catch(() => null) : Promise.resolve(null),
    ]).then(([comp, gate]) => {
      if (!active) return;
      const p = (gate?.payload?.plan as MigrationPlan | undefined) ?? null;
      setPlan(p);
      if (comp) {
        const proposals = Object.values(comp.field_proposals).flat();
        const initialRows: EditableFieldMapping[] = proposals.map((fp) => ({
          source_field: fp.source_field.includes(" + ")
            ? fp.source_field.split(" + ")[0].trim()
            : fp.source_field,
          source_fields: fp.source_field.includes(" + ")
            ? fp.source_field.split(" + ").map((s) => s.trim())
            : [fp.source_field],
          target_field: fp.target_field,
          mapping_kind: fp.source_field.includes(" + ")
            ? "merge"
            : fp.picklist_maps.length > 0
              ? "picklist"
              : fp.transform_sql
                ? "sql_expr"
                : "direct",
          transform_sql: fp.transform_sql ?? null,
          picklist_map: Object.fromEntries(
            fp.picklist_maps.map((pm) => [pm.source_value, pm.target_value])
          ),
          picklist_default: fp.picklist_maps.length > 0 ? "OTHER" : null,
          confidence: fp.confidence,
          rationale: fp.rationale,
          needs_review: fp.needs_review,
        }));
        setHistory([initialRows]);
        setHistoryIdx(0);
      }
    });
    return () => {
      active = false;
    };
  }, [transport, runId, sourceConnId, targetConnId, sourceEntityName, targetEntityName]);

  const updateRow = (idx: number, patch: Partial<EditableFieldMapping>) => {
    const next = mappings.map((row, i) => (i === idx ? { ...row, ...patch } : row));
    pushHistory(next);
  };

  const handleAddRow = () => {
    const srcDefault = sourceSchema?.fields[0]?.name ?? "";
    const usedTargets = new Set(mappings.map((m) => m.target_field));
    const tgtDefault =
      targetSchema?.fields.find((f) => !f.read_only && !usedTargets.has(f.name))?.name ??
      targetSchema?.fields.find((f) => !f.read_only)?.name ??
      targetSchema?.fields[0]?.name ??
      "Name";
    pushHistory([
      ...mappings,
      {
        source_field: srcDefault,
        source_fields: srcDefault ? [srcDefault] : [],
        target_field: tgtDefault,
        mapping_kind: "direct",
        confidence: 1.0,
        rationale: "Manual operator mapping",
        needs_review: false,
        picklist_map: {},
      },
    ]);
  };

  const handleDeleteRow = (idx: number) => {
    pushHistory(mappings.filter((_, i) => i !== idx));
  };

  const handleSaveMappings = async () => {
    setSaving(true);
    setStatusMsg(null);
    try {
      const res = await transport.updateMapping("studio-active-map", {
        run_id: runId || null,
        mapping: {
          entities: [
            {
              source_entity: sourceEntityName,
              target_entity: targetEntityName,
              field_mappings: mappings,
              match_keys: targetSchema?.natural_keys ?? [],
              fuzzy_match_fields: [],
              numeric_reconcile_fields: [],
            },
          ],
        },
      });
      setStatusMsg(
        `Saved ${mappings.length} mapping rules${
          res.gate1_artifact_hash
            ? ` (Gate 1 SHA-256 refreshed: ${res.gate1_artifact_hash.slice(0, 12)}...)`
            : "."
        }`
      );
      await onSchemaOrMappingSaved?.();
    } catch (err) {
      setStatusMsg(err instanceof Error ? err.message : String(err));
    } finally {
      setSaving(false);
    }
  };

  const handleExportJson = () => {
    const payload = JSON.stringify(
      {
        source_entity: sourceEntityName,
        target_entity: targetEntityName,
        field_mappings: mappings,
      },
      null,
      2
    );
    const blob = new Blob([payload], { type: "application/json" });
    const url = URL.createObjectURL(blob);
    const link = document.createElement("a");
    link.href = url;
    link.download = `gtadx-mapping-${sourceEntityName}-${targetEntityName}.json`;
    link.click();
    URL.revokeObjectURL(url);
    setStatusMsg("Exported mapping blueprint JSON.");
  };

  const handleImportJson = () => {
    try {
      const parsed = JSON.parse(importJsonText) as { field_mappings?: EditableFieldMapping[] };
      if (!Array.isArray(parsed.field_mappings)) {
        throw new Error("Blueprint JSON must contain a 'field_mappings' array");
      }
      pushHistory(parsed.field_mappings);
      setShowImportBox(false);
      setImportJsonText("");
      setStatusMsg(`Imported ${parsed.field_mappings.length} mapping rules cleanly.`);
    } catch (err) {
      setStatusMsg(err instanceof Error ? err.message : String(err));
    }
  };

  const q = fieldFilter.trim().toLowerCase();
  const visibleEntries = mappings
    .map((item, idx) => ({ item, idx }))
    .filter(
      ({ item }) =>
        !q ||
        item.source_field.toLowerCase().includes(q) ||
        item.target_field.toLowerCase().includes(q) ||
        (item.rationale ?? "").toLowerCase().includes(q)
    );

  const srcFieldNames = sourceSchema?.fields.map((f) => f.name) ?? [];
  const tgtFieldNames = targetSchema?.fields.map((f) => f.name) ?? [];

  return (
    <DrawerShell
      stageNum="02"
      title="Interactive Mapping Studio, Schema Customizer & X-Ray"
      subtitle="Compile-once metadata AI ($0.00 runtime cost), manual DuckDB rules, custom fields & 10-row live X-Ray"
      onClose={onClose}
      wide
    >
      {/* Entity Pair Selector & Workbench Tab Switcher */}
      <div className="flex flex-wrap items-center justify-between gap-2 bg-gt-canvas border border-gt-border rounded-lg p-2.5 text-xs">
        <div className="flex items-center gap-1.5 font-mono">
          <select
            value={sourceEntityName}
            onChange={(e) => setSourceEntityName(e.target.value)}
            aria-label="Source entity selector"
            className="border border-gt-border rounded px-2 py-1 bg-white text-xs"
          >
            {(sourceEntities.length ? sourceEntities : [sourceEntityName]).map((n) => (
              <option key={n} value={n}>
                {n}
              </option>
            ))}
          </select>
          <ArrowRight className="w-3.5 h-3.5 text-gt-teal" strokeWidth={1.5} />
          <select
            value={targetEntityName}
            onChange={(e) => setTargetEntityName(e.target.value)}
            aria-label="Target entity selector"
            className="border border-gt-border rounded px-2 py-1 bg-white text-xs text-gt-purple font-semibold"
          >
            {(targetEntities.length ? targetEntities : [targetEntityName]).map((n) => (
              <option key={n} value={n}>
                {n}
              </option>
            ))}
          </select>
        </div>

        <div className="flex items-center gap-1 bg-white border border-gt-border rounded p-0.5">
          <button
            type="button"
            onClick={() => setActiveTab("matrix")}
            data-testid="tab-mapping-matrix"
            className={`px-2.5 py-1 rounded text-[11px] font-semibold ${
              activeTab === "matrix" ? "bg-gt-purple text-white" : "text-gt-slate hover:text-gt-ink"
            }`}
          >
            Mapping Studio ({mappings.length})
          </button>
          <button
            type="button"
            onClick={() => setActiveTab("customizer")}
            data-testid="tab-schema-customizer"
            className={`px-2.5 py-1 rounded text-[11px] font-semibold ${
              activeTab === "customizer"
                ? "bg-gt-purple text-white"
                : "text-gt-slate hover:text-gt-ink"
            }`}
          >
            Schema Customizer
          </button>
          <button
            type="button"
            onClick={() => setActiveTab("xray")}
            data-testid="tab-xray-preview"
            className={`px-2.5 py-1 rounded text-[11px] font-semibold inline-flex items-center gap-1 ${
              activeTab === "xray" ? "bg-gt-teal text-gt-purpleDark" : "text-gt-slate hover:text-gt-ink"
            }`}
          >
            <Eye className="w-3 h-3" strokeWidth={1.5} />
            <span>10-Row X-Ray</span>
          </button>
        </div>
      </div>

      {/* Visual 3-Step Tarjan SCC Cycle Breaker */}
      <section className="border border-gt-border rounded-lg p-3.5 bg-gt-canvas/60 space-y-2.5">
        <div className="flex items-center justify-between">
          <h3 className="text-xs font-semibold uppercase tracking-wider text-gt-slate flex items-center gap-1.5">
            <GitBranch className="w-3.5 h-3.5 text-gt-purple" strokeWidth={1.5} />
            <span>Tarjan SCC Circular Dependency Plan</span>
          </h3>
          <span className="text-[11px] font-mono px-2 py-0.5 rounded bg-white border border-gt-border text-gt-purple">
            {plan?.sccs.length ? `Cycle: ${plan.sccs[0].join(" <-> ")}` : "Acyclic DAG"}
          </span>
        </div>

        <div className="grid grid-cols-1 sm:grid-cols-3 gap-2">
          {(plan?.phases ?? []).map((phase) => (
            <div
              key={phase.phase_index}
              className="bg-white border border-gt-border rounded-md p-2 text-xs"
            >
              <div className="text-[10px] font-mono uppercase text-gt-teal font-semibold">
                {phase.mode === "insert"
                  ? `Wave ${phase.phase_index + 1} Insert`
                  : phase.mode === "atomic_graph"
                    ? "Atomic Composite Graph"
                    : "Phase 2 Micro-PATCH"}
              </div>
              <div className="font-mono font-semibold text-gt-ink mt-0.5">{phase.entity}</div>
            </div>
          ))}
        </div>

        {plan?.blocking_warnings && plan.blocking_warnings.length > 0 && (
          <div className="p-2.5 rounded border border-gt-coral bg-red-50 text-xs text-gt-ink flex items-start gap-2">
            <AlertCircle className="w-4 h-4 text-gt-coral shrink-0 mt-0.5" strokeWidth={1.5} />
            <div>{plan.blocking_warnings.join(" | ")}</div>
          </div>
        )}

        <ForensicsPanel
          transport={transport}
          connId={sourceConnId}
          runId={runId}
          onPromoted={async () => {
            await loadEntityListsAndSchemas();
            if (runId) {
              const gate = await transport.getGateArtifact(runId, "schema_approval").catch(() => null);
              setPlan((gate?.payload?.plan as MigrationPlan | undefined) ?? null);
            }
            await onSchemaOrMappingSaved?.();
          }}
        />
      </section>

      {activeTab === "customizer" && (
        <SchemaCustomizerPanel
          transport={transport}
          sourceConnId={sourceConnId}
          targetConnId={targetConnId}
          sourceEntity={sourceSchema}
          targetEntity={targetSchema}
          runId={runId}
          onSchemaUpdated={async () => {
            await loadEntityListsAndSchemas();
            await onSchemaOrMappingSaved?.();
          }}
        />
      )}

      {activeTab === "xray" && (
        <XRayPreviewTab
          transport={transport}
          sourceConnId={sourceConnId}
          targetConnId={targetConnId}
          sourceEntity={sourceEntityName}
          targetEntity={targetEntityName}
          fieldMappings={mappings}
        />
      )}

      {activeTab === "matrix" && (
        <section className="space-y-3" data-testid="mapping-matrix-panel">
          {/* Manual Mapping Workbench Toolbar */}
          <div className="flex flex-wrap items-center justify-between gap-2">
            <div className="flex flex-wrap items-center gap-1.5">
              <button
                type="button"
                onClick={handleAddRow}
                data-testid="add-mapping-btn"
                className="px-2.5 py-1 rounded bg-gt-purple hover:bg-gt-purpleDark text-white text-[11px] font-semibold inline-flex items-center gap-1"
              >
                <Plus className="w-3 h-3" strokeWidth={1.5} />
                <span>Add Mapping</span>
              </button>
              <button
                type="button"
                disabled={historyIdx <= 0}
                onClick={() => setHistoryIdx((i) => Math.max(0, i - 1))}
                data-testid="undo-mapping-btn"
                className="px-2 py-1 rounded border border-gt-border bg-white text-[11px] disabled:opacity-40 inline-flex items-center gap-1"
              >
                <Undo2 className="w-3 h-3" strokeWidth={1.5} />
                <span>Undo</span>
              </button>
              <button
                type="button"
                disabled={historyIdx >= history.length - 1}
                onClick={() => setHistoryIdx((i) => Math.min(history.length - 1, i + 1))}
                data-testid="redo-mapping-btn"
                className="px-2 py-1 rounded border border-gt-border bg-white text-[11px] disabled:opacity-40 inline-flex items-center gap-1"
              >
                <Redo2 className="w-3 h-3" strokeWidth={1.5} />
                <span>Redo</span>
              </button>
              <button
                type="button"
                onClick={handleExportJson}
                data-testid="export-mapping-btn"
                className="px-2 py-1 rounded border border-gt-border bg-white text-[11px] inline-flex items-center gap-1"
              >
                <Download className="w-3 h-3 text-gt-purple" strokeWidth={1.5} />
                <span>Export JSON</span>
              </button>
              <button
                type="button"
                onClick={() => setShowImportBox((p) => !p)}
                className="px-2 py-1 rounded border border-gt-border bg-white text-[11px] inline-flex items-center gap-1"
              >
                <Upload className="w-3 h-3 text-gt-teal" strokeWidth={1.5} />
                <span>Import</span>
              </button>
              <button
                type="button"
                disabled={saving}
                onClick={() => void handleSaveMappings()}
                data-testid="save-mapping-btn"
                className="px-2.5 py-1 rounded bg-gt-teal text-gt-purpleDark font-semibold text-[11px] inline-flex items-center gap-1"
              >
                <Save className="w-3 h-3" strokeWidth={1.5} />
                <span>{saving ? "Saving..." : "Save & Lock Hash"}</span>
              </button>
            </div>

            <div className="flex items-center gap-1.5 border border-gt-border rounded px-2 py-1 bg-white">
              <Search className="w-3 h-3 text-gt-slate" strokeWidth={1.5} />
              <input
                value={fieldFilter}
                onChange={(e) => setFieldFilter(e.target.value)}
                placeholder="Filter fields..."
                className="text-[11px] focus:outline-none w-32"
              />
            </div>
          </div>

          {showImportBox && (
            <div className="p-3 rounded border border-gt-border bg-gt-canvas space-y-2 text-xs">
              <textarea
                rows={3}
                value={importJsonText}
                onChange={(e) => setImportJsonText(e.target.value)}
                placeholder='Paste JSON blueprint {"field_mappings": [...]}'
                className="w-full border border-gt-border rounded p-2 font-mono text-[11px] bg-white"
              />
              <button
                type="button"
                onClick={handleImportJson}
                className="px-3 py-1 rounded bg-gt-purple text-white text-[11px] font-semibold"
              >
                Apply Imported Blueprint
              </button>
            </div>
          )}

          {statusMsg && (
            <div
              data-testid="mapping-status-msg"
              className="p-2 rounded border border-gt-teal bg-teal-50 text-[11px] text-gt-ink flex items-center gap-1.5"
            >
              <Sparkles className="w-3.5 h-3.5 text-gt-teal shrink-0" strokeWidth={1.5} />
              <span>{statusMsg}</span>
            </div>
          )}

          <div className="border border-gt-border rounded-lg overflow-hidden divide-y divide-gt-border">
            {visibleEntries.map(({ item, idx }) => {
              const kind = item.mapping_kind ?? "direct";
              const pickEntries = Object.entries(item.picklist_map ?? {});
              return (
                <div
                  key={`${idx}-${item.target_field}`}
                  data-testid={`mapping-row-${idx}`}
                  className="p-3 bg-white space-y-2 text-xs"
                >
                  <div className="flex flex-wrap items-center justify-between gap-2">
                    <div className="flex flex-wrap items-center gap-1.5">
                      <select
                        value={kind}
                        onChange={(e) =>
                          updateRow(idx, { mapping_kind: e.target.value as MappingKind })
                        }
                        aria-label={`Mapping kind for ${item.target_field}`}
                        className="border border-gt-border rounded px-2 py-1 text-[11px] bg-gt-canvas font-medium"
                      >
                        {MAPPING_KINDS.map((mk) => (
                          <option key={mk.value} value={mk.value}>
                            {mk.label}
                          </option>
                        ))}
                      </select>

                      {kind === "constant" ? (
                        <input
                          value={item.constant_value == null ? "" : String(item.constant_value)}
                          onChange={(e) => updateRow(idx, { constant_value: e.target.value })}
                          placeholder="Static constant (e.g. APAC)"
                          className="border border-gt-border rounded px-2 py-1 font-mono text-[11px] w-40"
                        />
                      ) : kind === "merge" ? (
                        <div className="flex flex-wrap items-center gap-1 border border-gt-border rounded px-2 py-1 bg-gt-canvas">
                          {(srcFieldNames.length ? srcFieldNames : [item.source_field]).map((sf) => {
                            const selected = (item.source_fields ?? [item.source_field]).includes(sf);
                            return (
                              <label
                                key={sf}
                                className={`px-1.5 py-0.5 rounded text-[10px] font-mono cursor-pointer border ${
                                  selected
                                    ? "bg-gt-purple text-white border-gt-purple"
                                    : "bg-white text-gt-slate border-gt-border"
                                }`}
                              >
                                <input
                                  type="checkbox"
                                  className="sr-only"
                                  checked={selected}
                                  onChange={() => {
                                    const cur = item.source_fields ?? [item.source_field];
                                    const next = selected
                                      ? cur.filter((x) => x !== sf)
                                      : [...cur, sf];
                                    updateRow(idx, {
                                      source_fields: next,
                                      source_field: next[0] ?? "",
                                    });
                                  }}
                                />
                                {sf}
                              </label>
                            );
                          })}
                        </div>
                      ) : (
                        <select
                          value={item.source_field}
                          onChange={(e) =>
                            updateRow(idx, {
                              source_field: e.target.value,
                              source_fields: [e.target.value],
                            })
                          }
                          aria-label="Source field selector"
                          className="border border-gt-border rounded px-2 py-1 font-mono text-[11px] bg-white"
                        >
                          {!srcFieldNames.includes(item.source_field) && item.source_field && (
                            <option value={item.source_field}>{item.source_field}</option>
                          )}
                          {srcFieldNames.map((sf) => (
                            <option key={sf} value={sf}>
                              {sf}
                            </option>
                          ))}
                        </select>
                      )}

                      <button
                        type="button"
                        onClick={() =>
                          updateRow(idx, {
                            source_field: item.target_field,
                            target_field: item.source_field,
                          })
                        }
                        title="Swap source/target field names"
                        className="p-1 rounded hover:bg-gt-canvas text-gt-slate"
                        aria-label="Swap source and target fields"
                      >
                        <ArrowLeftRight className="w-3 h-3" strokeWidth={1.5} />
                      </button>

                      <select
                        value={item.target_field}
                        onChange={(e) => updateRow(idx, { target_field: e.target.value })}
                        aria-label="Target field selector"
                        className="border border-gt-border rounded px-2 py-1 font-mono text-[11px] font-semibold text-gt-purple bg-white"
                      >
                        {!tgtFieldNames.includes(item.target_field) && item.target_field && (
                          <option value={item.target_field}>{item.target_field}</option>
                        )}
                        {tgtFieldNames.map((tf) => (
                          <option key={tf} value={tf}>
                            {tf}
                          </option>
                        ))}
                      </select>
                    </div>

                    <div className="flex items-center gap-1.5">
                      {item.needs_review && (
                        <span className="text-[10px] font-semibold px-1.5 py-0.5 rounded bg-amber-50 border border-gt-amber text-amber-800">
                          HITL Review
                        </span>
                      )}
                      {item.confidence !== undefined && (
                        <span className="text-[10px] font-mono px-1.5 py-0.5 rounded bg-gt-canvas border border-gt-border text-gt-ink">
                          {(item.confidence * 100).toFixed(0)}%
                        </span>
                      )}
                      <button
                        type="button"
                        onClick={() => handleDeleteRow(idx)}
                        data-testid={`delete-mapping-${idx}`}
                        className="p-1 rounded hover:bg-red-50 text-gt-coral"
                        aria-label="Delete mapping row"
                      >
                        <Trash2 className="w-3.5 h-3.5" strokeWidth={1.5} />
                      </button>
                    </div>
                  </div>

                  {/* Inline DuckDB Scalar SQL Editor */}
                  <div className="flex items-center gap-2">
                    <span className="text-[10px] font-mono text-gt-slate shrink-0">
                      DuckDB SQL:
                    </span>
                    <input
                      value={item.transform_sql ?? ""}
                      onChange={(e) =>
                        updateRow(idx, { transform_sql: e.target.value || null })
                      }
                      placeholder="Optional scalar SQL (e.g. UPPER(TRIM(COUNTRY_RAW)) or SPLIT_PART(...))"
                      className="flex-1 border border-gt-border rounded px-2 py-1 font-mono text-[11px] bg-gt-canvas/50"
                    />
                  </div>

                  {/* Interactive Picklist Editor + 1-Click Fallback */}
                  {kind === "picklist" && (
                    <div className="bg-gt-canvas/60 border border-gt-border rounded p-2 space-y-1.5">
                      <div className="flex items-center justify-between text-[10px] text-gt-slate">
                        <span className="font-semibold uppercase">Picklist Value Translations</span>
                        <div className="flex items-center gap-1.5">
                          <span>Fallback:</span>
                          <input
                            value={item.picklist_default ?? ""}
                            onChange={(e) =>
                              updateRow(idx, { picklist_default: e.target.value || null })
                            }
                            placeholder="OTHER"
                            className="w-20 border border-gt-border rounded px-1.5 py-0.5 font-mono text-[10px] bg-white"
                          />
                          <button
                            type="button"
                            onClick={() =>
                              updateRow(idx, { picklist_default: "UNMAPPED_REVIEW" })
                            }
                            className="px-1.5 py-0.5 rounded bg-white border border-gt-purple text-gt-purple text-[10px] font-semibold"
                          >
                            1-Click Fallback
                          </button>
                          <button
                            type="button"
                            onClick={() =>
                              updateRow(idx, {
                                picklist_map: {
                                  ...(item.picklist_map ?? {}),
                                  [`src_${pickEntries.length + 1}`]: "TARGET_VAL",
                                },
                              })
                            }
                            className="px-1.5 py-0.5 rounded bg-gt-purple text-white text-[10px] font-semibold"
                          >
                            + Value
                          </button>
                        </div>
                      </div>

                      <div className="grid grid-cols-1 sm:grid-cols-2 gap-1.5">
                        {pickEntries.map(([srcVal, tgtVal]) => (
                          <div
                            key={`${idx}-pm-${srcVal}`}
                            className="flex items-center gap-1 bg-white border border-gt-border rounded px-2 py-1 text-[11px]"
                          >
                            <span className="font-mono text-gt-slate truncate flex-1">{srcVal}</span>
                            <ArrowRight className="w-3 h-3 text-gt-teal shrink-0" strokeWidth={1.5} />
                            <input
                              value={tgtVal}
                              onChange={(e) =>
                                updateRow(idx, {
                                  picklist_map: {
                                    ...(item.picklist_map ?? {}),
                                    [srcVal]: e.target.value,
                                  },
                                })
                              }
                              aria-label={`Target picklist value for ${srcVal}`}
                              className="w-20 border border-gt-border rounded px-1.5 py-0.5 font-mono text-[11px] bg-white text-right"
                            />
                          </div>
                        ))}
                      </div>
                    </div>
                  )}
                </div>
              );
            })}
          </div>
        </section>
      )}
    </DrawerShell>
  );
}
