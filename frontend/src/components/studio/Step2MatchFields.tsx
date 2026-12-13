"use client";

import { useCallback, useEffect, useMemo, useState } from "react";
import {
  AlertCircle,
  ArrowLeft,
  ArrowRight,
  CheckCircle2,
  ChevronDown,
  ChevronRight,
  Eye,
  GitBranch,
  Loader2,
  Plus,
  Redo2,
  RefreshCw,
  SlidersHorizontal,
  Trash2,
  Undo2,
} from "lucide-react";
import {
  AddFieldResponse,
  CompiledMappingProposal,
  EditableFieldMapping,
  EntitySchema,
  FieldMappingProposal,
  MappingKind,
  MappingPreviewResponse,
  MigrationPlan,
  ProposedForeignKeyEdge,
  RunSummary,
  StaleArtifactHashError,
  StudioTransport,
} from "@/types/studio";

interface Step2MatchFieldsProps {
  transport: StudioTransport;
  runId: string;
  sourceConnId: string;
  targetConnId: string;
  sourceProtocol?: string;
  targetProtocol?: string;
  targetProfileTemplate?: string | null;
  initialMappingSpec: CompiledMappingProposal["mapping_spec"];
  proposalsByEntity: Record<string, Record<string, FieldMappingProposal[]>>;
  initialPlan: MigrationPlan | null;
  onBack: () => void;
  onToast?: (message: string, tone?: "success" | "info" | "error") => void;
  onCompleteStep2: (result: {
    mappingSpec: CompiledMappingProposal["mapping_spec"];
    runSummary: RunSummary;
  }) => void;
}

type Step2Tab = "match" | "preview" | "relationships";

const CUSTOMIZE_OPTIONS: Array<{ value: MappingKind; label: string }> = [
  { value: "direct", label: "Direct match" },
  { value: "merge", label: "Combine columns" },
  { value: "split", label: "Split column" },
  { value: "constant", label: "Fixed Value" },
  { value: "picklist", label: "Picklist Values" },
];

const ADD_FIELD_TYPES = [
  { value: "string", label: "Text" },
  { value: "int64", label: "Whole Number" },
  { value: "float64", label: "Decimal Number" },
  { value: "boolean", label: "Yes / No" },
  { value: "date", label: "Date" },
  { value: "timestamp_utc", label: "Date & Time" },
];

function hydrateEditableMappings(
  entityMap: CompiledMappingProposal["mapping_spec"]["entities"][number],
  proposalsMap: Record<string, FieldMappingProposal[]> | undefined
): EditableFieldMapping[] {
  const flatProposals = proposalsMap ? Object.values(proposalsMap).flat() : [];
  const proposalByTarget = new Map<string, FieldMappingProposal>();
  for (const p of flatProposals) {
    proposalByTarget.set(p.target_field, p);
  }

  return entityMap.field_mappings.map((fm) => {
    const p = proposalByTarget.get(fm.target_field);
    return {
      ...fm,
      source_fields:
        fm.source_fields && fm.source_fields.length > 0
          ? fm.source_fields
          : fm.source_field
            ? [fm.source_field]
            : [],
      mapping_kind: fm.mapping_kind ?? "direct",
      confidence: fm.confidence ?? p?.confidence ?? 1.0,
      rationale: fm.rationale ?? p?.rationale ?? "",
      needs_review: fm.needs_review ?? p?.needs_review ?? false,
      picklist_map:
        fm.picklist_map && Object.keys(fm.picklist_map).length > 0
          ? fm.picklist_map
          : p
            ? Object.fromEntries(p.picklist_maps.map((pm) => [pm.source_value, pm.target_value]))
            : {},
    };
  });
}

export function Step2MatchFields({
  transport,
  runId,
  sourceConnId,
  targetConnId,
  sourceProtocol,
  targetProtocol,
  targetProfileTemplate,
  initialMappingSpec,
  proposalsByEntity,
  initialPlan,
  onBack,
  onToast,
  onCompleteStep2,
}: Step2MatchFieldsProps) {
  const [activeTab, setActiveTab] = useState<Step2Tab>("match");
  const [selectedIdx, setSelectedIdx] = useState(0);
  const [entitySwitcherFilter, setEntitySwitcherFilter] = useState("");

  // Per-entity undo/redo history stacks
  const [historyByEntity, setHistoryByEntity] = useState<
    Record<string, { stack: EditableFieldMapping[][]; index: number }>
  >(() => {
    const init: Record<string, { stack: EditableFieldMapping[][]; index: number }> = {};
    for (const em of initialMappingSpec.entities) {
      const hydrated = hydrateEditableMappings(em, proposalsByEntity[em.source_entity]).filter(
        (m) => m.source_field !== "__row_id" && m.target_field !== "__row_id"
      );
      init[em.source_entity] = { stack: [hydrated], index: 0 };
    }
    return init;
  });

  const activeEntitySpec = initialMappingSpec.entities[selectedIdx] ?? initialMappingSpec.entities[0];
  const activeSourceName = activeEntitySpec?.source_entity ?? "";
  const activeTargetName = activeEntitySpec?.target_entity ?? "";

  const activeHistory = historyByEntity[activeSourceName] ?? { stack: [[]], index: 0 };
  const activeMappings = activeHistory.stack[activeHistory.index] ?? [];

  const [sourceSchema, setSourceSchema] = useState<EntitySchema | null>(null);
  const [targetSchema, setTargetSchema] = useState<EntitySchema | null>(null);
  const [plan, setPlan] = useState<MigrationPlan | null>(initialPlan);

  // Customize popover state (row index)
  const [customizingRow, setCustomizingRow] = useState<number | null>(null);
  const [showTechFormulaRow, setShowTechFormulaRow] = useState<Record<number, boolean>>({});

  // + Add Field modal/panel
  const [addFieldOpen, setAddFieldOpen] = useState(false);
  const [addFieldSide, setAddFieldSide] = useState<"target" | "source">("target");
  const [newFieldName, setNewFieldName] = useState("");
  const [newFieldType, setNewFieldType] = useState("string");
  const [newFieldDefault, setNewFieldDefault] = useState("");
  const [addingField, setAddingField] = useState(false);
  const [addFieldSnippets, setAddFieldSnippets] = useState<AddFieldResponse | null>(null);
  const [addFieldSnippetsSide, setAddFieldSnippetsSide] = useState<"target" | "source">("target");
  const [showAddFieldTech, setShowAddFieldTech] = useState(false);
  const [addFieldError, setAddFieldError] = useState<string | null>(null);

  // Preview Data (10 rows)
  const [previewData, setPreviewData] = useState<MappingPreviewResponse | null>(null);
  const [previewLoading, setPreviewLoading] = useState(false);
  const [previewError, setPreviewError] = useState<string | null>(null);
  const [maskPii, setMaskPii] = useState(true);

  // Relationships / hidden links
  const [linkProposals, setLinkProposals] = useState<ProposedForeignKeyEdge[]>([]);
  const [scanningLinks, setScanningLinks] = useState(false);
  const [relMessage, setRelMessage] = useState<string | null>(null);

  // Save & Advance
  const [advancing, setAdvancing] = useState(false);
  const [advanceError, setAdvanceError] = useState<string | null>(null);

  const loadSchemasAndPlan = useCallback(async () => {
    if (!activeSourceName || !activeTargetName) return;
    const [sDetail, tDetail, gate1] = await Promise.all([
      transport.getEntityDetail(sourceConnId, activeSourceName).catch(() => null),
      transport.getEntityDetail(targetConnId, activeTargetName).catch(() => null),
      runId ? transport.getGateArtifact(runId, "schema_approval").catch(() => null) : Promise.resolve(null),
    ]);
    setSourceSchema(sDetail);
    setTargetSchema(tDetail);
    if (gate1?.payload?.plan) {
      setPlan(gate1.payload.plan as MigrationPlan);
    }
  }, [transport, sourceConnId, targetConnId, activeSourceName, activeTargetName, runId]);

  useEffect(() => {
    void loadSchemasAndPlan();
    setCustomizingRow(null);
  }, [loadSchemasAndPlan]);

  const pushEntityMappings = (nextRows: EditableFieldMapping[]) => {
    if (!activeSourceName) return;
    setHistoryByEntity((prev) => {
      const cur = prev[activeSourceName] ?? { stack: [[]], index: 0 };
      const sliced = cur.stack.slice(0, cur.index + 1);
      const bounded = [...sliced, nextRows].slice(-50);
      return {
        ...prev,
        [activeSourceName]: {
          stack: bounded,
          index: bounded.length - 1,
        },
      };
    });
  };

  const updateRow = (idx: number, patch: Partial<EditableFieldMapping>) => {
    const next = activeMappings.map((r, i) => (i === idx ? { ...r, ...patch } : r));
    pushEntityMappings(next);
  };

  const handleUndo = () => {
    if (!activeSourceName || activeHistory.index <= 0) return;
    setHistoryByEntity((prev) => ({
      ...prev,
      [activeSourceName]: {
        ...prev[activeSourceName],
        index: Math.max(0, prev[activeSourceName].index - 1),
      },
    }));
  };

  const handleRedo = () => {
    if (!activeSourceName || activeHistory.index >= activeHistory.stack.length - 1) return;
    setHistoryByEntity((prev) => ({
      ...prev,
      [activeSourceName]: {
        ...prev[activeSourceName],
        index: Math.min(prev[activeSourceName].stack.length - 1, prev[activeSourceName].index + 1),
      },
    }));
  };

  const handleAddMappingRow = () => {
    const srcDefault = sourceSchema?.fields[0]?.name ?? "";
    const usedTargets = new Set(activeMappings.map((m) => m.target_field));
    const tgtDefault =
      targetSchema?.fields.find((f) => !f.read_only && !usedTargets.has(f.name))?.name ??
      targetSchema?.fields.find((f) => !f.read_only)?.name ??
      targetSchema?.fields[0]?.name ??
      "";
    pushEntityMappings([
      ...activeMappings,
      {
        source_field: srcDefault,
        source_fields: srcDefault ? [srcDefault] : [],
        target_field: tgtDefault,
        mapping_kind: "direct",
        confidence: 1.0,
        rationale: "Added manually",
        needs_review: false,
        picklist_map: {},
      },
    ]);
  };

  const handleDeleteRow = (idx: number) => {
    pushEntityMappings(activeMappings.filter((_, i) => i !== idx));
    if (customizingRow === idx) setCustomizingRow(null);
  };

  const handleAddTargetField = async (e: React.FormEvent) => {
    e.preventDefault();
    const targetEntityName = addFieldSide === "source" ? activeSourceName : activeTargetName;
    const targetConnection = addFieldSide === "source" ? sourceConnId : targetConnId;
    const fieldLabel = newFieldName.trim();
    if (!targetEntityName || !fieldLabel) return;
    setAddingField(true);
    setAddFieldError(null);
    try {
      const res = await transport.addEntityField(targetConnection, targetEntityName, {
        name: fieldLabel,
        field_type: newFieldType,
        nullable: true,
        default_value: newFieldDefault.trim() ? newFieldDefault.trim() : null,
        run_id: runId || null,
      });
      setAddFieldSnippets(res);
      setAddFieldSnippetsSide(addFieldSide);
      if (addFieldSide === "source") {
        setSourceSchema(res.entity);
      } else {
        setTargetSchema(res.entity);
      }
      setNewFieldName("");
      setNewFieldDefault("");
      onToast?.(
        `Added column "${fieldLabel}" to ${addFieldSide === "source" ? "Source" : "Destination"}`,
        "success"
      );
    } catch (err) {
      setAddFieldError(err instanceof Error ? err.message : "Could not add field.");
    } finally {
      setAddingField(false);
    }
  };

  const buildCurrentMappingSpec = useCallback((): CompiledMappingProposal["mapping_spec"] => {
    return {
      entities: initialMappingSpec.entities.map((em) => {
        const hist = historyByEntity[em.source_entity];
        const currentFields = hist ? hist.stack[hist.index] : em.field_mappings;
        return {
          ...em,
          field_mappings: currentFields,
        };
      }),
    };
  }, [initialMappingSpec.entities, historyByEntity]);

  const runPreview = useCallback(
    async (forceRefresh = false) => {
      if (!activeSourceName || !activeTargetName) return;
      setPreviewLoading(true);
      setPreviewError(null);
      try {
        const res = await transport.previewMapping({
          source_conn_id: sourceConnId,
          target_conn_id: targetConnId,
          entity_mapping: {
            ...activeEntitySpec,
            field_mappings: activeMappings,
          },
          redact_pii: maskPii,
          sample_size: 10,
          refresh: forceRefresh,
        });
        setPreviewData(res);
      } catch (err) {
        setPreviewError(err instanceof Error ? err.message : "Could not load sample rows.");
      } finally {
        setPreviewLoading(false);
      }
    },
    [
      transport,
      sourceConnId,
      targetConnId,
      activeSourceName,
      activeTargetName,
      activeEntitySpec,
      activeMappings,
      maskPii,
    ]
  );

  useEffect(() => {
    if (activeTab === "preview") {
      void runPreview(false);
    }
  }, [activeTab, runPreview]);

  const handleScanRelationships = async () => {
    setScanningLinks(true);
    setRelMessage(null);
    try {
      const res = await transport.analyzeForensics(sourceConnId);
      setLinkProposals(res.proposals);
      if (res.proposals.length === 0) {
        setRelMessage("No additional hidden links were found.");
      }
    } catch (err) {
      setRelMessage(err instanceof Error ? err.message : "Could not scan links.");
    } finally {
      setScanningLinks(false);
    }
  };

  const handleConfirmRelationship = async (edge: ProposedForeignKeyEdge) => {
    try {
      await transport.promoteForeignKey(sourceConnId, {
        source_entity: edge.source_entity,
        source_col: edge.source_col,
        target_entity: edge.target_entity,
        target_col: edge.target_col,
        nullable: true,
        run_id: runId || null,
      });
      setLinkProposals((prev) =>
        prev.filter(
          (p) =>
            !(
              p.source_entity === edge.source_entity &&
              p.source_col === edge.source_col &&
              p.target_entity === edge.target_entity &&
              p.target_col === edge.target_col
            )
        )
      );
      setRelMessage(
        `Confirmed link: ${edge.source_entity}.${edge.source_col} -> ${edge.target_entity}.${edge.target_col}.`
      );
      await loadSchemasAndPlan();
    } catch (err) {
      setRelMessage(err instanceof Error ? err.message : "Could not confirm link.");
    }
  };

  const handleContinue = async () => {
    setAdvancing(true);
    setAdvanceError(null);
    try {
      const updatedSpec = buildCurrentMappingSpec();
      await transport.updateMapping("studio-active-map", {
        mapping: updatedSpec,
        run_id: runId || null,
      });

      // Always fetch the latest server artifact hash immediately prior to /approve
      const latestGate1 = await transport.getGateArtifact(runId, "schema_approval");
      try {
        await transport.approveGate(runId, {
          gate: "schema_approval",
          approver: "studio-operator",
          expected_artifact_hash: latestGate1.artifact_hash,
        });
      } catch (err) {
        if (err instanceof StaleArtifactHashError) {
          const refreshed = await transport.getGateArtifact(runId, "schema_approval");
          await transport.approveGate(runId, {
            gate: "schema_approval",
            approver: "studio-operator",
            expected_artifact_hash: refreshed.artifact_hash,
          });
        } else {
          throw err;
        }
      }

      const summary = await transport.resumeRun(runId);
      onCompleteStep2({
        mappingSpec: updatedSpec,
        runSummary: summary,
      });
    } catch (err) {
      setAdvanceError(
        err instanceof Error ? err.message : "Could not save field matches and continue."
      );
    } finally {
      setAdvancing(false);
    }
  };

  const hasLinksOrCycles = useMemo(() => {
    const hasCycles = (plan?.sccs.length ?? 0) > 0;
    const hasPatch = (plan?.phases ?? []).some((p) => p.mode === "patch");
    const hasFks =
      (sourceSchema?.foreign_keys.length ?? 0) > 0 ||
      (targetSchema?.foreign_keys.length ?? 0) > 0;
    return hasCycles || hasPatch || hasFks;
  }, [plan, sourceSchema, targetSchema]);

  const targetCounts = useMemo(() => {
    const counts = new Map<string, number>();
    for (const m of activeMappings) {
      if (!m.target_field) continue;
      counts.set(m.target_field, (counts.get(m.target_field) ?? 0) + 1);
    }
    return counts;
  }, [activeMappings]);

  const mappingByTarget = useMemo(() => {
    const map = new Map<string, EditableFieldMapping>();
    for (const m of activeMappings) {
      if (m.target_field) map.set(m.target_field, m);
    }
    return map;
  }, [activeMappings]);

  const effectiveAddFieldProtocol =
    addFieldSnippetsSide === "source" ? sourceProtocol : targetProtocol;
  const hasDuplicateTargets = Array.from(targetCounts.values()).some((c) => c > 1);
  const hasEmptyMappings = activeMappings.length === 0;
  const showDatabaseScript =
    effectiveAddFieldProtocol === "sql" ||
    (!effectiveAddFieldProtocol && addFieldSnippetsSide === "target");
  const showSalesforceScript =
    (addFieldSnippetsSide === "target" &&
      Boolean(targetProfileTemplate?.includes("salesforce"))) ||
    (!effectiveAddFieldProtocol && addFieldSnippetsSide === "target");

  const srcFieldNames = (sourceSchema?.fields ?? [])
    .map((f) => f.name)
    .filter((name) => name !== "__row_id");
  const tgtFieldNames = (targetSchema?.fields ?? [])
    .map((f) => f.name)
    .filter((name) => name !== "__row_id");

  const previewTargetCols = activeMappings.map((m) => m.target_field);
  const previewSourceCols = Array.from(
    new Set(
      activeMappings.flatMap((m) =>
        m.source_fields && m.source_fields.length > 0
          ? m.source_fields
          : m.source_field
            ? [m.source_field]
            : []
      )
    )
  );

  return (
    <div className="flex-1 flex flex-col gap-8">
      <div className="flex-1 space-y-8 pb-4">
        {/* Page Title */}
      <div className="space-y-1.5">
        <h1 className="text-2xl font-semibold text-gt-ink tracking-tight">Match fields</h1>
        <p className="text-sm text-gt-slate">
          Review how columns line up with your destination, adjust any values, and preview sample
          records.
        </p>
      </div>

      {/* Multi-Entity Switcher (shown when 2+ source tables/sheets were chosen) */}
      {initialMappingSpec.entities.length >= 2 && (
        <div
          data-testid="entity-switcher"
          className="bg-white border border-gt-border rounded-lg p-4 flex flex-wrap items-center justify-between gap-3"
        >
          <div className="flex items-center gap-2">
            <span className="text-xs font-semibold text-gt-slate uppercase tracking-wider">
              Selected Tables
            </span>
            {initialMappingSpec.entities.length > 4 && (
              <span
                data-testid="entity-switcher-counter"
                className="text-xs text-gt-slate font-medium"
              >
                Table {selectedIdx + 1} of {initialMappingSpec.entities.length}
              </span>
            )}
          </div>
          {initialMappingSpec.entities.length <= 4 ? (
            <div className="flex flex-wrap items-center gap-2">
              {initialMappingSpec.entities.map((em, idx) => (
                <button
                  key={em.source_entity}
                  type="button"
                  data-testid={`switch-entity-${em.source_entity}`}
                  onClick={() => setSelectedIdx(idx)}
                  className={`px-3 py-1.5 rounded-md text-xs font-medium border transition-colors inline-flex items-center gap-1.5 ${
                    idx === selectedIdx
                      ? "bg-gt-purple text-white border-gt-purple"
                      : "bg-gt-canvas/60 text-gt-ink border-gt-border hover:border-gt-purple/60"
                  }`}
                >
                  <span>{em.source_entity}</span>
                  <ArrowRight className="w-3 h-3 opacity-70" strokeWidth={1.5} />
                  <span>{em.target_entity}</span>
                </button>
              ))}
            </div>
          ) : (
            <div className="flex flex-wrap items-center gap-2">
              <input
                type="text"
                value={entitySwitcherFilter}
                onChange={(e) => setEntitySwitcherFilter(e.target.value)}
                data-testid="entity-switcher-search"
                placeholder="Filter tables..."
                className="border border-gt-border rounded-md px-2.5 py-1.5 text-xs bg-white text-gt-ink w-40"
              />
              <select
                value={selectedIdx}
                onChange={(e) => setSelectedIdx(Number(e.target.value))}
                data-testid="entity-switcher-select"
                aria-label="Select table to match fields"
                className="border border-gt-border rounded-md px-2.5 py-1.5 text-xs bg-white text-gt-ink max-w-[260px]"
              >
                {initialMappingSpec.entities.map((em, idx) => {
                  const needle = entitySwitcherFilter.trim().toLowerCase();
                  if (
                    needle &&
                    idx !== selectedIdx &&
                    !em.source_entity.toLowerCase().includes(needle) &&
                    !em.target_entity.toLowerCase().includes(needle)
                  ) {
                    return null;
                  }
                  return (
                    <option key={em.source_entity} value={idx}>
                      {em.source_entity} → {em.target_entity}
                    </option>
                  );
                })}
              </select>
              <button
                type="button"
                disabled={selectedIdx <= 0}
                onClick={() => setSelectedIdx((i) => Math.max(0, i - 1))}
                data-testid="entity-prev-btn"
                className="px-2.5 py-1.5 rounded-md border border-gt-border bg-white text-xs font-medium text-gt-ink hover:bg-gt-canvas disabled:opacity-40"
              >
                Previous
              </button>
              <button
                type="button"
                disabled={selectedIdx >= initialMappingSpec.entities.length - 1}
                onClick={() =>
                  setSelectedIdx((i) => Math.min(initialMappingSpec.entities.length - 1, i + 1))
                }
                data-testid="entity-next-btn"
                className="px-2.5 py-1.5 rounded-md border border-gt-border bg-white text-xs font-medium text-gt-ink hover:bg-gt-canvas disabled:opacity-40"
              >
                Next
              </button>
            </div>
          )}
        </div>
      )}

      {/* Main Card with Clean Tabs */}
      <section className="bg-white border border-gt-border rounded-lg p-6 space-y-6">
        <div className="flex flex-wrap items-center justify-between gap-3 border-b border-gt-border pb-4">
          {/* Tabs */}
          <div className="flex items-center gap-2">
            <button
              type="button"
              onClick={() => setActiveTab("match")}
              data-testid="tab-match-fields"
              className={`px-3.5 py-1.5 rounded-md text-xs font-semibold transition-colors ${
                activeTab === "match"
                  ? "bg-gt-purple text-white"
                  : "text-gt-slate hover:text-gt-ink bg-gt-canvas/60"
              }`}
            >
              Match Fields
            </button>
            <button
              type="button"
              onClick={() => setActiveTab("preview")}
              data-testid="tab-preview-data"
              className={`px-3.5 py-1.5 rounded-md text-xs font-semibold transition-colors inline-flex items-center gap-1.5 ${
                activeTab === "preview"
                  ? "bg-gt-purple text-white"
                  : "text-gt-slate hover:text-gt-ink bg-gt-canvas/60"
              }`}
            >
              <Eye className="w-3.5 h-3.5" strokeWidth={1.5} />
              <span>Preview Data</span>
            </button>
            <button
              type="button"
              onClick={() => setActiveTab("relationships")}
              data-testid="tab-relationships"
              className={`px-3.5 py-1.5 rounded-md text-xs font-semibold transition-colors inline-flex items-center gap-1.5 ${
                activeTab === "relationships"
                  ? "bg-gt-purple text-white"
                  : "text-gt-slate hover:text-gt-ink bg-gt-canvas/60"
              }`}
            >
              <GitBranch className="w-3.5 h-3.5" strokeWidth={1.5} />
              <span>Relationships</span>
              {hasLinksOrCycles && (
                <span
                  data-testid="relationships-badge"
                  className="ml-1 px-1.5 py-0.5 rounded-full text-[10px] bg-gt-teal/20 text-gt-purpleDark font-semibold"
                >
                  Linked
                </span>
              )}
            </button>
          </div>

          {/* Top-right actions on Match Fields */}
          {activeTab === "match" && (
            <div className="flex items-center gap-2">
              <button
                type="button"
                disabled={activeHistory.index <= 0}
                onClick={handleUndo}
                data-testid="undo-mapping-btn"
                className="px-2.5 py-1.5 rounded-md border border-gt-border bg-white text-xs text-gt-ink hover:bg-gt-canvas disabled:opacity-40 inline-flex items-center gap-1"
              >
                <Undo2 className="w-3.5 h-3.5" strokeWidth={1.5} />
                <span>Undo</span>
              </button>
              <button
                type="button"
                disabled={activeHistory.index >= activeHistory.stack.length - 1}
                onClick={handleRedo}
                data-testid="redo-mapping-btn"
                className="px-2.5 py-1.5 rounded-md border border-gt-border bg-white text-xs text-gt-ink hover:bg-gt-canvas disabled:opacity-40 inline-flex items-center gap-1"
              >
                <Redo2 className="w-3.5 h-3.5" strokeWidth={1.5} />
                <span>Redo</span>
              </button>
              <button
                type="button"
                onClick={() => setAddFieldOpen((prev) => !prev)}
                data-testid="open-add-field-btn"
                className="px-3 py-1.5 rounded-md border border-gt-purple text-gt-purple bg-white hover:bg-purple-50 text-xs font-semibold inline-flex items-center gap-1"
              >
                <Plus className="w-3.5 h-3.5" strokeWidth={1.5} />
                <span>Add Field</span>
              </button>
            </div>
          )}
        </div>

        {/* + Add Field Inline Panel */}
        {addFieldOpen && activeTab === "match" && (
          <form
            onSubmit={(e) => void handleAddTargetField(e)}
            data-testid="add-field-panel"
            className="border border-gt-border rounded-md p-4 bg-gt-canvas/50 space-y-3"
          >
            <div className="flex flex-wrap items-center justify-between gap-2">
              <div className="text-xs font-semibold text-gt-ink">
                Add a new column to{" "}
                {addFieldSide === "source" ? activeSourceName : activeTargetName}
              </div>
              <div className="inline-flex rounded-md border border-gt-border bg-white p-0.5 text-[11px]">
                <button
                  type="button"
                  onClick={() => setAddFieldSide("target")}
                  data-testid="add-field-side-target"
                  className={`px-2.5 py-1 rounded font-medium transition-colors ${
                    addFieldSide === "target"
                      ? "bg-gt-purple text-white"
                      : "text-gt-slate hover:text-gt-ink"
                  }`}
                >
                  Destination
                </button>
                <button
                  type="button"
                  onClick={() => setAddFieldSide("source")}
                  data-testid="add-field-side-source"
                  className={`px-2.5 py-1 rounded font-medium transition-colors ${
                    addFieldSide === "source"
                      ? "bg-gt-purple text-white"
                      : "text-gt-slate hover:text-gt-ink"
                  }`}
                >
                  Source
                </button>
              </div>
            </div>
            <div className="grid grid-cols-1 sm:grid-cols-3 gap-3">
              <div>
                <label className="block text-xs text-gt-slate mb-1">Field Name</label>
                <input
                  value={newFieldName}
                  onChange={(e) => setNewFieldName(e.target.value)}
                  data-testid="new-field-name-input"
                  placeholder="e.g. Cost_Center"
                  required
                  className="w-full border border-gt-border rounded-md px-3 py-1.5 text-xs bg-white"
                />
              </div>
              <div>
                <label className="block text-xs text-gt-slate mb-1">Type</label>
                <select
                  value={newFieldType}
                  onChange={(e) => setNewFieldType(e.target.value)}
                  className="w-full border border-gt-border rounded-md px-3 py-1.5 text-xs bg-white"
                >
                  {ADD_FIELD_TYPES.map((ft) => (
                    <option key={ft.value} value={ft.value}>
                      {ft.label}
                    </option>
                  ))}
                </select>
              </div>
              <div>
                <label className="block text-xs text-gt-slate mb-1">Default Value (optional)</label>
                <input
                  value={newFieldDefault}
                  onChange={(e) => setNewFieldDefault(e.target.value)}
                  placeholder="Optional"
                  className="w-full border border-gt-border rounded-md px-3 py-1.5 text-xs bg-white"
                />
              </div>
            </div>
            {addFieldError && <p className="text-xs text-gt-coral">{addFieldError}</p>}
            <div className="flex items-center justify-end gap-2">
              <button
                type="button"
                onClick={() => setAddFieldOpen(false)}
                className="px-3 py-1.5 rounded-md border border-gt-border bg-white text-xs text-gt-slate"
              >
                Close
              </button>
              <button
                type="submit"
                disabled={addingField}
                data-testid="submit-add-field-btn"
                className="px-3.5 py-1.5 rounded-md bg-gt-purple text-white text-xs font-semibold disabled:opacity-50"
              >
                {addingField ? "Adding..." : "Create Field"}
              </button>
            </div>

            {addFieldSnippets &&
              (showDatabaseScript || showSalesforceScript) && (
                <div className="pt-2 border-t border-gt-border">
                  <button
                    type="button"
                    onClick={() => setShowAddFieldTech((p) => !p)}
                    className="inline-flex items-center gap-1 text-[11px] font-medium text-gt-slate hover:text-gt-ink"
                  >
                    {showAddFieldTech ? (
                      <ChevronDown className="w-3.5 h-3.5" strokeWidth={1.5} />
                    ) : (
                      <ChevronRight className="w-3.5 h-3.5" strokeWidth={1.5} />
                    )}
                    <span>
                      {showDatabaseScript && !showSalesforceScript
                        ? "Show database script"
                        : showSalesforceScript && !showDatabaseScript
                          ? "Show Salesforce metadata"
                          : "Show technical details"}
                    </span>
                  </button>
                  {showAddFieldTech && (
                    <pre className="mt-2 p-2.5 rounded bg-white border border-gt-border font-mono text-[11px] text-gt-slate overflow-x-auto">
                      {[
                        showDatabaseScript ? addFieldSnippets.sql_ddl : "",
                        showSalesforceScript ? addFieldSnippets.salesforce_xml : "",
                      ]
                        .filter(Boolean)
                        .join("\n\n")}
                    </pre>
                  )}
                </div>
              )}
          </form>
        )}

        {/* TAB 1: Match Fields */}
        {activeTab === "match" && (
          <div className="space-y-4">
            <div className="border border-gt-border rounded-md overflow-hidden divide-y divide-gt-border">
              <div className="hidden sm:grid grid-cols-12 gap-3 px-4 py-2.5 bg-gt-canvas/60 text-xs font-semibold text-gt-slate">
                <div className="col-span-4">Source Column</div>
                <div className="col-span-4">Destination Column</div>
                <div className="col-span-2">Status</div>
                <div className="col-span-2 text-right">Actions</div>
              </div>

              {activeMappings.map((row, idx) => {
                const kind = row.mapping_kind ?? "direct";
                const confidence = row.confidence ?? 1.0;
                const isDuplicateTarget = Boolean(
                  row.target_field && (targetCounts.get(row.target_field) ?? 0) > 1
                );
                const badge = isDuplicateTarget
                  ? {
                      label: "Duplicate target",
                      cls: "bg-red-50 border-gt-coral text-gt-coral",
                      title:
                        "Multiple source columns map to this destination column. Choose a distinct destination column or remove one row.",
                    }
                  : row.editedManually
                    ? {
                        label: "Custom match",
                        cls: "bg-teal-50/70 border-gt-teal/60 text-gt-teal",
                        title: "Manually adjusted field mapping.",
                      }
                    : row.needs_review
                      ? {
                          label: "Needs review",
                          cls: "bg-amber-50 border-gt-amber text-amber-800",
                          title: "Confidence below auto-approval threshold; verify this match.",
                        }
                      : confidence >= 0.98
                        ? {
                            label: "Exact match",
                            cls: "bg-teal-50 border-gt-teal/50 text-gt-teal",
                            title: "Direct exact column match.",
                          }
                        : {
                            label: "Suggested",
                            cls: "bg-purple-50 border-gt-purple/30 text-gt-purple",
                            title: "Suggested match based on schema names and types.",
                          };

                return (
                  <div
                    key={`${idx}-${row.target_field}`}
                    data-testid={`mapping-row-${idx}`}
                    className="px-4 py-3 bg-white space-y-3"
                  >
                    <div className="grid grid-cols-1 sm:grid-cols-12 gap-3 items-center">
                      {/* Source column / summary */}
                      <div className="sm:col-span-4">
                        {kind === "constant" ? (
                          <input
                            value={row.constant_value == null ? "" : String(row.constant_value)}
                            onChange={(e) => updateRow(idx, { constant_value: e.target.value })}
                            placeholder="Fixed value..."
                            aria-label={`Fixed value for ${row.target_field}`}
                            className="w-full border border-gt-border rounded-md px-2.5 py-1.5 text-xs bg-white text-gt-ink"
                          />
                        ) : kind === "merge" ? (
                          <div className="text-xs font-medium text-gt-ink px-2.5 py-1.5 rounded-md border border-gt-border bg-gt-canvas/40">
                            {(row.source_fields && row.source_fields.length > 0
                              ? row.source_fields
                              : [row.source_field]
                            ).join(" + ")}
                          </div>
                        ) : (
                          <select
                            value={row.source_field}
                            onChange={(e) =>
                              updateRow(idx, {
                                source_field: e.target.value,
                                source_fields: [e.target.value],
                                needs_review: false,
                                editedManually: true,
                              })
                            }
                            aria-label={`Source column for ${row.target_field}`}
                            className="w-full border border-gt-border rounded-md px-2.5 py-1.5 text-xs bg-white text-gt-ink"
                          >
                            {row.source_field &&
                              row.source_field !== "__row_id" &&
                              !srcFieldNames.includes(row.source_field) && (
                              <option value={row.source_field}>{row.source_field}</option>
                            )}
                            {srcFieldNames.map((sf) => (
                              <option key={sf} value={sf}>
                                {sf}
                              </option>
                            ))}
                          </select>
                        )}
                      </div>

                      {/* Destination column */}
                      <div className="sm:col-span-4 flex items-center gap-2">
                        <ArrowRight
                          className="w-3.5 h-3.5 text-gt-teal shrink-0 hidden sm:block"
                          strokeWidth={1.5}
                        />
                        <select
                          value={row.target_field}
                          onChange={(e) =>
                            updateRow(idx, {
                              target_field: e.target.value,
                              needs_review: false,
                              editedManually: true,
                            })
                          }
                          data-testid={`target-col-select-${idx}`}
                          aria-label={`Destination column for row ${idx + 1}`}
                          className="w-full border border-gt-border rounded-md px-2.5 py-1.5 text-xs font-medium bg-white text-gt-ink"
                        >
                          {row.target_field &&
                            row.target_field !== "__row_id" &&
                            !tgtFieldNames.includes(row.target_field) && (
                            <option value={row.target_field}>{row.target_field}</option>
                          )}
                          {tgtFieldNames.map((tf) => (
                            <option key={tf} value={tf}>
                              {tf}
                            </option>
                          ))}
                        </select>
                      </div>

                      {/* Status badge */}
                      <div className="sm:col-span-2">
                        <span
                          title={badge.title}
                          data-testid={
                            isDuplicateTarget ? `duplicate-target-badge-${idx}` : `row-badge-${idx}`
                          }
                          className={`inline-block px-2 py-0.5 rounded-full border text-[11px] font-medium ${badge.cls}`}
                        >
                          {badge.label}
                        </span>
                      </div>

                      {/* Customize + Remove */}
                      <div className="sm:col-span-2 flex items-center justify-end gap-1.5">
                        <button
                          type="button"
                          onClick={() =>
                            setCustomizingRow((cur) => (cur === idx ? null : idx))
                          }
                          data-testid={`customize-btn-${idx}`}
                          className={`px-2.5 py-1 rounded border text-xs font-medium inline-flex items-center gap-1 ${
                            customizingRow === idx
                              ? "border-gt-purple bg-purple-50 text-gt-purpleDark"
                              : "border-gt-border bg-white text-gt-slate hover:text-gt-ink"
                          }`}
                        >
                          <SlidersHorizontal className="w-3 h-3" strokeWidth={1.5} />
                          <span>Customize</span>
                        </button>
                        <button
                          type="button"
                          onClick={() => handleDeleteRow(idx)}
                          aria-label={`Remove ${row.target_field} mapping`}
                          className="p-1.5 rounded text-gt-slate hover:text-gt-coral hover:bg-red-50"
                        >
                          <Trash2 className="w-3.5 h-3.5" strokeWidth={1.5} />
                        </button>
                      </div>
                    </div>

                    {/* Inline Customize Popover */}
                    {customizingRow === idx && (
                      <div
                        data-testid={`customize-popover-${idx}`}
                        className="border border-gt-border rounded-md p-4 bg-gt-canvas/50 space-y-3 text-xs"
                      >
                        <div className="flex flex-wrap items-center justify-between gap-2">
                          <span className="font-semibold text-gt-ink">
                            Customize value formatting
                          </span>
                          <select
                            value={kind === "sql_expr" ? "direct" : kind}
                            onChange={(e) =>
                              updateRow(idx, { mapping_kind: e.target.value as MappingKind })
                            }
                            aria-label="Transform rule type"
                            className="border border-gt-border rounded px-2.5 py-1 bg-white text-xs text-gt-ink"
                          >
                            {CUSTOMIZE_OPTIONS.map((opt) => (
                              <option key={opt.value} value={opt.value}>
                                {opt.label}
                              </option>
                            ))}
                          </select>
                        </div>

                        {kind === "merge" && (
                          <div className="space-y-1.5">
                            <div className="text-gt-slate">
                              Choose columns to combine in order:
                            </div>
                            <div className="flex flex-wrap gap-1.5">
                              {(srcFieldNames.length ? srcFieldNames : [row.source_field]).map(
                                (sf) => {
                                  const selected = (
                                    row.source_fields ?? [row.source_field]
                                  ).includes(sf);
                                  return (
                                    <label
                                      key={sf}
                                      className={`px-2.5 py-1 rounded border cursor-pointer text-xs ${
                                        selected
                                          ? "bg-gt-purple text-white border-gt-purple"
                                          : "bg-white text-gt-ink border-gt-border"
                                      }`}
                                    >
                                      <input
                                        type="checkbox"
                                        className="sr-only"
                                        checked={selected}
                                        onChange={() => {
                                          const cur = row.source_fields ?? [row.source_field];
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
                                }
                              )}
                            </div>
                          </div>
                        )}

                        {kind === "split" && (
                          <div className="grid grid-cols-1 sm:grid-cols-2 gap-3">
                            <div>
                              <label className="block text-gt-slate mb-1">Split delimiter</label>
                              <select
                                value={
                                  [" ", ",", "|", "-", "/"].includes(row.split_delimiter ?? " ")
                                    ? (row.split_delimiter ?? " ")
                                    : "__custom__"
                                }
                                onChange={(e) => {
                                  const v = e.target.value;
                                  updateRow(idx, {
                                    split_delimiter: v === "__custom__" ? ":" : v,
                                  });
                                }}
                                aria-label="Split delimiter"
                                data-testid={`split-delim-select-${idx}`}
                                className="w-full border border-gt-border rounded px-2.5 py-1.5 bg-white text-xs text-gt-ink"
                              >
                                <option value=" ">Space</option>
                                <option value=",">Comma (,)</option>
                                <option value="|">Pipe (|)</option>
                                <option value="-">Hyphen (-)</option>
                                <option value="/">Slash (/)</option>
                                <option value="__custom__">Custom</option>
                              </select>
                              {![" ", ",", "|", "-", "/"].includes(row.split_delimiter ?? " ") && (
                                <input
                                  value={row.split_delimiter ?? ""}
                                  onChange={(e) =>
                                    updateRow(idx, { split_delimiter: e.target.value || " " })
                                  }
                                  placeholder="Enter delimiter"
                                  aria-label="Custom split delimiter"
                                  className="mt-1.5 w-full border border-gt-border rounded px-2.5 py-1 bg-white text-xs"
                                />
                              )}
                            </div>
                            <div>
                              <label className="block text-gt-slate mb-1">Keep part</label>
                              <select
                                value={String(row.split_index ?? 1)}
                                onChange={(e) =>
                                  updateRow(idx, { split_index: Number(e.target.value) || 1 })
                                }
                                aria-label="Split part index"
                                data-testid={`split-index-select-${idx}`}
                                className="w-full border border-gt-border rounded px-2.5 py-1.5 bg-white text-xs text-gt-ink"
                              >
                                <option value="1">1st part</option>
                                <option value="2">2nd part</option>
                                <option value="3">3rd part</option>
                                <option value="4">4th part</option>
                                <option value="-1">Last part</option>
                              </select>
                            </div>
                          </div>
                        )}

                        {kind === "constant" && (
                          <div>
                            <label className="block text-gt-slate mb-1">Fixed value</label>
                            <input
                              value={row.constant_value == null ? "" : String(row.constant_value)}
                              onChange={(e) => updateRow(idx, { constant_value: e.target.value })}
                              placeholder="Enter the constant value for every row"
                              className="w-full border border-gt-border rounded px-2.5 py-1.5 bg-white text-xs"
                            />
                          </div>
                        )}

                        {kind === "picklist" && (
                          <div className="space-y-2">
                            <div className="flex items-center justify-between">
                              <span className="text-gt-slate">Match source labels to target values:</span>
                              <button
                                type="button"
                                data-testid={`add-picklist-value-${idx}`}
                                onClick={() => {
                                  const entries = Object.entries(row.picklist_map ?? {});
                                  const nextKey = entries.some(([k]) => k === "")
                                    ? `Value_${entries.length + 1}`
                                    : "";
                                  updateRow(idx, {
                                    picklist_map: {
                                      ...(row.picklist_map ?? {}),
                                      [nextKey]: "",
                                    },
                                  });
                                }}
                                className="px-2 py-1 rounded bg-gt-purple text-white text-[11px] font-medium"
                              >
                                + Add value
                              </button>
                            </div>
                            <div className="grid grid-cols-1 sm:grid-cols-2 gap-2">
                              {Object.entries(row.picklist_map ?? {}).map(([srcVal, tgtVal], pIdx) => (
                                <div
                                  key={pIdx}
                                  data-testid={`picklist-row-${idx}-${pIdx}`}
                                  className="flex items-center gap-1.5 bg-white border border-gt-border rounded px-2 py-1.5"
                                >
                                  <input
                                    value={srcVal}
                                    onChange={(e) => {
                                      const newKey = e.target.value;
                                      const entries = Object.entries(row.picklist_map ?? {});
                                      const nextMap: Record<string, string> = {};
                                      entries.forEach(([k, v], eIdx) => {
                                        nextMap[eIdx === pIdx ? newKey : k] = v;
                                      });
                                      updateRow(idx, { picklist_map: nextMap });
                                    }}
                                    placeholder="Source value"
                                    aria-label={`Source value ${pIdx + 1}`}
                                    data-testid={`picklist-src-${idx}-${pIdx}`}
                                    className="w-full min-w-0 flex-1 border border-gt-border rounded px-2 py-0.5 text-xs text-gt-ink"
                                  />
                                  <ArrowRight className="w-3 h-3 text-gt-teal shrink-0" strokeWidth={1.5} />
                                  <input
                                    value={tgtVal}
                                    onChange={(e) => {
                                      const newVal = e.target.value;
                                      const entries = Object.entries(row.picklist_map ?? {});
                                      const nextMap: Record<string, string> = {};
                                      entries.forEach(([k, v], eIdx) => {
                                        nextMap[k] = eIdx === pIdx ? newVal : v;
                                      });
                                      updateRow(idx, { picklist_map: nextMap });
                                    }}
                                    placeholder="Target value"
                                    aria-label={`Target value ${pIdx + 1}`}
                                    data-testid={`picklist-tgt-${idx}-${pIdx}`}
                                    className="w-full min-w-0 flex-1 border border-gt-border rounded px-2 py-0.5 text-xs text-gt-ink"
                                  />
                                  <button
                                    type="button"
                                    onClick={() => {
                                      const entries = Object.entries(row.picklist_map ?? {});
                                      const nextMap: Record<string, string> = {};
                                      entries.forEach(([k, v], eIdx) => {
                                        if (eIdx !== pIdx) nextMap[k] = v;
                                      });
                                      updateRow(idx, { picklist_map: nextMap });
                                    }}
                                    aria-label={`Remove picklist value ${pIdx + 1}`}
                                    className="p-1 rounded text-gt-slate hover:text-gt-coral shrink-0"
                                  >
                                    <Trash2 className="w-3 h-3" strokeWidth={1.5} />
                                  </button>
                                </div>
                              ))}
                            </div>
                          </div>
                        )}

                        {/* Collapsed technical SQL formula */}
                        <div>
                          <button
                            type="button"
                            onClick={() =>
                              setShowTechFormulaRow((p) => ({ ...p, [idx]: !p[idx] }))
                            }
                            className="inline-flex items-center gap-1 text-[11px] font-medium text-gt-slate hover:text-gt-ink"
                          >
                            {showTechFormulaRow[idx] ? (
                              <ChevronDown className="w-3.5 h-3.5" strokeWidth={1.5} />
                            ) : (
                              <ChevronRight className="w-3.5 h-3.5" strokeWidth={1.5} />
                            )}
                            <span>Show technical details</span>
                          </button>
                          {showTechFormulaRow[idx] && (
                            <div className="mt-2 space-y-1">
                              <label className="block text-[11px] text-gt-slate">
                                Custom SQL expression
                              </label>
                              <input
                                value={row.transform_sql ?? ""}
                                onChange={(e) =>
                                  updateRow(idx, { transform_sql: e.target.value || null })
                                }
                                placeholder="Optional SQL expression"
                                className="w-full border border-gt-border rounded px-2.5 py-1.5 font-mono text-xs bg-white"
                              />
                            </div>
                          )}
                        </div>
                      </div>
                    )}
                  </div>
                );
              })}
            </div>

            <button
              type="button"
              onClick={handleAddMappingRow}
              data-testid="add-mapping-row-btn"
              className="inline-flex items-center gap-1.5 text-xs font-medium text-gt-purple hover:underline"
            >
              <Plus className="w-3.5 h-3.5" strokeWidth={1.5} />
              <span>Add another column match</span>
            </button>
          </div>
        )}

        {/* TAB 2: Preview Data (10 real rows) */}
        {activeTab === "preview" && (
          <div className="space-y-4" data-testid="preview-data-panel">
            <div className="flex flex-wrap items-center justify-between gap-3">
              <div className="text-xs text-gt-slate">
                Showing up to 10 real sample rows before and after formatting.
              </div>
              <div className="flex items-center gap-3">
                <label className="inline-flex items-center gap-1.5 text-xs text-gt-slate cursor-pointer">
                  <input
                    type="checkbox"
                    checked={maskPii}
                    onChange={(e) => setMaskPii(e.target.checked)}
                  />
                  <span>Mask sensitive details</span>
                </label>
                <button
                  type="button"
                  disabled={previewLoading}
                  onClick={() => void runPreview(true)}
                  data-testid="refresh-preview-btn"
                  className="px-3 py-1.5 rounded-md border border-gt-border bg-white text-xs font-medium text-gt-ink hover:bg-gt-canvas inline-flex items-center gap-1.5"
                >
                  <RefreshCw
                    className={`w-3.5 h-3.5 ${previewLoading ? "animate-spin" : ""}`}
                    strokeWidth={1.5}
                  />
                  <span>Refresh preview</span>
                </button>
              </div>
            </div>

            {previewError && (
              <div className="border border-gt-coral/60 bg-red-50/60 rounded-md p-3 text-xs text-gt-ink">
                {previewError}
              </div>
            )}

            <div className="border border-gt-border rounded-md overflow-x-auto">
              <table className="w-full text-left border-collapse text-xs" data-testid="preview-data-table">
                <thead>
                  <tr className="border-b border-gt-border text-[11px] font-semibold">
                    <th className="px-3 py-2 border-r border-gt-border bg-[#f5f3f0] text-gt-slate">
                      #
                    </th>
                    {previewSourceCols.map((sc) => (
                      <th
                        key={`s-${sc}`}
                        className="px-3 py-2 border-r border-gt-border bg-[#f5f3f0] text-gt-slate whitespace-nowrap"
                      >
                        Source: {sc}
                      </th>
                    ))}
                    {previewTargetCols.map((tc, i) => (
                      <th
                        key={`t-${i}-${tc}`}
                        className={`px-3 py-2 border-r border-gt-border bg-[#f4f1f9] text-gt-purpleDark whitespace-nowrap ${
                          i === 0 ? "border-l-2 border-l-gt-purple/30" : ""
                        }`}
                      >
                        Destination: {tc}
                      </th>
                    ))}
                  </tr>
                </thead>
                <tbody className="divide-y divide-gt-border">
                  {(previewData?.rows ?? []).map((row) => (
                    <tr key={row.row_index} className="hover:bg-gt-canvas/40">
                      <td className="px-3 py-2 border-r border-gt-border text-gt-slate">
                        {row.row_index}
                      </td>
                      {previewSourceCols.map((sc) => (
                        <td
                          key={`sv-${row.row_index}-${sc}`}
                          className="px-3 py-2 border-r border-gt-border text-gt-ink"
                        >
                          {row.source_row[sc] == null ? (
                            <span className="text-gt-slate/60">Empty</span>
                          ) : (
                            String(row.source_row[sc])
                          )}
                        </td>
                      ))}
                      {previewTargetCols.map((tc, i) => {
                        const warns = row.cell_warnings[tc] ?? [];
                        const hasIssue = warns.length > 0;
                        const mappedSpec = mappingByTarget.get(tc);
                        const rawSrc =
                          mappedSpec?.source_field && row.source_row[mappedSpec.source_field] != null
                            ? String(row.source_row[mappedSpec.source_field])
                            : null;
                        const rawTgt = row.target_row[tc] != null ? String(row.target_row[tc]) : null;
                        const isChanged =
                          !hasIssue &&
                          rawTgt !== null &&
                          (mappedSpec?.mapping_kind === "merge" ||
                            mappedSpec?.mapping_kind === "constant" ||
                            mappedSpec?.mapping_kind === "split" ||
                            mappedSpec?.mapping_kind === "picklist" ||
                            (rawSrc !== null && rawSrc !== rawTgt));
                        return (
                          <td
                            key={`tv-${row.row_index}-${i}-${tc}`}
                            title={warns.map((w) => w.message).join("; ")}
                            className={`px-3 py-2 border-r border-gt-border ${
                              i === 0 ? "border-l-2 border-l-gt-purple/30" : ""
                            } ${
                              hasIssue
                                ? "bg-amber-50 text-amber-900 font-medium"
                                : isChanged
                                  ? "bg-[#eefafb] text-gt-ink font-medium"
                                  : "text-gt-ink"
                            }`}
                          >
                            <div>
                              {row.target_row[tc] == null ? (
                                <span className="text-gt-slate/60">Empty</span>
                              ) : (
                                String(row.target_row[tc])
                              )}
                            </div>
                            {hasIssue && (
                              <div className="text-[10px] text-amber-800 mt-0.5">
                                {warns[0].message}
                              </div>
                            )}
                          </td>
                        );
                      })}
                    </tr>
                  ))}
                  {(!previewData || previewData.rows.length === 0) && (
                    <tr>
                      <td
                        colSpan={1 + previewSourceCols.length + previewTargetCols.length}
                        className="px-4 py-6 text-center text-gt-slate"
                      >
                        {previewLoading ? "Loading sample rows..." : "No sample rows available."}
                      </td>
                    </tr>
                  )}
                </tbody>
              </table>
            </div>
          </div>
        )}

        {/* TAB 3: Relationships */}
        {activeTab === "relationships" && (
          <div className="space-y-4" data-testid="relationships-panel">
            <div className="space-y-1">
              <h3 className="text-sm font-semibold text-gt-ink">Transfer order &amp; table links</h3>
              <p className="text-xs text-gt-slate">
                Parent tables are created before child tables so references stay intact. Circular
                links are updated in a safe two-step pass.
              </p>
            </div>

            {plan && plan.phases.length > 0 ? (
              <div className="grid grid-cols-1 sm:grid-cols-3 gap-3">
                {plan.phases.map((phase) => (
                  <div
                    key={phase.phase_index}
                    className="border border-gt-border rounded-md p-3 bg-gt-canvas/40 text-xs"
                  >
                    <div className="text-[11px] font-medium text-gt-teal">
                      {phase.mode === "patch"
                        ? "Step 2: Link circular references"
                        : "Create records"}
                    </div>
                    <div className="font-semibold text-gt-ink mt-1">{phase.entity}</div>
                  </div>
                ))}
              </div>
            ) : (
              <div
                data-testid="relationships-empty-safe-card"
                className="border border-gt-teal/50 bg-teal-50/50 rounded-md p-4 flex items-center gap-2.5 text-xs text-gt-ink"
              >
                <CheckCircle2 className="w-4 h-4 text-gt-teal shrink-0" strokeWidth={1.75} />
                <span>
                  No conflicting links found — your tables will transfer in safe order.
                </span>
              </div>
            )}

            <div className="border-t border-gt-border pt-4 space-y-3">
              <div className="flex items-center justify-between gap-2">
                <span className="text-xs font-medium text-gt-ink">
                  Check for hidden links between source tables
                </span>
                <button
                  type="button"
                  disabled={scanningLinks}
                  onClick={() => void handleScanRelationships()}
                  className="px-3 py-1.5 rounded-md border border-gt-purple text-gt-purple text-xs font-medium hover:bg-purple-50"
                >
                  {scanningLinks ? "Scanning..." : "Find hidden links"}
                </button>
              </div>
              {relMessage && <p className="text-xs text-gt-slate">{relMessage}</p>}
              {linkProposals.map((edge) => (
                <div
                  key={`${edge.source_entity}.${edge.source_col}->${edge.target_entity}.${edge.target_col}`}
                  className="flex items-center justify-between gap-2 border border-gt-border rounded-md px-3 py-2 text-xs"
                >
                  <span>
                    {edge.source_entity}.{edge.source_col} matches {edge.target_entity}.
                    {edge.target_col} ({Math.round(edge.overlap_ratio * 100)}% overlap)
                  </span>
                  <button
                    type="button"
                    onClick={() => void handleConfirmRelationship(edge)}
                    className="px-3 py-1 rounded bg-gt-purple text-white font-medium"
                  >
                    Confirm link
                  </button>
                </div>
              ))}
            </div>
          </div>
        )}
      </section>

      {advanceError && (
        <div
          data-testid="step2-error"
          className="border border-gt-coral/60 bg-red-50/60 rounded-md p-4 text-xs text-gt-ink flex items-center gap-2"
        >
          <AlertCircle className="w-4 h-4 text-gt-coral shrink-0" strokeWidth={1.75} />
          <span>{advanceError}</span>
        </div>
      )}

        {(hasDuplicateTargets || hasEmptyMappings) && (
          <div
            data-testid="mapping-continue-guard-hint"
            className="border border-gt-coral/50 bg-red-50/50 rounded-md px-4 py-2.5 text-xs text-gt-coral font-medium flex items-center gap-2"
          >
            <AlertCircle className="w-4 h-4 shrink-0" strokeWidth={1.75} />
            <span>
              {hasDuplicateTargets
                ? "Each destination column can only be mapped once. Resolve duplicate targets to continue."
                : "Map at least one source column to a destination column before continuing."}
            </span>
          </div>
        )}
      </div>

      {/* Bottom Action Bar */}
      <div
        data-testid="step2-footer-bar"
        className="mt-auto sticky bottom-0 bg-gt-canvas/95 backdrop-blur-sm border-t border-gt-border py-4 z-10 flex items-center justify-between"
      >
        <button
          type="button"
          onClick={onBack}
          data-testid="step2-back-btn"
          className="px-4 py-2 rounded-md border border-gt-border bg-white text-sm font-medium text-gt-ink hover:bg-gt-canvas inline-flex items-center gap-1.5"
        >
          <ArrowLeft className="w-4 h-4" strokeWidth={1.5} />
          <span>Back</span>
        </button>

        <button
          type="button"
          disabled={advancing || hasDuplicateTargets || hasEmptyMappings}
          onClick={() => void handleContinue()}
          data-testid="continue-to-clean-btn"
          className="px-5 py-2.5 rounded-md bg-gt-purple hover:bg-gt-purpleDark text-white text-sm font-semibold inline-flex items-center gap-2 disabled:opacity-50"
        >
          {advancing && <Loader2 className="w-4 h-4 animate-spin" strokeWidth={1.5} />}
          <span>Continue to Clean &amp; Review →</span>
        </button>
      </div>
    </div>
  );
}
