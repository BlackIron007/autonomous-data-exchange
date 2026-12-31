"use client";

import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import {
  AlertCircle,
  AlertTriangle,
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
  Search,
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
  FieldSchema,
  FinancialControl,
  InScopeFkLink,
  MappingKind,
  MappingPreviewResponse,
  MigrationPlan,
  ProposedForeignKeyEdge,
  RunEvent,
  RunProgress,
  RunSummary,
  StaleArtifactHashError,
  StudioTransport,
} from "@/types/studio";
import { FinancialControls } from "./FinancialControls";
import { FooterErrorBanner, splitErrorMessage } from "./FooterErrorBanner";

function financialBindings(mapping: CompiledMappingProposal["mapping_spec"]) {
  return JSON.stringify(mapping.entities.flatMap(entity => {
    const field = (name?: string | null) => {
      if (!name) return null;
      const rule = entity.field_mappings.find(item => item.target_field === name);
      if (!rule) return null;
      return [
        name, rule.source_fields?.length ? rule.source_fields : [rule.source_field],
        rule.mapping_kind ?? "direct", Object.entries(rule.picklist_map ?? {}).sort(),
      ];
    };
    return (entity.financial_controls ?? []).map(check => [
      entity.source_entity, entity.target_entity, field(check.amount_field),
      check.precision, check.scale, field(check.currency_field), check.fixed_currency ?? null,
    ]);
  }));
}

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
  events?: RunEvent[];
  liveProgress?: RunProgress | null;
  onBack: () => void;
  onToast?: (message: string, tone?: "success" | "info" | "error") => void;
  onCompleteStep2: (result: {
    mappingSpec: CompiledMappingProposal["mapping_spec"];
    runSummary: RunSummary;
  }) => void;
}

type Step2Tab = "match" | "preview" | "relationships";
type ColumnFilterMode = "all" | "customized" | "issues" | "warnings";
type PreviewViewMode = "formatted" | "source" | "compare";

const COLUMN_PAGE_SIZE = 25;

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
  events = [],
  liveProgress = null,
  onBack,
  onToast,
  onCompleteStep2,
}: Step2MatchFieldsProps) {
  const [activeTab, setActiveTab] = useState<Step2Tab>("match");
  const [selectedIdx, setSelectedIdx] = useState(0);
  const [entityComboQuery, setEntityComboQuery] = useState("");
  const [entityComboOpen, setEntityComboOpen] = useState(false);
  const [showAllPass1Entities, setShowAllPass1Entities] = useState(false);
  const [inScopeLinks, setInScopeLinks] = useState<InScopeFkLink[] | null>(null);
  const [linksSearch, setLinksSearch] = useState("");
  const [onlyActiveEntityLinks, setOnlyActiveEntityLinks] = useState(false);
  const continueTokenRef = useRef(0);
  const eventsRef = useRef<RunEvent[]>(events);
  eventsRef.current = events;
  const [columnSearch, setColumnSearch] = useState("");
  const [columnFilter, setColumnFilter] = useState<ColumnFilterMode>("all");
  const [columnPage, setColumnPage] = useState(0);
  const schemaCacheRef = useRef<Map<string, EntitySchema>>(new Map());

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
  const [checks, setChecks] = useState<Record<string, FinancialControl[]>>({});
  const activeChecks = checks[activeSourceName] ?? activeEntitySpec?.financial_controls;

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
  const [previewViewMode, setPreviewViewMode] = useState<PreviewViewMode>("formatted");
  const [maskPii, setMaskPii] = useState(true);
  const previewCacheRef = useRef<Map<string, MappingPreviewResponse>>(new Map());

  // Relationships / hidden links
  const [linkProposals, setLinkProposals] = useState<ProposedForeignKeyEdge[]>([]);
  const [scanningLinks, setScanningLinks] = useState(false);
  const [relMessage, setRelMessage] = useState<string | null>(null);
  const [relNote, setRelNote] = useState<string | null>(null);

  // Save & Advance
  const [advancing, setAdvancing] = useState(false);
  const [profilingProgress, setProfilingProgress] = useState<RunProgress | null>(null);
  const [advanceError, setAdvanceError] = useState<{
    summary: string;
    technical: string | null;
  } | null>(null);

  const loadSchemasAndPlan = useCallback(async () => {
    if (!activeSourceName || !activeTargetName) return;
    const srcKey = `${sourceConnId}:${activeSourceName}`;
    const tgtKey = `${targetConnId}:${activeTargetName}`;
    const cachedSrc = schemaCacheRef.current.get(srcKey) ?? null;
    const cachedTgt = schemaCacheRef.current.get(tgtKey) ?? null;

    const [sDetail, tDetail, gate1] = await Promise.all([
      cachedSrc
        ? Promise.resolve(cachedSrc)
        : transport.getEntityDetail(sourceConnId, activeSourceName).catch(() => null),
      cachedTgt
        ? Promise.resolve(cachedTgt)
        : transport.getEntityDetail(targetConnId, activeTargetName).catch(() => null),
      runId ? transport.getGateArtifact(runId, "schema_approval").catch(() => null) : Promise.resolve(null),
    ]);
    if (sDetail) schemaCacheRef.current.set(srcKey, sDetail);
    if (tDetail) schemaCacheRef.current.set(tgtKey, tDetail);
    setSourceSchema(sDetail);
    setTargetSchema(tDetail);
    if (gate1?.payload?.plan) {
      setPlan(gate1.payload.plan as MigrationPlan);
    }
    if (Array.isArray(gate1?.payload?.in_scope_links)) {
      setInScopeLinks(gate1.payload.in_scope_links as InScopeFkLink[]);
    }
  }, [transport, sourceConnId, targetConnId, activeSourceName, activeTargetName, runId]);

  useEffect(() => {
    void loadSchemasAndPlan();
    setCustomizingRow(null);
  }, [loadSchemasAndPlan]);

  useEffect(() => {
    setColumnPage(0);
    setColumnSearch("");
    setColumnFilter("all");
  }, [activeSourceName]);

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
    const srcDefault = srcFieldNames[0] ?? sourceSchema?.fields[0]?.name ?? "";
    const usedTargets = new Set(activeMappings.map((m) => m.target_field));
    const tgtDefault =
      tgtFieldNames.find((n) => !usedTargets.has(n)) ??
      tgtFieldNames[0] ??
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
        schemaCacheRef.current.set(`${sourceConnId}:${targetEntityName}`, res.entity);
        setSourceSchema(res.entity);
      } else {
        schemaCacheRef.current.set(`${targetConnId}:${targetEntityName}`, res.entity);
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
          ...(checks[em.source_entity] && { financial_controls: checks[em.source_entity] }),
        };
      }),
    };
  }, [initialMappingSpec.entities, historyByEntity, checks]);

  const mappingSignature = useMemo(
    () =>
      JSON.stringify(
        activeMappings.map((m) => [
          m.target_field,
          m.source_field,
          m.source_fields,
          m.picklist_map,
          m.mapping_kind,
          m.constant_value,
          m.transform_sql,
          m.default_if_empty,
          m.picklist_default,
        ])
      ),
    [activeMappings]
  );

  const runPreview = useCallback(
    async (forceRefresh = false) => {
      if (!activeSourceName || !activeTargetName) return;
      const cacheKey = `${sourceConnId}::${targetConnId}::${activeSourceName}::${activeTargetName}::${maskPii}::${mappingSignature}::${JSON.stringify(activeChecks)}`;
      if (!forceRefresh) {
        const cached = previewCacheRef.current.get(cacheKey);
        if (cached) {
          setPreviewData(cached);
          setPreviewError(null);
          return;
        }
      }
      setPreviewLoading(true);
      setPreviewError(null);
      try {
        const res = await transport.previewMapping({
          source_conn_id: sourceConnId,
          target_conn_id: targetConnId,
          entity_mapping: {
            ...activeEntitySpec,
            financial_controls: activeChecks,
            field_mappings: activeMappings,
          },
          redact_pii: maskPii,
          sample_size: 10,
          refresh: forceRefresh,
        });
        previewCacheRef.current.set(cacheKey, res);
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
      activeChecks,
      activeMappings,
      maskPii,
      mappingSignature,
    ]
  );

  useEffect(() => {
    if (activeTab === "preview") {
      void runPreview(false);
    } else if (
      sourceSchema !== null &&
      targetSchema !== null &&
      activeMappings.length > 0
    ) {
      void runPreview(false);
    }
  }, [activeTab, sourceSchema, targetSchema, activeMappings.length, runPreview]);

  const handleScanRelationships = async () => {
    setScanningLinks(true);
    setRelMessage(null);
    setRelNote(null);
    let timeoutHandle: ReturnType<typeof setTimeout> | null = null;
    try {
      const selectedEntities = initialMappingSpec.entities.map((e) => e.source_entity);
      const res = await Promise.race([
        transport.analyzeForensics(sourceConnId, selectedEntities),
        new Promise<never>((_, reject) => {
          timeoutHandle = setTimeout(
            () =>
              reject(
                new Error("Scanning for hidden links took longer than 20s and was stopped safely.")
              ),
            20000
          );
        }),
      ]);
      setLinkProposals(res.proposals);
      const noteText = res.note?.trim() || null;
      if (res.proposals.length === 0) {
        const sampled = res.sampled_entities ?? 0;
        const checkedPart =
          sampled > 0
            ? `checked ${sampled} table${sampled === 1 ? "" : "s"}; `
            : "";
        const activePart = `${stableInScopeLinks.length} schema link${stableInScopeLinks.length === 1 ? "" : "s"} already active`;
        setRelMessage(`No additional hidden links found (${checkedPart}${activePart})`);
        setRelNote(noteText && !/no additional|no hidden/i.test(noteText) ? noteText : null);
      } else {
        setRelMessage(
          `Found ${res.proposals.length} hidden link${res.proposals.length === 1 ? "" : "s"}`
        );
        setRelNote(noteText);
      }
    } catch (err) {
      setRelMessage(err instanceof Error ? err.message : "Could not scan links.");
      setRelNote(null);
    } finally {
      if (timeoutHandle) clearTimeout(timeoutHandle);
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
      schemaCacheRef.current.delete(`${sourceConnId}:${activeSourceName}`);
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
    const token = ++continueTokenRef.current;
    setAdvancing(true);
    setAdvanceError(null);
    try {
      const updatedSpec = buildCurrentMappingSpec();
      for (const entity of updatedSpec.entities) {
        const mapped = new Set(entity.field_mappings.map(field => field.target_field));
        for (const check of entity.financial_controls ?? []) {
          if (!mapped.has(check.amount_field) || !Number.isInteger(check.precision) ||
            !Number.isInteger(check.scale) || check.precision < 1 || check.precision > 38 ||
            check.scale < 0 || check.scale > check.precision ||
            (check.fixed_currency != null ? !/^[A-Z]{3}$/.test(check.fixed_currency) :
              !mapped.has(check.currency_field ?? "") || check.currency_field === check.amount_field)) {
            throw new Error(`Complete the financial checks for ${entity.source_entity}. Choose mapped fields, precision from 1 to 38 and scale from 0 to precision.`);
          }
        }
      }
      const financialReview = [...initialMappingSpec.entities, ...updatedSpec.entities]
        .some(entity => entity.financial_controls?.length);
      const saved = await transport.updateMapping("studio-active-map", {
        mapping: updatedSpec,
        run_id: runId || null,
      });
      if (continueTokenRef.current !== token) return;

      // Always fetch the latest server artifact hash immediately prior to /approve
      const latestGate1 = await transport.getGateArtifact(runId, "schema_approval");
      if (continueTokenRef.current !== token) return;
      if (financialReview) {
        const reviewed = financialBindings(updatedSpec);
        const pending = latestGate1.payload.mapping as CompiledMappingProposal["mapping_spec"] | undefined;
        if (!saved.gate1_artifact_hash || saved.gate1_artifact_hash !== latestGate1.artifact_hash ||
          !pending || financialBindings(saved.mapping) !== reviewed ||
          financialBindings(pending) !== reviewed) {
          throw new Error("The saved financial mapping changed. Review the mapping before approval.");
        }
      }
      try {
        await transport.approveGate(runId, {
          gate: "schema_approval",
          approver: "studio-operator",
          expected_artifact_hash: latestGate1.artifact_hash,
        });
      } catch (err) {
        if (err instanceof StaleArtifactHashError && !financialReview) {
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
      if (continueTokenRef.current !== token) return;

      const firstSummary = await transport.resumeRun(runId, { background: true });
      if (continueTokenRef.current !== token) return;
      let summary = firstSummary;
      const firstProg = summary.live_progress ?? summary.progress;
      if (firstProg && firstProg.phase === "profiling") {
        setProfilingProgress(firstProg);
      }
      const isPendingProfiling = (st: string) =>
        st === "RUNNING" || st === "DISCOVERING" || st === "PROFILING" || st === "SIMULATING";
      while (isPendingProfiling(summary.state)) {
        const latestEvt = [...eventsRef.current]
          .reverse()
          .find((ev) => ev.event_type === "PROGRESS_UPDATED");
        if (latestEvt?.payload && latestEvt.payload.phase === "profiling") {
          setProfilingProgress(latestEvt.payload as unknown as RunProgress);
        }
        await new Promise((resolve) => setTimeout(resolve, 650));
        if (continueTokenRef.current !== token) return;
        summary = await transport.getRunSummary(runId);
        const pollProg = summary.live_progress ?? summary.progress;
        if (pollProg && pollProg.phase === "profiling") {
          setProfilingProgress(pollProg);
        } else {
          const evProgress = [...eventsRef.current]
            .reverse()
            .find((ev) => ev.event_type === "PROGRESS_UPDATED");
          if (evProgress?.payload && evProgress.payload.phase === "profiling") {
            setProfilingProgress(evProgress.payload as unknown as RunProgress);
          }
        }
      }
      if (summary.state === "FAILED") {
        throw new Error(summary.error || "Could not complete duplicate and data review.");
      }
      if (continueTokenRef.current !== token) return;
      onCompleteStep2({
        mappingSpec: updatedSpec,
        runSummary: summary,
      });
    } catch (err) {
      if (continueTokenRef.current !== token) return;
      const split = splitErrorMessage(
        err,
        "Could not save field matches and continue."
      );
      setAdvanceError(split);
      onToast?.(split.summary, "error");
    } finally {
      if (continueTokenRef.current === token) {
        setAdvancing(false);
        setProfilingProgress(null);
      }
    }
  };

  const stableInScopeLinks = useMemo<InScopeFkLink[]>(() => {
    if (inScopeLinks !== null) {
      return inScopeLinks;
    }
    const seen = new Set<string>();
    const fallback: InScopeFkLink[] = [];
    for (const fk of sourceSchema?.foreign_keys ?? []) {
      const key = `${activeSourceName}|${fk.source_field}|${fk.target_entity}|${fk.target_field}`;
      if (!seen.has(key)) {
        seen.add(key);
        fallback.push({
          child_entity: activeSourceName,
          child_field: fk.source_field,
          parent_entity: fk.target_entity,
          parent_field: fk.target_field,
        });
      }
    }
    for (const fk of targetSchema?.foreign_keys ?? []) {
      const key = `${activeTargetName}|${fk.source_field}|${fk.target_entity}|${fk.target_field}`;
      if (!seen.has(key)) {
        seen.add(key);
        fallback.push({
          child_entity: activeTargetName,
          child_field: fk.source_field,
          parent_entity: fk.target_entity,
          parent_field: fk.target_field,
        });
      }
    }
    return fallback;
  }, [inScopeLinks, sourceSchema, targetSchema, activeSourceName, activeTargetName]);

  const filteredInScopeLinks = useMemo(() => {
    const q = linksSearch.trim().toLowerCase();
    return stableInScopeLinks.filter((lnk) => {
      if (
        onlyActiveEntityLinks &&
        lnk.child_entity !== activeSourceName &&
        lnk.parent_entity !== activeSourceName
      ) {
        return false;
      }
      if (!q) return true;
      return (
        lnk.child_entity.toLowerCase().includes(q) ||
        lnk.child_field.toLowerCase().includes(q) ||
        lnk.parent_entity.toLowerCase().includes(q) ||
        lnk.parent_field.toLowerCase().includes(q)
      );
    });
  }, [stableInScopeLinks, linksSearch, onlyActiveEntityLinks, activeSourceName]);

  const hasLinksOrCycles = useMemo(() => {
    const hasCycles = (plan?.sccs.length ?? 0) > 0;
    const hasPatch = (plan?.phases ?? []).some((p) => p.mode === "patch");
    const hasFks =
      stableInScopeLinks.length > 0 ||
      (sourceSchema?.foreign_keys.length ?? 0) > 0 ||
      (targetSchema?.foreign_keys.length ?? 0) > 0;
    return hasCycles || hasPatch || hasFks;
  }, [plan, sourceSchema, targetSchema, stableInScopeLinks.length]);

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

  const srcFieldNames = useMemo(
    () => (sourceSchema?.fields ?? []).map((f) => f.name).filter((name) => name !== "__row_id"),
    [sourceSchema]
  );
  const isLiveExternalTarget = targetProtocol !== "file_export";
  const isWritableTargetField = useCallback(
    (f: FieldSchema) => {
      if (!isLiveExternalTarget) return f.name !== "__row_id";
      return f.name !== "__row_id" && f.writable !== false && !f.read_only && !f.is_auto_number;
    },
    [isLiveExternalTarget]
  );
  const tgtFieldNames = useMemo(() => {
    const fields = targetSchema?.fields ?? [];
    const eligible = fields.filter(isWritableTargetField).map((f) => f.name);
    if (eligible.length > 0) return eligible;
    return fields.map((f) => f.name).filter((name) => name !== "__row_id");
  }, [targetSchema, isWritableTargetField]);

  const isRowCustomized = useCallback((row: EditableFieldMapping) => {
    return Boolean(
      row.editedManually ||
        (row.mapping_kind && row.mapping_kind !== "direct") ||
        (row.transform_sql && row.transform_sql.trim()) ||
        (row.default_if_empty && row.default_if_empty.trim())
    );
  }, []);

  const { previewWarningCount, previewWarnFields, previewWarnFieldList } = useMemo(() => {
    const warnFields = new Set<string>();
    let totalWarns = 0;
    for (const r of previewData?.rows ?? []) {
      for (const [col, list] of Object.entries(r.cell_warnings ?? {})) {
        if (Array.isArray(list) && list.length > 0) {
          warnFields.add(col);
          totalWarns += list.length;
        }
      }
    }
    return {
      previewWarningCount: totalWarns,
      previewWarnFields: warnFields,
      previewWarnFieldList: Array.from(warnFields),
    };
  }, [previewData]);

  const isRowDataWarning = useCallback(
    (row: EditableFieldMapping) =>
      Boolean(row.target_field && previewWarnFields.has(row.target_field)),
    [previewWarnFields]
  );

  const isRowIssue = useCallback(
    (row: EditableFieldMapping) =>
      Boolean(
        (row.target_field && (targetCounts.get(row.target_field) ?? 0) > 1) ||
          row.needs_review ||
          (row.target_field && previewWarnFields.has(row.target_field))
      ),
    [targetCounts, previewWarnFields]
  );

  const customizedColCount = useMemo(
    () => activeMappings.filter((r) => isRowCustomized(r)).length,
    [activeMappings, isRowCustomized]
  );
  const issueColCount = useMemo(
    () => activeMappings.filter((r) => isRowIssue(r)).length,
    [activeMappings, isRowIssue]
  );
  const dataWarnColCount = useMemo(
    () => activeMappings.filter((r) => isRowDataWarning(r)).length,
    [activeMappings, isRowDataWarning]
  );

  const filteredMappingEntries = useMemo(() => {
    const needle = columnSearch.trim().toLowerCase();
    const out: Array<{ row: EditableFieldMapping; idx: number }> = [];
    activeMappings.forEach((row, idx) => {
      if (columnFilter === "customized" && !isRowCustomized(row)) return;
      if (columnFilter === "issues" && !isRowIssue(row)) return;
      if (columnFilter === "warnings" && !isRowDataWarning(row)) return;
      if (needle) {
        const srcText = (
          row.source_fields && row.source_fields.length > 0
            ? row.source_fields.join(" ")
            : row.source_field ?? ""
        ).toLowerCase();
        const tgtText = (row.target_field ?? "").toLowerCase();
        if (!srcText.includes(needle) && !tgtText.includes(needle)) return;
      }
      out.push({ row, idx });
    });
    return out;
  }, [activeMappings, columnSearch, columnFilter, isRowCustomized, isRowIssue]);

  const totalColPages = Math.max(1, Math.ceil(filteredMappingEntries.length / COLUMN_PAGE_SIZE));
  const currentColPage = Math.min(columnPage, totalColPages - 1);
  const pagedMappingEntries = filteredMappingEntries.slice(
    currentColPage * COLUMN_PAGE_SIZE,
    (currentColPage + 1) * COLUMN_PAGE_SIZE
  );
  const pageStartNum =
    filteredMappingEntries.length === 0 ? 0 : currentColPage * COLUMN_PAGE_SIZE + 1;
  const pageEndNum = Math.min(
    (currentColPage + 1) * COLUMN_PAGE_SIZE,
    filteredMappingEntries.length
  );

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

  const previewCompareCols = useMemo(() => {
    const rows = previewData?.rows ?? [];
    const out: Array<{
      targetCol: string;
      sourceLabel: string;
      sourceCol: string | null;
    }> = [];
    for (const m of activeMappings) {
      const tc = m.target_field;
      if (!tc) continue;
      const sc =
        m.source_fields && m.source_fields.length > 0
          ? m.source_fields[0]
          : m.source_field || null;
      const hasChangeOrRule =
        (m.mapping_kind && m.mapping_kind !== "direct") ||
        Boolean(m.transform_sql && m.transform_sql.trim()) ||
        Boolean(m.default_if_empty && m.default_if_empty.trim()) ||
        rows.some((r) => {
          const warns = r.cell_warnings[tc];
          if (warns && warns.length > 0) return true;
          const sv = sc && r.source_row[sc] != null ? String(r.source_row[sc]) : "";
          const tv = r.target_row[tc] != null ? String(r.target_row[tc]) : "";
          return sc ? sv !== tv : tv !== "";
        });
      if (hasChangeOrRule) {
        out.push({
          targetCol: tc,
          sourceLabel:
            m.mapping_kind === "constant" ? `${tc} (Before)` : `${sc ?? tc} (Before)`,
          sourceCol: sc,
        });
      }
    }
    return out;
  }, [activeMappings, previewData]);

  const comboboxFilteredEntities = useMemo(() => {
    const needle = entityComboQuery.trim().toLowerCase();
    return initialMappingSpec.entities
      .map((em, idx) => ({ em, idx }))
      .filter(({ em }) => {
        if (!needle) return true;
        return (
          em.source_entity.toLowerCase().includes(needle) ||
          em.target_entity.toLowerCase().includes(needle)
        );
      });
  }, [initialMappingSpec.entities, entityComboQuery]);

  const selectEntityFromCombo = (idx: number) => {
    setSelectedIdx(idx);
    setEntityComboQuery("");
    setEntityComboOpen(false);
  };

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
            {initialMappingSpec.entities.length >= 2 && (
              <span
                data-testid="entity-switcher-counter"
                className="text-xs text-gt-slate font-medium"
              >
                Table {selectedIdx + 1} of {initialMappingSpec.entities.length}
              </span>
            )}
          </div>
          {initialMappingSpec.entities.length === 1 ? (
            <div className="flex flex-wrap items-center gap-2">
              <div
                data-testid={`switch-entity-${initialMappingSpec.entities[0].source_entity}`}
                className="px-3 py-1.5 rounded-md text-xs font-medium border bg-gt-canvas/60 text-gt-ink border-gt-border inline-flex items-center gap-1.5"
              >
                <span>{initialMappingSpec.entities[0].source_entity}</span>
                <ArrowRight className="w-3 h-3 opacity-70" strokeWidth={1.5} />
                <span>{initialMappingSpec.entities[0].target_entity}</span>
              </div>
            </div>
          ) : (
            <div className="flex flex-wrap items-center gap-2">
              <div className="relative">
                <Search
                  className="w-3.5 h-3.5 text-gt-slate absolute left-2.5 top-1/2 -translate-y-1/2 pointer-events-none"
                  strokeWidth={1.5}
                />
                <input
                  type="text"
                  role="combobox"
                  aria-expanded={entityComboOpen}
                  aria-label="Search or switch table"
                  value={
                    entityComboOpen
                      ? entityComboQuery
                      : `${activeSourceName} (${selectedIdx + 1} of ${initialMappingSpec.entities.length})`
                  }
                  onFocus={() => {
                    setEntityComboOpen(true);
                    setEntityComboQuery("");
                  }}
                  onChange={(e) => {
                    setEntityComboQuery(e.target.value);
                    setEntityComboOpen(true);
                  }}
                  onKeyDown={(e) => {
                    if (e.key === "Enter" && comboboxFilteredEntities.length > 0) {
                      e.preventDefault();
                      selectEntityFromCombo(comboboxFilteredEntities[0].idx);
                    } else if (e.key === "Escape") {
                      setEntityComboOpen(false);
                      setEntityComboQuery("");
                    }
                  }}
                  onBlur={() => {
                    setTimeout(() => setEntityComboOpen(false), 150);
                  }}
                  data-testid="entity-combobox-input"
                  placeholder="Search or select table..."
                  className="border border-gt-border rounded-md pl-8 pr-3 py-1.5 text-xs bg-white text-gt-ink w-72 focus:outline-none focus:ring-2 focus:ring-gt-purple/30"
                />
                {entityComboOpen && (
                  <div
                    data-testid="entity-combobox-menu"
                    className="absolute left-0 mt-1 w-80 max-h-64 overflow-y-auto bg-white border border-gt-border rounded-md shadow-lg z-30 divide-y divide-gt-border/50"
                  >
                    <div className="px-2.5 py-1 text-[10px] font-medium text-gt-slate bg-gt-canvas flex items-center justify-between">
                      <span>
                        {comboboxFilteredEntities.length} of{" "}
                        {initialMappingSpec.entities.length} tables
                      </span>
                      <span>Click or press Enter</span>
                    </div>
                    {comboboxFilteredEntities.length === 0 ? (
                      <div className="px-3 py-2.5 text-xs text-gt-slate">
                        No matching table found.
                      </div>
                    ) : (
                      comboboxFilteredEntities.map(({ em, idx }) => (
                        <button
                          key={em.source_entity}
                          type="button"
                          onMouseDown={(e) => {
                            e.preventDefault();
                            selectEntityFromCombo(idx);
                          }}
                          data-testid={`entity-combobox-option-${em.source_entity}`}
                          className={`w-full text-left px-3 py-2 text-xs flex items-center justify-between gap-2 hover:bg-gt-canvas ${
                            idx === selectedIdx
                              ? "bg-gt-purpleTint/50 font-semibold text-gt-purple"
                              : "text-gt-ink"
                          }`}
                        >
                          <span className="truncate">{em.source_entity}</span>
                          {em.target_entity !== em.source_entity && (
                            <span className="text-[10px] text-gt-slate truncate">
                              to {em.target_entity}
                            </span>
                          )}
                        </button>
                      ))
                    )}
                  </div>
                )}
              </div>
              <button
                type="button"
                disabled={selectedIdx <= 0}
                onClick={() => selectEntityFromCombo(Math.max(0, selectedIdx - 1))}
                data-testid="entity-prev-btn"
                className="px-2.5 py-1.5 rounded-md border border-gt-border bg-white text-xs font-medium text-gt-ink hover:bg-gt-canvas disabled:opacity-40"
              >
                Previous
              </button>
              <button
                type="button"
                disabled={selectedIdx >= initialMappingSpec.entities.length - 1}
                onClick={() =>
                  selectEntityFromCombo(
                    Math.min(initialMappingSpec.entities.length - 1, selectedIdx + 1)
                  )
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
              {(() => {
                const count = Math.max(
                  previewWarningCount,
                  (previewData?.warning_count ?? 0) + (previewData?.error_count ?? 0)
                );
                if (count <= 0) return null;
                return (
                  <span
                    data-testid="preview-tab-warning-badge"
                    className={`ml-1 px-1.5 py-0.5 rounded-full text-[10px] font-semibold ${
                      activeTab === "preview"
                        ? "bg-gt-amber text-white"
                        : "bg-amber-100 text-amber-800 border border-amber-300"
                    }`}
                  >
                    · {count} {count === 1 ? "issue" : "issues"} on {activeSourceName}
                  </span>
                );
              })()}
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
            <FinancialControls
              key={activeSourceName}
              controls={activeChecks ?? []}
              fields={[...new Set(activeMappings.map(m => m.target_field).filter(Boolean))]}
              onChange={next => setChecks(prev => ({ ...prev, [activeSourceName]: next }))}
            />
            {/* Compact Column Toolbar */}
            <div
              data-testid="column-toolbar"
              className="flex flex-wrap items-center justify-between gap-2.5 bg-gt-canvas/40 border border-gt-border rounded-md px-3 py-2"
            >
              <div className="flex flex-wrap items-center gap-2">
                <div className="relative">
                  <Search
                    className="w-3.5 h-3.5 text-gt-slate absolute left-2.5 top-1/2 -translate-y-1/2 pointer-events-none"
                    strokeWidth={1.5}
                  />
                  <input
                    type="text"
                    value={columnSearch}
                    onChange={(e) => {
                      setColumnSearch(e.target.value);
                      setColumnPage(0);
                    }}
                    placeholder="Search columns..."
                    data-testid="column-search-input"
                    className="pl-8 pr-2.5 py-1.5 border border-gt-border rounded-md bg-white text-xs text-gt-ink w-48 sm:w-56"
                  />
                </div>
                <div className="inline-flex rounded-md border border-gt-border bg-white p-0.5 text-[11px]">
                  <button
                    type="button"
                    onClick={() => {
                      setColumnFilter("all");
                      setColumnPage(0);
                    }}
                    data-testid="column-filter-all"
                    className={`px-2.5 py-1 rounded font-medium ${
                      columnFilter === "all"
                        ? "bg-gt-purple text-white"
                        : "text-gt-slate hover:text-gt-ink"
                    }`}
                  >
                    All ({activeMappings.length})
                  </button>
                  <button
                    type="button"
                    onClick={() => {
                      setColumnFilter("customized");
                      setColumnPage(0);
                    }}
                    data-testid="column-filter-customized"
                    className={`px-2.5 py-1 rounded font-medium ${
                      columnFilter === "customized"
                        ? "bg-gt-purple text-white"
                        : "text-gt-slate hover:text-gt-ink"
                    }`}
                  >
                    Customized ({customizedColCount})
                  </button>
                  <button
                    type="button"
                    onClick={() => {
                      setColumnFilter("issues");
                      setColumnPage(0);
                    }}
                    data-testid="column-filter-issues"
                    className={`px-2.5 py-1 rounded font-medium ${
                      columnFilter === "issues"
                        ? "bg-gt-purple text-white"
                        : "text-gt-slate hover:text-gt-ink"
                    }`}
                  >
                    Issues ({issueColCount})
                  </button>
                  {(dataWarnColCount > 0 || columnFilter === "warnings") && (
                    <button
                      type="button"
                      onClick={() => {
                        setColumnFilter("warnings");
                        setColumnPage(0);
                      }}
                      data-testid="column-filter-warnings"
                      className={`px-2.5 py-1 rounded font-medium ${
                        columnFilter === "warnings"
                          ? "bg-gt-amber text-gt-ink"
                          : "text-amber-800 hover:bg-amber-50"
                      }`}
                    >
                      Data warnings ({dataWarnColCount})
                    </button>
                  )}
                </div>
              </div>

              <div className="flex items-center gap-2 text-xs text-gt-slate">
                <span data-testid="columns-page-summary">
                  Showing {pageStartNum}–{pageEndNum} of {filteredMappingEntries.length} columns
                </span>
                {totalColPages > 1 && (
                  <div className="inline-flex items-center gap-1">
                    <button
                      type="button"
                      disabled={currentColPage <= 0}
                      onClick={() => setColumnPage((p) => Math.max(0, p - 1))}
                      data-testid="columns-prev-btn"
                      className="px-2 py-1 rounded border border-gt-border bg-white text-[11px] font-medium text-gt-ink hover:bg-gt-canvas disabled:opacity-40"
                    >
                      Prev
                    </button>
                    <button
                      type="button"
                      disabled={currentColPage >= totalColPages - 1}
                      onClick={() =>
                        setColumnPage((p) => Math.min(totalColPages - 1, p + 1))
                      }
                      data-testid="columns-next-btn"
                      className="px-2 py-1 rounded border border-gt-border bg-white text-[11px] font-medium text-gt-ink hover:bg-gt-canvas disabled:opacity-40"
                    >
                      Next
                    </button>
                  </div>
                )}
              </div>
            </div>

            <div className="border border-gt-border rounded-md overflow-hidden">
              <div className="hidden sm:grid grid-cols-12 gap-3 px-4 py-2.5 bg-gt-canvas/60 text-xs font-semibold text-gt-slate border-b border-gt-border">
                <div className="col-span-4">Source Column</div>
                <div className="col-span-4">Destination Column</div>
                <div className="col-span-2">Status</div>
                <div className="col-span-2 text-right">Actions</div>
              </div>

              <div
                data-testid="mapping-rows-scroll"
                className="max-h-[540px] overflow-y-auto divide-y divide-gt-border"
              >
              {pagedMappingEntries.length === 0 ? (
                <div className="px-4 py-6 text-center text-xs text-gt-slate">
                  No matching columns found.
                </div>
              ) : (
              pagedMappingEntries.map(({ row, idx }) => {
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
                    className={`px-4 py-3 space-y-3 ${
                      isRowDataWarning(row)
                        ? "bg-amber-50/40 border-l-2 border-l-gt-amber"
                        : "bg-white"
                    }`}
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

                        {kind !== "constant" && (
                          <div>
                            <label
                              htmlFor={`default-if-empty-input-${idx}`}
                              className="block text-gt-slate mb-1"
                            >
                              Default value if blank (optional)
                            </label>
                            <input
                              id={`default-if-empty-input-${idx}`}
                              value={row.default_if_empty ?? ""}
                              onChange={(e) =>
                                updateRow(idx, {
                                  default_if_empty: e.target.value ? e.target.value : null,
                                })
                              }
                              placeholder="Leave empty to keep blanks as null (e.g. Unknown)"
                              data-testid={`default-if-empty-input-${idx}`}
                              aria-label="Default value if blank (optional)"
                              className="w-full border border-gt-border rounded px-2.5 py-1.5 bg-white text-xs text-gt-ink"
                            />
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
              })
              )}
              </div>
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
              <div className="flex flex-wrap items-center gap-3">
                <div className="text-xs text-gt-slate">
                  Showing first 10 sample rows — full-dataset checks run on Step 3
                </div>
                <div
                  role="tablist"
                  aria-label="Preview view mode"
                  className="inline-flex rounded-md border border-gt-border bg-gt-canvas/60 p-0.5 text-[11px]"
                >
                  <button
                    type="button"
                    onClick={() => setPreviewViewMode("formatted")}
                    data-testid="preview-mode-formatted"
                    className={`px-2.5 py-1 rounded font-medium ${
                      previewViewMode === "formatted"
                        ? "bg-gt-purple text-white"
                        : "text-gt-slate hover:text-gt-ink"
                    }`}
                  >
                    Formatted Output
                  </button>
                  <button
                    type="button"
                    onClick={() => setPreviewViewMode("source")}
                    data-testid="preview-mode-source"
                    className={`px-2.5 py-1 rounded font-medium ${
                      previewViewMode === "source"
                        ? "bg-gt-purple text-white"
                        : "text-gt-slate hover:text-gt-ink"
                    }`}
                  >
                    Original Source
                  </button>
                  <button
                    type="button"
                    onClick={() => setPreviewViewMode("compare")}
                    data-testid="preview-mode-compare"
                    className={`px-2.5 py-1 rounded font-medium ${
                      previewViewMode === "compare"
                        ? "bg-gt-purple text-white"
                        : "text-gt-slate hover:text-gt-ink"
                    }`}
                  >
                    Compare Changes
                  </button>
                </div>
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

            {previewWarningCount > 0 && !previewLoading && (
              <div
                data-testid="preview-warning-banner"
                className="border border-gt-amber/60 bg-amber-50/70 rounded-md px-4 py-3 text-xs text-gt-ink flex flex-wrap items-center justify-between gap-3"
              >
                <div className="flex items-center gap-2">
                  <AlertTriangle className="w-4 h-4 text-gt-amber shrink-0" strokeWidth={1.75} />
                  <span>
                    {previewWarningCount} data issue{previewWarningCount === 1 ? "" : "s"} found in sample rows
                    {previewWarnFieldList.length > 0
                      ? ` (${previewWarnFieldList.join(", ")})`
                      : ""}{" "}
                    — fix row issues in 1 click on Step 3 (Clean &amp; Review), or adjust the column match / blank fallback in Match Fields {"→"} Customize.
                  </span>
                </div>
                <button
                  type="button"
                  data-testid="fix-in-match-fields-btn"
                  onClick={() => {
                    setActiveTab("match");
                    setColumnSearch("");
                    setColumnPage(0);
                    setColumnFilter(dataWarnColCount > 0 ? "warnings" : "all");
                  }}
                  className="px-3 py-1.5 rounded-md border border-gt-amber/60 bg-white text-xs font-semibold text-gt-ink hover:bg-amber-50 shrink-0"
                >
                  Fix in Match Fields
                </button>
              </div>
            )}

            {previewViewMode === "compare" && previewCompareCols.length === 0 && !previewLoading ? (
              <div
                data-testid="preview-compare-unchanged"
                className="border border-gt-teal/40 bg-teal-50/40 rounded-md p-4 text-xs text-gt-ink flex items-center gap-2"
              >
                <CheckCircle2 className="w-4 h-4 text-gt-teal shrink-0" strokeWidth={1.75} />
                <span>All values pass through unchanged</span>
              </div>
            ) : (
              <div className="border border-gt-border rounded-md overflow-x-auto">
                <table className="w-full text-left border-collapse text-xs" data-testid="preview-data-table">
                  <thead>
                    <tr className="border-b border-gt-border text-[11px] font-semibold">
                      <th className="px-3 py-2 border-r border-gt-border bg-[#f5f3f0] text-gt-slate">
                        #
                      </th>
                      {previewViewMode === "source" &&
                        previewSourceCols.map((sc) => (
                          <th
                            key={`s-${sc}`}
                            className="px-3 py-2 border-r border-gt-border bg-[#f5f3f0] text-gt-slate whitespace-nowrap"
                          >
                            {sc}
                          </th>
                        ))}
                      {previewViewMode === "formatted" &&
                        previewTargetCols.map((tc, i) => (
                          <th
                            key={`t-${i}-${tc}`}
                            className="px-3 py-2 border-r border-gt-border bg-[#f4f1f9] text-gt-purpleDark whitespace-nowrap"
                          >
                            {tc}
                          </th>
                        ))}
                      {previewViewMode === "compare" &&
                        previewCompareCols.map((pair, i) => (
                          <th
                            key={`cmp-h-${i}-${pair.targetCol}`}
                            colSpan={2}
                            className="px-3 py-2 border-r border-gt-border bg-[#f4f1f9] text-gt-purpleDark whitespace-nowrap"
                          >
                            {pair.sourceLabel} / {pair.targetCol} (After)
                          </th>
                        ))}
                    </tr>
                  </thead>
                  <tbody className="divide-y divide-gt-border">
                    {(previewData?.rows ?? []).map((row) => (
                      <tr key={row.row_index} className="hover:bg-gt-canvas/40">
                        <td className="px-3 py-2 border-r border-gt-border text-gt-slate whitespace-nowrap">
                          {row.row_index}
                        </td>
                        {previewViewMode === "source" &&
                          previewSourceCols.map((sc) => {
                            const fullText =
                              row.source_row[sc] == null ? "" : String(row.source_row[sc]);
                            return (
                              <td
                                key={`sv-${row.row_index}-${sc}`}
                                title={fullText || "Empty"}
                                className="px-3 py-2 border-r border-gt-border text-gt-ink max-w-[240px] truncate whitespace-nowrap"
                              >
                                {row.source_row[sc] == null ? (
                                  <span className="text-gt-slate/60">Empty</span>
                                ) : (
                                  fullText
                                )}
                              </td>
                            );
                          })}
                        {previewViewMode === "formatted" &&
                          previewTargetCols.map((tc, i) => {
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
                            const cellTooltip = hasIssue
                              ? warns.map((w) => w.message).join("; ")
                              : rawSrc !== null && rawSrc !== rawTgt
                                ? `Original: ${rawSrc}${rawTgt ? ` -> ${rawTgt}` : ""}`
                                : rawTgt ?? "Empty";
                            return (
                              <td
                                key={`tv-${row.row_index}-${i}-${tc}`}
                                title={cellTooltip}
                                className={`px-3 py-2 border-r border-gt-border max-w-[240px] truncate whitespace-nowrap ${
                                  hasIssue
                                    ? "bg-amber-50 text-amber-900 font-medium"
                                    : isChanged
                                      ? "bg-[#eefafb] text-gt-ink font-medium"
                                      : "text-gt-ink"
                                }`}
                              >
                                <div className="truncate">
                                  {rawTgt === null ? (
                                    <span className="text-gt-slate/60">Empty</span>
                                  ) : (
                                    rawTgt
                                  )}
                                </div>
                                {hasIssue && (
                                  <div className="text-[10px] text-amber-800 mt-0.5 truncate">
                                    {warns[0].message}
                                  </div>
                                )}
                              </td>
                            );
                          })}
                        {previewViewMode === "compare" &&
                          previewCompareCols.map((pair, i) => {
                            const beforeVal =
                              pair.sourceCol && row.source_row[pair.sourceCol] != null
                                ? String(row.source_row[pair.sourceCol])
                                : null;
                            const afterVal =
                              row.target_row[pair.targetCol] != null
                                ? String(row.target_row[pair.targetCol])
                                : null;
                            const warns = row.cell_warnings[pair.targetCol] ?? [];
                            const hasIssue = warns.length > 0;
                            const changed =
                              !hasIssue &&
                              beforeVal !== null &&
                              afterVal !== null &&
                              beforeVal !== afterVal;
                            return (
                              <td
                                key={`cb-${row.row_index}-${i}-${pair.targetCol}`}
                                title={beforeVal ?? "Empty"}
                                className="px-3 py-2 border-r border-gt-border bg-[#f5f3f0]/40 text-gt-slate max-w-[240px] truncate whitespace-nowrap"
                              >
                                {beforeVal === null ? (
                                  <span className="text-gt-slate/60">Empty</span>
                                ) : (
                                  beforeVal
                                )}
                              </td>
                            );
                          })}
                        {previewViewMode === "compare" &&
                          previewCompareCols.map((pair, i) => {
                            const beforeVal =
                              pair.sourceCol && row.source_row[pair.sourceCol] != null
                                ? String(row.source_row[pair.sourceCol])
                                : null;
                            const afterVal =
                              row.target_row[pair.targetCol] != null
                                ? String(row.target_row[pair.targetCol])
                                : null;
                            const warns = row.cell_warnings[pair.targetCol] ?? [];
                            const hasIssue = warns.length > 0;
                            const changed =
                              !hasIssue &&
                              beforeVal !== null &&
                              afterVal !== null &&
                              beforeVal !== afterVal;
                            return (
                              <td
                                key={`ca-${row.row_index}-${i}-${pair.targetCol}`}
                                title={hasIssue ? warns.map((w) => w.message).join("; ") : afterVal ?? "Empty"}
                                className={`px-3 py-2 border-r border-gt-border max-w-[240px] truncate whitespace-nowrap ${
                                  hasIssue
                                    ? "bg-amber-50 text-amber-900 font-medium"
                                    : changed
                                      ? "bg-[#eefafb] text-gt-ink font-medium"
                                      : "text-gt-ink"
                                }`}
                              >
                                {afterVal === null ? (
                                  <span className="text-gt-slate/60">Empty</span>
                                ) : (
                                  afterVal
                                )}
                              </td>
                            );
                          })}
                      </tr>
                    ))}
                    {(!previewData || previewData.rows.length === 0) && (
                      <tr>
                        <td
                          colSpan={
                            1 +
                            (previewViewMode === "source"
                              ? previewSourceCols.length
                              : previewViewMode === "compare"
                                ? previewCompareCols.length * 2
                                : previewTargetCols.length)
                          }
                          className="px-4 py-6 text-center text-gt-slate"
                        >
                          {previewLoading ? "Loading sample rows..." : "No sample rows available."}
                        </td>
                      </tr>
                    )}
                  </tbody>
                </table>
              </div>
            )}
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
              <div className="space-y-3" data-testid="relationships-transfer-order">
                {(() => {
                  const basePhases = plan.phases.filter((p) => p.mode !== "patch");
                  const patchPhases = plan.phases.filter((p) => p.mode === "patch");
                  const pass1Entities = Array.from(new Set(basePhases.map((p) => p.entity)));
                  const pass2Entities = Array.from(new Set(patchPhases.map((p) => p.entity)));
                  const visiblePass1 = showAllPass1Entities
                    ? pass1Entities
                    : pass1Entities.slice(0, 12);
                  return (
                    <ol className="space-y-2.5">
                      {pass1Entities.length > 0 && (
                        <li className="border border-gt-border rounded-md p-3.5 bg-gt-canvas/40 flex items-start gap-3 text-xs">
                          <span className="w-6 h-6 rounded-full bg-gt-purple text-white text-[11px] font-semibold flex items-center justify-center shrink-0">
                            1
                          </span>
                          <div className="space-y-2 flex-1 min-w-0">
                            <div className="font-semibold text-gt-ink">
                              Pass 1 — Create base records ({pass1Entities.length} tables)
                            </div>
                            <div className="flex flex-wrap gap-1.5">
                              {visiblePass1.map((name) => (
                                <span
                                  key={name}
                                  className="px-2 py-0.5 rounded bg-white border border-gt-border text-[11px] text-gt-ink"
                                >
                                  {name}
                                </span>
                              ))}
                              {pass1Entities.length > 12 && (
                                <button
                                  type="button"
                                  onClick={() => setShowAllPass1Entities((v) => !v)}
                                  data-testid="toggle-pass1-entities-btn"
                                  className="px-2 py-0.5 rounded bg-gt-purpleTint text-[11px] font-semibold text-gt-purple hover:underline"
                                >
                                  {showAllPass1Entities
                                    ? "Show fewer"
                                    : `Show all ${pass1Entities.length} tables`}
                                </button>
                              )}
                            </div>
                          </div>
                        </li>
                      )}
                      {pass2Entities.length > 0 && (
                        <li className="border border-gt-border rounded-md p-3.5 bg-gt-canvas/40 flex items-start gap-3 text-xs">
                          <span className="w-6 h-6 rounded-full bg-gt-purple text-white text-[11px] font-semibold flex items-center justify-center shrink-0">
                            {pass1Entities.length > 0 ? 2 : 1}
                          </span>
                          <div className="space-y-2 flex-1 min-w-0">
                            <div className="font-semibold text-gt-ink">
                              Pass 2 — Link circular references ({pass2Entities.length} tables)
                            </div>
                            <div className="flex flex-wrap gap-1.5">
                              {pass2Entities.map((name) => (
                                <span
                                  key={name}
                                  className="px-2 py-0.5 rounded bg-amber-50 border border-gt-amber/60 text-[11px] font-medium text-amber-900"
                                >
                                  {name}
                                </span>
                              ))}
                            </div>
                          </div>
                        </li>
                      )}
                    </ol>
                  );
                })()}

                {stableInScopeLinks.length > 0 && (
                  <div
                    data-testid="relationships-fk-links"
                    className="border border-gt-border rounded-md p-3.5 bg-white space-y-3 text-xs"
                  >
                    <div className="flex flex-wrap items-center justify-between gap-2">
                      <div className="font-semibold text-gt-ink">
                        Foreign key links across selected tables ({filteredInScopeLinks.length}
                        {filteredInScopeLinks.length !== stableInScopeLinks.length
                          ? ` of ${stableInScopeLinks.length}`
                          : ""}
                        )
                      </div>
                      <label className="inline-flex items-center gap-1.5 text-xs text-gt-slate cursor-pointer">
                        <input
                          type="checkbox"
                          checked={onlyActiveEntityLinks}
                          onChange={(e) => setOnlyActiveEntityLinks(e.target.checked)}
                          data-testid="only-active-entity-links-checkbox"
                          className="rounded border-gt-border text-gt-purple focus:ring-gt-purple"
                        />
                        <span>Only show links for {activeSourceName}</span>
                      </label>
                    </div>

                    <div className="relative">
                      <Search
                        className="w-3.5 h-3.5 text-gt-slate absolute left-2.5 top-1/2 -translate-y-1/2 pointer-events-none"
                        strokeWidth={1.5}
                      />
                      <input
                        type="text"
                        value={linksSearch}
                        onChange={(e) => setLinksSearch(e.target.value)}
                        placeholder="Filter links by table or column..."
                        data-testid="links-search-input"
                        className="w-full pl-8 pr-3 py-1.5 rounded border border-gt-border bg-gt-canvas/30 text-xs text-gt-ink focus:outline-none focus:ring-1 focus:ring-gt-purple"
                      />
                    </div>

                    {filteredInScopeLinks.length === 0 ? (
                      <div className="text-gt-slate py-2">
                        {onlyActiveEntityLinks
                          ? `No links configured for ${activeSourceName}.`
                          : "No matching links found."}
                      </div>
                    ) : (
                      <div className="border border-gt-border rounded overflow-hidden max-h-60 overflow-y-auto">
                        <table className="w-full text-left border-collapse text-xs">
                          <thead className="bg-gt-canvas/60 text-gt-slate border-b border-gt-border">
                            <tr>
                              <th className="py-1.5 px-3 font-medium">Child Table</th>
                              <th className="py-1.5 px-3 font-medium">Link Field</th>
                              <th className="py-1.5 px-3 font-medium">Parent Table</th>
                            </tr>
                          </thead>
                          <tbody className="divide-y divide-gt-border bg-white">
                            {filteredInScopeLinks.map((lnk) => (
                              <tr
                                key={`${lnk.child_entity}.${lnk.child_field}->${lnk.parent_entity}.${lnk.parent_field}`}
                              >
                                <td className="py-1.5 px-3 font-medium text-gt-ink">
                                  {lnk.child_entity}
                                </td>
                                <td className="py-1.5 px-3 text-gt-slate font-mono text-[11px]">
                                  {lnk.child_field} → {lnk.parent_field}
                                </td>
                                <td className="py-1.5 px-3 font-medium text-gt-ink">
                                  {lnk.parent_entity}
                                </td>
                              </tr>
                            ))}
                          </tbody>
                        </table>
                      </div>
                    )}
                  </div>
                )}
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
              <div className="flex items-start justify-between gap-2">
                <div className="space-y-0.5">
                  <div className="text-xs font-medium text-gt-ink">
                    Check for hidden links between source tables
                  </div>
                  <p className="text-[11px] text-gt-slate">
                    Useful for spreadsheets or legacy databases without built-in table links.
                  </p>
                </div>
                <button
                  type="button"
                  disabled={scanningLinks}
                  onClick={() => void handleScanRelationships()}
                  data-testid="scan-hidden-links-btn"
                  className="px-3 py-1.5 rounded-md border border-gt-purple text-gt-purple text-xs font-medium hover:bg-purple-50 disabled:opacity-50 shrink-0"
                >
                  {scanningLinks ? "Scanning..." : "Scan for hidden links"}
                </button>
              </div>
              {(relMessage || relNote) && (
                <div data-testid="relationships-scan-result" className="text-xs text-gt-slate space-y-0.5">
                  {relMessage && <div>{relMessage}</div>}
                  {relNote && <div>{relNote}</div>}
                </div>
              )}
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
      </div>

      {/* Bottom Action Bar */}
      <div
        data-testid="step2-footer-bar"
        className="mt-auto sticky bottom-0 bg-gt-canvas/95 backdrop-blur-sm border-t border-gt-border py-4 z-10 flex flex-col gap-2.5"
      >
        {advancing && (() => {
          const activeProg =
            (liveProgress?.phase === "profiling" ? liveProgress : null) ?? profilingProgress;
          const pct =
            activeProg && activeProg.total_tables > 0
              ? Math.min(98, Math.round((activeProg.completed_tables / activeProg.total_tables) * 100))
              : 12;
          return (
            <div
              data-testid="step2-profiling-progress"
              className="bg-white border border-gt-border rounded-md px-4 py-2.5 flex items-center gap-3 text-xs"
            >
              <Loader2 className="w-3.5 h-3.5 animate-spin text-gt-purple shrink-0" strokeWidth={1.75} />
              <div className="flex-1 h-1.5 rounded-full bg-gt-canvas overflow-hidden">
                <div
                  className="h-full rounded-full bg-gt-purple transition-all duration-300"
                  style={{ width: `${pct}%` }}
                />
              </div>
              <span className="text-gt-slate font-medium whitespace-nowrap">
                {activeProg
                  ? `Analyzing table ${activeProg.completed_tables} of ${activeProg.total_tables}${
                      activeProg.current_entity ? ` (${activeProg.current_entity})` : ""
                    }...`
                  : `Preparing analysis for ${initialMappingSpec.entities.length} table${
                      initialMappingSpec.entities.length === 1 ? "" : "s"
                    }...`}
              </span>
            </div>
          );
        })()}

        {advanceError && (
          <FooterErrorBanner
            testId="step2-footer-error"
            message={advanceError.summary}
            technicalDetail={advanceError.technical}
          />
        )}

        {(hasDuplicateTargets || hasEmptyMappings) && (
          <div
            data-testid="mapping-continue-guard-hint"
            className="border border-gt-coral/50 bg-red-50/50 rounded-md px-4 py-2 text-xs text-gt-coral font-medium flex items-center gap-2"
          >
            <AlertCircle className="w-4 h-4 shrink-0" strokeWidth={1.75} />
            <span>
              {hasDuplicateTargets
                ? "Each destination column can only be mapped once. Resolve duplicate targets to continue."
                : "Map at least one source column to a destination column before continuing."}
            </span>
          </div>
        )}

        <div className="flex items-center justify-between">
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
            <span>
              {advancing
                ? (() => {
                    const activeProg =
                      (liveProgress?.phase === "profiling" ? liveProgress : null) ??
                      profilingProgress;
                    return activeProg
                      ? `Analyzing table ${activeProg.completed_tables} of ${activeProg.total_tables}${
                          activeProg.current_entity ? ` (${activeProg.current_entity})` : ""
                        }...`
                      : initialMappingSpec.entities.length > 10
                        ? `Analyzing ${initialMappingSpec.entities.length} tables for duplicates...`
                        : "Checking for duplicates...";
                  })()
                : "Continue to Clean & Review →"}
            </span>
          </button>
        </div>
      </div>
    </div>
  );
}
