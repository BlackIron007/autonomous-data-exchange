"use client";

import { useCallback, useEffect, useRef, useState } from "react";
import { createPortal } from "react-dom";
import {
  AlertCircle,
  ArrowRight,
  CheckCircle2,
  ChevronDown,
  ChevronRight,
  Cloud,
  Database,
  ExternalLink,
  FileSpreadsheet,
  Globe,
  KeyRound,
  Layers,
  Link2,
  Loader2,
  LogIn,
  ShieldCheck,
  UploadCloud,
} from "lucide-react";
import {
  CompiledMappingProposal,
  ConnectionSummary,
  ConnectorProtocol,
  EntityListItem,
  MigrationResult,
  OAuthProviderInfo,
  OAuthStatusResult,
  ProbeError,
  ProbeStep,
  ProposedForeignKeyEdge,
  StudioTransport,
} from "@/types/studio";
import { getErrorStatus } from "@/lib/transport/liveClient";
import { FooterErrorBanner, splitErrorMessage } from "./FooterErrorBanner";

export type ConnectorTile = "file" | "salesforce" | "sap" | "database" | "api";

export interface SelectedEntityPair {
  sourceEntity: string;
  targetEntity: string;
}

export interface Step1ConnectState {
  sourceConn: ConnectionSummary | null;
  targetConn: ConnectionSummary | null;
  sourceEntities: EntityListItem[];
  targetEntities: EntityListItem[];
  targetExportFormat: "xlsx" | "csv";
  selectedPairs: SelectedEntityPair[];
}

interface Step1ConnectProps {
  transport: StudioTransport;
  initialState: Step1ConnectState;
  privateNetworkAllowed?: boolean;
  maxUploadMb?: number;
  onConnectionReset?: () => void;
  onToast?: (message: string, tone?: "success" | "info" | "error") => void;
  onCompleteStep1: (result: {
    state: Step1ConnectState;
    runResult: MigrationResult;
    mappingSpec: CompiledMappingProposal["mapping_spec"];
    proposalsByEntity: Record<string, CompiledMappingProposal["field_proposals"]>;
  }) => void;
}

interface SidePanelState {
  tile: ConnectorTile;
  dbMode: "connection_string" | "sqlite_upload" | "server_form";
  dbDialect: "postgresql" | "mysql+pymysql" | "mssql+pyodbc";
  dbHost: string;
  dbPort: string;
  dbName: string;
  dbUser: string;
  dbPass: string;
  endpointUrl: string;
  credentialValue: string;
  credentialType: "bearer" | "api_key" | "db_uri" | "client_credentials";
  customHeaderName: string;
  clientId: string;
  clientSecret: string;
  tokenUrl: string;
  oauthScopes: string;
  oauthCustomOpen: boolean;
  oauthCustomAuthorizeUrl: string;
  oauthCustomTokenUrl: string;
  oauthCustomIssuerUrl: string;
  oauthCustomClientId: string;
  oauthCustomClientSecret: string;
  oauthCustomScopes: string;
  oauthDiscovering: boolean;
  oauthAuthProfile: string | null;
  oauthPending: {
    state: string;
    providerLabel: string;
    authorizeUrl: string;
    popupBlocked: boolean;
  } | null;
  allowPrivate: boolean;
  headerRow: number;
  manualHeaderOverride: boolean;
  adjustingHeaderRow: boolean;
  uploadNote: string | null;
  exportFormat: "xlsx" | "csv";
  probing: boolean;
  probingMessage: string | null;
  expanded: boolean;
  manualConnectOpen: boolean;
  steps: ProbeStep[];
  conn: ConnectionSummary | null;
  entities: EntityListItem[];
  entitiesTotal: number;
  loadingMoreEntities: boolean;
  totalRows: number | null;
  errorDetail: {
    status: number;
    errorTitle: string;
    reason: string;
    suggestedFix: string;
    technicalDetail: string;
    code: string;
  } | null;
  needsAuthRetry: boolean;
  retryToken: string;
  showTechDetails: boolean;
  selectedFile: File | null;
}

const TILES: Array<{ id: ConnectorTile; label: string; icon: typeof FileSpreadsheet }> = [
  { id: "file", label: "Excel / CSV File", icon: FileSpreadsheet },
  { id: "salesforce", label: "Salesforce", icon: Cloud },
  { id: "sap", label: "SAP / OData", icon: Layers },
  { id: "database", label: "Database", icon: Database },
  { id: "api", label: "Other App / API", icon: Globe },
];

function randomId(prefix: string): string {
  const rand = Math.random().toString(36).slice(2, 10);
  return `${prefix}_${rand}`;
}

function makeInitialSide(
  defaultTile: ConnectorTile,
  existingConn: ConnectionSummary | null,
  existingEntities: EntityListItem[],
  exportFormat: "xlsx" | "csv" = "xlsx"
): SidePanelState {
  let tile = defaultTile;
  if (existingConn) {
    if (existingConn.protocol === "file_upload" || existingConn.protocol === "file_export") {
      tile = "file";
    } else if (existingConn.protocol === "sql") {
      tile = "database";
    } else if (existingConn.protocol === "odata") {
      tile = "sap";
    } else if (existingConn.profile_template?.includes("salesforce")) {
      tile = "salesforce";
    } else {
      tile = "api";
    }
  }
  const knownRows = existingEntities.reduce(
    (acc, e) => (typeof e.row_count === "number" ? acc + e.row_count : acc),
    0
  );
  const hasAnyRowCount = existingEntities.some((e) => typeof e.row_count === "number");
  return {
    tile,
    dbMode: "connection_string",
    dbDialect: "postgresql",
    dbHost: "",
    dbPort: "5432",
    dbName: "",
    dbUser: "",
    dbPass: "",
    endpointUrl:
      existingConn &&
      !existingConn.endpoint_url.startsWith("upload://") &&
      !existingConn.endpoint_url.startsWith("export://")
        ? existingConn.endpoint_url
        : "",
    credentialValue: "",
    credentialType: tile === "database" ? "db_uri" : "bearer",
    customHeaderName: "",
    clientId: "",
    clientSecret: "",
    tokenUrl: "",
    oauthScopes: "",
    oauthCustomOpen: false,
    oauthCustomAuthorizeUrl: "",
    oauthCustomTokenUrl: "",
    oauthCustomIssuerUrl: "",
    oauthCustomClientId: "",
    oauthCustomClientSecret: "",
    oauthCustomScopes: "",
    oauthDiscovering: false,
    oauthAuthProfile: existingConn?.auth_profile ?? null,
    oauthPending: null,
    allowPrivate: existingConn?.allow_private_network ?? false,
    headerRow: 1,
    manualHeaderOverride: false,
    adjustingHeaderRow: false,
    uploadNote: null,
    exportFormat,
    probing: false,
    probingMessage: null,
    expanded: !existingConn,
    manualConnectOpen: Boolean(existingConn && !existingConn.auth_profile),
    steps: existingConn
      ? [
          { step: 1, name: "Network Reachability", status: "passed", detail: "Reachable" },
          { step: 2, name: "Protocol Detection", status: "passed", detail: "Verified" },
          { step: 3, name: "Auth & Discovery", status: "passed", detail: "Tables loaded" },
        ]
      : [],
    conn: existingConn,
    entities: existingEntities,
    entitiesTotal: existingEntities.length,
    loadingMoreEntities: false,
    totalRows: hasAnyRowCount ? knownRows : null,
    errorDetail: null,
    needsAuthRetry: false,
    retryToken: "",
    showTechDetails: false,
    selectedFile: null,
  };
}

function summarizeSideLabel(side: SidePanelState, isSource: boolean): string {
  if (side.tile === "file") {
    if (isSource) {
      return (
        side.selectedFile?.name ||
        side.conn?.endpoint_url.replace(/^upload:\/\//, "") ||
        "Spreadsheet upload"
      );
    }
    return `Cleaned ${side.exportFormat.toUpperCase()} export`;
  }
  const raw = (side.conn?.endpoint_url || side.endpointUrl || "")
    .trim()
    .replace(/^['"]+|['"]+$/g, "");
  if (raw.startsWith("sqlite:")) {
    const clean = raw.split("?")[0];
    const parts = clean.split(/[\\/]/);
    return parts[parts.length - 1] || "SQLite database";
  }
  return raw.replace(/^https?:\/\//, "").slice(0, 48) || "Connected system";
}

function formatConnectedSummary(side: SidePanelState, isSource: boolean): string {
  if (!isSource && side.tile === "file") {
    return `Connected — Cleaned ${side.exportFormat.toUpperCase()} export ready`;
  }
  const count = Math.max(side.entitiesTotal, side.entities.length);
  if (count <= 0) return "Connected";
  return `Connected — ${count.toLocaleString()} table${count === 1 ? "" : "s"}${
    side.totalRows !== null ? `, ${side.totalRows.toLocaleString()} rows` : ""
  }`;
}

function formatStepDisplay(
  st: ProbeStep,
  tile: ConnectorTile,
  isSource: boolean,
  exportFormat: "xlsx" | "csv"
): { label: string; pill: string } {
  let label = `${st.step}. ${st.name}`;
  if (tile === "file") {
    if (isSource) {
      if (st.step === 1) label = "1. File received";
      else if (st.step === 2) label = "2. Format verified";
      else if (st.step === 3) label = "3. Sheets & columns ready";
    } else {
      if (st.step === 1) label = "1. Output ready";
      else if (st.step === 2) label = "2. Format prepared";
      else if (st.step === 3) label = "3. Columns mirrored";
    }
  }
  let pill = "Skipped";
  if (st.status === "passed") {
    if (tile === "file") {
      if (st.step === 2 && !isSource) pill = exportFormat.toUpperCase();
      else pill = st.step === 3 ? "Ready" : "Verified";
    } else if (st.step === 1) {
      pill = "Reachable";
    } else {
      pill = "Verified";
    }
  } else if (st.status === "failed") {
    pill = tile === "file" ? "Failed" : st.step === 1 ? "Unreachable" : "Blocked";
  } else if (st.status === "action_required") {
    pill = "Action Needed";
  } else if (st.status === "skipped") {
    pill = st.detail.toLowerCase().includes("wait") ? "Checking" : "Skipped";
  }
  return { label, pill };
}

const TABLE_NOISE_TOKENS = new Set([
  "unseen",
  "blind",
  "test",
  "sample",
  "messy",
  "demo",
  "export",
  "import",
  "upload",
  "data",
  "file",
  "sheet",
  "copy",
  "final",
  "raw",
  "cleaned",
  "new",
  "old",
  "staging",
  "temp",
  "b2b",
  "b2c",
  "v1",
  "v2",
  "v3",
]);

function normalizeTableTokens(name: string): { norm: string; tokens: string[] } {
  const stripped = name
    .replace(/__(?:c|r|ka|kav|e|x|b|hd|mdt)$/i, "")
    .replace(/([a-z0-9])([A-Z])/g, "$1_$2");
  const singularize = (w: string) => {
    if (w.length > 3 && w.endsWith("ies")) return `${w.slice(0, -3)}y`;
    if (w.length > 4 && w.endsWith("sses")) return w.slice(0, -2);
    if (w.length > 3 && w.endsWith("s") && !w.endsWith("ss") && !w.endsWith("us")) {
      return w.slice(0, -1);
    }
    return w;
  };
  const rawTokens = stripped
    .toLowerCase()
    .split(/[^a-z0-9]+/)
    .filter(Boolean)
    .map(singularize);
  const coreTokens = rawTokens.filter((tok) => !TABLE_NOISE_TOKENS.has(tok));
  const tokens = coreTokens.length > 0 ? coreTokens : rawTokens;
  return { norm: tokens.join(""), tokens };
}

function defaultTargetMatch(
  sourceName: string,
  targetEntities: EntityListItem[],
  isMirroredExport = false
): string {
  if (isMirroredExport) {
    const lowerMir = sourceName.toLowerCase();
    return targetEntities.find((t) => t.name.toLowerCase() === lowerMir)?.name ?? sourceName;
  }
  if (targetEntities.length === 0) return "";
  const lower = sourceName.toLowerCase();
  const exact = targetEntities.find((t) => t.name.toLowerCase() === lower);
  if (exact) return exact.name;

  const src = normalizeTableTokens(sourceName);
  if (!src.norm || src.tokens.length === 0) return "";

  let bestName = "";
  let bestScore = 0;
  for (const cand of targetEntities) {
    const tgt = normalizeTableTokens(cand.name);
    if (!tgt.norm || tgt.tokens.length === 0) continue;
    if (src.norm === tgt.norm) return cand.name;

    const srcSet = new Set(src.tokens);
    const tgtSet = new Set(tgt.tokens);
    let shared = 0;
    for (const tok of srcSet) {
      if (tgtSet.has(tok)) shared += 1;
    }
    if (shared === 0) continue;

    const unionSize = new Set([...srcSet, ...tgtSet]).size;
    const jaccard = shared / Math.max(1, unionSize);
    const minContainment = shared / Math.max(1, Math.min(srcSet.size, tgtSet.size));
    const headMatch =
      src.tokens[src.tokens.length - 1] === tgt.tokens[tgt.tokens.length - 1] ? 0.15 : 0;
    const score = jaccard * 0.5 + minContainment * 0.4 + headMatch;
    if (score > bestScore) {
      bestScore = score;
      bestName = cand.name;
    }
  }
  return bestScore >= 0.55 ? bestName : "";
}

interface DestinationTableComboboxProps {
  sourceEntityName: string;
  value: string;
  disabled: boolean;
  options: EntityListItem[];
  totalOptions: number;
  targetConnId?: string;
  transport: StudioTransport;
  isMirroredExport: boolean;
  onChange: (targetName: string) => void;
}

function DestinationTableCombobox({
  sourceEntityName,
  value,
  disabled,
  options,
  totalOptions,
  targetConnId,
  transport,
  isMirroredExport,
  onChange,
}: DestinationTableComboboxProps) {
  const [open, setOpen] = useState(false);
  const [query, setQuery] = useState("");
  const [remoteResults, setRemoteResults] = useState<EntityListItem[] | null>(null);
  const [searching, setSearching] = useState(false);
  const [coords, setCoords] = useState<{
    top: number;
    left: number;
    width: number;
    flipUp: boolean;
  } | null>(null);
  const debounceRef = useRef<number | null>(null);
  const searchGenRef = useRef(0);
  const triggerRef = useRef<HTMLDivElement | null>(null);
  const listboxRef = useRef<HTMLDivElement | null>(null);

  const updatePosition = useCallback(() => {
    const el = triggerRef.current;
    if (!el || typeof window === "undefined") return;
    const rect = el.getBoundingClientRect();
    const menuWidth = Math.max(230, rect.width || 230);
    const viewportH = window.innerHeight || 800;
    const viewportW = window.innerWidth || 1280;
    const spaceBelow = viewportH - rect.bottom;
    const flipUp = spaceBelow < 240 && rect.top > 240;
    const rawLeft = rect.right > 0 ? rect.right - menuWidth : rect.left;
    const clampedLeft = Math.max(8, Math.min(rawLeft, viewportW - menuWidth - 8));
    setCoords({
      top: flipUp ? rect.top - 4 : rect.bottom + 4,
      left: clampedLeft,
      width: menuWidth,
      flipUp,
    });
  }, []);

  useEffect(() => {
    if (!open) return;
    updatePosition();
    const onResize = () => updatePosition();
    const onOutsideMouseDown = (ev: MouseEvent) => {
      const targetNode = ev.target as Node | null;
      if (!targetNode) return;
      if (triggerRef.current?.contains(targetNode)) return;
      if (listboxRef.current?.contains(targetNode)) return;
      setOpen(false);
      setQuery("");
    };
    window.addEventListener("resize", onResize);
    window.addEventListener("scroll", onResize, true);
    document.addEventListener("mousedown", onOutsideMouseDown);
    return () => {
      window.removeEventListener("resize", onResize);
      window.removeEventListener("scroll", onResize, true);
      document.removeEventListener("mousedown", onOutsideMouseDown);
    };
  }, [open, updatePosition]);

  useEffect(() => {
    return () => {
      if (debounceRef.current !== null) {
        window.clearTimeout(debounceRef.current);
      }
    };
  }, []);

  const triggerRemoteSearch = (nextQuery: string) => {
    const trimmed = nextQuery.trim();
    if (!trimmed) {
      setRemoteResults(null);
      setSearching(false);
      return;
    }
    if (isMirroredExport || !targetConnId || totalOptions <= options.length) {
      return;
    }
    const gen = ++searchGenRef.current;
    if (debounceRef.current !== null) {
      window.clearTimeout(debounceRef.current);
    }
    setSearching(true);
    debounceRef.current = window.setTimeout(() => {
      debounceRef.current = null;
      void transport
        .listEntities(targetConnId, {
          search: trimmed,
          limit: 50,
          offset: 0,
          writableOnly: true,
        })
        .then((res) => {
          if (searchGenRef.current !== gen) return;
          setRemoteResults(res.entities);
        })
        .catch(() => {
          if (searchGenRef.current !== gen) return;
          setRemoteResults(null);
        })
        .finally(() => {
          if (searchGenRef.current === gen) setSearching(false);
        });
    }, 200);
  };

  const needle = query.trim().toLowerCase();
  const baseList =
    options.length > 0
      ? options
      : isMirroredExport && value
        ? [{ name: value, primary_key: "id", field_count: 0, fk_count: 0, side_effect_count: 0 }]
        : [];
  const mergedMap = new Map<string, EntityListItem>();
  for (const item of baseList) {
    if (!needle || item.name.toLowerCase().includes(needle)) {
      mergedMap.set(item.name, item);
    }
  }
  for (const item of remoteResults ?? []) {
    if (!needle || item.name.toLowerCase().includes(needle)) {
      if (!mergedMap.has(item.name)) {
        mergedMap.set(item.name, item);
      }
    }
  }
  const filteredOptions = Array.from(mergedMap.values());

  const menuContent =
    open && !disabled ? (
      <div
        ref={listboxRef}
        role="listbox"
        data-testid={`target-entity-listbox-${sourceEntityName}`}
        style={
          coords
            ? coords.flipUp
              ? {
                  position: "fixed",
                  bottom: Math.max(8, (typeof window !== "undefined" ? window.innerHeight : 800) - coords.top),
                  left: coords.left,
                  width: coords.width,
                }
              : {
                  position: "fixed",
                  top: coords.top,
                  left: coords.left,
                  width: coords.width,
                }
            : { position: "fixed", top: 0, left: 0, minWidth: 230 }
        }
        className="fixed z-50 max-h-64 overflow-y-auto bg-white border border-gt-border rounded-md shadow-lg divide-y divide-gt-border/60 text-xs"
      >
        {value && !needle && (
          <button
            type="button"
            role="option"
            aria-selected={false}
            onMouseDown={(e) => e.preventDefault()}
            onClick={() => {
              onChange("");
              setOpen(false);
              setQuery("");
              setRemoteResults(null);
            }}
            className="w-full text-left px-3 py-1.5 text-gt-slate hover:bg-gt-canvas"
          >
            Clear selection
          </button>
        )}
        {searching && (
          <div className="px-3 py-1.5 text-[11px] text-gt-slate flex items-center gap-1.5">
            <Loader2 className="w-3 h-3 animate-spin" strokeWidth={1.75} />
            <span>Searching tables...</span>
          </div>
        )}
        {filteredOptions.length === 0 && !searching ? (
          <div className="px-3 py-2 text-gt-slate">No matching destination tables</div>
        ) : (
          filteredOptions.slice(0, 100).map((opt) => (
            <button
              key={opt.name}
              type="button"
              role="option"
              aria-selected={opt.name === value}
              data-testid={`target-entity-option-${sourceEntityName}-${opt.name}`}
              onMouseDown={(e) => e.preventDefault()}
              onClick={() => {
                onChange(opt.name);
                setOpen(false);
                setQuery("");
                setRemoteResults(null);
              }}
              className={`w-full text-left px-3 py-1.5 hover:bg-purple-50 flex items-center justify-between gap-2 ${
                opt.name === value ? "bg-purple-50/80 font-semibold text-gt-purpleDark" : "text-gt-ink"
              }`}
            >
              <span className="truncate">{opt.name}</span>
              {opt.field_count > 0 && (
                <span className="text-[10px] text-gt-slate shrink-0">
                  {opt.field_count} cols
                </span>
              )}
            </button>
          ))
        )}
      </div>
    ) : null;

  return (
    <div ref={triggerRef} className="relative min-w-[210px]">
      <div className="relative flex items-center">
        <input
          type="text"
          role="combobox"
          aria-expanded={open}
          aria-autocomplete="list"
          aria-label={`Destination table for ${sourceEntityName}`}
          data-testid={`target-entity-combobox-${sourceEntityName}`}
          disabled={disabled}
          value={open ? query : value}
          placeholder="Select destination table..."
          onFocus={() => {
            if (disabled) return;
            updatePosition();
            setOpen(true);
            setQuery("");
            setRemoteResults(null);
          }}
          onChange={(e) => {
            const nextVal = e.target.value;
            updatePosition();
            setOpen(true);
            setQuery(nextVal);
            triggerRemoteSearch(nextVal);
          }}
          onKeyDown={(e) => {
            if (e.key === "Escape") {
              setOpen(false);
              setQuery("");
            } else if (e.key === "Enter" && filteredOptions.length > 0) {
              e.preventDefault();
              const exact = filteredOptions.find(
                (o) => o.name.toLowerCase() === needle
              );
              const chosen = exact ?? filteredOptions[0];
              onChange(chosen.name);
              setOpen(false);
              setQuery("");
              setRemoteResults(null);
            }
          }}
          onBlur={() => {
            setOpen(false);
            setQuery("");
          }}
          className={`w-full border rounded-md pl-2.5 pr-7 py-1.5 text-xs bg-white disabled:opacity-50 ${
            !disabled && !value
              ? "border-gt-amber text-gt-slate"
              : "border-gt-border text-gt-ink"
          }`}
        />
        <ChevronDown
          className="w-3.5 h-3.5 text-gt-slate pointer-events-none absolute right-2"
          strokeWidth={1.75}
        />
      </div>

      {menuContent && (typeof document !== "undefined" ? createPortal(menuContent, document.body) : menuContent)}
    </div>
  );
}

export function Step1Connect({
  transport,
  initialState,
  privateNetworkAllowed = true,
  maxUploadMb = 50,
  onConnectionReset,
  onToast,
  onCompleteStep1,
}: Step1ConnectProps) {
  const [source, setSource] = useState<SidePanelState>(() =>
    makeInitialSide("file", initialState.sourceConn, initialState.sourceEntities)
  );
  const [target, setTarget] = useState<SidePanelState>(() =>
    makeInitialSide(
      "file",
      initialState.targetConn,
      initialState.targetEntities,
      initialState.targetExportFormat
    )
  );

  const [dragOverSource, setDragOverSource] = useState(false);
  const [checkedSources, setCheckedSources] = useState<Record<string, boolean>>(() => {
    const map: Record<string, boolean> = {};
    for (const p of initialState.selectedPairs) {
      map[p.sourceEntity] = true;
    }
    return map;
  });
  const [pairMap, setPairMap] = useState<Record<string, string>>(() => {
    const map: Record<string, string> = {};
    for (const p of initialState.selectedPairs) {
      map[p.sourceEntity] = p.targetEntity;
    }
    return map;
  });

  // Hidden links (forensics)
  const [linksOpen, setLinksOpen] = useState(false);
  const [scanningLinks, setScanningLinks] = useState(false);
  const [linkProposals, setLinkProposals] = useState<ProposedForeignKeyEdge[]>([]);
  const [linksMessage, setLinksMessage] = useState<string | null>(null);
  const [promotingLinkKey, setPromotingLinkKey] = useState<string | null>(null);
  const [linkedParents, setLinkedParents] = useState<
    Record<string, { parentEntity: string; column: string }>
  >({});

  const [continuing, setContinuing] = useState(false);
  const [continueError, setContinueError] = useState<{
    summary: string;
    technical: string | null;
  } | null>(null);
  const [entitySearch, setEntitySearch] = useState("");
  const [entityFilterMode, setEntityFilterMode] = useState<"all" | "selected">("all");
  const [oauthProviders, setOAuthProviders] = useState<OAuthProviderInfo[]>([]);
  const [oauthByoaEnabled, setOAuthByoaEnabled] = useState(true);
  const oauthCleanupsRef = useRef<Record<"source" | "target", (() => void) | null>>({
    source: null,
    target: null,
  });
  const handledOAuthStatesRef = useRef<Set<string>>(new Set());
  const probingRef = useRef<{ source: boolean; target: boolean }>({
    source: false,
    target: false,
  });
  const continuingRef = useRef(false);
  const activeRunTokenRef = useRef(0);
  const lastSourceConnIdRef = useRef<string | null>(initialState.sourceConn?.conn_id ?? null);
  const entitySearchGenRef = useRef(0);
  const entitySearchDebounceRef = useRef<number | null>(null);

  useEffect(() => {
    let active = true;
    if (typeof transport.listOAuthProviders === "function") {
      void transport
        .listOAuthProviders()
        .then((res) => {
          if (!active) return;
          setOAuthProviders(Array.isArray(res.providers) ? res.providers : []);
          setOAuthByoaEnabled(res.byoa_enabled ?? true);
        })
        .catch(() => {
          // Keep standard manual auth available even if providers lookup fails
        });
    }
    return () => {
      active = false;
      if (entitySearchDebounceRef.current !== null) {
        window.clearTimeout(entitySearchDebounceRef.current);
      }
      oauthCleanupsRef.current.source?.();
      oauthCleanupsRef.current.target?.();
    };
  }, [transport]);

  // Keep entity checkboxes & target pairings synchronized whenever source/target entities update
  useEffect(() => {
    const curConnId = source.conn?.conn_id ?? null;
    const connChanged = Boolean(curConnId && curConnId !== lastSourceConnIdRef.current);
    if (connChanged) {
      lastSourceConnIdRef.current = curConnId;
      setEntitySearch("");
      setEntityFilterMode("all");
      setLinkProposals([]);
      setLinksMessage(null);
      setLinksOpen(false);
    }
    if (source.entities.length === 0) return;
    const totalCatalog = Math.max(source.entitiesTotal, source.entities.length);
    const autoSelectSmallCatalog = totalCatalog <= 10;
    setCheckedSources((prev) => {
      const next: Record<string, boolean> = connChanged ? {} : { ...prev };
      for (const ent of source.entities) {
        if (!(ent.name in next)) {
          next[ent.name] = autoSelectSmallCatalog ? ent.row_count !== 0 : false;
        }
      }
      return next;
    });
  }, [source.conn?.conn_id, source.entities, source.entitiesTotal]);

  useEffect(() => {
    const curConnId = source.conn?.conn_id ?? null;
    if (source.entities.length === 0) return;
    setPairMap((prev) => {
      const sourceNames = new Set(source.entities.map((e) => e.name));
      const next: Record<string, string> = {};
      for (const [k, v] of Object.entries(prev)) {
        if (sourceNames.has(k) && (!curConnId || curConnId === lastSourceConnIdRef.current)) {
          next[k] = v;
        }
      }
      for (const ent of source.entities) {
        if (!next[ent.name] || !target.entities.some((t) => t.name === next[ent.name])) {
          next[ent.name] = defaultTargetMatch(
            ent.name,
            target.entities,
            target.tile === "file"
          );
        }
      }
      return next;
    });
  }, [source.conn?.conn_id, source.entities, target.entities]);

  const targetTileRef = useRef<ConnectorTile>(target.tile);
  targetTileRef.current = target.tile;
  const targetExportFormatRef = useRef<"xlsx" | "csv">(target.exportFormat);
  targetExportFormatRef.current = target.exportFormat;
  const targetConnIdRef = useRef<string | undefined>(target.conn?.conn_id);
  targetConnIdRef.current = target.conn?.conn_id;
  const targetConnectedRef = useRef<boolean>(Boolean(initialState.targetConn));
  targetConnectedRef.current = Boolean(target.conn);
  const exportSyncInFlightRef = useRef(false);
  const lastExportSyncKeyRef = useRef<string | null>(null);
  const targetOpGenRef = useRef(0);

  const syncFileExportTarget = useCallback(
    async (sourceConnId: string | null, format: "xlsx" | "csv", force = false) => {
      if (targetTileRef.current !== "file") return;
      const key = `${sourceConnId ?? "standalone"}:${format}`;
      if (
        exportSyncInFlightRef.current ||
        (!force && lastExportSyncKeyRef.current === key && targetConnectedRef.current)
      ) {
        return;
      }
      exportSyncInFlightRef.current = true;
      const gen = ++targetOpGenRef.current;
      const existingTgtConnId = targetConnIdRef.current;
      const connId = existingTgtConnId ?? randomId("conn_tgt");
      setTarget((prev) => ({
        ...prev,
        probing: true,
        probingMessage: "Preparing export destination...",
        conn: existingTgtConnId ? prev.conn : null,
        entities: existingTgtConnId ? prev.entities : [],
        entitiesTotal: existingTgtConnId ? prev.entitiesTotal : 0,
        totalRows: existingTgtConnId ? prev.totalRows : null,
        errorDetail: null,
      }));
      try {
        const created = await transport.registerConnection({
          conn_id: connId,
          replace_conn_id: existingTgtConnId ?? undefined,
          role: "target",
          protocol: "file_export",
          endpoint_url: `export://cleaned.${format}`,
          export_format: format,
          target_mirror_conn_id: sourceConnId ?? undefined,
        });
        if (targetOpGenRef.current !== gen || targetTileRef.current !== "file") return;
        let ents: EntityListItem[] = [];
        let total = 0;
        if (sourceConnId) {
          const listed = await transport
            .listEntities(created.conn_id, { limit: 250, offset: 0 })
            .catch(() => null);
          if (targetOpGenRef.current !== gen || targetTileRef.current !== "file") return;
          ents = listed?.entities ?? [];
          total = listed?.total ?? ents.length;
        }
        lastExportSyncKeyRef.current = key;
        targetConnectedRef.current = true;
        targetConnIdRef.current = created.conn_id;
        setTarget((prev) => {
          if (prev.tile !== "file") return prev;
          return {
            ...prev,
            probing: false,
            expanded: false,
            conn: created,
            entities: ents,
            entitiesTotal: total,
            exportFormat: format,
            errorDetail: null,
            steps: [
              {
                step: 1,
                name: "Network Reachability",
                status: "passed",
                detail: "Ready",
              },
              {
                step: 2,
                name: "Protocol Detection",
                status: "passed",
                detail: `${format.toUpperCase()}`,
              },
              {
                step: 3,
                name: "Auth & Discovery",
                status: "passed",
                detail: ents.length > 0 ? "Synced" : "Pending source",
              },
            ],
          };
        });
      } catch (err) {
        if (targetOpGenRef.current !== gen || targetTileRef.current !== "file") return;
        const errStatus = getErrorStatus(err) ?? 400;
        setTarget((prev) => ({
          ...prev,
          probing: false,
          conn: null,
          errorDetail: {
            status: errStatus,
            errorTitle: "Could not prepare export file",
            reason: err instanceof Error ? err.message : "Export setup failed.",
            suggestedFix: "Select .xlsx or .csv format and try again.",
            technicalDetail: err instanceof Error ? err.message : String(err),
            code: errStatus === 429 ? "QUOTA_EXCEEDED" : "EXPORT_SETUP_FAILED",
          },
        }));
      } finally {
        exportSyncInFlightRef.current = false;
      }
    },
    [transport]
  );

  const handleSourceFileUpload = async (
    file: File,
    headerRow: number,
    autoDetectHeader = !source.manualHeaderOverride
  ) => {
    if (probingRef.current.source) return;
    if (file.size > maxUploadMb * 1024 * 1024) {
      const msg = `This file exceeds the maximum upload size of ${maxUploadMb} MB.`;
      setSource((prev) => ({
        ...prev,
        probing: false,
        conn: null,
        entities: [],
        entitiesTotal: 0,
        errorDetail: {
          status: 413,
          errorTitle: "File is too large",
          reason: msg,
          suggestedFix: `Split or compress the file under ${maxUploadMb} MB and try again.`,
          technicalDetail: `size=${file.size} max=${maxUploadMb * 1024 * 1024}`,
          code: "FILE_TOO_LARGE",
        },
      }));
      return;
    }
    const isSameFile = source.selectedFile === file;
    const effectiveAutoDetect = isSameFile ? autoDetectHeader : true;
    const connId =
      isSameFile && source.conn?.conn_id ? source.conn.conn_id : randomId("conn_src");
    probingRef.current.source = true;
    setSource((prev) => ({
      ...prev,
      selectedFile: file,
      probing: true,
      errorDetail: null,
      uploadNote: null,
      adjustingHeaderRow: false,
      manualHeaderOverride: isSameFile ? prev.manualHeaderOverride : false,
      steps: [
        { step: 1, name: "Network Reachability", status: "passed", detail: "Verified" },
        { step: 2, name: "Protocol Detection", status: "skipped", detail: "Checking..." },
        { step: 3, name: "Auth & Discovery", status: "skipped", detail: "Waiting..." },
      ],
    }));
    try {
      const summary = await transport.uploadConnectionFile({
        file,
        conn_id: connId,
        role: "source",
        header_row: isSameFile ? headerRow : 1,
        auto_detect_header: effectiveAutoDetect,
        skip_footer_rows: 0,
        sync_mode: "full",
      });
      const listed = await transport.listEntities(summary.conn_id, { limit: 100, offset: 0 });
      const totalRows = listed.entities.reduce(
        (sum, e) => (typeof e.row_count === "number" ? sum + e.row_count : sum),
        0
      );
      const hasRowCounts = listed.entities.some((e) => typeof e.row_count === "number");
      const diag = summary.upload_diagnostics ?? {};
      const detectedRow =
        typeof diag.detected_header_row === "number" ? diag.detected_header_row : headerRow;
      const detectedDelim =
        typeof diag.detected_delimiter === "string" ? diag.detected_delimiter : "";
      const noteParts: string[] = [];
      if (detectedRow > 1) {
        noteParts.push(`Detected headers on row ${detectedRow}`);
      }
      if (detectedDelim === ";") noteParts.push("Semicolon separated");
      else if (detectedDelim === "|") noteParts.push("Pipe separated");
      else if (detectedDelim === "\t") noteParts.push("Tab separated");
      const noteText = noteParts.length > 0 ? noteParts.join(" • ") : null;

      setSource((prev) => ({
        ...prev,
        probing: false,
        expanded: false,
        conn: summary,
        headerRow: detectedRow,
        uploadNote: noteText,
        entities: listed.entities,
        entitiesTotal: listed.total ?? listed.entities.length,
        totalRows: hasRowCounts ? totalRows : null,
        errorDetail: null,
        steps: [
          { step: 1, name: "Network Reachability", status: "passed", detail: "Verified" },
          { step: 2, name: "Protocol Detection", status: "passed", detail: "Verified" },
          { step: 3, name: "Auth & Discovery", status: "passed", detail: "Ready" },
        ],
      }));
      onConnectionReset?.();
      onToast?.(
        noteText ? `File ready: ${file.name} (${noteText})` : `File ready: ${file.name}`,
        "success"
      );
      if (targetTileRef.current === "file") {
        await syncFileExportTarget(
          summary.conn_id,
          targetExportFormatRef.current,
          isSameFile
        );
      }
    } catch (err) {
      const msg = err instanceof Error ? err.message : String(err);
      setSource((prev) => ({
        ...prev,
        probing: false,
        conn: null,
        entities: [],
        steps: prev.steps.map((s) =>
          s.step >= 2 ? { ...s, status: "failed", detail: "Could not read file" } : s
        ),
        errorDetail: {
          status: getErrorStatus(err) ?? 400,
          errorTitle: "Could not read that file",
          reason: msg,
          suggestedFix: "Check that the file is a valid .xlsx, .csv, .tsv, or .parquet file and verify the header row number.",
          technicalDetail: msg,
          code: "FILE_UPLOAD_FAILED",
        },
      }));
    } finally {
      probingRef.current.source = false;
    }
  };

  const handleSqliteFileUpload = async (role: "source" | "target", file: File) => {
    if (probingRef.current[role]) return;
    const isSource = role === "source";
    const side = isSource ? source : target;
    const setSide = isSource ? setSource : setTarget;
    if (file.size > maxUploadMb * 1024 * 1024) {
      const msg = `This database file exceeds the maximum upload size of ${maxUploadMb} MB.`;
      setSide((prev) => ({
        ...prev,
        probing: false,
        conn: null,
        entities: [],
        entitiesTotal: 0,
        errorDetail: {
          status: 413,
          errorTitle: "Database file is too large",
          reason: msg,
          suggestedFix: `Use a database file under ${maxUploadMb} MB and try again.`,
          technicalDetail: `size=${file.size} max=${maxUploadMb * 1024 * 1024}`,
          code: "FILE_TOO_LARGE",
        },
      }));
      return;
    }
    const targetGen = !isSource ? ++targetOpGenRef.current : 0;
    const isSameFile = side.selectedFile === file;
    const connId =
      isSameFile && side.conn?.conn_id
        ? side.conn.conn_id
        : randomId(isSource ? "conn_src" : "conn_tgt");
    probingRef.current[role] = true;

    setSide((prev) => ({
      ...prev,
      selectedFile: file,
      probing: true,
      errorDetail: null,
      uploadNote: null,
      steps: [
        { step: 1, name: "Network Reachability", status: "passed", detail: "Verified" },
        { step: 2, name: "Protocol Detection", status: "skipped", detail: "Checking..." },
        { step: 3, name: "Auth & Discovery", status: "skipped", detail: "Waiting..." },
      ],
    }));

    try {
      const summary = await transport.uploadSqliteFile({ file, conn_id: connId, role });
      const listed = await transport.listEntities(summary.conn_id, { limit: 100, offset: 0 });
      if (!isSource && targetOpGenRef.current !== targetGen) return;
      const totalRows = listed.entities.reduce(
        (sum, e) => (typeof e.row_count === "number" ? sum + e.row_count : sum),
        0
      );
      const hasRowCounts = listed.entities.some((e) => typeof e.row_count === "number");
      setSide((prev) => ({
        ...prev,
        probing: false,
        expanded: false,
        conn: summary,
        entities: listed.entities,
        entitiesTotal: listed.total ?? listed.entities.length,
        totalRows: hasRowCounts ? totalRows : null,
        uploadNote: `Loaded ${file.name}`,
        errorDetail: null,
        steps: [
          { step: 1, name: "Network Reachability", status: "passed", detail: "Verified" },
          { step: 2, name: "Protocol Detection", status: "passed", detail: "Verified" },
          { step: 3, name: "Auth & Discovery", status: "passed", detail: "Ready" },
        ],
      }));
      onConnectionReset?.();
      onToast?.(
        `SQLite ready: ${file.name} (${listed.entities.length} table${listed.entities.length === 1 ? "" : "s"})`,
        "success"
      );
      if (isSource && targetTileRef.current === "file") {
        await syncFileExportTarget(summary.conn_id, targetExportFormatRef.current, isSameFile);
      }
    } catch (err) {
      if (!isSource && targetOpGenRef.current !== targetGen) return;
      const msg = err instanceof Error ? err.message : String(err);
      setSide((prev) => ({
        ...prev,
        probing: false,
        conn: null,
        entities: [],
        totalRows: null,
        steps: prev.steps.map((s) =>
          s.step >= 2 ? { ...s, status: "failed", detail: "Could not open database" } : s
        ),
        errorDetail: {
          status: getErrorStatus(err) ?? 400,
          errorTitle: "Could not open SQLite database file",
          reason: msg,
          suggestedFix: "Confirm the file is a valid .sqlite, .sqlite3, or .db database.",
          technicalDetail: msg,
          code: "SQLITE_UPLOAD_FAILED",
        },
      }));
    } finally {
      probingRef.current[role] = false;
    }
  };

  const handleConnect = async (
    role: "source" | "target",
    options?: {
      overrideCredential?: string;
      endpointUrlOverride?: string;
      authProfileOverride?: string;
      protocolOverride?: ConnectorProtocol;
      profileTemplateOverride?: string;
      probingMessageOverride?: string;
    }
  ) => {
    if (probingRef.current[role]) return;
    const side = role === "source" ? source : target;
    const setSide = role === "source" ? setSource : setTarget;
    const overrideCredential = options?.overrideCredential;

    const isServerForm =
      !options?.endpointUrlOverride && side.tile === "database" && side.dbMode === "server_form";
    let resolvedEndpoint = (options?.endpointUrlOverride ?? side.endpointUrl).trim();
    let formSecretUri: string | null = null;

    if (isServerForm) {
      const host = side.dbHost.trim();
      const port = side.dbPort.trim() || (side.dbDialect === "postgresql" ? "5432" : side.dbDialect.startsWith("mysql") ? "3306" : "1433");
      const dbName = side.dbName.trim();
      if (!host || !dbName) {
        setSide((prev) => ({
          ...prev,
          errorDetail: {
            status: 400,
            errorTitle: "Enter database host and name first",
            reason: "Please provide the database server host and database name before connecting.",
            suggestedFix: "Fill in Host and Database Name, then click Connect.",
            technicalDetail: "Missing dbHost or dbName in server form",
            code: "EMPTY_ENDPOINT",
          },
        }));
        return;
      }
      const safeDb = encodeURIComponent(dbName);
      resolvedEndpoint = `${side.dbDialect}://${host}:${port}/${safeDb}`;
      const u = side.dbUser.trim();
      const p = side.dbPass;
      if (u || p) {
        const authPrefix = `${encodeURIComponent(u)}${p ? `:${encodeURIComponent(p)}` : ""}@`;
        formSecretUri = `${side.dbDialect}://${authPrefix}${host}:${port}/${safeDb}`;
      }
    } else if (!resolvedEndpoint) {
      setSide((prev) => ({
        ...prev,
        errorDetail: {
          status: 400,
          errorTitle: "Enter an address first",
          reason: "Please provide a web address or database connection string before connecting.",
          suggestedFix: "Enter a valid https:// URL or database address.",
          technicalDetail: "Empty endpoint_url",
          code: "EMPTY_ENDPOINT",
        },
      }));
      return;
    }

    const targetGen = role === "target" ? ++targetOpGenRef.current : 0;
    const existingConnId = side.conn?.conn_id;
    const connId = existingConnId ?? randomId(role === "source" ? "conn_src" : "conn_tgt");
    const secretToSave = (overrideCredential ?? formSecretUri ?? side.credentialValue).trim();

    if (
      side.credentialType === "client_credentials" &&
      !overrideCredential &&
      !options?.authProfileOverride &&
      (!side.tokenUrl.trim() || !side.clientId.trim() || !side.clientSecret.trim())
    ) {
      setSide((prev) => ({
        ...prev,
        errorDetail: {
          status: 400,
          errorTitle: "Missing sign-in details",
          reason: "Client credentials sign-in requires a Token URL, Client ID, and Client secret.",
          suggestedFix: "Complete all three fields or choose a different sign-in method.",
          technicalDetail: "Missing client_credentials fields",
          code: "INVALID_CONFIG",
        },
      }));
      return;
    }

    probingRef.current[role] = true;

    setSide((prev) => ({
      ...prev,
      probing: true,
      probingMessage: options?.probingMessageOverride ?? null,
      errorDetail: null,
      needsAuthRetry: false,
      uploadNote: null,
      steps: [
        { step: 1, name: "Network Reachability", status: "passed", detail: "Checking address..." },
        { step: 2, name: "Protocol Detection", status: "skipped", detail: "Waiting..." },
        { step: 3, name: "Auth & Discovery", status: "skipped", detail: "Waiting..." },
      ],
    }));

    try {
      let authProfile: string | undefined =
        options?.authProfileOverride ?? side.oauthAuthProfile ?? side.conn?.auth_profile ?? undefined;
      // Guard against browser password autofill accidentally overwriting database endpoint URIs
      const shouldSaveDbUri =
        (side.tile === "database" || side.credentialType === "db_uri") &&
        secretToSave.includes("://");
      if (
        side.credentialType === "client_credentials" &&
        !overrideCredential &&
        !options?.authProfileOverride
      ) {
        const profileName = randomId("auth");
        const parsedScopes = side.oauthScopes
          .split(/[\s,]+/)
          .map((s) => s.trim())
          .filter(Boolean);
        await transport.registerStaticAuth({
          profile_name: profileName,
          auth_type: "client_credentials",
          client_id: side.clientId.trim(),
          client_secret: side.clientSecret.trim(),
          token_url: side.tokenUrl.trim(),
          scopes: parsedScopes,
          allow_private_network: privateNetworkAllowed ? side.allowPrivate : false,
        });
        authProfile = profileName;
      } else if (
        secretToSave &&
        !options?.authProfileOverride &&
        (side.tile !== "database" || shouldSaveDbUri)
      ) {
        const profileName = randomId("auth");
        await transport.registerStaticAuth({
          profile_name: profileName,
          auth_type: side.tile === "database" ? "db_uri" : side.credentialType,
          api_key: side.credentialType === "api_key" && !shouldSaveDbUri ? secretToSave : undefined,
          access_token:
            side.credentialType === "bearer" && !shouldSaveDbUri ? secretToSave : undefined,
          db_uri: shouldSaveDbUri ? secretToSave : undefined,
          header_name:
            side.credentialType === "api_key" && side.customHeaderName.trim()
              ? side.customHeaderName.trim()
              : undefined,
        });
        authProfile = profileName;
      }

      let protocol: ConnectorProtocol = options?.protocolOverride ?? "auto";
      let profileTemplate: string | undefined = options?.profileTemplateOverride;
      if (!options?.protocolOverride) {
        if (side.tile === "database") {
          protocol = "sql";
        } else if (side.tile === "sap") {
          protocol = "odata";
        } else if (side.tile === "salesforce") {
          protocol = "yaml_profile";
          profileTemplate = profileTemplate ?? side.conn?.profile_template ?? "salesforce_bulk_v2";
        }
      }

      const res = await transport.probeConnection({
        conn_id: connId,
        replace_conn_id: existingConnId ?? undefined,
        role,
        protocol,
        endpoint_url: resolvedEndpoint,
        auth_profile: authProfile,
        profile_template: profileTemplate,
        api_version: "v61.0",
        allow_private_network: privateNetworkAllowed ? side.allowPrivate : false,
        register_on_success: true,
      });

      const isExternalTarget = role === "target" && protocol !== "file_export";
      const listed = await transport
        .listEntities(res.conn_id, {
          limit: isExternalTarget ? 500 : 100,
          offset: 0,
          ...(isExternalTarget ? { writableOnly: true } : {}),
        })
        .catch(() => null);
      const fallbackEntities = isExternalTarget
        ? res.entities.filter((e) => e.writable !== false)
        : res.entities;
      const entities = listed ? listed.entities : fallbackEntities;
      const totalRows =
        res.total_rows ??
        (entities.some((e) => typeof e.row_count === "number")
          ? entities.reduce((sum, e) => (typeof e.row_count === "number" ? sum + e.row_count : sum), 0)
          : null);

      if (role === "target" && targetOpGenRef.current !== targetGen) return;
      if (role === "target") {
        targetConnIdRef.current = res.summary.conn_id;
        targetConnectedRef.current = true;
      }

      setSide((prev) => ({
        ...prev,
        probing: false,
        expanded: false,
        conn: res.summary,
        oauthAuthProfile: res.summary.auth_profile ?? authProfile ?? prev.oauthAuthProfile,
        entities,
        entitiesTotal: listed?.total ?? res.entity_count ?? entities.length,
        totalRows,
        steps: res.steps,
        errorDetail: null,
        needsAuthRetry: false,
        retryToken: "",
      }));
      onConnectionReset?.();
      onToast?.(
        `${role === "source" ? "Source" : "Destination"} connected (${listed?.total ?? res.entity_count ?? entities.length} table${(listed?.total ?? res.entity_count ?? entities.length) === 1 ? "" : "s"})`,
        "success"
      );

      if (role === "source" && targetTileRef.current === "file") {
        await syncFileExportTarget(res.conn_id, targetExportFormatRef.current);
      }
    } catch (err) {
      if (role === "target" && targetOpGenRef.current !== targetGen) return;
      if (err instanceof ProbeError) {
        setSide((prev) => ({
          ...prev,
          probing: false,
          conn: null,
          entities: [],
          totalRows: null,
          steps: err.detail.steps.length > 0 ? err.detail.steps : prev.steps,
          needsAuthRetry: err.status === 401 || err.detail.code === "AUTH_REQUIRED",
          errorDetail: {
            status: err.status,
            errorTitle: err.detail.error_title,
            reason: err.detail.plain_english_reason,
            suggestedFix: err.detail.suggested_fix,
            technicalDetail: err.detail.technical_detail,
            code: err.detail.code,
          },
        }));
      } else {
        const msg = err instanceof Error ? err.message : String(err);
        setSide((prev) => ({
          ...prev,
          probing: false,
          conn: null,
          entities: [],
          totalRows: null,
          errorDetail: {
            status: getErrorStatus(err) ?? 502,
            errorTitle: "Connection check failed",
            reason: msg,
            suggestedFix: "Verify the address and credentials, then try again.",
            technicalDetail: msg,
            code: "CONNECTION_FAILED",
          },
        }));
      }
    } finally {
      probingRef.current[role] = false;
    }
  };

  const applyConnectedOAuthResult = async (
    role: "source" | "target",
    outcome: OAuthStatusResult
  ) => {
    const setSide = role === "source" ? setSource : setTarget;
    oauthCleanupsRef.current[role]?.();
    oauthCleanupsRef.current[role] = null;

    if (outcome.status === "error" || outcome.status === "expired") {
      const msg = outcome.error || "Sign-in did not complete. Please try again.";
      setSide((prev) => ({
        ...prev,
        probing: false,
        oauthPending: null,
        errorDetail: {
          status: 400,
          errorTitle: outcome.status === "expired" ? "Sign-in session expired" : "Sign-in failed",
          reason: msg,
          suggestedFix: "Click the sign-in button again to authorize access.",
          technicalDetail: msg,
          code: outcome.status === "expired" ? "OAUTH_EXPIRED" : "OAUTH_FAILED",
        },
      }));
      return;
    }

    if (outcome.status === "discovery_failed") {
      const resolvedFailedProfile = outcome.auth_profile ?? outcome.profile_name;
      const errInfo = outcome.error_detail;
      const reason =
        errInfo?.plain_english_reason ||
        outcome.error ||
        "We signed you in, but could not load tables from the server.";
      setSide((prev) => ({
        ...prev,
        probing: false,
        expanded: true,
        oauthPending: null,
        oauthAuthProfile: resolvedFailedProfile,
        endpointUrl: outcome.instance_url ?? prev.endpointUrl,
        conn: null,
        entities: [],
        steps:
          errInfo && Array.isArray(errInfo.steps) && errInfo.steps.length > 0
            ? errInfo.steps
            : prev.steps,
        needsAuthRetry: false,
        errorDetail: {
          status: 502,
          errorTitle: errInfo?.error_title || "Signed in, but could not load tables",
          reason,
          suggestedFix:
            errInfo?.suggested_fix ||
            "Verify your instance address or permissions, then click Retry Connection.",
          technicalDetail: errInfo?.technical_detail || reason,
          code: errInfo?.code || "DISCOVERY_FAILED",
        },
      }));
      return;
    }

    const resolvedUrlCandidate = (outcome.instance_url ?? "").trim();
    if (
      outcome.status === "ready_to_probe" ||
      ((outcome.status as string) === "completed" && !outcome.conn_id) ||
      (outcome.status === "needs_url" && Boolean(resolvedUrlCandidate))
    ) {
      const resolvedProfile = outcome.auth_profile ?? outcome.profile_name;
      const resolvedInstanceUrl = resolvedUrlCandidate || undefined;
      setSide((prev) => ({
        ...prev,
        probing: true,
        probingMessage: "Completing sign-in and loading tables...",
        oauthPending: null,
        oauthAuthProfile: resolvedProfile,
        endpointUrl: resolvedInstanceUrl ?? prev.endpointUrl,
        errorDetail: null,
      }));
      await handleConnect(role, {
        endpointUrlOverride: resolvedInstanceUrl,
        authProfileOverride: resolvedProfile,
        protocolOverride: (outcome.protocol as ConnectorProtocol | null) ?? undefined,
        profileTemplateOverride: outcome.profile_template ?? undefined,
        probingMessageOverride: "Completing sign-in and loading tables...",
      });
      return;
    }

    if (outcome.status === "connected" && outcome.conn_id) {
      const resolvedProfile = outcome.auth_profile ?? outcome.profile_name;
      const isExternalTarget = role === "target" && outcome.protocol !== "file_export";
      try {
        const [listed, allConns] = await Promise.all([
          transport
            .listEntities(outcome.conn_id, {
              limit: isExternalTarget ? 500 : 100,
              offset: 0,
              ...(isExternalTarget ? { writableOnly: true } : {}),
            })
            .catch(() => null),
          transport.listConnections().catch(() => []),
        ]);
        const entities = listed?.entities ?? [];
        const existingConn = allConns.find((c) => c.conn_id === outcome.conn_id);
        const matchedConn: ConnectionSummary = existingConn
          ? {
              ...existingConn,
              auth_profile: existingConn.auth_profile ?? resolvedProfile,
              protocol: existingConn.protocol || outcome.protocol || "openapi3",
            }
          : {
              conn_id: outcome.conn_id,
              protocol: outcome.protocol || "openapi3",
              endpoint_url: outcome.instance_url ?? "",
              auth_profile: resolvedProfile,
              allow_private_network: false,
            };
        if (role === "target") {
          targetConnIdRef.current = matchedConn.conn_id;
          targetConnectedRef.current = true;
        }
        setSide((prev) => ({
          ...prev,
          probing: false,
          expanded: false,
          oauthPending: null,
          oauthAuthProfile: resolvedProfile,
          endpointUrl: outcome.instance_url ?? prev.endpointUrl,
          conn: matchedConn,
          entities,
          entitiesTotal: listed?.total ?? outcome.entity_count ?? entities.length,
          totalRows: null,
          steps: [
            { step: 1, name: "Network Reachability", status: "passed", detail: "Verified." },
            { step: 2, name: "Protocol Detection", status: "passed", detail: "Signed in via OAuth." },
            {
              step: 3,
              name: "Auth & Discovery",
              status: "passed",
              detail: `Discovered ${entities.length} table(s)/object(s).`,
            },
          ],
          errorDetail: null,
          needsAuthRetry: false,
        }));
        onConnectionReset?.();
        onToast?.(
          `${role === "source" ? "Source" : "Destination"} signed in and connected (${entities.length} table${entities.length === 1 ? "" : "s"})`,
          "success"
        );
        if (role === "source" && targetTileRef.current === "file") {
          await syncFileExportTarget(outcome.conn_id, targetExportFormatRef.current);
        }
        return;
      } catch (err) {
        const msg = err instanceof Error ? err.message : "Could not load discovered tables.";
        setSide((prev) => ({
          ...prev,
          probing: false,
          oauthPending: null,
          oauthAuthProfile: resolvedProfile,
          endpointUrl: outcome.instance_url ?? prev.endpointUrl,
          errorDetail: {
            status: 502,
            errorTitle: "Signed in, but discovery failed",
            reason: msg,
            suggestedFix: "Confirm the web address below and click Connect.",
            technicalDetail: msg,
            code: "DISCOVERY_FAILED",
          },
        }));
        return;
      }
    }

    // status === "needs_url" (or "authenticated"): provider omitted instance URL
    const resolvedAuthOnlyProfile = outcome.auth_profile ?? outcome.profile_name;
    setSide((prev) => ({
      ...prev,
      probing: false,
      manualConnectOpen: true,
      oauthPending: null,
      oauthAuthProfile: resolvedAuthOnlyProfile,
      endpointUrl: outcome.instance_url ?? prev.endpointUrl,
      errorDetail: null,
    }));
    onToast?.(
      outcome.error || "Sign-in succeeded. Enter your server address below and click Connect.",
      "info"
    );
  };

  const handleDiscoverOAuth = async (role: "source" | "target") => {
    if (typeof transport.discoverOAuth !== "function") return;
    const side = role === "source" ? source : target;
    const setSide = role === "source" ? setSource : setTarget;
    const issuerUrl = (side.oauthCustomIssuerUrl || side.endpointUrl).trim();
    if (!issuerUrl) {
      setSide((prev) => ({
        ...prev,
        errorDetail: {
          status: 400,
          errorTitle: "Enter a Discovery URL first",
          reason: "Provide your identity server or web address to look up OAuth endpoints.",
          suggestedFix: "Enter a URL such as https://login.example.com and try again.",
          technicalDetail: "Empty issuerUrl",
          code: "INVALID_URI",
        },
      }));
      return;
    }
    setSide((prev) => ({ ...prev, oauthDiscovering: true, errorDetail: null }));
    try {
      const meta = await transport.discoverOAuth(
        issuerUrl,
        privateNetworkAllowed ? side.allowPrivate : false
      );
      setSide((prev) => ({
        ...prev,
        oauthDiscovering: false,
        oauthCustomIssuerUrl: meta.issuer ?? prev.oauthCustomIssuerUrl,
        oauthCustomAuthorizeUrl: meta.authorization_endpoint,
        oauthCustomTokenUrl: meta.token_endpoint,
        oauthCustomScopes:
          prev.oauthCustomScopes.trim() || meta.scopes_supported.slice(0, 5).join(" "),
      }));
      onToast?.("OAuth endpoints discovered automatically.", "success");
    } catch (err) {
      const msg = err instanceof Error ? err.message : "Could not auto-detect OAuth endpoints.";
      setSide((prev) => ({
        ...prev,
        oauthDiscovering: false,
        errorDetail: {
          status: getErrorStatus(err) ?? 400,
          errorTitle: "OAuth discovery failed",
          reason: msg,
          suggestedFix: "Enter the Authorize and Token URLs manually or verify the server URL.",
          technicalDetail: msg,
          code: "OAUTH_DISCOVERY_FAILED",
        },
      }));
    }
  };

  const handleStartOAuth = async (role: "source" | "target", provider?: OAuthProviderInfo) => {
    if (typeof transport.startOAuth !== "function") return;
    const side = role === "source" ? source : target;
    const setSide = role === "source" ? setSource : setTarget;

    if (!provider && !side.oauthCustomClientId.trim()) {
      setSide((prev) => ({
        ...prev,
        errorDetail: {
          status: 400,
          errorTitle: "Client ID required",
          reason: "Enter your OAuth app Client ID before signing in.",
          suggestedFix: "Paste the Client ID from your OAuth app configuration.",
          technicalDetail: "Missing oauthCustomClientId",
          code: "INVALID_CONFIG",
        },
      }));
      return;
    }

    // Open popup synchronously on click to avoid browser async pop-up blockers.
    const popup =
      typeof window !== "undefined"
        ? window.open("about:blank", "gtadx_oauth", "width=540,height=680,noopener=false")
        : null;
    if (popup && !popup.closed) {
      try {
        if ("document" in popup && popup.document) {
          popup.document.open();
          popup.document.write(
            "<!doctype html><html lang='en'><head><meta charset='utf-8'><title>GT-ADX Sign-In</title></head>" +
              "<body style='margin:0;min-height:100vh;display:flex;align-items:center;justify-content:center;" +
              "background:#f7f6f4;color:#2b144d;font-family:system-ui,-apple-system,sans-serif;'>" +
              "<p style='font-size:15px;font-weight:500;'>Redirecting to sign-in...</p>" +
              "</body></html>"
          );
          popup.document.close();
        }
      } catch {
        // Ignore cross-origin/mock popup document write limitations
      }
    }
    const popupBlocked = !popup || popup.closed;

    setSide((prev) => ({ ...prev, errorDetail: null }));

    try {
      const frontendOrigin =
        typeof window !== "undefined" ? window.location.origin : "http://localhost:3000";
      const customScopes = side.oauthCustomScopes
        .split(/[\s,]+/)
        .map((s) => s.trim())
        .filter(Boolean);
      const protocol =
        provider?.default_protocol ??
        (side.tile === "salesforce"
          ? "yaml_profile"
          : side.tile === "sap"
            ? "odata"
            : undefined);
      const profileTemplate =
        provider?.default_profile_template ??
        (side.tile === "salesforce" ? "salesforce_bulk_v2" : undefined);
      const oauthConnId = randomId(role === "source" ? "conn_src" : "conn_tgt");

      const startRes = await transport.startOAuth(
        provider
          ? {
              provider_id: provider.id,
              instance_url: side.endpointUrl.trim() || undefined,
              side: role,
              conn_id: oauthConnId,
              protocol,
              profile_template: profileTemplate,
              api_version: "v61.0",
              allow_private_network: privateNetworkAllowed ? side.allowPrivate : false,
              frontend_origin: frontendOrigin,
            }
          : {
              custom_oauth: {
                authorize_url: side.oauthCustomAuthorizeUrl.trim(),
                token_url: side.oauthCustomTokenUrl.trim(),
                issuer_url: side.oauthCustomIssuerUrl.trim() || undefined,
                api_base_url: side.endpointUrl.trim() || undefined,
                client_id: side.oauthCustomClientId.trim(),
                client_secret: side.oauthCustomClientSecret.trim() || undefined,
                scopes: customScopes,
              },
              instance_url: side.endpointUrl.trim() || undefined,
              side: role,
              conn_id: oauthConnId,
              protocol,
              profile_template: profileTemplate,
              api_version: "v61.0",
              allow_private_network: privateNetworkAllowed ? side.allowPrivate : false,
              frontend_origin: frontendOrigin,
            }
      );

      if (popup && !popup.closed) {
        popup.location.href = startRes.authorize_url;
      }

      oauthCleanupsRef.current[role]?.();

      const allowedOrigins = new Set<string>(
        [transport.getApiOrigin?.(), frontendOrigin].filter(
          (v): v is string => typeof v === "string" && v.length > 0
        )
      );
      let completed = false;
      let timerId: number | null = null;

      const cleanup = () => {
        if (typeof window !== "undefined") {
          window.removeEventListener("message", onMessage);
          if (timerId !== null) {
            window.clearInterval(timerId);
            timerId = null;
          }
        }
      };

      const finish = (outcome: OAuthStatusResult) => {
        if (completed || handledOAuthStatesRef.current.has(outcome.state)) return;
        handledOAuthStatesRef.current.add(outcome.state);
        completed = true;
        cleanup();
        try {
          if (popup && !popup.closed) {
            popup.close();
          }
        } catch {
          // Ignore popup close errors
        }
        void applyConnectedOAuthResult(role, outcome);
      };

      const onMessage = (event: MessageEvent) => {
        if (!allowedOrigins.has(event.origin)) return;
        const data = event.data as Record<string, unknown> | null;
        if (
          !data ||
          data.type !== "gtadx_oauth_complete" ||
          data.state !== startRes.state
        ) {
          return;
        }
        finish({
          state: String(data.state),
          status: (data.status as OAuthStatusResult["status"]) ?? "error",
          conn_id: typeof data.conn_id === "string" ? data.conn_id : null,
          profile_name:
            typeof data.profile_name === "string" ? data.profile_name : startRes.profile_name,
          auth_profile:
            typeof data.auth_profile === "string"
              ? data.auth_profile
              : typeof data.profile_name === "string"
                ? data.profile_name
                : startRes.profile_name,
          instance_url: typeof data.instance_url === "string" ? data.instance_url : null,
          protocol: typeof data.protocol === "string" ? data.protocol : null,
          profile_template:
            typeof data.profile_template === "string" ? data.profile_template : null,
          side: data.side === "source" || data.side === "target" ? data.side : null,
          entity_count: typeof data.entity_count === "number" ? data.entity_count : null,
          error: typeof data.error === "string" ? data.error : null,
          error_detail:
            data.error_detail && typeof data.error_detail === "object"
              ? (data.error_detail as OAuthStatusResult["error_detail"])
              : null,
        });
      };

      if (typeof window !== "undefined") {
        window.addEventListener("message", onMessage);
        if (typeof transport.getOAuthStatus === "function") {
          const startedAt = Date.now();
          timerId = window.setInterval(() => {
            if (Date.now() - startedAt > 10 * 60 * 1000) {
              finish({
                state: startRes.state,
                status: "expired",
                profile_name: startRes.profile_name,
                error: "Sign-in timed out after 10 minutes. Please try again.",
              });
              return;
            }
            void transport
              .getOAuthStatus?.(startRes.state)
              .then((st) => {
                if (st && st.status !== "pending") {
                  finish(st);
                }
              })
              .catch(() => {
                // Keep polling transiently while user authorizes in popup
              });
          }, 1200);
        }
      }

      oauthCleanupsRef.current[role] = cleanup;
      setSide((prev) => ({
        ...prev,
        oauthPending: {
          state: startRes.state,
          providerLabel: provider?.label ?? "Custom OAuth",
          authorizeUrl: startRes.authorize_url,
          popupBlocked,
        },
      }));
    } catch (err) {
      if (popup && !popup.closed) {
        popup.close();
      }
      const msg = err instanceof Error ? err.message : "Could not start sign-in flow.";
      setSide((prev) => ({
        ...prev,
        oauthPending: null,
        errorDetail: {
          status: getErrorStatus(err) ?? 400,
          errorTitle: "Could not start OAuth sign-in",
          reason: msg,
          suggestedFix: "Verify the configuration and web address, then try again.",
          technicalDetail: msg,
          code: "OAUTH_START_FAILED",
        },
      }));
    }
  };

  const handleFindHiddenLinks = async () => {
    if (!source.conn) return;
    setLinksOpen(true);
    setScanningLinks(true);
    setLinksMessage(null);
    try {
      const res = await transport.analyzeForensics(source.conn.conn_id);
      setLinkProposals(res.proposals);
      if (res.note) {
        setLinksMessage(res.note);
      } else if (res.proposals.length === 0) {
        setLinksMessage("No additional hidden links were found between these tables.");
      }
    } catch (err) {
      setLinksMessage(err instanceof Error ? err.message : "Could not scan table links.");
    } finally {
      setScanningLinks(false);
    }
  };

  const handleConfirmLink = async (edge: ProposedForeignKeyEdge) => {
    if (!source.conn) return;
    const key = `${edge.source_entity}.${edge.source_col}->${edge.target_entity}.${edge.target_col}`;
    setPromotingLinkKey(key);
    try {
      await transport.promoteForeignKey(source.conn.conn_id, {
        source_entity: edge.source_entity,
        source_col: edge.source_col,
        target_entity: edge.target_entity,
        target_col: edge.target_col,
        nullable: true,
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
      setLinkedParents((prev) => ({
        ...prev,
        [edge.source_entity]: { parentEntity: edge.target_entity, column: edge.target_col },
      }));
      setLinksMessage(
        `${edge.source_entity} records will wait for matching ${edge.target_entity} records (linked by ${edge.target_col}).`
      );
    } catch (err) {
      setLinksMessage(err instanceof Error ? err.message : "Could not confirm link.");
    } finally {
      setPromotingLinkKey(null);
    }
  };

  const handleEntitySearchChange = (value: string) => {
    setEntitySearch(value);
    const connId = source.conn?.conn_id;
    if (!connId) return;
    const totalCount = Math.max(source.entitiesTotal, source.entities.length);
    if (totalCount <= source.entities.length && totalCount <= 10) return;
    const gen = ++entitySearchGenRef.current;
    if (entitySearchDebounceRef.current !== null) {
      window.clearTimeout(entitySearchDebounceRef.current);
    }
    entitySearchDebounceRef.current = window.setTimeout(() => {
      entitySearchDebounceRef.current = null;
      void transport
        .listEntities(connId, { search: value.trim(), limit: 100, offset: 0 })
        .then((res) => {
          if (entitySearchGenRef.current !== gen) return;
          if (!res.entities.length) return;
          setSource((prev) => {
            if (prev.conn?.conn_id !== connId) return prev;
            const seen = new Set(prev.entities.map((e) => e.name));
            const extras = res.entities.filter((e) => !seen.has(e.name));
            if (extras.length === 0) return prev;
            return {
              ...prev,
              entities: [...prev.entities, ...extras],
            };
          });
        })
        .catch(() => {
          // Keep client-side filtering responsive even if search fetch fails transiently
        });
    }, 250);
  };

  const selectedPairs: SelectedEntityPair[] = source.entities
    .filter((ent) => checkedSources[ent.name])
    .map((ent) => ({
      sourceEntity: ent.name,
      targetEntity:
        pairMap[ent.name] ||
        defaultTargetMatch(ent.name, target.entities, target.tile === "file"),
    }));

  const totalCatalogCount = Math.max(source.entitiesTotal, source.entities.length);
  const isLargeCatalog = totalCatalogCount > 10;
  const searchNeedle = entitySearch.trim().toLowerCase();
  const searchedEntities = searchNeedle
    ? source.entities.filter((ent) => ent.name.toLowerCase().includes(searchNeedle))
    : source.entities;
  const displayedEntities =
    entityFilterMode === "selected"
      ? searchedEntities.filter((ent) => Boolean(checkedSources[ent.name]))
      : searchedEntities;

  const bothConnected = Boolean(source.conn && target.conn);
  const allSelectedHaveTarget =
    selectedPairs.length > 0 && selectedPairs.every((p) => Boolean(p.targetEntity.trim()));
  const canContinue = bothConnected && allSelectedHaveTarget && !continuing;

  const handleContinue = async () => {
    if (continuingRef.current) return;
    if (!source.conn || !target.conn || selectedPairs.length === 0) return;
    continuingRef.current = true;
    const runReqToken = ++activeRunTokenRef.current;
    setContinuing(true);
    setContinueError(null);
    try {
      let entitiesSpec: CompiledMappingProposal["mapping_spec"]["entities"] = [];
      const proposalsByEntity: Record<string, CompiledMappingProposal["field_proposals"]> = {};
      let skippedEntities: Array<{
        entity: string;
        reason: string;
        technical_detail?: string | null;
      }> = [];

      if (typeof transport.compileBatch === "function") {
        const batchRes = await transport.compileBatch({
          source_conn_id: source.conn.conn_id,
          target_conn_id: target.conn.conn_id,
          pairs: selectedPairs.map((pair) => ({
            source_entity: pair.sourceEntity,
            target_entity: pair.targetEntity,
          })),
        });
        if (activeRunTokenRef.current !== runReqToken) return;
        entitiesSpec = batchRes.mapping_spec.entities;
        for (const em of entitiesSpec) {
          const perEntity = batchRes.field_proposals[em.source_entity];
          proposalsByEntity[em.source_entity] = perEntity
            ? { [em.source_entity]: perEntity }
            : batchRes.field_proposals;
        }
        skippedEntities = batchRes.skipped_entities ?? [];
      } else {
        const compiledList = await Promise.all(
          selectedPairs.map((pair) =>
            transport.compileMapping({
              source_conn_id: source.conn!.conn_id,
              source_entity: pair.sourceEntity,
              target_conn_id: target.conn!.conn_id,
              target_entity: pair.targetEntity,
            })
          )
        );
        if (activeRunTokenRef.current !== runReqToken) return;
        entitiesSpec = compiledList.flatMap((c) => c.mapping_spec.entities);
        selectedPairs.forEach((pair, idx) => {
          proposalsByEntity[pair.sourceEntity] = compiledList[idx].field_proposals;
        });
      }

      if (skippedEntities.length > 0) {
        const formatPlainReason = (s: {
          entity: string;
          reason: string;
          technical_detail?: string | null;
        }): string => {
          const raw = (s.reason || "").trim();
          const looksRawTechnical =
            !raw ||
            /validationerror|pydantic\.dev|traceback|\{'|\{"/i.test(raw);
          return looksRawTechnical
            ? `Could not prepare column matches for '${s.entity}'`
            : raw;
        };
        const detailLine = skippedEntities
          .map((s) => `${s.entity} (${formatPlainReason(s)})`)
          .join("; ");
        const summaryMsg = `Could not prepare ${skippedEntities.length} selected table${
          skippedEntities.length === 1 ? "" : "s"
        }: ${detailLine}. Uncheck the affected table or retry before continuing.`;
        const technical = skippedEntities
          .map((s) => `${s.entity}: ${s.technical_detail || s.reason || "Compilation failed"}`)
          .join("\n");
        setContinueError({ summary: summaryMsg, technical });
        onToast?.(summaryMsg, "error");
        return;
      }

      if (entitiesSpec.length === 0) {
        throw new Error(
          "None of the selected tables could be prepared for transfer. Try selecting different tables."
        );
      }

      const mappingSpec: CompiledMappingProposal["mapping_spec"] = {
        entities: entitiesSpec,
      };

      const runResult = await transport.createRun({
        source_conn_id: source.conn.conn_id,
        target_conn_id: target.conn.conn_id,
        mapping: mappingSpec,
        auto_approve: false,
      });
      if (activeRunTokenRef.current !== runReqToken) return;

      onCompleteStep1({
        state: {
          sourceConn: source.conn,
          targetConn: target.conn,
          sourceEntities: source.entities,
          targetEntities: target.entities,
          targetExportFormat: target.exportFormat,
          selectedPairs,
        },
        runResult,
        mappingSpec,
        proposalsByEntity,
      });
    } catch (err) {
      const split = splitErrorMessage(
        err,
        "Could not prepare field matches for the selected tables."
      );
      setContinueError(split);
      onToast?.(split.summary, "error");
    } finally {
      continuingRef.current = false;
      setContinuing(false);
    }
  };

  const renderSideCard = (role: "source" | "target") => {
    const isSource = role === "source";
    const side = isSource ? source : target;
    const setSide = isSource ? setSource : setTarget;
    const isCollapsed = Boolean(
      bothConnected && side.conn && !side.errorDetail && !side.probing && !side.expanded
    );

    if (isCollapsed) {
      return (
        <section
          data-testid={`${role}-connect-card`}
          className="bg-white border border-gt-border rounded-lg p-5 space-y-3"
        >
          <div className="flex items-start justify-between gap-3">
            <div className="min-w-0">
              <div className="text-[11px] font-semibold uppercase tracking-wide text-gt-slate">
                {isSource ? "Source" : "Destination"}
              </div>
              <h2 className="text-sm font-semibold text-gt-ink truncate mt-0.5">
                {summarizeSideLabel(side, isSource)}
              </h2>
            </div>
            <button
              type="button"
              onClick={() =>
                setSide((prev) => ({
                  ...prev,
                  expanded: true,
                  manualConnectOpen:
                    !prev.oauthAuthProfile || prev.needsAuthRetry || Boolean(prev.errorDetail),
                }))
              }
              data-testid={`${role}-change-btn`}
              className="px-2.5 py-1 rounded border border-gt-border text-xs font-medium text-gt-ink hover:border-gt-purple shrink-0"
            >
              Change
            </button>
          </div>

          <div
            data-testid={`${role}-connected-banner`}
            className="border border-gt-teal/50 bg-teal-50/50 rounded-md px-3 py-2 space-y-1 text-xs"
          >
            <div className="flex items-center gap-2 text-gt-ink font-medium min-w-0">
              <CheckCircle2 className="w-4 h-4 text-gt-teal shrink-0" strokeWidth={1.75} />
              <span className="truncate">{formatConnectedSummary(side, isSource)}</span>
            </div>
            {side.uploadNote && (
              <div
                data-testid={`${role}-upload-autodetect-note`}
                className="pl-6 text-[11px] text-gt-teal font-medium"
              >
                {side.uploadNote}
              </div>
            )}
            {isSource && side.tile === "file" && side.conn && !side.adjustingHeaderRow && (
              <div
                data-testid="source-header-row-summary"
                className="pl-6 text-[11px] text-gt-slate flex items-center gap-1.5"
              >
                <span>
                  {side.uploadNote?.includes("Detected headers")
                    ? "Wrong header row?"
                    : `Headers detected on row ${side.headerRow}`}
                </span>
                <span aria-hidden="true">·</span>
                <button
                  type="button"
                  onClick={() =>
                    setSource((prev) => ({
                      ...prev,
                      adjustingHeaderRow: true,
                    }))
                  }
                  data-testid="adjust-header-row-banner-btn"
                  className="text-gt-purple font-medium hover:underline"
                >
                  Adjust
                </button>
              </div>
            )}
            {isSource && side.tile === "file" && side.conn && side.adjustingHeaderRow && (
              <div
                data-testid="collapsed-header-row-editor"
                className="pl-6 pt-1 flex flex-wrap items-center gap-3 text-xs"
              >
                <label className="flex items-center gap-2 text-gt-slate">
                  <span>Header row:</span>
                  <input
                    type="number"
                    min={1}
                    value={side.headerRow}
                    data-testid="header-row-input"
                    onChange={(e) => {
                      const val = Math.max(1, Number(e.target.value) || 1);
                      setSource((prev) => ({
                        ...prev,
                        headerRow: val,
                        manualHeaderOverride: true,
                      }));
                    }}
                    className="w-16 border border-gt-border rounded px-2 py-1 text-gt-ink bg-white"
                  />
                </label>
                <button
                  type="button"
                  disabled={side.probing}
                  data-testid="reread-file-btn"
                  onClick={() => {
                    if (side.selectedFile) {
                      void handleSourceFileUpload(side.selectedFile, side.headerRow, false);
                    }
                  }}
                  className="font-medium text-gt-purple hover:underline disabled:opacity-50"
                >
                  {side.probing ? "Reading..." : "Re-read file"}
                </button>
                <button
                  type="button"
                  onClick={() =>
                    setSource((prev) => ({ ...prev, adjustingHeaderRow: false }))
                  }
                  className="text-gt-slate hover:text-gt-ink"
                >
                  Cancel
                </button>
              </div>
            )}
          </div>
        </section>
      );
    }

    return (
      <section
        data-testid={`${role}-connect-card`}
        className="bg-white border border-gt-border rounded-lg p-6 space-y-5"
      >
        <div className="flex items-start justify-between gap-2">
          <div className="space-y-1">
            <h2 className="text-base font-semibold text-gt-ink">
              {isSource ? "Where is your data coming from?" : "Where should it go?"}
            </h2>
            <p className="text-sm text-gt-slate">
              {isSource
                ? "Upload a spreadsheet or connect to the system holding your source records."
                : "Export a cleaned file or send records directly to a destination system."}
            </p>
          </div>
          {bothConnected && side.conn && side.expanded && (
            <button
              type="button"
              onClick={() => setSide((prev) => ({ ...prev, expanded: false }))}
              className="text-xs text-gt-purple font-medium hover:underline shrink-0"
            >
              Done
            </button>
          )}
        </div>

        {/* Tile Picker */}
        <div className="grid grid-cols-2 sm:grid-cols-3 gap-2">
          {TILES.map((tile) => {
            const Icon = tile.icon;
            const active = side.tile === tile.id;
            return (
              <button
                key={tile.id}
                type="button"
                data-testid={`${role}-tile-${tile.id}`}
                onClick={() => {
                  if (!isSource) {
                    targetTileRef.current = tile.id;
                    targetOpGenRef.current += 1;
                    targetConnectedRef.current = false;
                    lastExportSyncKeyRef.current = null;
                    targetConnIdRef.current = undefined;
                  }
                  setSide((prev) => ({
                    ...prev,
                    tile: tile.id,
                    credentialType: tile.id === "database" ? "db_uri" : "bearer",
                    errorDetail: null,
                    needsAuthRetry: false,
                    probing: false,
                    expanded: true,
                    manualConnectOpen: false,
                    steps: [],
                    conn: null,
                    entities: [],
                    oauthAuthProfile: null,
                    oauthPending: null,
                  }));
                  if (!isSource && tile.id === "file") {
                    void syncFileExportTarget(
                      source.conn?.conn_id ?? null,
                      side.exportFormat
                    );
                  }
                }}
                className={`p-3 rounded-md border text-left transition-colors flex items-center gap-2 text-xs font-medium ${
                  active
                    ? "border-gt-purple bg-purple-50/70 text-gt-purpleDark"
                    : "border-gt-border bg-gt-canvas/40 text-gt-ink hover:border-gt-purple/60"
                }`}
              >
                <Icon
                  className={`w-4 h-4 shrink-0 ${active ? "text-gt-purple" : "text-gt-slate"}`}
                  strokeWidth={1.5}
                />
                <span className="leading-snug">{tile.label}</span>
              </button>
            );
          })}
        </div>

        {/* Excel / CSV File Mode */}
        {side.tile === "file" ? (
          isSource ? (
            <div className="space-y-3">
              <div
                data-testid="source-file-dropzone"
                onDragOver={(e) => {
                  e.preventDefault();
                  setDragOverSource(true);
                }}
                onDragLeave={() => setDragOverSource(false)}
                onDrop={(e) => {
                  e.preventDefault();
                  setDragOverSource(false);
                  const f = e.dataTransfer.files?.[0];
                  if (f) {
                    setSource((prev) => ({ ...prev, manualHeaderOverride: false }));
                    void handleSourceFileUpload(f, 1, true);
                  }
                }}
                className={`border-2 border-dashed rounded-lg p-6 text-center transition-colors ${
                  dragOverSource
                    ? "border-gt-teal bg-teal-50/40"
                    : "border-gt-border bg-gt-canvas/50 hover:border-gt-purple/60"
                }`}
              >
                <UploadCloud className="w-7 h-7 text-gt-purple mx-auto mb-2" strokeWidth={1.5} />
                <div className="text-sm font-medium text-gt-ink">
                  {side.selectedFile
                    ? side.selectedFile.name
                    : "Drop an Excel (.xlsx) or CSV file here"}
                </div>
                <p className="text-xs text-gt-slate mt-1">
                  Supports .xlsx, .xlsm, .xls, .csv, .tsv, and .parquet
                </p>
                <label className="mt-3 inline-flex items-center gap-1.5 px-3.5 py-1.5 rounded-md border border-gt-purple text-gt-purple bg-white hover:bg-purple-50 text-xs font-medium cursor-pointer">
                  <span>Choose file</span>
                  <input
                    type="file"
                    accept=".xlsx,.xlsm,.xls,.csv,.tsv,.parquet"
                    data-testid="source-file-input"
                    className="sr-only"
                    onChange={(e) => {
                      const f = e.target.files?.[0];
                      if (f) {
                        setSource((prev) => ({ ...prev, manualHeaderOverride: false }));
                        void handleSourceFileUpload(f, 1, true);
                      }
                    }}
                  />
                </label>
              </div>

              {side.selectedFile && !side.adjustingHeaderRow && (
                <div
                  data-testid="header-row-status"
                  className="flex flex-wrap items-center justify-between gap-2 text-xs text-gt-slate"
                >
                  <span>
                    Headers detected on row {side.headerRow}
                    {side.uploadNote && side.uploadNote.includes("separated")
                      ? ` · ${side.uploadNote.split(" • ").find((p) => p.includes("separated")) ?? ""}`
                      : ""}
                    {" · "}
                    <button
                      type="button"
                      onClick={() =>
                        setSource((prev) => ({ ...prev, adjustingHeaderRow: true }))
                      }
                      data-testid="adjust-header-row-btn"
                      className="text-gt-purple font-medium hover:underline"
                    >
                      Adjust
                    </button>
                  </span>
                </div>
              )}
              {side.selectedFile && side.adjustingHeaderRow && (
                <div className="flex items-center justify-between gap-3 text-xs">
                  <label className="flex items-center gap-2 text-gt-slate">
                    <span>Header row</span>
                    <input
                      type="number"
                      min={1}
                      value={side.headerRow}
                      data-testid="header-row-input"
                      onChange={(e) => {
                        const val = Math.max(1, Number(e.target.value) || 1);
                        setSource((prev) => ({
                          ...prev,
                          headerRow: val,
                          manualHeaderOverride: true,
                        }));
                      }}
                      className="w-16 border border-gt-border rounded px-2 py-1 text-gt-ink bg-white"
                    />
                  </label>
                  <div className="flex items-center gap-3">
                    <button
                      type="button"
                      disabled={side.probing}
                      data-testid="reread-file-btn"
                      onClick={() =>
                        side.selectedFile &&
                        void handleSourceFileUpload(side.selectedFile, side.headerRow, false)
                      }
                      className="text-xs font-medium text-gt-purple hover:underline"
                    >
                      Re-read file
                    </button>
                    <button
                      type="button"
                      onClick={() =>
                        setSource((prev) => ({ ...prev, adjustingHeaderRow: false }))
                      }
                      className="text-xs text-gt-slate hover:text-gt-ink"
                    >
                      Cancel
                    </button>
                  </div>
                </div>
              )}
              {side.uploadNote && (
                <div
                  data-testid="source-upload-autodetect-note-inline"
                  className="text-[11px] text-gt-teal font-medium"
                >
                  {side.uploadNote}
                </div>
              )}
            </div>
          ) : (
            <div className="space-y-3">
              <div className="text-xs font-medium text-gt-slate">Export file format</div>
              <div className="grid grid-cols-2 gap-3">
                {(["xlsx", "csv"] as const).map((fmt) => (
                  <button
                    key={fmt}
                    type="button"
                    data-testid={`target-export-format-${fmt}`}
                    onClick={() => {
                      setTarget((prev) => ({ ...prev, exportFormat: fmt }));
                      void syncFileExportTarget(source.conn?.conn_id ?? null, fmt);
                    }}
                    className={`p-3 rounded-md border text-left transition-colors ${
                      side.exportFormat === fmt
                        ? "border-gt-purple bg-purple-50/70 text-gt-purpleDark"
                        : "border-gt-border bg-white text-gt-ink hover:border-gt-purple/50"
                    }`}
                  >
                    <div className="text-sm font-semibold">
                      {fmt === "xlsx" ? "Excel (.xlsx)" : "CSV (.csv)"}
                    </div>
                    <div className="text-xs text-gt-slate mt-0.5">
                      {fmt === "xlsx"
                        ? "Multi-sheet workbook"
                        : "Comma-separated values"}
                    </div>
                  </button>
                ))}
              </div>
              {!side.conn && (
                <button
                  type="button"
                  data-testid="target-file-ready-btn"
                  onClick={() =>
                    void syncFileExportTarget(source.conn?.conn_id ?? null, side.exportFormat, true)
                  }
                  className="px-4 py-2 rounded-md bg-gt-purple text-white text-xs font-medium hover:bg-gt-purpleDark"
                >
                  Use {side.exportFormat.toUpperCase()} Export
                </button>
              )}
            </div>
          )
        ) : (
          /* Live URL / Database / Cloud */
          <div className="space-y-3">
            {side.tile === "database" && (
              <div
                className="inline-flex rounded-md border border-gt-border bg-gt-canvas/60 p-0.5 text-xs"
                role="tablist"
                aria-label={`${role} database setup mode`}
              >
                <button
                  type="button"
                  onClick={() => setSide((prev) => ({ ...prev, dbMode: "sqlite_upload" }))}
                  data-testid={`${role}-db-tab-upload`}
                  className={`px-3 py-1.5 rounded font-medium transition-colors ${
                    side.dbMode === "sqlite_upload"
                      ? "bg-white text-gt-purpleDark shadow-sm"
                      : "text-gt-slate hover:text-gt-ink"
                  }`}
                >
                  Upload SQLite File
                </button>
                <button
                  type="button"
                  onClick={() => setSide((prev) => ({ ...prev, dbMode: "server_form" }))}
                  data-testid={`${role}-db-tab-server`}
                  className={`px-3 py-1.5 rounded font-medium transition-colors ${
                    side.dbMode === "server_form"
                      ? "bg-white text-gt-purpleDark shadow-sm"
                      : "text-gt-slate hover:text-gt-ink"
                  }`}
                >
                  Server Details
                </button>
                <button
                  type="button"
                  onClick={() => setSide((prev) => ({ ...prev, dbMode: "connection_string" }))}
                  data-testid={`${role}-db-tab-uri`}
                  className={`px-3 py-1.5 rounded font-medium transition-colors ${
                    side.dbMode === "connection_string"
                      ? "bg-white text-gt-purpleDark shadow-sm"
                      : "text-gt-slate hover:text-gt-ink"
                  }`}
                >
                  Connection String
                </button>
              </div>
            )}

            {side.tile === "database" && side.dbMode === "sqlite_upload" ? (
              <div
                data-testid={`${role}-sqlite-dropzone`}
                onDragOver={(e) => e.preventDefault()}
                onDrop={(e) => {
                  e.preventDefault();
                  const f = e.dataTransfer.files?.[0];
                  if (f) void handleSqliteFileUpload(role, f);
                }}
                className="border-2 border-dashed border-gt-border rounded-lg p-5 text-center bg-gt-canvas/50 hover:border-gt-purple/60 transition-colors"
              >
                <Database className="w-6 h-6 text-gt-purple mx-auto mb-2" strokeWidth={1.5} />
                <div className="text-sm font-medium text-gt-ink">
                  {side.selectedFile ? side.selectedFile.name : "Drop a SQLite database file here"}
                </div>
                <p className="text-xs text-gt-slate mt-1">
                  Supports .sqlite, .sqlite3, and .db files directly — no file paths needed
                </p>
                <label className="mt-3 inline-flex items-center gap-1.5 px-3.5 py-1.5 rounded-md border border-gt-purple text-gt-purple bg-white hover:bg-purple-50 text-xs font-medium cursor-pointer">
                  <span>{side.probing ? "Opening..." : "Choose SQLite file"}</span>
                  <input
                    type="file"
                    accept=".sqlite,.sqlite3,.db"
                    data-testid={`${role}-sqlite-input`}
                    className="sr-only"
                    onChange={(e) => {
                      const f = e.target.files?.[0];
                      if (f) void handleSqliteFileUpload(role, f);
                    }}
                  />
                </label>
              </div>
            ) : side.tile === "database" && side.dbMode === "server_form" ? (
              <div className="space-y-3">
                <div className="grid grid-cols-1 sm:grid-cols-3 gap-2">
                  <div>
                    <label className="block text-xs font-medium text-gt-slate mb-1">
                      Database Type
                    </label>
                    <select
                      value={side.dbDialect}
                      aria-label={`${role} database engine`}
                      data-testid={`${role}-db-dialect`}
                      onChange={(e) => {
                        const dialect = e.target.value as "postgresql" | "mysql+pymysql" | "mssql+pyodbc";
                        const defPort = dialect === "postgresql" ? "5432" : dialect.startsWith("mysql") ? "3306" : "1433";
                        setSide((prev) => ({ ...prev, dbDialect: dialect, dbPort: defPort }));
                      }}
                      className="w-full border border-gt-border rounded-md px-2.5 py-2 text-xs bg-white text-gt-ink"
                    >
                      <option value="postgresql">PostgreSQL</option>
                      <option value="mysql+pymysql">MySQL</option>
                      <option value="mssql+pyodbc">SQL Server</option>
                    </select>
                  </div>
                  <div className="sm:col-span-2">
                    <label className="block text-xs font-medium text-gt-slate mb-1">Host</label>
                    <input
                      type="text"
                      autoComplete="off"
                      value={side.dbHost}
                      onChange={(e) => setSide((prev) => ({ ...prev, dbHost: e.target.value }))}
                      data-testid={`${role}-db-host`}
                      placeholder="db.company.com"
                      className="w-full border border-gt-border rounded-md px-3 py-2 text-xs bg-white text-gt-ink"
                    />
                  </div>
                </div>

                <div className="grid grid-cols-1 sm:grid-cols-3 gap-2">
                  <div>
                    <label className="block text-xs font-medium text-gt-slate mb-1">Port</label>
                    <input
                      type="text"
                      value={side.dbPort}
                      onChange={(e) => setSide((prev) => ({ ...prev, dbPort: e.target.value }))}
                      data-testid={`${role}-db-port`}
                      className="w-full border border-gt-border rounded-md px-3 py-2 text-xs bg-white text-gt-ink"
                    />
                  </div>
                  <div className="sm:col-span-2">
                    <label className="block text-xs font-medium text-gt-slate mb-1">
                      Database Name
                    </label>
                    <input
                      type="text"
                      autoComplete="off"
                      value={side.dbName}
                      onChange={(e) => setSide((prev) => ({ ...prev, dbName: e.target.value }))}
                      data-testid={`${role}-db-name`}
                      placeholder="finance_prod"
                      className="w-full border border-gt-border rounded-md px-3 py-2 text-xs bg-white text-gt-ink"
                    />
                  </div>
                </div>

                <div className="grid grid-cols-1 sm:grid-cols-2 gap-2">
                  <div>
                    <label className="block text-xs font-medium text-gt-slate mb-1">
                      Username (optional)
                    </label>
                    <input
                      type="text"
                      name={`gtadx-${role}-db-user`}
                      autoComplete="off"
                      value={side.dbUser}
                      onChange={(e) => setSide((prev) => ({ ...prev, dbUser: e.target.value }))}
                      data-testid={`${role}-db-user`}
                      placeholder="readonly_user"
                      className="w-full border border-gt-border rounded-md px-3 py-2 text-xs bg-white text-gt-ink"
                    />
                  </div>
                  <div>
                    <label className="block text-xs font-medium text-gt-slate mb-1">
                      Password (optional)
                    </label>
                    <input
                      type="password"
                      name={`gtadx-${role}-db-pass`}
                      autoComplete="new-password"
                      value={side.dbPass}
                      onChange={(e) => setSide((prev) => ({ ...prev, dbPass: e.target.value }))}
                      data-testid={`${role}-db-pass`}
                      placeholder="Stored securely; never shown"
                      className="w-full border border-gt-border rounded-md px-3 py-2 text-xs bg-white text-gt-ink"
                    />
                  </div>
                </div>

                <div className="flex flex-wrap items-center justify-between gap-2 pt-1">
                  {privateNetworkAllowed ? (
                    <label className="inline-flex items-center gap-2 text-xs text-gt-slate cursor-pointer">
                      <input
                        type="checkbox"
                        checked={side.allowPrivate}
                        onChange={(e) =>
                          setSide((prev) => ({ ...prev, allowPrivate: e.target.checked }))
                        }
                        data-testid={`${role}-private-net-checkbox`}
                      />
                      <span>Allow local or private network address</span>
                    </label>
                  ) : (
                    <span className="text-[11px] text-gt-slate">
                      Hosted mode supports public servers and uploaded database files
                    </span>
                  )}

                  <button
                    type="button"
                    disabled={side.probing}
                    onClick={() => void handleConnect(role)}
                    data-testid={`${role}-connect-btn`}
                    className="px-4 py-2 rounded-md bg-gt-purple hover:bg-gt-purpleDark text-white text-xs font-semibold inline-flex items-center gap-2 disabled:opacity-50"
                  >
                    {side.probing && (
                      <span className="relative flex h-2.5 w-2.5">
                        <span className="animate-ping absolute inline-flex h-full w-full rounded-full bg-gt-teal opacity-75" />
                        <span className="relative inline-flex rounded-full h-2.5 w-2.5 bg-gt-teal" />
                      </span>
                    )}
                    <span>{side.probing ? "Checking..." : "Connect"}</span>
                  </button>
                </div>
              </div>
            ) : (() => {
              const tileProviders = oauthProviders.filter(
                (p) => p.tile_hints.includes(side.tile) || p.tile_hints.length === 0
              );
              const isCloudOrApiTile =
                side.tile === "salesforce" || side.tile === "sap" || side.tile === "api";
              const hasOneClickOAuth = isCloudOrApiTile && tileProviders.length > 0;
              const showManualForm =
                !hasOneClickOAuth ||
                side.manualConnectOpen ||
                side.oauthCustomOpen ||
                side.needsAuthRetry;
              return (
              <>
                {isCloudOrApiTile && (
                  <div className="space-y-2 pb-2 border-b border-gt-border/70">
                    <div className="flex flex-wrap items-center gap-2">
                      {tileProviders.map((prov) => (
                        <button
                          key={prov.id}
                          type="button"
                          onClick={() => void handleStartOAuth(role, prov)}
                          data-testid={`${role}-oauth-btn-${prov.id}`}
                          className="inline-flex items-center gap-1.5 px-3 py-1.5 rounded-md bg-gt-purple hover:bg-gt-purpleDark text-white text-xs font-semibold transition-colors"
                        >
                          <LogIn className="w-3.5 h-3.5" strokeWidth={1.75} />
                          <span>Sign in with {prov.label}</span>
                        </button>
                      ))}
                      {oauthByoaEnabled && showManualForm && (
                        <button
                          type="button"
                          onClick={() =>
                            setSide((prev) => ({
                              ...prev,
                              oauthCustomOpen: !prev.oauthCustomOpen,
                            }))
                          }
                          data-testid={`${role}-custom-oauth-toggle`}
                          className="inline-flex items-center gap-1.5 px-2.5 py-1.5 rounded-md border border-gt-border bg-white hover:bg-gt-canvas text-gt-ink text-xs font-medium"
                        >
                          <ShieldCheck className="w-3.5 h-3.5 text-gt-purple" strokeWidth={1.5} />
                          <span>Custom OAuth App</span>
                        </button>
                      )}
                      {side.oauthAuthProfile && (
                        <span
                          data-testid={`${role}-oauth-ready-badge`}
                          className="inline-flex items-center gap-1 text-[11px] font-medium text-emerald-700 bg-emerald-50 border border-emerald-200 px-2 py-0.5 rounded"
                        >
                          <CheckCircle2 className="w-3 h-3" strokeWidth={1.75} />
                          <span>Signed in with OAuth</span>
                        </span>
                      )}
                    </div>

                    {tileProviders.map((prov) =>
                      prov.install_url ? (
                        <p key={`${prov.id}-install`} className="text-[11px] text-gt-slate">
                          First time connecting this org?{" "}
                          <a
                            href={prov.install_url}
                            target="_blank"
                            rel="noopener noreferrer"
                            data-testid={`${role}-oauth-install-link`}
                            className="text-gt-purple font-medium hover:underline inline-flex items-center gap-1"
                          >
                            <span>Install the connector app once</span>
                            <ExternalLink className="w-3 h-3" strokeWidth={1.75} />
                          </a>
                        </p>
                      ) : null
                    )}

                    {hasOneClickOAuth && (
                      <button
                        type="button"
                        onClick={() =>
                          setSide((prev) => ({
                            ...prev,
                            manualConnectOpen: !prev.manualConnectOpen,
                          }))
                        }
                        data-testid={`${role}-manual-connect-toggle`}
                        className="text-[11px] font-medium text-gt-purple hover:underline inline-flex items-center gap-1"
                      >
                        {side.manualConnectOpen ? (
                          <ChevronDown className="w-3 h-3" strokeWidth={1.75} />
                        ) : (
                          <ChevronRight className="w-3 h-3" strokeWidth={1.75} />
                        )}
                        <span>
                          {side.manualConnectOpen
                            ? "Hide manual token / custom app options"
                            : "Or connect manually with a token / custom app"}
                        </span>
                      </button>
                    )}

                    {side.oauthPending && (
                      <div
                        data-testid={`${role}-oauth-pending-box`}
                        className="p-2.5 rounded-md border border-gt-purple/30 bg-purple-50/60 flex flex-wrap items-center justify-between gap-2 text-xs"
                      >
                        <div className="flex items-center gap-2 text-gt-ink">
                          <Loader2 className="w-3.5 h-3.5 animate-spin text-gt-purple" strokeWidth={1.75} />
                          <span>
                            {side.oauthPending.popupBlocked
                              ? `Pop-up blocked for ${side.oauthPending.providerLabel}.`
                              : `Waiting for ${side.oauthPending.providerLabel} sign-in confirmation...`}
                          </span>
                          <a
                            href={side.oauthPending.authorizeUrl}
                            target="_blank"
                            rel="noopener noreferrer"
                            data-testid={`${role}-oauth-fallback-link`}
                            className="inline-flex items-center gap-1 text-gt-purple font-semibold underline"
                          >
                            <span>Open sign-in window</span>
                            <ExternalLink className="w-3 h-3" strokeWidth={1.75} />
                          </a>
                        </div>
                        <button
                          type="button"
                          onClick={() => {
                            oauthCleanupsRef.current[role]?.();
                            oauthCleanupsRef.current[role] = null;
                            setSide((prev) => ({ ...prev, oauthPending: null }));
                          }}
                          className="text-[11px] text-gt-slate hover:text-gt-ink font-medium"
                        >
                          Cancel
                        </button>
                      </div>
                    )}

                    {side.oauthCustomOpen && (
                      <div
                        data-testid={`${role}-custom-oauth-panel`}
                        className="p-3 rounded-md border border-gt-border bg-gt-canvas/60 space-y-2.5 text-xs"
                      >
                        <div className="flex flex-wrap items-end gap-2">
                          <div className="flex-1 min-w-[200px]">
                            <label className="block text-[11px] font-medium text-gt-slate mb-1">
                              Identity server / Discovery URL (optional)
                            </label>
                            <input
                              type="text"
                              value={side.oauthCustomIssuerUrl}
                              onChange={(e) =>
                                setSide((prev) => ({
                                  ...prev,
                                  oauthCustomIssuerUrl: e.target.value,
                                }))
                              }
                              data-testid={`${role}-custom-oauth-issuer`}
                              placeholder="https://login.example.com"
                              className="w-full border border-gt-border rounded-md px-2.5 py-1.5 text-xs bg-white text-gt-ink"
                            />
                          </div>
                          <button
                            type="button"
                            disabled={side.oauthDiscovering}
                            onClick={() => void handleDiscoverOAuth(role)}
                            data-testid={`${role}-custom-oauth-discover-btn`}
                            className="px-2.5 py-1.5 rounded-md border border-gt-border bg-white hover:bg-gray-50 text-gt-ink text-xs font-medium disabled:opacity-50"
                          >
                            {side.oauthDiscovering ? "Detecting..." : "Auto-detect endpoints"}
                          </button>
                        </div>

                        <div className="grid grid-cols-1 sm:grid-cols-2 gap-2">
                          <div>
                            <label className="block text-[11px] font-medium text-gt-slate mb-1">
                              Authorize URL
                            </label>
                            <input
                              type="text"
                              value={side.oauthCustomAuthorizeUrl}
                              onChange={(e) =>
                                setSide((prev) => ({
                                  ...prev,
                                  oauthCustomAuthorizeUrl: e.target.value,
                                }))
                              }
                              data-testid={`${role}-custom-oauth-auth-url`}
                              placeholder="https://login.example.com/oauth/authorize"
                              className="w-full border border-gt-border rounded-md px-2.5 py-1.5 text-xs bg-white text-gt-ink"
                            />
                          </div>
                          <div>
                            <label className="block text-[11px] font-medium text-gt-slate mb-1">
                              Token URL
                            </label>
                            <input
                              type="text"
                              value={side.oauthCustomTokenUrl}
                              onChange={(e) =>
                                setSide((prev) => ({
                                  ...prev,
                                  oauthCustomTokenUrl: e.target.value,
                                }))
                              }
                              data-testid={`${role}-custom-oauth-token-url`}
                              placeholder="https://login.example.com/oauth/token"
                              className="w-full border border-gt-border rounded-md px-2.5 py-1.5 text-xs bg-white text-gt-ink"
                            />
                          </div>
                          <div>
                            <label className="block text-[11px] font-medium text-gt-slate mb-1">
                              Client ID
                            </label>
                            <input
                              type="text"
                              value={side.oauthCustomClientId}
                              onChange={(e) =>
                                setSide((prev) => ({
                                  ...prev,
                                  oauthCustomClientId: e.target.value,
                                }))
                              }
                              data-testid={`${role}-custom-oauth-client-id`}
                              placeholder="Your OAuth Client ID"
                              className="w-full border border-gt-border rounded-md px-2.5 py-1.5 text-xs bg-white text-gt-ink"
                            />
                          </div>
                          <div>
                            <label className="block text-[11px] font-medium text-gt-slate mb-1">
                              Client secret (optional)
                            </label>
                            <input
                              type="password"
                              autoComplete="new-password"
                              value={side.oauthCustomClientSecret}
                              onChange={(e) =>
                                setSide((prev) => ({
                                  ...prev,
                                  oauthCustomClientSecret: e.target.value,
                                }))
                              }
                              data-testid={`${role}-custom-oauth-client-secret`}
                              placeholder="Optional for public browser apps"
                              className="w-full border border-gt-border rounded-md px-2.5 py-1.5 text-xs bg-white text-gt-ink"
                            />
                          </div>
                        </div>

                        <div className="flex flex-wrap items-end justify-between gap-2">
                          <div className="flex-1 min-w-[180px]">
                            <label className="block text-[11px] font-medium text-gt-slate mb-1">
                              Permissions / scopes (optional)
                            </label>
                            <input
                              type="text"
                              value={side.oauthCustomScopes}
                              onChange={(e) =>
                                setSide((prev) => ({
                                  ...prev,
                                  oauthCustomScopes: e.target.value,
                                }))
                              }
                              data-testid={`${role}-custom-oauth-scopes`}
                              placeholder="openid api offline_access"
                              className="w-full border border-gt-border rounded-md px-2.5 py-1.5 text-xs bg-white text-gt-ink"
                            />
                          </div>
                          <button
                            type="button"
                            onClick={() => void handleStartOAuth(role)}
                            data-testid={`${role}-custom-oauth-start-btn`}
                            className="inline-flex items-center gap-1.5 px-3 py-1.5 rounded-md bg-gt-purple hover:bg-gt-purpleDark text-white text-xs font-semibold"
                          >
                            <LogIn className="w-3.5 h-3.5" strokeWidth={1.75} />
                            <span>Sign in with Custom OAuth</span>
                          </button>
                        </div>
                      </div>
                    )}
                  </div>
                )}

                {showManualForm && (
                <>
                <div>
                  <label className="block text-xs font-medium text-gt-slate mb-1">
                    {side.tile === "database"
                      ? "Database address"
                      : "Server, web, or custom domain address"}
                  </label>
                  <input
                    type="text"
                    name={`gtadx-${role}-endpoint`}
                    autoComplete="off"
                    value={side.endpointUrl}
                    onChange={(e) =>
                      setSide((prev) => ({ ...prev, endpointUrl: e.target.value }))
                    }
                    data-testid={`${role}-endpoint-input`}
                    placeholder={
                      side.tile === "database"
                        ? "sqlite:///C:/path/app.db, /Users/alice/app.sqlite, or postgresql://..."
                        : "https://api.example.com"
                    }
                    className="w-full border border-gt-border rounded-md px-3 py-2 text-sm text-gt-ink bg-white focus:outline-none focus:border-gt-purple"
                  />
                </div>

                <div className="grid grid-cols-1 sm:grid-cols-3 gap-2">
                  <div>
                    <label className="block text-xs font-medium text-gt-slate mb-1">
                      Sign-in method
                    </label>
                    <select
                      value={side.credentialType}
                      onChange={(e) =>
                        setSide((prev) => ({
                          ...prev,
                          credentialType: e.target.value as
                            | "bearer"
                            | "api_key"
                            | "db_uri"
                            | "client_credentials",
                        }))
                      }
                      aria-label={`${role} sign-in method`}
                      className="w-full border border-gt-border rounded-md px-2.5 py-2 text-xs bg-white text-gt-ink"
                    >
                      <option value="bearer">Access token</option>
                      <option value="api_key">API key</option>
                      {side.tile !== "database" && (
                        <option value="client_credentials">OAuth Client Credentials</option>
                      )}
                      <option value="db_uri">Database login</option>
                    </select>
                  </div>
                  {side.credentialType !== "client_credentials" && (
                    <div className="sm:col-span-2">
                      <label className="block text-xs font-medium text-gt-slate mb-1">
                        Credentials (optional)
                      </label>
                      <input
                        type="password"
                        name={`gtadx-${role}-credential`}
                        autoComplete="new-password"
                        value={side.credentialValue}
                        onChange={(e) => {
                          const val = e.target.value;
                          setSide((prev) => ({
                            ...prev,
                            credentialValue: val,
                            ...(val.trim() ? { oauthAuthProfile: null } : {}),
                          }));
                        }}
                        data-testid={`${role}-credential-input`}
                        placeholder={
                          side.tile === "database"
                            ? "Leave blank for SQLite or local files"
                            : "Stored securely; never shown again"
                        }
                        className="w-full border border-gt-border rounded-md px-3 py-2 text-sm text-gt-ink bg-white focus:outline-none focus:border-gt-purple"
                      />
                    </div>
                  )}
                </div>

                {side.credentialType === "api_key" && (
                  <div>
                    <label className="block text-xs font-medium text-gt-slate mb-1">
                      Custom HTTP header name (optional)
                    </label>
                    <input
                      type="text"
                      name={`gtadx-${role}-header-name`}
                      autoComplete="off"
                      value={side.customHeaderName}
                      onChange={(e) =>
                        setSide((prev) => ({ ...prev, customHeaderName: e.target.value }))
                      }
                      data-testid={`${role}-header-name-input`}
                      placeholder="Authorization (or e.g. X-Auth-Token, Ocp-Apim-Subscription-Key)"
                      className="w-full border border-gt-border rounded-md px-3 py-1.5 text-xs text-gt-ink bg-white focus:outline-none focus:border-gt-purple"
                    />
                  </div>
                )}

                {side.credentialType === "client_credentials" && (
                  <div
                    data-testid={`${role}-client-credentials-fields`}
                    className="grid grid-cols-1 sm:grid-cols-2 gap-2 p-2.5 rounded-md border border-gt-border bg-gt-canvas/50"
                  >
                    <div className="sm:col-span-2">
                      <label className="block text-[11px] font-medium text-gt-slate mb-1">
                        Token URL
                      </label>
                      <input
                        type="text"
                        value={side.tokenUrl}
                        onChange={(e) =>
                          setSide((prev) => ({ ...prev, tokenUrl: e.target.value }))
                        }
                        data-testid={`${role}-token-url-input`}
                        placeholder="https://login.example.com/oauth/token"
                        className="w-full border border-gt-border rounded-md px-2.5 py-1.5 text-xs bg-white text-gt-ink"
                      />
                    </div>
                    <div>
                      <label className="block text-[11px] font-medium text-gt-slate mb-1">
                        Client ID
                      </label>
                      <input
                        type="text"
                        value={side.clientId}
                        onChange={(e) =>
                          setSide((prev) => ({ ...prev, clientId: e.target.value }))
                        }
                        data-testid={`${role}-m2m-client-id`}
                        placeholder="Application client ID"
                        className="w-full border border-gt-border rounded-md px-2.5 py-1.5 text-xs bg-white text-gt-ink"
                      />
                    </div>
                    <div>
                      <label className="block text-[11px] font-medium text-gt-slate mb-1">
                        Client secret
                      </label>
                      <input
                        type="password"
                        autoComplete="new-password"
                        value={side.clientSecret}
                        onChange={(e) =>
                          setSide((prev) => ({ ...prev, clientSecret: e.target.value }))
                        }
                        data-testid={`${role}-m2m-client-secret`}
                        placeholder="Stored securely; never shown again"
                        className="w-full border border-gt-border rounded-md px-2.5 py-1.5 text-xs bg-white text-gt-ink"
                      />
                    </div>
                    <div className="sm:col-span-2">
                      <label className="block text-[11px] font-medium text-gt-slate mb-1">
                        Scopes (optional)
                      </label>
                      <input
                        type="text"
                        value={side.oauthScopes}
                        onChange={(e) =>
                          setSide((prev) => ({ ...prev, oauthScopes: e.target.value }))
                        }
                        data-testid={`${role}-m2m-scopes`}
                        placeholder="api catalog.read"
                        className="w-full border border-gt-border rounded-md px-2.5 py-1.5 text-xs bg-white text-gt-ink"
                      />
                    </div>
                  </div>
                )}

                <div className="flex flex-wrap items-center justify-between gap-2 pt-1">
                  {privateNetworkAllowed ? (
                    <label className="inline-flex items-center gap-2 text-xs text-gt-slate cursor-pointer">
                      <input
                        type="checkbox"
                        checked={side.allowPrivate}
                        onChange={(e) =>
                          setSide((prev) => ({ ...prev, allowPrivate: e.target.checked }))
                        }
                        data-testid={`${role}-private-net-checkbox`}
                      />
                      <span>Allow local or private network address</span>
                    </label>
                  ) : (
                    <span className="text-[11px] text-gt-slate">
                      Hosted mode supports public servers and uploaded database files
                    </span>
                  )}

                  <button
                    type="button"
                    disabled={side.probing}
                    onClick={() => void handleConnect(role)}
                    data-testid={`${role}-connect-btn`}
                    className="px-4 py-2 rounded-md bg-gt-purple hover:bg-gt-purpleDark text-white text-xs font-semibold inline-flex items-center gap-2 disabled:opacity-50"
                  >
                    {side.probing && (
                      <span className="relative flex h-2.5 w-2.5">
                        <span className="animate-ping absolute inline-flex h-full w-full rounded-full bg-gt-teal opacity-75" />
                        <span className="relative inline-flex rounded-full h-2.5 w-2.5 bg-gt-teal" />
                      </span>
                    )}
                    <span>{side.probing ? "Checking..." : "Connect"}</span>
                  </button>
                </div>
                </>
                )}
              </>
              );
            })()}
          </div>
        )}

        {/* Inline Probing / Export Mirroring Loading Banner */}
        {side.probing && (
          <div
            data-testid={`${role}-loading-banner`}
            className="border border-gt-purple/30 bg-purple-50/60 rounded-md px-3 py-2.5 flex items-center gap-2 text-xs font-medium text-gt-purpleDark"
          >
            <Loader2 className="w-4 h-4 animate-spin text-gt-purple shrink-0" strokeWidth={1.75} />
            <span>
              {side.probingMessage ||
                (isSource
                  ? "Connecting and loading tables..."
                  : "Connecting to destination...")}
            </span>
          </div>
        )}

        {/* Inline 3-Step Handshake Checklist */}
        {side.steps.length > 0 && (
          <div
            data-testid={`${role}-probe-steps`}
            className="border border-gt-border rounded-md p-3 bg-gt-canvas/50 space-y-1.5"
          >
            {side.steps.map((st) => {
              const { label, pill } = formatStepDisplay(
                st,
                side.tile,
                isSource,
                side.exportFormat
              );
              const badgeColor =
                st.status === "passed"
                  ? "text-gt-teal bg-teal-50 border-gt-teal/30"
                  : st.status === "failed" || st.status === "action_required"
                    ? "text-gt-coral bg-red-50 border-gt-coral/30"
                    : "text-gt-slate bg-white border-gt-border";
              return (
                <div key={st.step} className="flex items-center justify-between gap-2 text-xs">
                  <div className="flex items-center gap-2 min-w-0">
                    {st.status === "passed" ? (
                      <CheckCircle2 className="w-3.5 h-3.5 text-gt-teal shrink-0" strokeWidth={1.75} />
                    ) : st.status === "failed" || st.status === "action_required" ? (
                      <AlertCircle className="w-3.5 h-3.5 text-gt-coral shrink-0" strokeWidth={1.75} />
                    ) : (
                      <span className="w-3.5 h-3.5 rounded-full border border-gt-border inline-block shrink-0" />
                    )}
                    <span className="font-medium text-gt-ink whitespace-nowrap">{label}</span>
                  </div>
                  <span
                    className={`text-[11px] font-medium px-2 py-0.5 rounded-full border whitespace-nowrap shrink-0 ${badgeColor}`}
                  >
                    {pill}
                  </span>
                </div>
              );
            })}
          </div>
        )}

        {/* Connected Summary */}
        {side.conn && !side.errorDetail && (
          <div
            data-testid={`${role}-connected-banner`}
            className="border border-gt-teal/50 bg-teal-50/50 rounded-md p-3 flex items-center justify-between gap-2 text-xs"
          >
            <div className="flex items-center gap-2 text-gt-ink font-medium">
              <CheckCircle2 className="w-4 h-4 text-gt-teal shrink-0" strokeWidth={1.75} />
              <span>{formatConnectedSummary(side, isSource)}</span>
            </div>
          </div>
        )}

        {/* Calm Coral Error Card + Optional 401 Sign-In Retry */}
        {side.errorDetail && (
          <div
            data-testid={`${role}-error-card`}
            className="border border-gt-coral/60 bg-red-50/60 rounded-md p-4 space-y-2.5 text-xs"
          >
            <div className="flex items-start gap-2">
              <AlertCircle className="w-4 h-4 text-gt-coral shrink-0 mt-0.5" strokeWidth={1.75} />
              <div className="space-y-1 min-w-0">
                <div className="font-semibold text-gt-ink">{side.errorDetail.errorTitle}</div>
                <p className="text-gt-ink">{side.errorDetail.reason}</p>
                <p className="text-gt-slate">{side.errorDetail.suggestedFix}</p>
              </div>
            </div>

            {side.oauthAuthProfile && !side.needsAuthRetry && (
              <div className="pt-1 flex items-center gap-2">
                <button
                  type="button"
                  disabled={side.probing}
                  onClick={() => void handleConnect(role)}
                  data-testid={`${role}-retry-connection-btn`}
                  className="px-3 py-1.5 rounded bg-gt-purple hover:bg-gt-purpleDark text-white font-medium disabled:opacity-50"
                >
                  {side.probing ? "Checking..." : "Retry Connection"}
                </button>
              </div>
            )}

            {side.needsAuthRetry && (
              <div
                data-testid={`${role}-auth-retry-box`}
                className="pt-2 border-t border-gt-coral/25 flex flex-wrap items-center gap-2"
              >
                <KeyRound className="w-3.5 h-3.5 text-gt-purple shrink-0" strokeWidth={1.5} />
                <input
                  type="password"
                  name={`gtadx-${role}-retry-credential`}
                  autoComplete="new-password"
                  value={side.retryToken}
                  onChange={(e) => {
                    const val = e.target.value;
                    setSide((prev) => ({
                      ...prev,
                      retryToken: val,
                      ...(val.trim() ? { oauthAuthProfile: null } : {}),
                    }));
                  }}
                  data-testid={`${role}-auth-retry-input`}
                  placeholder="Enter access token or API key to sign in"
                  className="flex-1 min-w-[180px] border border-gt-border rounded px-2.5 py-1.5 text-xs bg-white"
                />
                <button
                  type="button"
                  disabled={side.probing || !side.retryToken.trim()}
                  onClick={() => void handleConnect(role, { overrideCredential: side.retryToken })}
                  data-testid={`${role}-auth-retry-btn`}
                  className="px-3 py-1.5 rounded bg-gt-purple text-white font-medium disabled:opacity-50"
                >
                  Sign in &amp; Retry
                </button>
              </div>
            )}

            <div>
              <button
                type="button"
                onClick={() =>
                  setSide((prev) => ({ ...prev, showTechDetails: !prev.showTechDetails }))
                }
                data-testid={`${role}-tech-details-toggle`}
                className="inline-flex items-center gap-1 text-[11px] font-medium text-gt-slate hover:text-gt-ink"
              >
                {side.showTechDetails ? (
                  <ChevronDown className="w-3.5 h-3.5" strokeWidth={1.5} />
                ) : (
                  <ChevronRight className="w-3.5 h-3.5" strokeWidth={1.5} />
                )}
                <span>Show technical details</span>
              </button>
              {side.showTechDetails && (
                <pre
                  data-testid={`${role}-tech-details-body`}
                  className="mt-2 p-2.5 rounded bg-white border border-gt-border font-mono text-[11px] text-gt-slate overflow-x-auto whitespace-pre-wrap"
                >
                  {`HTTP ${side.errorDetail.status} (${side.errorDetail.code})\n${side.errorDetail.technicalDetail}`}
                </pre>
              )}
            </div>
          </div>
        )}
      </section>
    );
  };

  return (
    <div className="flex-1 flex flex-col gap-8">
      <div className="flex-1 space-y-8 pb-4">
        {/* Page Title */}
      <div className="space-y-1.5">
        <h1 className="text-2xl font-semibold text-gt-ink tracking-tight">Connect your data</h1>
        <p className="text-sm text-gt-slate">
          Choose where your records are coming from and where you want to send them.
        </p>
      </div>

      {/* Side-by-Side Source & Destination Cards */}
      <div className="grid grid-cols-1 lg:grid-cols-2 gap-6">
        {renderSideCard("source")}
        {renderSideCard("target")}
      </div>

      {/* Choose Data to Transfer */}
      {bothConnected && source.entities.length > 0 && (
        <section
          data-testid="choose-data-card"
          className="bg-white border border-gt-border rounded-lg p-6 space-y-4"
        >
          <div className="flex flex-wrap items-center justify-between gap-2">
            <div>
              <h2 className="text-base font-semibold text-gt-ink">Choose Data to Transfer</h2>
              <p className="text-sm text-gt-slate">
                Select which tables or sheets to include and confirm where each one should land.
              </p>
            </div>
            {source.entities.length >= 2 && (
              <button
                type="button"
                onClick={() => void handleFindHiddenLinks()}
                data-testid="find-hidden-links-btn"
                className="inline-flex items-center gap-1.5 text-xs font-medium text-gt-purple hover:underline"
              >
                <Link2 className="w-3.5 h-3.5" strokeWidth={1.5} />
                <span>Find hidden links between tables</span>
              </button>
            )}
          </div>

          {isLargeCatalog && (
            <div className="space-y-2.5 bg-gt-canvas/60 border border-gt-border rounded-lg p-3">
              <div className="flex flex-wrap items-center gap-2">
                <input
                  type="text"
                  value={entitySearch}
                  onChange={(e) => handleEntitySearchChange(e.target.value)}
                  data-testid="entity-search-input"
                  placeholder="Search tables..."
                  className="flex-1 min-w-[200px] border border-gt-border rounded-md px-3 py-1.5 text-sm text-gt-ink bg-white focus:outline-none focus:border-gt-purple"
                />
                <div className="inline-flex items-center rounded-md border border-gt-border bg-white overflow-hidden text-xs">
                  <button
                    type="button"
                    data-testid="entity-filter-all"
                    onClick={() => setEntityFilterMode("all")}
                    className={`px-2.5 py-1.5 font-medium ${
                      entityFilterMode === "all"
                        ? "bg-gt-purple text-white"
                        : "text-gt-ink hover:bg-gt-canvas"
                    }`}
                  >
                    All ({totalCatalogCount})
                  </button>
                  <button
                    type="button"
                    data-testid="entity-filter-selected"
                    onClick={() => setEntityFilterMode("selected")}
                    className={`px-2.5 py-1.5 font-medium border-l border-gt-border ${
                      entityFilterMode === "selected"
                        ? "bg-gt-purple text-white"
                        : "text-gt-ink hover:bg-gt-canvas"
                    }`}
                  >
                    Selected ({selectedPairs.length})
                  </button>
                </div>
                <div className="inline-flex items-center gap-1.5 text-xs">
                  <button
                    type="button"
                    data-testid="entity-select-bulk-btn"
                    onClick={() => {
                      const items =
                        totalCatalogCount <= 50 ? source.entities : displayedEntities;
                      setCheckedSources((prev) => {
                        const next = { ...prev };
                        for (const ent of items) {
                          next[ent.name] = true;
                        }
                        return next;
                      });
                    }}
                    className="px-2.5 py-1.5 rounded-md border border-gt-border bg-white font-medium text-gt-ink hover:border-gt-purple"
                  >
                    {totalCatalogCount <= 50
                      ? `Select all (${totalCatalogCount})`
                      : "Select visible"}
                  </button>
                  {selectedPairs.length > 0 && (
                    <button
                      type="button"
                      data-testid="entity-clear-selection-btn"
                      onClick={() => setCheckedSources({})}
                      className="px-2.5 py-1.5 rounded-md border border-gt-border bg-white font-medium text-gt-slate hover:text-gt-ink"
                    >
                      Clear
                    </button>
                  )}
                </div>
              </div>
              <div className="flex flex-wrap items-center justify-between gap-2 text-xs text-gt-slate">
                <div data-testid="entity-selection-counter">
                  {selectedPairs.length === 0
                    ? `0 of ${totalCatalogCount} tables selected — select at least 1 table to continue`
                    : `${selectedPairs.length} of ${totalCatalogCount} tables selected`}
                </div>
                {selectedPairs.length > 20 && (
                  <span data-testid="many-tables-warning" className="text-gt-amber font-medium">
                    Selecting many tables may take a moment to load column details.
                  </span>
                )}
              </div>
            </div>
          )}

          {source.entities.some((ent) => checkedSources[ent.name] && ent.row_count === 0) && (
            <div
              data-testid="zero-row-selection-warning"
              className="rounded-md border border-gt-amber bg-amber-50/70 px-3.5 py-2 text-xs text-gt-ink"
            >
              One or more selected tables contain 0 rows and will not transfer any records.
            </div>
          )}

          <div className="max-h-[420px] overflow-y-auto divide-y divide-gt-border border border-gt-border rounded-lg">
            {displayedEntities.length === 0 && (searchNeedle || entityFilterMode === "selected") && (
              <div className="px-4 py-4 text-xs text-gt-slate bg-white">
                {entityFilterMode === "selected" && !searchNeedle
                  ? "No tables selected yet."
                  : `No tables matching \u201c${entitySearch.trim()}\u201d.`}
              </div>
            )}
            {displayedEntities.map((ent) => {
              const checked = Boolean(checkedSources[ent.name]);
              const matchedTarget =
                pairMap[ent.name] ||
                defaultTargetMatch(ent.name, target.entities, target.tile === "file");
              const linkedParent = linkedParents[ent.name];
              return (
                <div
                  key={ent.name}
                  data-testid={`entity-row-${ent.name}`}
                  className="px-4 py-3 flex flex-wrap items-center justify-between gap-3 bg-white"
                >
                  <label className="flex items-center gap-3 cursor-pointer min-w-0">
                    <input
                      type="checkbox"
                      checked={checked}
                      onChange={(e) =>
                        setCheckedSources((prev) => ({
                          ...prev,
                          [ent.name]: e.target.checked,
                        }))
                      }
                      data-testid={`entity-checkbox-${ent.name}`}
                      className="rounded border-gt-border text-gt-purple focus:ring-gt-purple"
                    />
                    <div className="min-w-0">
                      <div className="flex items-center gap-2 flex-wrap">
                        <span className="text-sm font-medium text-gt-ink truncate">{ent.name}</span>
                        {linkedParent && (
                          <span
                            data-testid={`linked-badge-${ent.name}`}
                            className="inline-flex items-center px-2 py-0.5 rounded-full text-[11px] font-medium bg-teal-50 border border-gt-teal/60 text-gt-teal shrink-0"
                          >
                            Linked to {linkedParent.parentEntity}
                          </span>
                        )}
                        {ent.row_count === 0 && (
                          <span
                            data-testid={`empty-entity-badge-${ent.name}`}
                            className="inline-flex items-center px-2 py-0.5 rounded-full text-[11px] font-medium bg-amber-50 border border-gt-amber text-gt-ink shrink-0"
                          >
                            0 rows (empty)
                          </span>
                        )}
                      </div>
                      <div className="text-xs text-gt-slate">
                        {ent.is_described === false
                          ? "Fields load when selected"
                          : `${ent.field_count} columns`}
                        {typeof ent.row_count === "number"
                          ? ` • ${ent.row_count.toLocaleString()} rows`
                          : ""}
                      </div>
                    </div>
                  </label>

                  <div className="flex items-center gap-2 text-xs">
                    <span className="text-gt-slate">Destination:</span>
                    <ArrowRight className="w-3.5 h-3.5 text-gt-teal" strokeWidth={1.5} />
                    <DestinationTableCombobox
                      sourceEntityName={ent.name}
                      value={matchedTarget}
                      disabled={!checked}
                      options={target.entities}
                      totalOptions={target.entitiesTotal}
                      targetConnId={target.conn?.conn_id}
                      transport={transport}
                      isMirroredExport={target.tile === "file"}
                      onChange={(nextTarget) =>
                        setPairMap((prev) => ({ ...prev, [ent.name]: nextTarget }))
                      }
                    />
                  </div>
                </div>
              );
            })}
          </div>

          {source.conn && source.entitiesTotal > source.entities.length && (
            <button
              type="button"
              disabled={source.loadingMoreEntities}
              data-testid="load-more-entities-btn"
              onClick={async () => {
                if (!source.conn) return;
                setSource((prev) => ({ ...prev, loadingMoreEntities: true }));
                try {
                  const next = await transport.listEntities(source.conn.conn_id, {
                    limit: 50,
                    offset: source.entities.length,
                  });
                  setSource((prev) => ({
                    ...prev,
                    loadingMoreEntities: false,
                    entities: [...prev.entities, ...next.entities],
                    entitiesTotal: next.total ?? prev.entitiesTotal,
                  }));
                } catch {
                  setSource((prev) => ({ ...prev, loadingMoreEntities: false }));
                }
              }}
              className="w-full py-2 text-xs font-medium text-gt-purple hover:bg-gt-canvas border border-gt-border rounded-md bg-white disabled:opacity-50"
            >
              {source.loadingMoreEntities
                ? "Loading more tables..."
                : `Load more tables (showing ${source.entities.length} of ${source.entitiesTotal})`}
            </button>
          )}

          {linksOpen && (
            <div
              data-testid="hidden-links-panel"
              className="border border-gt-border rounded-md p-4 bg-gt-canvas/50 space-y-2.5 text-xs"
            >
              <div className="flex items-center justify-between">
                <span className="font-semibold text-gt-ink">
                  Suggested links between your source tables
                </span>
                {scanningLinks && (
                  <span className="inline-flex items-center gap-1 text-gt-slate">
                    <Loader2 className="w-3.5 h-3.5 animate-spin" strokeWidth={1.5} />
                    Scanning...
                  </span>
                )}
              </div>

              {linksMessage && <p className="text-gt-slate">{linksMessage}</p>}

              {linkProposals.map((edge) => {
                const key = `${edge.source_entity}.${edge.source_col}->${edge.target_entity}.${edge.target_col}`;
                return (
                  <div
                    key={key}
                    className="flex flex-wrap items-center justify-between gap-2 bg-white border border-gt-border rounded px-3 py-2"
                  >
                    <div>
                      <span className="font-medium text-gt-ink">
                        {edge.source_entity}.{edge.source_col}
                      </span>{" "}
                      matches{" "}
                      <span className="font-medium text-gt-purple">
                        {edge.target_entity}.{edge.target_col}
                      </span>{" "}
                      <span className="text-gt-slate">
                        ({Math.round(edge.overlap_ratio * 100)}% overlap)
                      </span>
                    </div>
                    <button
                      type="button"
                      disabled={promotingLinkKey === key}
                      onClick={() => void handleConfirmLink(edge)}
                      data-testid={`confirm-link-btn-${edge.source_entity}-${edge.source_col}`}
                      className="px-3 py-1 rounded bg-gt-purple text-white font-medium disabled:opacity-50"
                    >
                      {promotingLinkKey === key ? "Linking..." : "Confirm link"}
                    </button>
                  </div>
                );
              })}
            </div>
          )}
        </section>
      )}

      </div>

      {/* Bottom Action Bar */}
      <div
        data-testid="step1-footer-bar"
        className="mt-auto sticky bottom-0 bg-gt-canvas/95 backdrop-blur-sm border-t border-gt-border py-4 z-10 flex flex-col gap-2.5"
      >
        {continueError && (
          <FooterErrorBanner
            testId="step1-footer-error"
            message={continueError.summary}
            technicalDetail={continueError.technical}
          />
        )}
        <div className="flex items-center justify-between gap-3 flex-wrap">
          <div className="text-xs text-gt-amber font-medium">
            {bothConnected && selectedPairs.length > 0 && !allSelectedHaveTarget
              ? "Select a destination table for every checked source table to continue."
              : null}
          </div>
          <button
            type="button"
            disabled={!canContinue}
            onClick={() => void handleContinue()}
            data-testid="continue-to-match-btn"
            className="px-5 py-2.5 rounded-md bg-gt-purple hover:bg-gt-purpleDark text-white text-sm font-semibold inline-flex items-center gap-2 disabled:opacity-40 disabled:cursor-not-allowed"
          >
            {continuing && <Loader2 className="w-4 h-4 animate-spin" strokeWidth={1.5} />}
            <span>Continue to Match Fields →</span>
          </button>
        </div>
      </div>
    </div>
  );
}
