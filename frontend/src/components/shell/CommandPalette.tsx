"use client";

import { useEffect, useMemo, useState } from "react";
import {
  Activity,
  CheckCircle2,
  Cpu,
  FileCheck2,
  GitBranch,
  Plug,
  Search,
  ShieldAlert,
  Sparkles,
  X,
} from "lucide-react";
import { DrawerTab, StudioMode } from "@/types/studio";

export interface PaletteAction {
  id: string;
  label: string;
  subtitle: string;
  category: string;
  icon: "connect" | "schema" | "preflight" | "cutover" | "approve" | "cert" | "mode" | "llm";
  run: () => void;
}

interface CommandPaletteProps {
  open: boolean;
  onClose: () => void;
  onSelectDrawer: (tab: DrawerTab) => void;
  onApproveCurrentGate: () => void;
  onExportCertificate: () => void;
  onOpenLLMModal?: () => void;
  mode: StudioMode;
  onToggleMode: (mode: StudioMode) => void;
}

export function CommandPalette({
  open,
  onClose,
  onSelectDrawer,
  onApproveCurrentGate,
  onExportCertificate,
  onOpenLLMModal,
  mode,
  onToggleMode,
}: CommandPaletteProps) {
  const [query, setQuery] = useState("");

  useEffect(() => {
    const onKeyDown = (e: KeyboardEvent) => {
      if ((e.metaKey || e.ctrlKey) && e.key.toLowerCase() === "k") {
        e.preventDefault();
        if (open) onClose();
      } else if (e.key === "Escape" && open) {
        onClose();
      }
    };
    window.addEventListener("keydown", onKeyDown);
    return () => window.removeEventListener("keydown", onKeyDown);
  }, [open, onClose]);

  const actions = useMemo<PaletteAction[]>(
    () => [
      {
        id: "open-connect",
        label: "Connect Source / Target Endpoint",
        subtitle: "Open Drawer 01: REST, OData V4, GraphQL, SQL, MCP, YAML & OAuth 2.1",
        category: "Discovery",
        icon: "connect",
        run: () => {
          onSelectDrawer("connect");
          onClose();
        },
      },
      {
        id: "open-schema",
        label: "Inspect AI Schema Mapper & Tarjan SCC Cycle",
        subtitle: "Open Drawer 02: Field matrix, picklists & 3-wave cycle breaker",
        category: "Graph",
        icon: "schema",
        run: () => {
          onSelectDrawer("schema");
          onClose();
        },
      },
      {
        id: "open-preflight",
        label: "Review Pre-Flight Hygiene & Sequence Guard",
        subtitle: "Open Drawer 03: Jaro-Winkler Golden Records & Legacy_Sequence__c guard",
        category: "Governance",
        icon: "preflight",
        run: () => {
          onSelectDrawer("preflight");
          onClose();
        },
      },
      {
        id: "open-cutover",
        label: "Open Live Cutover Telemetry & Quarantine Self-Healer",
        subtitle: "Open Drawer 04: WS stream, BLOCKED_ON_PARENT tree, WAL rollback",
        category: "Execution",
        icon: "cutover",
        run: () => {
          onSelectDrawer("cutover");
          onClose();
        },
      },
      {
        id: "approve-gate",
        label: "Approve & Lock Active HITL Gate",
        subtitle: "Bind SHA-256 artifact hash and advance the migration state machine",
        category: "Governance",
        icon: "approve",
        run: () => {
          onApproveCurrentGate();
          onClose();
        },
      },
      {
        id: "export-cert",
        label: "Export Grant Thornton Audit & Parity Certificate",
        subtitle: "Preview and download SHA-256 sealed HTML/JSON compliance report",
        category: "Audit",
        icon: "cert",
        run: () => {
          onExportCertificate();
          onClose();
        },
      },
      {
        id: "open-llm-settings",
        label: "Configure Model & Swappable LLM Provider",
        subtitle: "Switch OpenRouter, OpenAI, Anthropic, Gemini, Ollama & Vault secret ref",
        category: "AI",
        icon: "llm",
        run: () => {
          onOpenLLMModal?.();
          onClose();
        },
      },
      {
        id: "switch-mode",
        label:
          mode === "sandbox"
            ? "Switch to Live Engine (localhost:8000)"
            : "Switch to Interactive Client Sandbox",
        subtitle: "Toggle between FastAPI control plane and deterministic client sandbox",
        category: "System",
        icon: "mode",
        run: () => {
          onToggleMode(mode === "sandbox" ? "live" : "sandbox");
          onClose();
        },
      },
    ],
    [mode, onApproveCurrentGate, onClose, onExportCertificate, onOpenLLMModal, onSelectDrawer, onToggleMode]
  );

  if (!open) return null;

  const q = query.trim().toLowerCase();
  const filtered = q
    ? actions.filter(
        (a) =>
          a.label.toLowerCase().includes(q) ||
          a.subtitle.toLowerCase().includes(q) ||
          a.category.toLowerCase().includes(q)
      )
    : actions;

  const renderIcon = (kind: PaletteAction["icon"]) => {
    const cls = "w-4 h-4 text-gt-purple shrink-0";
    switch (kind) {
      case "connect":
        return <Plug className={cls} strokeWidth={1.5} />;
      case "schema":
        return <GitBranch className={cls} strokeWidth={1.5} />;
      case "preflight":
        return <ShieldAlert className={cls} strokeWidth={1.5} />;
      case "cutover":
        return <Activity className={cls} strokeWidth={1.5} />;
      case "approve":
        return <CheckCircle2 className="w-4 h-4 text-gt-teal shrink-0" strokeWidth={1.5} />;
      case "cert":
        return <FileCheck2 className={cls} strokeWidth={1.5} />;
      case "mode":
        return <Sparkles className="w-4 h-4 text-gt-teal shrink-0" strokeWidth={1.5} />;
      case "llm":
        return <Cpu className="w-4 h-4 text-gt-purple shrink-0" strokeWidth={1.5} />;
    }
  };

  return (
    <div
      className="fixed inset-0 z-50 bg-gt-purpleDark/40 backdrop-blur-[1px] flex items-start justify-center pt-20 px-4"
      onClick={onClose}
      data-testid="command-palette-modal"
    >
      <div
        className="w-full max-w-xl bg-white border border-gt-border rounded-lg overflow-hidden"
        onClick={(e) => e.stopPropagation()}
      >
        <div className="flex items-center gap-2.5 px-4 py-3 border-b border-gt-border">
          <Search className="w-4 h-4 text-gt-slate" strokeWidth={1.5} />
          <input
            autoFocus
            value={query}
            onChange={(e) => setQuery(e.target.value)}
            placeholder="Type a command, stage, or governance action..."
            className="w-full text-sm text-gt-ink placeholder:text-gray-400 focus:outline-none"
          />
          <button
            type="button"
            onClick={onClose}
            className="p-1 rounded hover:bg-gt-canvas text-gt-slate"
            aria-label="Close command palette"
          >
            <X className="w-4 h-4" strokeWidth={1.5} />
          </button>
        </div>

        <div className="max-h-80 overflow-y-auto divide-y divide-gt-border/60">
          {filtered.map((action) => (
            <button
              key={action.id}
              type="button"
              onClick={action.run}
              className="w-full px-4 py-3 text-left hover:bg-gt-canvas flex items-start gap-3 transition-colors"
            >
              <div className="mt-0.5">{renderIcon(action.icon)}</div>
              <div className="min-w-0 flex-1">
                <div className="text-sm font-medium text-gt-ink flex items-center justify-between gap-2">
                  <span>{action.label}</span>
                  <span className="text-[10px] font-mono uppercase tracking-wide px-1.5 py-0.5 rounded bg-gt-canvas border border-gt-border text-gt-slate">
                    {action.category}
                  </span>
                </div>
                <div className="text-xs text-gt-slate mt-0.5">{action.subtitle}</div>
              </div>
            </button>
          ))}
          {filtered.length === 0 && (
            <div className="px-4 py-6 text-center text-xs text-gt-slate">
              No matching commands found.
            </div>
          )}
        </div>
      </div>
    </div>
  );
}
