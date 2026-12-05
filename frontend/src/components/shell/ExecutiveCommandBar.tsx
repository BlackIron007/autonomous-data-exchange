"use client";

import {
  Command,
  Cpu,
  Download,
  Lock,
  Radio,
  ShieldCheck,
  Sparkles,
} from "lucide-react";
import { DrawerTab, StudioMode } from "@/types/studio";

interface ExecutiveCommandBarProps {
  runId: string;
  activeDrawer: DrawerTab;
  onSelectDrawer: (tab: DrawerTab) => void;
  onOpenPalette: () => void;
  aiMode: "metadata_ai" | "deterministic";
  aiStatusLabel: string;
  mode: StudioMode;
  onToggleMode: (mode: StudioMode) => void;
  liveHealthy: boolean | null;
  onExportCertificate: () => void;
}

const STAGE_PILLS: Array<{ id: Exclude<DrawerTab, null>; num: string; label: string }> = [
  { id: "connect", num: "01", label: "Connect" },
  { id: "schema", num: "02", label: "Schema" },
  { id: "preflight", num: "03", label: "Pre-Flight" },
  { id: "cutover", num: "04", label: "Cutover" },
];

export function ExecutiveCommandBar({
  runId,
  activeDrawer,
  onSelectDrawer,
  onOpenPalette,
  aiMode,
  aiStatusLabel,
  mode,
  onToggleMode,
  liveHealthy,
  onExportCertificate,
}: ExecutiveCommandBarProps) {
  return (
    <header className="relative h-14 w-full bg-gt-purpleDark text-white flex items-center justify-between gap-2 px-3 select-none shrink-0 z-30">
      {/* Left: Geometric GT-ADX monogram + breadcrumb */}
      <div className="flex items-center gap-2 shrink-0 whitespace-nowrap">
        <svg
          width="28"
          height="28"
          viewBox="0 0 28 28"
          fill="none"
          aria-label="GT-ADX Monogram"
          className="shrink-0"
        >
          <rect
            x="1.5"
            y="1.5"
            width="25"
            height="25"
            rx="6"
            stroke="#00a4b3"
            strokeWidth="1.5"
          />
          <path
            d="M8 14L14 8L20 14L14 20L8 14Z"
            stroke="#a06dff"
            strokeWidth="1.5"
          />
          <circle cx="14" cy="14" r="2.25" fill="#ffc23d" />
        </svg>
        <div className="leading-tight">
          <div className="text-[10px] font-semibold tracking-wider uppercase text-purple-200/80">
            Grant Thornton Bharat LLP
          </div>
          <div className="text-xs font-medium text-white flex items-center gap-1.5">
            <span>Enterprise Studio</span>
            <span className="text-white/40">/</span>
            <span className="font-mono text-gt-teal">
              {runId ? `#${runId}` : "Ready"}
            </span>
          </div>
        </div>
      </div>

      {/* Center: Command Palette trigger + 4-stage quick-focus pills */}
      <div className="hidden lg:flex items-center gap-1.5 min-w-0">
        <button
          type="button"
          onClick={onOpenPalette}
          data-testid="cmd-palette-trigger"
          className="flex items-center gap-1.5 px-2 py-1 rounded-md bg-white/10 hover:bg-white/15 border border-white/15 text-[11px] text-purple-100 transition-colors w-[150px] xl:w-[170px] whitespace-nowrap shrink-0"
        >
          <Command className="w-3.5 h-3.5 text-gt-teal shrink-0" strokeWidth={1.5} />
          <span className="truncate">Command...</span>
          <kbd className="ml-auto px-1.5 py-0.5 text-[10px] font-mono rounded bg-black/25 text-purple-200 border border-white/15 shrink-0">
            Ctrl+K
          </kbd>
        </button>

        <nav aria-label="Pipeline Stages" className="flex items-center gap-1 shrink-0 whitespace-nowrap">
          {STAGE_PILLS.map((pill) => {
            const active = activeDrawer === pill.id;
            return (
              <button
                key={pill.id}
                type="button"
                onClick={() => onSelectDrawer(active ? null : pill.id)}
                data-testid={`stage-pill-${pill.id}`}
                className={`px-2 py-1 rounded-md text-[11px] font-medium transition-colors flex items-center gap-1 border whitespace-nowrap ${
                  active
                    ? "bg-gt-purple border-gt-teal text-white"
                    : "bg-white/5 border-white/10 text-purple-100 hover:bg-white/10"
                }`}
              >
                <span className="font-mono text-[10px] text-gt-teal">{pill.num}</span>
                <span>{pill.label}</span>
              </button>
            );
          })}
        </nav>
      </div>

      {/* Right: Read-Only AI Status Pill + Mode Switcher + Audit Certificate */}
      <div className="flex items-center gap-1.5 shrink-0 whitespace-nowrap">
        <div
          data-testid="ai-status-pill"
          title="Metadata-only AI status configured via server environment (zero UI key exposure)"
          className={`px-2 py-1 rounded-md border text-[11px] font-medium flex items-center gap-1.5 whitespace-nowrap shrink-0 select-none ${
            aiMode === "metadata_ai"
              ? "bg-gt-teal/15 border-gt-teal/50 text-[#7beaf4]"
              : "bg-white/10 border-white/20 text-purple-100"
          }`}
        >
          <Cpu className="w-3.5 h-3.5 text-gt-teal shrink-0" strokeWidth={1.5} />
          <span>{aiStatusLabel}</span>
        </div>
        <div
          className="flex items-center rounded-md bg-black/25 p-0.5 border border-white/15 text-[11px]"
          role="group"
          aria-label="Execution Mode"
        >
          <button
            type="button"
            onClick={() => onToggleMode("live")}
            data-testid="mode-live-btn"
            className={`px-2 py-1 rounded flex items-center gap-1 transition-colors whitespace-nowrap ${
              mode === "live"
                ? "bg-gt-purple text-white font-medium"
                : "text-purple-200/80 hover:text-white"
            }`}
          >
            <Radio
              className={`w-3 h-3 shrink-0 ${
                liveHealthy === true
                  ? "text-emerald-400"
                  : liveHealthy === false
                    ? "text-gt-amber"
                    : "text-purple-200"
              }`}
              strokeWidth={1.5}
            />
            <span>Live Engine</span>
            <span
              data-testid="live-health-badge"
              className={`ml-0.5 text-[9px] font-mono px-1 rounded ${
                liveHealthy === true
                  ? "bg-emerald-500/20 text-emerald-300"
                  : liveHealthy === false
                    ? "bg-amber-500/20 text-gt-amber"
                    : "bg-white/10 text-purple-200"
              }`}
            >
              {liveHealthy === true ? ":8000" : liveHealthy === false ? "offline" : "..."}
            </span>
          </button>
          <button
            type="button"
            onClick={() => onToggleMode("sandbox")}
            data-testid="mode-sandbox-btn"
            className={`px-2 py-1 rounded flex items-center gap-1 transition-colors whitespace-nowrap ${
              mode === "sandbox"
                ? "bg-gt-teal text-gt-purpleDark font-semibold"
                : "text-purple-200/80 hover:text-white"
            }`}
          >
            <Sparkles className="w-3 h-3 shrink-0" strokeWidth={1.5} />
            <span>Interactive Client Sandbox</span>
          </button>
        </div>

        <div
          className="hidden 2xl:flex items-center gap-1 px-2 py-1 rounded-full bg-gt-teal/15 border border-gt-teal/50 text-[10px] font-medium text-[#7beaf4] whitespace-nowrap"
          title="Zero Data Retention & Socket-Level SSRF Isolation Active"
        >
          <ShieldCheck className="w-3 h-3 text-gt-teal shrink-0" strokeWidth={1.5} />
          <span>ZDR + SSRF</span>
          <Lock className="w-2.5 h-2.5 text-gt-teal/80 shrink-0" strokeWidth={1.5} />
        </div>

        <button
          type="button"
          onClick={onExportCertificate}
          data-testid="export-cert-btn"
          className="px-2.5 py-1.5 rounded-md bg-white text-gt-purpleDark hover:bg-purple-50 text-[11px] font-semibold flex items-center gap-1.5 transition-colors whitespace-nowrap shrink-0"
        >
          <Download className="w-3.5 h-3.5 text-gt-purple shrink-0" strokeWidth={1.5} />
          <span className="hidden sm:inline">Audit Certificate</span>
        </button>
      </div>

      {/* 2px bottom brand gradient */}
      <div
        className="absolute bottom-0 left-0 right-0 h-[2px]"
        style={{
          background: "linear-gradient(90deg, #4f2d7f 0%, #00a4b3 100%)",
        }}
      />
    </header>
  );
}
