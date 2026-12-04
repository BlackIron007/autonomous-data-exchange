"use client";

import { useEffect, useState } from "react";
import {
  AlertTriangle,
  CheckCircle2,
  Cpu,
  KeyRound,
  Lock,
  Play,
  ShieldCheck,
  X,
} from "lucide-react";
import {
  LLMProviderType,
  LLMSettingsView,
  LLMTestResponse,
  StudioTransport,
} from "@/types/studio";

interface LLMSettingsModalProps {
  open: boolean;
  transport: StudioTransport;
  onClose: () => void;
  onUpdated?: (view: LLMSettingsView) => void;
}

const PROVIDER_OPTIONS: Array<{
  value: LLMProviderType;
  label: string;
  baseUrl: string;
  model: string;
  secretRef: string;
  privateDefault: boolean;
}> = [
  {
    value: "openrouter",
    label: "OpenRouter (OpenAI-Compatible)",
    baseUrl: "https://openrouter.ai/api/v1",
    model: "meta-llama/llama-3-8b-instruct",
    secretRef: "env://OPENROUTER_API_KEY",
    privateDefault: false,
  },
  {
    value: "openai",
    label: "OpenAI REST API",
    baseUrl: "https://api.openai.com/v1",
    model: "gpt-4o-mini",
    secretRef: "env://OPENAI_API_KEY",
    privateDefault: false,
  },
  {
    value: "anthropic",
    label: "Anthropic Claude Messages API",
    baseUrl: "https://api.anthropic.com/v1",
    model: "claude-3-5-haiku-latest",
    secretRef: "env://ANTHROPIC_API_KEY",
    privateDefault: false,
  },
  {
    value: "gemini",
    label: "Google Gemini REST API",
    baseUrl: "https://generativelanguage.googleapis.com/v1beta",
    model: "gemini-2.5-flash",
    secretRef: "env://GEMINI_API_KEY",
    privateDefault: false,
  },
  {
    value: "ollama",
    label: "Local Ollama (Private Loopback)",
    baseUrl: "http://127.0.0.1:11434/v1",
    model: "llama3.1:8b",
    secretRef: "env://OLLAMA_API_KEY",
    privateDefault: true,
  },
  {
    value: "vllm",
    label: "Self-Hosted vLLM / OpenAI Endpoint",
    baseUrl: "http://127.0.0.1:8001/v1",
    model: "meta-llama/Meta-Llama-3-8B-Instruct",
    secretRef: "env://VLLM_API_KEY",
    privateDefault: true,
  },
  {
    value: "deterministic",
    label: "Offline Deterministic Heuristic ($0.00)",
    baseUrl: "internal://deterministic",
    model: "gtadx-heuristic-v1",
    secretRef: "",
    privateDefault: false,
  },
];

export function LLMSettingsModal({
  open,
  transport,
  onClose,
  onUpdated,
}: LLMSettingsModalProps) {
  const [view, setView] = useState<LLMSettingsView | null>(null);
  const [provider, setProvider] = useState<LLMProviderType>("openrouter");
  const [baseUrl, setBaseUrl] = useState("https://openrouter.ai/api/v1");
  const [model, setModel] = useState("meta-llama/llama-3-8b-instruct");
  const [secretRef, setSecretRef] = useState("env://OPENROUTER_API_KEY");
  const [allowPrivate, setAllowPrivate] = useState(false);
  const [fallbackEnabled, setFallbackEnabled] = useState(true);
  const [showRawKeyBox, setShowRawKeyBox] = useState(false);
  const [rawApiKey, setRawApiKey] = useState("");
  const [busy, setBusy] = useState(false);
  const [probe, setProbe] = useState<LLMTestResponse | null>(null);
  const [errorMsg, setErrorMsg] = useState<string | null>(null);
  const [savedMsg, setSavedMsg] = useState<string | null>(null);

  useEffect(() => {
    if (!open) return;
    let active = true;
    setErrorMsg(null);
    setSavedMsg(null);
    setProbe(null);
    void transport
      .getLLMSettings()
      .then((res) => {
        if (!active) return;
        setView(res);
        setProvider(res.provider);
        setBaseUrl(res.base_url);
        setModel(res.model);
        setSecretRef(res.secret_ref);
        setAllowPrivate(res.allow_private_network);
        setFallbackEnabled(res.fallback_to_deterministic);
      })
      .catch((err) => {
        if (!active) return;
        setErrorMsg(err instanceof Error ? err.message : String(err));
      });
    return () => {
      active = false;
    };
  }, [open, transport]);

  if (!open) return null;

  const handleProviderChange = (next: LLMProviderType) => {
    setProvider(next);
    const meta = PROVIDER_OPTIONS.find((p) => p.value === next);
    if (meta) {
      setBaseUrl(meta.baseUrl);
      setModel(meta.model);
      setSecretRef(meta.secretRef);
      setAllowPrivate(meta.privateDefault);
    }
  };

  const handleSave = async (e: React.FormEvent) => {
    e.preventDefault();
    setBusy(true);
    setErrorMsg(null);
    setSavedMsg(null);
    try {
      const updated = await transport.updateLLMSettings({
        provider,
        base_url: baseUrl,
        model,
        secret_ref: secretRef,
        api_key: showRawKeyBox && rawApiKey.trim() ? rawApiKey.trim() : undefined,
        allow_private_network: allowPrivate,
        fallback_to_deterministic: fallbackEnabled,
      });
      setView(updated);
      setRawApiKey("");
      setSavedMsg(
        `Saved ${updated.provider} (${updated.model}). Secret Ref: ${updated.secret_ref || "none"}`
      );
      onUpdated?.(updated);
    } catch (err) {
      setErrorMsg(err instanceof Error ? err.message : String(err));
    } finally {
      setBusy(false);
    }
  };

  const handleProbe = async () => {
    setBusy(true);
    setErrorMsg(null);
    setProbe(null);
    try {
      const res = await transport.testLLMSettings();
      setProbe(res);
    } catch (err) {
      setErrorMsg(err instanceof Error ? err.message : String(err));
    } finally {
      setBusy(false);
    }
  };

  return (
    <div
      className="fixed inset-0 z-50 bg-gt-purpleDark/50 flex items-center justify-center p-4"
      data-testid="llm-settings-modal"
    >
      <div className="w-full max-w-xl bg-white border border-gt-border rounded-lg overflow-hidden">
        <div className="px-5 py-3.5 bg-gt-purpleDark text-white flex items-center justify-between">
          <div className="flex items-center gap-2">
            <Cpu className="w-4 h-4 text-gt-teal" strokeWidth={1.5} />
            <div>
              <h2 className="text-sm font-semibold">Universal Metadata-Only LLM Provider</h2>
              <p className="text-[11px] text-purple-200/80">
                0 GPU Cycles · Metadata-Only AI (Bulk payload rows never leave DuckDB/Arrow)
              </p>
            </div>
          </div>
          <button
            type="button"
            onClick={onClose}
            data-testid="llm-modal-close-btn"
            className="p-1 rounded hover:bg-white/10"
            aria-label="Close LLM settings"
          >
            <X className="w-4 h-4" strokeWidth={1.5} />
          </button>
        </div>

        <form onSubmit={handleSave} className="p-5 space-y-3.5 text-xs">
          {/* Cloud Vault / Env Reference Security Banner */}
          <div className="p-2.5 rounded-md border border-gt-teal/50 bg-gt-canvas flex items-center justify-between gap-2">
            <div className="flex items-center gap-2 text-gt-purpleDark font-medium">
              <ShieldCheck className="w-4 h-4 text-gt-teal shrink-0" strokeWidth={1.5} />
              <span>
                {view?.secret_mode_label ??
                  "Cloud Vault / Env Reference Mode (Zero Browser Key Exposure)"}
              </span>
            </div>
            <span className="text-[11px] font-mono px-2 py-0.5 rounded bg-white border border-gt-border text-gt-slate shrink-0">
              {view?.has_api_key ? `Secret: ${view.secret_preview ?? "active"}` : "No Key Set"}
            </span>
          </div>

          <div className="grid grid-cols-2 gap-3">
            <div>
              <label className="block text-[11px] font-medium text-gt-slate mb-1">Provider</label>
              <select
                value={provider}
                onChange={(e) => handleProviderChange(e.target.value as LLMProviderType)}
                data-testid="llm-provider-select"
                className="w-full border border-gt-border rounded px-2.5 py-1.5 bg-white text-xs"
              >
                {PROVIDER_OPTIONS.map((opt) => (
                  <option key={opt.value} value={opt.value}>
                    {opt.label}
                  </option>
                ))}
              </select>
            </div>
            <div>
              <label className="block text-[11px] font-medium text-gt-slate mb-1">Model ID</label>
              <input
                value={model}
                onChange={(e) => setModel(e.target.value)}
                data-testid="llm-model-input"
                className="w-full border border-gt-border rounded px-2.5 py-1.5 font-mono text-xs"
                required
              />
            </div>
          </div>

          <div>
            <label className="block text-[11px] font-medium text-gt-slate mb-1">
              OpenAI-Compatible / Native Base URL (SSRF-Guarded)
            </label>
            <input
              value={baseUrl}
              onChange={(e) => setBaseUrl(e.target.value)}
              data-testid="llm-baseurl-input"
              className="w-full border border-gt-border rounded px-2.5 py-1.5 font-mono text-xs"
              required
            />
          </div>

          <div>
            <label className="block text-[11px] font-medium text-gt-slate mb-1">
              Pluggable Vault / Environment Secret Reference URI
            </label>
            <div className="flex items-center gap-2">
              <KeyRound className="w-3.5 h-3.5 text-gt-purple shrink-0" strokeWidth={1.5} />
              <input
                value={secretRef}
                onChange={(e) => setSecretRef(e.target.value)}
                data-testid="llm-secret-ref-input"
                placeholder="env://OPENROUTER_API_KEY | vault://... | aws-sm://... | azure-kv://... | gcp-sm://..."
                className="w-full border border-gt-border rounded px-2.5 py-1.5 font-mono text-xs"
              />
            </div>
          </div>

          <div className="flex flex-wrap items-center justify-between gap-2 pt-1">
            <label className="inline-flex items-center gap-2 text-[11px] text-gt-slate cursor-pointer">
              <input
                type="checkbox"
                checked={allowPrivate}
                onChange={(e) => setAllowPrivate(e.target.checked)}
              />
              <span>Allow local loopback/private host (Ollama / vLLM)</span>
            </label>
            <label className="inline-flex items-center gap-2 text-[11px] text-gt-slate cursor-pointer">
              <input
                type="checkbox"
                checked={fallbackEnabled}
                onChange={(e) => setFallbackEnabled(e.target.checked)}
              />
              <span>Auto-fallback to Deterministic Mapper when offline</span>
            </label>
          </div>

          {/* Optional Local Dev Raw Key Input Guarded by Server Policy */}
          <div className="border-t border-gt-border pt-2.5">
            {view?.allow_ui_secret_input === false ? (
              <div className="text-[11px] text-gt-slate flex items-center gap-1.5">
                <Lock className="w-3.5 h-3.5 text-gt-purple" strokeWidth={1.5} />
                <span>
                  Browser raw key entry disabled by server policy (GTADX_ENV=production). Configure{" "}
                  <code>secret_ref</code> above.
                </span>
              </div>
            ) : (
              <div className="space-y-2">
                <button
                  type="button"
                  onClick={() => setShowRawKeyBox((p) => !p)}
                  className="text-[11px] font-medium text-gt-purple hover:underline"
                >
                  {showRawKeyBox
                    ? "Hide Local Dev Key Override"
                    : "+ Vault Local Dev Key Override (Non-Production Only)"}
                </button>
                {showRawKeyBox && (
                  <input
                    type="password"
                    value={rawApiKey}
                    onChange={(e) => setRawApiKey(e.target.value)}
                    placeholder="Stored encrypted in SecretVault under vault://gtadx_llm_<provider>"
                    className="w-full border border-gt-border rounded px-2.5 py-1.5 font-mono text-xs"
                  />
                )}
              </div>
            )}
          </div>

          {errorMsg && (
            <div className="p-2.5 rounded border border-gt-coral bg-red-50 text-gt-ink text-[11px] flex items-start gap-2">
              <AlertTriangle className="w-4 h-4 text-gt-coral shrink-0" strokeWidth={1.5} />
              <span>{errorMsg}</span>
            </div>
          )}

          {savedMsg && (
            <div className="p-2.5 rounded border border-gt-teal bg-teal-50 text-gt-ink text-[11px] flex items-center gap-2">
              <CheckCircle2 className="w-4 h-4 text-gt-teal shrink-0" strokeWidth={1.5} />
              <span>{savedMsg}</span>
            </div>
          )}

          {probe && (
            <div
              data-testid="llm-probe-result"
              className={`p-2.5 rounded border text-[11px] flex items-center justify-between ${
                probe.ok
                  ? "border-gt-teal bg-teal-50 text-gt-ink"
                  : "border-gt-amber bg-amber-50 text-gt-ink"
              }`}
            >
              <span>{probe.message}</span>
              <span className="font-mono font-semibold shrink-0">{probe.latency_ms} ms</span>
            </div>
          )}

          <div className="flex items-center justify-end gap-2 pt-2">
            <button
              type="button"
              disabled={busy}
              onClick={() => void handleProbe()}
              data-testid="llm-test-btn"
              className="px-3 py-1.5 rounded-md border border-gt-purple text-gt-purple hover:bg-gt-canvas font-semibold inline-flex items-center gap-1.5"
            >
              <Play className="w-3.5 h-3.5" strokeWidth={1.5} />
              <span>Test Connectivity</span>
            </button>
            <button
              type="submit"
              disabled={busy}
              data-testid="llm-save-btn"
              className="px-3.5 py-1.5 rounded-md bg-gt-purple hover:bg-gt-purpleDark text-white font-semibold"
            >
              {busy ? "Saving..." : "Save Configuration"}
            </button>
          </div>
        </form>
      </div>
    </div>
  );
}
