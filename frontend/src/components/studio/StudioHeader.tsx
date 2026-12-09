"use client";

import { useState } from "react";
import { Check, HelpCircle, X } from "lucide-react";
import { StudioStep } from "@/types/studio";

interface StudioHeaderProps {
  currentStep: StudioStep;
  maxReachedStep: StudioStep;
  onSelectStep: (step: StudioStep) => void;
  liveHealthy: boolean | null;
  wakingEngine?: boolean;
}

const STEPS: Array<{ step: StudioStep; label: string }> = [
  { step: 1, label: "1. Connect" },
  { step: 2, label: "2. Match Fields" },
  { step: 3, label: "3. Clean & Review" },
  { step: 4, label: "4. Transfer & Report" },
];

export function StudioHeader({
  currentStep,
  maxReachedStep,
  onSelectStep,
  liveHealthy,
  wakingEngine = false,
}: StudioHeaderProps) {
  const [helpOpen, setHelpOpen] = useState(false);

  return (
    <>
      <header className="h-14 bg-gt-purpleDark text-white px-6 flex items-center justify-between gap-4 border-b border-white/10 shrink-0">
        {/* Left: Brand Mark */}
        <div className="flex items-center gap-3 min-w-0">
          <svg
            width="28"
            height="28"
            viewBox="0 0 28 28"
            fill="none"
            aria-hidden="true"
            className="shrink-0"
          >
            <rect width="28" height="28" rx="6" fill="#4f2d7f" />
            <path
              d="M7 14C7 10.134 10.134 7 14 7C16.2 7 18.16 8.015 19.44 9.6"
              stroke="#00a4b3"
              strokeWidth="2.2"
              strokeLinecap="round"
            />
            <path
              d="M21 14C21 17.866 17.866 21 14 21C11.8 21 9.84 19.985 8.56 18.4"
              stroke="#ffffff"
              strokeWidth="2.2"
              strokeLinecap="round"
            />
            <circle cx="14" cy="14" r="2.5" fill="#00a4b3" />
          </svg>
          <div className="leading-tight truncate">
            <div className="text-sm font-semibold tracking-tight text-white">GT-ADX</div>
            <div className="text-[11px] text-white/75 truncate">Grant Thornton Bharat LLP</div>
          </div>
        </div>

        {/* Center: 4-Step Progress Bar */}
        <nav
          aria-label="Transfer workflow steps"
          className="hidden md:flex items-center gap-1.5"
        >
          {STEPS.map(({ step, label }, index) => {
            const isActive = currentStep === step;
            const isCompleted = step < currentStep;
            const isClickable = step <= maxReachedStep;
            return (
              <div key={step} className="flex items-center gap-1.5">
                <button
                  type="button"
                  disabled={!isClickable}
                  onClick={() => isClickable && onSelectStep(step)}
                  data-testid={`step-nav-${step}`}
                  className={`px-3 py-1.5 rounded-md text-xs font-medium transition-colors flex items-center gap-1.5 ${
                    isActive
                      ? "bg-white text-gt-purpleDark font-semibold"
                      : isCompleted
                        ? "bg-white/10 text-white hover:bg-white/20"
                        : isClickable
                          ? "text-white/85 hover:bg-white/10"
                          : "text-white/45 cursor-not-allowed"
                  }`}
                >
                  {isCompleted && (
                    <Check className="w-3.5 h-3.5 text-gt-teal" strokeWidth={1.75} />
                  )}
                  <span>{label}</span>
                </button>
                {index < STEPS.length - 1 && (
                  <span className="text-white/30 text-xs select-none" aria-hidden="true">
                    /
                  </span>
                )}
              </div>
            );
          })}
        </nav>

        {/* Right: Status Pill + Help */}
        <div className="flex items-center gap-2.5 shrink-0">
          <div
            data-testid="engine-status-pill"
            className="inline-flex items-center gap-1.5 px-2.5 py-1 rounded-full bg-white/10 text-xs font-medium text-white"
          >
            <span
              className={`w-2 h-2 rounded-full ${
                liveHealthy === true
                  ? "bg-gt-teal"
                  : wakingEngine
                    ? "bg-gt-amber animate-pulse"
                    : liveHealthy === false
                      ? "bg-gt-coral"
                      : "bg-gt-amber animate-pulse"
              }`}
            />
            <span>
              {liveHealthy === true
                ? "Ready"
                : wakingEngine
                  ? "Starting engine..."
                  : liveHealthy === false
                    ? "Offline"
                    : "Connecting"}
            </span>
          </div>

          <button
            type="button"
            onClick={() => setHelpOpen(true)}
            data-testid="help-btn"
            className="inline-flex items-center gap-1.5 px-2.5 py-1 rounded-md text-xs font-medium text-white/90 hover:bg-white/10 transition-colors"
          >
            <HelpCircle className="w-4 h-4" strokeWidth={1.5} />
            <span>Help</span>
          </button>
        </div>
      </header>

      {/* Mobile step indicator */}
      <div className="md:hidden bg-gt-purpleDark/95 text-white px-4 py-2 flex items-center gap-1.5 overflow-x-auto border-b border-white/10">
        {STEPS.map(({ step, label }) => {
          const isActive = currentStep === step;
          const isClickable = step <= maxReachedStep;
          return (
            <button
              key={step}
              type="button"
              disabled={!isClickable}
              onClick={() => isClickable && onSelectStep(step)}
              className={`px-2.5 py-1 rounded text-xs whitespace-nowrap ${
                isActive
                  ? "bg-white text-gt-purpleDark font-semibold"
                  : isClickable
                    ? "text-white/85"
                    : "text-white/40"
              }`}
            >
              {label}
            </button>
          );
        })}
      </div>

      {helpOpen && (
        <div
          role="dialog"
          aria-modal="true"
          aria-label="How GT-ADX works"
          data-testid="help-modal"
          className="fixed inset-0 z-50 bg-gt-purpleDark/40 flex items-center justify-center p-4"
        >
          <div className="bg-white border border-gt-border rounded-lg max-w-lg w-full p-6 space-y-4">
            <div className="flex items-center justify-between">
              <h2 className="text-lg font-semibold text-gt-ink">How GT-ADX Works</h2>
              <button
                type="button"
                onClick={() => setHelpOpen(false)}
                aria-label="Close help"
                className="p-1 rounded text-gt-slate hover:text-gt-ink"
              >
                <X className="w-4 h-4" strokeWidth={1.5} />
              </button>
            </div>
            <ol className="space-y-2.5 text-sm text-gt-slate">
              <li>
                <span className="font-semibold text-gt-ink">1. Connect:</span> Upload a spreadsheet
                or connect your live database or cloud app, then choose which tables to transfer.
              </li>
              <li>
                <span className="font-semibold text-gt-ink">2. Match Fields:</span> Review how
                columns line up, combine or adjust fields, and preview 10 actual rows before
                continuing.
              </li>
              <li>
                <span className="font-semibold text-gt-ink">3. Clean &amp; Review:</span> Check
                for duplicate records, add optional plain-English filter rules, and run a final
                safety check.
              </li>
              <li>
                <span className="font-semibold text-gt-ink">4. Transfer &amp; Report:</span> Track
                live progress, fix any paused records in one click, download your cleaned file or
                final report, or undo the transfer safely.
              </li>
            </ol>
            <div className="flex justify-end pt-2">
              <button
                type="button"
                onClick={() => setHelpOpen(false)}
                className="px-4 py-2 rounded-md bg-gt-purple text-white text-sm font-medium hover:bg-gt-purpleDark"
              >
                Got it
              </button>
            </div>
          </div>
        </div>
      )}
    </>
  );
}
