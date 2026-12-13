"use client";

import { useState } from "react";
import { AlertCircle, ChevronDown, ChevronRight } from "lucide-react";

interface FooterErrorBannerProps {
  message: string;
  technicalDetail?: string | null;
  testId?: string;
}

export function splitErrorMessage(err: unknown, fallback: string): {
  summary: string;
  technical: string | null;
} {
  const raw = err instanceof Error ? err.message.trim() : "";
  if (!raw) {
    return { summary: fallback, technical: null };
  }
  const hasTechnicalTrace =
    raw.length > 160 || /\b(HTTP \d{3}|Traceback|Exception|Error:|SELECT|FROM)\b/i.test(raw);
  if (!hasTechnicalTrace) {
    return { summary: raw, technical: null };
  }
  const firstSentence = raw.split(/\n+/)[0]?.slice(0, 150).trim() || fallback;
  return {
    summary: firstSentence.length < raw.length ? `${firstSentence}...` : firstSentence,
    technical: raw,
  };
}

export function FooterErrorBanner({
  message,
  technicalDetail,
  testId,
}: FooterErrorBannerProps) {
  const [showDetails, setShowDetails] = useState(false);

  return (
    <div
      role="alert"
      data-testid={testId}
      className="w-full border border-gt-coral/60 bg-red-50/95 rounded-md px-3.5 py-2.5 text-xs text-gt-ink space-y-1.5 shadow-sm"
    >
      <div className="flex items-start justify-between gap-2">
        <div className="flex items-start gap-2 min-w-0">
          <AlertCircle className="w-4 h-4 text-gt-coral shrink-0 mt-0.5" strokeWidth={1.75} />
          <span className="font-medium text-gt-ink break-words">{message}</span>
        </div>
        {technicalDetail && technicalDetail !== message && (
          <button
            type="button"
            onClick={() => setShowDetails((v) => !v)}
            data-testid={testId ? `${testId}-tech-toggle` : undefined}
            className="inline-flex items-center gap-1 text-[11px] font-medium text-gt-slate hover:text-gt-ink shrink-0"
          >
            {showDetails ? (
              <ChevronDown className="w-3.5 h-3.5" strokeWidth={1.5} />
            ) : (
              <ChevronRight className="w-3.5 h-3.5" strokeWidth={1.5} />
            )}
            <span>Show technical details</span>
          </button>
        )}
      </div>
      {showDetails && technicalDetail && (
        <pre
          data-testid={testId ? `${testId}-tech-detail` : undefined}
          className="p-2 rounded bg-white border border-gt-coral/30 font-mono text-[11px] text-gt-slate overflow-x-auto whitespace-pre-wrap"
        >
          {technicalDetail}
        </pre>
      )}
    </div>
  );
}
