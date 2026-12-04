"use client";

import { useEffect, useState } from "react";
import { AlertTriangle, Eye, RefreshCw, ShieldCheck } from "lucide-react";
import {
  EditableFieldMapping,
  MappingPreviewResponse,
  StudioTransport,
} from "@/types/studio";

interface XRayPreviewTabProps {
  transport: StudioTransport;
  sourceConnId: string;
  targetConnId: string;
  sourceEntity: string;
  targetEntity: string;
  fieldMappings: EditableFieldMapping[];
}

export function XRayPreviewTab({
  transport,
  sourceConnId,
  targetConnId,
  sourceEntity,
  targetEntity,
  fieldMappings,
}: XRayPreviewTabProps) {
  const [redactPii, setRedactPii] = useState(true);
  const [preview, setPreview] = useState<MappingPreviewResponse | null>(null);
  const [loading, setLoading] = useState(false);
  const [errorMsg, setErrorMsg] = useState<string | null>(null);

  const runPreview = async () => {
    setLoading(true);
    setErrorMsg(null);
    try {
      const res = await transport.previewMapping({
        source_conn_id: sourceConnId,
        target_conn_id: targetConnId,
        entity_mapping: {
          source_entity: sourceEntity,
          target_entity: targetEntity,
          field_mappings: fieldMappings,
          match_keys: [],
          fuzzy_match_fields: [],
          numeric_reconcile_fields: [],
        },
        redact_pii: redactPii,
      });
      setPreview(res);
    } catch (err) {
      setErrorMsg(err instanceof Error ? err.message : String(err));
    } finally {
      setLoading(false);
    }
  };

  useEffect(() => {
    void runPreview();
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [sourceConnId, targetConnId, sourceEntity, targetEntity, redactPii, fieldMappings]);

  const targetCols = fieldMappings.map((f) => f.target_field);
  const sourceCols = Array.from(
    new Set(
      fieldMappings.flatMap((f) =>
        f.source_fields && f.source_fields.length > 0
          ? f.source_fields
          : f.source_field
            ? [f.source_field]
            : []
      )
    )
  );

  return (
    <div className="space-y-3" data-testid="xray-preview-tab">
      <div className="flex flex-wrap items-center justify-between gap-2 bg-gt-canvas border border-gt-border rounded-lg p-2.5 text-xs">
        <div className="flex items-center gap-2 font-medium text-gt-ink">
          <Eye className="w-3.5 h-3.5 text-gt-teal" strokeWidth={1.5} />
          <span>10-Row Live DuckDB X-Ray Preview</span>
          <span className="font-mono text-[10px] px-2 py-0.5 rounded bg-white border border-gt-border text-gt-slate">
            0 LLM Runtime Tokens
          </span>
        </div>

        <div className="flex items-center gap-3">
          <label className="inline-flex items-center gap-1.5 text-[11px] text-gt-slate cursor-pointer">
            <input
              type="checkbox"
              checked={redactPii}
              onChange={(e) => setRedactPii(e.target.checked)}
            />
            <ShieldCheck className="w-3.5 h-3.5 text-gt-teal" strokeWidth={1.5} />
            <span>Mask Sensitive PII</span>
          </label>
          <button
            type="button"
            onClick={() => void runPreview()}
            disabled={loading}
            data-testid="xray-refresh-btn"
            className="px-2.5 py-1 rounded border border-gt-purple text-gt-purple bg-white hover:bg-purple-50 text-[11px] font-semibold inline-flex items-center gap-1"
          >
            <RefreshCw className={`w-3 h-3 ${loading ? "animate-spin" : ""}`} strokeWidth={1.5} />
            <span>Refresh X-Ray</span>
          </button>
        </div>
      </div>

      {preview && (
        <div className="flex items-center gap-3 text-[11px]">
          <span className="px-2 py-0.5 rounded bg-white border border-gt-border font-mono">
            Rows Evaluated: {preview.rows.length}
          </span>
          <span className="px-2 py-0.5 rounded bg-amber-50 border border-gt-amber text-amber-800 font-mono">
            Warnings: {preview.warning_count}
          </span>
          <span className="px-2 py-0.5 rounded bg-red-50 border border-gt-coral text-gt-coral font-mono">
            Validation Errors: {preview.error_count}
          </span>
        </div>
      )}

      {errorMsg && (
        <div className="p-2.5 rounded border border-gt-coral bg-red-50 text-xs text-gt-ink flex items-center gap-2">
          <AlertTriangle className="w-4 h-4 text-gt-coral shrink-0" strokeWidth={1.5} />
          <span>{errorMsg}</span>
        </div>
      )}

      <div className="border border-gt-border rounded-lg overflow-x-auto bg-white" data-testid="xray-table">
        <table className="w-full text-left border-collapse text-[11px]">
          <thead>
            <tr className="bg-gt-canvas border-b border-gt-border font-mono text-[10px] text-gt-slate">
              <th className="px-2 py-1.5 border-r border-gt-border">#</th>
              {sourceCols.map((sc) => (
                <th key={`src-${sc}`} className="px-2 py-1.5 border-r border-gt-border">
                  SRC: {sc}
                </th>
              ))}
              {targetCols.map((tc, tIdx) => (
                <th
                  key={`tgt-${tIdx}-${tc}`}
                  className="px-2 py-1.5 border-r border-gt-border text-gt-purple"
                >
                  TGT: {tc}
                </th>
              ))}
            </tr>
          </thead>
          <tbody className="divide-y divide-gt-border/70">
            {(preview?.rows ?? []).map((row) => (
              <tr key={row.row_index} className="hover:bg-gt-canvas/50">
                <td className="px-2 py-1.5 font-mono text-gt-slate border-r border-gt-border">
                  {row.row_index}
                </td>
                {sourceCols.map((sc) => (
                  <td key={`sval-${row.row_index}-${sc}`} className="px-2 py-1.5 font-mono border-r border-gt-border">
                    {row.source_row[sc] == null ? (
                      <span className="text-gray-400">NULL</span>
                    ) : (
                      String(row.source_row[sc])
                    )}
                  </td>
                ))}
                {targetCols.map((tc, tIdx) => {
                  const cellWarns = row.cell_warnings[tc] ?? [];
                  const hasErr = cellWarns.some((w) => w.severity === "error");
                  const hasWarn = cellWarns.some((w) => w.severity === "warning");
                  return (
                    <td
                      key={`tval-${row.row_index}-${tIdx}-${tc}`}
                      title={cellWarns.map((w) => w.message).join("; ")}
                      className={`px-2 py-1.5 font-mono border-r border-gt-border ${
                        hasErr
                          ? "bg-red-50 text-gt-coral font-semibold"
                          : hasWarn
                            ? "bg-amber-50 text-amber-800 font-semibold"
                            : "text-gt-ink"
                      }`}
                    >
                      <div>
                        {row.target_row[tc] == null ? (
                          <span className="italic opacity-70">NULL</span>
                        ) : (
                          String(row.target_row[tc])
                        )}
                      </div>
                      {cellWarns.length > 0 && (
                        <div className="text-[9px] font-sans leading-tight mt-0.5">
                          {cellWarns[0].code}
                        </div>
                      )}
                    </td>
                  );
                })}
              </tr>
            ))}
            {(!preview || preview.rows.length === 0) && (
              <tr>
                <td colSpan={1 + sourceCols.length + targetCols.length} className="px-3 py-4 text-center text-gt-slate">
                  No sample rows available for this source entity. Upload a file or register sample source data first.
                </td>
              </tr>
            )}
          </tbody>
        </table>
      </div>
    </div>
  );
}
