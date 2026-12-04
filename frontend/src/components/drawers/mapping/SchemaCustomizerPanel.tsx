"use client";

import { useState } from "react";
import { Code2, Database, Layers, Plus } from "lucide-react";
import { AddFieldResponse, EntitySchema, StudioTransport } from "@/types/studio";

interface SchemaCustomizerPanelProps {
  transport: StudioTransport;
  sourceConnId: string;
  targetConnId: string;
  sourceEntity: EntitySchema | null;
  targetEntity: EntitySchema | null;
  runId: string;
  onSchemaUpdated: () => Promise<void>;
}

const FIELD_TYPES = [
  "string",
  "int64",
  "float64",
  "boolean",
  "timestamp_utc",
  "date",
  "json",
];

export function SchemaCustomizerPanel({
  transport,
  sourceConnId,
  targetConnId,
  sourceEntity,
  targetEntity,
  runId,
  onSchemaUpdated,
}: SchemaCustomizerPanelProps) {
  const [side, setSide] = useState<"target" | "source">("target");
  const [fieldName, setFieldName] = useState("Cost_Center__c");
  const [fieldType, setFieldType] = useState("string");
  const [nullable, setNullable] = useState(true);
  const [defaultValue, setDefaultValue] = useState("");
  const [isPrimaryKey, setIsPrimaryKey] = useState(false);
  const [isExternalId, setIsExternalId] = useState(false);
  const [isAutoNumber, setIsAutoNumber] = useState(false);

  const [virtualObjName, setVirtualObjName] = useState("Virtual_Ledger__c");
  const [virtualPk, setVirtualPk] = useState("Id");

  const [snippets, setSnippets] = useState<AddFieldResponse | null>(null);
  const [statusMsg, setStatusMsg] = useState<string | null>(null);
  const [busy, setBusy] = useState(false);

  const activeConnId = side === "target" ? targetConnId : sourceConnId;
  const activeEntity = side === "target" ? targetEntity : sourceEntity;

  const handleAddField = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!activeEntity || !fieldName.trim()) return;
    setBusy(true);
    setStatusMsg(null);
    try {
      const res = await transport.addEntityField(activeConnId, activeEntity.name, {
        name: fieldName.trim(),
        field_type: fieldType,
        nullable,
        default_value: defaultValue.trim() ? defaultValue.trim() : null,
        is_primary_key: isPrimaryKey,
        is_external_id: isExternalId,
        is_auto_number: isAutoNumber,
        run_id: runId || null,
      });
      setSnippets(res);
      setStatusMsg(
        `Added field '${fieldName.trim()}' to ${activeConnId}.${activeEntity.name}.`
      );
      await onSchemaUpdated();
    } catch (err) {
      setStatusMsg(err instanceof Error ? err.message : String(err));
    } finally {
      setBusy(false);
    }
  };

  const handleAddVirtualObject = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!virtualObjName.trim()) return;
    setBusy(true);
    setStatusMsg(null);
    try {
      const created = await transport.addVirtualEntity(activeConnId, {
        name: virtualObjName.trim(),
        primary_key: virtualPk.trim() || "Id",
      });
      setStatusMsg(`Added virtual object '${created.name}' to ${activeConnId}.`);
      await onSchemaUpdated();
    } catch (err) {
      setStatusMsg(err instanceof Error ? err.message : String(err));
    } finally {
      setBusy(false);
    }
  };

  return (
    <div className="space-y-4" data-testid="schema-customizer-panel">
      {/* Side selector */}
      <div className="flex items-center justify-between bg-gt-canvas border border-gt-border rounded-lg p-2.5 text-xs">
        <div className="flex items-center gap-2 text-gt-ink font-medium">
          <Database className="w-3.5 h-3.5 text-gt-purple" strokeWidth={1.5} />
          <span>
            Target Schema: <span className="font-mono">{activeConnId}</span> /{" "}
            <span className="font-mono text-gt-purple">
              {activeEntity?.name ?? "None selected"}
            </span>
          </span>
        </div>
        <div className="flex items-center gap-1 bg-white border border-gt-border rounded p-0.5">
          <button
            type="button"
            onClick={() => setSide("source")}
            className={`px-2 py-0.5 rounded text-[11px] font-medium ${
              side === "source" ? "bg-gt-purple text-white" : "text-gt-slate"
            }`}
          >
            Source IR
          </button>
          <button
            type="button"
            onClick={() => setSide("target")}
            className={`px-2 py-0.5 rounded text-[11px] font-medium ${
              side === "target" ? "bg-gt-purple text-white" : "text-gt-slate"
            }`}
          >
            Target IR
          </button>
        </div>
      </div>

      {/* + Add Field Form */}
      <form
        onSubmit={handleAddField}
        data-testid="add-field-form"
        className="border border-gt-border rounded-lg p-3.5 space-y-3 bg-white text-xs"
      >
        <div className="font-semibold text-gt-ink flex items-center gap-1.5">
          <Plus className="w-3.5 h-3.5 text-gt-teal" strokeWidth={1.5} />
          <span>Add Missing Field to {activeEntity?.name ?? "Entity"}</span>
        </div>

        <div className="grid grid-cols-3 gap-2.5">
          <div>
            <label className="block text-[11px] text-gt-slate mb-1">Field Name</label>
            <input
              value={fieldName}
              onChange={(e) => setFieldName(e.target.value)}
              data-testid="custom-field-name-input"
              required
              className="w-full border border-gt-border rounded px-2 py-1 font-mono text-xs"
            />
          </div>
          <div>
            <label className="block text-[11px] text-gt-slate mb-1">Canonical Type</label>
            <select
              value={fieldType}
              onChange={(e) => setFieldType(e.target.value)}
              className="w-full border border-gt-border rounded px-2 py-1 text-xs bg-white"
            >
              {FIELD_TYPES.map((ft) => (
                <option key={ft} value={ft}>
                  {ft}
                </option>
              ))}
            </select>
          </div>
          <div>
            <label className="block text-[11px] text-gt-slate mb-1">Default Value</label>
            <input
              value={defaultValue}
              onChange={(e) => setDefaultValue(e.target.value)}
              placeholder="Optional constant"
              className="w-full border border-gt-border rounded px-2 py-1 font-mono text-xs"
            />
          </div>
        </div>

        <div className="flex flex-wrap items-center justify-between gap-2 pt-1 text-[11px] text-gt-slate">
          <div className="flex flex-wrap items-center gap-3">
            <label className="inline-flex items-center gap-1.5 cursor-pointer">
              <input
                type="checkbox"
                checked={nullable}
                onChange={(e) => setNullable(e.target.checked)}
              />
              <span>Nullable</span>
            </label>
            <label className="inline-flex items-center gap-1.5 cursor-pointer">
              <input
                type="checkbox"
                checked={isExternalId}
                onChange={(e) => setIsExternalId(e.target.checked)}
              />
              <span>External ID</span>
            </label>
            <label className="inline-flex items-center gap-1.5 cursor-pointer">
              <input
                type="checkbox"
                checked={isPrimaryKey}
                onChange={(e) => setIsPrimaryKey(e.target.checked)}
              />
              <span>Primary Key</span>
            </label>
            <label className="inline-flex items-center gap-1.5 cursor-pointer">
              <input
                type="checkbox"
                checked={isAutoNumber}
                onChange={(e) => setIsAutoNumber(e.target.checked)}
              />
              <span>Auto-Number</span>
            </label>
          </div>

          <button
            type="submit"
            disabled={busy || !activeEntity}
            data-testid="add-field-btn"
            className="px-3 py-1.5 rounded bg-gt-purple hover:bg-gt-purpleDark text-white font-semibold text-xs disabled:opacity-50"
          >
            + Add Field
          </button>
        </div>
      </form>

      {/* DDL + Salesforce Metadata XML Snippet Output */}
      {snippets && (
        <div className="border border-gt-border rounded-lg p-3.5 bg-gt-canvas/60 space-y-2.5 text-xs">
          <div className="font-semibold text-gt-ink flex items-center gap-1.5">
            <Code2 className="w-3.5 h-3.5 text-gt-purple" strokeWidth={1.5} />
            <span>Generated Target Provisioning Snippets</span>
          </div>
          <div>
            <div className="text-[10px] font-mono uppercase text-gt-slate mb-1">
              ANSI / PostgreSQL DDL
            </div>
            <pre
              data-testid="ddl-snippet-box"
              className="p-2 rounded bg-white border border-gt-border font-mono text-[11px] overflow-x-auto text-gt-purpleDark"
            >
              {snippets.sql_ddl}
            </pre>
          </div>
          <div>
            <div className="text-[10px] font-mono uppercase text-gt-slate mb-1">
              Salesforce CustomField Metadata XML
            </div>
            <pre
              data-testid="sf-xml-snippet-box"
              className="p-2 rounded bg-white border border-gt-border font-mono text-[11px] overflow-x-auto text-gt-ink"
            >
              {snippets.salesforce_xml}
            </pre>
          </div>
        </div>
      )}

      {/* + Add Virtual Object Form */}
      <form
        onSubmit={handleAddVirtualObject}
        className="border border-gt-border rounded-lg p-3.5 space-y-2.5 bg-white text-xs"
      >
        <div className="font-semibold text-gt-ink flex items-center gap-1.5">
          <Layers className="w-3.5 h-3.5 text-gt-purpleBright" strokeWidth={1.5} />
          <span>Add Virtual Object to {activeConnId}</span>
        </div>
        <div className="grid grid-cols-3 gap-2.5 items-end">
          <div>
            <label className="block text-[11px] text-gt-slate mb-1">Object Name</label>
            <input
              value={virtualObjName}
              onChange={(e) => setVirtualObjName(e.target.value)}
              data-testid="virtual-entity-name-input"
              className="w-full border border-gt-border rounded px-2 py-1 font-mono text-xs"
            />
          </div>
          <div>
            <label className="block text-[11px] text-gt-slate mb-1">Primary Key</label>
            <input
              value={virtualPk}
              onChange={(e) => setVirtualPk(e.target.value)}
              className="w-full border border-gt-border rounded px-2 py-1 font-mono text-xs"
            />
          </div>
          <button
            type="submit"
            disabled={busy}
            data-testid="add-virtual-entity-btn"
            className="px-3 py-1.5 rounded border border-gt-purple text-gt-purple hover:bg-gt-canvas font-semibold"
          >
            + Add Virtual Object
          </button>
        </div>
      </form>

      {statusMsg && (
        <div className="p-2.5 rounded border border-gt-border bg-gt-canvas text-[11px] text-gt-ink">
          {statusMsg}
        </div>
      )}
    </div>
  );
}
