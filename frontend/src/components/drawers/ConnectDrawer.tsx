"use client";

import { useEffect, useState } from "react";
import {
  ChevronLeft,
  ChevronRight,
  Database,
  ExternalLink,
  KeyRound,
  Plus,
  Search,
  ShieldCheck,
} from "lucide-react";
import { DrawerShell } from "@/components/drawers/DrawerShell";
import {
  ConnectionSummary,
  EntityListItem,
  EntitySchema,
  RegisterConnectionInput,
  StudioTransport,
} from "@/types/studio";

interface ConnectDrawerProps {
  transport: StudioTransport;
  connections: ConnectionSummary[];
  onConnectionAdded: (conn: ConnectionSummary) => void;
  onClose: () => void;
}

export function ConnectDrawer({
  transport,
  connections,
  onConnectionAdded,
  onClose,
}: ConnectDrawerProps) {
  const [selectedConnId, setSelectedConnId] = useState<string>(
    connections[0]?.conn_id ?? ""
  );

  useEffect(() => {
    if (connections.length === 0) {
      setSelectedConnId("");
    } else if (!connections.some((c) => c.conn_id === selectedConnId)) {
      setSelectedConnId(connections[0].conn_id);
    }
  }, [connections, selectedConnId]);
  const [search, setSearch] = useState("");
  const [offset, setOffset] = useState(0);
  const limit = 25;
  const [totalEntities, setTotalEntities] = useState(0);
  const [entities, setEntities] = useState<EntityListItem[]>([]);
  const [selectedEntity, setSelectedEntity] = useState<EntitySchema | null>(null);
  const [statusMsg, setStatusMsg] = useState<string | null>(null);

  // Onboarding form state
  const [connId, setConnId] = useState("custom_endpoint");
  const [protocol, setProtocol] = useState<RegisterConnectionInput["protocol"]>("openapi3");
  const [endpointUrl, setEndpointUrl] = useState("https://api.enterprise.example.com");
  const [apiVersion, setApiVersion] = useState("v61.0");
  const [profileTemplate, setProfileTemplate] = useState("salesforce_composite_graph");
  const [authMode, setAuthMode] = useState<"oauth_pkce" | "api_key" | "db_uri">("oauth_pkce");
  const [secretValue, setSecretValue] = useState("");
  const [allowPrivate, setAllowPrivate] = useState(false);
  const [pkceUrl, setPkceUrl] = useState<string | null>(null);
  const [rawSpecText, setRawSpecText] = useState("");

  useEffect(() => {
    let active = true;
    if (!selectedConnId) {
      setEntities([]);
      setTotalEntities(0);
      return;
    }
    void transport
      .listEntities(selectedConnId, { search, limit, offset })
      .then((res) => {
        if (!active) return;
        setTotalEntities(res.total);
        setEntities(res.entities);
      })
      .catch(() => {
        if (!active) return;
        setEntities([]);
        setTotalEntities(0);
      });
    return () => {
      active = false;
    };
  }, [transport, selectedConnId, search, offset]);

  const inspectEntity = async (name: string) => {
    const schema = await transport.getEntityDetail(selectedConnId, name);
    setSelectedEntity(schema);
  };

  const handleOnboard = async (e: React.FormEvent) => {
    e.preventDefault();
    setStatusMsg(null);
    setPkceUrl(null);
    try {
      const profileName = `${connId}_cred`;
      if (authMode === "oauth_pkce") {
        const pkce = await transport.startPkce({
          profile_name: profileName,
          auth_url: `${endpointUrl.replace(/\/+$/, "")}/oauth2/authorize`,
          token_url: `${endpointUrl.replace(/\/+$/, "")}/oauth2/token`,
          client_id: "gtadx-studio-client",
          redirect_uri: "http://localhost:3000/oauth/callback",
          scopes: ["api", "refresh_token"],
        });
        setPkceUrl(pkce.authorization_url);
      } else if (secretValue.trim()) {
        await transport.registerStaticAuth({
          profile_name: profileName,
          auth_type: authMode === "db_uri" ? "db_uri" : "api_key",
          api_key: authMode === "api_key" ? secretValue.trim() : undefined,
          db_uri: authMode === "db_uri" ? secretValue.trim() : undefined,
        });
      }

      const created = await transport.registerConnection({
        conn_id: connId,
        protocol,
        endpoint_url: endpointUrl,
        auth_profile: profileName,
        profile_template: protocol === "yaml_profile" ? profileTemplate : undefined,
        api_version: apiVersion,
        allow_private_network: allowPrivate,
        sdl_text: protocol === "graphql" && rawSpecText ? rawSpecText : undefined,
        yaml_spec_text: protocol === "yaml_spec" && rawSpecText ? rawSpecText : undefined,
      });
      onConnectionAdded(created);
      setSelectedConnId(created.conn_id);
      setStatusMsg(`Registered '${created.conn_id}' (${created.protocol}) via SSRF guard.`);
    } catch (err) {
      setStatusMsg(err instanceof Error ? err.message : String(err));
    }
  };

  return (
    <DrawerShell
      stageNum="01"
      title="Universal Connection & Live Discovery"
      subtitle="Self-service onboarding for SQL, OpenAPI, OData V4, GraphQL, MCP, or Undocumented JSON/YAML"
      onClose={onClose}
      wide
    >
      {/* Active Connections & Paginated 800+ Entity Browser */}
      <section className="space-y-3">
        <div className="flex items-center justify-between gap-2">
          <h3 className="text-xs font-semibold uppercase tracking-wider text-gt-slate">
            Registered Connections ({connections.length})
          </h3>
          <div className="flex items-center gap-1.5">
            {connections.map((c) => (
              <button
                key={c.conn_id}
                type="button"
                onClick={() => {
                  setSelectedConnId(c.conn_id);
                  setOffset(0);
                  setSelectedEntity(null);
                }}
                className={`px-2.5 py-1 rounded text-xs font-mono border transition-colors ${
                  selectedConnId === c.conn_id
                    ? "bg-gt-purple text-white border-gt-purple"
                    : "bg-gt-canvas text-gt-ink border-gt-border hover:border-gt-purple"
                }`}
              >
                {c.conn_id}
              </button>
            ))}
          </div>
        </div>

        <div className="border border-gt-border rounded-lg overflow-hidden">
          <div className="p-2.5 bg-gt-canvas border-b border-gt-border flex items-center justify-between gap-2">
            <div className="flex items-center gap-2 flex-1 bg-white border border-gt-border rounded px-2.5 py-1">
              <Search className="w-3.5 h-3.5 text-gt-slate" strokeWidth={1.5} />
              <input
                value={search}
                onChange={(e) => {
                  setSearch(e.target.value);
                  setOffset(0);
                }}
                data-testid="entity-search-input"
                placeholder="Search 850+ discovered entities (e.g. Department, Ledger, Account)..."
                className="w-full text-xs focus:outline-none"
              />
            </div>
            <div className="flex items-center gap-2 text-[11px] font-mono text-gt-slate">
              <span>
                {totalEntities === 0 ? 0 : offset + 1}-
                {Math.min(offset + limit, totalEntities)} of {totalEntities}
              </span>
              <button
                type="button"
                disabled={offset === 0}
                onClick={() => setOffset(Math.max(0, offset - limit))}
                className="p-1 rounded border border-gt-border bg-white disabled:opacity-40"
                aria-label="Previous entity page"
              >
                <ChevronLeft className="w-3.5 h-3.5" strokeWidth={1.5} />
              </button>
              <button
                type="button"
                disabled={offset + limit >= totalEntities}
                onClick={() => setOffset(offset + limit)}
                className="p-1 rounded border border-gt-border bg-white disabled:opacity-40"
                aria-label="Next entity page"
              >
                <ChevronRight className="w-3.5 h-3.5" strokeWidth={1.5} />
              </button>
            </div>
          </div>

          <div className="max-h-52 overflow-y-auto divide-y divide-gt-border/70">
            {entities.map((ent) => (
              <button
                key={ent.name}
                type="button"
                onClick={() => void inspectEntity(ent.name)}
                className="w-full px-3 py-2 text-left hover:bg-gt-canvas flex items-center justify-between text-xs"
              >
                <div className="flex items-center gap-2 font-mono font-medium text-gt-ink">
                  <Database className="w-3.5 h-3.5 text-gt-teal" strokeWidth={1.5} />
                  <span>{ent.name}</span>
                </div>
                <div className="flex items-center gap-3 text-[11px] font-mono text-gt-slate">
                  <span>PK: {ent.primary_key}</span>
                  <span>{ent.field_count} fields</span>
                  <span>{ent.fk_count} FKs</span>
                </div>
              </button>
            ))}
          </div>
        </div>

        {selectedEntity && (
          <div className="border border-gt-border rounded-lg p-3 bg-gt-canvas/50">
            <div className="flex items-center justify-between text-xs font-semibold text-gt-ink">
              <span className="font-mono">{selectedEntity.name} — Canonical Schema IR</span>
              <span className="text-[11px] text-gt-slate">
                {selectedEntity.foreign_keys.length} FK edge(s)
              </span>
            </div>
            <div className="mt-2 grid grid-cols-2 gap-1.5 max-h-36 overflow-y-auto">
              {selectedEntity.fields.map((f) => (
                <div
                  key={f.name}
                  className="bg-white border border-gt-border rounded px-2 py-1 text-[11px] flex items-center justify-between gap-1"
                >
                  <span className="font-mono truncate text-gt-ink">{f.name}</span>
                  <span className="font-mono text-[10px] text-gt-purple shrink-0">
                    {f.field_type}
                    {f.is_auto_number ? " [AUTO]" : ""}
                  </span>
                </div>
              ))}
            </div>
          </div>
        )}
      </section>

      {/* Self-Service Endpoint Onboarding */}
      <section className="border border-gt-border rounded-lg p-4 space-y-3">
        <div className="flex items-center justify-between">
          <h3 className="text-xs font-semibold uppercase tracking-wider text-gt-slate flex items-center gap-1.5">
            <Plus className="w-3.5 h-3.5 text-gt-purple" strokeWidth={1.5} />
            <span>Onboard Any Endpoint (Zero Vendor Hardcoding)</span>
          </h3>
          <span className="text-[11px] font-mono text-gt-teal flex items-center gap-1">
            <ShieldCheck className="w-3.5 h-3.5" strokeWidth={1.5} />
            SSRF Enforced
          </span>
        </div>

        <form onSubmit={handleOnboard} className="space-y-3 text-xs">
          <div className="grid grid-cols-2 gap-3">
            <div>
              <label className="block text-[11px] font-medium text-gt-slate mb-1">
                Connection ID
              </label>
              <input
                value={connId}
                onChange={(e) => setConnId(e.target.value)}
                required
                className="w-full border border-gt-border rounded px-2.5 py-1.5 font-mono text-xs"
              />
            </div>
            <div>
              <label className="block text-[11px] font-medium text-gt-slate mb-1">
                Protocol Driver
              </label>
              <select
                value={protocol}
                onChange={(e) => setProtocol(e.target.value as RegisterConnectionInput["protocol"])}
                className="w-full border border-gt-border rounded px-2.5 py-1.5 text-xs bg-white"
              >
                <option value="openapi3">OpenAPI 3.x / REST</option>
                <option value="odata">SAP / Dynamics OData V4</option>
                <option value="graphql">GraphQL (__schema / SDL)</option>
                <option value="sql">SQL Database (INFORMATION_SCHEMA)</option>
                <option value="yaml_profile">Enterprise Profile (SF Bulk 2.0 / Graph)</option>
                <option value="yaml_spec">Undocumented JSON / YAML Spec</option>
              </select>
            </div>
          </div>

          <div className="grid grid-cols-3 gap-3">
            <div className="col-span-2">
              <label className="block text-[11px] font-medium text-gt-slate mb-1">
                Instance / Endpoint URL or DB URI
              </label>
              <input
                value={endpointUrl}
                onChange={(e) => setEndpointUrl(e.target.value)}
                required
                className="w-full border border-gt-border rounded px-2.5 py-1.5 font-mono text-xs"
              />
            </div>
            <div>
              <label className="block text-[11px] font-medium text-gt-slate mb-1">
                API Version
              </label>
              <input
                value={apiVersion}
                onChange={(e) => setApiVersion(e.target.value)}
                className="w-full border border-gt-border rounded px-2.5 py-1.5 font-mono text-xs"
              />
            </div>
          </div>

          {protocol === "yaml_profile" && (
            <div>
              <label className="block text-[11px] font-medium text-gt-slate mb-1">
                Enterprise Profile Template
              </label>
              <select
                value={profileTemplate}
                onChange={(e) => setProfileTemplate(e.target.value)}
                className="w-full border border-gt-border rounded px-2.5 py-1.5 text-xs bg-white"
              >
                <option value="salesforce_composite_graph">salesforce_composite_graph</option>
                <option value="salesforce_bulk_v2">salesforce_bulk_v2</option>
                <option value="sap_s4hana_odata_v4">sap_s4hana_odata_v4</option>
              </select>
            </div>
          )}

          {(protocol === "graphql" || protocol === "yaml_spec") && (
            <div>
              <label className="block text-[11px] font-medium text-gt-slate mb-1">
                {protocol === "graphql" ? "Optional SDL Fallback" : "Declarative YAML Adapter Spec"}
              </label>
              <textarea
                rows={3}
                value={rawSpecText}
                onChange={(e) => setRawSpecText(e.target.value)}
                placeholder="Paste SDL or declarative YAML spec..."
                className="w-full border border-gt-border rounded px-2.5 py-1.5 font-mono text-[11px]"
              />
            </div>
          )}

          <div className="grid grid-cols-2 gap-3 items-end">
            <div>
              <label className="block text-[11px] font-medium text-gt-slate mb-1">
                Auth Modality (Vaulted in Broker)
              </label>
              <select
                value={authMode}
                onChange={(e) =>
                  setAuthMode(e.target.value as "oauth_pkce" | "api_key" | "db_uri")
                }
                className="w-full border border-gt-border rounded px-2.5 py-1.5 text-xs bg-white"
              >
                <option value="oauth_pkce">OAuth 2.1 Browser PKCE Consent</option>
                <option value="api_key">API Key / Bearer Token</option>
                <option value="db_uri">Database URI Credential</option>
              </select>
            </div>

            {authMode !== "oauth_pkce" ? (
              <div>
                <label className="block text-[11px] font-medium text-gt-slate mb-1">
                  Secret Value (Masked)
                </label>
                <input
                  type="password"
                  value={secretValue}
                  onChange={(e) => setSecretValue(e.target.value)}
                  placeholder="Stored encrypted via SecretVault"
                  className="w-full border border-gt-border rounded px-2.5 py-1.5 font-mono text-xs"
                />
              </div>
            ) : (
              <div className="text-[11px] text-gt-slate flex items-center gap-1.5 pb-1.5">
                <KeyRound className="w-3.5 h-3.5 text-gt-purple" strokeWidth={1.5} />
                <span>Generates stateful S256 PKCE URL</span>
              </div>
            )}
          </div>

          <div className="flex items-center justify-between pt-1">
            <label className="inline-flex items-center gap-2 text-[11px] text-gt-slate cursor-pointer">
              <input
                type="checkbox"
                checked={allowPrivate}
                onChange={(e) => setAllowPrivate(e.target.checked)}
              />
              <span>Allow private/loopback network (--allow-private-network)</span>
            </label>

            <button
              type="submit"
              className="px-3 py-1.5 rounded-md bg-gt-purple hover:bg-gt-purpleDark text-white font-semibold"
            >
              Connect & Introspect
            </button>
          </div>
        </form>

        {pkceUrl && (
          <div className="p-2.5 rounded bg-gt-canvas border border-gt-border text-[11px]">
            <div className="font-semibold text-gt-ink flex items-center gap-1.5">
              <ExternalLink className="w-3.5 h-3.5 text-gt-teal" strokeWidth={1.5} />
              <span>OAuth 2.1 PKCE Consent Session Ready</span>
            </div>
            <div className="font-mono text-gt-purple break-all mt-1">{pkceUrl}</div>
          </div>
        )}

        {statusMsg && (
          <div className="p-2 rounded bg-gt-canvas border border-gt-border text-xs font-mono text-gt-ink">
            {statusMsg}
          </div>
        )}
      </section>
    </DrawerShell>
  );
}
