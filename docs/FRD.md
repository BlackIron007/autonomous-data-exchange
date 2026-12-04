# Functional Requirements Document (FRD) — GT-ADX

**Product Name:** GT-ADX (Autonomous Data Exchange)
**Document Version:** 1.4 (Milestone 4 Complete — File Upload Connector, Schema Customizer, Manual Mapping Studio & Swappable LLM Engine)
**Prior Snapshots:** [FRD_v1.0.md](frd_history/FRD_v1.0.md), [FRD_v1.1.md](frd_history/FRD_v1.1.md), [FRD_v1.2.md](frd_history/FRD_v1.2.md), [FRD_v1.3.md](frd_history/FRD_v1.3.md)
**Practice Area:** Enterprise Applications & Transformation Consulting
**Classification:** Internal Product IP / Client Delivery Accelerator

### Version Changelog
* **v1.4 (2026-12-04 — Milestone 4 Completion):** Added Universal Swappable Metadata-Only LLM Provider (`UniversalLLMClient` supporting OpenRouter defaulting to `meta-llama/llama-3-8b-instruct` via `env://OPENROUTER_API_KEY`, OpenAI, Anthropic, Gemini, local Ollama/vLLM, and offline `DeterministicMetadataMapper` fallback) with `SecretReferenceResolver` (`env://`, `vault://`, extensible `aws-sm://`/`azure-kv://`/`gcp-sm://` hooks), `GTADX_ALLOW_UI_SECRET_INPUT` policy guard (default `false` in `GTADX_ENV=production`, returning `HTTP 403`), SSRF validation, `python-dotenv` `.env` loading, and `GET/POST /settings/llm` + `/test`. Added Device `FileUploadConnector` (`.xlsx`, `.xlsm`, `.xls`, `.csv`, `.tsv`, `.parquet`) with ZDR ephemeral DuckDB staging (`openpyxl` `read_only=True` + `xlrd`), header-row/footer-skip offsets, leading-zero preservation (`FieldType.STRING`), formula-error coercion, duplicate-header disambiguation, cross-sheet FK inference, incremental watermark filtering, and `POST /connections/upload`. Added Schema Customizer (`_custom_schema_overlays`, `POST /connections/{id}/entities` & `/fields`, ANSI DDL & XML-escaped Salesforce `<CustomField>` snippet export, Gate 1 SHA-256 invalidation) and Interactive Manual Mapping Studio (`direct`, `merge`, `split`, `constant`, `picklist` fallback, DuckDB scalar SQL guardrails, `PUT /mappings/{id}`, 50-step Undo/Redo, JSON export/import, and 10-Row Live X-Ray Data Preview via `POST /mappings/preview`) with symmetric `Live Engine` and `Interactive Client Sandbox` UI parity.
* **v1.3 (2026-12-02 — Milestone 3B Completion):** Built the Grant Thornton Bharat LLP branded **Spatial Data Architecture Studio** (`frontend/`) in Next.js 15 App Router, TypeScript, Tailwind CSS, `@xyflow/react`, and `lucide-react` (zero Unicode emojis, geometric SVG `GT-ADX` monogram, Dark Purple `#2b144d` executive command bar, alabaster-stone dotted infinite spatial canvas `#f7f6f4`, and 4 right-docked inspector drawers + `Ctrl+K` Command Palette). Implemented Dual-Mode `StudioTransport` switching between `Live Engine` (`http://localhost:8000` FastAPI + `uvicorn[standard]` WebSockets with `seq_no` reconnect deduplication) and `Interactive Client Sandbox` (854 source / 862 target paginated entity discovery, Tarjan 3-wave cycle breakdown, DuckDB hygiene & `Legacy_Sequence__c` Blast-Radius diff, Gate 1–4 HITL lock with HTTP `409` stale artifact-hash conflict banner & recovery, Metadata-Only Quarantine Self-Healer replay, 1-click WAL Rollback preflight & sequence-gap confirmation modal, and HTML/JSON Audit Certificate viewer). Added FastAPI/CLI parity (`gtadx serve --port 8000`, `http://localhost:3000` + `http://127.0.0.1:3000` CORS, `yaml_spec` connection registration, `GET /runs`, `GET /runs/{run_id}/gates/{gate}`, `GET /runs/{run_id}/quarantine`, `GET /runs/{run_id}/rollback/preflight`, and `HTTP 409` stale artifact-hash rejection on `/approve`).
* **v1.2 (2026-12-01 — Milestone 3A Completion):** Added Required-Cycle Escalation (`atomic_graph` phase for `nullable=False` SCCs on atomic targets + Gate 1 blocking warnings when unsupported); Metadata-Only Quarantine Self-Healer (`QuarantineSelfHealer` clustering scrubbed error signatures, synthesizing scalar DuckDB repair SQL from `<= 3` redacted failing rows, Gate 4 SHA-256 lock, and single-pass replay); Real-Time Run Event Stream (`EventBus` + SQLite `run_events` monotonic replay); Zero-code parameterized enterprise YAML profiles (`salesforce_bulk_v2`, `salesforce_composite_graph`, `sap_s4hana_odata_v4`) with dynamic `base_url` & `api_version` plus optional `sf org display --json` import; FastAPI + WebSocket Control Plane (`src/gtadx/api/`) with self-service `POST /connections`, paginated/searchable `/entities`, `/mappings/compile`, concurrent-run locking (`409`), optional `GTADX_API_TOKEN` bearer auth, CORS, and `WS /ws/runs/{run_id}?since_seq`; and SHA-256-sealed XSS-escaped HTML/JSON Audit & Parity Certificate (`AuditCertificateGenerator`).
* **v1.1 (2026-12-01 — Milestone 2 Completion):** Added OData V2/V4 `lxml` CSDL parser, SAP `x-csrf-token` handshake, multipart/JSON `$batch` bisection; GraphQL SDL fallback, `QueryBudget`, cost pacing, and HTTP `200 OK` partial-error quarantine; MCP v2 bridge with anti-rug-pull hashes; Compile-Once AI/YAML mapper with Async Bulk Jobs; and `BulkDispatcher`.
* **v1.0 (2026-12-01 — Baseline):** Initial FRD baseline covering FR-01..FR-08, NFR-01..NFR-04, and Milestone 1–3 roadmap.

---

## 1. Executive Summary & Vision

**GT-ADX** is a protocol-first, AI-assisted universal data migration and synchronization platform built as an independent cloud-native application outside target CRM/ERP environments. Unlike legacy ETL tools or manual flat-file loaders that require brittle per-vendor scripts and manual spreadsheet key mapping, GT-ADX connects to **any two enterprise systems** (CRM, ERP, SQL databases, or undocumented homegrown APIs), reconciles disparate schemas using metadata-only AI, resolves complex relational graphs and circular dependencies, enforces Human-in-the-Loop (HITL) governance gates, and guarantees reversible, zero-defect cutovers at near-zero cloud and LLM token cost.

---

## 2. Business Objectives & Commercial Packaging

| Objective / Model | Target Outcome & Enterprise Value |
| --- | --- |
| **Delivery Effort Compression** | Reduce manual schema mapping, VLOOKUP key stitching, and cutover rework by **60–75%** across M&A, org consolidation, and ERP-to-CRM implementation engagements. |
| **Zero Post-Cutover Defect Guarantee** | Eliminate orphaned child records, duplicate parent accounts, burned auto-number sequences, and unapproved trigger/flow storms via pre-flight simulation and post-load reconciliation. |
| **Near-Zero Marginal Cost** | Operate without persistent data warehouses, Spark clusters, or per-row LLM token billing—preserving high gross margins on fixed-fee and managed-service contracts. |
| **Deployment Flexibility** | **1. Internal Delivery Accelerator** (consultant-operated on client projects)<br>**2. Managed Migration-as-a-Service** (fixed-price M&A cutover engagements)<br>**3. BYOC Enterprise Container** (single Docker/Helm deployment inside client AWS/Azure/GCP VPCs for regulated industries) |

---

## 3. System Architecture & Technology Stack

GT-ADX separates the **Control & Governance Plane** (discovery, AI schema mapping, HITL approvals, visual DAG studio) from the **Deterministic Data Plane** (columnar cleansing, graph ordering, transactional loading, reconciliation):

* **Core Engine & Orchestrator:** Python 3.12 (`uv`), Apache Arrow (`pyarrow`), DuckDB 2.0 (in-process vectorized SQL & out-of-core transformations), NetworkX (Tarjan Strongly Connected Components graph solver).
* **Durable State & Audit Ledger:** Embedded SQLite (Write-Ahead Log, multi-ID identity crosswalk, record-level quarantine state, HITL cryptographic approvals).
* **Protocol Drivers:** SQLAlchemy 2.x (SQL reflection), OpenAPI 3.x / `httpx` (REST), `lxml` CSDL parser (OData V2/V4 `$metadata`, SAP CSRF handshake, multipart/JSON `$batch`), `graphql-core` (GraphQL `__schema` + SDL fallback + depth/cost budgets), Official MCP Python SDK v2 (anti-rug-pull tool/resource bridge), Declarative YAML Adapter (CRUD + Async Bulk Job state machine), and Device File Upload Connector (`.xlsx`/`.xlsm`/`.xls`/`.csv`/`.tsv`/`.parquet` into ephemeral ZDR DuckDB staging).
* **Control Plane API & Frontend Studio:** FastAPI + WebSocket backend (`src/gtadx/api/`, `gtadx serve --port 8000` with `uvicorn[standard]` WebSockets) supporting optional `GTADX_API_TOKEN` bearer auth, localhost/127.0.0.1 CORS, `/connections/upload`, `/connections/{id}/entities` & `/fields` schema overlays, paginated discovery, `/mappings/compile`, `PUT /mappings/{id}`, 10-row `POST /mappings/preview`, `GET/POST /settings/llm` + `/test`, `/gates/{gate}` hash-verified HITL artifacts (`409` stale hash rejection), `/quarantine`, `/rollback/preflight`, `/runs`, and bounded `EventBus` WS replay; paired with the **Spatial Data Architecture Studio** (`frontend/`, Next.js 15 App Router + TypeScript + Tailwind CSS + `@xyflow/react` + `lucide-react`) featuring dual `Live Engine` and `Interactive Client Sandbox` transports.
* **AI Layer (Metadata-Only & Secret-Ref First):** Swappable `UniversalLLMClient` implementing `MetadataLLMClient` across OpenRouter (default `meta-llama/llama-3-8b-instruct`), OpenAI, Anthropic, Gemini, Ollama/vLLM, and `DeterministicMetadataMapper` fallback, backed by `SecretReferenceResolver` (`env://`, `vault://`, extensible `aws-sm://`/`azure-kv://`/`gcp-sm://`), `GTADX_ALLOW_UI_SECRET_INPUT` policy guard, and SSRF protection, invoked strictly at compile time on redacted schemas and $\le 3$ anonymized samples (\$0.00 LLM cost during bulk data execution).

---

## 4. Core Functional Requirements

### FR-01: Universal Multi-Modal Connection Broker

* **FR-01.1:** The system shall connect to external endpoints without hardcoded vendor-specific classes, relying on standard protocol introspection (OpenAPI, OData V2/V4 `$metadata` with composite keys & `<edmx:Reference>`, GraphQL `__schema` with local `.graphql` SDL fallback, SQL `INFORMATION_SCHEMA`, and MCP v2 `tools/list` & `resources/list`).
* **FR-01.2:** For undocumented homegrown APIs, async bulk APIs, or atomic graph endpoints, the system shall execute parameterized declarative YAML profiles (`salesforce_bulk_v2`, `salesforce_composite_graph`, `sap_s4hana_odata_v4`) accepting runtime `base_url` / `instance_url` and `api_version` (zero hardcoded URLs).
* **FR-01.3:** Authentication shall operate self-service across Web UI and CLI via `ConnectionBroker` (OAuth 2.1 browser PKCE as primary UI path, Org URL/API Key/DB URI, RFC 8628 Device Flow, JWT Bearer, SAP `x-csrf-token`, plus optional `sf org display --json` CLI convenience import), with single-flight refresh locking.
* **FR-01.4 (MCP Tool Governance):** Discovered MCP tools shall be classified as `READ_ONLY` or `STATE_CHANGING`, hashed (`SHA-256` over name, input/output schemas, and annotations), and re-verified before every invocation to block post-approval schema rug-pulls (`MCPToolDriftError`).
* **FR-01.5 (Self-Service Studio Discovery API):** The Control Plane API shall expose `POST /connections` (SSRF-guarded), paginated/searchable `GET /connections/{conn_id}/entities?search=&limit=&offset=`, `GET /connections/{conn_id}/entities/{entity_name}`, and `POST /mappings/compile`.

### FR-02: Canonical Schema IR & Semantic Mapping

* **FR-02.1:** All discovered source and target schemas shall normalize into a unified Pydantic + Arrow Intermediate Representation (`EntitySchema` with composite `key_fields` & `external_id_field`, `FieldSchema`, `ForeignKeyEdge`, `SideEffectDescriptor`).
* **FR-02.2:** The Compile-Once AI Schema Mapper (`AIMetadataCompiler`) shall propose source-to-target field and picklist value mappings with confidence scores and human-readable rationales, validate field names against `SchemaCatalog`, enforce a scalar-only SQL safety allow-list, and flag low-confidence mappings (`< 0.85`) for explicit Gate 1 operator review.

### FR-03: Pre-Flight Blast-Radius & Sequence Analyzer

* **FR-03.1 (Auto-Number & Sequence Guard):** Before writing data, the engine shall detect target read-only Auto-Number fields and SQL `SERIAL`/`IDENTITY` sequences, warn operators of irreversible sequence increments upon rollback, and support sequence-rebase or legacy External-ID preservation strategies.
* **FR-03.2 (Automation & Permission Scanner):** The engine shall inspect target metadata for active Triggers, Flows, Validation Rules, Duplicate Rules, Webhooks, and Audit-Field / Inactive-Owner permissions, generating a quantified `BlastRadiusReport` and `irreversible_risk_score`.

### FR-04: Data Hygiene & Golden-Record Deduplication

* **FR-04.1:** Prior to target insertion, DuckDB pipelines shall standardize whitespace, Unicode normalization, E.164 phone numbers, ISO country codes, and UTC timestamps.
* **FR-04.2:** Using deterministic blocking keys and normalized `jaro_winkler_similarity` clustering, the engine shall merge duplicate source entities into a single Golden Record based on configurable survivorship rules (e.g., most recent update, highest field completeness).
* **FR-04.3:** Every merged duplicate source ID shall be mapped to the single surviving target ID in the crosswalk ledger so dependent child records re-link without orphaning.

### FR-05: Relational Graph Ordering & Circular Dependency Resolution

* **FR-05.1:** The engine shall construct a directed foreign-key dependency graph and compute topological execution waves automatically.
* **FR-05.2:** Circular lookups (`Account <-> Contact`, `Department <-> Employee`, or self-referencing hierarchies) shall be detected via Tarjan's Strongly Connected Components (SCC) algorithm and resolved via two-phase nullable insertion + `PATCH`, or escalated automatically to `atomic_graph` single-request binding (`@{ref.id}` / OData `Content-ID`) when `nullable=False` edges exist (surfacing Gate 1 blocking warnings if unsupported).
* **FR-05.3:** Child batches shall be sorted by parent foreign key prior to dispatch to eliminate target database/CRM row-locking contention.

### FR-06: Fault-Tolerant Execution, Quarantine & Cascading Block

* **FR-06.1:** Execution state shall be tracked at the individual record level (`PENDING`, `SUCCEEDED`, `REJECTED`, `BLOCKED_ON_PARENT`, `QUARANTINED`, `COMPENSATED`).
* **FR-06.2:** If a parent record fails target validation, the engine shall immediately cascade-block all dependent child records locally (`BLOCKED_ON_PARENT`) without issuing doomed target API calls, while allowing unrelated valid batches to complete.
* **FR-06.3:** Transient errors (`HTTP 429`, `5xx`, record locks) shall execute full-jitter exponential backoff honoring integer and HTTP-date `Retry-After` headers. Whenever an atomic batch or OData `$batch` changeset fails, `BulkDispatcher` shall binary-bisect the slice and mint a fresh slice-hashed `Idempotency-Key` per sub-batch to isolate poisoned records without triggering `HTTP 422` key-reuse rejections.
* **FR-06.4 (External-ID Upsert & Recycle Bin Guard):** Where supported, `BulkDispatcher` shall probe target soft-deleted / Recycle Bin records before writes to block unique-constraint collisions (`409`) and route existing active External-ID matches through `upsert` rather than blind `POST`.
* **FR-06.5 (GraphQL Partial-Error & Cost Guard):** GraphQL execution shall enforce `QueryBudget(max_depth, max_fields, page_size)`, pace proactively on `extensions.cost.throttleStatus`, and parse HTTP `200 OK` top-level `errors[].path` and `userErrors` into record-level `QUARANTINED` statuses.
* **FR-06.6 (Metadata-Only Quarantine Self-Healer):** Quarantined records shall be grouped by PII-scrubbed `error_signature`, analyzed via `AIMetadataCompiler` (`<= 3` redacted failing samples + `FieldSchema`) to synthesize validated DuckDB scalar repair SQL, locked at Gate 4 (`QUARANTINE_RESOLUTION`), and replayed once per record (`heal_attempt <= 1`).

### FR-07: Human-in-the-Loop (HITL) Governance State Machine

* **FR-07.1:** Every migration run shall enforce four resumable approval gates:
  1. **Gate 1 — Schema, Sequence & Side-Effect Sign-Off** (`AWAITING_SCHEMA_APPROVAL`)
  2. **Gate 2 — Hygiene & Golden-Record Merge Review** (`AWAITING_HYGIENE_APPROVAL`)
  3. **Gate 3 — Shadow Dry-Run & Blast-Radius Approval** (`AWAITING_EXECUTION_APPROVAL`)
  4. **Gate 4 — Quarantine Remediation & Rollback Authorization** (`QUARANTINE_REVIEW`)
* **FR-07.2:** Each approval shall bind a **SHA-256 cryptographic hash** of the reviewed artifact; if underlying metadata or mappings change before resume, the stale approval is automatically invalidated.

### FR-08: Reversible Cutover (WAL Rollback) & Post-Migration Reconciliation

* **FR-08.1 (1-Click Surgical Rollback):** The Write-Ahead Log (WAL) shall record every created target ID and pre-update field state, enabling reverse-dependency compensating rollback (nulling cyclic lookups via `PATCH`, then deleting newly created records leaf-first) without affecting pre-existing target data.
* **FR-08.2 (Automated Parity Reconciliation & Audit Certificate):** Upon load completion, the engine shall verify source-vs-target record counts, numeric/currency aggregate sums, and zero orphaned foreign keys, generating a SHA-256-sealed JSON and XSS-escaped self-contained HTML **Migration Audit & Parity Certificate** (`AuditCertificateGenerator`).
* **FR-08.3 (Real-Time Event Stream):** Run lifecycle events shall persist monotonically in SQLite `run_events` and stream via bounded non-blocking `EventBus` queues over `WS /ws/runs/{run_id}?since_seq=` with reconnect replay.

### FR-09: Spatial Data Architecture Studio UI

* **FR-09.1 (Visual Brand & Zero-Emoji Craftsmanship):** The Next.js studio (`frontend/`) shall render exclusively with custom geometric SVG brand iconography and 1.5px `lucide-react` stroke icons (zero Unicode emojis), pairing a single-row `#2b144d` executive command bar (`Grant Thornton Bharat LLP`), `#f7f6f4` dotted React Flow infinite canvas, `#ffffff` crisp-bordered contextual inspector drawers, Model & LLM provider settings modal (`Cloud Vault / Env Reference Mode`), and `Ctrl+K` Command Palette.
* **FR-09.2 (Dual-Mode Transport & Live Control Plane Parity):** Users shall toggle seamlessly between `Live Engine` (REST + `WS /ws/runs/{run_id}?since_seq=` with `seq_no` deduplication and `:8000` health badge) and `Interactive Client Sandbox` (offline executive demo backing 854/862 entity pagination, drag-and-drop file upload staging, sync-mode & watermark configuration, Tarjan SCC wave inspection, Schema Customizer DDL/XML export, manual mapping Undo/Redo & 10-Row X-Ray Preview, Gate 1–4 HITL progression with `HTTP 409` stale-hash drift banner/refresh, AI self-heal replay, WAL rollback sequence-gap modal confirmation, and embedded Audit Certificate preview/download).

### FR-10: File Upload Ingestion, Schema Customization & Manual Mapping X-Ray

* **FR-10.1 (Device File Upload Ingestion):** Operators shall upload `.xlsx`, `.xlsm`, `.xls`, `.csv`, `.tsv`, and `.parquet` files directly via `POST /connections/upload` into ephemeral ZDR DuckDB staging supporting `header_row`, `skip_footer_rows`, multi-sheet entity discovery, cross-sheet FK inference, leading-zero preservation (`FieldType.STRING`), formula-error coercion, and incremental delta watermark reading.
* **FR-10.2 (Runtime Schema Customization):** Operators shall append virtual entities (`POST /connections/{id}/entities`) and custom fields (`POST /connections/{id}/entities/{entity}/fields`) atop any discovered catalog, receiving ANSI/PostgreSQL DDL and XML-escaped Salesforce `<CustomField>` metadata snippets while invalidating stale Gate 1 approvals cleanly.
* **FR-10.3 (Manual Mapping Workbench & 10-Row X-Ray):** Operators shall author `direct`, `merge`, `split`, `constant`, `picklist` (with 1-click fallback), and scalar DuckDB SQL expressions guarded against system/I/O injection (`validate_safe_scalar_sql`), preview 10 transformed sample rows with PII masking and cell-level validation diagnostics (`POST /mappings/preview`), and commit mapping overrides (`PUT /mappings/{mapping_id}`).
* **FR-10.4 (Secret-Ref-First Swappable LLM Auth):** `UniversalLLMClient` and `GET/POST /settings/llm` shall authenticate remote LLM APIs using pluggable `SecretReferenceResolver` URIs (`env://`, `vault://`, `aws-sm://`, `azure-kv://`, `gcp-sm://`) and enforce `GTADX_ALLOW_UI_SECRET_INPUT` (default `false` in production) plus SSRF validation.

---

## 5. Non-Functional & Enterprise Security Requirements

* **NFR-01 (SSRF & Network Isolation):** All outbound HTTP transports shall validate resolved IP addresses at the socket level (including HTTP redirects) to block RFC 1918 private networks, loopback, and cloud metadata endpoints (`169.254.169.254`) unless explicitly permitted by policy.
* **NFR-02 (Zero-Data-Retention & PII Redaction):** Customer payload data shall reside strictly in ephemeral encrypted local buffers during execution and purge upon completion; logs, error traces, and AI metadata prompts shall pass through a deterministic PII/secret redactor.
* **NFR-03 (Performance & Scale):** Embedded DuckDB + Arrow execution shall process $\ge 100,000$ relational records per minute on standard single-node container hardware (4 vCPU / 16 GB RAM) with automatic NVMe spill-to-disk for larger datasets.
* **NFR-04 (Auditability):** All HITL approvals, schema diffs, quarantined rows, compensation actions, and reconciliation checksums shall be immutably logged with operator identity and UTC timestamps.

---

## 6. Phased Implementation Roadmap

| Milestone | Scope & Deliverables | Verification Criteria |
| --- | --- | --- |
| **Milestone 1 (Core Engine & TDD Suite — Completed)** | Canonical Schema IR, SSRF-guarded OpenAPI & SQL drivers, Multi-Modal Auth Broker, Pre-Flight Sequence/Blast-Radius Analyzer, DuckDB Hygiene/Dedup, Tarjan SCC Planner, HITL State Machine, WAL Rollback, and Parity Reconciler. | Automated integration suite passes all 5 end-to-end failure, cycle-breaking, hygiene, HITL, and rollback scenarios (verified). |
| **Milestone 2 (Enterprise Protocols & Bulk Resilience — Completed)** | OData V2/V4 `lxml` CSDL parser + SAP CSRF + multipart/JSON `$batch`, GraphQL `__schema`/SDL + `QueryBudget` + HTTP `200 OK` error parsing, MCP v2 anti-rug-pull bridge, Compile-Once AI/YAML adapter (including Async Bulk Jobs), and `BulkDispatcher` (`Retry-After`, bisection `Idempotency-Key`, External-ID upsert, Recycle Bin guard). | 26/26 automated unit & cross-protocol integration tests pass (`uv run pytest -v`) and `uv run ruff check` passes with zero errors (verified). |
| **Milestone 3A (Engine Hardening, Profiles & FastAPI/WS Control Plane — Completed)** | Required-cycle `atomic_graph` escalation, Metadata-Only Quarantine Self-Healer, SQLite `run_events` + `EventBus` WS replay, parameterized Salesforce/SAP YAML profiles + `sf org display` import, FastAPI + WebSocket control plane (`/connections`, paginated `/entities`, `/mappings/compile`, `/runs`, `/certificate`), and SHA-256 XSS-safe Audit Certificate. | 36/36 automated unit & control-plane integration tests pass (`uv run pytest -v`) and `uv run ruff check` passes with zero errors (verified). |
| **Milestone 3B (Next.js + React Flow Spatial Studio UI — Completed)** | Grant Thornton Bharat LLP Spatial Studio (`frontend/`): Next.js 15 App Router, TypeScript, Tailwind CSS, `@xyflow/react` 4-node DAG canvas, 4 docked drawers (`01 Connect`, `02 Schema`, `03 Pre-Flight`, `04 Cutover`), `Ctrl+K` Command Palette, `Live Engine` vs `Interactive Client Sandbox` dual transport, stale-hash `409` recovery banner, rollback sequence-gap confirmation modal, Audit Certificate preview, plus FastAPI/CLI parity (`--port 8000`, `uvicorn[standard]`, `/runs`, `/gates/{gate}`, `/quarantine`, `/rollback/preflight`, stale-hash `409`). | Backend (`36 passed`, `ruff check` clean), Frontend (`pnpm typecheck`, `pnpm test` 4/4 including static zero-emoji scan, `pnpm build`), and live full-stack browser verification (`1440x900`, zero console/network errors) verified. |
| **Milestone 4 (File Upload Connector, Schema Customizer, Mapping Workbench & Swappable LLM Engine — Completed)** | `UniversalLLMClient` (`openrouter`/`openai`/`anthropic`/`gemini`/`ollama`/`vllm`/`deterministic`) + `SecretReferenceResolver` (`env://`, `vault://`, cloud hooks) + `GTADX_ALLOW_UI_SECRET_INPUT` policy; `FileUploadConnector` (`.xlsx`/`.xls`/`.csv`/`.tsv`/`.parquet` in ZDR DuckDB staging, leading-zero protection, banner/footer offsets, cross-sheet FKs, incremental watermark); UI Schema Customizer + ANSI DDL & Salesforce `<CustomField>` XML generator; Manual Mapping Workbench (`direct`/`merge`/`split`/`constant`/`picklist` fallback/scalar SQL, Undo/Redo, JSON export/import, 10-Row Live DuckDB X-Ray Preview) across FastAPI (`POST /connections/upload`, `POST /entities` & `/fields`, `PUT /mappings/{id}`, `POST /mappings/preview`, `GET/POST /settings/llm` & `/test`) and Spatial Studio UI. | Backend (`47 passed`, `uv run ruff check` clean), Frontend (`pnpm typecheck`, `pnpm test` 5/5 including zero-emoji scan, `pnpm build`), and live full-stack browser + file upload check (`1440x900`, `0` console errors, `0` failed requests) verified. |
