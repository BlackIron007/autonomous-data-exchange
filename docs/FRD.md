# Functional Requirements Document (FRD) — GT-ADX

**Product Name:** GT-ADX (Autonomous Data Exchange)
**Document Version:** 1.1 (Milestone 2 Complete — Universal Protocols & Bulk Resilience)
**Prior Snapshot:** [FRD_v1.0.md](frd_history/FRD_v1.0.md)
**Practice Area:** Enterprise Applications & Transformation Consulting
**Classification:** Internal Product IP / Client Delivery Accelerator

### Version Changelog
* **v1.1 (2026-12-01 — Milestone 2 Completion):** Added OData V2/V4 `lxml` CSDL parser (composite keys, `<edmx:Reference>`, `/Date(...)/` normalization), SAP `x-csrf-token` handshake, multipart CRLF & V4 JSON `$batch` builder/bisection; GraphQL `__schema` + SDL fallback, `QueryBudget` depth/field guard, leaky-bucket cost pacing, and HTTP `200 OK` partial-error (`errors[].path` / `userErrors`) quarantine; MCP v2 bridge with `READ_ONLY`/`STATE_CHANGING` classification and post-approval SHA-256 anti-rug-pull verification; Compile-Once metadata-only AI mapper (`DeterministicMetadataMapper` + optional `GeminiMetadataLLMClient` with `<= 3` redacted rows & scalar SQL allow-list); Declarative YAML Async Bulk Job lifecycle (`create_job -> upload -> close -> poll -> fetch`); and `BulkDispatcher` (`Retry-After` full-jitter backoff, slice-hashed bisection `Idempotency-Key`, External-ID upsert, and Recycle Bin collision guard).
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
* **Protocol Drivers:** SQLAlchemy 2.x (SQL reflection), OpenAPI 3.x / `httpx` (REST), `lxml` CSDL parser (OData V2/V4 `$metadata`, SAP CSRF handshake, multipart/JSON `$batch`), `graphql-core` (GraphQL `__schema` + SDL fallback + depth/cost budgets), Official MCP Python SDK v2 (anti-rug-pull tool/resource bridge), and Declarative YAML Adapter (CRUD + Async Bulk Job state machine).
* **Control Plane API & Frontend Studio:** FastAPI + WebSockets backend; Next.js + Tailwind CSS + Shadcn UI + React Flow (`@xyflow/react`) interactive schema & dependency graph canvas.
* **AI Layer (Metadata-Only):** Provider-agnostic `MetadataLLMClient` (deterministic heuristic offline mapper + optional lightweight `httpx` Gemini REST adapter) invoked strictly at compile/discovery time on redacted schemas and $\le 3$ synthetic/anonymized sample rows to emit validated YAML/scalar SQL transformation rules (\$0.00 LLM cost during bulk data execution).

---

## 4. Core Functional Requirements

### FR-01: Universal Multi-Modal Connection Broker

* **FR-01.1:** The system shall connect to external endpoints without hardcoded vendor-specific classes, relying on standard protocol introspection (OpenAPI, OData V2/V4 `$metadata` with composite keys & `<edmx:Reference>`, GraphQL `__schema` with local `.graphql` SDL fallback, SQL `INFORMATION_SCHEMA`, and MCP v2 `tools/list` & `resources/list`).
* **FR-01.2:** For undocumented homegrown APIs or async bulk APIs (Salesforce Bulk 2.0, Workday, Snowflake), the system shall execute versioned declarative YAML connector specs supporting CRUD templates, Arazzo-style dependencies, and multi-step Async Bulk Job lifecycles (`create_job -> upload_batch -> close_job -> poll_status -> fetch_results`).
* **FR-01.3:** Authentication shall operate headlessly across Web UI and CLI via a centralized `ConnectionBroker` supporting OAuth 2.1 Authorization Code + PKCE, RFC 8628 Device Flow, Workload Identity / JWT Bearer tokens, SAP `x-csrf-token` session handshakes, and encrypted API keys/DB URIs, with single-flight refresh locking to prevent rotating-token races.
* **FR-01.4 (MCP Tool Governance):** Discovered MCP tools shall be classified as `READ_ONLY` or `STATE_CHANGING`, hashed (`SHA-256` over name, input/output schemas, and annotations), and re-verified before every invocation to block post-approval schema rug-pulls (`MCPToolDriftError`).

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
* **FR-05.2:** Circular lookups (e.g., `Account <-> Contact`, `Department <-> Employee`, or self-referencing hierarchies) shall be detected via Tarjan’s Strongly Connected Components (SCC) algorithm and resolved via two-phase nullable insertion followed by automated `PATCH` back-population (or atomic composite graph binding where supported).
* **FR-05.3:** Child batches shall be sorted by parent foreign key prior to dispatch to eliminate target database/CRM row-locking contention.

### FR-06: Fault-Tolerant Execution, Quarantine & Cascading Block

* **FR-06.1:** Execution state shall be tracked at the individual record level (`PENDING`, `SUCCEEDED`, `REJECTED`, `BLOCKED_ON_PARENT`, `QUARANTINED`, `COMPENSATED`).
* **FR-06.2:** If a parent record fails target validation, the engine shall immediately cascade-block all dependent child records locally (`BLOCKED_ON_PARENT`) without issuing doomed target API calls, while allowing unrelated valid batches to complete.
* **FR-06.3:** Transient errors (`HTTP 429`, `5xx`, record locks) shall execute full-jitter exponential backoff honoring integer and HTTP-date `Retry-After` headers. Whenever an atomic batch or OData `$batch` changeset fails, `BulkDispatcher` shall binary-bisect the slice and mint a fresh slice-hashed `Idempotency-Key` per sub-batch to isolate poisoned records without triggering `HTTP 422` key-reuse rejections.
* **FR-06.4 (External-ID Upsert & Recycle Bin Guard):** Where supported, `BulkDispatcher` shall probe target soft-deleted / Recycle Bin records before writes to block unique-constraint collisions (`409`) and route existing active External-ID matches through `upsert` rather than blind `POST`.
* **FR-06.5 (GraphQL Partial-Error & Cost Guard):** GraphQL execution shall enforce `QueryBudget(max_depth, max_fields, page_size)`, pace proactively on `extensions.cost.throttleStatus`, and parse HTTP `200 OK` top-level `errors[].path` and `userErrors` into record-level `QUARANTINED` statuses.

### FR-07: Human-in-the-Loop (HITL) Governance State Machine

* **FR-07.1:** Every migration run shall enforce four resumable approval gates:
  1. **Gate 1 — Schema, Sequence & Side-Effect Sign-Off** (`AWAITING_SCHEMA_APPROVAL`)
  2. **Gate 2 — Hygiene & Golden-Record Merge Review** (`AWAITING_HYGIENE_APPROVAL`)
  3. **Gate 3 — Shadow Dry-Run & Blast-Radius Approval** (`AWAITING_EXECUTION_APPROVAL`)
  4. **Gate 4 — Quarantine Remediation & Rollback Authorization** (`QUARANTINE_REVIEW`)
* **FR-07.2:** Each approval shall bind a **SHA-256 cryptographic hash** of the reviewed artifact; if underlying metadata or mappings change before resume, the stale approval is automatically invalidated.

### FR-08: Reversible Cutover (WAL Rollback) & Post-Migration Reconciliation

* **FR-08.1 (1-Click Surgical Rollback):** The Write-Ahead Log (WAL) shall record every created target ID and pre-update field state, enabling reverse-dependency compensating rollback (nulling cyclic lookups via `PATCH`, then deleting newly created records leaf-first) without affecting pre-existing target data.
* **FR-08.2 (Automated Parity Reconciliation):** Upon load completion, the engine shall verify source-vs-target record counts, numeric/currency aggregate sums, and zero orphaned foreign keys, generating an executive **Migration Audit & Parity Certificate** (HTML/PDF/JSON).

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
| **Milestone 3 (Visual Studio UI & Executive Reporting)** | FastAPI + WebSocket control plane paired with Next.js + React Flow interactive schema/DAG canvas, live quarantine triage drawer, 1-click rollback trigger, and executive Audit Certificate export. | Full end-to-end live demo ready for Practice Leadership judging panel. |
