# GT-ADX Systems Architecture

**GT-ADX** (Autonomous Data Exchange) separates its lightweight web control plane from an embedded, out-of-core analytical data plane. The platform requires zero GPUs, zero external paid message queues, and zero runtime LLM processing of bulk customer rows.

## 1. Layered Separation of Concerns

```mermaid
flowchart TB
  subgraph Client["Browser Studio (Next.js App Router)"]
    UI["4-Step Guided Flow: Connect -> Match -> Clean -> Transfer"]
    Session["X-GTADX-Session + Optional Passcode + WS Ticket"]
  end

  subgraph ControlPlane["FastAPI Control Plane (Single Worker)"]
    API["src/gtadx/api/app.py (REST + WS + Non-Blocking 202 Resume)"]
    Mgr["src/gtadx/api/manager.py (Session Isolation, Quotas & Background Tasks)"]
    Config["src/gtadx/config.py (12-Factor RuntimeSettings)"]
  end

  subgraph Security["Auth & Security Boundaries"]
    SSRF["src/gtadx/security/ssrf.py (DNS Rebinding & Redirect Guard)"]
    Redactor["src/gtadx/security/redactor.py"]
    Vault["src/gtadx/auth/ (OS Keyring / AES-256 Envelope / Env URI)"]
  end

  subgraph DataPlane["Embedded Zero-Cost Data Plane"]
    Conn["Connectors: SQLAlchemy, OpenAPI, OData, GraphQL, Streaming CSV/Excel, YAML"]
    Duck["DuckDB Out-of-Core Staging (run_{id}_stage.duckdb memory/spill caps)"]
    Hygiene["ISO 20275 Legal Forms + Chunked SQL Dedup + Rule Compiler"]
    Ledger["SQLite WAL + RLock (Bulk key_map, record_states, WAL, HITLLedger)"]
    Graph["NetworkX Wave-Parallel Tarjan SCC Solver & Streaming Parity Reconciler"]
  end

  UI --> API
  API --> Mgr
  Mgr --> Config
  Mgr --> Security
  Mgr --> Conn
  Mgr --> DataPlane
```

## 2. Cloud-Agnostic 12-Factor Runtime Boundary

Application source code under `src/gtadx/` and `frontend/src/` contains **zero cloud-vendor coupling** (no provider-specific environment checks). Container and platform orchestration behavior is controlled solely through `RuntimeSettings.from_env()` in `src/gtadx/config.py`:

| Environment Variable | Development Default | Production (`GTADX_ENV=production`) Default | Purpose |
| :--- | :--- | :--- | :--- |
| `GTADX_ENV` | `development` | `production` | Enables hardened container defaults |
| `GTADX_STATE_DB` | `.gtadx/state.sqlite` | `<tmpdir>/gtadx/state.sqlite` | SQLite ledger & WAL checkpoint path |
| `GTADX_TEMP_DIR` | `<tmpdir>/gtadx/staging` | `<tmpdir>/gtadx/staging` | Ephemeral upload, export & DuckDB spill root |
| `GTADX_DUCKDB_MEMORY_LIMIT` | `512MB` | `200MB` | Per-connection DuckDB memory ceiling |
| `GTADX_DUCKDB_THREADS` | `2` | `1` | Worker threads per DuckDB query |
| `GTADX_ALLOW_PRIVATE_NETWORK` | `true` | `false` | Disables SSRF overrides & host `sqlite://` URIs when `false` |
| `GTADX_MAX_UPLOAD_MB` | `50` | `25` | Streaming 1 MiB chunk upload ceiling (`HTTP 413`) |
| `GTADX_MAX_CONNECTIONS_PER_SESSION` | `8` | `8` | Active connections allowed per session (`HTTP 429`) |
| `GTADX_MAX_SESSION_STORAGE_MB` | `100` | `100` | Cumulative staged bytes per session (`HTTP 413`) |
| `GTADX_SESSION_TTL_SECONDS` | `1800` | `1800` | Idle session eviction & temp cleanup window |
| `GTADX_CORS_ORIGINS` | `localhost:3000` | Configured frontend URL(s) | Explicit browser origin allow-list |
| `GTADX_ACCESS_PASSCODE` | Unset (open locally) | Optional shared secret | Constant-time (`hmac.compare_digest`) gate + IP rate limit |
| `GTADX_VAULT_MASTER_KEY` | Unset | Required for persistent credentials | Original key for the v1 AES-256-GCM vault |
| `GTADX_API_TOKEN` | Unset | Optional bearer token | Machine-to-machine API authorization |
| `GTADX_PUBLIC_BASE_URL` | Auto-resolved from request | External backend HTTPS URL | Canonical OAuth callback `redirect_uri` base |
| `GTADX_OAUTH_*` / `GTADX_OAUTH_PROVIDERS` | Unset (BYOA still enabled) | Configured OAuth 2.0 client IDs | Config-driven 1-click OAuth providers merged with `oauth_templates.yaml` |
| `GTADX_STAGE_CONCURRENCY` | `8` | `8` | Bounded concurrent source reads during Stage 2 disk staging |

Because uploaded file staging, active export artifacts, and live event streams are held in process memory and temporary storage, deployments run a **single Uvicorn worker (`--workers 1`)**.

### Credential startup

`ControlPlaneManager` uses an injected vault first and retains the OS keyring for string state arguments such as `:memory:`. For a state database supplied as a `Path`, `open_local_vault` checks the sibling `vault.enc` before SQLite opens. The broker and secret resolver share the selected vault.

With a configured key, startup reads and authenticates the v1 envelope without writing it. A missing or blank key with an existing file, a read failure, or an invalid envelope stops startup. Check permissions and restore the original `GTADX_VAULT_MASTER_KEY`. Keep the file intact during recovery and use a trusted backup for damaged data. A newly generated key cannot recover earlier credentials.

When both file and key are absent, a manager-local `MemoryVault` holds credentials until the manager is discarded. Configure a stable key before entering credentials that must survive a restart.

### Encrypted vault writes

`EncryptedEnvelopeVault` accepts only integer version 1 and retains the existing v1 encryption format. Each `set` or `delete` opens the stable sibling `vault.enc.lock` before reading. The writer holds a Windows byte-range lock or Linux `flock` through publication and directory sync. Contention has a five-second acquisition timeout. Closing the handle or process termination releases the lock. Leave the empty lock file in place. Removing it can split writers across two locks.

`auth/_vault_file.py` creates a random sibling exclusively, writes only the encrypted envelope, flushes, calls `fsync`, closes the file and publishes with `os.replace`. Linux requests mode `0600`. Windows uses `pywin32` to create a protected access list for the process user. Before replacement, errors leave the old bytes intact and trigger best-effort cleanup of the writer's own temporary file. A crash can leave an encrypted temporary file. Check for active writers before removing any abandoned files.

| Filesystem boundary | Operational consequence |
| --- | --- |
| Linux | The writer syncs the containing directory after replacement. If this fails, the new vault is visible but crash durability is uncertain. Reopen and verify before retrying. Newly created ancestor directories are outside this sync. |
| Windows | The writer syncs file contents before replacement. There is no directory sync here, so a power loss can lose the rename. Handles denying delete sharing can block replacement. Use a filesystem that enforces access lists. |
| Local storage and containers | Use a trusted, private directory on a filesystem supporting locks and atomic same-directory replacement. Mount the directory together with its lock and temporary files. All writers must use the same vault path and locking protocol. Mutation through a symbolic link is rejected. Network shares, independent replicas and storage that ignores flushes have no durability or coordination guarantee here. |

Readers open a snapshot without taking the writer lock. Separate updates to the same profile follow lock order. Multiple calls do not form a transaction. Keep backups and the original key separately.

## 3. Pluggable Extension Seams

- **Protocol Connectors (`src/gtadx/connectors/base.py`, `probe.py`, `http_resilience.py`):** New enterprise protocols implement `discover_schema`, `inspect_side_effects`, `read_batches(..., max_rows=None)`, `write_batch`, and `compensate` (plus optional `LazyDescribingConnector.describe_entities()`). Outbound HTTP connectors reuse persistent SSRF-guarded keep-alive pools (`max_connections=20`, `max_keepalive_connections=10`), retry transient network/safe-read timeouts cleanly (`UpstreamNetworkError` -> structured `504`/`502`), share single-flight reactive `HTTP 401` refresh (`execute_with_auth_refresh`), and raise `CredentialExpiredError` on non-refreshable failures so `MigrationRunner` preserves `key_map` / WAL state cleanly without quarantining valid rows. `src/gtadx/connectors/probe.py` normalizes SPA/console browser URLs (`normalize_web_endpoint_url`) and resolves SSRF-validated canonical origins within bounded WAN budgets.
- **Universal Config-Driven OAuth 2.0 PKCE & M2M Broker (`src/gtadx/auth/oauth_registry.py`, `oauth.py`, `broker.py`):** `OAuthProviderRegistry.from_env()` merges declarative non-secret templates (`src/gtadx/profiles/oauth_templates.yaml`), `GTADX_OAUTH_<ID>_*` env vars, and RFC 8414 / OIDC `.well-known` discovery (`discover_oauth_metadata`, SSRF-guarded including `follow_redirects=False` on token POSTs). Single-use `state` tokens bind strictly to `X-GTADX-Session` and deliver completion events via XSS-safe HTML `postMessage` targeting the exact validated frontend origin (with `/auth/oauth/status/{state}` fallback polling). Confidential secrets, custom non-Bearer API key headers, and `client_credentials` secrets reside strictly in `SecretVault`, and rotating `refresh_token` / `expires_at_epoch` / `scopes` updates are persisted atomically.
- **Secret Resolvers (`src/gtadx/auth/vault.py`):** `SecretReferenceResolver` resolves `env://` references cleanly and abstracts vault URI schemes (`aws-sm://`, `azure-kv://`, `gcp-sm://`, `vault://`) outside connector drivers.
- **Metadata-Only AI (`src/gtadx/schema/llm_provider.py`, `ai_mapper.py`, `rule_compiler.py`):** AI prompts carry only entity schemas, field hints, and error signatures—never bulk production rows—and seamlessly fall back to deterministic compilation offline.
- **Single-Pass Disk-Staged Execution & Non-Blocking Async Control (`src/gtadx/engine/runner.py`, `dedup.py`, `file_upload.py`, `file_export.py`, `api/manager.py`):** Stage 2 extracts sources once concurrently (`asyncio.Semaphore(GTADX_STAGE_CONCURRENCY)`, default `8`, `batch_size=10_000`, typing empty 0-row tables safely without false warnings) into per-run on-disk `{temp_dir}/run_{run_id}_stage.duckdb` (`raw_{idx}` -> `clean_{idx}` via chunked `deduplicate_duckdb()`, keeping `before_records` UI samples capped at `5` rows + `total_records_in_cluster`) and skips redundant profiling when Gate 2 -> Gate 3 resumes against valid staged `clean_{idx}` tables; Stage 3 reads `10,000`-row Arrow RecordBatches straight from `clean_{idx}` across wave-parallel topological workers (`asyncio.Semaphore(4)`) with universal `writable=False` audit-field stripping on `INSERT` and Bulk 2.0 `10k`/`50MB` chunking before cleanup on run eviction/TTL/`close()`. `FileUploadConnector` streams CSV/Parquet directly into DuckDB (`rowid` keyset pagination), while `FileExportConnector` mirrors large catalogs purely in memory (`configure_schema()` / `sync_entities()` zero upfront DDL), materializing DuckDB tables lazily in `write_batch()` and streaming `openpyxl.Workbook(write_only=True)` workbooks (splitting `>1,048,575` rows across `{sheet}_pN`) and chunked CSV/ZIP archives. `POST /runs/{run_id}/resume` accepts `background: bool = False` (returning `HTTP 202` and broadcasting ephemeral `RunEventType.PROGRESS_UPDATED` live over WS + `ControlPlaneManager._run_progress` `live_progress` without polluting SQLite `StateStore` history), `schema_approval` includes complete deduplicated `in_scope_links`, and `run_relationship_forensics` projects only `pk` + candidate ID columns (`max_rows=50`, `max_entities=10`, `Semaphore(5)`).

### Write evidence and automatic Undo

Standard migration inserts, upserts and atomic graph writes use one SQLite `write_intents` row per canonical input. The primary key combines run ID, source entity, destination entity, logical operation (`migration`) and source ID. Order, batch boundaries, retries and the connector's choice of route do not change this key. Aliases share the canonical write. Grouped rows also carry two digests. Other operations can use distinct scopes.

| Boundary | Durable evidence |
| --- | --- |
| Before dispatch | `StateStore.begin_write` commits the entire eligible batch as `DISPATCHING` with SQLite WAL and full synchronous writes. Only an absent or `REJECTED` key can enter this state. A conflict or failed commit prevents the call. |
| During dispatch | No SQLite transaction spans network I/O. `DISPATCHING` means the destination may have changed. A crash before the first call, during a lookup or between subrequests can conservatively hold the entire batch for review. |
| After a response | `settle_write` verifies coverage and commits claims, conflict revocations, compensation entries, alias mappings, record states and intent outcomes together. A failed publication leaves the prior evidence intact. Progress events and checkpoints follow the commit. |
| After an exception | Only explicit confirmation covering every submitted ID can mark the batch `REJECTED`. Otherwise interruption, cancellation and lost responses leave `DISPATCHING` in place. No timeout or age threshold clears it. |

**Standard inserts and upserts**

`engine/relationships.py` compiles bindings for standard writes, Gate 4 dependents, repairs and cyclic patches. The graph planner retains its separate atomic membership and digest checks and shares the source key and alternate index helpers. Each edge starts with its mapped child source field. An undeclared source key uses the parent primary namespace. An explicitly referenced alternate uses only its own index. The runner reads the raw staged primary and alternate columns once per namespace so merged aliases remain visible. Distinct canonical owners make the value ambiguous. An empty or unavailable alternate never falls back to the primary index.

After each parent wave, the runner caches verified keys by destination, published lineage by source and alternate indexes by source and column. A canonical crosswalk needs the right target entity, matching successful record and successful intent. Published lineage checks an applied, undisputed publication in the compensation log. Alias membership must agree with the approved merge and crosswalk. A held graph cannot supply a key. Staged data identifies candidates only. The complete published scalar must represent the referenced destination field. Alternate destination keys and composite components lack independent evidence. `identity_converter` applies both text limits and requires an exact signed INT64 spelling and range when either side is numeric. Constants and out-of-scope references use destination field semantics. Deferred fields remain with Pass 2.

**Source identity before resolution**

**Field binding and source evidence**

`engine/field_binding.py` resolves the schema before extraction. The approved mapping retains its original spelling. A separate execution copy carries physical fields through projection, sparse presence, relationship lookup, graph and repair. The catalog defaults to exact identifiers. SQLite advertises ASCII case aliases explicitly. A collision under DuckDB identifier comparison stops the mapping because DuckDB can rename one of the columns even when quoted. Arrow producers must supply the actual names. DuckDB parses scalar expressions into column references, including embedded quotes. The existing zero-row probe verifies the resulting expression. Positional references and wildcards cannot establish a stable dependency.

`strict_json.SourcePage` checks decoded pairs once, before selecting items. It keeps the disputed field names on their containing objects. A selector must preserve those objects to isolate a row. Ambiguous envelopes, projected-away conflicts, malformed arrays and nonfinite numbers abort the extraction. The Arrow codec carries disputed fields separately from presence and invalid scalar masks. This applies to OpenAPI, YAML, OData, GraphQL and MCP text. Structured tool results have already passed through the tool library.

Wide YAML reads keep the requested chunk index for each field. The owning chunk must confirm unsolicited values. Only chunks requesting a field establish its omission. Repeated evidence must agree recursively in type and value. Duplicate row keys or conflicting fields hold the affected row. Missing primary evidence or changed key membership stops the read. No additional query checks a row. If extraction is cancelled during a native stage write, the runner retains the connection lock until the worker exits.

The resolver cannot recover a fraction already truncated by Arrow or rounded by a DuckDB insert. `engine/source_identity.py` compiles the source primary, referenced alternate columns and inputs to destination keys, external IDs and relationships. A task-local scope passes those names to the shared Arrow codec without mutating connector instances or changing the reader protocol. Outside migration, entity schemas mark known primary and foreign keys. Custom Arrow producers must supply the original typed scalar or preserve invalidity and presence on the exact batch. A value already converted upstream cannot be recovered.

SQL, OpenAPI, GraphQL, MCP, OData and YAML use `source_records`. It checks identity inputs before typed arrays or ordinary protocol conversions. YAML joins wide reads only by validated primary values and requires consistent membership. File discovery runs before mapping, so the upload stage keeps loss flags for later selection. Ordinary columns retain protocol decoding. Numeric identities require canonical signed INT64 spelling and range. Text retains whitespace and leading zeros. A supported integer in a text namespace has its exact decimal spelling. Booleans, floating point, decimals and structured values cannot stand in for a scalar key.

The runner consumes independent Arrow bitmaps for omissions and invalid values before padding. Each identity has a fixed schema type even for a null-first batch. Only business columns use integer-to-text widening. A reserved raw column identifies an unsafe input without recording its value in diagnostics. Such rows stay outside rule execution, cleaning, deduplication and projection. Raw alternate indexes preserve conflicts, including an alternate shared with an ownerless row. Automatic normalization skips protected columns in both projection passes and readiness rebuilds. Approved expressions run on validated inputs. Direct omissions can use server defaults and explicit nulls require nullable relationships. SQL catalogs expose default availability without retaining expressions.

A row with a valid source ID and an unsupported representation receives a local `BLOCKED_ON_PARENT` diagnostic and an empty repair payload. Gate 4 cannot submit the placeholder. An unusable primary contributes to the persisted hygiene warning and reconciliation counts without a fabricated record ID. Unsafe extraction withholds parity and completion. Ordinary unresolved references retain their untranslated mapped payload and alternate hashes for Gate 4. Local holds create no refusal, dispatch or compensation entry. An invalid atomic member holds the group.

The raw stage fingerprint binds the ingestion version, identity names, types, primary, blank handling and presence projection. The clean fingerprint also includes business rules and merge settings. An incompatible raw stage requires fresh extraction and clean materialization. No direct execution fallback bypasses staging. A previous submission absent from the validated rows is disputed under the existing history checks. Historical effects require review. The engine does not reconstruct discarded values.

**Repeated physical identities**

DuckDB groups the complete raw entity by its fixed-type primary column before applying rules or building the clean table. The group includes rows already marked invalid. Every occurrence of a repeated non-null key receives a hold, independent of order, page size or Arrow chunking. Even identical projections can hide differences in type, omission or discarded fields. The engine therefore holds identical repeats too. Distinct text keys such as `007` and `7` remain independent. Only eligible distinct IDs reach approved business merges.

For wide YAML reads, one observation per primary key per field request contributes to the assembly. The adapter streams surplus occurrences within that request, including across pages. The assembly retains its validated key for grouped holds. Physical counts include the assembly and each surplus occurrence. Overlapping fields add no rows. Omission outside the owning request supplies no new evidence.

When typed observations disagree, `DisputedRow` clears the executable field and keeps the competing observations separately. This also covers duplicate JSON members inside a single fragment, including surplus rows. The shared Arrow codec carries only disputed identity scalars in per-field batch metadata, independently of presence, invalidity and dispute masks. The engine validates them against the bound source type before comparing spellings. Text such as `008` stays distinct from `8`. Only canonical signed integers can stand for an integer key.

For each entity with referenced alternates the runner creates a disk-backed DuckDB table `competing_<idx>` alongside the raw table. It stores field names and distinct usable spellings per batch, without owners. Normal values stay in the raw stage. Missing or malformed observation metadata on a disputed alternate adds a null marker that disables only that namespace. The table never feeds projection, hygiene, physical counts or publication. The shared lookup combines these vetoes with raw pairs for ordinary inserts, atomic groups, cyclic patches and saved Gate 4 namespaces.

The raw alternate query returns a null owner for every held row with a usable alternate. This veto survives competing valid owners in the in-memory index and the hashed Gate 4 namespace. Eligible merged aliases still identify the approved canonical record. Reprofiling replaces the entity's lineage snapshot. Standard inserts, upserts, atomic groups and deferred patches take their membership from the clean stage.

The runner streams grouped holds to SQLite in batches of at most 10,000 identities. Each addressable ID has one blocked record with an empty payload. `source_hold_counts` adds repeated occurrences beyond the first and anonymous inputs to physical review totals. Reconciliation counts those inputs once each and fails parity. The local grouping uses DuckDB memory and temporary storage. No extra remote read or row-level lookup is required.

The v4 extraction fingerprint binds referenced alternate names and invalidates earlier raw and clean stages. Reuse requires the corresponding competing table for each entity with alternates. Gate 2 previews and readiness rebuilds require a completed current extraction. The SQLite upgrade to `user_version=4` seeds `source_revalidation` from retained intents and record states even on ledgers that finished the v3 check. The runner also marks existing scopes before replacing raw stages. Pending entities cannot publish verified parent keys. A pending run cannot pass reconciliation, enter repair or authorize automatic Undo. An old blocked payload without a write attempt must be supplied again by the new extraction before dependent replay. Each completed entity check lifts its hold after comparing attempts. Individually disputed submissions remain uncertain. A prior Gate 4 run that cannot enter ordinary resume requires review. No automatic correction touches historical destination rows.

Each group within the 10,000-row input chunk has one field set and scalar type per column. The additive nullable `write_intents.migration_digest` binds each standard submission to its scope, mode, key fields, relationship plan, aliases, original references, resolved canonical parents and typed payload. Registration and settlement compare the digest. Restart compares previous attempts by source ID, independent of batching. An identical success skips dispatch and an identical proven refusal may reopen. Removed scopes, missing registered rows, unbound attempts and changed submissions require review. Existing records and destination history are never used to invent a missing digest.

OpenAPI and YAML check the direct or selected resource before allowing retry. Conflicting evidence prevents replay. The engine also checks correlated result identities and optional relationship echoes against each dispatched row, including nulls. A mismatch yields `UNCERTAIN` and an `UNRESOLVED` log entry without publication. Independent verified siblings settle in the same transaction. A fulfilled write without a usable ID retains unknown ownership. Confirmed updates cannot authorize deletion. Outstanding evidence withholds successful parity, dependent release and automatic Undo.

**Ordinary cyclic updates**

Pass 1 retains only deferred fields for the patch phase. `engine/cycle_patch.py` loads canonical publications once per entity and builds an alternate index for each source relationship using the graph lookup path. Pass 2 receives the same approved merge membership as standard inserts. This lets it corroborate aliases against the published crosswalk when a restored stage has no separate lineage rows. Conflicting lineage, ambiguous alternate matches and missing parent evidence cannot fall through to a primary or source ID. A selector must identify a single published row. Both selector and parent conversions use the scalar key and lossless identity contracts. Native constants keep destination semantics. A null relationship needs no second write. One unsafe supplied field holds the entire row.

The logical operation is `cycle_patch`. The existing intent key identifies the canonical input. Nullable `patch_digest` and `patch_issue` columns and a partial index upgrade existing ledgers in place. The digest binds the scope, selector field and typed value, deferred plan, supplied fields, source references, canonical parents and typed payload. The ledger retains the digest and a diagnostic without row bodies. The runner checks for removed scopes before execution. Registration compares the entire phase before releasing any rows. A changed or missing registered operation, lost evidence or earlier applied patch without an intent requires review.

Registration commits eligible rows as `DISPATCHING` and local holds as `UNCERTAIN`. Each bounded Arrow batch contains one exact set of fields. The dispatcher retains its prefix and replay checks. Settlement requires a unique source receipt, matching selector and verified update. SQL requires exactly one affected row. An addressed HTTP update can retain its selector on a consistent 200 or 204. Conflicting identity, creation, error or field evidence prevents success. Each settlement transaction writes the outcomes and only verified `PATCH_CYCLE_FK` entries. The insertion record, aliases, ownership and migration intent remain unchanged.

OpenAPI and YAML decode the complete JSON receipt with duplicate detection before extracting keys, interpreting creation flags or accepting a refusal. A nonempty patch reply returns to the adapter before transport replay. OData checks every supplied relationship field against the submitted type and value in both the direct and wrapped body of each correlated JSON or multipart operation. Contradictions hold the entire changeset without publication or bisection. Empty 204 acknowledgements remain valid.

Settlement stores a nullable `patch_binding` digest on the intent in the same transaction as the compensation entry. It covers the operation digest, scope, source ID, log sequence, selector and exact typed fields. The nullable `wal_entries.patch_origin` distinguishes ordinary updates from independent repairs. Restart and direct Undo compare the two ledgers in bulk within one SQLite snapshot. Each success requires exactly one matching ordinary entry. Restart requires applied status. Undo also recognizes compensated entries from earlier chunks. Unmarked historical entries cannot prove an ordinary success. Existing ownership checks still apply to repair and legacy entries. No history is backfilled.

Matching successes skip dispatch. An identical confirmed refusal can reopen on resume. Incomplete phases stop subsequent waves and prevent completion or repair. Outstanding dispatches and uncertain evidence block resume and automatic Undo. A process exit or failed settlement can conservatively hold every unsettled row in the registered phase, including batches that had not yet reached the connector. Reconcile those rows against destination history before further action. Keep the upgraded reader with the ledger.

#### Gate 4 repair and dependent replay

For rejected inserts the runner retains the untranslated row, including deferred references, in the existing record payload. When a phase has quarantined or blocked inputs it also saves source alternate-key pairs by child entity and field. The SQLite index retains the source primary ID and a digest of the alternate value. This preserves collisions and aliases even after the staging database closes.

At proposal time the healer runs each validated scalar expression locally. The plan binds the input snapshot, mapping, catalog, lineage, alternate namespaces and per-source output digests. Its canonical hash uses an empty embedded `artifact_hash`. Application verifies both hash copies, run and latest decision. The decision digest includes the operator and policy. Explicit automatic approval is available for a new plan. Older artifacts without input evidence cannot authorize writes. Once execution begins, reopening the proposal returns the persisted plan.

`engine/repair.py` validates membership before dispatch, repeats the approved deterministic transformation on remaining inputs and compares its results. It uses the planner and the same bindings as cyclic updates. Published canonical keys require a matching destination, successful intent, record and crosswalk. New repair and dependent publications also require settlement evidence. An alternate namespace with no unique match cannot fall back to a primary ID. The record's `repair_issue` identifies unsafe references and required atomic groups. Gate 4 cannot reconstruct a complete atomic request from individual quarantined rows, so it holds the group and its dependents for review.

| Operation | Durable boundary | Recovery |
| --- | --- | --- |
| `repair` | Register the original input digest, approval, execution digest and patch requirement. Reserve `heal_attempt=1` in the same commit. | Keep the original migration refusal. Never reopen the logical repair, including after a second refusal. |
| `dependent` | Register each newly eligible child using its canonical identity and resolved payload. Use the same settlement and ownership checks as repairs. | Continue from verified parents in planner order. Leave children blocked until every required reference resolves. |
| `repair_patch` | Use the cyclic update ledger with a distinct operation, approval-bound digest and matching compensation origin. | Rebuild deferred references from the published record payload. Skip verified updates. Only an identical proven refusal may reopen. |

Dispatch occurs outside SQLite transactions. Each batch settles claims, disputes, record states, aliases, compensation and intent outcomes together. Repair bindings cover the log sequence, effect, target ID and published payload. Deferred values stay available in the record payload until the verified patch log supplies their destination values for reconciliation. The patch requirement survives an exit between insertion and patch registration.

Resume through Gate 4 after the first repair registration. Ordinary resume cannot redispatch an earlier migration refusal. Outstanding dispatches, uncertain receipts and inconsistent publication or patch evidence require destination review before replay or automatic Undo. Undo accepts verified compensation checkpoints. A known refusal consumes the logical repair attempt but creates no ownership claim. Incomplete operations prevent final parity and completion.

Arrow batches contain up to 1,000 inputs with the same supplied fields and scalar types. Sparse shapes may require more requests. Snapshot, relationship and evidence checks use bulk reads and memory proportional to the relevant run records and parent indexes. Proposal preview adds one local transformation pass. No additional destination probes or services are required.

**Relationship evidence at settlement**

Repair and dependent execution reuse the Arrow rows that contributed to the dispatch digests. After source correlation, each supplied foreign key is compared with any returned value using exact type and value equality. This includes native keys, constants and explicit nulls. A deferred insert sends null even when the saved record retains a source reference for Pass 2. A sparse omission supplies no value to compare. An omitted echo provides no evidence of the stored join. The engine never fills an absent echo from staged data.

A conflict settles as `UNCERTAIN` with an `UNRESOLVED` log entry, no target mapping or ownership, and no release of children through that key. Other independently acknowledged records can settle. OData checks both the outer and wrapped representation before accepting any member of a changeset. The runner withholds the prior migration reconciliation snapshot during outstanding Gate 4 work. Reconciliation cannot certify an unresolved write. Reopening state preserves review and blocks the entire Undo preflight, including deletes for otherwise verified parents.

These checks apply to new receipts. Discarded duplicate members, missing echoes and earlier settled effects cannot be reconstructed from a saved payload or crosswalk. Review suspect historical runs against destination history before Undo.

**Atomic graph execution**

The planner emits one atomic phase per required cycle. `WriteGroup` binds its entity batches to the existing migration intents. The run and a hash of sorted destination entity names identify the group. A second hash covers sorted scopes, canonical IDs, alias sets, transformed rows and resolved relationships. Each relationship binds the child field and input to the parent scope, key field, canonical source ID and value sent for binding. Both columns are nullable for existing ledgers. The partial group index supports lookup on restart. Intent storage contains no row bodies.

Before registration the runner resolves mapped foreign keys using the source relationship and merge lineage. For a promoted alternate key it indexes the staged parent rows separately for that edge. Ambiguous matches cannot fall through to a same-spelled primary ID. Internal references must identify a canonical member of the current group. External references require a canonical crosswalk for the correct destination, a matching successful record and a successful migration intent. Constants and references outside the mapping keep their destination values. Only the adapters construct protocol references, scoped by destination entity.

For external graph references, `EntitySchema.scalar_id_represents` checks the referenced destination field against the primary key, ordered key fields and any primary-key flags. The crosswalk proves only the complete parent ID. A source alternate key may locate that parent, but neither staged values nor a matching string prove a destination alternate value or one component of a composite key. The ledger has no independent evidence for those fields, so a supplied reference to either blocks dispatch. Nullable nulls require no binding.

For each eligible external edge, the runner compiles `schema.ir.identity_converter` once from the destination key and receiving field. Both must be known text or INT64 fields. Text retains its exact spelling within declared lengths. An integer on either side requires a signed 64-bit value whose decimal rendering exactly reproduces the published ID. Thus `007` survives text binding and blocks integer binding even if parent `7` exists. The original ID remains in the relationship evidence. The typed value enters both the payload digest and the Arrow column that adapters serialize. Validation uses cached metadata and parent maps with no additional row queries.

An unresolved relationship blocks all members locally with the field and parent in the diagnostic. The runner supplies no individual repair payload or remote refusal for that hold. Dependent writes wait for successful publication. If a previously registered group loses its parent evidence, the ledger preserves the prior results and marks its intents uncertain. A digest from an earlier version that cannot prove identical relationships also requires review.

Before execution the runner checks that prior groups still occur in the plan. `begin_group` compares all persisted members and their common digest in one SQLite write transaction. A matching success with published canonical keys and record states skips the connector and contributes to reconciliation. A proven refusal permits only the identical group to reopen. A changed group enters review, even after a refusal with an empty compensation log. Individual dispatch, settlement and repair cannot split grouped intents.

The connector receives one request for the group after registration commits. OData checks changeset content IDs and recognizes an unnumbered MIME refusal. The declarative composite adapter requires a matching graph ID, an explicit outcome and consistent reference responses. An explicit rollback may end processing early. A success claim in a rollback receipt requires review.

`settle_group` validates exact entity and canonical ID coverage, including IDs repeated across entities. All members must have verified keys or all must have positive refusal evidence. The shared claim checks run before any mappings are published. Uncertainty or a disputed creation holds every member. A single commit covers all claims, compensation entries, crosswalks, aliases, record states and intents. A failed commit leaves the original dispatch evidence intact. Only after commit may the runner checkpoint and release dependents.

`SUCCEEDED` records acknowledgement. The compensation log remains authoritative for creation evidence and later disputes. Only a `REJECTED` result with reliable `NOT_APPLIED` evidence can skip the compensation log and enter normal repair. `WriteOperationResult.classify` runs at construction, during dispatch checks and again before the ledger selects entries. This catches copies and assignments that bypass model validation. An unproven rejection becomes `UNCERTAIN`, loses any key and creation claim, and receives an `UNRESOLVED` entry in the settlement transaction. A verified prefix can settle independently of an ambiguous suffix. If the dispatcher raises without proof of refusal the full batch stays under review.

Local export validation, a blocked collision and a missing SQL patch key can establish refusal before sending. MCP tool errors require review. Protocol evidence includes trusted GraphQL validation, verified atomic refusals and correlated bulk failures without contradictory write evidence.

YAML checks the configured `result_id_field` and `result_created_field` on failed rows after matching by input signature, external key or declared order. A nonblank ID must echo the same field of that input to be consistent with rejection. A positive or malformed creation flag still requires review. A blank or negative flag cannot explain a different ID. An unmatched failure carrying possible write evidence receives the same surplus check as an unmatched success. The result paths for failed and completed jobs share these rules.

SQL results remain provisional until the SQLAlchemy batch context commits. SQLite can roll back a native transaction while that context stays open. The connector tracks the first result in each native transaction without issuing extra statements. A native constraint error with an unchanged change counter can establish refusal. With `ABORT` the transaction remains active and earlier writes can commit. With `ROLLBACK` the transaction ends, so the connector replaces its earlier provisional results with refusals before another statement can reuse their keys. An `AFTER` trigger using `FAIL` can leave a changed row and an open transaction. That row remains uncertain while verified siblings can commit. Unexplained transaction loss or a commit exception prevents batch publication and leaves the migration intents `DISPATCHING`, including when a commit succeeded but its acknowledgement was lost.

#### Retry and replay decisions

`WriteCapabilities.decide` separates an operation's guarantee from evidence about a particular attempt. The dispatcher checks connector keyword support before calling. It never retries on a signature error after dispatch.

| Evidence for the outstanding operation | Permitted action |
| --- | --- |
| `NOT_APPLIED` with no conflicting status | Retry a transient refusal within the dispatcher budget. Only a confirmed whole-group refusal permits atomic bisection with fresh slice keys. |
| Unknown execution with a trusted keyed replay guarantee and a nonblank key | The HTTP helper may replay the exact buffered request within the same dispatch. Preserve method, URL, key and body bytes including multipart boundaries. Never split this request. |
| Other unknown execution | Stop. Keep the affected writes under review. Neither a retry hint nor header acceptance establishes a guarantee. |

OpenAPI, GraphQL and OData accept `write_policies` by (entity, mode). YAML endpoints use `write_policy` and async job creation uses `create_write_policy`. Defaults grant no permission. Declare `non_application_statuses` only for documented refusals of that entire operation, for example `[429]` when the endpoint rejects throttled requests before execution. A bare outer HTTP error cannot establish OData changeset rollback. Correlated atomic refusals and changeset-level MIME refusals retain their protocol evidence. A throttle inside a changeset requires review.

Enable `guaranteed_keyed_replay` only when the service deduplicates and returns the original outcome for the full retry window. YAML `supports_idempotency_key` controls header transmission alone. The HTTP helper freezes JSON bytes before sending and limits replay to buffered bodies on transient transport failures and selected timeout, throttle and server responses. It stops on redirects and never drops a key. A refusal after possible execution remains uncertain. Authentication can refresh once after a 401. OData requires an explicit token challenge for CSRF refresh. Reads keep their own redirect and retry handling.

`connectors/http_receipts.py` decodes response bytes with `strict_json` and caches the result on that response. Duplicate members, malformed documents and non-finite numbers, including exponent overflow, invalidate the evidence. A mutation challenge or transient response must be empty or contain only recognized diagnostics and consistent refusal flags before another send. Both OAuth challenge checks use this guard. Configured resource and creation selectors also run before accepting a refusal. A contradictory 401 cannot attest to an unapplied batch. A contradictory 429 cannot consume a retry or reopen a completed prefix. Unrecognized refusal envelopes require review.

OpenAPI inserts and YAML inserts and upserts use the same single-resource contract. Check explicit `success`, `applied`, `created` and error evidence in the receipt and configured resource envelope. Compare direct and configured keys and any declared client-assigned key. An insert normally requires HTTP 201 and a verified key to claim creation. YAML may declare a creation selector. A confirmed update carries no delete rights. Unproven ownership remains unknown. A supported empty acknowledgement can use a declared client key. A malformed explicit key cannot authorize that fallback. Business columns on other protocols do not become generic outcome flags.

**YAML write selectors.** For insert, upsert and addressed patch, `connectors/yaml_receipts.py` reads field names and literal indices from the compiled JMESPath syntax tree. The installed library extracts values. A walk of the same path on the strictly decoded response supplies the root, intermediate objects and selected resource for validation. Only objects on that chain supply evidence. Equal values elsewhere, sibling array elements and unrelated business objects do not identify the resource.

| Configuration | Contract |
| --- | --- |
| `result.key`, `result."key"`, `"result".key` | Identical validation. Quoted identifiers can include spaces, punctuation, literal dots and escaped quotes. |
| `result.items[0]."record-id"`, `items[-1].id`, `[0].id` | Fixed indices select one object. A root array must contain one representation. Invalid indices and malformed containers require review. |
| `id_jmespath` with `created_jmespath` | Use distinct scalar fields on the same object or its enclosing chain. For example, `result.key` and `result."new flag"` may describe one creation. A root creation flag can also qualify a nested key. |
| Fallbacks, functions, pipes, projections, slices, terminal indices and paths into separate objects or different array elements | Configuration validation fails before a write. Supply a field path to a single resource and, when needed, an explicit creation field on that chain. A computed value alone cannot establish ownership. |

`CreationReceipt` compares the configured key, direct primary keys and any declared client or addressed patch key. Every applicable layer must agree on success, application, errors, creation and supplied relationship echoes. Patch checks cover the submitted fields even when the template lacks relationship metadata. An explicit null selector value cannot use a fallback. A missing identity in a nonempty response requires review unless the declared client key or patch address establishes it. Missing optional creation evidence leaves ownership unknown. A consistent patch acknowledgement can only confirm an update.

The same paths guard refusal and retry, including diagnostic fields that double as configured keys. Each item in a diagnostic list must be safe. Genuine challenges and proven refusals retain their retry rules. Contradictions settle as uncertain under the existing Gate 4 recovery contract. Neither restart nor Undo can act on the disputed key. Operators must review historical receipts and omitted echoes against destination history when actual stored relationships are in doubt.

The two bundled YAML connector profiles use simple `id` write selectors. Read, probe, async job and OData selectors retain their separate contracts. A bounded cache reuses compiled paths outside row loops. Strict decoding and diagnostic classification are cached per response. Additional checks scale with path depth and submitted relationships within existing Arrow batches. They add no per-row database queries, destination verification calls or deployment dependencies.

Async job creation, upload and close have distinct keys when enabled. YAML evaluates `job_id_jmespath` on the creation response and accepts a string or integer, including zero. The value must fit one nonempty URI path segment without whitespace, escapes or dot traversal. Invalid JSON or identity leaves the submitted rows uncertain and stops all further requests for that job. Neither an invalid receipt nor a failed upload or close can restart creation. These checks run within the existing durable dispatch interval. They grant no automatic replay after process loss.
A first OpenAPI insert refused with HTTP 401 can attest that later rows were never sent. The optional YAML `processed_count_jmespath` must identify a trusted processed count on a terminal failed job. Only integer zero with no returned rows can confirm an empty job. A failed job label, error message or missing result file alone cannot authorize replay.

Resume checks outstanding intents alongside unresolved log entries. An outstanding dispatch prevents applying even an earlier repair plan. The API and runner read both ledgers from one SQLite snapshot before Undo. A pending dispatch blocks every mutation even with zero compensation entries. Confirmed rejection and genuine empty runs can still have an empty Undo.

Correlation identifies the submitted input. Acknowledgement describes fulfillment. A destination key links the input to a resource, and the effect records whether that resource was created. These checks are independent. The shared `WriteOperationResult` classifier runs on construction and when matching results, including completed prefixes and combined responses.

| Standard write evidence | Publication and recovery |
| --- | --- |
| HTTP 202 without verified completion, 3xx write response, 408, server error or explicit uncertainty | Keep `UNCERTAIN`, discard any apparent key and creation claim, and persist `UNRESOLVED`. A job ID cannot identify a completed record. |
| Confirmed fulfillment without a verified key, including a bodyless 204 insert | Keep the intent `SUCCEEDED` and log `UNKNOWN` with an empty target ID. Quarantine the record for review. A partial SQLite index includes these writes in resume and repair checks. |
| Fulfillment with a verified key | Publish the crosswalk and release eligible children. Only independent creation evidence can authorize deletion. |
| Confirmed rejection | No applied write or compensation entry. Existing rejection and repair rules apply. |

The first two cases block automatic Undo, blind resume and repair of the affected input across restart. Neither supplies a mapping. Recovery depends on retained evidence. Previously guessed nonempty keys and historical rejections cannot be distinguished retroactively.

HTTP adapters accept nonblank string or integer resource keys. YAML insert and upsert endpoints can declare `client_assigned_id: true` only when the destination guarantees that the submitted primary key identifies the fulfilled resource. The option defaults to false and does not turn an external lookup value into a resource key. A known resource addressed by a relationship patch can retain its key. A 204 alone provides no creation evidence.

The shared HTTP request helper overrides redirect following for each write, including a send after credential refresh. A 303 cannot turn a receipt GET into a mutation result. A 307 or 308 cannot replay the request body. A write redirect requires reconciliation. Configure the canonical destination URL directly. The existing guarded client follows read redirects with SSRF checks on each hop. GraphQL introspection, queries and YAML read operations can explicitly identify reads even when using POST. Retry eligibility and read semantics are separate.

OData indexes JSON responses by request ID and multipart responses by Content-ID. The MIME parser unwraps nested changesets and checks header consistency. For multiple operations the complete ID set must match exactly once before results are put in request order. A standard single-operation reply may omit its ID without proving creation. Graph successes require explicit IDs. An explicit mismatch, mixed acceptance and refusal, or ambiguous status holds the group for review. A single unnumbered multipart changeset refusal or complete correlated rejection can support bisection of standard batches. Required cycles stay intact. Creation evidence separately requires a matching ID, HTTP 201 and all key components.

Standard and graph writes share OData receipt checks. Duplicate JSON fields, an outer error alongside batch responses, conflicting key components across the body and its `d` wrapper, or a creation claim in a refusal invalidate the changeset. Correlation IDs are separate from resource keys. An unnumbered multipart refusal is checked against every participating entity's keys before it can authorize bisection. A configured HTTP refusal cannot override conflicting subresponses. Uncertain outcomes reach the ledger without keys or creation claims.

GraphQL treats parse or validation errors with explicit request error codes, absent data and no execution paths as pre-execution refusals. Payload errors require a trusted set of non-application codes for that entity and mode. Only configured mutations request the code field. Every error must match, with no object, execution error or prior ambiguous send. A message and field path alone can also describe a failed receipt after commit. An execution error can follow a commit, including a failure reading a nested resource ID. Its path identifies the affected mutation alias. Other aliases with reliable results can settle independently. Missing objects or keys, contradictory replies and null payloads require review. Errors that cannot be attributed safely hold the batch. A verified sibling key alone supplies no creation evidence.

YAML jobs index normalized external keys or echoed input fields across both result streams. Each match must be unique on both sides. Empty streams and contradictory results cannot establish a mapping. A surplus success with no unresolved input makes the batch unsafe. The optional boolean `results_in_input_order` defaults to false. Enable it only when the service guarantees original order. Positions can resolve absent or identical echoes for a complete success-only or failure-only insert stream when all available signatures agree. Separate streams cannot reconstruct their interleaving. Duplicate external keys remain ambiguous even with this option.

Dispatch and graph execution check returned source IDs against submitted canonical IDs before expanding merge lineage. Unresolved inputs remain in review and cannot release children. The runner checks the persisted log before resume, completion and Undo. Repair excludes unresolved inputs even when replaying a previously approved plan. Operators must reconcile these writes against destination history. Upgrading cannot reconstruct missing acknowledgements from earlier runs.

For partial retries the dispatcher verifies a one-to-one match against the leading rows still outstanding. A nonempty prefix requires at least one completed request and at most one per row. A bulk request can cover multiple rows. Retry offsets advance by requests while the submitted table advances by rows. Malformed coverage stops that slice without replay. A uniquely matched ambiguous reply stays in the prefix under review while a later rate-limited suffix may retry with positive evidence of refusal. Dispatch rechecks the combined response against the original submissions.

The ledger checks creation claims in indexed batches scoped to run, destination entity and destination ID. Distinct canonical creators invalidate the disputed mappings in the transaction that records the writes. Earlier records enter quarantine, aliases lose their mappings and the disputed ID remains in the log for review. Only the checked results reach mapping publication in normal execution, graph writes, repairs and dependent replay. Aliases of one canonical creation produce no extra claim. The first index build also checks existing pending claims. Undo independently rejects repeated pending creations for one destination before counting compensation. This cannot reverse work already released before a contradiction became visible.

`WriteOperationResult.effect` defaults to `UNKNOWN`. Adapters report `CREATED` only for a confirmed creation with an exact target key. They can report `UPDATED` for existing rows. A lookup may select a route but cannot authorize deletion. Sequential connectors can attach completed prefix results and a request count to a transient error. The dispatcher retains those outcomes, slices the outstanding rows and passes the request offset so row and job idempotency keys remain stable.

| Destination | Evidence and limits |
| --- | --- |
| SQL | A plain insert must affect one row and return a single primary key. SQLite checks the live table definition for replacement policies and virtual tables. Ignored writes, composite keys and uncertain row counts cannot authorize deletion. |
| OpenAPI, OData and YAML HTTP | Create responses require HTTP 201 and an explicit resource key. OData also checks the batch content ID and complete key. Graph writes use individual subresponses. A YAML endpoint can declare a boolean `created_jmespath` for explicit results. An upsert without explicit evidence stays unverified. |
| YAML jobs | `result_created_field` identifies a trusted result column. Only boolean true or its CSV equivalent with a returned ID can establish creation. False indicates an update. Missing or invalid flags and ambiguous external-key matches cannot authorize deletion. Configure only server-generated result fields. |
| File export | A staged append creates a row. Compensation addresses the exact internal target key and refuses duplicate matches. |
| GraphQL, MCP and older plugins | Generic success and ID responses provide no reliable creation evidence. These writes default to unknown. |

The standard settlement and `StateStore.append_write_results` share the same claim checks and SQLite `wal_entries.action` values. Old `INSERT` entries remain unverified. Unknown actions fail closed. The additive intent table and indexes need no historical rewrite. Older readers cannot check pending intents. Keep the upgraded reader with the ledger.

The API and runner use the same preflight over pending entries. Each cycle patch needs a preceding creation for that run, entity, source and destination ID. Any unsafe entry blocks all patches and deletes. An attempted Undo persists `ROLLBACK_BLOCKED` with counts and recovery guidance. The report suppresses retry controls. For eligible runs the runner checkpoints confirmed chunks, stops at incomplete prerequisites and resumes outstanding work in dependency order. Repair and Undo share the manager's run lock.

### Verified compensation and rollback outcomes

**Original destination and live selection**

Gate 1 records the catalog and rollback plan. A catalog can be refreshed and does not by itself identify a connection. Before execution the runner projects the selected entities into frozen `DestinationIdentity` values. Each contains protocol, collection, ordered key fields, scalar types and length limits, and an adapter fingerprint. Only the fingerprint of address details is stored. The SQLite `destination_identities` table seals this projection per run and entity. Resume compares it again. Gate 4 checks both the approved catalog and the live destination before writing.

The write transaction computes `wal_entries.address_binding` over the projection digest, run, sequence, action, entity, exact destination ID, source ID and typed patch fields. This covers graph and repair publications through the same log insertion path. Preflight verifies the pending set before discovery. The connector refreshes its catalog once per attempt, including explicit retries. The runner compares each pending resource and scopes the matching contract to the asynchronous operation. The adapter validates the actual selector before dispatch. Receipts carry the contract through native and fallback dispatchers. Checkpoint digests include the original address binding. A previously recorded ID, status or refreshed catalog cannot create missing write-time authority. Legacy rows retain their data and require review when this evidence is absent.

* OpenAPI maps a single whole-segment template under the original collection. The placeholder must match the case-sensitive primary field or a required path parameter must explicitly map it with `x-primary-key` equal to that field name. The property supplies the type for an exact undeclared placeholder. Path and operation declarations must agree, including local parameter references. Unsupported styles, incomplete declarations, multiple competing templates and literal collisions block dispatch. The same selector protects forward cyclic PATCH. Text keeps its spelling and is encoded once. Slash, backslash and dot segments are unsupported.
* SQL records the database, default schema, table and ordered native primary key types. SQLite also records the declared types and primary index collations. Only an exact scalar primary key can address the SQL operation. SQLite batches check the schema version inside the DML transaction and reject temporary shadows before testing absence. Unrelated column additions between attempts leave this contract intact.
* YAML binds the declared write and compensation paths, methods, ID selectors, bulk parameters and evidence codes. Live catalogs bypass seeded caches on Undo. OData binds the entity set, underlying type and ordered EDM key declarations. GraphQL requires the adapter's scalar ID convention. MCP includes explicit tool bindings and their pinned schemas. In-process sessions and in-memory databases use instance-specific identities. File export binds the staging generation, physical table and hidden text selector. A replacement stage cannot authorize recovery.
* Connection fingerprints cannot distinguish a restored database at the same address with identical key semantics, tenant changes hidden behind a profile, undeclared server routing or reuse of a deleted key. The ledger assumes trusted local storage and accurate metadata. Operators must review these cases. A remote schema change after discovery cannot be locked across a network request.

**Receipt values and historical effects**

The immutable projection compiles a value check using `schema.ir.identity_converter` and caches the digest separately. Neither changes the serialized contract or its historical hash. Integer selectors must round-trip through signed INT64 with identical decimal spelling. Receipt JSON decoding retains the sign of bare negative zero so it cannot become a canonical integer selector. Text retains whitespace and leading zeros within declared limits. A structured key must match the complete ordered `EntitySchema.encode_key` representation. Extra separators, missing components and lossy conversions fail. Ordinary scalar relationships still require a single proven field. A connector may expose key semantics without an address. That projection can reject invalid values but cannot bind a destructive operation.

`StateStore` validates successful keyed receipts before inserting ownership evidence, including Gate 4 repairs and dependent retries. Invalid values settle as `UNCERTAIN` with an `UNRESOLVED` log entry and no published aliases. Independent siblings remain settled. Atomic groups check every member before the first claim. A bodyless fulfilment still has no executable key. Parent selection checks retained values, and resume and repair hold disputed historical publications.

Undo checks values in the same preflight snapshot as original bindings, before any cyclic reference clear or deletion. The task-local contract also guards request construction for bounded batches, singles and fallbacks. Invalid historical checkpoints earn no verified credit. The original log, event history and migration snapshot remain available for review. Resolve disputed effects against destination audit history and backups. A canonical but incorrect acknowledgement can be internally consistent, and a later count mismatch alone cannot identify which creation to revoke.

**Bulk result evidence**

The YAML adapter decodes CSV bytes strictly using the declared charset or UTF-8. It validates quote boundaries before strict CSV parsing because the standard reader accepts quotes inside bare fields. A newline-preserving stream, unique nonblank headers, the configured result column and exact-width pairing protect the original values. A header-only stream can echo submitted fields without the result column. A missing companion stream or structural error cannot establish success or rejection for an executed chunk. The failed-job contract still allows a confirmed zero processed count with both result endpoints absent. A successful receipt contradicts such a zero. Correlation and chunk retry keep their existing independent boundaries.

New YAML contracts bind a strict receipt marker into the WAL digest. Earlier address hashes omitted the bulk route, result format and raw bytes. Even a current single-resource profile cannot prove which parser produced an existing YAML write. Such history requires review before reuse, including after a prior compensation checkpoint. The crosswalk labels affected records for review. Other adapters retain the previous digest representation. No stored receipt or audit report is backfilled.

**Current verification**

The runner tracks execution and destination evidence separately. Entity and aggregate `verification_status` values are `VERIFIED`, `FAILED` or `UNAVAILABLE`. Only verified parity can pass. Execution can reach `COMPLETED` with unavailable verification when no holds or known failures remain. The existing parity event carries the outcome. A confirmed mismatch fails execution and quarantine takes precedence for unresolved writes.

A scoped verifier returns an independent count or `None`. The latter never falls through to counting a whole collection. YAML requires a declared read, and MCP must identify a read-only tool. Without a scoped verifier the reconciler filters independently read records by exact run keys. Export uses the whole isolated stage. Numeric and relationship checks use destination fields from streamed batches when required. These extra reads can scan a collection and two reads need not share a snapshot. Count disagreement between reads prevents verification. No precision or currency policy changes.

The expected-key index holds one observed flag per exact identity. Repeated observations anywhere in a collection fail the target and suppress its numeric and relationship checks, including references from other tables. The reported count includes each observed expected identity once. The YAML, OpenAPI and OData probes exhaust pages even after reaching the requested count. SQL reads primary keys with exact post-filtering. A separate field scan receives a fresh coverage index. For multiple mappings to one target, DuckDB stages the mapping keys, reads the destination union once per scan and uses semi joins to scope each mapping while retaining the parent union. Merge aliases share their canonical target key.

New reports carry coverage version 1. For earlier availability-aware reports the ledger projects uncertain historical passes as unavailable. It can retain independently proven single-row coverage, SQL primary key checks and distinct HTTP key probes without separate numeric totals. Historical page counts cannot distinguish a complete read from repetition hiding missing keys. The original event stream and serialized report remain audit records.

Unknown observations use `actual_target_rows=null`. HTML, PDF and Studio label acknowledged writes separately and omit an unsupported percentage. The current view treats reports predating the availability marker conservatively because their counts lack provenance. `HITLLedger.get_reconciliation_report` retains the original audit data unchanged.

`StateStore.reconciliation_current` checks run state, Undo diagnostics, the compensation log and compensated record states. The manager and certificate generator suppress the current report when Undo has started or needs review. Both renderers use the same summary and omit stale table metrics. Studio requires an explicit pass and labels the migration-time event as history. The original reconciliation remains available in the audit ledger. Retiring verification does not change retry eligibility. Only proven refusals and unsupported operations can reopen automatically on an explicit retry.

Creation ownership answers whether the run may address a record. A separate receipt establishes what Undo achieved. The runner retains the source validation, intent, publication, repair and patch checks above, clears cyclic references, then deletes in reverse dependency order. Each incomplete wave stops all dependent waves.

`CompensationReceipt` binds the destination contract, entity, action, destination ID and exact set of fields being cleared. The adapter owns protocol interpretation. The shared dispatcher buffers native callbacks and checks receipts against the submitted membership and the returned success and failure sets. Omitted, duplicate, additional, overlapping or misaddressed results invalidate the chunk. A valid partition can retain independently verified siblings. A silent return or exception gives no positive evidence.

| Evidence | Checkpoint and recovery |
| --- | --- |
| `VERIFIED` | The operation proved its required effect. Resolve the log entry and mark the source record compensated only for deletion. |
| `ABSENT` | A trusted record-specific contract proves the requested key is absent. Resolve deletion only. |
| `NOT_APPLIED` | A reliable refusal before execution leaves the operation pending and eligible for an explicit retry. |
| `UNSUPPORTED` | No operation was dispatched. Check the binding, resource path or supported selector before retrying. |
| `UNCERTAIN` or outstanding `DISPATCHING` | Keep the original entry applied. Block automatic Undo and blind replay. Inspect destination audit history and backups. |

**Protocol evidence**

* MCP requires a bound, registered tool and the same unique live schema hash. Validate arguments and declared structured output against pinned schemas locally with external reference retrieval disabled. Accept an exact `{"deletedId":"A"}` or `{"updated":{"id":"A","parent":null}}` for these example operations. Structured content and a single strict JSON text block must agree when both exist. Tool errors, argument echoes and ambiguous content cannot authorize a checkpoint.
* GraphQL sends one mutation per selector. Delete selects `deletedId`. Update requests the addressed object ID and every cleared field. Include the configured error list when advertised. Require the exact operation and expected result, HTTP 200 and no application errors. Only explicit pre-execution validation or parse refusals without data can reopen. Duplicate members, null or partial results and unrelated IDs remain uncertain.
* OpenAPI, OData and YAML require a supported operation on an addressed resource. An empty HTTP 204 on that operation is sufficient. A 200 representation must establish the delete or return the correct resource key and explicit nulls for every intended field. A generic 404 or 410, exception message, authorization failure or missing metadata proves no record absence.
* YAML bulk deletion requires a strict array of uniquely identified outcomes covering the entire submission. Positions and aggregate status cannot supply missing evidence. Declare `absent_codes` or `refusal_codes` only for documented per-ID guarantees. Empty 405 permits the declared individual operation. No verification GET is required for trustworthy receipts.
* SQL checks exact canonical keys in bounded groups and reads back the deletion or null postcondition within the transaction. Release evidence only after commit. A missing patch target is unresolved. File export checks the internal key, staged table and all requested columns.

**Durability and cost**

The dispatcher limits each registration to one connector chunk. SQL supports 500 keys, declarative batches at most 200, OpenAPI and OData 100, and the shared fallback defaults to 200 with eight concurrent operations. Smaller configured limits apply. Before dispatch, SQLite compares the pending entries and stores `undo_evidence=DISPATCHING` plus an `undo_binding` digest over log identity, run, sequence, action, source, destination, patch fields and evidence. No remote call holds a ledger transaction. Settlement checks the dispatch again and commits the new evidence, binding, compensation statuses and record updates together. A failed settlement retains the original dispatch. Final preflight checks every requirement before completion.

The additive columns and partial index require no external service. Two bulk transactions per chunk cover registration and settlement. Each includes a membership read and keyed updates. The current plan and summaries scale with the number of entries, while active requests and buffered acknowledgements are chunked. The engineering log records traced costs.

Unbound historical compensation and detectable interrupted legacy attempts require review. The upgrade preserves recorded actions and statuses, and never reconstructs ownership or retries an old uncertain effect. Status reports and certificates withhold unverified completion. Previously exported reports, recorded events, discarded evidence and attempts with no durable trace cannot be repaired retroactively.

Recovery still requires the correct destination and connector. The ledger cannot detect later key reuse, restore prior field values or make a remote commit and a local checkpoint atomic. Review external side effects and uncertain acknowledgements using the destination's audit history or backups.

The intent ledger assumes a single active owner per run and retained SQLite storage. Losing the database or replacing an ephemeral volume loses its evidence. Earlier graph submissions without durable evidence cannot be reconstructed. A destination can omit relationship echoes or change values after acknowledging them. Existence checks alone cannot prove the intended join. A source that already discarded a field or normalized its spelling cannot supply that missing evidence later. Historical mutations without receipts cannot be verified retroactively. Inaccurate refusal or replay declarations, expired key retention and interrupted subrequests remain risks. Additional execution paths and a manual resolution interface are separate work.

## 4. Security, Multi-Session Isolation & Zero-Data-Retention Posture

- **Session Ownership Isolation (`X-GTADX-Session`):** Every connection, staged upload, export, migration run, audit certificate, and WebSocket event stream is strictly scoped to its owning browser session. Cross-session probes return `HTTP 404` (`4401`/`4404` on WebSockets).
- **WebSocket Single-Use Tickets:** WebSocket upgrades authenticate via short-lived (`30s`), single-use opaque random tickets issued by `POST /auth/ws-ticket`, ensuring passcodes never appear in proxy URL logs.
- **Passcode Brute-Force Rate Limiting:** `POST /auth/passcode` and `X-GTADX-Passcode` verification enforce constant-time comparison and trigger `HTTP 429` after 10 failures per IP within 300 seconds.
- **DuckDB & SQLite Concurrency Safety:** `StateStore` and `HITLLedger` share a re-entrant `threading.RLock()` over WAL-mode SQLite, flushed with `PRAGMA wal_checkpoint(TRUNCATE)` on clean `lifespan` shutdown alongside automatic cleanup of ephemeral staging directories.
- **SQL & Export Hardening:** Dynamic SQL column identifiers are escaped via `_quote_ident`, spreadsheet outputs neutralize Excel formula prefixes (`=`, `+`, `-`, `@`), ZIP archives sanitize entry paths, and `BusinessRuleEngine.preview_impact` aggregates counts inside DuckDB before sampling up to 10 redacted rows.
