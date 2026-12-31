# GT-ADX Deployment Guide

GT-ADX uses strictly vendor-neutral configuration (`GTADX_*` and `NEXT_PUBLIC_API_BASE_URL`), so the same codebase runs unchanged across local development, free cloud previews, self-hosted Docker Compose, or enterprise cloud clusters.

> **Important Worker Rule:** Always launch the FastAPI backend with `--workers 1`. Uploaded file connectors, ephemeral export staging, and WebSocket event buses live in-process.

### Retaining financial verification evidence

Deploy the backend and Studio together. The optional mapping controls use the existing single worker, SQLite ledger and DuckDB staging directory. They add no service, package or environment setting. Opening the ledger adds a nullable `financial_digest` column to `write_intents` and creates `financial_snapshots` for reports. Existing runs retain their original evidence. New controls require schema approval before transfer.

The v3.41 ledger upgrade adds nullable numeric settlement and report digests, archives replaced reports in `reconciliation_history` and preserves existing financial snapshots in insertion order. Allow local disk space for the snapshot table migration and one archived report per replacement. Use the existing backup procedure before upgrading. No endpoint is contacted to upgrade a ledger or view a report. Historical unitless checks with unknown arithmetic show unavailable verification. An explicit recheck needs retained, verifiable settlements and independent read access to the original destination. It never retries transfer writes.

For restartable runs, retain the ledger and run-specific staging files together on protected storage and follow the existing retention policy. Budget space for retained amount and currency fields and a snapshot per reconciliation. Loss of approved inputs or settlement evidence can require review. A write-only destination cannot supply independent financial verification.

---

## Option 1 — Free Cloud Preview (Vercel Frontend + Render Docker Backend)

Ideal for sharing a live browser preview with stakeholders at zero infrastructure cost.

### A. Deploy Backend on Render (Free Docker Web Service)
1. Push your repository to GitHub (the included `render.yaml` and `Dockerfile` are ready).
2. In Render Dashboard, select **New -> Blueprint** (or **New -> Web Service -> Docker** pointing to `Dockerfile`).
3. Confirm single-worker command (built into `Dockerfile`):
   `uvicorn gtadx.api.app:app --host 0.0.0.0 --port ${PORT:-8000} --workers 1 --proxy-headers`
4. Set environment variables in Render (**Environment** tab):
   - `GTADX_ENV=production`
   - `GTADX_STATE_DB=/tmp/gtadx/state.sqlite`
   - `GTADX_TEMP_DIR=/tmp/gtadx/staging`
   - `GTADX_DUCKDB_MEMORY_LIMIT=200MB`
   - `GTADX_DUCKDB_THREADS=1`
   - `GTADX_ALLOW_PRIVATE_NETWORK=false`
   - `GTADX_MAX_UPLOAD_MB=25`
   - `GTADX_CORS_ORIGINS=https://<your-vercel-app>.vercel.app`
   - `GTADX_PUBLIC_BASE_URL=https://<your-render-service>.onrender.com` *(recommended behind reverse proxies so 1-click OAuth callback redirect URIs match `https://`)*
   - `GTADX_ACCESS_PASSCODE=<strong-preview-passcode>` *(optional but strongly recommended for public preview URLs)*
   - `OPENROUTER_API_KEY=<optional-key>` *(if left unset, GT-ADX automatically uses zero-cost deterministic mapping & rule compilation)*
   - *(Optional 1-Click OAuth)* Set `GTADX_OAUTH_<ID>_CLIENT_ID` / `_CLIENT_SECRET` (or `GTADX_OAUTH_PROVIDERS` JSON) alongside public templates in `src/gtadx/profiles/oauth_templates.yaml`; set the provider's Authorized Redirect URI to `https://<your-render-service>.onrender.com/auth/oauth/callback`. Optionally set `GTADX_OAUTH_<ID>_INSTALL_URL` (strictly `https://`, e.g. `GTADX_OAUTH_SALESFORCE_INSTALL_URL`) to surface a one-click first-time app install link under the OAuth sign-in button.
5. Health check path is `/health/ready`.

### B. Deploy Frontend on Vercel
1. In Vercel, import the same GitHub repository and set **Root Directory** to `frontend`.
2. Framework preset: **Next.js** (uses `pnpm install` & `pnpm build`).
3. Add environment variable:
   - `NEXT_PUBLIC_API_BASE_URL=https://<your-render-service>.onrender.com`
4. Deploy. Update `GTADX_CORS_ORIGINS` on Render if your Vercel URL uses a custom domain (HTTPS frontend automatically upgrades WebSockets to `wss://`).
5. When the free Render container wakes from idle sleep (~15 minutes), the frontend shows `"Starting engine..."` and retries `/health` automatically for ~45 seconds before timing out.

---

## Option 2 — Local or VM Docker Compose

Run the full stack cleanly anywhere Docker is installed:

```bash
# Optional: export GTADX_ACCESS_PASSCODE="team-passcode"
docker compose up --build
```

- Frontend Studio: `http://localhost:3000`
- Backend API & Readiness Probe: `http://localhost:8000/health/ready`

For standalone container builds of the Next.js UI outside Vercel, `frontend/Dockerfile` sets `NEXT_STANDALONE=true`.

---

## Option 3 — Enterprise Cloud (AWS ECS/Fargate, Azure Container Apps, GCP Cloud Run, Client BYOC)

Use the root `Dockerfile` and `frontend/Dockerfile` unchanged:

1. **Image Build & Registry:** Build and push both images to ECR, ACR, Artifact Registry, or private OpenShift/harbor registry (`docker build -t gtadx-api .`).
2. **Container Sizing:**
   - Recommended minimum for backend: **1 vCPU / 1 GB RAM** with `GTADX_DUCKDB_MEMORY_LIMIT=512MB`, `GTADX_DUCKDB_THREADS=2`.
   - For high-volume migrations (>1M rows), scale RAM to **2–4 GB** and adjust `GTADX_DUCKDB_MEMORY_LIMIT=1500MB`, `GTADX_DUCKDB_THREADS=4`.
   - Keep replica count at **1** unless external shared staging/session routing (`sticky sessions`) is configured at the load balancer.
3. **Private VPC / Database Connectivity:**
   - When deployed inside a client's private VPC to connect to internal ERP/SQL databases, explicitly set `GTADX_ALLOW_PRIVATE_NETWORK=true` and restrict ingress via internal VPN / SSO reverse proxy (ALB + Cognito/OIDC, Azure EasyAuth, or IAP).
4. **Secrets Injection:** Inject `GTADX_ACCESS_PASSCODE`, `GTADX_VAULT_MASTER_KEY`, `OPENROUTER_API_KEY`, and optional `GTADX_OAUTH_*_CLIENT_SECRET` values from AWS Secrets Manager, Azure Key Vault, or GCP Secret Manager as environment secrets—never commit secrets into manifests or Git. Set `GTADX_PUBLIC_BASE_URL` to your external load balancer origin when enabling interactive OAuth popups.
