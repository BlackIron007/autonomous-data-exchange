import fs from "node:fs";
import path from "node:path";
import type { ReactNode } from "react";
import { act, fireEvent, render, renderHook, screen, waitFor, within } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";
import { ErrorBoundary } from "@/components/studio/ErrorBoundary";
import { Step1Connect } from "@/components/studio/Step1Connect";
import { Step2MatchFields } from "@/components/studio/Step2MatchFields";
import { Step3CleanReview } from "@/components/studio/Step3CleanReview";
import { Step4TransferReport } from "@/components/studio/Step4TransferReport";
import { StudioWorkspace } from "@/components/studio/StudioWorkspace";
import { LiveEngineTransport } from "@/lib/transport/liveClient";
import { useRunEventStream } from "@/lib/transport/useRunEventStream";
import { EntitySchema, RunEvent, RunSummary, StudioTransport } from "@/types/studio";
import { MockStudioTransport } from "./mockStudioTransport";

const BANNED_JARGON_TERMS = [
  "Tarjan SCC",
  "Jaro-Winkler",
  "DuckDB",
  "Canonical Schema IR",
  "WAL",
  "SSRF",
  "S256 PKCE",
  "Gate 1",
  "Gate 2",
  "Gate 3",
  "Gate 4",
  "SHA-256",
  "BLOCKED_ON_PARENT",
  "key_map",
  "Connection ID",
  "Arrow",
  "Payload",
  "Introspect",
];

function walkSourceFiles(dir: string): string[] {
  const results: string[] = [];
  for (const entry of fs.readdirSync(dir, { withFileTypes: true })) {
    const full = path.join(dir, entry.name);
    if (entry.isDirectory()) {
      results.push(...walkSourceFiles(full));
    } else if (/\.(ts|tsx|css)$/.test(entry.name)) {
      results.push(full);
    }
  }
  return results;
}

function assertNoBannedJargonInPrimaryUI(container: HTMLElement, stepLabel: string) {
  const text = container.textContent ?? "";
  for (const term of BANNED_JARGON_TERMS) {
    const escaped = term.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
    // Word-boundary check for short acronyms like WAL, SSRF, Arrow so we don't match unrelated substrings like "allowing" or "narrow"
    const pattern =
      term.length <= 6 && /^[A-Za-z]+$/.test(term)
        ? new RegExp(`\\b${escaped}\\b`, "i")
        : new RegExp(escaped, "i");
    expect(
      pattern.test(text),
      `Banned developer jargon "${term}" leaked into primary UI at ${stepLabel}`
    ).toBe(false);
  }
}

describe("GT-ADX 4-Step Commercial Studio", () => {
  it("contains zero Unicode emojis, zero demo/sandbox code, and removes legacy dead files", () => {
    const srcDir = path.resolve(__dirname, "..");
    const files = walkSourceFiles(srcDir);
    expect(files.length).toBeGreaterThan(5);

    const emojiPattern = /\p{Extended_Pictographic}/u;
    for (const file of files) {
      const content = fs.readFileSync(file, "utf-8");
      expect(emojiPattern.test(content), `Unexpected emoji found in ${file}`).toBe(false);

      // Outside this test file, ensure zero references to sandbox/demo mode
      if (!file.endsWith("studio.test.tsx")) {
        expect(content).not.toMatch(/Interactive Client Sandbox/i);
        expect(content).not.toMatch(/sandboxClient/);
        expect(content).not.toMatch(/seed-sample-run/);
        expect(content).not.toMatch(/\bVERCEL\b/);
        expect(content).not.toMatch(/\bRENDER\b/);
      }
    }

    const legacyPaths = [
      "lib/transport/sandboxClient.ts",
      "components/shell/ExecutiveCommandBar.tsx",
      "components/shell/CommandPalette.tsx",
      "components/shell/HitlGovernanceHud.tsx",
      "components/canvas/PipelineCanvas.tsx",
      "components/canvas/StageNodes.tsx",
      "components/canvas/DirectionalEdge.tsx",
      "components/drawers/DrawerShell.tsx",
      "components/drawers/ConnectDrawer.tsx",
      "components/drawers/SchemaGraphDrawer.tsx",
      "components/drawers/PreflightHygieneDrawer.tsx",
      "components/drawers/CutoverAuditDrawer.tsx",
      "components/drawers/mapping/SchemaCustomizerPanel.tsx",
      "components/drawers/mapping/XRayPreviewTab.tsx",
      "components/drawers/shared/ForensicsPanel.tsx",
    ];
    for (const rel of legacyPaths) {
      expect(fs.existsSync(path.join(srcDir, rel)), `Legacy file still exists: ${rel}`).toBe(
        false
      );
    }
  });

  it("deduplicates duplicate seq_no events in useRunEventStream", async () => {
    const transport = new MockStudioTransport();
    await transport.createRun({
      run_id: "run-dedup-1",
      source_conn_id: "src_1",
      target_conn_id: "tgt_1",
      mapping: { entities: [] },
    });

    const { result } = renderHook(() => useRunEventStream("run-dedup-1", transport));

    await waitFor(() => {
      expect(result.current.wsStatus).toBe("connected");
      expect(result.current.events.length).toBe(2);
    });

    const duplicateEv: RunEvent = { ...result.current.events[0] };
    act(() => {
      transport.emitEvent(duplicateEv);
      transport.emitEvent(duplicateEv);
    });
    expect(result.current.events).toHaveLength(2);

    const freshEv: RunEvent = {
      run_id: "run-dedup-1",
      seq_no: 42,
      event_type: "BATCH_PROGRESS",
      payload: { entity: "Departments", succeeded: 5, total: 5 },
      timestamp_utc: "2026-12-06T06:00:05Z",
    };
    act(() => {
      transport.emitEvent(freshEv);
      transport.emitEvent(freshEv);
    });
    expect(result.current.events).toHaveLength(3);
    expect(result.current.events.filter((e) => e.seq_no === 42)).toHaveLength(1);
  });

  it("handles honest 502 probe failure and 401 inline sign-in retry without leaking raw secrets", async () => {
    const transport = new MockStudioTransport();
    const { container } = render(<StudioWorkspace transport={transport} />);

    await waitFor(() => {
      expect(screen.getByTestId("engine-status-pill")).toHaveTextContent("Ready");
    });

    // Select Other App / API on Source
    fireEvent.click(screen.getByTestId("source-tile-api"));
    fireEvent.change(screen.getByTestId("source-endpoint-input"), {
      target: { value: "https://nonexistent.invalid/api" },
    });
    fireEvent.click(screen.getByTestId("source-connect-btn"));

    const errCard = await screen.findByTestId("source-error-card");
    expect(errCard).toHaveTextContent("We couldn't reach that server address");
    expect(screen.queryByTestId("source-tech-details-body")).not.toBeInTheDocument();
    expect(screen.queryByTestId("source-connected-banner")).not.toBeInTheDocument();

    // Expand technical details on click
    fireEvent.click(screen.getByTestId("source-tech-details-toggle"));
    expect(await screen.findByTestId("source-tech-details-body")).toHaveTextContent("ENOTFOUND");

    // 401 AUTH_REQUIRED -> inline sign-in retry saves token via POST /auth/static and probes with auth_profile only
    fireEvent.change(screen.getByTestId("source-endpoint-input"), {
      target: { value: "https://auth-gated.example.com/api" },
    });
    fireEvent.click(screen.getByTestId("source-connect-btn"));

    expect(await screen.findByTestId("source-auth-retry-box")).toBeInTheDocument();
    fireEvent.change(screen.getByTestId("source-auth-retry-input"), {
      target: { value: "super-secret-token-123" },
    });
    fireEvent.click(screen.getByTestId("source-auth-retry-btn"));

    expect(await screen.findByTestId("source-connected-banner")).toHaveTextContent("Connected");
    expect(transport.savedAuthProfiles.size).toBe(1);

    const lastProbe = transport.calls.filter((c) => c.method === "probeConnection").pop();
    expect(JSON.stringify(lastProbe?.args)).not.toContain("super-secret-token-123");
    assertNoBannedJargonInPrimaryUI(container, "Step 1 error & auth retry");
  });

  it("executes the full 4-step studio workflow with fresh hash fetch before /approve, self-heal, export, and undo", async () => {
    const originalCreateObjectUrl = URL.createObjectURL;
    const originalRevokeObjectUrl = URL.revokeObjectURL;
    URL.createObjectURL = vi.fn(() => "blob:mock-url");
    URL.revokeObjectURL = vi.fn();

    try {
      const transport = new MockStudioTransport();

      const { container } = render(<StudioWorkspace transport={transport} />);
      expect(screen.getByText("Grant Thornton Bharat LLP")).toBeInTheDocument();
      assertNoBannedJargonInPrimaryUI(container, "Step 1 initial");

      // --- STEP 1: Connect ---
      const csvFile = new File(["ID,DEPT_CODE,DEPT_NAME\n1,FIN,Finance\n"], "company.csv", {
        type: "text/csv",
      });
      fireEvent.change(screen.getByTestId("source-file-input"), {
        target: { files: [csvFile] },
      });

      expect(await screen.findByTestId("source-connected-banner")).toHaveTextContent(
        "Connected — 2 tables, 10 rows"
      );
      expect(await screen.findByTestId("target-connected-banner")).toHaveTextContent("Connected");

      // Choose Data to Transfer + Find hidden links between tables (2+ source tables)
      expect(await screen.findByTestId("choose-data-card")).toBeInTheDocument();
      fireEvent.click(screen.getByTestId("find-hidden-links-btn"));
      expect(await screen.findByTestId("hidden-links-panel")).toHaveTextContent(
        /Employees\.DEPT_REF/i
      );
      fireEvent.click(screen.getByTestId("confirm-link-btn-Employees-DEPT_REF"));
      await waitFor(() => {
        expect(screen.getByTestId("hidden-links-panel")).toHaveTextContent(/Linked/i);
      });

      assertNoBannedJargonInPrimaryUI(container, "Step 1 connected");
      fireEvent.click(screen.getByTestId("continue-to-match-btn"));

      // --- STEP 2: Match Fields ---
      expect(await screen.findByTestId("entity-switcher")).toBeInTheDocument();
      assertNoBannedJargonInPrimaryUI(container, "Step 2 Match Fields");

      // Customize popover
      fireEvent.click(screen.getByTestId("customize-btn-0"));
      expect(await screen.findByTestId("customize-popover-0")).toBeInTheDocument();

      // Add mapping row + Undo / Redo
      const rowsBefore = screen.getAllByTestId(/^mapping-row-/).length;
      fireEvent.click(screen.getByTestId("add-mapping-row-btn"));
      expect(screen.getAllByTestId(/^mapping-row-/).length).toBe(rowsBefore + 1);
      fireEvent.click(screen.getByTestId("undo-mapping-btn"));
      expect(screen.getAllByTestId(/^mapping-row-/).length).toBe(rowsBefore);
      fireEvent.click(screen.getByTestId("redo-mapping-btn"));
      expect(screen.getAllByTestId(/^mapping-row-/).length).toBe(rowsBefore + 1);
      // Remove added duplicate target mapping row before saving
      fireEvent.click(screen.getByTestId("undo-mapping-btn"));

      // + Add Field
      fireEvent.click(screen.getByTestId("open-add-field-btn"));
      fireEvent.change(screen.getByTestId("new-field-name-input"), {
        target: { value: "Cost_Center" },
      });
      fireEvent.click(screen.getByTestId("submit-add-field-btn"));
      await waitFor(() => {
        expect(
          transport.calls.some((c) => c.method === "addEntityField")
        ).toBe(true);
      });

      // Preview Data tab (10 real rows)
      fireEvent.click(screen.getByTestId("tab-preview-data"));
      const previewTable = await screen.findByTestId("preview-data-table");
      expect(previewTable).toHaveTextContent("Val_1");
      expect(previewTable).toHaveTextContent("Shortened to fit column width");
      assertNoBannedJargonInPrimaryUI(container, "Step 2 Preview Data");

      // Relationships tab
      fireEvent.click(screen.getByTestId("tab-relationships"));
      expect(await screen.findByTestId("relationships-panel")).toBeInTheDocument();
      assertNoBannedJargonInPrimaryUI(container, "Step 2 Relationships");

      // Continue to Clean & Review (must fetch fresh Gate 1 hash immediately prior to approveGate)
      transport.simulateGate1Drift = true;
      fireEvent.click(screen.getByTestId("continue-to-clean-btn"));

      // --- STEP 3: Clean & Review ---
      expect(await screen.findByTestId("card-duplicate-cleanup")).toBeInTheDocument();
      expect(await screen.findByTestId("duplicate-merge-D001")).toBeInTheDocument();
      expect(screen.getByTestId("card-safety-check")).toHaveTextContent("Safe to proceed");
      assertNoBannedJargonInPrimaryUI(container, "Step 3 initial");

      // Verify Gate 1 fresh hash was fetched and used on approveGate
      const g1ApproveCall = transport.calls.find(
        (c) =>
          c.method === "approveGate" &&
          (c.args[1] as { gate: string }).gate === "schema_approval"
      );
      expect((g1ApproveCall?.args[1] as { expected_artifact_hash?: string }).expected_artifact_hash).toBe(
        "hash_g1_fresh"
      );

      // Optional Filter & Cleanup Rule
      fireEvent.change(screen.getByTestId("rule-input"), {
        target: { value: "Exclude records where STATUS = 'Archived'" },
      });
      fireEvent.click(screen.getByTestId("rule-preview-btn"));
      expect(await screen.findByTestId("rule-impact-preview")).toBeInTheDocument();
      expect(screen.getByTestId("rule-rows-before")).toHaveTextContent("6");
      expect(screen.getByTestId("rule-rows-excluded")).toHaveTextContent("1");

      fireEvent.click(screen.getByTestId("rule-apply-btn"));
      const activeRuleEl = await screen.findByTestId(/^active-rule-/);
      const ruleId = (activeRuleEl.getAttribute("data-testid") ?? "").replace("active-rule-", "");
      fireEvent.click(screen.getByTestId(`remove-rule-btn-${ruleId}`));
      await waitFor(() => {
        expect(screen.queryByTestId(`active-rule-${ruleId}`)).not.toBeInTheDocument();
      });

      assertNoBannedJargonInPrimaryUI(container, "Step 3 after rules");
      transport.simulateGate2Drift = true;
      transport.simulateGate3Drift = true;
      fireEvent.click(screen.getByTestId("approve-start-transfer-btn"));

      // --- STEP 4: Transfer & Report ---
      expect(await screen.findByTestId("summary-metrics-grid")).toBeInTheDocument();
      expect(screen.getByTestId("metric-transferred")).toHaveTextContent("8");
      expect(screen.getByTestId("metric-duplicates-cleaned")).toHaveTextContent("1");
      expect(screen.getByTestId("metric-paused-review")).toHaveTextContent("2");
      expect(screen.getByTestId("metric-accuracy-check")).toHaveTextContent("Paused");

      // Gate 2 and Gate 3 fresh hash verification
      const g2Approve = transport.calls.find(
        (c) =>
          c.method === "approveGate" &&
          (c.args[1] as { gate: string }).gate === "hygiene_approval"
      );
      const g3Approve = transport.calls.find(
        (c) =>
          c.method === "approveGate" &&
          (c.args[1] as { gate: string }).gate === "execution_approval"
      );
      expect((g2Approve?.args[1] as { expected_artifact_hash?: string }).expected_artifact_hash).toBe(
        "hash_g2_fresh"
      );
      expect((g3Approve?.args[1] as { expected_artifact_hash?: string }).expected_artifact_hash).toBe(
        "hash_g3_fresh"
      );

      // Raw log collapsed by default
      expect(screen.queryByTestId("raw-log-panel")).not.toBeInTheDocument();
      assertNoBannedJargonInPrimaryUI(container, "Step 4 paused");

      // Fix Paused Records -> Apply Fix & Retry -> 100% Match
      expect(await screen.findByTestId("fix-paused-records-card")).toBeInTheDocument();
      fireEvent.click(screen.getByTestId("apply-fix-retry-btn"));
      await waitFor(() => {
        expect(screen.getByTestId("metric-accuracy-check")).toHaveTextContent("100% Match");
        expect(screen.getByTestId("metric-paused-review")).toHaveTextContent("0");
        expect(screen.getByTestId("metric-transferred")).toHaveTextContent("10");
      });

      // Download Cleaned File + Download Final Report
      fireEvent.click(await screen.findByTestId("download-cleaned-file-btn"));
      await waitFor(() => {
        expect(
          transport.calls.some((c) => c.method === "downloadExportFile")
        ).toBe(true);
      });
      // Download Cleaned File + Download Report (PDF); file_export hides Undo Transfer and offers Start New Transfer
      fireEvent.click(await screen.findByTestId("download-cleaned-file-btn"));
      await waitFor(() => {
        expect(
          transport.calls.some((c) => c.method === "downloadExportFile")
        ).toBe(true);
      });
      fireEvent.click(await screen.findByTestId("download-report-pdf-btn"));
      await waitFor(() => {
        expect(
          transport.calls.some((c) => c.method === "downloadCertificatePdf")
        ).toBe(true);
      });
      expect(screen.queryByTestId("undo-transfer-btn")).not.toBeInTheDocument();
      const startNewBtn = screen.getByTestId("start-new-transfer-btn");
      expect(startNewBtn).toHaveTextContent("Start New Transfer");
      assertNoBannedJargonInPrimaryUI(container, "Step 4 file export");

      fireEvent.click(startNewBtn);
      expect(await screen.findByTestId("source-tile-file")).toBeInTheDocument();
    } finally {
      URL.createObjectURL = originalCreateObjectUrl;
      URL.revokeObjectURL = originalRevokeObjectUrl;
    }
  });

  it("verifies Milestone 5.1 card collapse, DB autofill guard, context strip, duplicate target detection, pill diffs, and coalesced timeline", async () => {
    const transport = new MockStudioTransport();
    const { container } = render(<StudioWorkspace transport={transport} />);

    // Guard: Chrome password autofill on Database tile must NOT register bad db_uri without "://"
    fireEvent.click(screen.getByTestId("source-tile-database"));
    const credInput = screen.getByTestId("source-credential-input");
    expect(credInput).toHaveAttribute("autocomplete", "new-password");
    fireEvent.change(screen.getByTestId("source-endpoint-input"), {
      target: { value: "sqlite:///C:/temp/uat.sqlite" },
    });
    fireEvent.change(credInput, { target: { value: "autofilled-password-without-scheme" } });
    fireEvent.click(screen.getByTestId("source-connect-btn"));
    await screen.findByTestId("source-connected-banner");
    expect(transport.savedAuthProfiles.size).toBe(0);

    // Target auto-synced, collapsing both cards; click Change to re-expand source and switch back to File upload
    fireEvent.click(await screen.findByTestId("source-change-btn"));
    fireEvent.click(screen.getByTestId("source-tile-file"));
    const csvFile = new File(["ID,DEPT_CODE,DEPT_NAME\n1,FIN,Finance\n"], "company.csv", {
      type: "text/csv",
    });
    fireEvent.change(screen.getByTestId("source-file-input"), {
      target: { files: [csvFile] },
    });
    await screen.findByTestId("source-connected-banner");
    await screen.findByTestId("target-connected-banner");
    expect(await screen.findByTestId("source-change-btn")).toBeInTheDocument();
    expect(screen.getByTestId("target-change-btn")).toBeInTheDocument();
    // Clicking Change re-expands card without unconnecting
    fireEvent.click(screen.getByTestId("source-change-btn"));
    expect(screen.getByTestId("source-tile-database")).toBeInTheDocument();

    fireEvent.click(screen.getByTestId("continue-to-match-btn"));

    // Step 2: Transfer Context Strip + Add Field Source toggle + Duplicate Target + Custom Match badge
    const strip = await screen.findByTestId("transfer-context-strip");
    expect(strip).toHaveTextContent("company.csv");
    expect(strip).toHaveTextContent("Cleaned XLSX export");

    fireEvent.click(screen.getByTestId("open-add-field-btn"));
    fireEvent.click(screen.getByTestId("add-field-side-source"));
    fireEvent.change(screen.getByTestId("new-field-name-input"), {
      target: { value: "Source_Tag" },
    });
    fireEvent.click(screen.getByTestId("submit-add-field-btn"));
    await waitFor(() => {
      expect(screen.getByTestId("studio-toast")).toHaveTextContent('Added column "Source_Tag"');
    });

    // Changing added mapping row to collide with row 0's target triggers Coral "Duplicate target" badge
    fireEvent.click(screen.getByTestId("add-mapping-row-btn"));
    const allSelects = screen.getAllByTestId(/^target-col-select-/);
    fireEvent.change(allSelects[allSelects.length - 1], {
      target: { value: "DEPT_CODE" },
    });
    const dupBadges = await screen.findAllByTestId(/^duplicate-target-badge-/);
    expect(dupBadges.length).toBeGreaterThanOrEqual(2);
    expect(dupBadges[0]).toHaveTextContent("Duplicate target");
    fireEvent.click(screen.getByTestId("undo-mapping-btn"));
    fireEvent.click(screen.getByTestId("undo-mapping-btn"));

    // Editing source column on row 1 (DEPT_CODE) without colliding targets marks "Custom match"
    fireEvent.change(screen.getByLabelText("Source column for DEPT_CODE"), {
      target: { value: "DEPT_NAME" },
    });
    expect(screen.getByTestId("row-badge-1")).toHaveTextContent("Custom match");
    fireEvent.click(screen.getByTestId("undo-mapping-btn"));

    fireEvent.click(screen.getByTestId("continue-to-clean-btn"));

    // Step 3: Rule preview renders pills instead of raw JSON.stringify
    await screen.findByTestId("card-duplicate-cleanup");
    fireEvent.change(screen.getByTestId("rule-input"), {
      target: { value: "Exclude records where STATUS = 'Archived'" },
    });
    fireEvent.click(screen.getByTestId("rule-preview-btn"));
    const previewPanel = await screen.findByTestId("rule-impact-preview");
    expect(previewPanel).toHaveTextContent("Excluded from transfer");
    expect(previewPanel).not.toHaveTextContent('{"EMP_NAME"');

    // Coalesced timeline check in Step 4 + humanized fix summary
    fireEvent.click(screen.getByTestId("approve-start-transfer-btn"));
    expect(await screen.findByTestId("fix-paused-records-card")).toHaveTextContent(
      "Budget must be zero or positive"
    );
    expect(screen.getByTestId("fix-paused-records-card")).toHaveTextContent(
      "Change negative budget values to positive numbers and retry."
    );
    assertNoBannedJargonInPrimaryUI(container, "Milestone 5.1 complete flow");
  });

  it("verifies Milestone 5.2 SQLite upload, Server Details password hygiene, messy CSV banner, empty relationships calm card, auto-clean summary, and HITL merge veto", async () => {
    const transport = new MockStudioTransport();
    const origUpload = transport.uploadConnectionFile.bind(transport);
    let uploadedSrcConnId = "";
    const uploadSpy = vi
      .spyOn(transport, "uploadConnectionFile")
      .mockImplementationOnce(async (input) => {
        const res = await origUpload(input);
        uploadedSrcConnId = res.conn_id;
        return {
          ...res,
          detected_header_row: 3,
          detected_delimiter: ";",
          detected_encoding: "utf-8-sig",
        };
      });

    const { container } = render(<StudioWorkspace transport={transport} />);

    // 1. Database tile -> Upload SQLite File tab
    fireEvent.click(screen.getByTestId("source-tile-database"));
    fireEvent.click(screen.getByTestId("source-db-tab-upload"));
    const sqliteInput = screen.getByTestId("source-sqlite-input");
    const fakeSqlite = new File(["SQLite format 3\0"], "legacy_accounts.sqlite", {
      type: "application/x-sqlite3",
    });
    fireEvent.change(sqliteInput, { target: { files: [fakeSqlite] } });
    expect(await screen.findByTestId("source-connected-banner")).toHaveTextContent("Connected");
    expect(transport.calls.some((c) => c.method === "uploadSqliteFile")).toBe(true);

    // 2. Database tile -> Server Details tab must keep raw password OUT of endpoint_url
    fireEvent.click(await screen.findByTestId("source-change-btn"));
    fireEvent.click(screen.getByTestId("source-tile-database"));
    fireEvent.click(screen.getByTestId("source-db-tab-server"));
    fireEvent.change(screen.getByTestId("source-db-dialect"), { target: { value: "postgresql" } });
    fireEvent.change(screen.getByTestId("source-db-host"), { target: { value: "db.internal" } });
    fireEvent.change(screen.getByTestId("source-db-port"), { target: { value: "5432" } });
    fireEvent.change(screen.getByTestId("source-db-name"), { target: { value: "erp_prod" } });
    fireEvent.change(screen.getByTestId("source-db-user"), { target: { value: "svc_etl" } });
    fireEvent.change(screen.getByTestId("source-db-pass"), {
      target: { value: "TopSecretDbPass99!" },
    });
    fireEvent.click(screen.getByTestId("source-connect-btn"));
    await screen.findByTestId("source-connected-banner");
    const serverProbe = transport.calls.filter((c) => c.method === "probeConnection").pop();
    const probePayloadJson = JSON.stringify(serverProbe?.args ?? []);
    expect(probePayloadJson).toContain("postgresql://db.internal:5432/erp_prod");
    expect(probePayloadJson).not.toContain("TopSecretDbPass99!");
    expect(probePayloadJson).not.toContain("svc_etl");
    expect(
      Array.from(transport.savedAuthProfiles.values()).some(
        (a) =>
          (a.db_uri ?? "").includes("svc_etl") &&
          (a.db_uri ?? "").includes("TopSecretDbPass99!")
      )
    ).toBe(true);

    // 3. Messy CSV upload -> shows auto-detected banner row + delimiter note
    fireEvent.click(await screen.findByTestId("source-change-btn"));
    fireEvent.click(screen.getByTestId("source-tile-file"));
    const messyFile = new File(["Export Banner\nGenerated\nID;NAME\n1;Acme\n"], "messy.csv", {
      type: "text/csv",
    });
    fireEvent.change(screen.getByTestId("source-file-input"), {
      target: { files: [messyFile] },
    });
    await screen.findByTestId("source-connected-banner");
    expect(uploadSpy).toHaveBeenCalledWith(
      expect.objectContaining({ file: messyFile, auto_detect_header: true })
    );
    expect(await screen.findByTestId("source-upload-autodetect-note")).toHaveTextContent(
      /Detected headers on row 3/i
    );
    expect(screen.getByTestId("source-upload-autodetect-note")).toHaveTextContent(
      /Semicolon separated/i
    );

    // 4. Advance to Step 2 and check calm empty Relationships state when no conflicts/links exist
    expect(uploadedSrcConnId).toBeTruthy();
    const origDetail = transport.getEntityDetail.bind(transport);
    vi.spyOn(transport, "getEntityDetail").mockImplementation(async (cid, entName) => {
      const detail = await origDetail(cid, entName);
      return { ...detail, foreign_keys: [] };
    });
    const origGate = transport.getGateArtifact.bind(transport);
    vi.spyOn(transport, "getGateArtifact").mockImplementation(async (rid, gate) => {
      const res = await origGate(rid, gate);
      if (gate === "schema_approval") {
        return {
          ...res,
          payload: {
            ...res.payload,
            plan: {
              sccs: [],
              phases: [],
              rollback_order: [],
              blocking_warnings: [],
            },
          },
        };
      }
      return res;
    });
    vi.spyOn(transport, "analyzeForensics").mockResolvedValue({
      conn_id: uploadedSrcConnId,
      proposals: [],
    });
    fireEvent.click(screen.getByTestId("continue-to-match-btn"));
    await screen.findByTestId("entity-switcher");
    fireEvent.click(screen.getByTestId("tab-relationships"));
    expect(await screen.findByTestId("relationships-empty-safe-card")).toHaveTextContent(
      "No conflicting links found — your tables will transfer in safe order."
    );

    // 5. Advance to Step 3: verify auto-clean summary banner & HITL Merge Veto toggle
    fireEvent.click(screen.getByTestId("continue-to-clean-btn"));
    const autoCleanBanner = await screen.findByTestId("auto-clean-summary-banner");
    expect(autoCleanBanner).toHaveTextContent("Standardized 2 country values");

    const vetoToggle = await screen.findByTestId("merge-toggle-D001");
    expect(vetoToggle).toBeChecked();
    fireEvent.click(vetoToggle);
    await waitFor(() => {
      expect(
        transport.calls.some(
          (c) =>
            c.method === "updateMergeVetoes" &&
            Array.isArray(c.args[1]) &&
            (c.args[1] as string[]).includes("Departments:D001")
        )
      ).toBe(true);
    });
    expect(await screen.findByTestId("duplicate-merge-D001")).toHaveTextContent("Kept separate");
    assertNoBannedJargonInPrimaryUI(container, "Milestone 5.2 flow");
  });

  it("verifies Milestone 5.3 cold-start wake retry, passcode gate, wss URL, ErrorBoundary, zero-row/pagination, duplicate Continue guard, and View Report iframe", async () => {
    // 1. LiveEngineTransport https -> wss upgrade + session ID generation
    const liveHttps = new LiveEngineTransport("https://api.gtadx.example.com/");
    expect(liveHttps.wsBaseUrl).toBe("wss://api.gtadx.example.com");
    expect(liveHttps.sessionId).toMatch(/^sess_/);

    // 2. Cold-start wake-up retry ("Starting engine..." -> "Ready")
    const coldTransport = new MockStudioTransport();
    let healthAttempt = 0;
    vi.spyOn(coldTransport, "checkHealth").mockImplementation(async () => {
      healthAttempt += 1;
      if (healthAttempt <= 2) {
        return {
          ok: false,
          service: "unreachable",
          ai_mode: "deterministic",
          ai_status_label: "Offline",
        };
      }
      return {
        ok: true,
        service: "gt-adx",
        ai_mode: "deterministic",
        ai_status_label: "Ready",
        passcode_required: true,
        private_network_allowed: false,
        max_upload_mb: 25,
      };
    });
    coldTransport.expectedPasscode = "gt-unlock-2026";
    // Before passcode unlock, listConnections simulates 401
    let unlockedServer = false;
    const origListConns = coldTransport.listConnections.bind(coldTransport);
    vi.spyOn(coldTransport, "listConnections").mockImplementation(async () => {
      if (!unlockedServer) throw new Error("Workspace passcode required or invalid.");
      return origListConns();
    });
    const origVerify = coldTransport.verifyPasscode.bind(coldTransport);
    vi.spyOn(coldTransport, "verifyPasscode").mockImplementation(async (code) => {
      const res = await origVerify(code);
      unlockedServer = true;
      return res;
    });

    const { container, unmount } = render(
      <StudioWorkspace
        transport={coldTransport}
        healthRetryIntervalMs={5}
        healthRetryMaxAttempts={5}
      />
    );

    await waitFor(() => {
      expect(screen.getByTestId("engine-status-pill")).toHaveTextContent("Starting engine...");
    });

    const unlockCard = await screen.findByTestId("passcode-unlock-card");
    expect(unlockCard).toHaveTextContent("Enter Workspace Passcode");
    await waitFor(() => {
      expect(screen.getByTestId("engine-status-pill")).toHaveTextContent("Ready");
    });
    assertNoBannedJargonInPrimaryUI(container, "Passcode unlock card");

    // Wrong passcode displays error; right passcode unlocks cleanly
    fireEvent.change(screen.getByTestId("passcode-input"), { target: { value: "bad" } });
    fireEvent.click(screen.getByTestId("passcode-submit-btn"));
    expect(await screen.findByTestId("passcode-error")).toHaveTextContent(/invalid|required/i);

    fireEvent.change(screen.getByTestId("passcode-input"), {
      target: { value: "gt-unlock-2026" },
    });
    fireEvent.click(screen.getByTestId("passcode-submit-btn"));
    await waitFor(() => {
      expect(screen.queryByTestId("passcode-unlock-card")).not.toBeInTheDocument();
    });

    // Private network checkbox hidden when private_network_allowed=false
    fireEvent.click(screen.getByTestId("source-tile-api"));
    expect(screen.queryByTestId("source-private-net-checkbox")).not.toBeInTheDocument();

    // Pagination + 0-row badge on Step 1
    const origListEnt = coldTransport.listEntities.bind(coldTransport);
    vi.spyOn(coldTransport, "listEntities").mockImplementation(async (cid, params) => {
      const base = await origListEnt(cid, params);
      if (cid.startsWith("conn_src") && (params?.offset ?? 0) === 0) {
        return {
          ...base,
          total: 3,
          entities: [
            { ...base.entities[0], row_count: 0 },
            base.entities[1],
          ],
        };
      }
      if (cid.startsWith("conn_src") && (params?.offset ?? 0) === 2) {
        return {
          ...base,
          total: 3,
          entities: [
            {
              name: "Extra_Table",
              primary_key: "ID",
              field_count: 2,
              fk_count: 0,
              side_effect_count: 0,
              row_count: 5,
            },
          ],
        };
      }
      return base;
    });
    const origGetDetail = coldTransport.getEntityDetail.bind(coldTransport);
    vi.spyOn(coldTransport, "getEntityDetail").mockImplementation(async (cid, entName) => {
      if (entName === "Extra_Table") {
        return {
          name: "Extra_Table",
          primary_key: "ID",
          natural_keys: [],
          fields: [
            {
              name: "ID",
              field_type: "string",
              nullable: false,
              is_primary_key: true,
              is_natural_key: false,
              is_auto_number: false,
              read_only: false,
            },
            {
              name: "DEPT_CODE",
              field_type: "string",
              nullable: true,
              is_primary_key: false,
              is_natural_key: false,
              is_auto_number: false,
              read_only: false,
            },
          ],
          foreign_keys: [],
          side_effects: [],
        };
      }
      return origGetDetail(cid, entName);
    });
    fireEvent.click(screen.getByTestId("source-tile-file"));
    const csvFile = new File(["ID,DEPT_CODE,DEPT_NAME\n1,FIN,Finance\n"], "company.csv", {
      type: "text/csv",
    });
    fireEvent.change(screen.getByTestId("source-file-input"), {
      target: { files: [csvFile] },
    });
    expect(await screen.findByTestId("empty-entity-badge-Departments")).toHaveTextContent(
      "0 rows (empty)"
    );
    await screen.findByTestId("target-connected-banner");
    const loadMoreBtn = await screen.findByTestId("load-more-entities-btn");
    fireEvent.click(loadMoreBtn);
    expect(await screen.findByTestId("entity-row-Extra_Table")).toBeInTheDocument();
    assertNoBannedJargonInPrimaryUI(container, "Step 1 zero-row and pagination");

    // Step 2: unresolved duplicate targets disable Continue button + show guard hint
    await waitFor(() => {
      expect(screen.getByTestId("continue-to-match-btn")).not.toBeDisabled();
    });
    fireEvent.click(screen.getByTestId("continue-to-match-btn"));
    await screen.findByTestId("entity-switcher");
    fireEvent.click(screen.getByTestId("add-mapping-row-btn"));
    const allSelects = screen.getAllByTestId(/^target-col-select-/);
    const firstTarget = (allSelects[0] as HTMLSelectElement).value;
    fireEvent.change(allSelects[allSelects.length - 1], { target: { value: firstTarget } });
    expect(await screen.findByTestId("mapping-continue-guard-hint")).toBeInTheDocument();
    expect(screen.getByTestId("continue-to-clean-btn")).toBeDisabled();
    fireEvent.click(screen.getByTestId("undo-mapping-btn"));
    fireEvent.click(screen.getByTestId("undo-mapping-btn"));
    await waitFor(() => {
      expect(screen.getByTestId("continue-to-clean-btn")).not.toBeDisabled();
    });

    // Step 3 -> Step 4 View Report inline iframe modal
    fireEvent.click(screen.getByTestId("continue-to-clean-btn"));
    await screen.findByTestId("card-duplicate-cleanup");
    fireEvent.click(screen.getByTestId("approve-start-transfer-btn"));
    fireEvent.click(await screen.findByTestId("view-report-btn"));
    expect(await screen.findByTestId("report-preview-modal")).toBeInTheDocument();
    const iframe = screen.getByTestId("report-preview-iframe");
    expect(iframe).toHaveAttribute("sandbox", "");
    assertNoBannedJargonInPrimaryUI(container, "Step 4 View Report modal");
    fireEvent.click(screen.getByTestId("close-report-modal-btn"));
    unmount();

    // 3. ErrorBoundary recovery card (suppress expected React error console noise)
    const errSpy = vi.spyOn(console, "error").mockImplementation(() => {});
    function Boom(): ReactNode {
      throw new Error("Simulated render crash");
    }
    try {
      const eb = render(
        <ErrorBoundary>
          <Boom />
        </ErrorBoundary>
      );
      expect(eb.getByTestId("workspace-error-boundary")).toHaveTextContent("Something went wrong");
      expect(eb.getByTestId("reload-workspace-btn")).toBeInTheDocument();
      assertNoBannedJargonInPrimaryUI(eb.container, "ErrorBoundary card");
    } finally {
      errSpy.mockRestore();
    }
  });

  it("halts 404 retry loops on stale runs, hides Header row pre-upload, and enforces honest ai_enabled=false UI", async () => {
    window.sessionStorage.clear();

    // 1. Live useRunEventStream halts immediately on 404 (<= 1 fetch call, no WS or polling loop)
    vi.useFakeTimers();
    try {
      const fetchCalls: string[] = [];
      const origFetch = globalThis.fetch;
      globalThis.fetch = vi.fn(async (input: RequestInfo | URL) => {
        const url = String(input);
        fetchCalls.push(url);
        return new Response(JSON.stringify({ detail: "Unknown run_id" }), {
          status: 404,
          headers: { "Content-Type": "application/json" },
        });
      }) as typeof fetch;

      try {
        const live = new LiveEngineTransport("http://localhost:8000");
        const onRunExpired = vi.fn();
        const { unmount } = renderHook(() =>
          useRunEventStream("run-stale-404", live, { onRunExpired })
        );
        await act(async () => {
          await Promise.resolve();
          await vi.advanceTimersByTimeAsync(6000);
        });
        expect(fetchCalls.length).toBeLessThanOrEqual(1);
        expect(onRunExpired).toHaveBeenCalledTimes(1);
        unmount();
      } finally {
        globalThis.fetch = origFetch;
      }
    } finally {
      vi.useRealTimers();
    }

    // 2. Hydrating stale runId from sessionStorage clears snapshot and shows calm expiry toast
    window.sessionStorage.clear();
    const hydrateLive = new LiveEngineTransport("http://localhost:8000");
    const snapKey = `gtadx_studio_state_${hydrateLive.sessionId}`;
    window.sessionStorage.setItem(
      snapKey,
      JSON.stringify({
        currentStep: 4,
        maxReachedStep: 4,
        step1State: {
          sourceConn: { conn_id: "src_old", protocol: "file_upload", endpoint_url: "upload://old.csv" },
          targetConn: { conn_id: "tgt_old", protocol: "file_export", endpoint_url: "export://old.xlsx" },
          sourceEntities: [],
          targetEntities: [],
          targetExportFormat: "xlsx",
          selectedPairs: [],
        },
        runId: "run-stale-404",
        mappingSpec: { entities: [] },
        proposalsByEntity: {},
        plan: null,
        runSummary: null,
      })
    );

    const origFetch2 = globalThis.fetch;
    const stalePolledUrls: string[] = [];
    globalThis.fetch = vi.fn(async (input: RequestInfo | URL) => {
      const url = String(input);
      stalePolledUrls.push(url);
      if (url.endsWith("/health")) {
        return new Response(
          JSON.stringify({
            ok: true,
            status: "ok",
            service: "gt-adx",
            ai_enabled: false,
            ai_mode: "deterministic",
            ai_status_label: "0 GPU · Deterministic Mode",
            passcode_required: false,
            private_network_allowed: true,
          }),
          { status: 200, headers: { "Content-Type": "application/json" } }
        );
      }
      if (url.endsWith("/connections")) {
        return new Response(JSON.stringify([]), {
          status: 200,
          headers: { "Content-Type": "application/json" },
        });
      }
      return new Response(JSON.stringify({ detail: "Not found" }), {
        status: 404,
        headers: { "Content-Type": "application/json" },
      });
    }) as typeof fetch;

    try {
      const hMount = render(<StudioWorkspace transport={hydrateLive} />);
      expect(await screen.findByTestId("studio-toast")).toHaveTextContent(
        "Your previous session expired"
      );
      expect(window.sessionStorage.getItem(snapKey)).toBeNull();
      expect(screen.getByTestId("step-nav-1")).toBeInTheDocument();
      expect(stalePolledUrls.filter((u) => u.includes("/events")).length).toBe(0);
      hMount.unmount();
    } finally {
      globalThis.fetch = origFetch2;
      window.sessionStorage.clear();
    }

    // 3. Pre-upload Header row hidden -> Adjust reveals input after upload, and Honest AI disabled UX on Step 3 & Step 4
    const noAiTransport = new MockStudioTransport();
    noAiTransport.healthOverrides = {
      ai_enabled: false,
      ai_mode: "deterministic",
      ai_status_label: "0 GPU · Deterministic Mode",
    };
    const proposeHealSpy = vi.spyOn(noAiTransport, "proposeSelfHeal");

    const { container, unmount } = render(<StudioWorkspace transport={noAiTransport} />);
    await waitFor(() => {
      expect(screen.getByTestId("engine-status-pill")).toHaveTextContent("Ready");
    });

    // Wide container + pinned bottom footer + hidden Header row prior to upload
    const mainEl = container.querySelector("main");
    expect(mainEl?.className).toContain("max-w-[1600px]");
    expect(mainEl?.className).toContain("flex-col");
    expect(screen.getByTestId("step1-footer-bar").className).toContain("mt-auto");
    expect(screen.getByTestId("step1-footer-bar").className).toContain("sticky");
    expect(screen.getByTestId("step1-footer-bar").className).toContain("bottom-0");
    expect(screen.queryByTestId("header-row-input")).not.toBeInTheDocument();
    expect(screen.queryByText("Header row")).not.toBeInTheDocument();
    assertNoBannedJargonInPrimaryUI(container, "M5.4 Step 1 empty state");

    // Upload CSV -> reveals quiet Header row status + Adjust button
    const file = new File(["ID,DEPT_CODE,DEPT_NAME\n1,FIN,Finance\n"], "clients.csv", {
      type: "text/csv",
    });
    fireEvent.change(screen.getByTestId("source-file-input"), { target: { files: [file] } });
    await screen.findByTestId("source-connected-banner");
    expect(await screen.findByTestId("source-header-row-summary")).toHaveTextContent(
      "Headers detected on row 1"
    );
    fireEvent.click(screen.getByTestId("adjust-header-row-banner-btn"));
    expect(await screen.findByTestId("header-row-input")).toBeInTheDocument();
    expect(screen.getByTestId("reread-file-btn")).toBeInTheDocument();
    await screen.findByTestId("target-connected-banner");
    await waitFor(() => {
      expect(screen.getByTestId("continue-to-match-btn")).not.toBeDisabled();
    });

    // Advance Step 1 -> Step 2 -> Step 3
    fireEvent.click(screen.getByTestId("continue-to-match-btn"));
    await screen.findByTestId("entity-switcher");
    expect(screen.getByTestId("step2-footer-bar").className).toContain("mt-auto");
    expect(screen.getByTestId("step2-footer-bar").className).toContain("sticky");
    fireEvent.click(screen.getByTestId("continue-to-clean-btn"));
    await screen.findByTestId("card-filter-rules");
    expect(screen.getByTestId("step3-footer-bar").className).toContain("mt-auto");
    expect(screen.getByTestId("step3-footer-bar").className).toContain("sticky");

    expect(screen.getByTestId("rule-ai-disabled-note")).toHaveTextContent(
      "Plain-English rules require an AI model to be configured on the server."
    );
    expect(screen.getByTestId("rule-input")).toBeDisabled();
    expect(screen.getByTestId("rule-preview-btn")).toBeDisabled();
    expect(screen.getByTestId("rule-apply-btn")).toBeDisabled();
    assertNoBannedJargonInPrimaryUI(container, "M5.4 Step 3 ai_enabled=false");

    // Advance Step 3 -> Step 4 with quarantined record
    vi.spyOn(noAiTransport, "getQuarantine").mockResolvedValue({
      run_id: "run-mock-001",
      quarantined: [
        {
          entity: "Departments",
          source_id: "D002",
          status: "QUARANTINED",
          error_message: "CHECK constraint failed: budget >= 0",
          human_summary: "Budget value (-50) violates destination rule (must be 0 or higher)",
          payload: { budget: -50 },
        },
      ],
      blocked_on_parent: [],
    });
    fireEvent.click(screen.getByTestId("approve-start-transfer-btn"));
    expect(await screen.findByTestId("fix-paused-records-card")).toHaveTextContent(
      "Budget value (-50) violates destination rule"
    );
    expect(screen.getByTestId("ai-repair-disabled-note")).toBeInTheDocument();
    expect(screen.queryByTestId("apply-fix-retry-btn")).not.toBeInTheDocument();
    expect(proposeHealSpy).not.toHaveBeenCalled();
    expect(screen.getByTestId("step4-footer-bar").className).toContain("mt-auto");
    expect(screen.getByTestId("step4-footer-bar").className).toContain("sticky");
    const layoutSource = fs.readFileSync(
      path.join(process.cwd(), "src", "app", "layout.tsx"),
      "utf-8"
    );
    expect(layoutSource).toContain("suppressHydrationWarning");
    assertNoBannedJargonInPrimaryUI(container, "M5.4 Step 4 ai_enabled=false");
    unmount();
  });

  it("prevents Step 1 flash until authChecked resolves and hides passcode card once unlocked", async () => {
    window.sessionStorage.clear();
    let resolveHealth!: (val: Response) => void;
    const healthPromise = new Promise<Response>((resolve) => {
      resolveHealth = resolve;
    });
    const fetchSpy = vi.spyOn(globalThis, "fetch").mockImplementation((input) => {
      const url = typeof input === "string" ? input : input.toString();
      if (url.endsWith("/health")) {
        return healthPromise;
      }
      return Promise.resolve(
        new Response(JSON.stringify({ detail: "Auth required" }), { status: 401 })
      );
    });

    try {
      const { unmount } = render(<StudioWorkspace />);
      // Cold mount must NOT flash dimmed Step 1 or passcode card before checkHealth resolves
      expect(screen.queryByTestId("source-file-input")).not.toBeInTheDocument();
      expect(screen.queryByTestId("passcode-unlock-card")).not.toBeInTheDocument();

      await act(async () => {
        resolveHealth(
          new Response(
            JSON.stringify({
              status: "ok",
              ai_enabled: false,
              env: "production",
              allow_private_network_ui: false,
              max_upload_mb: 25,
              passcode_required: true,
              version: "0.1.0",
            }),
            { status: 200, headers: { "Content-Type": "application/json" } }
          )
        );
      });

      expect(await screen.findByTestId("passcode-unlock-card")).toBeInTheDocument();
      expect(screen.queryByTestId("source-file-input")).not.toBeInTheDocument();
      unmount();
    } finally {
      fetchSpy.mockRestore();
      window.sessionStorage.clear();
    }
  });

  it("verifies Step 2 Split delimiter/index, editable Picklist inputs, __row_id hiding, and fresh file change reset", async () => {
    window.sessionStorage.clear();
    const transport = new MockStudioTransport();
    const origDetail = transport.getEntityDetail.bind(transport);
    vi.spyOn(transport, "getEntityDetail").mockImplementation(async (connId, entity) => {
      const detail = await origDetail(connId, entity);
      return {
        ...detail,
        fields: [
          {
            name: "__row_id",
            field_type: "int64",
            nullable: false,
            is_primary_key: false,
            is_natural_key: false,
            is_auto_number: false,
            read_only: false,
          },
          ...detail.fields,
        ],
      };
    });
    const uploadSpy = vi.spyOn(transport, "uploadConnectionFile");
    const compileBatchSpy = vi.spyOn(transport, "compileBatch");

    const { container, unmount } = render(<StudioWorkspace transport={transport} />);
    uploadSpy.mockRejectedValueOnce(new Error("Could not read 'fake.xlsx' as a valid Excel workbook."));
    const badFile = new File(["corrupt"], "fake.xlsx", { type: "application/octet-stream" });
    fireEvent.change(screen.getByTestId("source-file-input"), {
      target: { files: [badFile] },
    });
    expect(await screen.findByTestId("source-error-card")).toBeInTheDocument();
    expect(screen.getByTestId("source-probe-steps")).toHaveTextContent("Failed");
    expect(screen.getByTestId("source-probe-steps")).not.toHaveTextContent("Ready");

    const csvA = new File(["ID,Name,Country\n1,Acme,Bharat\n"], "clients_a.csv", {
      type: "text/csv",
    });
    fireEvent.change(screen.getByTestId("source-file-input"), {
      target: { files: [csvA] },
    });
    await screen.findByTestId("source-connected-banner");
    await screen.findByTestId("target-connected-banner");
    await waitFor(() => expect(screen.getByTestId("continue-to-match-btn")).not.toBeDisabled());
    const firstConnId = uploadSpy.mock.calls[1]?.[0]?.conn_id;
    expect(firstConnId).toBeTruthy();

    fireEvent.click(screen.getByTestId("continue-to-match-btn"));
    await screen.findByTestId("mapping-row-0");

    // Source dropdowns must hide internal __row_id column
    const firstSelect = screen.getByTestId("mapping-row-0").querySelector("select");
    expect(firstSelect?.textContent ?? "").not.toContain("__row_id");

    // Customize row 0: test Split delimiter + index
    fireEvent.click(screen.getByTestId("customize-btn-0"));
    const pop0 = await screen.findByTestId("customize-popover-0");
    const kindSelect = screen.getByLabelText("Transform rule type");
    fireEvent.change(kindSelect, { target: { value: "split" } });
    fireEvent.change(screen.getByTestId("split-delim-select-0"), { target: { value: "|" } });
    fireEvent.change(screen.getByTestId("split-index-select-0"), { target: { value: "2" } });
    expect(screen.getByTestId("split-delim-select-0")).toHaveValue("|");
    expect(screen.getByTestId("split-index-select-0")).toHaveValue("2");
    expect(pop0).toBeInTheDocument();

    // Switch row 0 to Picklist and verify both Source Value & Target Value inputs are editable
    fireEvent.change(kindSelect, { target: { value: "picklist" } });
    fireEvent.click(screen.getByTestId("add-picklist-value-0"));
    const srcInput = screen.getByTestId("picklist-src-0-0") as HTMLInputElement;
    const tgtInput = screen.getByTestId("picklist-tgt-0-0") as HTMLInputElement;
    fireEvent.change(srcInput, { target: { value: "Bharat" } });
    fireEvent.change(tgtInput, { target: { value: "India_Custom" } });
    expect(srcInput.value).toBe("Bharat");
    expect(tgtInput.value).toBe("India_Custom");
    assertNoBannedJargonInPrimaryUI(container, "M5.5 Step 2 Split & Picklist");

    // Back to Step 1 -> Change file -> must allocate a brand-new conn_id cleanly
    fireEvent.click(screen.getByTestId("step2-back-btn"));
    fireEvent.click(await screen.findByTestId("source-change-btn"));
    const csvB = new File(["Dept Code,Dept Name\n0010,Tax\n"], "depts_b.csv", {
      type: "text/csv",
    });
    fireEvent.change(screen.getByTestId("source-file-input"), {
      target: { files: [csvB] },
    });
    await screen.findByTestId("source-connected-banner");
    expect(uploadSpy).toHaveBeenCalledTimes(3);
    expect(uploadSpy.mock.calls[2]?.[0]?.conn_id).not.toBe(firstConnId);
    expect(compileBatchSpy).toHaveBeenCalled();
    unmount();
  });

  it("verifies double-click locks, ai_enabled=false paused details, plain-English Undo sequence dialog, and modal/toast CSS", async () => {
    window.sessionStorage.clear();
    const cssSource = fs.readFileSync(
      path.join(process.cwd(), "src", "app", "globals.css"),
      "utf-8"
    );
    expect(cssSource).not.toMatch(/@keyframes\s+gtStepEnter[\s\S]*?transform\s*:/i);

    const transport = new MockStudioTransport();
    const origCheckHealth = transport.checkHealth.bind(transport);
    vi.spyOn(transport, "checkHealth").mockImplementation(async () => ({
      ...(await origCheckHealth()),
      ai_enabled: false,
    }));
    const origGetQuarantine = transport.getQuarantine.bind(transport);
    vi.spyOn(transport, "getQuarantine").mockImplementation(async (runId) => {
      const q = await origGetQuarantine(runId);
      return {
        ...q,
        quarantined: q.quarantined.map((item) => ({
          ...item,
          error_message: "CHECK constraint failed: budget >= 0",
          human_summary: "Budget must be 0 or higher.",
        })),
      };
    });
    const origPreflight = transport.getRollbackPreflight.bind(transport);
    vi.spyOn(transport, "getRollbackPreflight").mockImplementation(async () => ({
      run_id: "run_mock",
      applied_wal_count: 10,
      sequence_gap_warnings: [
        "SEQUENCE GAP WARNING on 'Account': destination autoincrement IDs cannot be reclaimed.",
      ],
      requires_sequence_confirmation: true,
    }));

    // Defer probeConnection, compileMapping, approveGate, getRollbackPreflight, rollbackRun
    let resolveProbe!: () => void;
    const origProbe = transport.probeConnection.bind(transport);
    const probeSpy = vi.spyOn(transport, "probeConnection").mockImplementation(async (req) => {
      if (req.role === "source") {
        await new Promise<void>((r) => {
          resolveProbe = r;
        });
      }
      return origProbe(req);
    });

    const continueResolvers: Array<() => void> = [];
    const origCompile = transport.compileBatch.bind(transport);
    const compileSpy = vi.spyOn(transport, "compileBatch").mockImplementation(async (req) => {
      await new Promise<void>((r) => {
        continueResolvers.push(r);
      });
      return origCompile(req);
    });

    let resolveApprove!: () => void;
    const origApprove = transport.approveGate.bind(transport);
    const approveSpy = vi.spyOn(transport, "approveGate").mockImplementation(async (runId, req) => {
      if (req.gate === "hygiene_approval") {
        await new Promise<void>((r) => {
          resolveApprove = r;
        });
      }
      return origApprove(runId, req);
    });

    let resolveRollback!: () => void;
    const origRollback = transport.rollbackRun.bind(transport);
    const rollbackSpy = vi.spyOn(transport, "rollbackRun").mockImplementation(async (runId, ack) => {
      await new Promise<void>((r) => {
        resolveRollback = r;
      });
      return origRollback(runId, ack);
    });

    const { container, unmount } = render(<StudioWorkspace transport={transport} />);

    // Double-click source Connect rapidly -> only 1 probeConnection call
    fireEvent.click(screen.getByTestId("source-tile-api"));
    fireEvent.change(screen.getByTestId("source-endpoint-input"), {
      target: { value: "https://api.example.com/v1" },
    });
    const srcConnectBtn = screen.getByTestId("source-connect-btn");
    fireEvent.click(srcConnectBtn);
    fireEvent.click(srcConnectBtn);
    await waitFor(() => expect(probeSpy).toHaveBeenCalledTimes(1));
    await act(async () => {
      resolveProbe();
    });
    await screen.findByTestId("source-connected-banner");
    // Toast stays cleanly above bottom sticky footer bar
    expect(screen.getByTestId("studio-toast").className).toContain("bottom-24");

    // Connect target Salesforce and double-click Continue rapidly -> compileBatch called strictly once
    fireEvent.click(await screen.findByTestId("target-change-btn"));
    fireEvent.click(screen.getByTestId("target-tile-salesforce"));
    fireEvent.change(screen.getByTestId("target-endpoint-input"), {
      target: { value: "https://acme.my.salesforce.com" },
    });
    fireEvent.click(screen.getByTestId("target-connect-btn"));
    await screen.findByTestId("target-connected-banner");
    await waitFor(() => expect(screen.getByTestId("continue-to-match-btn")).not.toBeDisabled());

    const contBtn = screen.getByTestId("continue-to-match-btn");
    expect(container.querySelector(".pb-4")).toBeTruthy();
    fireEvent.click(contBtn);
    await waitFor(() => expect(compileSpy).toHaveBeenCalledTimes(1));
    fireEvent.click(contBtn);
    await waitFor(() => expect(compileSpy).toHaveBeenCalledTimes(1));
    await act(async () => {
      continueResolvers.splice(0).forEach((r) => r());
    });
    await screen.findByTestId("mapping-row-0");

    fireEvent.click(screen.getByTestId("continue-to-clean-btn"));
    await screen.findByTestId("card-duplicate-cleanup");

    // Double-click Approve & Start Transfer -> only 1 approveGate(hygiene_approval)
    const approveBtn = screen.getByTestId("approve-start-transfer-btn");
    fireEvent.click(approveBtn);
    fireEvent.click(approveBtn);
    await waitFor(() =>
      expect(
        approveSpy.mock.calls.filter(([, body]) => body.gate === "hygiene_approval")
      ).toHaveLength(1)
    );
    await act(async () => {
      resolveApprove();
    });

    // Step 4 with ai_enabled=false: technical error collapsed inside toggle-fix-tech-btn
    expect(await screen.findByTestId("fix-paused-records-card")).toBeInTheDocument();
    expect(screen.getByTestId("ai-repair-disabled-note")).toBeInTheDocument();
    expect(screen.queryByText(/CHECK constraint failed/i)).not.toBeInTheDocument();
    assertNoBannedJargonInPrimaryUI(container, "M5.5 Step 4 ai_enabled=false paused");
    fireEvent.click(screen.getByTestId("toggle-fix-tech-btn"));
    expect(screen.getByText(/CHECK constraint failed: budget >= 0/i)).toBeInTheDocument();

    // View Report modal stays responsive within viewport
    fireEvent.click(screen.getByTestId("view-report-btn"));
    const reportModal = await screen.findByTestId("report-preview-modal");
    expect(reportModal.firstElementChild?.className).toContain("max-h-[calc(100vh-2rem)]");
    fireEvent.click(screen.getByTestId("close-report-modal-btn"));

    // Undo dialog: plain-English sequence copy primary, raw SEQUENCE GAP WARNING hidden until toggle, double-click locked
    fireEvent.click(screen.getByTestId("undo-transfer-btn"));
    const undoModal = await screen.findByTestId("undo-transfer-modal");
    expect(undoModal.firstElementChild?.className).toContain("max-h-[calc(100vh-2rem)]");
    expect(screen.getByTestId("undo-sequence-note")).toHaveTextContent(
      /auto-numbered IDs will keep their numbering gaps/i
    );
    expect(screen.queryByText(/SEQUENCE GAP WARNING/i)).not.toBeInTheDocument();
    assertNoBannedJargonInPrimaryUI(container, "M5.5 Step 4 Undo modal");
    fireEvent.click(screen.getByTestId("toggle-undo-tech-btn"));
    expect(screen.getByText(/SEQUENCE GAP WARNING on 'Account'/i)).toBeInTheDocument();

    fireEvent.click(screen.getByTestId("ack-seq-gap-checkbox"));
    const confirmUndoBtn = screen.getByTestId("confirm-undo-btn");
    fireEvent.click(confirmUndoBtn);
    fireEvent.click(confirmUndoBtn);
    await waitFor(() => expect(rollbackSpy).toHaveBeenCalledTimes(1));
    await act(async () => {
      resolveRollback();
    });
    await waitFor(() => {
      expect(screen.getByTestId("metric-accuracy-check")).toHaveTextContent("Undone");
    });
    unmount();
  });

  it("supports 1-click OAuth popup + postMessage origin guard, blocked-popup polling fallback, BYOA discovery, custom API header, and Client Credentials with zero jargon", async () => {
    window.sessionStorage.clear();
    const transport = new MockStudioTransport();
    transport.oauthProviders = [
      {
        id: "salesforce",
        label: "Salesforce",
        supports_custom_domain: true,
        tile_hints: ["salesforce"],
        scopes: ["api", "refresh_token"],
        default_protocol: "yaml_profile",
        default_profile_template: "salesforce_bulk_v2",
      },
    ];
    const startOAuthSpy = vi.spyOn(transport, "startOAuth");
    const discoverOAuthSpy = vi.spyOn(transport, "discoverOAuth");
    const staticAuthSpy = vi.spyOn(transport, "registerStaticAuth");
    const popupMock = { location: { href: "" }, closed: false, close: vi.fn() };
    const origOpen = window.open;
    window.open = vi.fn().mockReturnValue(popupMock) as unknown as typeof window.open;

    try {
      const { container, unmount } = render(<StudioWorkspace transport={transport} />);
      fireEvent.click(screen.getByTestId("source-tile-salesforce"));

      const sfBtn = await screen.findByTestId("source-oauth-btn-salesforce");
      expect(sfBtn).toHaveTextContent("Sign in with Salesforce");
      assertNoBannedJargonInPrimaryUI(container, "M6 Step 1 OAuth button");

      // Prevent instant poll completion so we can verify origin check + postMessage cleanly
      vi.spyOn(transport, "getOAuthStatus").mockImplementation(async (st) => ({
        state: st,
        status: "pending",
        profile_name: "oauth_salesforce_1",
      }));

      fireEvent.click(sfBtn);
      await waitFor(() => expect(startOAuthSpy).toHaveBeenCalledTimes(1));
      const startedState = (await startOAuthSpy.mock.results[0].value).state;
      expect(popupMock.location.href).toContain(startedState);
      expect(await screen.findByTestId("source-oauth-pending-box")).toBeInTheDocument();

      // Untrusted origin postMessage must be ignored!
      fireEvent(
        window,
        new MessageEvent("message", {
          origin: "https://evil.attacker.com",
          data: {
            type: "gtadx_oauth_complete",
            state: startedState,
            conn_id: "evil_conn",
            status: "connected",
          },
        })
      );
      expect(screen.queryByTestId("source-connected-banner")).not.toBeInTheDocument();

      // Valid origin completes connection immediately
      fireEvent(
        window,
        new MessageEvent("message", {
          origin: window.location.origin,
          data: {
            type: "gtadx_oauth_complete",
            state: startedState,
            conn_id: "source_oauth_1",
            profile_name: "oauth_salesforce_1",
            status: "connected",
            instance_url: "https://acme.example.com",
          },
        })
      );
      expect(await screen.findByTestId("source-connected-banner")).toBeInTheDocument();

      // Test blocked popup fallback + status polling on target Custom API tile
      window.open = vi.fn().mockReturnValue(null) as unknown as typeof window.open;
      fireEvent.click(await screen.findByTestId("target-change-btn"));
      fireEvent.click(await screen.findByTestId("target-tile-api"));
      fireEvent.click(await screen.findByTestId("target-custom-oauth-toggle"));
      fireEvent.change(screen.getByTestId("target-custom-oauth-issuer"), {
        target: { value: "https://idp.example.com" },
      });
      fireEvent.click(screen.getByTestId("target-custom-oauth-discover-btn"));
      await waitFor(() =>
        expect(discoverOAuthSpy).toHaveBeenCalledWith("https://idp.example.com", false)
      );
      expect(
        (screen.getByTestId("target-custom-oauth-auth-url") as HTMLInputElement).value
      ).toBe("https://idp.example.com/oauth/authorize");
      assertNoBannedJargonInPrimaryUI(container, "M6 Step 1 Custom OAuth panel");

      // Test blocked-popup UI notice + Open sign-in window fallback link
      fireEvent.change(screen.getByTestId("target-custom-oauth-client-id"), {
        target: { value: "byoa-cid" },
      });
      fireEvent.click(screen.getByTestId("target-custom-oauth-start-btn"));
      expect(await screen.findByTestId("target-oauth-pending-box")).toBeInTheDocument();
      expect(screen.getByTestId("target-oauth-fallback-link")).toHaveAttribute(
        "href",
        expect.stringContaining("https://login.example.com/authorize")
      );
      // Cancel pending state cleanly before switching to API Key custom header test
      fireEvent.click(screen.getByTestId("target-oauth-pending-box").querySelector("button")!);

      // Test API Key custom header forwarding + Client Credentials M2M inputs
      const methodSelect = screen.getByLabelText("target sign-in method");
      fireEvent.change(methodSelect, { target: { value: "api_key" } });
      fireEvent.change(screen.getByTestId("target-endpoint-input"), {
        target: { value: "https://gw.example.com" },
      });
      fireEvent.change(screen.getByTestId("target-credential-input"), {
        target: { value: "apim-secret" },
      });
      fireEvent.change(screen.getByTestId("target-header-name-input"), {
        target: { value: "Ocp-Apim-Subscription-Key" },
      });
      fireEvent.click(screen.getByTestId("target-connect-btn"));
      await waitFor(() =>
        expect(staticAuthSpy).toHaveBeenCalledWith(
          expect.objectContaining({
            auth_type: "api_key",
            api_key: "apim-secret",
            header_name: "Ocp-Apim-Subscription-Key",
          })
        )
      );

      // Re-open target to test OAuth Client Credentials
      fireEvent.click(await screen.findByTestId("target-change-btn"));
      fireEvent.change(screen.getByLabelText("target sign-in method"), {
        target: { value: "client_credentials" },
      });
      expect(screen.getByTestId("target-client-credentials-fields")).toBeInTheDocument();
      assertNoBannedJargonInPrimaryUI(container, "M6 Step 1 Client Credentials");
      fireEvent.change(screen.getByTestId("target-token-url-input"), {
        target: { value: "https://idp.example.com/oauth/token" },
      });
      fireEvent.change(screen.getByTestId("target-m2m-client-id"), {
        target: { value: "m2m-cid" },
      });
      fireEvent.change(screen.getByTestId("target-m2m-client-secret"), {
        target: { value: "m2m-sec" },
      });
      fireEvent.change(screen.getByTestId("target-m2m-scopes"), {
        target: { value: "api read" },
      });
      fireEvent.click(screen.getByTestId("target-connect-btn"));
      await waitFor(() =>
        expect(staticAuthSpy).toHaveBeenCalledWith(
          expect.objectContaining({
            auth_type: "client_credentials",
            token_url: "https://idp.example.com/oauth/token",
            client_id: "m2m-cid",
            client_secret: "m2m-sec",
            scopes: ["api", "read"],
          })
        )
      );

      unmount();
    } finally {
      window.open = origOpen;
    }
  });

  it("completes 1-click OAuth immediately into green Connected card and preserves auth_profile across Change -> Connect", async () => {
    window.sessionStorage.clear();
    const transport = new MockStudioTransport();
    transport.oauthProviders = [
      {
        id: "salesforce",
        label: "Salesforce",
        supports_custom_domain: true,
        tile_hints: ["salesforce"],
        scopes: ["api", "refresh_token"],
        default_protocol: "yaml_profile",
        default_profile_template: "salesforce_bulk_v2",
      },
    ];
    const startOAuthSpy = vi.spyOn(transport, "startOAuth");
    const probeSpy = vi.spyOn(transport, "probeConnection");
    const popupMock = { location: { href: "" }, closed: false, close: vi.fn() };
    const origOpen = window.open;
    window.open = vi.fn().mockReturnValue(popupMock) as unknown as typeof window.open;

    try {
      const { unmount } = render(<StudioWorkspace transport={transport} />);
      fireEvent.click(screen.getByTestId("source-tile-salesforce"));
      const sfBtn = await screen.findByTestId("source-oauth-btn-salesforce");

      // Prevent polling race so postMessage 1-click hydration is isolated
      vi.spyOn(transport, "getOAuthStatus").mockImplementation(async (st) => ({
        state: st,
        status: "pending",
        profile_name: "oauth_salesforce_1",
      }));

      fireEvent.click(sfBtn);
      await waitFor(() => expect(startOAuthSpy).toHaveBeenCalledTimes(1));
      const startResult = await startOAuthSpy.mock.results[0].value;
      const startedState = startResult.state;
      const startedConnId = startOAuthSpy.mock.calls[0][0].conn_id!;

      // 1-click completion payload with status="connected" and verified conn_id + auth_profile
      fireEvent(
        window,
        new MessageEvent("message", {
          origin: window.location.origin,
          data: {
            type: "gtadx_oauth_complete",
            state: startedState,
            conn_id: startedConnId,
            profile_name: startResult.profile_name,
            auth_profile: startResult.profile_name,
            protocol: "yaml_profile",
            entity_count: 2,
            status: "connected",
            instance_url: "https://acme.my.salesforce.com",
          },
        })
      );

      // Must immediately show Connected banner, collapse into green card, and render Choose Data WITHOUT clicking Connect!
      expect(await screen.findByTestId("source-connected-banner")).toHaveTextContent(
        "Connected — 2 tables"
      );
      expect(await screen.findByTestId("target-connected-banner")).toBeInTheDocument();
      expect(await screen.findByTestId("choose-data-card")).toBeInTheDocument();
      expect(probeSpy).not.toHaveBeenCalled();

      // Clicking Change -> toggling manual options -> leaving manual Credentials blank -> clicking Connect MUST preserve oauthAuthProfile!
      fireEvent.click(await screen.findByTestId("source-change-btn"));
      fireEvent.click(await screen.findByTestId("source-manual-connect-toggle"));
      expect((screen.getByTestId("source-credential-input") as HTMLInputElement).value).toBe("");
      fireEvent.click(screen.getByTestId("source-connect-btn"));
      await waitFor(() =>
        expect(probeSpy).toHaveBeenCalledWith(
          expect.objectContaining({
            role: "source",
            endpoint_url: "https://acme.my.salesforce.com",
            auth_profile: startResult.profile_name,
          })
        )
      );

      // Next, simulate OAuth returning status="authenticated" (operator types URL manually then clicks Connect)
      fireEvent.click(await screen.findByTestId("source-change-btn"));
      fireEvent.click(screen.getByTestId("source-oauth-btn-salesforce"));
      await waitFor(() => expect(startOAuthSpy).toHaveBeenCalledTimes(2));
      const startResult2 = await startOAuthSpy.mock.results[1].value;
      fireEvent(
        window,
        new MessageEvent("message", {
          origin: window.location.origin,
          data: {
            type: "gtadx_oauth_complete",
            state: startResult2.state,
            conn_id: null,
            profile_name: startResult2.profile_name,
            auth_profile: startResult2.profile_name,
            status: "authenticated",
            instance_url: "https://sandbox.my.salesforce.com",
          },
        })
      );
      expect(await screen.findByTestId("source-oauth-ready-badge")).toHaveTextContent(
        "Signed in with OAuth"
      );
      fireEvent.click(screen.getByTestId("source-connect-btn"));
      await waitFor(() =>
        expect(probeSpy).toHaveBeenLastCalledWith(
          expect.objectContaining({
            role: "source",
            endpoint_url: "https://sandbox.my.salesforce.com",
            auth_profile: startResult2.profile_name,
          })
        )
      );

      unmount();
    } finally {
      window.open = origOpen;
    }
  });

  it("renders discovery_failed error card instead of authenticated toast and keeps auth_profile for Retry Connection", async () => {
    window.sessionStorage.clear();
    const transport = new MockStudioTransport();
    transport.oauthProviders = [
      {
        id: "salesforce",
        label: "Salesforce",
        supports_custom_domain: true,
        tile_hints: ["salesforce"],
        scopes: ["api", "refresh_token"],
        default_protocol: "yaml_profile",
        default_profile_template: "salesforce_bulk_v2",
      },
    ];
    const startOAuthSpy = vi.spyOn(transport, "startOAuth");
    const probeSpy = vi.spyOn(transport, "probeConnection");
    const popupMock = { location: { href: "" }, closed: false, close: vi.fn() };
    const origOpen = window.open;
    window.open = vi.fn().mockReturnValue(popupMock) as unknown as typeof window.open;

    try {
      const { container, unmount } = render(<StudioWorkspace transport={transport} />);
      fireEvent.click(screen.getByTestId("source-tile-salesforce"));
      fireEvent.click(await screen.findByTestId("source-oauth-btn-salesforce"));
      await waitFor(() => expect(startOAuthSpy).toHaveBeenCalledTimes(1));
      const startRes = await startOAuthSpy.mock.results[0].value;

      vi.spyOn(transport, "getOAuthStatus").mockImplementation(async (st) => ({
        state: st,
        status: "pending",
        profile_name: startRes.profile_name,
      }));

      // Simulate callback returning discovery_failed cleanly with structured error_detail
      fireEvent(
        window,
        new MessageEvent("message", {
          origin: window.location.origin,
          data: {
            type: "gtadx_oauth_complete",
            state: startRes.state,
            conn_id: null,
            profile_name: startRes.profile_name,
            auth_profile: startRes.profile_name,
            status: "discovery_failed",
            instance_url: "https://broken.my.salesforce.com",
            error: "Service temporarily unavailable",
            error_detail: {
              error_title: "Connected account, but schema check failed",
              plain_english_reason: "Service temporarily unavailable",
              suggested_fix: "Click Retry Connection once the API is available.",
              technical_detail: "HTTP 503",
              code: "UPSTREAM_ERROR",
              steps: [
                { step: 1, name: "Network Reachability", status: "passed", detail: "Reachable" },
                { step: 2, name: "Protocol Detection", status: "failed", detail: "HTTP 503" },
                { step: 3, name: "Auth & Discovery", status: "skipped", detail: "Skipped" },
              ],
            },
          },
        })
      );

      // Must render honest error card + Retry Connection button and NOT the wrong URL toast
      const errCard = await screen.findByTestId("source-error-card");
      expect(errCard).toHaveTextContent("Service temporarily unavailable");
      expect(screen.queryByTestId("studio-toast")).toBeNull();
      const retryBtn = screen.getByTestId("source-retry-connection-btn");
      expect(retryBtn).toHaveTextContent("Retry Connection");
      assertNoBannedJargonInPrimaryUI(container, "M6.2 Step 1 discovery_failed card");

      // Clicking Retry Connection must preserve auth_profile!
      fireEvent.click(retryBtn);
      await waitFor(() =>
        expect(probeSpy).toHaveBeenCalledWith(
          expect.objectContaining({
            role: "source",
            endpoint_url: "https://broken.my.salesforce.com",
            auth_profile: startRes.profile_name,
          })
        )
      );
      expect(await screen.findByTestId("source-connected-banner")).toBeInTheDocument();
      unmount();
    } finally {
      window.open = origOpen;
    }
  });

  it("decouples OAuth ready_to_probe auto-probe, prevents export sync loop, and filters >10 lazy tables via search", async () => {
    window.sessionStorage.clear();
    const transport = new MockStudioTransport();
    transport.oauthProviders = [
      {
        id: "salesforce",
        label: "Salesforce",
        supports_custom_domain: true,
        tile_hints: ["salesforce"],
        scopes: ["api", "refresh_token"],
        default_protocol: "yaml_profile",
        default_profile_template: "salesforce_bulk_v2",
      },
    ];

    const catalog100 = Array.from({ length: 100 }, (_, i) => ({
      name: i === 0 ? "Account" : i === 1 ? "Contact" : `Object_${String(i).padStart(3, "0")}`,
      primary_key: "Id",
      natural_keys: ["Name"],
      fields: [],
      foreign_keys: [],
      side_effects: [],
      supports_patch: true,
      supports_delete: true,
      supports_upsert: true,
    }));

    const startOAuthSpy = vi.spyOn(transport, "startOAuth");
    const registerSpy = vi.spyOn(transport, "registerConnection");
    const origProbe = transport.probeConnection.bind(transport);
    const probeSpy = vi.spyOn(transport, "probeConnection").mockImplementation(async (req) => {
      if (req.conn_id) {
        transport.entitiesByConn.set(req.conn_id, catalog100);
      }
      return origProbe(req);
    });

    const docWriteSpy = vi.fn();
    const popupMock = {
      location: { href: "" },
      closed: false,
      close: vi.fn(() => {
        popupMock.closed = true;
      }),
      document: {
        open: vi.fn(),
        write: docWriteSpy,
        close: vi.fn(),
      },
    };
    const origOpen = window.open;
    const openSpy = vi.fn().mockReturnValue(popupMock);
    window.open = openSpy as unknown as typeof window.open;

    try {
      const { container, unmount } = render(<StudioWorkspace transport={transport} />);
      fireEvent.click(screen.getByTestId("source-tile-salesforce"));
      fireEvent.click(await screen.findByTestId("source-oauth-btn-salesforce"));
      await waitFor(() => expect(startOAuthSpy).toHaveBeenCalledTimes(1));
      const startRes = await startOAuthSpy.mock.results[0].value;

      expect(openSpy).toHaveBeenCalledWith(
        "about:blank",
        "gtadx_oauth",
        "width=540,height=680,noopener=false"
      );
      expect(docWriteSpy).toHaveBeenCalledWith(expect.stringContaining("#f7f6f4"));

      // Simulate concurrent poll + postMessage both returning ready_to_probe for the same state
      vi.spyOn(transport, "getOAuthStatus").mockResolvedValue({
        state: startRes.state,
        status: "ready_to_probe",
        profile_name: startRes.profile_name,
        auth_profile: startRes.profile_name,
        instance_url: "https://acme100.my.salesforce.com",
        protocol: "yaml_profile",
        profile_template: "salesforce_bulk_v2",
        side: "source",
      });
      fireEvent(
        window,
        new MessageEvent("message", {
          origin: window.location.origin,
          data: {
            type: "gtadx_oauth_complete",
            state: startRes.state,
            status: "ready_to_probe",
            profile_name: startRes.profile_name,
            auth_profile: startRes.profile_name,
            instance_url: "https://acme100.my.salesforce.com",
            protocol: "yaml_profile",
            profile_template: "salesforce_bulk_v2",
            side: "source",
          },
        })
      );

      // Popup closes and probeConnection fires automatically strictly once WITHOUT clicking Connect
      expect(await screen.findByTestId("source-connected-banner")).toHaveTextContent(
        "Connected — 100 tables"
      );
      expect(await screen.findByTestId("target-connected-banner")).toBeInTheDocument();
      expect(popupMock.close).toHaveBeenCalled();
      expect(probeSpy).toHaveBeenCalledTimes(1);
      expect(probeSpy).toHaveBeenCalledWith(
        expect.objectContaining({
          role: "source",
          endpoint_url: "https://acme100.my.salesforce.com",
          auth_profile: startRes.profile_name,
          protocol: "yaml_profile",
          profile_template: "salesforce_bulk_v2",
        })
      );

      // Zero infinite POST /connections loop: registerConnection for file_export fires strictly once!
      expect(registerSpy).toHaveBeenCalledTimes(1);

      // Large catalog UX (>10 tables): unchecked by default, search input + counter visible
      expect(await screen.findByTestId("choose-data-card")).toBeInTheDocument();
      const searchInput = screen.getByTestId("entity-search-input");
      const counter = screen.getByTestId("entity-selection-counter");
      expect(counter).toHaveTextContent(
        "0 of 100 tables selected — select at least 1 table to continue"
      );
      expect(screen.getByTestId("continue-to-match-btn")).toBeDisabled();

      // Search filters cleanly without losing catalog count and enables Continue once Account is checked
      fireEvent.change(searchInput, { target: { value: "Account" } });
      expect(await screen.findByTestId("entity-row-Account")).toBeInTheDocument();
      expect(screen.queryByTestId("entity-row-Object_050")).not.toBeInTheDocument();

      fireEvent.click(screen.getByTestId("entity-checkbox-Account"));
      await waitFor(() => {
        expect(screen.getByTestId("entity-selection-counter")).toHaveTextContent(
          "1 of 100 tables selected"
        );
        expect(screen.getByTestId("continue-to-match-btn")).not.toBeDisabled();
      });

      assertNoBannedJargonInPrimaryUI(container, "M6.3 large catalog Choose Data to Transfer");
      unmount();
    } finally {
      window.open = origOpen;
    }
  });

  it("M6.4: Step 1 shows full entitiesTotal count (250), debounces search (250ms), offers All/Selected + bulk controls", async () => {
    const transport = new MockStudioTransport();
    const listEntitiesSpy = vi.spyOn(transport, "listEntities");
    const full250 = [
      {
        name: "Account",
        primary_key: "Id",
        field_count: 0,
        fk_count: 0,
        side_effect_count: 0,
        row_count: null,
        is_described: false,
      },
      ...Array.from({ length: 249 }, (_, idx) => ({
        name: `Custom_Object_${String(idx + 1).padStart(3, "0")}__c`,
        primary_key: "Id",
        field_count: 0,
        fk_count: 0,
        side_effect_count: 0,
        row_count: null,
        is_described: false,
      })),
    ];

    listEntitiesSpy.mockImplementation(async (_connId, params) => {
      const q = (params?.search ?? "").trim().toLowerCase();
      const matched = q ? full250.filter((e) => e.name.toLowerCase().includes(q)) : full250;
      const offset = params?.offset ?? 0;
      const pageCap = 25;
      const limit = Math.min(params?.limit ?? pageCap, pageCap);
      return {
        conn_id: _connId,
        entities: matched.slice(offset, offset + limit),
        total: matched.length,
        limit,
        offset,
      };
    });

    const { container } = render(<StudioWorkspace transport={transport} />);
    fireEvent.click(screen.getByTestId("source-tile-salesforce"));
    fireEvent.change(screen.getByTestId("source-endpoint-input"), {
      target: { value: "https://acme250.my.salesforce.com" },
    });
    fireEvent.change(screen.getByTestId("source-credential-input"), {
      target: { value: "tok_250" },
    });
    fireEvent.click(screen.getByTestId("source-connect-btn"));

    // Total count badge must display 250 (entitiesTotal), NOT page size 25
    expect(await screen.findByTestId("source-connected-banner")).toHaveTextContent(
      "Connected — 250 tables"
    );

    const searchInput = await screen.findByTestId("entity-search-input");
    const callsBeforeSearch = listEntitiesSpy.mock.calls.filter(
      (c) => c[1] && typeof c[1].search === "string"
    ).length;
    expect(callsBeforeSearch).toBe(0);

    // Rapid typing sends 1 debounced listEntities request after 250ms, not 3
    fireEvent.change(searchInput, { target: { value: "C" } });
    fireEvent.change(searchInput, { target: { value: "Cu" } });
    fireEvent.change(searchInput, { target: { value: "Custom_Object_00" } });
    await waitFor(
      () => {
        const searchCalls = listEntitiesSpy.mock.calls.filter(
          (c) => c[1] && typeof c[1].search === "string" && c[1].search.length > 0
        );
        expect(searchCalls.length).toBe(1);
        expect(searchCalls[0]?.[1]?.search).toBe("Custom_Object_00");
      },
      { timeout: 1500 }
    );

    // Filter pills & bulk selection (>20 selected warning)
    expect(screen.getByTestId("entity-filter-all")).toHaveTextContent("All (250)");
    fireEvent.change(searchInput, { target: { value: "" } });
    const bulkBtn = screen.getByTestId("entity-select-bulk-btn");
    expect(bulkBtn).toHaveTextContent("Select visible");
    fireEvent.click(bulkBtn);

    expect(await screen.findByTestId("many-tables-warning")).toHaveTextContent(
      "Selecting many tables may take a moment to load column details."
    );
    expect(screen.getByTestId("entity-filter-selected")).toHaveTextContent("Selected (25)");

    fireEvent.click(screen.getByTestId("entity-clear-selection-btn"));
    expect(screen.getByTestId("entity-selection-counter")).toHaveTextContent(
      "0 of 250 tables selected"
    );
    assertNoBannedJargonInPrimaryUI(container, "M6.4 Step 1 large catalog toolbar");
  });

  it("M6.4: Step 2 uses searchable dropdown switcher for >4 tables and caches preview toggles (refresh:false vs true)", async () => {
    const transport = new MockStudioTransport();
    const previewSpy = vi.spyOn(transport, "previewMapping");
    const sixEntities = Array.from({ length: 6 }, (_, i) => ({
      source_entity: `Table_${i + 1}`,
      target_entity: `Table_${i + 1}`,
      field_mappings: [
        {
          source_field: "ID",
          source_fields: ["ID"],
          target_field: "ID",
          mapping_kind: "direct" as const,
          constant_value: null,
          expression_sql: null,
          picklist_map: {},
          confidence: 1,
          rationale: "Direct match",
          needs_review: false,
        },
      ],
      match_keys: ["ID"],
      fuzzy_match_fields: [],
      numeric_reconcile_fields: [],
    }));

    const { container } = render(
      <Step2MatchFields
        transport={transport}
        runId="run_m64_step2"
        sourceConnId="conn_s"
        targetConnId="conn_t"
        initialMappingSpec={{ entities: sixEntities }}
        proposalsByEntity={{}}
        initialPlan={null}
        onBack={vi.fn()}
        onCompleteStep2={vi.fn()}
      />
    );

    expect(screen.getByTestId("entity-switcher-counter")).toHaveTextContent("Table 1 of 6");
    const comboEl = screen.getByTestId("entity-combobox-input") as HTMLInputElement;
    expect(comboEl).toBeInTheDocument();
    expect(comboEl.value).toContain("Table_1");

    fireEvent.click(screen.getByTestId("entity-next-btn"));
    expect(screen.getByTestId("entity-switcher-counter")).toHaveTextContent("Table 2 of 6");
    fireEvent.click(screen.getByTestId("entity-prev-btn"));
    expect(screen.getByTestId("entity-switcher-counter")).toHaveTextContent("Table 1 of 6");

    // Switch to Preview Data: first load uses refresh=false, toggling mask uses refresh=false, Refresh button uses refresh=true
    fireEvent.click(screen.getByTestId("tab-preview-data"));
    await waitFor(() => expect(previewSpy).toHaveBeenCalledTimes(1));
    expect(previewSpy.mock.calls[0]?.[0]).toMatchObject({
      sample_size: 10,
      refresh: false,
      redact_pii: true,
    });

    const maskCheckbox = screen.getByLabelText(/Mask sensitive details/i);
    fireEvent.click(maskCheckbox);
    await waitFor(() => expect(previewSpy).toHaveBeenCalledTimes(2));
    expect(previewSpy.mock.calls[1]?.[0]).toMatchObject({
      sample_size: 10,
      refresh: false,
      redact_pii: false,
    });

    fireEvent.click(screen.getByTestId("refresh-preview-btn"));
    await waitFor(() => expect(previewSpy).toHaveBeenCalledTimes(3));
    expect(previewSpy.mock.calls[2]?.[0]).toMatchObject({
      sample_size: 10,
      refresh: true,
    });

    assertNoBannedJargonInPrimaryUI(container, "M6.4 Step 2 large table switcher");
  });

  it("M6.4: Step 4 live destination shows Download Report (PDF), Teal approved checkpoints, and full Undo state reset", async () => {
    const transport = new MockStudioTransport();
    let rolledBack = false;
    vi.spyOn(transport, "rollbackRun").mockImplementation(async () => {
      rolledBack = true;
      return { state: "ROLLED_BACK" as const, compensated_count: 10 };
    });
    vi.spyOn(transport, "getRunSummary").mockImplementation(async (id) => ({
      run_id: id,
      state: rolledBack ? "ROLLED_BACK" : "COMPLETED",
      record_counts: rolledBack
        ? { SUCCEEDED: 0, QUARANTINED: 0, BLOCKED_ON_PARENT: 0 }
        : { SUCCEEDED: 10, QUARANTINED: 0, BLOCKED_ON_PARENT: 0 },
      decisions: [],
      reconciliation: {
        passed: !rolledBack,
        entities: [],
      },
    }));
    vi.spyOn(transport, "getRollbackPreflight").mockResolvedValue({
      run_id: "run_sql_m64",
      applied_wal_count: 10,
      sequence_gap_warnings: ["Accounts: SQLite autoincrement gaps persist"],
      requires_sequence_confirmation: true,
    });

    const origCreateObjectUrl = URL.createObjectURL;
    const origRevokeObjectUrl = URL.revokeObjectURL;
    URL.createObjectURL = vi.fn().mockReturnValue("blob:mock-pdf-url");
    URL.revokeObjectURL = vi.fn();
    const downloadPdfSpy = vi.spyOn(transport, "downloadCertificatePdf");

    try {
      const { container } = render(
        <Step4TransferReport
          transport={transport}
          runId="run_sql_m64"
          targetConnId="conn_sql_target"
          targetProtocol="sql"
          targetExportFormat="xlsx"
          aiEnabled={false}
          events={[
            {
              run_id: "run_sql_m64",
              seq_no: 1,
              event_type: "GATE_PAUSED",
              payload: { gate: "execution_approval" },
              timestamp_utc: "2026-12-13T07:09:00Z",
            },
            {
              run_id: "run_sql_m64",
              seq_no: 2,
              event_type: "PARITY_VERIFIED",
              payload: { passed: true },
              timestamp_utc: "2026-12-13T07:10:00Z",
            },
          ]}
          wsStatus="closed"
          initialRunSummary={{
            run_id: "run_sql_m64",
            state: "COMPLETED",
            record_counts: { SUCCEEDED: 10, QUARANTINED: 0, BLOCKED_ON_PARENT: 0 },
            decisions: [],
            reconciliation: {
              passed: true,
              entities: [
                {
                  source_entity: "Accounts",
                  target_entity: "Accounts",
                  source_total_rows: 10,
                  merged_duplicates_count: 0,
                  quarantined_or_blocked_count: 0,
                  expected_target_rows: 10,
                  actual_target_rows: 10,
                  orphaned_fk_count: 0,
                  passed: true,
                },
              ],
            },
          }}
          onBack={vi.fn()}
          onRunSummaryChange={vi.fn()}
        />
      );

      // Historical GATE_PAUSED on COMPLETED run displays Teal approval, never Amber waiting warning
      expect(await screen.findByTestId("timeline-event-1")).toHaveTextContent(
        "Review checkpoint approved"
      );
      expect(screen.queryByText(/Waiting for confirmation/i)).not.toBeInTheDocument();

      // PDF report button works
      const pdfBtn = await screen.findByTestId("download-report-pdf-btn");
      expect(pdfBtn).toHaveTextContent("Download Report (PDF)");
      fireEvent.click(pdfBtn);
      await waitFor(() => expect(downloadPdfSpy).toHaveBeenCalledWith("run_sql_m64"));

      // Live target exposes Undo Transfer -> modal -> KPIs reset to 0 / Undone / 0% — Transfer undone
      fireEvent.click(screen.getByTestId("undo-transfer-btn"));
      expect(await screen.findByTestId("undo-transfer-modal")).toBeInTheDocument();
      fireEvent.click(screen.getByTestId("ack-seq-gap-checkbox"));
      fireEvent.click(screen.getByTestId("confirm-undo-btn"));

      await waitFor(() => {
        expect(screen.getByTestId("metric-transferred")).toHaveTextContent("0");
        expect(screen.getByTestId("metric-accuracy-check")).toHaveTextContent("Undone");
        expect(screen.getByText("0% — Transfer undone")).toBeInTheDocument();
      });
      expect(screen.getByTestId("undo-transfer-btn")).toBeDisabled();
      assertNoBannedJargonInPrimaryUI(container, "M6.4 Step 4 SQL rollback");
    } finally {
      URL.createObjectURL = origCreateObjectUrl;
      URL.revokeObjectURL = origRevokeObjectUrl;
    }
  });

  it("M6.5: Step 1 uses single batch compile, shows Cleaned XLSX export ready badge, and pins compile error in footer", async () => {
    const transport = new MockStudioTransport();
    const compileBatchSpy = vi.spyOn(transport, "compileBatch");
    const compileSingleSpy = vi.spyOn(transport, "compileMapping");

    const { container } = render(<StudioWorkspace transport={transport} />);
    const csvFile = new File(["ID,DEPT_CODE,DEPT_NAME\n1,FIN,Finance\n"], "company.csv", {
      type: "text/csv",
    });
    fireEvent.change(screen.getByTestId("source-file-input"), {
      target: { files: [csvFile] },
    });

    const targetBanner = await screen.findByTestId("target-connected-banner");
    expect(targetBanner).toHaveTextContent("Connected — Cleaned XLSX export ready");
    expect(targetBanner).not.toHaveTextContent("0 rows");

    // 1. Failing batch compile shows pinned footer error banner + toast + expandable technical trace
    compileBatchSpy.mockRejectedValueOnce(
      new Error(
        `HTTP 502: Upstream schema compile failed.\nTraceback: simulated backend trace ${"x".repeat(160)}`
      )
    );
    const continueBtn = await screen.findByTestId("continue-to-match-btn");
    await waitFor(() => expect(continueBtn).not.toBeDisabled());
    fireEvent.click(continueBtn);
    const footerErr = await screen.findByTestId("step1-footer-error");
    expect(screen.getByTestId("step1-footer-bar")).toContainElement(footerErr);
    expect(footerErr).toHaveTextContent("Upstream schema compile failed");
    expect(screen.getByTestId("studio-toast")).toBeInTheDocument();
    fireEvent.click(screen.getByTestId("step1-footer-error-tech-toggle"));
    expect(screen.getByTestId("step1-footer-error-tech-detail")).toHaveTextContent("Traceback");
    expect(compileSingleSpy).toHaveBeenCalledTimes(0);

    // 2. Retry succeeds via single compileBatch call (0 per-table compileMapping calls)
    fireEvent.click(screen.getByTestId("continue-to-match-btn"));
    expect(await screen.findByTestId("entity-switcher")).toBeInTheDocument();
    expect(compileBatchSpy).toHaveBeenCalledTimes(2);
    expect(compileSingleSpy).toHaveBeenCalledTimes(0);
    assertNoBannedJargonInPrimaryUI(container, "M6.5 Step 1 batch compile");
  });

  it("M6.5: Step 2 paginates 60 columns, caches entity fetches, clamps/switches Preview Data, and shows plain-English Relationships", async () => {
    const transport = new MockStudioTransport();
    const wideFields = Array.from({ length: 60 }, (_, idx) => ({
      name: `Col_${String(idx).padStart(2, "0")}`,
      field_type: "string",
      nullable: true,
      is_primary_key: idx === 0,
      is_natural_key: false,
      is_auto_number: false,
      read_only: false,
    }));
    const wideEntityA = {
      name: "Wide_A",
      primary_key: "Col_00",
      natural_keys: [],
      fields: wideFields,
      foreign_keys: [
        {
          source_entity: "Wide_A",
          source_field: "OwnerRef",
          target_entity: "Wide_B",
          target_field: "Id",
          nullable: true,
        },
      ],
      side_effects: [],
    };
    const wideEntityB = {
      name: "Wide_B",
      primary_key: "Id",
      natural_keys: [],
      fields: [
        {
          name: "Id",
          field_type: "string",
          nullable: false,
          is_primary_key: true,
          is_natural_key: false,
          is_auto_number: false,
          read_only: false,
        },
      ],
      foreign_keys: [],
      side_effects: [],
    };
    transport.entitiesByConn.set("conn_wide_s", [wideEntityA, wideEntityB]);
    transport.entitiesByConn.set("conn_wide_t", [wideEntityA, wideEntityB]);

    const detailSpy = vi.spyOn(transport, "getEntityDetail");
    const forensicsSpy = vi.spyOn(transport, "analyzeForensics");
    vi.spyOn(transport, "previewMapping").mockResolvedValue({
      rows: [
        {
          row_index: 1,
          source_row: {
            Col_00: `VeryLongUnbrokenLine_${"A".repeat(260)}`,
            Col_01: "bharat",
          },
          target_row: {
            Col_00: `VeryLongUnbrokenLine_${"A".repeat(260)}`,
            Col_01: "India",
          },
          cell_warnings: {},
        },
      ],
      warning_count: 0,
      error_count: 0,
      llm_tokens_at_runtime: 0,
    });
    const toastSpy = vi.fn();

    const makeMappings = (count: number) =>
      Array.from({ length: count }, (_, idx) => {
        const col = `Col_${String(idx).padStart(2, "0")}`;
        return {
          source_field: col,
          source_fields: [col],
          target_field: col,
          mapping_kind: "direct" as const,
          confidence: 1,
          rationale: "Exact",
          needs_review: false,
        };
      });

    const twoPassPlan = {
      sccs: [],
      phases: [
        {
          phase_index: 0,
          mode: "insert" as const,
          entity: "Wide_B",
          cluster_entities: [],
          deferred_fk_fields: [],
          depends_on_entities: [],
        },
        {
          phase_index: 1,
          mode: "patch" as const,
          entity: "Wide_A",
          cluster_entities: [],
          deferred_fk_fields: ["OwnerRef"],
          depends_on_entities: ["Wide_B"],
        },
      ],
      rollback_order: ["Wide_A", "Wide_B"],
      blocking_warnings: [],
    };
    vi.spyOn(transport, "getGateArtifact").mockResolvedValue({
      run_id: "run_m65_step2",
      gate: "schema_approval",
      artifact_hash: "h_m65_s2",
      approved: false,
      payload: { plan: twoPassPlan },
    });

    const { container } = render(
      <Step2MatchFields
        transport={transport}
        runId="run_m65_step2"
        sourceConnId="conn_wide_s"
        targetConnId="conn_wide_t"
        initialMappingSpec={{
          entities: [
            {
              source_entity: "Wide_A",
              target_entity: "Wide_A",
              field_mappings: makeMappings(60),
              match_keys: ["Col_00"],
              fuzzy_match_fields: [],
              numeric_reconcile_fields: [],
            },
            {
              source_entity: "Wide_B",
              target_entity: "Wide_B",
              field_mappings: [
                {
                  source_field: "Id",
                  source_fields: ["Id"],
                  target_field: "Id",
                  mapping_kind: "direct" as const,
                  confidence: 1,
                  rationale: "PK",
                  needs_review: false,
                },
              ],
              match_keys: ["Id"],
              fuzzy_match_fields: [],
              numeric_reconcile_fields: [],
            },
          ],
        }}
        proposalsByEntity={{}}
        initialPlan={twoPassPlan}
        onBack={vi.fn()}
        onToast={toastSpy}
        onCompleteStep2={vi.fn()}
      />
    );

    // 1. Paginated 25 rows out of 60 + column search preserves global row indices
    expect(await screen.findByTestId("columns-page-summary")).toHaveTextContent(
      "Showing 1–25 of 60 columns"
    );
    expect(screen.getByTestId("mapping-row-0")).toBeInTheDocument();
    expect(screen.queryByTestId("mapping-row-25")).not.toBeInTheDocument();

    fireEvent.click(screen.getByTestId("columns-next-btn"));
    expect(screen.getByTestId("columns-page-summary")).toHaveTextContent(
      "Showing 26–50 of 60 columns"
    );
    expect(screen.getByTestId("mapping-row-25")).toBeInTheDocument();

    fireEvent.change(screen.getByTestId("column-search-input"), { target: { value: "Col_59" } });
    expect(screen.getByTestId("columns-page-summary")).toHaveTextContent(
      "Showing 1–1 of 1 columns"
    );
    expect(screen.getByTestId("mapping-row-59")).toBeInTheDocument();
    fireEvent.change(screen.getByTestId("column-search-input"), { target: { value: "" } });

    // 2. Entity schema caching avoids redundant getEntityDetail fetches on switching back
    await waitFor(() => expect(detailSpy).toHaveBeenCalledTimes(2));
    fireEvent.focus(screen.getByTestId("entity-combobox-input"));
    fireEvent.mouseDown(screen.getByTestId("entity-combobox-option-Wide_B"));
    await waitFor(() => expect(detailSpy).toHaveBeenCalledTimes(4));
    fireEvent.focus(screen.getByTestId("entity-combobox-input"));
    fireEvent.mouseDown(screen.getByTestId("entity-combobox-option-Wide_A"));
    expect(await screen.findByTestId("columns-page-summary")).toHaveTextContent(
      "Showing 1–25 of 60 columns"
    );
    expect(detailSpy).toHaveBeenCalledTimes(4);

    // 3. Preview Data clamps cells cleanly and switches Formatted / Original / Compare views
    fireEvent.click(screen.getByTestId("tab-preview-data"));
    const previewTable = await screen.findByTestId("preview-data-table");
    expect(previewTable).toHaveTextContent("India");
    const clampedTd = previewTable.querySelector("tbody td.max-w-\\[240px\\].truncate");
    expect(clampedTd).not.toBeNull();

    fireEvent.click(screen.getByTestId("preview-mode-source"));
    expect(previewTable).toHaveTextContent("bharat");

    fireEvent.click(screen.getByTestId("preview-mode-compare"));
    expect(previewTable).toHaveTextContent("Col_01 (Before) / Col_01 (After)");
    expect(previewTable).toHaveTextContent("bharat");
    expect(previewTable).toHaveTextContent("India");

    // 4. Relationships renders numbered passes + FK links table and NEVER auto-calls analyzeForensics
    fireEvent.click(screen.getByTestId("tab-relationships"));
    const orderPanel = await screen.findByTestId("relationships-transfer-order");
    expect(orderPanel).toHaveTextContent("Pass 1 — Create base records");
    expect(orderPanel).toHaveTextContent("Pass 2 — Link circular references");
    const fkPanel = screen.getByTestId("relationships-fk-links");
    expect(fkPanel).toHaveTextContent("Wide_A");
    expect(fkPanel).toHaveTextContent("OwnerRef → Id");
    expect(fkPanel).toHaveTextContent("Wide_B");
    expect(forensicsSpy).toHaveBeenCalledTimes(0);

    fireEvent.click(screen.getByTestId("scan-hidden-links-btn"));
    await waitFor(() => expect(forensicsSpy).toHaveBeenCalledTimes(1));
    await waitFor(() =>
      expect(screen.getByTestId("scan-hidden-links-btn")).toHaveTextContent("Scan for hidden links")
    );

    // 5. Sticky Step 2 footer error banner + toast
    vi.spyOn(transport, "updateMapping").mockRejectedValueOnce(new Error("Validation error on mapping"));
    fireEvent.click(screen.getByTestId("continue-to-clean-btn"));
    const step2Err = await screen.findByTestId("step2-footer-error");
    expect(screen.getByTestId("step2-footer-bar")).toContainElement(step2Err);
    expect(toastSpy).toHaveBeenCalledWith("Validation error on mapping", "error");
    assertNoBannedJargonInPrimaryUI(container, "M6.5 Step 2 UI");
  });

  it("M6.5: Step 3 and Step 4 pin action errors inside sticky footer bars with error toasts", async () => {
    const transport = new MockStudioTransport();
    const s3Toast = vi.fn();
    vi.spyOn(transport, "getRunSummary").mockResolvedValueOnce({
      run_id: "run_err_s3",
      state: "AWAITING_HYGIENE_APPROVAL",
      record_counts: {},
      decisions: [],
      reconciliation: null,
    });
    vi.spyOn(transport, "approveGate").mockRejectedValueOnce(new Error("Gate expired on server"));

    const { unmount: unmountS3, container: c3 } = render(
      <Step3CleanReview
        transport={transport}
        runId="run_err_s3"
        sourceConnId="conn_src_csv"
        entityNames={["Departments"]}
        onBack={vi.fn()}
        onToast={s3Toast}
        onCompleteStep3={vi.fn()}
      />
    );
    fireEvent.click(await screen.findByTestId("approve-start-transfer-btn"));
    const s3Err = await screen.findByTestId("step3-footer-error");
    expect(screen.getByTestId("step3-footer-bar")).toContainElement(s3Err);
    expect(s3Toast).toHaveBeenCalledWith("Gate expired on server", "error");
    assertNoBannedJargonInPrimaryUI(c3, "M6.5 Step 3 footer error");

    const s4Toast = vi.fn();
    vi.spyOn(transport, "downloadExportFile").mockRejectedValueOnce(
      new Error("Download link timed out")
    );
    const { container: c4 } = render(
      <Step4TransferReport
        transport={transport}
        runId="run_err_s4"
        targetConnId="conn_tgt_export"
        targetProtocol="file_export"
        targetExportFormat="xlsx"
        events={[]}
        wsStatus="closed"
        initialRunSummary={{
          run_id: "run_err_s4",
          state: "COMPLETED",
          record_counts: { SUCCEEDED: 5, QUARANTINED: 0, BLOCKED_ON_PARENT: 0 },
          decisions: [],
          reconciliation: null,
        }}
        onBack={vi.fn()}
        onToast={s4Toast}
        onRunSummaryChange={vi.fn()}
      />
    );
    fireEvent.click(await screen.findByTestId("download-cleaned-file-btn"));
    const s4Err = await screen.findByTestId("step4-footer-error");
    expect(screen.getByTestId("step4-footer-bar")).toContainElement(s4Err);
    expect(s4Toast).toHaveBeenCalledWith("Download link timed out", "error");
    assertNoBannedJargonInPrimaryUI(c4, "M6.5 Step 4 footer error");
  });

  it("M6.6: Step 2 searchable combobox, collapsible Relationships chips, and timeout-safe forensics", async () => {
    const transport = new MockStudioTransport();
    const entities20 = Array.from({ length: 20 }, (_, i) => ({
      source_entity: `Obj_${String(i + 1).padStart(2, "0")}`,
      target_entity: `Obj_${String(i + 1).padStart(2, "0")}`,
      field_mappings: [{ source_field: "Name", target_field: "Name" }],
      match_keys: ["Id"],
      fuzzy_match_fields: ["Name"],
      numeric_reconcile_fields: [],
    }));
    const plan20 = {
      sccs: [],
      phases: entities20.map((e, i) => ({
        phase_index: i,
        mode: "insert" as const,
        entity: e.source_entity,
        cluster_entities: [e.source_entity],
        deferred_fk_fields: [],
        depends_on_entities: [],
      })),
      rollback_order: [],
      blocking_warnings: [],
    };
    vi.spyOn(transport, "getGateArtifact").mockResolvedValue({
      run_id: "run_m66_s2",
      gate: "schema_approval",
      artifact_hash: "h_m66_s2",
      approved: false,
      payload: { plan: plan20 },
    });
    const forensicsSpy = vi
      .spyOn(transport, "analyzeForensics")
      .mockRejectedValueOnce(new Error("Upstream forensics timeout"))
      .mockResolvedValueOnce({
        conn_id: "conn_s",
        proposals: [],
        note: "Scanned top 20 of 20 tables in 1.2s",
      });

    const { container } = render(
      <Step2MatchFields
        transport={transport}
        runId="run_m66_s2"
        sourceConnId="conn_s"
        targetConnId="conn_t"
        initialMappingSpec={{ entities: entities20 }}
        proposalsByEntity={{}}
        initialPlan={plan20}
        onBack={vi.fn()}
        onCompleteStep2={vi.fn()}
      />
    );

    const combo = screen.getByTestId("entity-combobox-input") as HTMLInputElement;
    fireEvent.focus(combo);
    fireEvent.change(combo, { target: { value: "Obj_18" } });
    const opt18 = await screen.findByTestId("entity-combobox-option-Obj_18");
    fireEvent.mouseDown(opt18);
    expect(screen.getByTestId("entity-switcher-counter")).toHaveTextContent("Table 18 of 20");

    // Relationships tab collapses Pass 1 list cleanly (12 initially) + expand toggle
    fireEvent.click(screen.getByTestId("tab-relationships"));
    const orderPanel = await screen.findByTestId("relationships-transfer-order");
    expect(orderPanel).toHaveTextContent("Pass 1 — Create base records (20 tables)");
    expect(screen.queryByText("Obj_19")).not.toBeInTheDocument();
    fireEvent.click(screen.getByTestId("toggle-pass1-entities-btn"));
    expect(screen.getByText("Obj_19")).toBeInTheDocument();

    // Forensics button recovers cleanly on error and forwards selected entity names
    fireEvent.click(screen.getByTestId("scan-hidden-links-btn"));
    await waitFor(() =>
      expect(screen.getByTestId("scan-hidden-links-btn")).toHaveTextContent("Scan for hidden links")
    );
    expect(forensicsSpy).toHaveBeenCalledWith(
      "conn_s",
      entities20.map((e) => e.source_entity)
    );
    fireEvent.click(screen.getByTestId("scan-hidden-links-btn"));
    await waitFor(() =>
      expect(screen.getByText("Scanned top 20 of 20 tables in 1.2s")).toBeInTheDocument()
    );
    assertNoBannedJargonInPrimaryUI(container, "M6.6 Step 2 combobox & relationships");
  });

  it("M6.6: Step 3 surfaces 404 gate errors honestly, filters/paginates duplicates, and collapses unchanged fields", async () => {
    const transport = new MockStudioTransport();
    const err404 = Object.assign(new Error("HTTP 404: hygiene_approval not ready"), { status: 404 });
    const gateSpy = vi.spyOn(transport, "getGateArtifact").mockRejectedValueOnce(err404);

    const { rerender, container } = render(
      <Step3CleanReview
        transport={transport}
        runId="run_m66_404"
        sourceConnId="conn_src_csv"
        entityNames={["Opportunity"]}
        onBack={vi.fn()}
        onCompleteStep3={vi.fn()}
      />
    );

    const gateErr = await screen.findByTestId("step3-gate-error");
    expect(gateErr).toHaveTextContent(
      "Field mapping approval is not complete yet — return to Step 2 and click Continue."
    );
    expect(screen.queryByTestId("no-duplicates-banner")).not.toBeInTheDocument();
    expect(screen.getByTestId("approve-start-transfer-btn")).toBeDisabled();

    // Now simulate 6 duplicate groups across 2 entities + 12 fields (diff-only collapse + pagination)
    gateSpy.mockRestore();
    const sixGroups = Array.from({ length: 6 }, (_, idx) => {
      const entity = idx === 0 ? "Allocated_Scheme__c" : "Opportunity";
      const recA: Record<string, string | number | null> = {
        Name: `Deal ${idx}`,
        Email: `d${idx}@example.com`,
        City: "Mumbai",
        Extra_Same_1: "SameA",
        Extra_Same_2: "SameB",
        Extra_Same_3: "SameC",
        Extra_Same_4: "SameD",
        Extra_Same_5: "SameE",
        Extra_Same_6: "SameF",
        Extra_Same_7: "SameG",
        Description: "Row A description",
      };
      const recB: Record<string, string | number | null> = {
        ...recA,
        Description: "Row B different note",
      };
      return {
        cluster_id: `${entity}:G${idx + 1}`,
        entity,
        golden_source_id: `G${idx + 1}`,
        merged_source_ids: [`G${idx + 1}`, `D${idx + 1}`],
        match_score: idx === 1 ? 0.91 : 0.99,
        blocking_key: `b${idx}`,
        reason: "Exact match",
        auto_selected: idx !== 1,
        excluded: idx === 1,
        before_records: [recA, recB],
        golden_record: recA,
      };
    });

    vi.spyOn(transport, "getGateArtifact").mockResolvedValue({
      run_id: "run_m66_dups",
      gate: "hygiene_approval",
      artifact_hash: "h2",
      approved: false,
      payload: {
        proposals: sixGroups,
        excluded_cluster_ids: ["Opportunity:G2"],
        auto_clean_summary: "Found 6 groups",
      },
    });
    const vetoSpy = vi.spyOn(transport, "updateMergeVetoes").mockResolvedValue({
      run_id: "run_m66_dups",
      excluded_cluster_ids: [],
      gate2_artifact_hash: "h2_v2",
      merged_duplicates: { Allocated_Scheme__c: 1, Opportunity: 5 },
      auto_clean_summary: "Included all 6",
      proposals: sixGroups.map((g) => ({ ...g, excluded: false })),
    });

    rerender(
      <Step3CleanReview
        transport={transport}
        runId="run_m66_dups"
        sourceConnId="conn_src_csv"
        entityNames={["Allocated_Scheme__c", "Opportunity"]}
        onBack={vi.fn()}
        onCompleteStep3={vi.fn()}
      />
    );

    await screen.findByTestId("dup-review-toolbar");
    // Unchanged extra fields hidden initially, Needs review pill on G2; click Inspect to view diff
    expect(screen.getByTestId("duplicate-merge-G2")).toHaveTextContent(
      "Needs review — kept separate"
    );
    expect(screen.getByTestId("duplicate-merge-G1")).not.toHaveTextContent("Extra_Same_7");
    fireEvent.click(screen.getByTestId("inspect-dup-G1"));
    expect(screen.getByTestId("duplicate-merge-G1")).not.toHaveTextContent("Extra_Same_7");
    fireEvent.click(screen.getByTestId("toggle-dup-all-fields-G1"));
    expect(screen.getByTestId("duplicate-merge-G1")).toHaveTextContent("Extra_Same_7");

    // Pagination shows 5 on page 1, G6 on page 2
    expect(screen.getByTestId("dup-pagination-bar")).toHaveTextContent("Showing 1–5 of 6");
    expect(screen.queryByTestId("duplicate-merge-G6")).not.toBeInTheDocument();
    fireEvent.click(screen.getByTestId("dup-page-next-btn"));
    expect(screen.getByTestId("duplicate-merge-G6")).toBeInTheDocument();

    // Entity filter + bulk include all
    fireEvent.click(screen.getByTestId("dup-filter-entity-Allocated_Scheme__c"));
    expect(screen.getByTestId("duplicate-merge-G1")).toBeInTheDocument();
    expect(screen.queryByTestId("duplicate-merge-G6")).not.toBeInTheDocument();
    fireEvent.click(screen.getByTestId("bulk-include-all-dups"));
    await waitFor(() => expect(vetoSpy).toHaveBeenCalledWith("run_m66_dups", []));
    assertNoBannedJargonInPrimaryUI(container, "M6.6 Step 3 diff-only & filter");
  });

  it("M6.6: Step 4 coalesces timeline events, renders PASS2_PATCHED summary inside bounded scroll container", () => {
    const transport = new MockStudioTransport();
    const events: RunEvent[] = [
      {
        run_id: "run_m66_s4",
        seq_no: 1,
        event_type: "PASS2_PATCHED",
        payload: { entity: "Contact", records_patched: 15 },
        timestamp_utc: "2026-12-13T10:00:00Z",
      },
      {
        run_id: "run_m66_s4",
        seq_no: 2,
        event_type: "PARITY_VERIFIED",
        payload: { passed: true, state: "COMPLETED" },
        timestamp_utc: "2026-12-13T10:00:01Z",
      },
      {
        run_id: "run_m66_s4",
        seq_no: 3,
        event_type: "PARITY_VERIFIED",
        payload: { passed: true, state: "COMPLETED" },
        timestamp_utc: "2026-12-13T10:00:02Z",
      },
    ];
    const { container } = render(
      <Step4TransferReport
        transport={transport}
        runId="run_m66_s4"
        targetConnId="conn_t"
        targetProtocol="yaml_profile"
        targetExportFormat="xlsx"
        events={events}
        wsStatus="closed"
        initialRunSummary={{
          run_id: "run_m66_s4",
          state: "COMPLETED",
          record_counts: { SUCCEEDED: 15, QUARANTINED: 0, BLOCKED_ON_PARENT: 0 },
          decisions: [],
          reconciliation: null,
        }}
        onBack={vi.fn()}
        onRunSummaryChange={vi.fn()}
      />
    );
    const scrollBox = screen.getByTestId("transfer-timeline-scroll");
    expect(scrollBox.className).toContain("max-h-[400px]");
    expect(scrollBox.className).toContain("overflow-y-auto");
    expect(scrollBox).toHaveTextContent("Linked 15 circular references on Contact");
    expect(screen.getAllByText(/Accuracy check verified — 100% match/i)).toHaveLength(1);
    assertNoBannedJargonInPrimaryUI(container, "M6.6 Step 4 timeline");
  });

  it("M7: Step 2 Relationships renders complete backend in_scope_links consistently across Next navigation and filters by activeEntity", async () => {
    const transport = new MockStudioTransport();
    vi.spyOn(transport, "getEntityDetail").mockImplementation(async (_conn, ent) => ({
      name: ent,
      primary_key: "Id",
      natural_keys: [],
      fields: [
        {
          name: "Id",
          field_type: "string",
          nullable: false,
          is_primary_key: true,
          is_natural_key: false,
          is_auto_number: false,
          read_only: false,
        },
      ],
      foreign_keys: [],
      side_effects: [],
    }));
    vi.spyOn(transport, "getGateArtifact").mockResolvedValue({
      run_id: "run_m7_links",
      gate: "schema_approval",
      artifact_hash: "h1",
      approved: false,
      payload: {
        in_scope_links: [
          {
            child_entity: "Orders",
            child_field: "AccountId",
            parent_entity: "Accounts",
            parent_field: "Id",
          },
          {
            child_entity: "Invoices",
            child_field: "OrderId",
            parent_entity: "Orders",
            parent_field: "Id",
          },
          {
            child_entity: "Payments",
            child_field: "VendorId",
            parent_entity: "Vendors",
            parent_field: "Id",
          },
        ],
        plan: {
          sccs: [],
          phases: [
            { phase_index: 0, mode: "insert", entity: "Accounts", cluster_entities: [], deferred_fk_fields: [], depends_on_entities: [] },
            { phase_index: 1, mode: "insert", entity: "Orders", cluster_entities: [], deferred_fk_fields: [], depends_on_entities: ["Accounts"] },
          ],
          rollback_order: ["Orders", "Accounts"],
          blocking_warnings: [],
        },
      },
    });

    const { container } = render(
      <Step2MatchFields
        transport={transport}
        runId="run_m7_links"
        sourceConnId="src"
        targetConnId="tgt"
        initialMappingSpec={{
          entities: [
            {
              source_entity: "Accounts",
              target_entity: "Accounts",
              field_mappings: [{ source_field: "Id", target_field: "Id", mapping_kind: "direct" }],
              match_keys: ["Id"],
              fuzzy_match_fields: [],
              numeric_reconcile_fields: [],
            },
            {
              source_entity: "Orders",
              target_entity: "Orders",
              field_mappings: [{ source_field: "Id", target_field: "Id", mapping_kind: "direct" }],
              match_keys: ["Id"],
              fuzzy_match_fields: [],
              numeric_reconcile_fields: [],
            },
          ],
        }}
        proposalsByEntity={{}}
        initialPlan={null}
        onBack={vi.fn()}
        onCompleteStep2={vi.fn()}
      />
    );

    fireEvent.click(screen.getByTestId("tab-relationships"));
    const fkPanel = await screen.findByTestId("relationships-fk-links");
    expect(fkPanel).toHaveTextContent("Orders");
    expect(fkPanel).toHaveTextContent("Invoices");
    expect(fkPanel).toHaveTextContent("Payments");

    // Switching entity keeps ALL backend links stable
    fireEvent.focus(screen.getByTestId("entity-combobox-input"));
    fireEvent.mouseDown(screen.getByTestId("entity-combobox-option-Orders"));
    expect(fkPanel).toHaveTextContent("Orders");
    expect(fkPanel).toHaveTextContent("Invoices");
    expect(fkPanel).toHaveTextContent("Payments");

    // Checking "Only show links for Orders" excludes unrelated Payments -> Vendors link
    fireEvent.click(screen.getByTestId("only-active-entity-links-checkbox"));
    expect(fkPanel).toHaveTextContent("Orders");
    expect(fkPanel).toHaveTextContent("Invoices");
    expect(fkPanel).not.toHaveTextContent("Payments");

    fireEvent.click(screen.getByTestId("only-active-entity-links-checkbox"));
    fireEvent.change(screen.getByTestId("links-search-input"), { target: { value: "VendorId" } });
    expect(fkPanel).toHaveTextContent("Payments");
    expect(fkPanel).not.toHaveTextContent("AccountId");
    assertNoBannedJargonInPrimaryUI(container, "M7 Step 2 Relationships");
  });

  it("M7: Step 3 renders collapsed accordion rows, lets users Inspect unchecked Needs review groups (+39 more), and transitions Step 3->4 with background:true", async () => {
    const transport = new MockStudioTransport();
    const samples5 = Array.from({ length: 5 }, (_, idx) => ({
      Id: `A${idx + 1}`,
      Name: idx === 0 ? "Acme West Coast" : `Acme West Coast v${idx + 1}`,
      Tier: idx === 0 ? "Gold" : "Silver",
    }));
    vi.spyOn(transport, "getRunSummary").mockImplementation(async (rid) => ({
      run_id: rid,
      state: "AWAITING_EXECUTION_APPROVAL",
      record_counts: {},
      decisions: [],
      reconciliation: null,
    }));
    vi.spyOn(transport, "getGateArtifact").mockImplementation(async (rid, gate) => {
      if (gate === "hygiene_approval") {
        return {
          run_id: rid,
          gate,
          artifact_hash: "h2_m7",
          approved: false,
          payload: {
            merged_duplicates: { Account: 0 },
            excluded_cluster_ids: ["Account:A44"],
            auto_clean_summary: "Found 1 cluster",
            proposals: [
              {
                cluster_id: "Account:A44",
                entity: "Account",
                golden_source_id: "A44",
                merged_source_ids: Array.from({ length: 44 }, (_, i) => `A${i + 1}`),
                match_score: 0.91,
                blocking_key: "ACME",
                reason: "Matched 44 accounts on Name",
                auto_selected: false,
                excluded: true,
                before_records: samples5,
                golden_record: samples5[0],
                total_records_in_cluster: 44,
              },
            ],
          },
        };
      }
      return {
        run_id: rid,
        gate,
        artifact_hash: "h3_m7",
        approved: false,
        payload: {},
      };
    });
    const resumeSpy = vi.spyOn(transport, "resumeRun").mockResolvedValue({
      run_id: "run_m7_s3",
      state: "RUNNING",
      record_counts: {},
      decisions: [],
      reconciliation: null,
    });
    const onCompleteStep3 = vi.fn();

    const { container } = render(
      <Step3CleanReview
        transport={transport}
        runId="run_m7_s3"
        sourceConnId="src"
        entityNames={["Account"]}
        onBack={vi.fn()}
        onCompleteStep3={onCompleteStep3}
      />
    );

    const card = await screen.findByTestId("duplicate-merge-A44");
    expect(card).toHaveTextContent("Account · Acme West Coast · 44 matching records → 1");
    expect(card).toHaveTextContent("Needs review — kept separate");
    // Collapsed by default: Before/After diff not rendered until Inspect is clicked
    expect(card).not.toHaveTextContent("Before (Duplicate rows)");

    fireEvent.click(screen.getByTestId("inspect-dup-A44"));
    expect(card).toHaveTextContent("Before (Duplicate rows)");
    expect(card).toHaveTextContent("+ 39 more matching records");

    // Approve & Start Transfer triggers background:true and navigates immediately to Step 4
    fireEvent.click(screen.getByTestId("approve-start-transfer-btn"));
    await waitFor(() =>
      expect(resumeSpy).toHaveBeenCalledWith("run_m7_s3", { background: true })
    );
    await waitFor(() => expect(onCompleteStep3).toHaveBeenCalledTimes(1));
    assertNoBannedJargonInPrimaryUI(container, "M7 Step 3 accordion & async");

    // Step 4 displays live transfer progress bar from PROGRESS_UPDATED events
    const liveEvents: RunEvent[] = [
      {
        run_id: "run_m7_s3",
        seq_no: 1,
        event_type: "PROGRESS_UPDATED",
        payload: {
          phase: "transferring",
          completed_tables: 4,
          total_tables: 10,
          current_entity: "Contact",
          rows_processed: 40000,
        },
        timestamp_utc: "2026-12-14T12:00:00Z",
      },
    ];
    const { container: c4 } = render(
      <Step4TransferReport
        transport={transport}
        runId="run_m7_s3"
        targetConnId="tgt"
        targetProtocol="yaml_profile"
        targetExportFormat="xlsx"
        events={liveEvents}
        wsStatus="connected"
        initialRunSummary={{
          run_id: "run_m7_s3",
          state: "EXECUTING",
          record_counts: { SUCCEEDED: 40000 },
          decisions: [],
          reconciliation: null,
        }}
        onBack={vi.fn()}
        onRunSummaryChange={vi.fn()}
      />
    );
    expect(screen.getByTestId("step4-live-progress")).toHaveTextContent(
      "Transferring table 4 of 10 (Contact)"
    );
    assertNoBannedJargonInPrimaryUI(c4, "M7 Step 4 live progress");
  });

  it("M7.1: Step 3 renders Merge all & collapses >3 safety notices; Step 2 shows explicit 0-link forensics message", async () => {
    const transport = new MockStudioTransport();
    vi.spyOn(transport, "getGateArtifact").mockImplementation(async (rid, gate) => ({
      run_id: rid,
      gate,
      artifact_hash: "h2_m71",
      approved: false,
      payload: {
        merged_duplicates: { Account: 1 },
        excluded_cluster_ids: [],
        auto_clean_summary: "Found 1 cluster",
        proposals: [
          {
            cluster_id: "Account:A1",
            entity: "Account",
            golden_source_id: "A1",
            merged_source_ids: ["A1", "A2"],
            match_score: 0.99,
            blocking_key: "ACME",
            reason: "Exact match",
            auto_selected: true,
            excluded: false,
            before_records: [{ Id: "A1", Name: "Acme" }, { Id: "A2", Name: "Acme" }],
            golden_record: { Id: "A1", Name: "Acme" },
            total_records_in_cluster: 2,
          },
        ],
      },
    }));
    vi.spyOn(transport, "getSafetyPreview").mockResolvedValue({
      affected_entities: ["Account"],
      estimated_inserts: { Account: 10 },
      sequence_findings: [],
      side_effects: [],
      parent_lock_order_applied: true,
      irreversible_risk_score: 0.1,
      warnings: [
        "Notice one: read-only fields skipped",
        "Notice two: trigger active on Account",
        "Notice three: audit timestamp preserved",
        "Notice four: lookup sort enabled",
      ],
    });

    const { unmount: unmountS3, container: c3 } = render(
      <Step3CleanReview
        transport={transport}
        runId="run_m71_s3"
        sourceConnId="src"
        entityNames={["Account"]}
        onBack={vi.fn()}
        onCompleteStep3={vi.fn()}
      />
    );

    const mergeBtn = await screen.findByTestId("bulk-include-all-dups");
    expect(mergeBtn).toHaveTextContent("Merge all");
    expect(screen.getByTestId("bulk-exclude-all-dups")).toHaveTextContent("Keep all separate");

    const noticesBox = await screen.findByTestId("safety-notices-box");
    expect(noticesBox).toHaveTextContent("Notice one");
    expect(noticesBox).toHaveTextContent("Notice two");
    expect(noticesBox).not.toHaveTextContent("Notice three");
    expect(screen.getByTestId("toggle-safety-warnings-btn")).toHaveTextContent("Show all 4 notices");
    fireEvent.click(screen.getByTestId("toggle-safety-warnings-btn"));
    expect(noticesBox).toHaveTextContent("Notice four");
    assertNoBannedJargonInPrimaryUI(c3, "M7.1 Step 3 Merge all & collapsed warnings");
    unmountS3();

    // Step 2 explicit "No additional hidden links found" message on 0-link forensics scan
    vi.spyOn(transport, "getGateArtifact").mockResolvedValue({
      run_id: "run_m71_s2",
      gate: "schema_approval",
      artifact_hash: "g1_m71",
      approved: false,
      payload: {
        in_scope_links: [
          {
            child_entity: "Contact",
            child_field: "AccountId",
            parent_entity: "Account",
            parent_field: "Id",
          },
        ],
      },
    });
    vi.spyOn(transport, "analyzeForensics").mockResolvedValue({
      conn_id: "src",
      proposals: [],
      note: null,
      sampled_entities: 10,
      skipped_entities: [],
    });

    const { container: c2 } = render(
      <Step2MatchFields
        transport={transport}
        runId="run_m71_s2"
        sourceConnId="src"
        targetConnId="tgt"
        sourceProtocol="yaml_profile"
        targetProtocol="file_export"
        initialMappingSpec={{
          entities: [
            {
              source_entity: "Account",
              target_entity: "Account",
              field_mappings: [{ source_field: "Name", target_field: "Name" }],
              match_keys: [],
              fuzzy_match_fields: [],
              numeric_reconcile_fields: [],
            },
          ],
        }}
        proposalsByEntity={{}}
        initialPlan={null}
        onBack={vi.fn()}
        onCompleteStep2={vi.fn()}
      />
    );
    await screen.findByTestId("tab-relationships");
    fireEvent.click(screen.getByTestId("tab-relationships"));
    expect(
      screen.getByText(/Useful for spreadsheets or legacy databases without built-in table links/i)
    ).toBeInTheDocument();
    fireEvent.click(screen.getByTestId("scan-hidden-links-btn"));
    const scanResult = await screen.findByTestId("relationships-scan-result");
    expect(scanResult).toHaveTextContent(
      "No additional hidden links found (checked 10 tables; 1 schema link already active)"
    );
    assertNoBannedJargonInPrimaryUI(c2, "M7.1 Step 2 forensics copy");
  });

  it("M7.1: Step 4 filters PROGRESS_UPDATED from timeline, avoids repeated certificate fetches, and Step 1 shows export loading spinner", async () => {
    const transport = new MockStudioTransport();
    const certSpy = vi.spyOn(transport, "getCertificate").mockResolvedValue(null as never);
    const getSummarySpy = vi.spyOn(transport, "getRunSummary").mockResolvedValue({
      run_id: "run_m71_s4",
      state: "EXECUTING",
      record_counts: { SUCCEEDED: 12 },
      live_progress: {
        phase: "transferring",
        completed_tables: 3,
        total_tables: 10,
        current_entity: "Account",
        rows_processed: 12000,
      },
      decisions: [],
      reconciliation: null,
    });

    const initialEvents: RunEvent[] = [
      {
        run_id: "run_m71_s4",
        seq_no: 1,
        event_type: "PHASE_STARTED",
        payload: { stage: "EXECUTING" },
        timestamp_utc: "2026-12-14T12:00:00Z",
      },
      {
        run_id: "run_m71_s4",
        seq_no: 2,
        event_type: "BATCH_PROGRESS",
        payload: { entity: "EmptyA", mode: "insert", succeeded: 0, total: 0 },
        timestamp_utc: "2026-12-14T12:00:01Z",
      },
      {
        run_id: "run_m71_s4",
        seq_no: 3,
        event_type: "BATCH_PROGRESS",
        payload: { entity: "EmptyB", mode: "insert", succeeded: 0, total: 0 },
        timestamp_utc: "2026-12-14T12:00:02Z",
      },
      {
        run_id: "run_m71_s4",
        seq_no: 4,
        event_type: "PROGRESS_UPDATED",
        payload: {
          phase: "transferring",
          completed_tables: 3,
          total_tables: 10,
          current_entity: "Account",
          rows_processed: 12000,
        },
        timestamp_utc: "2026-12-14T12:00:03Z",
      },
    ];

    const { rerender, container: c4 } = render(
      <Step4TransferReport
        transport={transport}
        runId="run_m71_s4"
        targetConnId="tgt"
        targetProtocol="file_export"
        targetExportFormat="xlsx"
        events={initialEvents}
        wsStatus="connected"
        liveProgress={{
          phase: "transferring",
          completed_tables: 3,
          total_tables: 10,
          current_entity: "Account",
          rows_processed: 12000,
        }}
        initialRunSummary={{
          run_id: "run_m71_s4",
          state: "EXECUTING",
          record_counts: { SUCCEEDED: 12 },
          decisions: [],
          reconciliation: null,
        }}
        onBack={vi.fn()}
        onRunSummaryChange={vi.fn()}
      />
    );

    await waitFor(() => expect(certSpy).toHaveBeenCalledTimes(1));
    expect(screen.getByTestId("step4-live-progress")).toHaveTextContent(
      "Transferring table 3 of 10 (Account)"
    );
    const timeline = screen.getByTestId("transfer-timeline-scroll");
    expect(timeline).not.toHaveTextContent("Transferred table 3 of 10");
    expect(timeline).toHaveTextContent("Verified 2 empty tables (0 records)");

    // Push additional intermediate stream events -> must NOT re-fetch /certificate
    const nextEvents: RunEvent[] = [
      ...initialEvents,
      {
        run_id: "run_m71_s4",
        seq_no: 5,
        event_type: "BATCH_PROGRESS",
        payload: { entity: "Account", mode: "insert", succeeded: 12, total: 12 },
        timestamp_utc: "2026-12-14T12:00:04Z",
      },
    ];
    rerender(
      <Step4TransferReport
        transport={transport}
        runId="run_m71_s4"
        targetConnId="tgt"
        targetProtocol="file_export"
        targetExportFormat="xlsx"
        events={nextEvents}
        wsStatus="connected"
        liveProgress={{
          phase: "transferring",
          completed_tables: 6,
          total_tables: 10,
          current_entity: "Contact",
          rows_processed: 24000,
        }}
        initialRunSummary={{
          run_id: "run_m71_s4",
          state: "EXECUTING",
          record_counts: { SUCCEEDED: 24 },
          decisions: [],
          reconciliation: null,
        }}
        onBack={vi.fn()}
        onRunSummaryChange={vi.fn()}
      />
    );
    expect(screen.getByTestId("step4-live-progress")).toHaveTextContent(
      "Transferring table 6 of 10 (Contact)"
    );
    expect(certSpy).toHaveBeenCalledTimes(1);

    // Transition into terminal PARITY_VERIFIED -> fetches certificate once for COMPLETED
    getSummarySpy.mockResolvedValue({
      run_id: "run_m71_s4",
      state: "COMPLETED",
      record_counts: { SUCCEEDED: 24 },
      decisions: [],
      reconciliation: { passed: true, entities: [] },
    });
    rerender(
      <Step4TransferReport
        transport={transport}
        runId="run_m71_s4"
        targetConnId="tgt"
        targetProtocol="file_export"
        targetExportFormat="xlsx"
        events={[
          ...nextEvents,
          {
            run_id: "run_m71_s4",
            seq_no: 6,
            event_type: "PARITY_VERIFIED",
            payload: { passed: true, state: "COMPLETED" },
            timestamp_utc: "2026-12-14T12:00:05Z",
          },
        ]}
        wsStatus="connected"
        initialRunSummary={{
          run_id: "run_m71_s4",
          state: "COMPLETED",
          record_counts: { SUCCEEDED: 24 },
          decisions: [],
          reconciliation: { passed: true, entities: [] },
        }}
        onBack={vi.fn()}
        onRunSummaryChange={vi.fn()}
      />
    );
    await waitFor(() => expect(certSpy).toHaveBeenCalledTimes(2));
    assertNoBannedJargonInPrimaryUI(c4, "M7.1 Step 4 fetch dedup & clean timeline");

    // Step 1 shows destination export loading indicator during syncFileExportTarget
    let resolveReg!: () => void;
    vi.spyOn(transport, "registerConnection").mockImplementation(
      () =>
        new Promise((resolve) => {
          resolveReg = () =>
            resolve({
              conn_id: "conn_tgt_slow",
              protocol: "file_export",
              endpoint_url: "export://cleaned.xlsx",
              allow_private_network: false,
            });
        })
    );
    const { container: c1 } = render(
      <Step1Connect
        transport={transport}
        initialState={{
          sourceConn: null,
          targetConn: null,
          sourceEntities: [],
          targetEntities: [],
          targetExportFormat: "xlsx",
          selectedPairs: [],
        }}
        onCompleteStep1={vi.fn()}
      />
    );
    fireEvent.click(screen.getByTestId("target-file-ready-btn"));
    expect(await screen.findByTestId("target-loading-banner")).toHaveTextContent(
      "Preparing export destination..."
    );
    await act(async () => {
      resolveReg();
    });
    assertNoBannedJargonInPrimaryUI(c1, "M7.1 Step 1 destination spinner");
  });

  it("M7.2: auto-probes Destination OAuth, smart-matches tables cleanly, keeps Adjust inline, unifies Step2/3, and groups Step4 errors", async () => {
    window.sessionStorage.clear();
    const transport = new MockStudioTransport();
    const catalog20 = [
      "AI_Agent_Conversation_Entry__c",
      "BillingRule__c",
      ...Array.from({ length: 16 }, (_, idx) => `Custom_Obj_${idx + 1}__c`),
      "Account",
      "Contact",
    ].map((name) => ({
      name,
      primary_key: "Id",
      natural_keys: [],
      fields: [],
      foreign_keys: [],
      side_effects: [],
    }));
    const srcEntitiesSchema = [
      { name: "Client_Accounts", primary_key: "Client Ref", natural_keys: [], fields: [], foreign_keys: [], side_effects: [] },
      { name: "Key_Contacts", primary_key: "Contact Ref", natural_keys: [], fields: [], foreign_keys: [], side_effects: [] },
      { name: "Unmatched_Notes", primary_key: "Note Id", natural_keys: [], fields: [], foreign_keys: [], side_effects: [] },
    ];
    transport.entitiesByConn.set("conn_m72_src", srcEntitiesSchema);
    transport.entitiesByConn.set("conn_m72_tgt", catalog20);

    vi.spyOn(transport, "listOAuthProviders").mockResolvedValue({
      byoa_enabled: true,
      providers: [
        {
          id: "salesforce",
          label: "Salesforce",
          supports_custom_domain: true,
          tile_hints: ["salesforce"],
          scopes: ["api", "refresh_token"],
          default_protocol: "yaml_profile",
          default_profile_template: "salesforce_bulk_v2",
        },
      ],
    });
    const origProbe = transport.probeConnection.bind(transport);
    const probeSpy = vi.spyOn(transport, "probeConnection").mockImplementation(async (req) => {
      if (req.conn_id) {
        transport.entitiesByConn.set(req.conn_id, catalog20);
      }
      return origProbe(req);
    });
    const startOAuthSpy = vi.spyOn(transport, "startOAuth");

    const popupMock = {
      location: { href: "" },
      closed: false,
      close: vi.fn(),
      document: { open: vi.fn(), write: vi.fn(), close: vi.fn() },
    };
    const openSpy = vi.spyOn(window, "open").mockImplementation(() => popupMock as unknown as Window);

    try {
      const { unmount: unmountS1, container: c1 } = render(
        <Step1Connect
          transport={transport}
          initialState={{
            sourceConn: {
              conn_id: "conn_m72_src",
              protocol: "file_upload",
              endpoint_url: "file://clients.xlsx",
              allow_private_network: false,
            },
            targetConn: null,
            sourceEntities: srcEntitiesSchema.map((e) => ({
              name: e.name,
              primary_key: e.primary_key,
              field_count: 4,
              fk_count: 0,
              side_effect_count: 0,
              row_count: 25,
            })),
            targetEntities: [],
            targetExportFormat: "xlsx",
            selectedPairs: [],
          }}
          onCompleteStep1={vi.fn()}
        />
      );

      // 1. Destination OAuth ready_to_probe auto-triggers probeConnection with auth_profile without manual Connect click
      fireEvent.click(screen.getByTestId("target-tile-salesforce"));
      fireEvent.click(await screen.findByTestId("target-oauth-btn-salesforce"));
      await waitFor(() => expect(startOAuthSpy).toHaveBeenCalledTimes(1));
      const startRes = await startOAuthSpy.mock.results[0].value;

      await act(async () => {
        window.dispatchEvent(
          new MessageEvent("message", {
            origin: window.location.origin,
            data: {
              type: "gtadx_oauth_complete",
              state: startRes.state,
              status: "ready_to_probe",
              profile_name: startRes.profile_name,
              auth_profile: startRes.profile_name,
              instance_url: "https://na99.example.com",
              protocol: "yaml_profile",
              profile_template: "salesforce_bulk_v2",
            },
          })
        );
      });

      await waitFor(() =>
        expect(probeSpy).toHaveBeenCalledWith(
          expect.objectContaining({
            endpoint_url: "https://na99.example.com",
            auth_profile: startRes.profile_name,
          })
        )
      );

      // 2. Smart Table Auto-Matcher pairs Client_Accounts -> Account & Key_Contacts -> Contact, leaves Unmatched_Notes blank & blocks Continue
      const accSelect = await screen.findByLabelText("Destination table for Client_Accounts");
      const conSelect = screen.getByLabelText("Destination table for Key_Contacts");
      const unmSelect = screen.getByLabelText("Destination table for Unmatched_Notes");
      expect((accSelect as HTMLSelectElement).value).toBe("Account");
      expect((conSelect as HTMLSelectElement).value).toBe("Contact");
      expect((unmSelect as HTMLSelectElement).value).toBe("");
      expect(screen.getByTestId("continue-to-match-btn")).toBeDisabled();

      // Unchecking Unmatched_Notes enables Continue immediately
      fireEvent.click(screen.getByTestId("entity-checkbox-Unmatched_Notes"));
      expect(screen.getByTestId("continue-to-match-btn")).not.toBeDisabled();

      // Promoting a source hidden link displays Linked to pill & wait copy
      vi.spyOn(transport, "analyzeForensics").mockResolvedValue({
        conn_id: "conn_m72_src",
        proposals: [
          {
            source_entity: "Key_Contacts",
            source_col: "Client Ref",
            target_entity: "Client_Accounts",
            target_col: "Client Ref",
            overlap_ratio: 1,
            confidence: 0.99,
            source_distinct_count: 10,
            target_distinct_count: 10,
            rationale: "Key match",
          },
        ],
      });
      fireEvent.click(screen.getByTestId("find-hidden-links-btn"));
      const confirmBtn = await screen.findByTestId("confirm-link-btn-Key_Contacts-Client Ref");
      fireEvent.click(confirmBtn);
      expect(await screen.findByTestId("linked-badge-Key_Contacts")).toHaveTextContent(
        "Linked to Client_Accounts"
      );
      expect(screen.getByTestId("hidden-links-panel")).toHaveTextContent(
        "Key_Contacts records will wait for matching Client_Accounts records (linked by Client Ref)."
      );

      // 3. Collapsed file card Adjust stays inline without reopening full connector tile grid
      fireEvent.click(screen.getByTestId("adjust-header-row-banner-btn"));
      expect(screen.getByTestId("collapsed-header-row-editor")).toBeInTheDocument();
      expect(screen.getByTestId("header-row-input")).toBeInTheDocument();
      expect(screen.getByTestId("reread-file-btn")).toBeInTheDocument();
      expect(screen.queryByTestId("source-tile-file")).not.toBeInTheDocument();
      assertNoBannedJargonInPrimaryUI(c1, "M7.2 Step 1 UX");
      unmountS1();
    } finally {
      openSpy.mockRestore();
    }

    // 4. Step 2 renders unified searchable table combobox even for 2 tables
    const { unmount: unmountS2, container: c2 } = render(
      <Step2MatchFields
        transport={transport}
        runId="run_m72_s2"
        sourceConnId="conn_m72_src"
        targetConnId="conn_m72_tgt"
        initialMappingSpec={{
          entities: [
            {
              source_entity: "Client_Accounts",
              target_entity: "Account",
              field_mappings: [],
              match_keys: [],
              fuzzy_match_fields: [],
              numeric_reconcile_fields: [],
            },
            {
              source_entity: "Key_Contacts",
              target_entity: "Contact",
              field_mappings: [],
              match_keys: [],
              fuzzy_match_fields: [],
              numeric_reconcile_fields: [],
            },
          ],
        }}
        proposalsByEntity={{}}
        initialPlan={null}
        onBack={vi.fn()}
        onCompleteStep2={vi.fn()}
      />
    );
    expect(await screen.findByTestId("entity-switcher-counter")).toHaveTextContent("Table 1 of 2");
    expect(screen.getByTestId("entity-combobox-input")).toBeInTheDocument();
    assertNoBannedJargonInPrimaryUI(c2, "M7.2 Step 2 unified switcher");
    unmountS2();

    // 5. Step 3 removes duplicate automations grid and shows one collapsible rules/notices panel
    vi.spyOn(transport, "getGateArtifact").mockResolvedValue({
      run_id: "run_m72_s3",
      gate: "hygiene_approval",
      artifact_hash: "g2_m72",
      approved: false,
      payload: { raw_counts: { Client_Accounts: 5 }, clean_counts: { Client_Accounts: 5 }, merge_proposals: [] },
    });
    vi.spyOn(transport, "getSafetyPreview").mockResolvedValue({
      affected_entities: ["Account"],
      estimated_inserts: { Account: 5 },
      sequence_findings: [],
      side_effects: [
        { kind: "validation_rule", name: "VR_1", entity: "Account", blocking: false, severity: "medium", description: "Account rule 1" },
        { kind: "validation_rule", name: "VR_2", entity: "Account", blocking: false, severity: "medium", description: "Account rule 2" },
        { kind: "validation_rule", name: "VR_3", entity: "Account", blocking: false, severity: "medium", description: "Account rule 3" },
        { kind: "validation_rule", name: "VR_4", entity: "Account", blocking: false, severity: "medium", description: "Account rule 4" },
      ],
      parent_lock_order_applied: true,
      irreversible_risk_score: 0.1,
      warnings: ["Account: Account rule 1"],
    });
    const { unmount: unmountS3, container: c3 } = render(
      <Step3CleanReview
        transport={transport}
        runId="run_m72_s3"
        sourceConnId="conn_m72_src"
        entityNames={["Client_Accounts"]}
        onBack={vi.fn()}
        onCompleteStep3={vi.fn()}
      />
    );
    const noticesBox = await screen.findByTestId("safety-notices-box");
    expect(c3).not.toHaveTextContent("Destination automations detected");
    expect(noticesBox).toHaveTextContent("Destination rules & notices (4)");
    expect(screen.getByTestId("toggle-safety-warnings-btn")).toHaveTextContent("Show all 4 notices");
    fireEvent.click(screen.getByTestId("toggle-safety-warnings-btn"));
    expect(noticesBox).toHaveTextContent("Account rule 4");
    assertNoBannedJargonInPrimaryUI(c3, "M7.2 Step 3 unified notices");
    unmountS3();

    // 6. Step 4 groups 28 identical protocol errors cleanly and tucks raw JSON under technical details
    vi.spyOn(transport, "getQuarantine").mockResolvedValue({
      run_id: "run_m72_s4",
      quarantined: Array.from({ length: 28 }, (_, idx) => ({
        entity: "Client_Accounts",
        source_id: `R${idx + 1}`,
        status: "QUARANTINED",
        error_category: "system_protocol" as const,
        human_summary: "Destination rejected the request because it does not support the Idempotency-Key header.",
        error_message: 'HTTP 400: [{"errorCode":"IDEMPOTENCY_NOT_SUPPORTED","message":"Idempotency unsupported"}]',
      })),
      blocked_on_parent: [],
    });
    const { container: c4 } = render(
      <Step4TransferReport
        transport={transport}
        runId="run_m72_s4"
        targetConnId="conn_m72_tgt"
        targetProtocol="yaml_spec"
        targetExportFormat="xlsx"
        aiEnabled={true}
        events={[]}
        wsStatus="connected"
        initialRunSummary={{
          run_id: "run_m72_s4",
          state: "QUARANTINE_REVIEW",
          record_counts: { SUCCEEDED: 0, QUARANTINED: 28, BLOCKED_ON_PARENT: 0 },
          decisions: [],
          reconciliation: null,
        }}
        onBack={vi.fn()}
        onRunSummaryChange={vi.fn()}
      />
    );
    const groupCard = await screen.findByTestId("paused-error-group-0");
    expect(groupCard).toHaveTextContent("28 records paused");
    expect(screen.getByTestId("protocol-error-guidance-note")).toBeInTheDocument();
    expect(screen.queryByTestId("apply-fix-retry-btn")).not.toBeInTheDocument();
    expect(screen.queryByTestId("paused-tech-errors-pre")).not.toBeInTheDocument();
    fireEvent.click(screen.getByTestId("inspect-error-group-0"));
    expect(groupCard).toHaveTextContent("Client_Accounts #R1");
    fireEvent.click(screen.getByTestId("toggle-fix-tech-btn"));
    expect(screen.getByTestId("paused-tech-errors-pre")).toHaveTextContent("IDEMPOTENCY_NOT_SUPPORTED");
    assertNoBannedJargonInPrimaryUI(c4, "M7.2 Step 4 grouped quarantine");
  });

  it("M7.3: Step 1 blocks skipped tables, Step 2 warns/edits default_if_empty, Step 3 shows display_label, Step 4 shows Transfer Stopped recovery", async () => {
    const transport = new MockStudioTransport();

    // 1. Step 1 blocks advancing with sticky Coral error banner when compileBatch returns skipped_entities
    const compileSpy = vi.spyOn(transport, "compileBatch").mockResolvedValue({
      mapping_spec: {
        entities: [
          {
            source_entity: "Client_Accounts",
            target_entity: "Account",
            field_mappings: [{ source_field: "Name", target_field: "Name", mapping_kind: "direct" }],
            match_keys: [],
            fuzzy_match_fields: [],
            numeric_reconcile_fields: [],
          },
        ],
      },
      field_proposals: {},
      compiled_count: 1,
      skipped_entities: [
        { entity: "Key_Contacts", reason: "No writable destination columns matched" },
      ],
      requires_hitl_review: false,
      llm_tokens_at_runtime: 0,
    });
    const createRunSpy = vi.spyOn(transport, "createRun");
    const onCompleteStep1 = vi.fn();

    const { unmount: unmountS1, container: c1 } = render(
      <Step1Connect
        transport={transport}
        initialState={{
          sourceConn: {
            conn_id: "src_m73",
            protocol: "file_upload",
            endpoint_url: "file://clients.xlsx",
            allow_private_network: false,
          },
          targetConn: {
            conn_id: "tgt_m73",
            protocol: "yaml_spec",
            endpoint_url: "https://api.example.com",
            allow_private_network: false,
          },
          sourceEntities: [
            { name: "Client_Accounts", primary_key: "Id", field_count: 2, fk_count: 0, side_effect_count: 0, row_count: 10 },
            { name: "Key_Contacts", primary_key: "Id", field_count: 3, fk_count: 0, side_effect_count: 0, row_count: 10 },
          ],
          targetEntities: [
            { name: "Account", primary_key: "Id", field_count: 2, fk_count: 0, side_effect_count: 0 },
            { name: "Contact", primary_key: "Id", field_count: 3, fk_count: 0, side_effect_count: 0 },
          ],
          targetExportFormat: "xlsx",
          selectedPairs: [
            { sourceEntity: "Client_Accounts", targetEntity: "Account" },
            { sourceEntity: "Key_Contacts", targetEntity: "Contact" },
          ],
        }}
        onCompleteStep1={onCompleteStep1}
      />
    );

    fireEvent.click(screen.getByTestId("continue-to-match-btn"));
    const banner = await screen.findByTestId("step1-footer-error");
    expect(banner).toHaveTextContent("Key_Contacts");
    expect(banner).toHaveTextContent("No writable destination columns matched");
    expect(compileSpy).toHaveBeenCalledTimes(1);
    expect(createRunSpy).not.toHaveBeenCalled();
    expect(onCompleteStep1).not.toHaveBeenCalled();
    assertNoBannedJargonInPrimaryUI(c1, "M7.3 Step 1 skipped table blocker");
    unmountS1();

    // 2. Step 2 Preview renders actionable warning banner + Fix in Match Fields + default_if_empty input
    const previewSpy = vi.spyOn(transport, "previewMapping").mockResolvedValue({
      rows: [
        {
          row_index: 1,
          source_row: { FirstName: "Aarav", LastName: "" },
          target_row: { FirstName: "Aarav", LastName: null },
          cell_warnings: {
            LastName: [
              {
                target_field: "LastName",
                severity: "warning",
                code: "NULL_NON_NULLABLE",
                message: "LastName cannot be blank on destination",
              },
            ],
          },
        },
      ],
      warning_count: 1,
      error_count: 0,
      llm_tokens_at_runtime: 0,
    });
    const updateMappingSpy = vi.spyOn(transport, "updateMapping");

    const { unmount: unmountS2, container: c2 } = render(
      <Step2MatchFields
        transport={transport}
        runId="run_m73_s2"
        sourceConnId="src_m73"
        targetConnId="tgt_m73"
        initialMappingSpec={{
          entities: [
            {
              source_entity: "Key_Contacts",
              target_entity: "Contact",
              field_mappings: [
                { source_field: "FirstName", target_field: "FirstName", mapping_kind: "direct" },
                { source_field: "LastName", target_field: "LastName", mapping_kind: "direct" },
              ],
              match_keys: [],
              fuzzy_match_fields: [],
              numeric_reconcile_fields: [],
            },
          ],
        }}
        proposalsByEntity={{}}
        initialPlan={null}
        onBack={vi.fn()}
        onCompleteStep2={vi.fn()}
      />
    );

    fireEvent.click(screen.getByTestId("tab-preview-data"));
    const warnBanner = await screen.findByTestId("preview-warning-banner");
    expect(warnBanner).toHaveTextContent(
      "1 data issue found in sample rows (LastName) — fix row issues in 1 click on Step 3 (Clean & Review), or adjust the column match / blank fallback in Match Fields → Customize."
    );
    expect(previewSpy).toHaveBeenCalled();

    fireEvent.click(screen.getByTestId("fix-in-match-fields-btn"));
    expect(await screen.findByTestId("column-filter-warnings")).toBeInTheDocument();
    expect(screen.getByTestId("customize-btn-1")).toBeInTheDocument();

    fireEvent.click(screen.getByTestId("customize-btn-1"));
    const fallbackInput = screen.getByTestId("default-if-empty-input-1") as HTMLInputElement;
    fireEvent.change(fallbackInput, { target: { value: "Unknown" } });
    expect(fallbackInput.value).toBe("Unknown");

    fireEvent.click(screen.getByTestId("continue-to-clean-btn"));
    await waitFor(() =>
      expect(updateMappingSpy).toHaveBeenCalledWith(
        "studio-active-map",
        expect.objectContaining({
          run_id: "run_m73_s2",
          mapping: expect.objectContaining({
            entities: expect.arrayContaining([
              expect.objectContaining({
                field_mappings: expect.arrayContaining([
                  expect.objectContaining({
                    target_field: "LastName",
                    default_if_empty: "Unknown",
                  }),
                ]),
              }),
            ]),
          }),
        })
      )
    );
    assertNoBannedJargonInPrimaryUI(c2, "M7.3 Step 2 preview warning & default_if_empty");
    unmountS2();

    // 3. Step 3 displays human-readable display_label (Aarav Mehta) and never bare 3-letter blocking_key
    vi.spyOn(transport, "getRunSummary").mockResolvedValue({
      run_id: "run_m73_s3",
      state: "AWAITING_HYGIENE_APPROVAL",
      record_counts: {},
      decisions: [],
      reconciliation: null,
    });
    vi.spyOn(transport, "getGateArtifact").mockImplementation(async (rid, gate) => {
      if (gate === "hygiene_approval") {
        return {
          run_id: rid,
          gate,
          artifact_hash: "h2_m73",
          approved: false,
          payload: {
            raw_counts: { Key_Contacts: 2 },
            clean_counts: { Key_Contacts: 1 },
            proposals: [
              {
                cluster_id: "Key_Contacts:C1",
                entity: "Key_Contacts",
                golden_source_id: "C1",
                display_label: "Aarav Mehta",
                merged_source_ids: ["C1", "C2"],
                match_score: 0.98,
                blocking_key: "meh",
                reason: "Matched identity fields",
                auto_selected: true,
                excluded: false,
                before_records: [{ FirstName: "Aarav", LastName: "Mehta" }],
                golden_record: { FirstName: "Aarav", LastName: "Mehta" },
                total_records_in_cluster: 2,
              },
            ],
          },
        };
      }
      return { run_id: rid, gate, artifact_hash: "h_other", approved: false, payload: {} };
    });
    vi.spyOn(transport, "getSafetyPreview").mockResolvedValue({
      affected_entities: ["Contact"],
      estimated_inserts: { Contact: 1 },
      sequence_findings: [],
      side_effects: [],
      parent_lock_order_applied: true,
      irreversible_risk_score: 0,
      warnings: [],
    });

    const { unmount: unmountS3, container: c3 } = render(
      <Step3CleanReview
        transport={transport}
        runId="run_m73_s3"
        sourceConnId="src_m73"
        entityNames={["Key_Contacts"]}
        onBack={vi.fn()}
        onCompleteStep3={vi.fn()}
      />
    );

    const dupRow = await screen.findByTestId("duplicate-merge-C1");
    expect(dupRow).toHaveTextContent("Key_Contacts · Aarav Mehta · 2 matching records → 1");
    expect(dupRow).not.toHaveTextContent("· meh ·");
    assertNoBannedJargonInPrimaryUI(c3, "M7.3 Step 3 display_label");
    unmountS3();

    // 4. Step 4 renders Transfer Stopped Coral recovery card when state === FAILED
    const resumeSpy = vi.spyOn(transport, "resumeRun").mockResolvedValue({
      run_id: "run_m73_s4",
      state: "RUNNING",
      record_counts: {},
      decisions: [],
      reconciliation: null,
    });
    vi.spyOn(transport, "getQuarantine").mockResolvedValue({
      run_id: "run_m73_s4",
      quarantined: [],
      blocked_on_parent: [],
    });
    const onEditMappings = vi.fn();
    const onStartNewTransfer = vi.fn();

    const failedSummary: RunSummary = {
      run_id: "run_m73_s4",
      state: "FAILED",
      error: "InvalidBatch : Field name not found : BadCol__c",
      failure_detail: {
        code: "BULK_JOB_FAILED",
        title: "Bulk job failed for Contact",
        plain_english_reason: "The destination bulk API rejected the upload: InvalidBatch : Field name not found : BadCol__c",
        suggested_fix: "Open Step 2 Field Matches, unmap any unknown columns, then click Retry Transfer.",
        technical_detail: "job_id=job-99 state=Failed entity=Contact",
      },
      record_counts: { SUCCEEDED: 0, QUARANTINED: 0, BLOCKED_ON_PARENT: 0 },
      decisions: [],
      reconciliation: null,
    };
    vi.spyOn(transport, "getRunSummary").mockResolvedValue(failedSummary);

    const { container: c4 } = render(
      <Step4TransferReport
        transport={transport}
        runId="run_m73_s4"
        targetConnId="tgt_m73"
        targetProtocol="yaml_spec"
        targetExportFormat="xlsx"
        aiEnabled={true}
        events={[
          {
            run_id: "run_m73_s4",
            seq_no: 2,
            event_type: "RUN_FAILED",
            payload: {
              plain_english_reason: "Bulk job failed: Field name not found : BadCol__c",
            },
            timestamp_utc: "2026-12-14T15:30:00Z",
          },
        ]}
        wsStatus="connected"
        initialRunSummary={failedSummary}
        onEditMappings={onEditMappings}
        onStartNewTransfer={onStartNewTransfer}
        onBack={vi.fn()}
        onRunSummaryChange={vi.fn()}
      />
    );

    const stoppedCard = await screen.findByTestId("transfer-stopped-card");
    expect(stoppedCard).toHaveTextContent("Transfer Stopped — Bulk job failed for Contact");
    expect(stoppedCard).toHaveTextContent("InvalidBatch : Field name not found : BadCol__c");
    expect(screen.queryByTestId("stopped-tech-detail")).not.toBeInTheDocument();

    fireEvent.click(screen.getByTestId("stopped-tech-toggle-btn"));
    expect(screen.getByTestId("stopped-tech-detail")).toHaveTextContent("job_id=job-99 state=Failed");

    fireEvent.click(screen.getByTestId("edit-field-matches-btn"));
    expect(onEditMappings).toHaveBeenCalledTimes(1);

    fireEvent.click(screen.getByTestId("stopped-start-new-btn"));
    expect(onStartNewTransfer).toHaveBeenCalledTimes(1);

    fireEvent.click(screen.getByTestId("retry-transfer-btn"));
    await waitFor(() =>
      expect(resumeSpy).toHaveBeenCalledWith("run_m73_s4", { background: true })
    );

    expect(screen.getByTestId("timeline-event-2")).toHaveTextContent(
      "Bulk job failed: Field name not found : BadCol__c"
    );
    assertNoBannedJargonInPrimaryUI(c4, "M7.3 Step 4 Transfer Stopped recovery");
  });

  it("M7.4: Step 1 keeps raw technical_detail out of primary skipped-table error banner", async () => {
    const transport = new MockStudioTransport();
    vi.spyOn(transport, "compileBatch").mockResolvedValue({
      mapping_spec: {
        entities: [
          {
            source_entity: "Client_Accounts",
            target_entity: "Account",
            field_mappings: [{ source_field: "Name", target_field: "Name", mapping_kind: "direct" }],
            match_keys: [],
            fuzzy_match_fields: [],
            numeric_reconcile_fields: [],
          },
        ],
      },
      field_proposals: {},
      compiled_count: 1,
      skipped_entities: [
        {
          entity: "Client_Accounts",
          reason: "Some suggested field matches for 'Client_Accounts' used an unexpected format.",
          technical_detail:
            "ValidationError: 1 validation error for PicklistValueMapping\nhttps://errors.pydantic.dev/2.14/v/missing",
        },
      ],
      requires_hitl_review: false,
      llm_tokens_at_runtime: 0,
    });

    const { container } = render(
      <Step1Connect
        transport={transport}
        initialState={{
          sourceConn: {
            conn_id: "src_m74",
            protocol: "file_upload",
            endpoint_url: "file://clients.xlsx",
            allow_private_network: false,
          },
          targetConn: {
            conn_id: "tgt_m74",
            protocol: "yaml_spec",
            endpoint_url: "https://api.example.com",
            allow_private_network: false,
          },
          sourceEntities: [
            { name: "Client_Accounts", primary_key: "Id", field_count: 2, fk_count: 0, side_effect_count: 0, row_count: 5 },
          ],
          targetEntities: [
            { name: "Account", primary_key: "Id", field_count: 2, fk_count: 0, side_effect_count: 0 },
          ],
          targetExportFormat: "xlsx",
          selectedPairs: [{ sourceEntity: "Client_Accounts", targetEntity: "Account" }],
        }}
        onCompleteStep1={vi.fn()}
      />
    );

    fireEvent.click(screen.getByTestId("continue-to-match-btn"));
    const banner = await screen.findByTestId("step1-footer-error");
    expect(banner).toHaveTextContent(
      "Some suggested field matches for 'Client_Accounts' used an unexpected format."
    );
    expect(banner).not.toHaveTextContent("ValidationError");
    expect(banner).not.toHaveTextContent("errors.pydantic.dev");
    assertNoBannedJargonInPrimaryUI(container, "M7.4 plain-English skipped table banner");

    // Revealing technical details exposes diagnostic text strictly inside disclosure
    fireEvent.click(screen.getByText("Show technical details"));
    expect(banner).toHaveTextContent("ValidationError");
    expect(banner).toHaveTextContent("errors.pydantic.dev");
  });

  it("M7.5: Step 2 Preview Data tab shows Amber warning badge while on Match Fields tab", async () => {
    const transport = new MockStudioTransport();
    vi.spyOn(transport, "getEntityDetail").mockResolvedValue({
      name: "Contact",
      primary_key: "Id",
      natural_keys: [],
      fields: [
        {
          name: "LastName",
          field_type: "string",
          nullable: false,
          is_primary_key: false,
          is_natural_key: false,
          is_auto_number: false,
          read_only: false,
        },
        {
          name: "Email",
          field_type: "string",
          nullable: true,
          is_primary_key: false,
          is_natural_key: false,
          is_auto_number: false,
          read_only: false,
          semantic_hint: "email",
        },
      ],
      foreign_keys: [],
      side_effects: [],
    });
    const previewSpy = vi.spyOn(transport, "previewMapping").mockResolvedValue({
      rows: [
        {
          row_index: 1,
          source_row: { LastName: "", Email: "bad@@mail..com" },
          target_row: { LastName: "", Email: "bad@@mail..com" },
          cell_warnings: {
            LastName: [
              {
                target_field: "LastName",
                severity: "warning",
                code: "NULL_NON_NULLABLE",
                message: "LastName is required on destination",
              },
            ],
            Email: [
              {
                target_field: "Email",
                severity: "warning",
                code: "INVALID_EMAIL",
                message: "Invalid email format",
              },
            ],
          },
        },
      ],
      warning_count: 2,
      error_count: 0,
      llm_tokens_at_runtime: 0,
    });

    const { container } = render(
      <Step2MatchFields
        transport={transport}
        runId="run_m75_s2"
        sourceConnId="src_m75"
        targetConnId="tgt_m75"
        initialMappingSpec={{
          entities: [
            {
              source_entity: "Contacts",
              target_entity: "Contact",
              field_mappings: [
                { source_field: "LastName", target_field: "LastName", mapping_kind: "direct" },
                { source_field: "Email", target_field: "Email", mapping_kind: "direct" },
              ],
              match_keys: [],
              fuzzy_match_fields: [],
              numeric_reconcile_fields: [],
            },
          ],
        }}
        proposalsByEntity={{}}
        initialPlan={null}
        onBack={vi.fn()}
        onCompleteStep2={vi.fn()}
      />
    );

    const badge = await screen.findByTestId("preview-tab-warning-badge");
    expect(badge).toHaveTextContent("· 2 issues");
    expect(previewSpy).toHaveBeenCalledTimes(1);

    // Switching to Preview Data reuses cached result without duplicate fetch
    fireEvent.click(screen.getByTestId("tab-preview-data"));
    expect(previewSpy).toHaveBeenCalledTimes(1);
    assertNoBannedJargonInPrimaryUI(container, "M7.5 Step 2 warning badge");
  });

  it("M7.5: Step 3 renders Data Readiness Warnings panel with Fix in Step 2 button", async () => {
    const transport = new MockStudioTransport();
    const onFixInStep2 = vi.fn();
    vi.spyOn(transport, "getGateArtifact").mockResolvedValue({
      run_id: "run_m75_s3",
      gate: "hygiene_approval",
      artifact_hash: "h2_m75",
      approved: false,
      payload: {
        proposals: [],
        excluded_cluster_ids: [],
        auto_clean_summary: "No duplicates found.",
      },
    });
    vi.spyOn(transport, "getSafetyPreview").mockResolvedValue({
      affected_entities: ["Account", "Contact"],
      estimated_inserts: { Account: 25, Contact: 60 },
      sequence_findings: [],
      side_effects: [],
      parent_lock_order_applied: false,
      irreversible_risk_score: 0.1,
      warnings: [],
      data_readiness_issues: [
        {
          entity: "Contact",
          field: "LastName",
          issue_type: "missing_required",
          affected_rows: 1,
          summary: "Contact.LastName: 1 row is blank (required by destination)",
        },
        {
          entity: "Account",
          field: "Name",
          issue_type: "max_length_exceeded",
          affected_rows: 1,
          summary: "Account.Name: 1 row exceeds 255 characters",
        },
      ],
    });

    const { container } = render(
      <Step3CleanReview
        transport={transport}
        runId="run_m75_s3"
        sourceConnId="src_m75"
        entityNames={["Contacts", "Accounts"]}
        onBack={vi.fn()}
        onFixInStep2={onFixInStep2}
        onCompleteStep3={vi.fn()}
      />
    );

    const card = await screen.findByTestId("data-readiness-warnings-card");
    expect(card).toHaveTextContent("Data Readiness Warnings");
    expect(card).toHaveTextContent("Contact.LastName: 1 row is blank (required by destination)");
    expect(card).toHaveTextContent("Account.Name: 1 row exceeds 255 characters");
    expect(card).toHaveTextContent(
      "Fix row-level values in 1 click with Auto-Prepare All, adjust column matches or blank fallbacks in Step 2, or proceed and fix paused rows after transfer."
    );

    fireEvent.click(screen.getByTestId("fix-in-step2-btn"));
    expect(onFixInStep2).toHaveBeenCalledTimes(1);
    assertNoBannedJargonInPrimaryUI(container, "M7.5 Step 3 Data Readiness Warnings");
  });

  it("M7.6: Step 3 shows Amber Needs review badge until Auto-Prepare All flips to Safe to proceed, and Step 4 collapses 14 templated date errors", async () => {
    const transport = new MockStudioTransport();
    vi.spyOn(transport, "getGateArtifact").mockResolvedValue({
      run_id: "run_m76_s3",
      gate: "hygiene_approval",
      artifact_hash: "h2_m76",
      approved: false,
      payload: {
        proposals: [],
        excluded_cluster_ids: [],
        auto_clean_summary: "No duplicates found.",
      },
    });
    vi.spyOn(transport, "getSafetyPreview").mockResolvedValue({
      affected_entities: ["Account"],
      estimated_inserts: { Account: 17 },
      sequence_findings: [],
      side_effects: [],
      parent_lock_order_applied: false,
      irreversible_risk_score: 10,
      warnings: [],
      data_readiness_issues: [
        {
          entity: "Account",
          field: "Name",
          issue_type: "REQUIRED_BLANK",
          affected_rows: 1,
          summary: "Account.Name: 1 row is blank (required by destination)",
          suggested_action: "fill_default",
          suggested_label: "Fill blank with 'Unknown'",
        },
        {
          entity: "Account",
          field: "Name",
          issue_type: "MAX_LENGTH",
          affected_rows: 1,
          summary: "Account.Name: 1 row exceeds 255 characters",
          suggested_action: "truncate",
          suggested_label: "Trim to 255 chars",
        },
      ],
    });
    const quickFixSpy = vi.spyOn(transport, "quickFixReadiness").mockResolvedValue({
      affected_entities: ["Account"],
      estimated_inserts: { Account: 17 },
      sequence_findings: [],
      side_effects: [],
      parent_lock_order_applied: false,
      irreversible_risk_score: 10,
      warnings: [],
      data_readiness_issues: [],
    });

    const { container } = render(
      <Step3CleanReview
        transport={transport}
        runId="run_m76_s3"
        sourceConnId="src_m76"
        entityNames={["Client_Accounts"]}
        onBack={vi.fn()}
        onFixInStep2={vi.fn()}
        onCompleteStep3={vi.fn()}
      />
    );

    const badge = await screen.findByTestId("safety-risk-badge");
    expect(badge).toHaveTextContent("Needs review (2 issues)");
    expect(badge).not.toHaveTextContent("Safe to proceed");
    expect(screen.getByTestId("quick-fix-issue-0")).toHaveTextContent("Fill blank with 'Unknown'");
    expect(screen.getByTestId("quick-fix-issue-1")).toHaveTextContent("Trim to 255 chars");

    fireEvent.click(screen.getByTestId("auto-prepare-all-btn"));
    await waitFor(() => expect(quickFixSpy).toHaveBeenCalledTimes(1));
    await waitFor(() =>
      expect(screen.getByTestId("safety-risk-badge")).toHaveTextContent("Safe to proceed")
    );
    expect(screen.queryByTestId("data-readiness-warnings-card")).not.toBeInTheDocument();
    assertNoBannedJargonInPrimaryUI(container, "M7.6 Step 3 Auto-Prepare");

    // Step 4: 14 MALFORMED_ID errors with 14 different dates group into ONE summary card
    const s4Transport = new MockStudioTransport();
    const dates14 = Array.from({ length: 14 }, (_, i) => {
      const day = String(i + 1).padStart(2, "0");
      return {
        entity: "Client_Accounts",
        source_id: `CL-${i + 1}`,
        status: "QUARANTINED",
        error_category: "data_validation" as const,
        error_message: `MALFORMED_ID:SDO_SCOM_OOA_Approver__pc: id value of incorrect type: ${day}-May-2021 [SDO_SCOM_OOA_Approver__pc]`,
        human_summary: `Malformed ID ${day}-May-2021 on SDO_SCOM_OOA_Approver__pc`,
        payload: { Organization: `Firm ${i}` },
      };
    });
    vi.spyOn(s4Transport, "getQuarantine").mockResolvedValue({
      run_id: "run_m76_s4",
      quarantined: dates14,
      blocked_on_parent: [],
    });
    const { container: c4 } = render(
      <Step4TransferReport
        transport={s4Transport}
        runId="run_m76_s4"
        targetConnId="tgt_m76"
        targetProtocol="yaml_spec"
        targetExportFormat="xlsx"
        aiEnabled={true}
        events={[]}
        wsStatus="closed"
        initialRunSummary={{
          run_id: "run_m76_s4",
          state: "QUARANTINE_REVIEW",
          record_counts: { SUCCEEDED: 10, QUARANTINED: 14, BLOCKED_ON_PARENT: 0 },
          decisions: [],
          reconciliation: null,
        }}
        onBack={vi.fn()}
        onRunSummaryChange={vi.fn()}
      />
    );
    const group0 = await screen.findByTestId("paused-error-group-0");
    expect(group0).toHaveTextContent(
      "14 records paused — Invalid reference value on SDO_SCOM_OOA_Approver__pc"
    );
    expect(screen.queryByTestId("paused-error-group-1")).not.toBeInTheDocument();
    assertNoBannedJargonInPrimaryUI(c4, "M7.6 Step 4 template error grouping");
  });

  it("M7.7: Step 4 renders crosswalk ID panel, shows historical GATE_PAUSED as Teal, and transitions Accuracy Check to 100% Match after self-heal", async () => {
    const m77Transport = new MockStudioTransport();
    let healed = false;
    vi.spyOn(m77Transport, "getQuarantine").mockImplementation(async () => ({
      run_id: "run_m77_s4",
      quarantined: healed
        ? []
        : [
            {
              entity: "ERP_Vendors",
              source_id: "V-014",
              status: "QUARANTINED",
              error_category: "data_validation" as const,
              error_message: "STRING_TOO_LONG:Name: data value too large",
              human_summary: "Vendor name exceeds maximum length",
              payload: { Name: "Very Long Vendor" },
            },
          ],
      blocked_on_parent: [],
    }));
    vi.spyOn(m77Transport, "getRunSummary").mockImplementation(async () => ({
      run_id: "run_m77_s4",
      state: healed ? "COMPLETED" : "QUARANTINE_REVIEW",
      record_counts: healed
        ? { SUCCEEDED: 15, QUARANTINED: 0, BLOCKED_ON_PARENT: 0 }
        : { SUCCEEDED: 14, QUARANTINED: 1, BLOCKED_ON_PARENT: 0 },
      decisions: [],
      reconciliation: {
        passed: healed,
        entities: [
          {
            source_entity: "ERP_Vendors",
            target_entity: "Vendors",
            source_total_rows: 15,
            merged_duplicates_count: 0,
            quarantined_or_blocked_count: healed ? 0 : 1,
            expected_target_rows: healed ? 15 : 14,
            actual_target_rows: healed ? 15 : 14,
            orphaned_fk_count: 0,
            passed: healed,
          },
        ],
      },
    }));
    vi.spyOn(m77Transport, "applySelfHeal").mockImplementation(async () => {
      healed = true;
      return { repaired_succeeded: 1, still_quarantined: 0, unblocked_succeeded: 0 };
    });
    vi.spyOn(m77Transport, "getRunRecords").mockImplementation(async () => ({
      run_id: "run_m77_s4",
      total: 3,
      items: [
        {
          entity: "ERP_Vendors",
          target_entity: "Vendors",
          source_pk: "V-001",
          target_id: "001VND000001",
          status: "SUCCEEDED",
          error: null,
          updated_at: "2026-12-15T00:00:00Z",
        },
        {
          entity: "Purchase_Orders",
          target_entity: "POs",
          source_pk: "PO-101",
          target_id: "a0PO00000101",
          status: "SUCCEEDED",
          error: null,
          updated_at: "2026-12-15T00:00:00Z",
        },
        {
          entity: "ERP_Vendors",
          target_entity: "Vendors",
          source_pk: "V-014",
          target_id: healed ? "001VND000014" : null,
          status: healed ? "SUCCEEDED" : "QUARANTINED",
          error: healed ? null : "STRING_TOO_LONG",
          updated_at: "2026-12-15T00:00:01Z",
        },
      ],
    }));

    const { container } = render(
      <Step4TransferReport
        transport={m77Transport}
        runId="run_m77_s4"
        targetConnId="tgt_m77"
        targetProtocol="yaml_spec"
        targetExportFormat="xlsx"
        aiEnabled={true}
        events={[
          {
            run_id: "run_m77_s4",
            seq_no: 1,
            event_type: "GATE_PAUSED",
            payload: { gate: "execution_approval" },
            timestamp_utc: "2026-12-15T00:00:00Z",
          },
          {
            run_id: "run_m77_s4",
            seq_no: 2,
            event_type: "ROW_QUARANTINED",
            payload: { entity: "ERP_Vendors", source_id: "V-014" },
            timestamp_utc: "2026-12-15T00:00:01Z",
          },
        ]}
        wsStatus="closed"
        initialRunSummary={{
          run_id: "run_m77_s4",
          state: "QUARANTINE_REVIEW",
          record_counts: { SUCCEEDED: 14, QUARANTINED: 1, BLOCKED_ON_PARENT: 0 },
          decisions: [],
          reconciliation: null,
        }}
        onBack={vi.fn()}
        onRunSummaryChange={vi.fn()}
      />
    );

    // 1. Historical GATE_PAUSED renders as Teal "Review checkpoint approved" while QUARANTINE_REVIEW
    expect(await screen.findByText("Review checkpoint approved")).toBeInTheDocument();
    expect(screen.queryByText(/Waiting for confirmation/i)).not.toBeInTheDocument();

    // 2. Accuracy Check starts at Paused; Crosswalk panel starts collapsed with total count + CSV button
    expect(screen.getByTestId("metric-accuracy-check")).toHaveTextContent("Paused");
    expect(screen.getByTestId("crosswalk-toggle-btn")).toHaveTextContent(
      "Transferred Records & Destination IDs (3)"
    );
    expect(screen.getByTestId("download-crosswalk-btn")).toHaveTextContent(
      "Download Crosswalk (CSV)"
    );
    expect(screen.queryByTestId("crosswalk-table-panel")).not.toBeInTheDocument();

    // Expand Crosswalk table & verify mapped IDs and plain-English status badges
    fireEvent.click(screen.getByTestId("crosswalk-toggle-btn"));
    const cwPanel = await screen.findByTestId("crosswalk-table-panel");
    expect(cwPanel).toHaveTextContent("001VND000001");
    expect(cwPanel).toHaveTextContent("a0PO00000101");
    expect(cwPanel).toHaveTextContent("Transferred");
    expect(cwPanel).toHaveTextContent("Paused");

    // 3. Apply self-heal -> automatically refreshes run summary so Accuracy Check flips to 100% Match!
    fireEvent.click(screen.getByTestId("apply-fix-retry-btn"));
    await waitFor(() => {
      expect(screen.getByTestId("metric-accuracy-check")).toHaveTextContent("100% Match");
    });
    expect(cwPanel).toHaveTextContent("001VND000014");
    assertNoBannedJargonInPrimaryUI(container, "M7.7 Step 4 crosswalk and self-heal auto-completion");
  });

  it("M7.8: searchable destination combobox, noise-aware auto-matching, progressive OAuth card, and writable Step 2 column picker", async () => {
    window.sessionStorage.clear();
    const transport = new MockStudioTransport();
    transport.oauthProviders = [
      {
        id: "salesforce",
        label: "Salesforce",
        supports_custom_domain: true,
        tile_hints: ["salesforce"],
        scopes: ["api", "refresh_token"],
        default_protocol: "yaml_profile",
        default_profile_template: "salesforce_bulk_v2",
        install_url: "https://login.salesforce.com/packaging/installPackage.apexp?p0=04t999",
      },
    ];

    // Mock a 150-table destination catalog where Lead sits past index 100 and ReadOnlyAudit has writable=false
    const remoteCatalog = Array.from({ length: 120 }, (_, i) => ({
      name: `Obj_${String(i + 1).padStart(3, "0")}__c`,
      primary_key: "Id",
      field_count: 5,
      fk_count: 0,
      side_effect_count: 0,
      row_count: 10,
      is_described: false,
      writable: true,
    }));
    remoteCatalog.push(
      {
        name: "Lead",
        primary_key: "Id",
        field_count: 18,
        fk_count: 0,
        side_effect_count: 0,
        row_count: 50,
        is_described: true,
        writable: true,
      },
      {
        name: "Vendor__c",
        primary_key: "Id",
        field_count: 10,
        fk_count: 0,
        side_effect_count: 0,
        row_count: 12,
        is_described: true,
        writable: true,
      },
      {
        name: "ReadOnlyAudit",
        primary_key: "Id",
        field_count: 8,
        fk_count: 0,
        side_effect_count: 0,
        row_count: 99,
        is_described: false,
        writable: false,
      }
    );

    const listEntitiesSpy = vi.spyOn(transport, "listEntities").mockImplementation(
      async (connId, params = {}) => {
        if (connId === "tgt_m78") {
          const needle = (params.search ?? "").trim().toLowerCase();
          const eligible = remoteCatalog.filter(
            (e) =>
              (!params.writableOnly || e.writable !== false) &&
              (!needle || e.name.toLowerCase().includes(needle))
          );
          // Simulate initial fetch returning first 100 writable items so server search kicks in
          const limit = params.search ? (params.limit ?? 50) : Math.min(100, params.limit ?? 100);
          return {
            conn_id: connId,
            total: eligible.length,
            limit,
            offset: 0,
            entities: eligible.slice(0, limit),
          };
        }
        return MockStudioTransport.prototype.listEntities.call(transport, connId, params);
      }
    );

    vi.spyOn(transport, "probeConnection").mockImplementation(async (req) => ({
      status: "connected",
      conn_id: req.conn_id || "tgt_m78",
      detected_protocol: "yaml_profile",
      endpoint_url: req.endpoint_url,
      steps: [
        { step: 1, name: "Network Reachability", status: "passed", detail: "Reachable" },
        { step: 2, name: "Protocol Detection", status: "passed", detail: "Verified" },
        { step: 3, name: "Auth & Discovery", status: "passed", detail: "Tables loaded" },
      ],
      entity_count: remoteCatalog.length,
      total_rows: null,
      entities: remoteCatalog.slice(0, 50),
      summary: {
        conn_id: req.conn_id || "tgt_m78",
        protocol: "yaml_profile",
        endpoint_url: req.endpoint_url,
        profile_template: "salesforce_bulk_v2",
        allow_private_network: false,
      },
    }));

    // 1. Progressive disclosure: Salesforce tile hides manual inputs behind toggle and shows install link
    const { container: cProg, unmount: unmountProg } = render(
      <Step1Connect
        transport={transport}
        initialState={{
          sourceConn: null,
          targetConn: null,
          sourceEntities: [],
          targetEntities: [],
          targetExportFormat: "xlsx",
          selectedPairs: [],
        }}
        onCompleteStep1={vi.fn()}
      />
    );

    fireEvent.click(screen.getByTestId("source-tile-salesforce"));
    expect(await screen.findByTestId("source-oauth-btn-salesforce")).toBeInTheDocument();
    const installLink = screen.getByTestId("source-oauth-install-link");
    expect(installLink).toHaveAttribute(
      "href",
      "https://login.salesforce.com/packaging/installPackage.apexp?p0=04t999"
    );
    expect(installLink).toHaveAttribute("target", "_blank");
    expect(screen.queryByTestId("source-endpoint-input")).not.toBeInTheDocument();

    fireEvent.click(screen.getByTestId("source-manual-connect-toggle"));
    expect(await screen.findByTestId("source-endpoint-input")).toBeInTheDocument();

    // SAP tile has no OAuth provider configured -> manual form stays expanded by default
    fireEvent.click(screen.getByTestId("source-tile-sap"));
    expect(await screen.findByTestId("source-endpoint-input")).toBeInTheDocument();
    assertNoBannedJargonInPrimaryUI(cProg, "M7.8 Step 1 progressive OAuth card");
    unmountProg();

    // 2a. Verify noise-aware defaultTargetMatch auto-pairs unseen_b2b_leads_blind_test -> Lead & erp_vendors_export_v2 -> Vendor__c
    const autoMatchSrc = [
      {
        name: "unseen_b2b_leads_blind_test",
        primary_key: "id",
        field_count: 6,
        fk_count: 0,
        side_effect_count: 0,
        row_count: 15,
      },
      {
        name: "erp_vendors_export_v2",
        primary_key: "id",
        field_count: 5,
        fk_count: 0,
        side_effect_count: 0,
        row_count: 10,
      },
      {
        name: "random_misc_sheet",
        primary_key: "id",
        field_count: 3,
        fk_count: 0,
        side_effect_count: 0,
        row_count: 4,
      },
    ];
    const { unmount: unmountAuto } = render(
      <Step1Connect
        transport={transport}
        initialState={{
          sourceConn: {
            conn_id: "src_auto",
            protocol: "file_upload",
            endpoint_url: "upload://leads.xlsx",
            allow_private_network: false,
          },
          targetConn: {
            conn_id: "tgt_auto",
            protocol: "yaml_profile",
            endpoint_url: "https://acme.my.salesforce.com",
            profile_template: "salesforce_bulk_v2",
            allow_private_network: false,
          },
          sourceEntities: autoMatchSrc,
          targetEntities: [
            remoteCatalog.find((e) => e.name === "Lead")!,
            remoteCatalog.find((e) => e.name === "Vendor__c")!,
          ],
          targetExportFormat: "xlsx",
          selectedPairs: [],
        }}
        onCompleteStep1={vi.fn()}
      />
    );
    expect(
      (screen.getByTestId("target-entity-combobox-unseen_b2b_leads_blind_test") as HTMLInputElement).value
    ).toBe("Lead");
    expect(
      (screen.getByTestId("target-entity-combobox-erp_vendors_export_v2") as HTMLInputElement).value
    ).toBe("Vendor__c");
    expect(
      (screen.getByTestId("target-entity-combobox-random_misc_sheet") as HTMLInputElement).value
    ).toBe("");
    unmountAuto();

    // 2b. Searchable server-backed Destination combobox beyond page 1
    const srcEntities = autoMatchSrc;
    // Put Lead and Vendor__c initially absent from initial 100 items on target side so search discovers Lead
    const initialTargetSubset = remoteCatalog.slice(0, 100);
    // Include Vendor__c in initial subset to verify noise-aware auto-match, keep Lead beyond page 1
    initialTargetSubset.push(remoteCatalog.find((e) => e.name === "Vendor__c")!);

    const { container: cCombo, unmount: unmountCombo } = render(
      <Step1Connect
        transport={transport}
        initialState={{
          sourceConn: {
            conn_id: "src_m78",
            protocol: "file_upload",
            endpoint_url: "upload://leads.xlsx",
            allow_private_network: false,
          },
          targetConn: {
            conn_id: "tgt_m78",
            protocol: "yaml_profile",
            endpoint_url: "https://acme.my.salesforce.com",
            profile_template: "salesforce_bulk_v2",
            allow_private_network: false,
          },
          sourceEntities: srcEntities,
          targetEntities: initialTargetSubset,
          targetExportFormat: "xlsx",
          selectedPairs: [],
        }}
        onCompleteStep1={vi.fn()}
      />
    );

    // Connect target freshly so entitiesTotal = 122 > entities.length = 100 (manual target auto-expands on Change)
    fireEvent.click(screen.getByTestId("target-change-btn"));
    fireEvent.change(screen.getByTestId("target-endpoint-input"), {
      target: { value: "https://acme.my.salesforce.com" },
    });
    fireEvent.click(screen.getByTestId("target-connect-btn"));
    await waitFor(() =>
      expect(listEntitiesSpy).toHaveBeenCalledWith(
        "tgt_m78",
        expect.objectContaining({ limit: 500, writableOnly: true })
      )
    );

    // erp_vendors_export_v2 won't match initial Obj_001..Obj_100; random_misc_sheet stays blank
    const randomCombo = screen.getByTestId(
      "target-entity-combobox-random_misc_sheet"
    ) as HTMLInputElement;
    expect(randomCombo.value).toBe("");

    // Search "Lead" via combobox on unseen_b2b_leads_blind_test -> queries writableOnly: true & picks Lead
    const leadsCombo = screen.getByTestId(
      "target-entity-combobox-unseen_b2b_leads_blind_test"
    ) as HTMLInputElement;
    fireEvent.focus(leadsCombo);
    fireEvent.change(leadsCombo, { target: { value: "Lead" } });

    const leadOption = await screen.findByTestId(
      "target-entity-option-unseen_b2b_leads_blind_test-Lead"
    );
    expect(
      screen.queryByTestId("target-entity-option-unseen_b2b_leads_blind_test-ReadOnlyAudit")
    ).not.toBeInTheDocument();
    fireEvent.click(leadOption);
    expect(leadsCombo.value).toBe("Lead");
    expect(listEntitiesSpy).toHaveBeenCalledWith(
      "tgt_m78",
      expect.objectContaining({ search: "Lead", writableOnly: true })
    );
    assertNoBannedJargonInPrimaryUI(cCombo, "M7.8 Step 1 destination combobox");
    unmountCombo();

    // 3. Step 2 Destination Column picker excludes non-writable & auto-number fields on live external target
    transport.registerConnection = vi.fn();
    (transport as unknown as { entitiesByConn: Map<string, EntitySchema[]> }).entitiesByConn.set(
      "src_m78_s2",
      [
        {
          name: "unseen_b2b_leads_blind_test",
          primary_key: "row_id",
          natural_keys: [],
          fields: [
            {
              name: "Company",
              field_type: "string",
              nullable: false,
              is_primary_key: false,
              is_natural_key: false,
              is_auto_number: false,
              read_only: false,
            },
          ],
          foreign_keys: [],
          side_effects: [],
        },
      ]
    );
    (transport as unknown as { entitiesByConn: Map<string, EntitySchema[]> }).entitiesByConn.set(
      "tgt_m78_s2",
      [
        {
          name: "Lead",
          primary_key: "Id",
          natural_keys: [],
          writable: true,
          fields: [
            {
              name: "Id",
              field_type: "string",
              nullable: false,
              is_primary_key: true,
              is_natural_key: false,
              is_auto_number: true,
              read_only: true,
              writable: false,
            },
            {
              name: "CreatedDate",
              field_type: "timestamp_utc",
              nullable: false,
              is_primary_key: false,
              is_natural_key: false,
              is_auto_number: false,
              read_only: true,
              writable: false,
            },
            {
              name: "Company",
              field_type: "string",
              nullable: false,
              is_primary_key: false,
              is_natural_key: false,
              is_auto_number: false,
              read_only: false,
              writable: true,
            },
            {
              name: "Email",
              field_type: "string",
              nullable: true,
              is_primary_key: false,
              is_natural_key: false,
              is_auto_number: false,
              read_only: false,
              writable: true,
            },
          ],
          foreign_keys: [],
          side_effects: [],
        },
      ]
    );

    const { container: cS2 } = render(
      <Step2MatchFields
        transport={transport}
        runId="run_m78_s2"
        sourceConnId="src_m78_s2"
        targetConnId="tgt_m78_s2"
        sourceProtocol="file_upload"
        targetProtocol="yaml_profile"
        initialMappingSpec={{
          entities: [
            {
              source_entity: "unseen_b2b_leads_blind_test",
              target_entity: "Lead",
              field_mappings: [
                {
                  source_field: "Company",
                  source_fields: ["Company"],
                  target_field: "Company",
                  mapping_kind: "direct",
                  picklist_map: {},
                },
              ],
              match_keys: [],
              fuzzy_match_fields: [],
              numeric_reconcile_fields: [],
            },
          ],
        }}
        proposalsByEntity={{}}
        initialPlan={null}
        onBack={vi.fn()}
        onCompleteStep2={vi.fn()}
      />
    );

    const colSelect = (await screen.findByTestId("target-col-select-0")) as HTMLSelectElement;
    await waitFor(() =>
      expect(Array.from(colSelect.options).map((o) => o.value)).toContain("Email")
    );
    const optionValues = Array.from(colSelect.options).map((o) => o.value);
    expect(optionValues).toContain("Company");
    expect(optionValues).toContain("Email");
    expect(optionValues).not.toContain("Id");
    expect(optionValues).not.toContain("CreatedDate");
    assertNoBannedJargonInPrimaryUI(cS2, "M7.8 Step 2 writable target field picker");
  });

  it("M7.9: DestinationTableCombobox portals menu into document.body and Fix in Match Fields isolates only warning columns", async () => {
    window.sessionStorage.clear();
    const transport = new MockStudioTransport();

    // 1. 1-row Step 1 table -> DestinationTableCombobox listbox portals directly to document.body (outside scroll overflow)
    const { container: cPortal, unmount: unmountPortal } = render(
      <Step1Connect
        transport={transport}
        initialState={{
          sourceConn: {
            conn_id: "src_m79",
            protocol: "file_upload",
            endpoint_url: "upload://one_sheet.csv",
            allow_private_network: false,
          },
          targetConn: {
            conn_id: "tgt_m79",
            protocol: "yaml_profile",
            endpoint_url: "https://acme.my.salesforce.com",
            profile_template: "salesforce_bulk_v2",
            allow_private_network: false,
          },
          sourceEntities: [
            {
              name: "contacts_upload",
              primary_key: "id",
              field_count: 4,
              fk_count: 0,
              side_effect_count: 0,
              row_count: 10,
            },
          ],
          targetEntities: [
            {
              name: "Contact",
              primary_key: "Id",
              field_count: 12,
              fk_count: 0,
              side_effect_count: 0,
              row_count: 0,
              writable: true,
            },
            {
              name: "Lead",
              primary_key: "Id",
              field_count: 14,
              fk_count: 0,
              side_effect_count: 0,
              row_count: 0,
              writable: true,
            },
          ],
          targetExportFormat: "xlsx",
          selectedPairs: [],
        }}
        onCompleteStep1={vi.fn()}
      />
    );

    const combo = await screen.findByTestId("target-entity-combobox-contacts_upload");
    fireEvent.focus(combo);
    const listbox = await screen.findByTestId("target-entity-listbox-contacts_upload");
    // Must be portaled directly inside document.body, NOT inside the Step1Connect container!
    expect(listbox.parentElement).toBe(document.body);
    expect(cPortal.contains(listbox)).toBe(false);
    expect(listbox.style.position).toBe("fixed");
    expect(screen.getByTestId("target-entity-option-contacts_upload-Lead")).toBeInTheDocument();
    assertNoBannedJargonInPrimaryUI(cPortal, "M7.9 Step 1 portal combobox");
    unmountPortal();

    // 2. Step 2 Preview warning banner names Email and Fix in Match Fields shows ONLY Email (hiding non-warning Needs review rows)
    vi.spyOn(transport, "previewMapping").mockResolvedValue({
      rows: [
        {
          row_index: 1,
          source_row: { FullName: "Aarav", Mail: "bad@@email" },
          target_row: { FirstName: "Aarav", Email: "bad@@email" },
          cell_warnings: {
            Email: [
              {
                target_field: "Email",
                severity: "warning",
                code: "INVALID_EMAIL",
                message: "Email format looks invalid",
              },
            ],
          },
        },
      ],
      warning_count: 1,
      error_count: 0,
      llm_tokens_at_runtime: 0,
    });

    const { container: cS2 } = render(
      <Step2MatchFields
        transport={transport}
        runId="run_m79_s2"
        sourceConnId="src_m79_s2"
        targetConnId="tgt_m79_s2"
        initialMappingSpec={{
          entities: [
            {
              source_entity: "contacts_upload",
              target_entity: "Contact",
              field_mappings: [
                {
                  source_field: "FullName",
                  target_field: "FirstName",
                  mapping_kind: "direct",
                  needs_review: true,
                },
                {
                  source_field: "Mail",
                  target_field: "Email",
                  mapping_kind: "direct",
                  needs_review: false,
                },
              ],
              match_keys: [],
              fuzzy_match_fields: [],
              numeric_reconcile_fields: [],
            },
          ],
        }}
        proposalsByEntity={{}}
        initialPlan={null}
        onBack={vi.fn()}
        onCompleteStep2={vi.fn()}
      />
    );

    fireEvent.click(screen.getByTestId("tab-preview-data"));
    const banner = await screen.findByTestId("preview-warning-banner");
    expect(banner).toHaveTextContent(
      "1 data issue found in sample rows (Email) — fix row issues in 1 click on Step 3 (Clean & Review), or adjust the column match / blank fallback in Match Fields → Customize."
    );

    fireEvent.click(screen.getByTestId("fix-in-match-fields-btn"));
    expect(await screen.findByTestId("column-filter-warnings")).toBeInTheDocument();
    // Only row 1 (Email) is shown; row 0 (FirstName Needs review without warning) is filtered out!
    expect(screen.queryByTestId("mapping-row-0")).not.toBeInTheDocument();
    expect(screen.getByTestId("mapping-row-1")).toBeInTheDocument();
    assertNoBannedJargonInPrimaryUI(cS2, "M7.9 Step 2 Fix in Match Fields warning filter");
  });

  it("M8.0: Step 3 hides raw DuckDB SQL errors inside Show technical details", async () => {
    const transport = new MockStudioTransport();
    vi.spyOn(transport, "compilePreviewRule").mockRejectedValue(
      new Error(
        'Invalid DuckDB predicate against schema Care_Action: BinderException: Cannot mix values of type VARCHAR and BOOLEAN in COALESCE("Action Status", FALSE)'
      )
    );
    vi.spyOn(transport, "getGateArtifact").mockResolvedValue({
      run_id: "run-m8-s3",
      gate: "hygiene_approval",
      artifact_hash: "h-s3",
      approved: false,
      payload: { proposals: [], excluded_cluster_ids: [] },
    });
    vi.spyOn(transport, "getSafetyPreview").mockResolvedValue({
      affected_entities: ["Care_Action"],
      estimated_inserts: { Care_Action: 4 },
      sequence_findings: [],
      side_effects: [],
      parent_lock_order_applied: true,
      irreversible_risk_score: 10,
      warnings: [],
      data_readiness_issues: [],
    });
    vi.spyOn(transport, "listRunRules").mockResolvedValue([]);

    render(
      <Step3CleanReview
        transport={transport}
        runId="run-m8-s3"
        sourceConnId="src_m8"
        entityNames={["Care_Action"]}
        aiEnabled={true}
        onBack={vi.fn()}
        onCompleteStep3={vi.fn()}
      />
    );

    const input = await screen.findByTestId("rule-input");
    fireEvent.change(input, { target: { value: "Remove care actions that are completed" } });
    fireEvent.click(screen.getByTestId("rule-preview-btn"));

    const banner = await screen.findByTestId("rule-error-banner");
    expect(banner).toHaveTextContent("could not compare the selected column values cleanly");
    const techPre = screen.getByTestId("rule-error-tech-detail");
    expect(techPre).not.toBeVisible();
    fireEvent.click(within(banner).getByText("Show technical details"));
    expect(techPre).toHaveTextContent("BinderException");
    expect(techPre).toHaveTextContent("COALESCE");
  });

  it("sends a readiness fix only for the selected source of a shared destination", async () => {
    const transport = new MockStudioTransport();
    const safety = {
      affected_entities: ["Item"],
      estimated_inserts: { Item: 2 },
      sequence_findings: [],
      side_effects: [],
      parent_lock_order_applied: false,
      irreversible_risk_score: 0,
      warnings: [],
    };
    vi.spyOn(transport, "getSafetyPreview").mockResolvedValue({
      ...safety,
      data_readiness_issues: ["East", "West"].map((source_entity) => ({
        source_entity, entity: "Item", field: "code", issue_type: "REQUIRED_BLANK",
        affected_rows: 1, summary: "Item.code is blank", suggested_action: "fill_default",
      })),
    });
    const fix = vi.spyOn(transport, "quickFixReadiness").mockResolvedValue({
      ...safety, data_readiness_issues: [],
    });
    render(
      <Step3CleanReview
        transport={transport}
        runId="two-sources"
        sourceConnId="src"
        entityNames={["East", "West"]}
        onBack={vi.fn()}
        onFixInStep2={vi.fn()}
        onCompleteStep3={vi.fn()}
      />
    );
    const card = await screen.findByTestId("data-readiness-warnings-card");
    expect(card).toHaveTextContent("East → Item.code");
    expect(card).toHaveTextContent("West → Item.code");
    fireEvent.click(screen.getByTestId("quick-fix-issue-1"));
    await waitFor(() => expect(fix).toHaveBeenCalledWith("two-sources", [
      expect.objectContaining({ source_entity: "West", entity: "Item", field: "code" }),
    ]));
  });

  it("withholds completion for a partially acknowledged historical transfer", async () => {
    const transport = new MockStudioTransport();
    const onSummary = vi.fn();
    const summary: RunSummary = {
      run_id: "shared-incomplete",
      state: "FAILED",
      record_counts: { SUCCEEDED: 1 },
      decisions: [],
      reconciliation: {
        execution_status: "INCOMPLETE",
        verification_status: "UNAVAILABLE",
        passed: false,
        entities: [],
      },
    };
    vi.spyOn(transport, "getRunSummary").mockResolvedValue(summary);
    render(
      <Step4TransferReport
        transport={transport}
        runId={summary.run_id}
        targetConnId="tgt"
        targetProtocol="yaml_profile"
        targetExportFormat="xlsx"
        events={[{
          run_id: summary.run_id, event_type: "RUN_COMPLETED", seq_no: 1, payload: {},
          timestamp_utc: "2026-01-01T00:00:00Z",
        }]}
        wsStatus="connected"
        initialRunSummary={summary}
        onBack={vi.fn()}
        onRunSummaryChange={onSummary}
      />
    );
    await waitFor(() => expect(onSummary).toHaveBeenCalledWith(summary));
    expect(screen.getByTestId("metric-accuracy-check")).toHaveTextContent("Review Required");
    expect(screen.getByTestId("step4-live-progress")).toHaveTextContent("Transfer incomplete");
    expect(screen.queryByText(/100%|Migration completed/)).toBeNull();
  });

  it("submits the operator's explicit amount and currency policy at schema review", async () => {
    const transport = new MockStudioTransport();
    const update = vi.spyOn(transport, "updateMapping");
    const approve = vi.spyOn(transport, "approveGate");
    render(
      <Step2MatchFields
        transport={transport} runId="money" sourceConnId="s" targetConnId="t"
        initialMappingSpec={{ entities: [{
          source_entity: "Invoices", target_entity: "Bills", match_keys: [],
          fuzzy_match_fields: [], numeric_reconcile_fields: [],
          field_mappings: [
            {source_field: "Price", target_field: "Amount", mapping_kind: "direct"},
            {source_field: "Unit", target_field: "Currency", mapping_kind: "direct"},
          ],
        }] }}
        proposalsByEntity={{}} initialPlan={null} onBack={vi.fn()} onCompleteStep2={vi.fn()}
      />
    );
    fireEvent.click(screen.getByText("Financial verification (0)"));
    fireEvent.click(screen.getByText("Add amount check"));
    for (const [label, value] of [
      ["Amount field", "Amount"], ["Precision", "30"], ["Scale", "8"],
      ["Currency field", "Currency"],
    ]) {
      fireEvent.change(screen.getByLabelText(label), { target: { value } });
    }
    transport.simulateGate1Drift = true;
    fireEvent.click(screen.getByTestId("continue-to-clean-btn"));
    expect(await screen.findByText(/saved financial mapping changed/)).toBeInTheDocument();
    expect(approve).not.toHaveBeenCalled();
    expect(update.mock.calls[0][1].mapping.entities[0].financial_controls).toEqual([{
      amount_field: "Amount", currency_field: "Currency", precision: 30, scale: 8,
    }]);
  });

  it.each(["same", "omitted", "rebound"])("reviews financial fields in the saved approval (%s)", async mode => {
    const transport = new MockStudioTransport();
    const done = vi.fn();
    const controls = [{ amount_field: "Total", fixed_currency: "GBP", precision: 18, scale: 2 }];
    const entity = {
      source_entity: "Invoices", target_entity: "Bills", match_keys: [], fuzzy_match_fields: [],
      numeric_reconcile_fields: [], financial_controls: controls,
      field_mappings: [{ source_field: "Price", target_field: "Total" }],
    };
    const pending = {
      ...entity,
      financial_controls: mode === "omitted" ? [] : controls,
      field_mappings: mode === "rebound" ? [{ source_field: "Tax", target_field: "Total" }] : entity.field_mappings,
    };
    vi.spyOn(transport, "getGateArtifact").mockResolvedValue({
      run_id: "money", gate: "schema_approval", artifact_hash: "hash_g1_updated", approved: false,
      payload: { mapping: { entities: [pending] } },
    });
    const approve = vi.spyOn(transport, "approveGate");
    vi.spyOn(transport, "resumeRun").mockResolvedValue({
      run_id: "money", state: "AWAITING_HYGIENE_APPROVAL", record_counts: {}, decisions: [], reconciliation: null,
    });
    render(<Step2MatchFields
      transport={transport} runId="money" sourceConnId="s" targetConnId="t"
      initialMappingSpec={{ entities: [entity] }} proposalsByEntity={{}} initialPlan={null}
      onBack={vi.fn()} onCompleteStep2={done}
    />);
    fireEvent.click(screen.getByTestId("continue-to-clean-btn"));
    if (mode === "same") {
      await waitFor(() => expect(done).toHaveBeenCalledTimes(1));
      expect(approve).toHaveBeenCalledTimes(1);
    } else {
      expect(await screen.findByText(/saved financial mapping changed/)).toBeInTheDocument();
      expect(approve).not.toHaveBeenCalled();
      expect(done).not.toHaveBeenCalled();
    }
  });

  it.each(["legacy", "unavailable", "failed"])(
    "does not replay cached numeric success over a %s report",
    async (mode) => {
      const transport = new MockStudioTransport();
      const summary: RunSummary = {
        run_id: "history", state: mode === "failed" ? "FAILED" : "COMPLETED",
        record_counts: { SUCCEEDED: 1 }, decisions: [],
        reconciliation: {
          report_revision: mode === "legacy" ? undefined : "current",
          execution_status: "COMPLETE",
          verification_status: mode === "legacy" ? "VERIFIED" : mode === "failed" ? "FAILED" : "UNAVAILABLE",
          passed: mode === "legacy",
          entities: [{
            source_entity: "East", target_entity: "Item", source_total_rows: 1,
            merged_duplicates_count: 0, quarantined_or_blocked_count: 0,
            expected_target_rows: 1, actual_target_rows: 1, orphaned_fk_count: 0,
            passed: mode === "legacy",
            source_numeric_sums: mode === "legacy" ? {amount: 1} : {},
            target_numeric_sums: mode === "legacy" ? {amount: 1} : {},
            numeric_reason: mode === "unavailable" ? "Numeric verification unavailable." : undefined,
          }],
        },
      };
      const onSummary = vi.fn();
      vi.spyOn(transport, "getRunSummary").mockResolvedValue(summary);
      const events: RunEvent[] = (["PARITY_VERIFIED", "RUN_COMPLETED"] as const).map((type, i) => ({
        run_id: "history", seq_no: i + 1, event_type: type, timestamp_utc: "2026-12-31T00:00:00Z",
        payload: { report_revision: mode === "legacy" ? undefined : "old",
          verification_status: "VERIFIED", passed: true, state: "COMPLETED" },
      }));
      render(<Step4TransferReport transport={transport} runId="history" targetConnId="dst"
        targetProtocol="sql" targetExportFormat="xlsx" events={events} wsStatus="connected"
        initialRunSummary={summary} onBack={vi.fn()} onRunSummaryChange={onSummary} />);
      await waitFor(() => expect(onSummary).toHaveBeenCalledWith(summary));
      expect(screen.getByTestId("metric-accuracy-check")).toHaveTextContent(
        mode === "failed" ? "Review Required" : "Unavailable"
      );
      if (mode !== "failed") expect(screen.getByText(/East → Item — Numeric verification unavailable/)).toBeInTheDocument();
      expect(screen.queryByText(/100% match|Migration completed/i)).toBeNull();
    }
  );

  it("refreshes a replacement report even when the execution state is unchanged", async () => {
    const transport = new MockStudioTransport();
    const summary: RunSummary = {
      run_id: "replacement", state: "COMPLETED", record_counts: { SUCCEEDED: 1 }, decisions: [],
      reconciliation: { report_revision: "first", verification_status: "VERIFIED", passed: true, entities: [] },
    };
    const next: RunSummary = { ...summary, reconciliation: {
      report_revision: "second", verification_status: "UNAVAILABLE", passed: false, entities: [],
    } };
    const cert = await transport.getCertificate(summary.run_id);
    const details = vi.spyOn(transport, "getCertificate")
      .mockResolvedValueOnce({ ...cert, json: { ...cert.json, reconciliation: summary.reconciliation } })
      .mockResolvedValue({ ...cert, json: { ...cert.json, reconciliation: next.reconciliation } });
    vi.spyOn(transport, "getRunSummary").mockResolvedValueOnce(summary).mockResolvedValue(next);
    const page = (events: RunEvent[]) => <Step4TransferReport transport={transport}
      runId={summary.run_id} targetConnId="dst" targetProtocol="sql" targetExportFormat="xlsx"
      events={events} wsStatus="connected" initialRunSummary={summary} onBack={vi.fn()}
      onRunSummaryChange={vi.fn()} />;
    const { rerender } = render(page([]));
    await screen.findByTestId("view-report-btn");
    rerender(page([{
      run_id: summary.run_id, seq_no: 3, event_type: "PARITY_VERIFIED", timestamp_utc: "",
      payload: { report_revision: "second", passed: false, verification_status: "UNAVAILABLE" },
    }]));
    await waitFor(() => expect(details).toHaveBeenCalledTimes(2));
    expect(screen.getByTestId("metric-accuracy-check")).toHaveTextContent("Unavailable");
    expect(screen.getByTestId("view-report-btn")).toBeInTheDocument();
  });

  it("withdraws a cached completion when the report is missing", async () => {
    const transport = new MockStudioTransport();
    const summary: RunSummary = {
      run_id: "lost", state: "COMPLETED", record_counts: { SUCCEEDED: 1 },
      decisions: [], reconciliation: null,
    };
    vi.spyOn(transport, "getRunSummary").mockResolvedValue(summary);
    const events: RunEvent[] = [
      { run_id: "lost", seq_no: 4, event_type: "PARITY_VERIFIED", timestamp_utc: "",
        payload: { passed: true, state: "COMPLETED", verification_status: "VERIFIED" } },
      { run_id: "lost", seq_no: 5, event_type: "RUN_COMPLETED", timestamp_utc: "",
        payload: { execution_status: "COMPLETE", state: "COMPLETED" } },
    ];
    const changed = vi.fn();
    render(<Step4TransferReport transport={transport} runId="lost" targetConnId="dst"
      targetProtocol="sql" targetExportFormat="xlsx" events={events} wsStatus="connected"
      initialRunSummary={summary} onBack={vi.fn()} onRunSummaryChange={changed} />);
    await waitFor(() => expect(changed).toHaveBeenCalledWith(summary));
    expect(screen.getByTestId("metric-accuracy-check")).toHaveTextContent("Review Required");
    expect(screen.queryByText(/100%|Migration completed/i)).toBeNull();
    fireEvent.click(screen.getByText("View raw log"));
    expect(screen.getByTestId("raw-log-panel")).not.toHaveTextContent(/RUN_COMPLETED|VERIFIED/);
  });

  it("does not treat navigating back to an existing hold as starting a new transfer", async () => {
    const transport = new MockStudioTransport();
    const held: RunSummary = {
      run_id: "held", state: "QUARANTINE_REVIEW", record_counts: { QUARANTINED: 1 },
      decisions: [], reconciliation: null,
    };
    vi.spyOn(transport, "getRunSummary").mockResolvedValue(held);
    const resume = vi.spyOn(transport, "resumeRun");
    const approve = vi.spyOn(transport, "approveGate");
    const enter = vi.fn();
    render(<Step3CleanReview transport={transport} runId="held" sourceConnId="src"
      entityNames={["Departments"]} onBack={vi.fn()} onCompleteStep3={enter} />);
    fireEvent.click(await screen.findByTestId("approve-start-transfer-btn"));
    await waitFor(() => expect(enter).toHaveBeenCalledWith(held, false));
    expect(resume).not.toHaveBeenCalled();
    expect(approve).not.toHaveBeenCalled();
  });

  it("opens a held numeric report without preparing or approving a repair", async () => {
    const transport = new MockStudioTransport();
    const summary: RunSummary = {
      run_id: "held", state: "QUARANTINE_REVIEW", record_counts: { QUARANTINED: 1 }, decisions: [],
      reconciliation: {
        execution_status: "HELD", verification_status: "UNAVAILABLE", passed: false,
        entities: [{
          source_entity: "Departments", target_entity: "Departments", source_total_rows: 1,
          merged_duplicates_count: 0, quarantined_or_blocked_count: 1, expected_target_rows: 0,
          actual_target_rows: 0, orphaned_fk_count: 0, passed: false,
          numeric_reason: "Numeric verification unavailable.",
        }],
      },
    };
    vi.spyOn(transport, "getRunSummary").mockResolvedValue(summary);
    const propose = vi.spyOn(transport, "proposeSelfHeal");
    const approve = vi.spyOn(transport, "approveGate");
    const apply = vi.spyOn(transport, "applySelfHeal");
    const page = (status: string) => <Step4TransferReport transport={transport} runId="held"
      targetConnId="dst" targetProtocol="sql" targetExportFormat="xlsx" events={[]}
      wsStatus={status} initialRunSummary={summary} onBack={vi.fn()} onRunSummaryChange={vi.fn()} />;
    const { rerender } = render(page("connected"));
    await screen.findByTestId("fix-paused-records-card");
    expect(propose).not.toHaveBeenCalled();
    rerender(page("reconnecting"));
    rerender(page("connected"));
    await waitFor(() => expect(transport.getRunSummary).toHaveBeenCalledTimes(2));
    expect(propose).not.toHaveBeenCalled();
    fireEvent.click(await screen.findByRole("button", { name: "Preview fix" }));
    await screen.findByText("Suggested automatic fix");
    expect(propose).toHaveBeenCalledTimes(1);
    expect(approve).not.toHaveBeenCalled();
    expect(apply).not.toHaveBeenCalled();
  });

  it("refreshes on a revision-bound terminal event after a skipped parity frame", async () => {
    const transport = new MockStudioTransport();
    const first: RunSummary = {
      run_id: "cursor", state: "COMPLETED", record_counts: { SUCCEEDED: 1 }, decisions: [],
      reconciliation: { report_revision: "v1", verification_status: "VERIFIED", passed: true, entities: [] },
    };
    const next: RunSummary = { ...first, state: "FAILED", reconciliation: {
      report_revision: "v2", verification_status: "FAILED", passed: false, entities: [],
    } };
    const changed = vi.fn();
    vi.spyOn(transport, "getRunSummary").mockResolvedValueOnce(first).mockResolvedValue(next);
    const page = (events: RunEvent[]) => <Step4TransferReport transport={transport} runId="cursor"
      targetConnId="dst" targetProtocol="sql" targetExportFormat="xlsx" events={events}
      wsStatus="connected" initialRunSummary={first} onBack={vi.fn()} onRunSummaryChange={changed} />;
    const { rerender } = render(page([]));
    await waitFor(() => expect(changed).toHaveBeenCalledWith(first));
    rerender(page([{
      run_id: "cursor", seq_no: 7, timestamp_utc: "", event_type: "RUN_FAILED",
      payload: { report_revision: "v2", code: "PARITY_CHECK_FAILED" },
    }]));
    await waitFor(() => expect(changed).toHaveBeenLastCalledWith(next));
    expect(screen.queryByText(/100% match/i)).toBeNull();
    expect(screen.getByTestId("metric-accuracy-check")).toHaveTextContent("Review Required");
  });

  it("withdraws a superseded report when the summary refresh fails", async () => {
    const transport = new MockStudioTransport();
    const first: RunSummary = {
      run_id: "refresh", state: "COMPLETED", record_counts: { SUCCEEDED: 1 }, decisions: [],
      reconciliation: { report_revision: "v1", verification_status: "VERIFIED", passed: true, entities: [] },
    };
    const next: RunSummary = { ...first, state: "FAILED", reconciliation: {
      report_revision: "v2", verification_status: "FAILED", passed: false, entities: [],
    } };
    const cert = await transport.getCertificate(first.run_id);
    vi.spyOn(transport, "getCertificate").mockResolvedValue({
      ...cert, json: { ...cert.json, reconciliation: first.reconciliation },
    });
    vi.spyOn(transport, "getRunSummary").mockResolvedValueOnce(first)
      .mockRejectedValueOnce(new Error("Offline")).mockResolvedValue(next);
    const changed = vi.fn();
    const page = (events: RunEvent[], status = "connected") => <Step4TransferReport
      transport={transport} runId="refresh" targetConnId="dst" targetProtocol="sql"
      targetExportFormat="xlsx" events={events} wsStatus={status} initialRunSummary={first}
      onBack={vi.fn()} onRunSummaryChange={changed} />;
    const { rerender } = render(page([]));
    fireEvent.click(await screen.findByTestId("view-report-btn"));
    expect(screen.getByTestId("report-preview-modal")).toBeInTheDocument();
    const events: RunEvent[] = [{
      run_id: "refresh", seq_no: 8, timestamp_utc: "", event_type: "RUN_FAILED",
      payload: { report_revision: "v2", code: "PARITY_CHECK_FAILED" },
    }];
    rerender(page(events));
    await waitFor(() => expect(screen.queryByTestId("report-preview-modal")).toBeNull());
    expect(screen.queryByTestId("view-report-btn")).toBeNull();
    expect(screen.getByTestId("metric-accuracy-check")).toHaveTextContent("Unavailable");
    expect(screen.queryByText(/100% match/i)).toBeNull();
    rerender(page(events, "reconnecting"));
    rerender(page(events));
    await waitFor(() => expect(changed).toHaveBeenLastCalledWith(next));
    expect(screen.getByTestId("metric-accuracy-check")).toHaveTextContent("Review Required");
    expect(screen.queryByTestId("view-report-btn")).toBeNull();
  });

  it.each(["reconnect", "late response"])("uses durable parity after a %s", async mode => {
    const transport = new MockStudioTransport();
    const before: RunSummary = {
      run_id: "recheck", state: "COMPLETED", record_counts: { SUCCEEDED: 1 }, decisions: [],
      reconciliation: { report_revision: "first", passed: true, verification_status: "VERIFIED", entities: [] },
    };
    const after: RunSummary = {
      ...before, state: "FAILED",
      reconciliation: {
        report_revision: "second", numeric_evidence_version: 1, passed: false, verification_status: "FAILED",
        entities: [{
          source_entity: "East", target_entity: "Item", source_total_rows: 1,
          merged_duplicates_count: 0, quarantined_or_blocked_count: 0, expected_target_rows: 1,
          actual_target_rows: 1, orphaned_fk_count: 0, passed: false,
          source_numeric_sums: {amount: "9007199254740993"},
          target_numeric_sums: {amount: "9007199254740994"},
        }],
      },
    };
    let finish!: (summary: RunSummary) => void;
    const loading = new Promise<RunSummary>(resolve => { finish = resolve; });
    vi.spyOn(transport, "getRunSummary")
      .mockReturnValueOnce(mode === "reconnect" ? Promise.resolve(before) : loading)
      .mockResolvedValue(after);
    const changed = vi.fn();
    const page = (status: string, events: RunEvent[] = []) => <Step4TransferReport transport={transport}
      runId={before.run_id} targetConnId="dst" targetProtocol="sql" targetExportFormat="xlsx"
      events={events} wsStatus={status} initialRunSummary={before} onBack={vi.fn()}
      onRunSummaryChange={changed} />;
    const { rerender } = render(page("connected"));
    if (mode === "reconnect") {
      await waitFor(() => expect(changed).toHaveBeenCalledWith(before));
      rerender(page("reconnecting"));
      rerender(page("connected"));
    } else {
      rerender(page("connected", [{
        event_type: "PARITY_VERIFIED", run_id: before.run_id, timestamp_utc: "", seq_no: 7,
        payload: {report_revision: "second", passed: false, verification_status: "FAILED"},
      }]));
    }
    await waitFor(() => expect(changed).toHaveBeenCalledWith(after));
    await act(async () => finish(before));
    expect(changed).toHaveBeenLastCalledWith(after);
    expect(screen.getByTestId("metric-accuracy-check")).toHaveTextContent("Review Required");
    expect(screen.getByText("9007199254740993")).toBeInTheDocument();
    expect(screen.getByText("9007199254740994")).toBeInTheDocument();
    expect(screen.queryByText(/100% match|Fixed currency/i)).toBeNull();
  });

  it("keeps the new total beside an unresolved field on the same mapping", async () => {
    const transport = new MockStudioTransport();
    const summary: RunSummary = {
      run_id: "mixed", state: "FAILED", record_counts: { SUCCEEDED: 1 }, decisions: [],
      reconciliation: {
        report_revision: "second", numeric_evidence_version: 1, passed: false,
        execution_status: "COMPLETE", verification_status: "FAILED",
        entities: [{
          source_entity: "East", target_entity: "Invoice", source_total_rows: 1,
          merged_duplicates_count: 0, quarantined_or_blocked_count: 0, expected_target_rows: 1,
          actual_target_rows: 1, orphaned_fk_count: 0, passed: false,
          source_numeric_sums: {fee: 10}, target_numeric_sums: {fee: "10.02"},
          check_issues: [
            {kind: "unitless", field: "amount", observation: "UNAVAILABLE", retained_from: "first",
              message: "Unitless total amount unavailable. Unresolved failure from revision first."},
            {kind: "unitless", field: "fee", observation: "FAILED", retained_from: null,
              message: "Unitless total fee failed."},
          ],
        }],
      },
    };
    vi.spyOn(transport, "getRunSummary").mockResolvedValue(summary);
    render(<Step4TransferReport transport={transport} runId="mixed" targetConnId="dst"
      targetProtocol="sql" targetExportFormat="xlsx" events={[]} wsStatus="connected"
      initialRunSummary={summary} onBack={vi.fn()} onRunSummaryChange={vi.fn()} />);
    expect(await screen.findByText(/amount unavailable. Unresolved failure from revision first/))
      .toBeInTheDocument();
    expect(screen.getByText("10.02")).toBeInTheDocument();
    expect(screen.getByTestId("metric-accuracy-check")).toHaveTextContent("Review Required");
    expect(screen.getAllByText(/Observed/)).toHaveLength(1);
  });

  it("rejects a report assembled across different certificate seals", async () => {
    const transport = new LiveEngineTransport("http://localhost:8000");
    const cert = { certificate_sha256: "sealed-first", reconciliation: { report_revision: "first" } };
    const fetcher = vi.spyOn(globalThis, "fetch")
      .mockResolvedValueOnce(Response.json(cert))
      .mockResolvedValueOnce(new Response("<span>sealed-second</span>"));
    try {
      await expect(transport.getCertificate("r")).rejects.toThrow(/changed/i);
    } finally {
      fetcher.mockRestore();
    }
  });

  it("shows a retained currency failure beside a fresh discrepancy without unitless totals", async () => {
    const transport = new MockStudioTransport();
    const reason = "Financial control amount unavailable. Unresolved failure from revision first.";
    const summary: RunSummary = {
      run_id: "currency", state: "FAILED", record_counts: { SUCCEEDED: 2 }, decisions: [],
      reconciliation: {
        report_revision: "second", execution_status: "COMPLETE", verification_status: "FAILED",
        passed: false, entities: ["East", "West"].map((source, i) => ({
          source_entity: source, target_entity: i ? "Payment" : "Invoice", source_total_rows: 1,
          merged_duplicates_count: 0, quarantined_or_blocked_count: 0, expected_target_rows: 1,
          actual_target_rows: i ? 1 : null, orphaned_fk_count: 0, passed: false,
          verification_status: "FAILED",
          check_issues: [{kind: "financial", field: "amount", observation: i ? "FAILED" : "UNAVAILABLE",
            retained_from: i ? null : "first", message: i ? "Financial control amount failed." : reason}],
          financial_checks: [{
            amount_field: "amount", precision: 15, scale: 2, currency_field: "currency",
            verification_status: "FAILED", expected_count: 1, observed_count: i ? 1 : null,
            mismatch_count: i ? 1 : null, reasons: [i ? "Amount differs." : reason],
            buckets: [{currency: "USD", expected_count: 1, expected_sum: "10.00",
              observed_count: i ? 1 : null, observed_sum: i ? "10.02" : null}],
          }],
        })),
      },
    };
    vi.spyOn(transport, "getRunSummary").mockResolvedValue(summary);
    render(<Step4TransferReport transport={transport} runId={summary.run_id} targetConnId="dst"
      targetProtocol="sql" targetExportFormat="xlsx" events={[]} wsStatus="connected"
      initialRunSummary={summary} onBack={vi.fn()} onRunSummaryChange={vi.fn()} />);
    expect(await screen.findByText(reason)).toBeInTheDocument();
    expect(screen.getByText("10.02")).toBeInTheDocument();
    expect(screen.getByText(/Observed pairs N\/A/)).toHaveTextContent("Mismatches N/A");
    expect(screen.getByTestId("metric-accuracy-check")).toHaveTextContent("Review Required");
    expect(screen.getByTestId("step4-live-progress")).toHaveTextContent("Destination verification failed");
    expect(screen.queryByText(/100% Match|Numeric verification unavailable/)).not.toBeInTheDocument();
  });

  it("shows a pair discrepancy alongside disputed coverage without claiming totals", async () => {
    const transport = new MockStudioTransport();
    const summary: RunSummary = {
      run_id: "pairs", state: "FAILED", record_counts: { SUCCEEDED: 2 }, decisions: [],
      reconciliation: {
        report_revision: "disputed", execution_status: "COMPLETE", verification_status: "FAILED",
        passed: false, entities: [{
          source_entity: "East", target_entity: "Item", source_total_rows: 2,
          merged_duplicates_count: 0, quarantined_or_blocked_count: 0, expected_target_rows: 2,
          actual_target_rows: 2, orphaned_fk_count: 0, passed: false, verification_status: "FAILED",
          check_issues: [
            {kind: "coverage", field: null, observation: "FAILED", retained_from: null,
              message: "Key coverage failed."},
            {kind: "financial", field: "amount", observation: "FAILED", retained_from: null,
              message: "Financial control amount failed."},
          ],
          financial_checks: [{
            amount_field: "amount", precision: 30, scale: 2, currency_field: "currency",
            verification_status: "FAILED", expected_count: 2, observed_count: null,
            mismatch_count: null, reasons: ["Amount differs.", "Destination key coverage is disputed."],
            buckets: [{currency: "USD", expected_count: 2, expected_sum: "20.00",
              observed_count: null, observed_sum: null}],
          }],
        }],
      },
    };
    vi.spyOn(transport, "getRunSummary").mockResolvedValue(summary);
    render(<Step4TransferReport transport={transport} runId={summary.run_id} targetConnId="dst"
      targetProtocol="sql" targetExportFormat="xlsx" events={[]} wsStatus="connected"
      initialRunSummary={summary} onBack={vi.fn()} onRunSummaryChange={vi.fn()} />);
    expect(await screen.findByText(/Key coverage failed/)).toBeInTheDocument();
    expect(screen.getByText("Amount differs.")).toBeInTheDocument();
    expect(screen.getByText(/Observed pairs N\/A/)).toHaveTextContent("Mismatches N/A");
    expect(screen.getByRole("row", {name: "USD 2 20.00 N/A N/A"})).toBeInTheDocument();
    expect(screen.getByTestId("metric-accuracy-check")).toHaveTextContent("Review Required");
    expect(screen.queryByText(/100% Match/)).not.toBeInTheDocument();
  });

  it("keeps exact financial strings and unknown observations distinct", async () => {
    const transport = new MockStudioTransport();
    const summary: RunSummary = {
      run_id: "exact", state: "COMPLETED", record_counts: { SUCCEEDED: 1 }, decisions: [],
      reconciliation: { passed: false, verification_status: "UNAVAILABLE", entities: [{
        source_entity: "Invoices", target_entity: "Bills", source_total_rows: 1,
        merged_duplicates_count: 0, quarantined_or_blocked_count: 0, expected_target_rows: 1,
        actual_target_rows: 1, orphaned_fk_count: 0, passed: false, financial_checks: [{
          amount_field: "Total", precision: 38, scale: 2, fixed_currency: "GBP",
          verification_status: "UNAVAILABLE", expected_count: 1, observed_count: null,
          mismatch_count: null, reasons: ["Independent amount unavailable."],
          buckets: [{currency: "GBP", expected_count: 1, expected_sum: "-9007199254740992.01",
                     observed_count: null, observed_sum: null}],
        }],
      }] },
    };
    vi.spyOn(transport, "getRunSummary").mockResolvedValue(summary);
    render(<Step4TransferReport transport={transport} runId={summary.run_id} targetConnId="tgt"
      targetProtocol="yaml_profile" targetExportFormat="xlsx" events={[]} wsStatus="connected"
      initialRunSummary={summary} onBack={vi.fn()} onRunSummaryChange={vi.fn()} />);
    expect(await screen.findByText("-9007199254740992.01")).toBeInTheDocument();
    expect(screen.getByText(/Fixed currency assumption GBP/)).toHaveTextContent("Scale 2");
    expect(screen.getByText(/Observed pairs N\/A/)).toHaveTextContent("Mismatches N/A");
    expect(screen.getByText("Independent amount unavailable.")).toBeInTheDocument();
    expect(screen.getByTestId("metric-accuracy-check")).toHaveTextContent("Unavailable");
  });

  it("separates acknowledged writes from unavailable destination verification", () => {
    const transport = new MockStudioTransport();
    const summary: RunSummary = {
      run_id: "write-only",
      state: "COMPLETED",
      record_counts: { SUCCEEDED: 1 },
      decisions: [],
      reconciliation: {
        verification_status: "UNAVAILABLE",
        passed: false,
        entities: [{
          source_entity: "Item", target_entity: "Item", source_total_rows: 1,
          merged_duplicates_count: 0, quarantined_or_blocked_count: 0,
          expected_target_rows: 1, actual_target_rows: null, orphaned_fk_count: 0,
          verification_status: "UNAVAILABLE", passed: false,
        }],
      },
    };
    vi.spyOn(transport, "getRunSummary").mockResolvedValue(summary);
    render(
      <Step4TransferReport
        transport={transport}
        runId={summary.run_id}
        targetConnId="tgt"
        targetProtocol="yaml_profile"
        targetExportFormat="xlsx"
        events={[]}
        wsStatus="connected"
        initialRunSummary={summary}
        onBack={vi.fn()}
        onRunSummaryChange={vi.fn()}
      />
    );
    expect(screen.getByTestId("metric-accuracy-check")).toHaveTextContent("Unavailable");
    expect(screen.getByTestId("summary-metrics-grid")).toHaveTextContent("Writes acknowledged");
    expect(screen.getByTestId("step4-live-progress")).not.toHaveTextContent("100%");
  });

  it.each(["partial", "interrupted", "missing"])(
    "withholds parity when Undo evidence is %s",
    async (caseName) => {
      const transport = new MockStudioTransport();
      const summary: RunSummary = {
        run_id: "partial",
        state: "COMPLETED",
        record_counts: { SUCCEEDED: 1, COMPENSATED: caseName === "missing" ? 0 : 1 },
        decisions: [],
        reconciliation: caseName === "missing" ? null : { passed: true, entities: [] },
        rollback_error: caseName === "partial" ? {
          code: "ROLLBACK_PARTIAL",
          title: "Undo paused",
          plain_english_reason: "One deletion was refused.",
          suggested_fix: "Check permissions.",
        } : null,
      };
      vi.spyOn(transport, "getRunSummary").mockResolvedValue(summary);
      render(
        <Step4TransferReport
          transport={transport}
          runId="partial"
          targetConnId="tgt"
          targetProtocol="sql"
          targetExportFormat="xlsx"
          events={[]}
          wsStatus="connected"
          initialRunSummary={summary}
          onBack={vi.fn()}
          onRunSummaryChange={vi.fn()}
        />
      );
      expect(screen.getByTestId("metric-accuracy-check")).toHaveTextContent("Review Required");
      if (caseName === "partial") {
        expect(await screen.findByTestId("undo-transfer-btn")).toHaveTextContent("Retry Undo");
      }
    }
  );

  it.each([
    ["VERIFIED", "100% Match"],
    ["UNAVAILABLE", "Unavailable"],
    ["FAILED", "Review Required"],
  ] as const)("keeps %s verification separate from an Undo preflight refusal", async (status, label) => {
    const transport = new MockStudioTransport();
    const observed = status === "UNAVAILABLE" ? null : 2;
    const summary: RunSummary = {
      run_id: "mixed", state: status === "FAILED" ? "FAILED" : "COMPLETED",
      record_counts: { SUCCEEDED: 2 }, decisions: [],
      reconciliation: {
        report_revision: "current", execution_status: "COMPLETE",
        verification_status: status, passed: status === "VERIFIED", entities: [{
          source_entity: "East", target_entity: "items", source_total_rows: 2,
          merged_duplicates_count: 0, quarantined_or_blocked_count: 0, expected_target_rows: 2,
          actual_target_rows: observed, orphaned_fk_count: 0, passed: status === "VERIFIED",
          financial_checks: [{
            amount_field: "amount", currency_field: "currency", precision: 30, scale: 2,
            verification_status: status, expected_count: 2, observed_count: observed,
            mismatch_count: status === "FAILED" ? 2 : status === "VERIFIED" ? 0 : null,
            reasons: [], buckets: [{ currency: "USD", expected_count: 2, expected_sum: "30.00",
              observed_count: observed, observed_sum: observed === null ? null : "30.00" }],
          }],
        }],
      },
    };
    vi.spyOn(transport, "getRunSummary").mockResolvedValue(summary);
    const cert = await transport.getCertificate(summary.run_id);
    const details = vi.spyOn(transport, "getCertificate").mockResolvedValue({
      ...cert, json: { ...cert.json, run_state: summary.state, reconciliation: summary.reconciliation },
    });
    vi.spyOn(transport, "getRollbackPreflight").mockResolvedValue({
      run_id: summary.run_id, applied_wal_count: 2,
      requires_sequence_confirmation: false, sequence_gap_warnings: [],
      rollback_error: {
        code: "ROLLBACK_BLOCKED", title: "Automatic Undo blocked",
        plain_english_reason: "Some records were updated or could not be verified as new.",
        suggested_fix: "Review destination records manually.",
      },
    });
    const undo = vi.spyOn(transport, "rollbackRun");
    const resume = vi.spyOn(transport, "resumeRun");
    render(<Step4TransferReport transport={transport} runId={summary.run_id} targetConnId="dst"
      targetProtocol="sql" targetExportFormat="xlsx" wsStatus="connected"
      initialRunSummary={summary} onBack={vi.fn()} onRunSummaryChange={vi.fn()}
      events={[{ run_id: summary.run_id, seq_no: 1, timestamp_utc: "", event_type: "PARITY_VERIFIED",
        payload: { report_revision: "current", verification_status: status, passed: status === "VERIFIED" },
      }]} />);
    expect(await screen.findByTestId("rollback-error-banner")).toHaveTextContent("Automatic Undo blocked");
    expect(screen.getByTestId("undo-transfer-btn")).toBeDisabled();
    expect(screen.queryByText(/retry undo/i)).toBeNull();
    expect(screen.getByTestId("metric-accuracy-check")).toHaveTextContent(label);
    if (status !== "VERIFIED") expect(screen.queryByText(/100% match/i)).toBeNull();
    fireEvent.click(screen.getByTestId("view-report-btn"));
    expect(await screen.findByTestId("report-preview-iframe")).toHaveAttribute("srcdoc", cert.html);
    expect(details).toHaveBeenCalledTimes(1);
    expect(undo).not.toHaveBeenCalled();
    expect(resume).not.toHaveBeenCalled();
  });

  it("shows a blocked Undo without offering a retry", async () => {
    const transport = new MockStudioTransport();
    const summary = {
      run_id: "blocked",
      state: "COMPLETED" as const,
      record_counts: { SUCCEEDED: 2 },
      decisions: [],
      reconciliation: { passed: true, entities: [] },
      rollback_error: {
        code: "ROLLBACK_BLOCKED",
        title: "Automatic Undo blocked",
        plain_english_reason: "Review destination records manually.",
        suggested_fix: "Check the destination audit history.",
      },
    };
    vi.spyOn(transport, "getRunSummary").mockResolvedValue(summary);
    vi.spyOn(transport, "getRunRecords").mockResolvedValue({
      run_id: "blocked",
      total: 1,
      items: [{
        entity: "Item", target_entity: "Item", source_pk: "s", target_id: "A",
        status: "REVIEW_REQUIRED", error: null, updated_at: "2026-12-29T00:00:00Z",
      }],
    });
    render(
      <Step4TransferReport
        transport={transport}
        runId="blocked"
        targetConnId="tgt"
        targetProtocol="sql"
        targetExportFormat="xlsx"
        events={[
          { run_id: "blocked", seq_no: 1, event_type: "PARITY_VERIFIED",
            payload: { passed: true }, timestamp_utc: "2026-12-29T00:00:00Z" },
          { run_id: "blocked", seq_no: 2, event_type: "ROLLBACK_COMPLETED",
            payload: {}, timestamp_utc: "2026-12-29T00:00:01Z" },
        ]}
        wsStatus="connected"
        initialRunSummary={summary}
        onBack={vi.fn()}
        onRunSummaryChange={vi.fn()}
      />
    );
    expect(await screen.findByTestId("rollback-error-banner")).toHaveTextContent(
      "Review destination records manually."
    );
    expect(screen.queryByText(/retry undo/i)).not.toBeInTheDocument();
    expect(screen.getByTestId("transfer-timeline-scroll")).toHaveTextContent(
      "Previous Undo requires review"
    );
    expect(screen.getByTestId("transfer-timeline-scroll")).not.toHaveTextContent(
      /100% match|destination restored/i
    );
    expect(screen.getByTestId("undo-transfer-btn")).toBeDisabled();
    expect(screen.getByTestId("metric-accuracy-check")).toHaveTextContent("Review Required");
    fireEvent.click(await screen.findByTestId("crosswalk-toggle-btn"));
    expect(await screen.findByRole("cell", { name: "Review required" })).toBeInTheDocument();
  });

  it("requires a completed Undo response before reporting success", async () => {
    const transport: StudioTransport = new MockStudioTransport();
    const summary: RunSummary = {
      run_id: "unconfirmed",
      state: "COMPLETED",
      record_counts: { SUCCEEDED: 1 },
      decisions: [],
      reconciliation: { passed: true, entities: [] },
    };
    vi.spyOn(transport, "getRunSummary").mockResolvedValue(summary);
    vi.spyOn(transport, "getRollbackPreflight").mockResolvedValue({
      run_id: "unconfirmed",
      applied_wal_count: 1,
      sequence_gap_warnings: [],
      requires_sequence_confirmation: false,
    });
    vi.spyOn(transport, "rollbackRun").mockResolvedValue({ state: "COMPLETED" });
    render(
      <Step4TransferReport
        transport={transport}
        runId="unconfirmed"
        targetConnId="tgt"
        targetProtocol="sql"
        targetExportFormat="xlsx"
        events={[]}
        wsStatus="connected"
        initialRunSummary={summary}
        onBack={vi.fn()}
        onRunSummaryChange={vi.fn()}
      />
    );
    fireEvent.click(await screen.findByTestId("undo-transfer-btn"));
    fireEvent.click(await screen.findByTestId("confirm-undo-btn"));
    expect(await screen.findByTestId("rollback-error-banner")).toHaveTextContent(
      "Undo could not be confirmed"
    );
    expect(screen.queryByText(/Transfer undone/i)).not.toBeInTheDocument();
  });

  it("M8.0: Step 4 Undo uses background=true and closes modal to surface rollback errors visibly", async () => {
    const transport = new MockStudioTransport();
    const rollbackSpy = vi
      .spyOn(transport, "rollbackRun")
      .mockRejectedValue(
        new Error("Reversed 200 of 500 records — click Retry Undo to finish. HTTP 502 upstream timeout")
      );
    vi.spyOn(transport, "getRunSummary").mockResolvedValue({
      run_id: "run-m8-s4",
      state: "COMPLETED",
      record_counts: { SUCCEEDED: 500 },
      decisions: [],
      reconciliation: { passed: true, entities: [] },
    });
    vi.spyOn(transport, "getRollbackPreflight").mockResolvedValue({
      run_id: "run-m8-s4",
      applied_wal_count: 500,
      sequence_gap_warnings: [],
      requires_sequence_confirmation: false,
    });
    vi.spyOn(transport, "getQuarantine").mockResolvedValue({
      run_id: "run-m8-s4",
      quarantined: [],
      blocked_on_parent: [],
    });
    vi.spyOn(transport, "getCertificate").mockResolvedValue({
      json: {
        run_id: "run-m8-s4",
        run_state: "COMPLETED",
        generated_at_utc: "2026-12-19T10:00:00Z",
        source_label: "src",
        target_label: "tgt",
        certificate_hash: "abc",
        verification_seal: "abc",
        entities: [],
        decisions: [],
        wal_applied_total: 500,
        wal_compensated_total: 0,
      } as never,
      html: "<p>ok</p>",
    });
    vi.spyOn(transport, "getGateArtifact").mockResolvedValue({
      run_id: "run-m8-s4",
      gate: "hygiene_approval",
      artifact_hash: "h-m8",
      approved: true,
      payload: {},
    });

    render(
      <Step4TransferReport
        transport={transport}
        runId="run-m8-s4"
        targetConnId="tgt_m8"
        targetProtocol="yaml_profile"
        targetExportFormat="xlsx"
        events={[]}
        wsStatus="connected"
        initialRunSummary={{
          run_id: "run-m8-s4",
          state: "COMPLETED",
          record_counts: { SUCCEEDED: 500 },
          decisions: [],
          reconciliation: { passed: true, entities: [] },
        }}
        onBack={vi.fn()}
        onRunSummaryChange={vi.fn()}
      />
    );

    const undoBtn = await screen.findByTestId("undo-transfer-btn");
    await waitFor(() => expect(undoBtn).not.toBeDisabled());
    fireEvent.click(undoBtn);
    expect(await screen.findByTestId("undo-transfer-modal")).toBeInTheDocument();
    fireEvent.click(screen.getByTestId("confirm-undo-btn"));

    await waitFor(() => {
      expect(rollbackSpy).toHaveBeenCalledWith("run-m8-s4", true, { background: true });
      // Modal MUST close immediately so error is never trapped behind an overlay
      expect(screen.queryByTestId("undo-transfer-modal")).not.toBeInTheDocument();
      expect(screen.getByTestId("rollback-error-banner")).toBeInTheDocument();
    });
    expect(screen.getByTestId("rollback-error-banner")).toHaveTextContent(
      "Reversed 200 of 500 records — click Retry Undo to finish"
    );
    expect(screen.getByTestId("retry-undo-btn")).toBeInTheDocument();
  });
});
