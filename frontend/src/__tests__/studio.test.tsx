import fs from "node:fs";
import path from "node:path";
import { act, fireEvent, render, renderHook, screen, waitFor } from "@testing-library/react";
import { describe, expect, it } from "vitest";
import SpatialStudioPage from "@/app/page";
import { InteractiveSandboxTransport } from "@/lib/transport/sandboxClient";
import { useRunEventStream } from "@/lib/transport/useRunEventStream";
import { RunEvent, StaleArtifactHashError } from "@/types/studio";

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

describe("GT-ADX Spatial Studio", () => {
  it("contains zero Unicode emojis anywhere in frontend/src", () => {
    const srcDir = path.resolve(__dirname, "..");
    const files = walkSourceFiles(srcDir);
    expect(files.length).toBeGreaterThan(5);
    const emojiPattern = /\p{Extended_Pictographic}/u;
    for (const file of files) {
      const content = fs.readFileSync(file, "utf-8");
      expect(emojiPattern.test(content), `Unexpected emoji found in ${file}`).toBe(false);
    }
  });

  it("supports paginated 854/862 discovery, Gate 1-3 HITL progression, stale hash 409 conflict, AI self-heal, rollback preflight, and audit certificate in Sandbox", async () => {
    const sandbox = new InteractiveSandboxTransport();
    const runId = "ADX-2026-089";

    const srcPage1 = await sandbox.listEntities("src_legacy_sap_sql", { limit: 10, offset: 0 });
    expect(srcPage1.total).toBe(854);
    expect(srcPage1.entities).toHaveLength(10);

    const tgtFiltered = await sandbox.listEntities("tgt_salesforce_odata", {
      search: "Vendor",
      limit: 20,
      offset: 0,
    });
    expect(tgtFiltered.entities.some((e) => e.name.includes("Vendor"))).toBe(true);

    const tgtPage1 = await sandbox.listEntities("tgt_salesforce_odata", { limit: 5, offset: 0 });
    expect(tgtPage1.total).toBe(862);

    // Gate 1: stale hash conflict before normal approval
    const gate1Before = await sandbox.getGateArtifact(runId, "schema_approval");
    await sandbox.simulateArtifactDrift(runId, "schema_approval");

    await expect(
      sandbox.approveGate(runId, {
        gate: "schema_approval",
        approver: "lead@gtbharat.in",
        expected_artifact_hash: gate1Before.artifact_hash,
      })
    ).rejects.toBeInstanceOf(StaleArtifactHashError);

    const gate1Latest = await sandbox.getGateArtifact(runId, "schema_approval");
    await sandbox.approveGate(runId, {
      gate: "schema_approval",
      approver: "lead@gtbharat.in",
      expected_artifact_hash: gate1Latest.artifact_hash,
    });
    const afterGate1 = await sandbox.resumeRun(runId);
    expect(afterGate1.state).toBe("AWAITING_HYGIENE_APPROVAL");

    // Gate 2: Hygiene approval -> Gate 3
    const gate2 = await sandbox.getGateArtifact(runId, "hygiene_approval");
    await sandbox.approveGate(runId, {
      gate: "hygiene_approval",
      approver: "steward@gtbharat.in",
      expected_artifact_hash: gate2.artifact_hash,
    });
    const afterGate2 = await sandbox.resumeRun(runId);
    expect(afterGate2.state).toBe("AWAITING_EXECUTION_APPROVAL");

    // Gate 3: Execution approval -> Quarantine review
    const gate3 = await sandbox.getGateArtifact(runId, "execution_approval");
    await sandbox.approveGate(runId, {
      gate: "execution_approval",
      approver: "ciso@gtbharat.in",
      expected_artifact_hash: gate3.artifact_hash,
    });
    const afterGate3 = await sandbox.resumeRun(runId);
    expect(afterGate3.state).toBe("QUARANTINE_REVIEW");

    // AI Self-Heal proposal + Gate 4 approval + apply -> Completed
    const plan = await sandbox.proposeSelfHeal(runId);
    expect(plan.proposals).toHaveLength(1);
    expect(plan.proposals[0].repair_sql).toContain('ABS("Annual_Budget__c")');

    await sandbox.approveGate(runId, {
      gate: "quarantine_resolution",
      approver: "steward@gtbharat.in",
      expected_artifact_hash: plan.artifact_hash,
    });
    const healRes = await sandbox.applySelfHeal(runId);
    expect(healRes.repaired_succeeded).toBe(1);
    expect(healRes.still_quarantined).toBe(0);

    const completedRun = await sandbox.getRunSummary(runId);
    expect(completedRun.state).toBe("COMPLETED");

    // Certificate generation
    const cert = await sandbox.getCertificate(runId);
    expect(cert.json.run_id).toBe(runId);
    expect(cert.html).toContain("Grant Thornton Bharat LLP");

    // WAL Rollback preflight & execution
    const preflight = await sandbox.getRollbackPreflight(runId);
    expect(preflight.requires_sequence_confirmation).toBe(true);
    expect(preflight.sequence_gap_warnings.length).toBeGreaterThan(0);

    const rolledBack = await sandbox.rollbackRun(runId, true);
    expect(rolledBack.state).toBe("ROLLED_BACK");
    expect(rolledBack.compensated_count).toBeGreaterThan(0);
  });

  it("deduplicates duplicate seq_no events in useRunEventStream", async () => {
    const sandbox = new InteractiveSandboxTransport();
    const { result } = renderHook(() => useRunEventStream("ADX-2026-089", sandbox));

    await waitFor(() => {
      expect(result.current.wsStatus).toBe("sandbox");
      expect(result.current.events.length).toBeGreaterThan(0);
    });

    const initialCount = result.current.events.length;
    const duplicateEv: RunEvent = {
      ...result.current.events[0],
    };

    act(() => {
      // Emit duplicate seq_no via private subscription test path by pushing identical seq via another event trigger or subscribing
      for (const listener of (sandbox as unknown as { listeners: Set<(ev: RunEvent) => void> }).listeners) {
        listener(duplicateEv);
        listener(duplicateEv);
      }
    });

    expect(result.current.events).toHaveLength(initialCount);

    const freshEv: RunEvent = {
      run_id: "ADX-2026-089",
      seq_no: 999,
      event_type: "BATCH_PROGRESS",
      payload: { processed: 42 },
      timestamp_utc: "2026-12-02T00:00:00Z",
    };

    act(() => {
      for (const listener of (sandbox as unknown as { listeners: Set<(ev: RunEvent) => void> }).listeners) {
        listener(freshEv);
        listener(freshEv);
      }
    });

    expect(result.current.events).toHaveLength(initialCount + 1);
    expect(result.current.events.filter((e) => e.seq_no === 999)).toHaveLength(1);
  });

  it("renders Spatial Studio shell, stage drawers, Command Palette (Ctrl+K), and HITL approval HUD", async () => {
    render(<SpatialStudioPage />);

    expect(screen.getByText(/Grant Thornton Bharat LLP/i)).toBeInTheDocument();
    expect(screen.getByTestId("mode-live-btn")).toHaveTextContent("Live Engine");
    expect(screen.getByTestId("mode-sandbox-btn")).toHaveTextContent("Interactive Client Sandbox");

    // 4 canvas nodes rendered inside React Flow
    await waitFor(() => {
      expect(screen.getByTestId("canvas-node-source")).toBeInTheDocument();
      expect(screen.getByTestId("canvas-node-scc")).toBeInTheDocument();
      expect(screen.getByTestId("canvas-node-hygiene")).toBeInTheDocument();
      expect(screen.getByTestId("canvas-node-target")).toBeInTheDocument();
    });

    // Click stage 01 pill -> opens drawer-01
    fireEvent.click(screen.getByTestId("stage-pill-connect"));
    expect(await screen.findByTestId("drawer-01")).toBeInTheDocument();

    // Open Command Palette with Ctrl+K
    fireEvent.keyDown(window, { key: "k", ctrlKey: true });
    expect(await screen.findByTestId("command-palette-modal")).toBeInTheDocument();
    fireEvent.keyDown(window, { key: "k", ctrlKey: true });
    await waitFor(() => {
      expect(screen.queryByTestId("command-palette-modal")).not.toBeInTheDocument();
    });

    // Approve Gate 1 via HITL Governance HUD
    await waitFor(() => {
      expect(screen.getByTestId("hud-approve-gate-btn")).toBeEnabled();
    });
    fireEvent.click(screen.getByTestId("hud-approve-gate-btn"));
    await waitFor(() => {
      expect(screen.getByTestId("hitl-governance-hud")).toHaveTextContent(
        /AWAITING HYGIENE APPROVAL/i
      );
    });
  });

  it("supports Milestone 4.5 read-only AI status, Hidden FK Forensics, file upload staging, schema customizer, Undo/Redo, 10-Row X-Ray, and Plain-English Business Rules", async () => {
    render(<SpatialStudioPage />);

    // 1. Read-only AI status pill visible; interactive LLM config controls completely removed
    const aiPill = await screen.findByTestId("ai-status-pill");
    expect(aiPill).toHaveTextContent(/0 GPU · Deterministic Mode/i);
    expect(screen.queryByTestId("llm-settings-btn")).not.toBeInTheDocument();
    expect(screen.queryByTestId("llm-settings-modal")).not.toBeInTheDocument();

    // 2. Open Stage 01 ConnectDrawer -> Scan Hidden FKs -> Promote -> Upload CSV
    fireEvent.click(screen.getByTestId("stage-pill-connect"));
    expect(await screen.findByTestId("forensics-panel")).toBeInTheDocument();
    fireEvent.click(screen.getByTestId("scan-forensics-btn"));
    expect(await screen.findByTestId("forensics-proposal-0")).toHaveTextContent(/COST_CENTER_REF/i);
    fireEvent.click(screen.getByTestId("promote-fk-btn-0"));
    expect(await screen.findByTestId("forensics-status-msg")).toHaveTextContent(/Promoted/i);

    fireEvent.change(await screen.findByTestId("protocol-driver-select"), {
      target: { value: "file_upload" },
    });
    const csvFile = new File(["EMP_ID,NAME\n0001042,Ananya\n"], "payroll.csv", {
      type: "text/csv",
    });
    const fileInput = screen.getByTestId("file-upload-input") as HTMLInputElement;
    fireEvent.change(fileInput, { target: { files: [csvFile] } });
    fireEvent.change(screen.getByTestId("sync-mode-select"), {
      target: { value: "incremental" },
    });
    fireEvent.change(screen.getByTestId("watermark-column-input"), {
      target: { value: "UPDATED_AT" },
    });
    fireEvent.click(screen.getByTestId("connect-submit-btn"));
    expect(await screen.findByText(/Staged 'payroll.csv'/i)).toBeInTheDocument();

    // 3. Open Stage 02 Schema Workbench: Custom Field -> Mapping Undo/Redo -> 10-Row X-Ray
    fireEvent.click(screen.getByTestId("stage-pill-schema"));
    expect(await screen.findByTestId("drawer-02")).toBeInTheDocument();

    fireEvent.click(screen.getByTestId("tab-schema-customizer"));
    expect(await screen.findByTestId("schema-customizer-panel")).toBeInTheDocument();
    fireEvent.click(screen.getByTestId("add-field-btn"));
    expect(await screen.findByTestId("ddl-snippet-box")).toHaveTextContent(
      /ALTER TABLE "Department__c" ADD COLUMN "Cost_Center__c"/i
    );
    expect(screen.getByTestId("sf-xml-snippet-box")).toHaveTextContent(
      "<fullName>Cost_Center__c</fullName>"
    );

    fireEvent.click(screen.getByTestId("tab-mapping-matrix"));
    const rowsBefore = screen.getAllByTestId(/^mapping-row-/).length;
    fireEvent.click(screen.getByTestId("add-mapping-btn"));
    expect(screen.getAllByTestId(/^mapping-row-/).length).toBe(rowsBefore + 1);
    fireEvent.click(screen.getByTestId("undo-mapping-btn"));
    expect(screen.getAllByTestId(/^mapping-row-/).length).toBe(rowsBefore);
    fireEvent.click(screen.getByTestId("redo-mapping-btn"));
    expect(screen.getAllByTestId(/^mapping-row-/).length).toBe(rowsBefore + 1);

    fireEvent.click(screen.getByTestId("save-mapping-btn"));
    expect(await screen.findByTestId("mapping-status-msg")).toHaveTextContent(/Saved/i);

    fireEvent.click(screen.getByTestId("tab-xray-preview"));
    const xrayTable = await screen.findByTestId("xray-table");
    expect(xrayTable).toBeInTheDocument();
    expect(screen.getByText(/Rows Evaluated: 10/i)).toBeInTheDocument();

    // 4. Open Stage 03 Pre-Flight Hygiene -> Plain-English Business Rule Compile/Apply/Remove
    fireEvent.click(screen.getByTestId("stage-pill-preflight"));
    expect(await screen.findByTestId("business-rule-panel")).toBeInTheDocument();
    fireEvent.click(screen.getByTestId("rule-preview-btn"));
    expect(await screen.findByTestId("rule-impact-preview")).toBeInTheDocument();
    expect(screen.getByTestId("rule-rows-before")).toHaveTextContent("10");
    expect(screen.getByTestId("rule-rows-excluded")).toHaveTextContent("2");
    expect(screen.getByTestId("rule-impact-preview")).toHaveTextContent("***1001");

    fireEvent.click(screen.getByTestId("rule-apply-btn"));
    expect(await screen.findByTestId("rule-status-msg")).toHaveTextContent(
      /Gate 2 SHA-256 updated/i
    );
    const activeRuleEl = await screen.findByTestId(/^active-rule-/);
    const ruleIdAttr = activeRuleEl.getAttribute("data-testid") ?? "";
    const ruleId = ruleIdAttr.replace("active-rule-", "");
    fireEvent.click(screen.getByTestId(`remove-rule-btn-${ruleId}`));
    await waitFor(() => {
      expect(screen.queryByTestId(`active-rule-${ruleId}`)).not.toBeInTheDocument();
    });
    expect(screen.getByTestId("rule-status-msg")).toHaveTextContent(/Gate 2 SHA-256 refreshed/i);
  });
});
