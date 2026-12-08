import { fireEvent, render, screen, waitFor } from "@testing-library/react";
import { describe, expect, it } from "vitest";
import { StudioWorkspace } from "@/components/studio/StudioWorkspace";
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

function collectVisibleTextAndAttributes(root: HTMLElement): string {
  const parts: string[] = [root.textContent ?? ""];
  const elements = root.querySelectorAll("*");
  for (const el of elements) {
    for (const attr of ["title", "placeholder", "aria-label", "alt"]) {
      const val = el.getAttribute(attr);
      if (val) parts.push(val);
    }
  }
  return parts.join("\n");
}

function assertNoBannedJargonInTextOrAttributes(root: HTMLElement, contextLabel: string) {
  const combined = collectVisibleTextAndAttributes(root);
  for (const term of BANNED_JARGON_TERMS) {
    const escaped = term.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
    const pattern =
      term.length <= 6 && /^[A-Za-z]+$/.test(term)
        ? new RegExp(`\\b${escaped}\\b`, "i")
        : new RegExp(escaped, "i");
    expect(
      pattern.test(combined),
      `Banned developer jargon "${term}" leaked into text or attribute (title/placeholder/aria-label) at ${contextLabel}`
    ).toBe(false);
  }
}

describe("GT-ADX Adversarial Jargon & Attribute Audit", () => {
  it("exposes zero banned jargon in text, tooltips, placeholders, aria-labels, Help modal, and Add Field panel", async () => {
    const transport = new MockStudioTransport();
    const { container } = render(<StudioWorkspace transport={transport} />);

    // Check Help modal
    fireEvent.click(screen.getByTestId("help-btn"));
    expect(await screen.findByTestId("help-modal")).toBeInTheDocument();
    assertNoBannedJargonInTextOrAttributes(container, "Help modal");
    fireEvent.click(screen.getByLabelText("Close help"));

    // Check Database (all 3 tabs: upload, server details, connection string) / SAP / Salesforce / API tiles on Step 1
    fireEvent.click(screen.getByTestId("source-tile-database"));
    assertNoBannedJargonInTextOrAttributes(container, "Step 1 tile database (default tab)");
    for (const dbTab of ["upload", "server", "uri"] as const) {
      fireEvent.click(screen.getByTestId(`source-db-tab-${dbTab}`));
      assertNoBannedJargonInTextOrAttributes(container, `Step 1 database tab ${dbTab}`);
    }
    for (const tile of ["salesforce", "sap", "api"] as const) {
      fireEvent.click(screen.getByTestId(`source-tile-${tile}`));
      assertNoBannedJargonInTextOrAttributes(container, `Step 1 tile ${tile}`);
    }

    // Upload CSV & connect to advance to Step 2
    fireEvent.click(screen.getByTestId("source-tile-file"));
    const csvFile = new File(["ID,DEPT_CODE,DEPT_NAME\n1,FIN,Finance\n"], "company.csv", {
      type: "text/csv",
    });
    fireEvent.change(screen.getByTestId("source-file-input"), {
      target: { files: [csvFile] },
    });
    await screen.findByTestId("source-connected-banner");
    await screen.findByTestId("target-connected-banner");
    await screen.findByTestId("choose-data-card");
    fireEvent.click(screen.getByTestId("continue-to-match-btn"));

    // Step 2: check Add Field panel (technical details collapsed) & Relationships tab badge
    await screen.findByTestId("entity-switcher");
    fireEvent.click(screen.getByTestId("open-add-field-btn"));
    expect(await screen.findByTestId("add-field-panel")).toBeInTheDocument();
    assertNoBannedJargonInTextOrAttributes(container, "Step 2 Add Field panel");

    fireEvent.click(screen.getByTestId("tab-relationships"));
    await waitFor(() => {
      expect(screen.getByTestId("relationships-panel")).toBeInTheDocument();
    });
    assertNoBannedJargonInTextOrAttributes(container, "Step 2 Relationships tab + badge");
  });
});
