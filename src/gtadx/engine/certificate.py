"""Self-contained XSS-safe HTML and SHA-256-sealed JSON Audit & Parity Certificate."""

from __future__ import annotations

import hashlib
import html
import json
from datetime import UTC, datetime
from typing import Any

from pydantic import BaseModel, Field

from gtadx.engine.reconcile import ReconciliationReport
from gtadx.engine.state import StateStore
from gtadx.hitl.gates import HITLDecision, RunState
from gtadx.hitl.ledger import HITLLedger


class AuditCertificate(BaseModel):
    """Tamper-evident Migration Audit & Parity Certificate."""

    certificate_id: str
    run_id: str
    generated_at_utc: str
    run_state: RunState
    source_system: str
    target_system: str
    reconciliation: ReconciliationReport | None = None
    hitl_decisions: list[HITLDecision] = Field(default_factory=list)
    record_status_counts: dict[str, int] = Field(default_factory=dict)
    wal_entries_total: int = 0
    wal_compensated_total: int = 0
    certificate_sha256: str = ""


class AuditCertificateGenerator:
    """Builds SHA-256-sealed JSON and XSS-escaped HTML Migration Audit Certificates."""

    def generate(
        self,
        *,
        run_id: str,
        state_store: StateStore,
        ledger: HITLLedger,
        source_label: str | None = None,
        target_label: str | None = None,
    ) -> AuditCertificate:
        run_row = state_store.conn.execute(
            "SELECT state, source_name, target_name FROM pipeline_runs WHERE run_id = ?",
            (run_id,),
        ).fetchone()
        if run_row is None:
            raise KeyError(f"Unknown run_id={run_id!r}")

        rec_dict = ledger.get_reconciliation_report(run_id)
        reconciliation = ReconciliationReport.model_validate(rec_dict) if rec_dict else None
        decisions = ledger.list_decisions(run_id)
        counts = state_store.count_record_statuses(run_id)

        wal_row = state_store.conn.execute(
            """
            SELECT
                COUNT(*) AS total_cnt,
                COALESCE(SUM(CASE WHEN status = 'COMPENSATED' THEN 1 ELSE 0 END), 0) AS comp_cnt
            FROM wal_entries
            WHERE run_id = ?
            """,
            (run_id,),
        ).fetchone()
        wal_total = int(wal_row["total_cnt"]) if wal_row else 0
        wal_comp = int(wal_row["comp_cnt"]) if wal_row else 0

        now = datetime.now(UTC).isoformat()
        cert = AuditCertificate(
            certificate_id=f"cert-{run_id}",
            run_id=run_id,
            generated_at_utc=now,
            run_state=RunState(run_row["state"]),
            source_system=source_label or str(run_row["source_name"]),
            target_system=target_label or str(run_row["target_name"]),
            reconciliation=reconciliation,
            hitl_decisions=decisions,
            record_status_counts=counts,
            wal_entries_total=wal_total,
            wal_compensated_total=wal_comp,
        )
        canonical_payload: dict[str, Any] = cert.model_dump(
            mode="json", exclude={"certificate_sha256", "generated_at_utc"}
        )
        digest = hashlib.sha256(
            json.dumps(canonical_payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
        ).hexdigest()
        cert.certificate_sha256 = digest
        return cert

    def render_html(self, cert: AuditCertificate) -> str:
        """Render a boardroom-grade Grant Thornton Bharat LLP HTML Audit Certificate."""
        def esc(val: Any) -> str:
            return html.escape(str(val), quote=True)

        parity_passed = bool(cert.reconciliation and cert.reconciliation.passed)
        paused_cnt = int(cert.record_status_counts.get("QUARANTINED", 0)) + int(
            cert.record_status_counts.get("BLOCKED_ON_PARENT", 0)
        )
        if cert.run_state == RunState.ROLLED_BACK:
            parity_badge = "TRANSFER UNDONE"
            parity_cls = "badge-coral"
        elif paused_cnt > 0 or cert.run_state == RunState.QUARANTINE_REVIEW:
            parity_badge = "REVIEW PAUSED RECORDS"
            parity_cls = "badge-amber"
        elif parity_passed:
            parity_badge = "100% VERIFIED MATCH"
            parity_cls = "badge-teal"
        elif cert.reconciliation is None:
            parity_badge = "NOT RUN"
            parity_cls = "badge-muted"
        else:
            parity_badge = "REVIEW REQUIRED"
            parity_cls = "badge-coral"

        status_labels = {
            RunState.COMPLETED: "Completed",
            RunState.QUARANTINE_REVIEW: "Paused for Review",
            RunState.ROLLED_BACK: "Transfer Undone",
            RunState.FAILED: "Failed",
            RunState.AWAITING_SCHEMA_APPROVAL: "Awaiting Field Approval",
            RunState.AWAITING_HYGIENE_APPROVAL: "Awaiting Cleanup Approval",
            RunState.AWAITING_EXECUTION_APPROVAL: "Awaiting Start Approval",
        }
        friendly_state = status_labels.get(
            cert.run_state, cert.run_state.value.replace("_", " ").title()
        )

        entity_rows_html = ""
        if cert.reconciliation and cert.reconciliation.entities:
            for ent in cert.reconciliation.entities:
                ent_badge = (
                    "<span class='badge badge-teal'>PASS</span>"
                    if ent.passed
                    else "<span class='badge badge-coral'>FAIL</span>"
                )
                entity_rows_html += (
                    "<tr>"
                    f"<td><strong>{esc(ent.source_entity)}</strong>"
                    f" &rarr; {esc(ent.target_entity)}</td>"
                    f"<td class='num'>{esc(ent.source_total_rows)}</td>"
                    f"<td class='num'>{esc(ent.merged_duplicates_count)}</td>"
                    f"<td class='num'>{esc(ent.quarantined_or_blocked_count)}</td>"
                    f"<td class='num'>{esc(ent.expected_target_rows)}"
                    f" / {esc(ent.actual_target_rows)}</td>"
                    f"<td class='num'>{esc(ent.orphaned_fk_count)}</td>"
                    f"<td>{ent_badge}</td>"
                    "</tr>"
                )
        else:
            entity_rows_html = (
                "<tr><td colspan='7' class='empty'>"
                "No entity reconciliation records captured.</td></tr>"
            )

        if cert.hitl_decisions:
            hitl_rows_html = "".join(
                "<tr>"
                f"<td>{esc(d.gate.value.replace('_', ' ').title())}</td>"
                f"<td><span class='badge badge-purple'>{esc(d.decision.value.upper())}</span></td>"
                f"<td>{esc(d.approver)}</td>"
                f"<td><code>{esc(d.artifact_hash[:16])}</code></td>"
                f"<td>{esc(d.decided_at_utc)}</td>"
                "</tr>"
                for d in cert.hitl_decisions
            )
        else:
            hitl_rows_html = (
                "<tr><td colspan='5' class='empty'>No manual approvals recorded.</td></tr>"
            )

        status_badges = " ".join(
            f"<span class='pill'>{esc(k)}: <strong>{esc(v)}</strong></span>"
            for k, v in sorted(cert.record_status_counts.items())
        ) or "<span class='pill'>No records processed</span>"

        return f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8" />
<meta name="viewport" content="width=device-width, initial-scale=1.0" />
<title>GT-ADX Migration Audit &amp; Parity Certificate — {esc(cert.run_id)}</title>
<style>
  :root {{
    --gt-plum: #2b144d;
    --gt-purple: #4f2d7f;
    --gt-canvas: #f7f6f4;
    --gt-border: #e0dcd7;
    --gt-ink: #161326;
    --gt-slate: #5c5770;
    --gt-teal: #00a4b3;
    --gt-amber: #b45309;
    --gt-coral: #ff5149;
  }}
  * {{ box-sizing: border-box; }}
  body {{
    font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif;
    margin: 0;
    padding: 0;
    color: var(--gt-ink);
    background: var(--gt-canvas);
    line-height: 1.5;
  }}
  .top-banner {{
    background: var(--gt-plum);
    color: #ffffff;
    padding: 1.5rem 2rem;
    border-bottom: 4px solid var(--gt-purple);
  }}
  .top-inner {{
    max-width: 1020px;
    margin: 0 auto;
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    justify-content: space-between;
    gap: 1rem;
  }}
  .brand {{
    display: flex;
    align-items: center;
    gap: 0.85rem;
  }}
  .brand-title {{ font-size: 1.15rem; font-weight: 700; letter-spacing: -0.01em; }}
  .brand-sub {{ font-size: 0.78rem; color: rgba(255,255,255,0.78); }}
  .container {{
    max-width: 1020px;
    margin: 1.75rem auto 2.5rem;
    padding: 0 1.25rem;
  }}
  .card {{
    background: #ffffff;
    border: 1px solid var(--gt-border);
    border-radius: 10px;
    padding: 1.5rem;
    margin-bottom: 1.25rem;
  }}
  h1, h2 {{ margin: 0 0 0.75rem; color: var(--gt-ink); font-weight: 650; }}
  h2 {{ font-size: 1rem; border-bottom: 1px solid var(--gt-border); padding-bottom: 0.5rem; }}
  .summary-grid {{
    display: grid;
    grid-template-columns: repeat(auto-fit, minmax(210px, 1fr));
    gap: 0.9rem;
    margin: 0.75rem 0 1rem;
  }}
  .metric-box {{
    background: var(--gt-canvas);
    border: 1px solid var(--gt-border);
    border-radius: 8px;
    padding: 0.85rem 1rem;
  }}
  .metric-label {{ font-size: 0.75rem; color: var(--gt-slate); font-weight: 500; }}
  .metric-value {{
    font-size: 1.05rem;
    font-weight: 650;
    color: var(--gt-ink);
    margin-top: 0.2rem;
    word-break: break-word;
  }}
  .badge {{
    display: inline-block;
    border-radius: 999px;
    padding: 0.22rem 0.7rem;
    font-size: 0.75rem;
    font-weight: 650;
    letter-spacing: 0.02em;
  }}
  .badge-teal {{ background: #e6f7f9; color: #007782; border: 1px solid rgba(0,164,179,0.45); }}
  .badge-amber {{ background: #fffbeb; color: #92400e; border: 1px solid rgba(255,194,61,0.75); }}
  .badge-coral {{ background: #fff1f0; color: #c81e1e; border: 1px solid rgba(255,81,73,0.45); }}
  .badge-purple {{
    background: #f3eff9;
    color: var(--gt-purple);
    border: 1px solid rgba(79,45,127,0.3);
  }}
  .badge-muted {{
    background: #f3f2ef;
    color: var(--gt-slate);
    border: 1px solid var(--gt-border);
  }}
  .pill {{
    display: inline-block;
    background: var(--gt-canvas);
    border: 1px solid var(--gt-border);
    border-radius: 999px;
    padding: 0.22rem 0.72rem;
    font-size: 0.78rem;
    margin: 0.2rem 0.35rem 0 0;
  }}
  table {{ width: 100%; border-collapse: collapse; margin-top: 0.5rem; font-size: 0.84rem; }}
  th, td {{ border-bottom: 1px solid var(--gt-border); padding: 0.6rem 0.75rem; text-align: left; }}
  th {{
    background: var(--gt-canvas);
    color: var(--gt-slate);
    font-weight: 600;
    font-size: 0.78rem;
    text-transform: uppercase;
    letter-spacing: 0.03em;
  }}
  .num {{ font-variant-numeric: tabular-nums; }}
  .empty {{ color: var(--gt-slate); text-align: center; padding: 1.25rem; }}
  .seal {{
    margin-top: 1rem;
    padding: 0.75rem 1rem;
    background: var(--gt-canvas);
    border-radius: 6px;
    border: 1px solid var(--gt-border);
    font-size: 0.78rem;
    color: var(--gt-slate);
    overflow-wrap: anywhere;
  }}
  .nowrap {{ white-space: nowrap; display: inline-block; }}
  code {{
    font-family: ui-monospace, SFMono-Regular, Menlo, monospace;
    font-size: 0.8rem;
    color: var(--gt-ink);
  }}
  footer {{ text-align: center; font-size: 0.76rem; color: var(--gt-slate); margin-top: 1.5rem; }}
  @media print {{
    body {{ background: #ffffff; }}
    .top-banner {{ -webkit-print-color-adjust: exact; print-color-adjust: exact; }}
    .card {{ break-inside: avoid; }}
  }}
</style>
</head>
<body>
  <header class="top-banner">
    <div class="top-inner">
      <div class="brand">
        <svg width="32" height="32" viewBox="0 0 28 28" fill="none" aria-hidden="true">
          <rect width="28" height="28" rx="6" fill="#4f2d7f" />
          <path
            d="M7 14C7 10.134 10.134 7 14 7C16.2 7 18.16 8.015 19.44 9.6"
            stroke="#00a4b3" stroke-width="2.2" stroke-linecap="round"
          />
          <path
            d="M21 14C21 17.866 17.866 21 14 21C11.8 21 9.84 19.985 8.56 18.4"
            stroke="#ffffff" stroke-width="2.2" stroke-linecap="round"
          />
          <circle cx="14" cy="14" r="2.5" fill="#00a4b3" />
        </svg>
        <div>
          <div class="brand-title">GT-ADX Migration Audit &amp; Parity Certificate</div>
          <div class="brand-sub">
            Grant Thornton Bharat LLP &bull; Enterprise Transformation Assurance
          </div>
        </div>
      </div>
      <span class="badge {parity_cls}">{esc(parity_badge)}</span>
    </div>
  </header>

  <main class="container">
    <section class="card">
      <h2>Executive Transfer Summary</h2>
      <div class="summary-grid">
        <div class="metric-box">
          <div class="metric-label">Source &rarr; Destination</div>
          <div class="metric-value">{esc(cert.source_system)} &rarr; {esc(cert.target_system)}</div>
        </div>
        <div class="metric-box">
          <div class="metric-label">Run Identifier</div>
          <div class="metric-value"><code>{esc(cert.run_id)}</code></div>
        </div>
        <div class="metric-box">
          <div class="metric-label">Final Status</div>
          <div class="metric-value">{esc(friendly_state)}</div>
        </div>
        <div class="metric-box">
          <div class="metric-label">Reversible Ledger Entries</div>
          <div class="metric-value">
            {esc(cert.wal_entries_total)} (Undone: {esc(cert.wal_compensated_total)})
          </div>
        </div>
      </div>
      <div>{status_badges}</div>
      <div class="seal">
        <strong>Verification Seal:</strong>
        <code>{esc(cert.certificate_sha256)}</code> &bull;
        <span class="nowrap">
          <strong>Generated (UTC):</strong> {esc(cert.generated_at_utc)}
        </span>
      </div>
    </section>

    <section class="card">
      <h2>Post-Transfer Accuracy &amp; Row Reconciliation</h2>
      <table>
        <thead>
          <tr>
            <th>Table Mapping</th><th class="num">Source Rows</th><th class="num">Merged Dups</th>
            <th class="num">Paused</th><th class="num">Expected / Actual</th>
            <th class="num">Orphan Links</th><th>Status</th>
          </tr>
        </thead>
        <tbody>{entity_rows_html}</tbody>
      </table>
    </section>

    <section class="card">
      <h2>Governance &amp; Operator Approval Trail</h2>
      <table>
        <thead>
          <tr>
            <th>Checkpoint</th><th>Decision</th><th>Approver</th>
            <th>Approval Ref</th><th>Timestamp (UTC)</th>
          </tr>
        </thead>
        <tbody>{hitl_rows_html}</tbody>
      </table>
    </section>

    <footer>
      Grant Thornton Bharat LLP &bull; GT-ADX Autonomous Data Exchange
      &bull; Certificate ID {esc(cert.certificate_id)}
    </footer>
  </main>
</body>
</html>
"""
