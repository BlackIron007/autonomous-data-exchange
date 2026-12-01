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
            source_system=str(run_row["source_name"]),
            target_system=str(run_row["target_name"]),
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
        """Render a self-contained HTML Audit Certificate with strict XSS escaping."""
        def esc(val: Any) -> str:
            return html.escape(str(val), quote=True)
        parity_badge = (
            "PASSED"
            if (cert.reconciliation and cert.reconciliation.passed)
            else ("NOT_RUN" if cert.reconciliation is None else "FAILED")
        )

        entity_rows_html = ""
        if cert.reconciliation:
            for ent in cert.reconciliation.entities:
                entity_rows_html += (
                    "<tr>"
                    f"<td>{esc(ent.source_entity)} &rarr; {esc(ent.target_entity)}</td>"
                    f"<td>{esc(ent.source_total_rows)}</td>"
                    f"<td>{esc(ent.merged_duplicates_count)}</td>"
                    f"<td>{esc(ent.quarantined_or_blocked_count)}</td>"
                    f"<td>{esc(ent.expected_target_rows)} / {esc(ent.actual_target_rows)}</td>"
                    f"<td>{esc(ent.orphaned_fk_count)}</td>"
                    f"<td>{'PASS' if ent.passed else 'FAIL'}</td>"
                    "</tr>"
                )

        hitl_rows_html = "".join(
            "<tr>"
            f"<td>{esc(d.gate.value)}</td>"
            f"<td>{esc(d.decision.value)}</td>"
            f"<td>{esc(d.approver)}</td>"
            f"<td><code>{esc(d.artifact_hash[:16])}...</code></td>"
            f"<td>{esc(d.decided_at_utc)}</td>"
            "</tr>"
            for d in cert.hitl_decisions
        )

        status_badges = " ".join(
            f"<span class='pill'>{esc(k)}: {esc(v)}</span>"
            for k, v in sorted(cert.record_status_counts.items())
        )

        return f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8" />
<title>GT-ADX Audit Certificate — {esc(cert.run_id)}</title>
<style>
  body {{ font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", sans-serif;
         margin: 2rem auto; max-width: 960px; color: #0f172a; background: #f8fafc; }}
  .card {{ background: #fff; border: 1px solid #cbd5e1; border-radius: 10px;
           padding: 1.5rem; margin-bottom: 1.25rem; }}
  h1, h2 {{ margin-top: 0; }}
  .pill {{ display: inline-block; background: #e2e8f0; border-radius: 999px;
           padding: 0.25rem 0.75rem; font-size: 0.85rem; margin-right: 0.4rem; }}
  table {{ width: 100%; border-collapse: collapse; margin-top: 0.75rem; }}
  th, td {{ border: 1px solid #cbd5e1; padding: 0.5rem 0.75rem; text-align: left; }}
  th {{ background: #f1f5f9; }}
  code {{ font-family: ui-monospace, monospace; font-size: 0.85rem; }}
</style>
</head>
<body>
  <div class="card">
    <h1>GT-ADX Migration Audit &amp; Parity Certificate</h1>
    <p><strong>Run ID:</strong> {esc(cert.run_id)} |
       <strong>State:</strong> {esc(cert.run_state.value)} |
       <strong>Parity:</strong> {esc(parity_badge)}</p>
    <p><strong>Route:</strong> {esc(cert.source_system)} &rarr; {esc(cert.target_system)}</p>
    <p><strong>Certificate SHA-256:</strong> <code>{esc(cert.certificate_sha256)}</code></p>
    <p><strong>WAL Entries:</strong> {esc(cert.wal_entries_total)}
       (Compensated: {esc(cert.wal_compensated_total)})</p>
    <div>{status_badges}</div>
  </div>
  <div class="card">
    <h2>Post-Migration Parity Reconciliation</h2>
    <table>
      <thead>
        <tr>
          <th>Entity Mapping</th><th>Source</th><th>Merged Dups</th>
          <th>Quarantined/Blocked</th><th>Expected / Actual</th><th>Orphan FKs</th><th>Status</th>
        </tr>
      </thead>
      <tbody>{entity_rows_html}</tbody>
    </table>
  </div>
  <div class="card">
    <h2>HITL Governance Approvals</h2>
    <table>
      <thead>
        <tr>
          <th>Gate</th><th>Decision</th><th>Approver</th>
          <th>Artifact SHA-256</th><th>Timestamp (UTC)</th>
        </tr>
      </thead>
      <tbody>{hitl_rows_html}</tbody>
    </table>
  </div>
</body>
</html>
"""
