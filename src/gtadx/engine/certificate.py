"""Executive Grant Thornton Bharat LLP Data Transfer Assurance Report (JSON, HTML & A4 PDF)."""

from __future__ import annotations

import hashlib
import html
import io
import json
from datetime import UTC, datetime
from typing import Any

from pydantic import BaseModel, Field
from reportlab.lib import colors
from reportlab.lib.pagesizes import A4
from reportlab.lib.styles import ParagraphStyle
from reportlab.lib.units import mm
from reportlab.pdfgen import canvas as pdf_canvas
from reportlab.platypus import KeepTogether, Paragraph, SimpleDocTemplate, Spacer, Table, TableStyle

from gtadx.engine import numeric
from gtadx.engine.reconcile import EntityReconciliation, ReconciliationReport
from gtadx.engine.state import StateStore
from gtadx.hitl.gates import GateName, HITLDecision, RunState
from gtadx.hitl.ledger import HITLLedger

_GATE_LABELS: dict[GateName, str] = {
    GateName.SCHEMA_APPROVAL: "Field Mapping Review",
    GateName.HYGIENE_APPROVAL: "Cleanup & Duplicate Review",
    GateName.EXECUTION_APPROVAL: "Transfer Start Approval",
    GateName.QUARANTINE_RESOLUTION: "Exception Fix Approval",
}


class AuditCertificate(BaseModel):
    """Tamper-evident Migration Audit & Parity Certificate."""

    certificate_id: str
    run_id: str
    generated_at_utc: str
    run_state: RunState
    source_system: str
    target_system: str
    reconciliation: ReconciliationReport | None = None
    undo_started: bool = False
    hitl_decisions: list[HITLDecision] = Field(default_factory=list)
    record_status_counts: dict[str, int] = Field(default_factory=dict)
    wal_entries_total: int = 0
    wal_compensated_total: int = 0
    certificate_sha256: str = ""

    @property
    def current_report(self) -> ReconciliationReport | None:
        """Also guard renderers receiving an older serialized certificate."""
        if (
            self.undo_started or self.wal_compensated_total
            or self.record_status_counts.get("COMPENSATED")
            or self.run_state in (RunState.ROLLING_BACK, RunState.ROLLED_BACK)
        ):
            return None
        report = self.reconciliation
        if report and report.numeric_evidence_version != numeric.EVIDENCE_VERSION:
            sources = {
                e.source_entity for e in report.entities
                if e.source_numeric_sums or e.target_numeric_sums
            }
            if sources:
                # A serialized historical certificate retains its original body and seal.
                projected = report.model_dump(mode="json")
                numeric.withhold(projected, sources, numeric.HISTORICAL)
                report = ReconciliationReport.model_validate(projected)
        if report and report.execution_status is None and (
            len({e.target_entity for e in report.entities}) != len(report.entities)
        ):
            return report.model_copy(update={"execution_status": "INCOMPLETE", "passed": False})
        return report


def _format_utc_timestamp(raw_ts: str) -> str:
    """Format an ISO-8601 timestamp into concise executive form (e.g. '13 Dec 2026 · 07:11 UTC')."""
    text = (raw_ts or "").strip()
    if not text:
        return "—"
    try:
        parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
        parsed = parsed.replace(tzinfo=UTC) if parsed.tzinfo is None else parsed.astimezone(UTC)
        return parsed.strftime("%d %b %Y · %H:%M UTC")
    except ValueError:
        return text[:19]


def _amount_lines(entities: list[EntityReconciliation]) -> list[str]:
    """Use the sealed strings verbatim in both paginated formats."""
    lines = []
    for entity in entities:
        for issue in entity.check_issues:
            if issue.kind != "financial":
                lines.append(f"{entity.source_entity} to {entity.target_entity} / {issue.message}")
        if entity.numeric_reason:
            lines.append(
                f"{entity.source_entity} to {entity.target_entity} / {entity.numeric_reason}"
            )
        for field, expected in entity.source_numeric_sums.items():
            if field in entity.target_numeric_sums:
                observed = entity.target_numeric_sums[field]
                lines.extend([
                    f"{entity.source_entity} to {entity.target_entity} / Unitless total {field}",
                    f"Expected {expected} / Observed {observed}",
                ])
        for check in entity.financial_checks:
            unit = (
                f"Currency field {check.currency_field}" if check.currency_field
                else f"Fixed currency assumption {check.fixed_currency}"
            )
            covered = check.observed_count if check.observed_count is not None else "N/A"
            wrong = check.mismatch_count if check.mismatch_count is not None else "N/A"
            lines.extend([
                f"{entity.source_entity} to {entity.target_entity} / {check.amount_field}"
                f" / {check.verification_status}",
                f"{unit} / Precision {check.precision} / Scale {check.scale}",
                f"Observed pairs {covered} of {check.expected_count} / Mismatches {wrong}",
                *check.reasons,
            ])
            for bucket in check.buckets:
                observed = (
                    f"{bucket.observed_sum} ({bucket.observed_count} rows)"
                    if bucket.observed_sum is not None else "N/A"
                )
                lines.append(
                    f"{bucket.currency} / Expected {bucket.expected_sum} "
                    f"({bucket.expected_count} rows) / Observed {observed}"
                )
    return lines


def _derive_report_summary(cert: AuditCertificate) -> dict[str, Any]:
    report = cert.current_report
    unavailable = bool(report and (
        report.verification_status == "UNAVAILABLE"
        or any(e.actual_target_rows is None for e in report.entities)
    ))
    parity_passed = bool(
        report and report.passed and report.verification_status == "VERIFIED" and not unavailable
        and report.execution_status in (None, "COMPLETE") and cert.run_state == RunState.COMPLETED
    )
    paused_cnt = int(cert.record_status_counts.get("QUARANTINED", 0)) + int(
        cert.record_status_counts.get("BLOCKED_ON_PARENT", 0)
    )
    if cert.run_state == RunState.ROLLED_BACK:
        status_label = "Transfer Undone"
        fg, bg, border = "#475569", "#f1f5f9", "#cbd5e1"
    elif cert.undo_started or cert.run_state == RunState.ROLLING_BACK:
        status_label = "Undo Requires Review"
        fg, bg, border = "#92400e", "#fffbeb", "#fcd34d"
    elif paused_cnt > 0 or cert.run_state == RunState.QUARANTINE_REVIEW:
        status_label = "Paused"
        fg, bg, border = "#92400e", "#fffbeb", "#fcd34d"
    elif report and report.execution_status == "INCOMPLETE":
        status_label = "Transfer Incomplete"
        fg, bg, border = "#c81e1e", "#fff1f0", "#fca5a5"
    elif report and report.verification_status == "UNAVAILABLE":
        status_label = "Verification Unavailable"
        fg, bg, border = "#92400e", "#fffbeb", "#fcd34d"
    elif parity_passed:
        status_label = "Verified — 100% Match"
        fg, bg, border = "#007782", "#e6f7f9", "#80d1d9"
    elif cert.current_report is None and cert.run_state != RunState.FAILED:
        status_label = "Pending"
        fg, bg, border = "#5c5770", "#f3f2ef", "#e0dcd7"
    else:
        status_label = "Review Required"
        fg, bg, border = "#c81e1e", "#fff1f0", "#fca5a5"

    entities = cert.current_report.entities if cert.current_report else []
    if cert.run_state == RunState.ROLLED_BACK:
        transferred = 0
        match_rate = "0%"
    else:
        transferred = int(cert.record_status_counts.get("SUCCEEDED", 0))
        if unavailable or (report and not parity_passed):
            match_rate = "N/A"
        elif parity_passed and paused_cnt == 0:
            match_rate = "100%"
        elif entities:
            exp_sum = sum(e.expected_target_rows for e in entities)
            act_sum = sum(
                e.actual_target_rows for e in entities if e.actual_target_rows is not None
            )
            pct = 100 if exp_sum == 0 and paused_cnt == 0 else (
                round((act_sum / max(1, exp_sum)) * 100) if exp_sum > 0 else 0
            )
            match_rate = f"{min(100, max(0, pct))}%"
        else:
            match_rate = "—"

    dups_merged = sum(e.merged_duplicates_count for e in entities)
    return {
        "status_label": status_label,
        "status_fg": fg,
        "status_bg": bg,
        "status_border": border,
        "transfer_label": "Writes Acknowledged" if unavailable else "Records Transferred",
        "transferred": transferred,
        "tables_count": len(entities),
        "duplicates_merged": dups_merged,
        "exceptions": paused_cnt,
        "match_rate": match_rate,
        "formatted_generated": _format_utc_timestamp(cert.generated_at_utc),
    }


class _AssurancePdfCanvas(pdf_canvas.Canvas):
    """Canvas adding the top Deep Plum accent rule and footer with Page X of Y on every page."""

    def __init__(self, *args: Any, cert_id: str, seal: str, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self._saved_page_states: list[dict[str, Any]] = []
        self._cert_id = cert_id
        self._seal = seal

    def showPage(self) -> None:  # noqa: N802
        self._saved_page_states.append(dict(self.__dict__))
        self._startPage()

    def save(self) -> None:
        total_pages = len(self._saved_page_states)
        for idx, state in enumerate(self._saved_page_states, start=1):
            self.__dict__.update(state)
            self._draw_chrome(idx, total_pages)
            super().showPage()
        super().save()

    def _draw_chrome(self, page_num: int, total_pages: int) -> None:
        width, height = A4
        self.saveState()
        # 4pt Deep Plum top accent bar
        self.setFillColor(colors.HexColor("#2b144d"))
        self.rect(0, height - 4, width, 4, stroke=0, fill=1)

        # Clean horizontal footer hairline
        margin = 18 * mm
        self.setStrokeColor(colors.HexColor("#e5e1dc"))
        self.setLineWidth(0.6)
        self.line(margin, 15 * mm, width - margin, 15 * mm)

        self.setFillColor(colors.HexColor("#5c5770"))
        self.setFont("Helvetica", 7.5)
        self.drawString(margin, 10.5 * mm, f"Certificate ID: {self._cert_id}")
        self.setFont("Courier", 7.2)
        self.drawCentredString(width / 2.0, 10.5 * mm, f"Verification Seal: {self._seal[:28]}...")
        self.setFont("Helvetica", 7.5)
        self.drawRightString(width - margin, 10.5 * mm, f"Page {page_num} of {total_pages}")
        self.restoreState()


class AuditCertificateGenerator:
    """Builds SHA-256-sealed JSON, editorial HTML, and ReportLab A4 PDF Assurance Reports."""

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

        current = state_store.reconciliation_current(run_id)
        rec_dict = ledger.current_verification(run_id) if current else None
        reconciliation = ReconciliationReport.model_validate(rec_dict) if rec_dict else None
        decisions = ledger.list_decisions(run_id)
        counts = state_store.count_record_statuses(run_id)

        wal_total = state_store.conn.execute(
            "SELECT COUNT(*) FROM wal_entries WHERE run_id=?", (run_id,),
        ).fetchone()[0]
        wal_comp = sum(1 for _ in state_store.verified_compensations(run_id))
        state = state_store.get_run_state(run_id) or RunState.FAILED
        if state_store.undo_blocker(run_id):
            # A pre-Undo reconciliation cannot attest to the current destination.
            reconciliation = None
            state = RunState.FAILED

        now = datetime.now(UTC).isoformat()
        cert = AuditCertificate(
            certificate_id=f"cert-{run_id}",
            run_id=run_id,
            generated_at_utc=now,
            run_state=state,
            source_system=source_label or str(run_row["source_name"]),
            target_system=target_label or str(run_row["target_name"]),
            reconciliation=reconciliation,
            undo_started=not current,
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
        """Render a crisp white A4 editorial HTML Data Transfer Assurance Report."""

        def esc(val: Any) -> str:
            return html.escape(str(val), quote=True)

        summary = _derive_report_summary(cert)
        entities = cert.current_report.entities if cert.current_report else []

        if entities:
            entity_rows_html = "".join(
                "<tr>"
                f"<td class='col-main'><strong>{esc(ent.source_entity)}</strong>"
                + (
                    f" <span class='muted'>&rarr; {esc(ent.target_entity)}</span>"
                    if ent.target_entity != ent.source_entity
                    else ""
                )
                + "</td>"
                f"<td class='num'>{esc(f'{ent.source_total_rows:,}')}</td>"
                f"<td class='num'>{esc(f'{ent.merged_duplicates_count:,}')}</td>"
                f"<td class='num'>{esc(f'{ent.quarantined_or_blocked_count:,}')}</td>"
                f"<td class='num'>{esc(ent.observed_count)}</td>"
                "<td>"
                + (
                    "<span class='row-status ok'>Matched</span>"
                    if ent.passed
                    else "<span class='row-status warn'>Review</span>"
                )
                + "</td>"
                "</tr>"
                for ent in entities
            )
        else:
            entity_rows_html = (
                "<tr><td colspan='6' class='empty'>"
                "No table reconciliation metrics captured for this run.</td></tr>"
            )

        if cert.hitl_decisions:
            hitl_rows_html = "".join(
                "<tr>"
                f"<td class='col-main'>{esc(_GATE_LABELS.get(d.gate, d.gate.value))}</td>"
                f"<td><span class='decision'>{esc(d.decision.value.title())}</span></td>"
                f"<td>{esc(d.approver)}</td>"
                f"<td class='mono'>{esc(d.artifact_hash[:12])}</td>"
                f"<td class='muted nowrap'>{esc(_format_utc_timestamp(d.decided_at_utc))}</td>"
                "</tr>"
                for d in cert.hitl_decisions
            )
        else:
            hitl_rows_html = (
                "<tr><td colspan='5' class='empty'>No manual approvals recorded.</td></tr>"
            )

        amounts = _amount_lines(entities)
        financial_html = ""
        if amounts:
            financial_html = (
                '<section style="overflow-wrap:anywhere;break-inside:auto">'
                '<h2 class="section-heading">Amount verification</h2>'
                + "".join(f"<div>{esc(line)}</div>" for line in amounts)
                + "</section>"
            )

        return f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8" />
<meta name="viewport" content="width=device-width, initial-scale=1.0" />
<title>Data Transfer Assurance Report — {esc(cert.run_id)}</title>
<style>
  :root {{
    --gt-plum: #2b144d;
    --gt-purple: #4f2d7f;
    --gt-ink: #161326;
    --gt-slate: #5c5770;
    --gt-rule: #e6e2dc;
    --gt-teal: #00a4b3;
  }}
  * {{ box-sizing: border-box; }}
  body {{
    font-family:
      -apple-system, BlinkMacSystemFont, "Segoe UI",
      Roboto, "Helvetica Neue", sans-serif;
    margin: 0;
    padding: 0;
    color: var(--gt-ink);
    background: #ffffff;
    line-height: 1.5;
    -webkit-font-smoothing: antialiased;
  }}
  .top-rule {{
    height: 4px;
    background: var(--gt-plum);
    width: 100%;
  }}
  .sheet {{
    max-width: 820px;
    margin: 0 auto;
    padding: 2.25rem 2.5rem 2rem;
    background: #ffffff;
  }}
  .letterhead {{
    display: flex;
    align-items: flex-start;
    justify-content: space-between;
    gap: 1.5rem;
    padding-bottom: 1.25rem;
    border-bottom: 1px solid var(--gt-rule);
  }}
  .brand-row {{
    display: flex;
    align-items: center;
    gap: 0.75rem;
  }}
  .firm-name {{
    font-size: 0.72rem;
    font-weight: 700;
    letter-spacing: 0.08em;
    text-transform: uppercase;
    color: var(--gt-purple);
  }}
  .report-title {{
    font-size: 1.45rem;
    font-weight: 700;
    color: var(--gt-plum);
    letter-spacing: -0.02em;
    margin: 0.1rem 0 0;
  }}
  .letterhead-meta {{
    text-align: right;
    flex-shrink: 0;
  }}
  .status-pill {{
    display: inline-block;
    border-radius: 999px;
    padding: 0.28rem 0.85rem;
    font-size: 0.76rem;
    font-weight: 600;
    color: {summary["status_fg"]};
    background: {summary["status_bg"]};
    border: 1px solid {summary["status_border"]};
    white-space: nowrap;
  }}
  .report-date {{
    margin-top: 0.45rem;
    font-size: 0.75rem;
    color: var(--gt-slate);
    white-space: nowrap;
  }}
  .route-line {{
    margin: 1rem 0 1.4rem;
    font-size: 0.85rem;
    color: var(--gt-slate);
    display: flex;
    flex-wrap: wrap;
    justify-content: space-between;
    gap: 0.75rem;
  }}
  .route-line strong {{
    color: var(--gt-ink);
    font-weight: 600;
  }}
  .kpi-strip {{
    display: grid;
    grid-template-columns: repeat(5, minmax(0, 1fr));
    border-top: 1px solid var(--gt-rule);
    border-bottom: 1px solid var(--gt-rule);
    padding: 1rem 0;
    margin-bottom: 2rem;
    gap: 0.75rem;
  }}
  .kpi {{
    padding-right: 0.75rem;
    border-right: 1px solid var(--gt-rule);
  }}
  .kpi:last-child {{
    border-right: none;
    padding-right: 0;
  }}
  .kpi-label {{
    font-size: 0.7rem;
    text-transform: uppercase;
    letter-spacing: 0.05em;
    color: var(--gt-slate);
    font-weight: 600;
  }}
  .kpi-val {{
    font-size: 1.35rem;
    font-weight: 700;
    color: var(--gt-plum);
    font-variant-numeric: tabular-nums;
    margin-top: 0.2rem;
  }}
  .section-heading {{
    font-size: 0.88rem;
    font-weight: 700;
    color: var(--gt-plum);
    letter-spacing: 0.01em;
    margin: 0 0 0.65rem;
  }}
  section {{
    margin-bottom: 1.9rem;
  }}
  table {{
    width: 100%;
    border-collapse: collapse;
    font-size: 0.83rem;
  }}
  th {{
    border-top: 1px solid var(--gt-rule);
    border-bottom: 1px solid var(--gt-plum);
    padding: 0.55rem 0.6rem;
    text-align: left;
    font-size: 0.7rem;
    font-weight: 700;
    color: var(--gt-slate);
    text-transform: uppercase;
    letter-spacing: 0.05em;
  }}
  td {{
    border-bottom: 1px solid var(--gt-rule);
    padding: 0.6rem 0.6rem;
    color: var(--gt-ink);
  }}
  th.num, td.num {{
    text-align: right;
    font-variant-numeric: tabular-nums;
  }}
  .col-main {{ font-weight: 500; }}
  .muted {{ color: var(--gt-slate); font-weight: 400; }}
  .mono {{
    font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace;
    font-size: 0.78rem;
    color: var(--gt-slate);
  }}
  .row-status {{
    font-size: 0.74rem;
    font-weight: 600;
  }}
  .row-status.ok {{ color: #007782; }}
  .row-status.warn {{ color: #c81e1e; }}
  .decision {{
    font-size: 0.76rem;
    font-weight: 600;
    color: var(--gt-purple);
  }}
  .empty {{
    text-align: center;
    color: var(--gt-slate);
    padding: 1rem;
  }}
  .nowrap {{ white-space: nowrap; }}
  .doc-footer {{
    margin-top: 2rem;
    padding-top: 0.85rem;
    border-top: 1px solid var(--gt-rule);
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    justify-content: space-between;
    gap: 0.75rem;
    font-size: 0.72rem;
    color: var(--gt-slate);
  }}
  @media (max-width: 640px) {{
    .sheet {{ padding: 1.25rem; }}
    .kpi-strip {{ grid-template-columns: repeat(2, minmax(0, 1fr)); }}
    .kpi {{ border-right: none; }}
  }}
  @media print {{
    body {{ background: #ffffff; }}
    .top-rule {{ -webkit-print-color-adjust: exact; print-color-adjust: exact; }}
    section {{ break-inside: avoid; }}
  }}
</style>
</head>
<body>
  <div class="top-rule"></div>
  <main class="sheet">
    <header class="letterhead">
      <div class="brand-row">
        <svg width="32" height="32" viewBox="0 0 28 28" fill="none" aria-hidden="true">
          <rect width="28" height="28" rx="6" fill="#2b144d" />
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
          <div class="firm-name">Grant Thornton Bharat LLP &bull; GT-ADX Assurance</div>
          <h1 class="report-title">Data Transfer Assurance Report</h1>
        </div>
      </div>
      <div class="letterhead-meta">
        <span class="status-pill">{esc(summary["status_label"])}</span>
        <div class="report-date">{esc(summary["formatted_generated"])}</div>
      </div>
    </header>

    <div class="route-line">
      <div>
        <strong>{esc(cert.source_system)}</strong> &rarr; <strong>{esc(cert.target_system)}</strong>
      </div>
      <div>Run Reference: <span class="mono">{esc(cert.run_id)}</span></div>
    </div>

    <div class="kpi-strip">
      <div class="kpi">
        <div class="kpi-label">{esc(summary["transfer_label"])}</div>
        <div class="kpi-val">{esc(f'{summary["transferred"]:,}')}</div>
      </div>
      <div class="kpi">
        <div class="kpi-label">Tables</div>
        <div class="kpi-val">{esc(f'{summary["tables_count"]:,}')}</div>
      </div>
      <div class="kpi">
        <div class="kpi-label">Duplicates Merged</div>
        <div class="kpi-val">{esc(f'{summary["duplicates_merged"]:,}')}</div>
      </div>
      <div class="kpi">
        <div class="kpi-label">Exceptions</div>
        <div class="kpi-val">{esc(f'{summary["exceptions"]:,}')}</div>
      </div>
      <div class="kpi">
        <div class="kpi-label">Match Rate</div>
        <div class="kpi-val">{esc(summary["match_rate"])}</div>
      </div>
    </div>

    <section>
      <h2 class="section-heading">1. Table Reconciliation</h2>
      <table>
        <thead>
          <tr>
            <th>Table</th>
            <th class="num">Source</th>
            <th class="num">Merged</th>
            <th class="num">Exceptions</th>
            <th class="num">Delivered</th>
            <th>Status</th>
          </tr>
        </thead>
        <tbody>{entity_rows_html}</tbody>
      </table>
    </section>

    {financial_html}
    <section>
      <h2 class="section-heading">2. Governance Sign-Off Trail</h2>
      <table>
        <thead>
          <tr>
            <th>Checkpoint</th>
            <th>Decision</th>
            <th>Approver</th>
            <th>Reference</th>
            <th>Timestamp</th>
          </tr>
        </thead>
        <tbody>{hitl_rows_html}</tbody>
      </table>
    </section>

    <footer class="doc-footer">
      <div>Certificate ID: {esc(cert.certificate_id)}</div>
      <div>Verification Seal: <span class="mono">{esc(cert.certificate_sha256)}</span></div>
      {"" if amounts else "<div>Page 1 of 1</div>"}
    </footer>
  </main>
</body>
</html>
"""

    def render_pdf(self, cert: AuditCertificate) -> bytes:
        """Render an executive Grant Thornton Bharat LLP A4 PDF Data Transfer Assurance Report."""
        summary = _derive_report_summary(cert)
        buf = io.BytesIO()
        margin = 18 * mm
        doc = SimpleDocTemplate(
            buf,
            pagesize=A4,
            leftMargin=margin,
            rightMargin=margin,
            topMargin=18 * mm,
            bottomMargin=22 * mm,
            title=f"GT-ADX Data Transfer Assurance Report - {cert.run_id}",
            author="Grant Thornton Bharat LLP",
        )

        plum = colors.HexColor("#2b144d")
        purple = colors.HexColor("#4f2d7f")
        ink = colors.HexColor("#161326")
        slate = colors.HexColor("#5c5770")
        rule = colors.HexColor("#e5e1dc")

        firm_style = ParagraphStyle(
            "GTFirm",
            fontName="Helvetica-Bold",
            fontSize=8,
            leading=10,
            textColor=purple,
            spaceAfter=2,
        )
        title_style = ParagraphStyle(
            "GTTitle",
            fontName="Helvetica-Bold",
            fontSize=17,
            leading=21,
            textColor=plum,
        )
        status_style = ParagraphStyle(
            "GTStatus",
            fontName="Helvetica-Bold",
            fontSize=9,
            leading=12,
            alignment=2,
            textColor=colors.HexColor(summary["status_fg"]),
        )
        date_style = ParagraphStyle(
            "GTDate",
            fontName="Helvetica",
            fontSize=8.5,
            leading=11,
            alignment=2,
            textColor=slate,
        )
        meta_style = ParagraphStyle(
            "GTMeta",
            fontName="Helvetica",
            fontSize=9.5,
            leading=13,
            textColor=slate,
            wordWrap="CJK",
        )
        h2_style = ParagraphStyle(
            "GTH2",
            fontName="Helvetica-Bold",
            fontSize=10.5,
            leading=14,
            textColor=plum,
            spaceBefore=6,
            spaceAfter=6,
        )
        cell_style = ParagraphStyle(
            "GTCell",
            fontName="Helvetica",
            fontSize=8.5,
            leading=11,
            textColor=ink,
            wordWrap="CJK",
        )
        footnote_style = ParagraphStyle(
            "GTFootnote",
            fontName="Helvetica",
            fontSize=8,
            leading=11,
            textColor=slate,
            spaceBefore=6,
        )
        kpi_label_style = ParagraphStyle(
            "GTKpiLbl",
            fontName="Helvetica-Bold",
            fontSize=7,
            leading=9,
            textColor=slate,
        )
        kpi_val_style = ParagraphStyle(
            "GTKpiVal",
            fontName="Helvetica-Bold",
            fontSize=14,
            leading=17,
            textColor=plum,
        )

        def p_esc(val: Any) -> str:
            return html.escape(str(val), quote=False)

        content_width = A4[0] - (2 * margin)
        story: list[Any] = []

        # Letterhead table
        header_tbl = Table(
            [
                [
                    [
                        Paragraph("GRANT THORNTON BHARAT LLP | GT-ADX ASSURANCE", firm_style),
                        Paragraph("Data Transfer Assurance Report", title_style),
                    ],
                    [
                        Paragraph(p_esc(summary["status_label"]), status_style),
                        Paragraph(p_esc(summary["formatted_generated"]), date_style),
                    ],
                ]
            ],
            colWidths=[content_width * 0.65, content_width * 0.35],
        )
        header_tbl.setStyle(
            TableStyle(
                [
                    ("VALIGN", (0, 0), (-1, -1), "TOP"),
                    ("LEFTPADDING", (0, 0), (-1, -1), 0),
                    ("RIGHTPADDING", (0, 0), (-1, -1), 0),
                    ("BOTTOMPADDING", (0, 0), (-1, -1), 8),
                    ("LINEBELOW", (0, 0), (-1, 0), 0.75, rule),
                ]
            )
        )
        story.append(header_tbl)
        story.append(Spacer(1, 8))

        route_tbl = Table(
            [
                [
                    Paragraph(
                        f"<b>{p_esc(cert.source_system)}</b> to "
                        f"<b>{p_esc(cert.target_system)}</b>",
                        meta_style,
                    ),
                    Paragraph(
                        f"<para align='right'>Run Reference:\u00a0{p_esc(cert.run_id)}</para>",
                        meta_style,
                    ),
                ]
            ],
            colWidths=[content_width * 0.54, content_width * 0.46],
        )
        route_tbl.setStyle(
            TableStyle(
                [
                    ("LEFTPADDING", (0, 0), (-1, -1), 0),
                    ("RIGHTPADDING", (0, 0), (-1, -1), 0),
                    ("TOPPADDING", (0, 0), (-1, -1), 2),
                    ("BOTTOMPADDING", (0, 0), (-1, -1), 8),
                ]
            )
        )
        story.append(route_tbl)

        # 5-Metric KPI strip
        kpis = [
            (summary["transfer_label"].upper(), f"{summary['transferred']:,}"),
            ("TABLES", f"{summary['tables_count']:,}"),
            ("DUPLICATES MERGED", f"{summary['duplicates_merged']:,}"),
            ("EXCEPTIONS", f"{summary['exceptions']:,}"),
            ("MATCH RATE", str(summary["match_rate"])),
        ]
        kpi_cells = [
            [
                Paragraph(lbl, kpi_label_style),
                Paragraph(p_esc(val), kpi_val_style),
            ]
            for lbl, val in kpis
        ]
        kpi_tbl = Table([kpi_cells], colWidths=[content_width / 5.0] * 5)
        kpi_tbl.setStyle(
            TableStyle(
                [
                    ("LINEABOVE", (0, 0), (-1, 0), 0.75, rule),
                    ("LINEBELOW", (0, 0), (-1, 0), 0.75, rule),
                    ("LINEAFTER", (0, 0), (-2, 0), 0.5, rule),
                    ("TOPPADDING", (0, 0), (-1, -1), 8),
                    ("BOTTOMPADDING", (0, 0), (-1, -1), 8),
                    ("LEFTPADDING", (0, 0), (-1, -1), 6),
                    ("RIGHTPADDING", (0, 0), (-1, -1), 6),
                ]
            )
        )
        story.append(kpi_tbl)
        story.append(Spacer(1, 14))

        # Section 1: Table Reconciliation
        story.append(Paragraph("1. Table Reconciliation", h2_style))
        rec_rows: list[list[Any]] = [
            ["Table", "Source", "Merged", "Exceptions", "Delivered", "Status"]
        ]
        entities = cert.current_report.entities if cert.current_report else []
        active_entities = [
            ent
            for ent in entities
            if (
                ent.source_total_rows > 0
                or ent.merged_duplicates_count > 0
                or ent.quarantined_or_blocked_count > 0
                or ent.actual_target_rows is None or ent.actual_target_rows > 0
                or not ent.passed
            )
        ]
        empty_verified_count = len(entities) - len(active_entities)
        if active_entities:
            for ent in active_entities:
                tbl_label = (
                    f"{ent.source_entity} -> {ent.target_entity}"
                    if ent.target_entity != ent.source_entity
                    else ent.source_entity
                )
                rec_rows.append(
                    [
                        Paragraph(f"<b>{p_esc(tbl_label)}</b>", cell_style),
                        f"{ent.source_total_rows:,}",
                        f"{ent.merged_duplicates_count:,}",
                        f"{ent.quarantined_or_blocked_count:,}",
                        ent.observed_count,
                        "Matched" if ent.passed else "Review",
                    ]
                )
        elif entities:
            rec_rows.append(
                [
                    f"All {len(entities)} selected tables contained 0 source records "
                    "(verified empty).",
                    "",
                    "",
                    "",
                    "",
                    "Matched",
                ]
            )
        else:
            rec_rows.append(["No table reconciliation metrics recorded.", "", "", "", "", ""])

        rec_tbl = Table(
            rec_rows,
            colWidths=[
                content_width * 0.36,
                content_width * 0.13,
                content_width * 0.12,
                content_width * 0.14,
                content_width * 0.13,
                content_width * 0.12,
            ],
            repeatRows=1,
        )
        rec_tbl.setStyle(
            TableStyle(
                [
                    ("FONTNAME", (0, 0), (-1, 0), "Helvetica-Bold"),
                    ("FONTSIZE", (0, 0), (-1, 0), 7.5),
                    ("TEXTCOLOR", (0, 0), (-1, 0), slate),
                    ("FONTNAME", (0, 1), (-1, -1), "Helvetica"),
                    ("FONTSIZE", (0, 1), (-1, -1), 8.5),
                    ("TEXTCOLOR", (0, 1), (-1, -1), ink),
                    ("ALIGN", (1, 0), (4, -1), "RIGHT"),
                    ("LINEABOVE", (0, 0), (-1, 0), 0.75, rule),
                    ("LINEBELOW", (0, 0), (-1, 0), 1.0, plum),
                    ("LINEBELOW", (0, 1), (-1, -1), 0.5, rule),
                    ("TOPPADDING", (0, 0), (-1, -1), 6),
                    ("BOTTOMPADDING", (0, 0), (-1, -1), 6),
                    ("LEFTPADDING", (0, 0), (-1, -1), 4),
                    ("RIGHTPADDING", (0, 0), (-1, -1), 4),
                ]
            )
        )
        story.append(rec_tbl)
        if active_entities and empty_verified_count > 0:
            plural = "" if empty_verified_count == 1 else "s"
            story.append(
                Paragraph(
                    f"{empty_verified_count} additional selected table{plural} "
                    "contained 0 source records (verified empty).",
                    footnote_style,
                )
            )
        story.append(Spacer(1, 14))

        if amounts := _amount_lines(entities):
            story.append(Paragraph("Amount verification", h2_style))
            for line in amounts:
                story.append(Paragraph(p_esc(line), cell_style))
            story.append(Spacer(1, 14))

        # Section 2: Governance Sign-Off Trail (keep heading attached to its table)
        gov_rows: list[list[Any]] = [
            ["Checkpoint", "Decision", "Approver", "Reference", "Timestamp"]
        ]
        if cert.hitl_decisions:
            for d in cert.hitl_decisions:
                gov_rows.append(
                    [
                        Paragraph(p_esc(_GATE_LABELS.get(d.gate, d.gate.value)), cell_style),
                        Paragraph(p_esc(d.decision.value.title()), cell_style),
                        Paragraph(p_esc(d.approver), cell_style),
                        Paragraph(p_esc(d.artifact_hash[:12]), cell_style),
                        Paragraph(p_esc(_format_utc_timestamp(d.decided_at_utc)), cell_style),
                    ]
                )
        else:
            gov_rows.append(["No manual approvals recorded.", "", "", "", ""])

        gov_tbl = Table(
            gov_rows,
            colWidths=[
                content_width * 0.27,
                content_width * 0.14,
                content_width * 0.21,
                content_width * 0.15,
                content_width * 0.23,
            ],
            repeatRows=1,
        )
        gov_tbl.setStyle(
            TableStyle(
                [
                    ("FONTNAME", (0, 0), (-1, 0), "Helvetica-Bold"),
                    ("FONTSIZE", (0, 0), (-1, 0), 7.5),
                    ("TEXTCOLOR", (0, 0), (-1, 0), slate),
                    ("FONTNAME", (0, 1), (-1, -1), "Helvetica"),
                    ("FONTSIZE", (0, 1), (-1, -1), 8.5),
                    ("TEXTCOLOR", (0, 1), (-1, -1), ink),
                    ("LINEABOVE", (0, 0), (-1, 0), 0.75, rule),
                    ("LINEBELOW", (0, 0), (-1, 0), 1.0, plum),
                    ("LINEBELOW", (0, 1), (-1, -1), 0.5, rule),
                    ("TOPPADDING", (0, 0), (-1, -1), 6),
                    ("BOTTOMPADDING", (0, 0), (-1, -1), 6),
                    ("LEFTPADDING", (0, 0), (-1, -1), 4),
                    ("RIGHTPADDING", (0, 0), (-1, -1), 4),
                ]
            )
        )
        story.append(KeepTogether([Paragraph("2. Governance Sign-Off Trail", h2_style), gov_tbl]))

        doc.build(
            story,
            canvasmaker=lambda *args, **kwargs: _AssurancePdfCanvas(
                *args,
                cert_id=cert.certificate_id,
                seal=cert.certificate_sha256,
                **kwargs,
            ),
        )
        return buf.getvalue()
