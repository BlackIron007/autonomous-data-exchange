"""Resolve independent checks within one approved mapping and execution scope."""

from __future__ import annotations

import sqlite3
from typing import Any, Literal

from pydantic import BaseModel, computed_field

from gtadx.hitl.gates import compute_artifact_hash
from gtadx.schema.ir import FinancialControl
from gtadx.strict_json import strict_json


class CheckIssue(BaseModel):
    """Only exceptions to a match. No measurements are carried between scans."""

    kind: Literal["unitless", "financial", "coverage", "relationship", "mapping"]
    field: str | None = None
    observation: Literal["FAILED", "UNAVAILABLE"]
    retained_from: str | None = None

    @computed_field
    @property
    def message(self) -> str:
        label = {
            "unitless": "Unitless total", "financial": "Financial control",
            "coverage": "Key coverage", "relationship": "Relationship",
            "mapping": "Mapping verification",
        }[self.kind]
        if self.field:
            label += f" {self.field}"
        if self.retained_from:
            origin = (
                "an unversioned report" if self.retained_from == "unversioned"
                else f"revision {self.retained_from}"
            )
            return f"{label} unavailable. Unresolved failure from {origin}."
        return f"{label} {self.observation.lower()}."


def _coverage_failed(entity: dict[str, Any]) -> bool:
    actual = entity.get("actual_target_rows")
    return bool(entity.get("repeated_destination_ids")) or (
        actual is not None and actual != entity.get("expected_target_rows")
    )


def _legacy_financial_gap(entity: dict[str, Any], check: dict[str, Any]) -> bool:
    # Before per-check issues, a key dispute alone could mark every control
    # FAILED. Without a measured mismatch it neither confirms nor clears drift.
    return check["verification_status"] == "UNAVAILABLE" or (
        check["verification_status"] == "FAILED" and _coverage_failed(entity)
        and not check.get("mismatch_count")
    )


def _previous_failures(
    previous: dict[str, Any], revision: str,
) -> dict[tuple[str, str | None], str]:
    if previous.get("verification_status") != "FAILED":
        return {}
    if previous.get("check_issues"):
        return {
            (issue["kind"], issue.get("field")): issue.get("retained_from") or revision
            for issue in previous["check_issues"]
            if issue["observation"] == "FAILED" or issue.get("retained_from")
        }

    # Older reports have no check list. Attribute only structured contradictions.
    # Never copy legacy amounts or try to parse a human-readable mismatch note.
    failures = {}
    if _coverage_failed(previous):
        failures["coverage", None] = revision
    observed = previous.get("target_numeric_sums", {})
    for field, value in previous.get("source_numeric_sums", {}).items():
        if field in observed and value != observed[field]:
            failures["unitless", field] = revision
    for check in previous.get("financial_checks", []):
        if check["verification_status"] == "FAILED" and not _legacy_financial_gap(previous, check):
            failures["financial", check["amount_field"]] = revision
    if previous.get("orphaned_fk_count") or not failures:
        failures["mapping", None] = revision
    return failures


def _financial_scope(report: dict[str, Any]) -> list[Any]:
    """Compare the ordered approved obligations, ignoring all observed values."""
    return [
        (
            e["source_entity"], e["target_entity"], e["source_total_rows"],
            e["excluded_by_rule_count"], e["merged_duplicates_count"], e["expected_target_rows"],
            e["execution_status"],
            [
                (
                    tuple(c.get(k) for k in FinancialControl.model_fields), c["expected_count"],
                    [(b["currency"], b["expected_count"], b["expected_sum"])
                     for b in c["buckets"] if b["expected_count"]],
                )
                for c in e.get("financial_checks", [])
            ],
        )
        for e in report["entities"]
    ]


def masked_failures(
    conn: sqlite3.Connection, report: dict[str, Any],
) -> dict[str, dict[str, str]]:
    """Recover origins across old currency gaps that predate per-check issues.

    Walk the two append-only records in lockstep, newest first. A mismatch
    breaks continuity. A verified control closes its own search immediately.
    """
    pending = {
        (e["source_entity"], c["amount_field"])
        for e in report["entities"] if not e.get("check_issues")
        for c in e.get("financial_checks", []) if _legacy_financial_gap(e, c)
    }
    origins: dict[str, dict[str, str]] = {}
    if not pending or not report.get("report_revision"):
        return origins
    scope = _financial_scope(report)
    run = report["run_id"]
    history = conn.execute(
        "SELECT report_json,report_digest FROM reconciliation_history WHERE run_id=? "
        "ORDER BY id DESC", (run,),
    )
    snapshots = conn.execute(
        "SELECT report_json FROM financial_snapshots WHERE run_id=? ORDER BY id DESC LIMIT -1 "
        "OFFSET 1", (run,),
    )
    for (raw, digest), (snapshot,) in zip(history, snapshots, strict=False):
        if raw != snapshot:
            break
        try:
            old = strict_json(raw)
            if (
                old["run_id"] != run or old.get("coverage_version") != 1
                or old.get("execution_status") != "COMPLETE" or not old.get("report_revision")
                or compute_artifact_hash(old) != digest or _financial_scope(old) != scope
            ):
                break
            for entity in old["entities"]:
                source = entity["source_entity"]
                for check in entity.get("financial_checks", []):
                    field = check["amount_field"]
                    if (source, field) not in pending:
                        continue
                    if not entity.get("check_issues") and _legacy_financial_gap(entity, check):
                        continue
                    pending.remove((source, field))
                    prior = _previous_failures(entity, old["report_revision"])
                    if origin := prior.get(("financial", field)):
                        origins.setdefault(source, {})[field] = origin
        except (AttributeError, KeyError, TypeError, ValueError):
            break
        if not pending:
            break
    return origins


def resolve_issues(
    current: list[CheckIssue], previous: dict[str, Any], revision: str | None,
    masked: dict[str, str] | None = None,
) -> list[CheckIssue]:
    """A full scan omits matches. Only unavailable checks inherit earlier failures."""
    prior = _previous_failures(previous, revision or "unversioned")
    for field, origin in (masked or {}).items():
        prior["financial", field] = origin
    if not prior:
        return current
    resolved = []
    for issue in current:
        origin = prior.get((issue.kind, issue.field))
        if origin and issue.observation == "UNAVAILABLE":
            issue = issue.model_copy(update={"retained_from": origin})
        resolved.append(issue)
    # An unattributed legacy discrepancy needs complete evidence for this mapping.
    if ("mapping", None) in prior and any(i.observation == "UNAVAILABLE" for i in current):
        resolved.append(CheckIssue(
            kind="mapping", observation="UNAVAILABLE", retained_from=prior["mapping", None],
        ))
    return resolved
