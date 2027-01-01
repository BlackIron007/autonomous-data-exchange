"""Resolve independent checks within one approved mapping and execution scope."""

from __future__ import annotations

from typing import Any, Literal

from pydantic import BaseModel, computed_field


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
    actual = previous.get("actual_target_rows")
    if previous.get("repeated_destination_ids") or (
        actual is not None and actual != previous.get("expected_target_rows")
    ):
        failures["coverage", None] = revision
    observed = previous.get("target_numeric_sums", {})
    for field, value in previous.get("source_numeric_sums", {}).items():
        if field in observed and value != observed[field]:
            failures["unitless", field] = revision
    for check in previous.get("financial_checks", []):
        if check["verification_status"] == "FAILED":
            failures["financial", check["amount_field"]] = revision
    if previous.get("orphaned_fk_count") or not failures:
        failures["mapping", None] = revision
    return failures


def resolve_issues(
    current: list[CheckIssue], previous: dict[str, Any], revision: str | None,
) -> list[CheckIssue]:
    """A full scan omits matches. Only unavailable checks inherit earlier failures."""
    prior = _previous_failures(previous, revision or "unversioned")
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
