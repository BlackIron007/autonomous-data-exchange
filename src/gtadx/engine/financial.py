"""Lossless per-field amounts, canonical settlement and independent observations."""

from __future__ import annotations

import re
import sqlite3
from collections.abc import Iterator
from contextlib import contextmanager
from itertools import batched
from typing import TYPE_CHECKING, Any, Literal

import pyarrow as pa
from pydantic import BaseModel

from gtadx.connectors.base import (
    READ_ONLY_SYSTEM_AUDIT_FIELDS,
    BatchAtomicFailureError,
    BulkJobFailedError,
    CredentialExpiredError,
    WriteDispatchError,
)
from gtadx.connectors.http_resilience import UpstreamNetworkError
from gtadx.engine.verification import CheckIssue
from gtadx.hitl.gates import GateDecisionType, GateName, HITLDecision, compute_artifact_hash
from gtadx.schema.arrow_codec import exact_text, source_presence
from gtadx.schema.ir import EntityMapping, EntitySchema, FieldType, FinancialControl
from gtadx.strict_json import strict_json

if TYPE_CHECKING:
    from gtadx.connectors.identity import DestinationCoverage
    from gtadx.engine.state import StateStore

_AMOUNT = re.compile(r"(-?)([0-9]+)(?:\.([0-9]+))?")
_UNIT = re.compile(r"[A-Z]{3}")
Status = Literal["VERIFIED", "UNAVAILABLE", "FAILED"]


INVALID = "Invalid approved amount or currency. Review the mapped inputs."


@contextmanager
def protected_dispatch(enabled: bool) -> Iterator[None]:
    """Keep retry and refusal evidence, without publishing untrusted exception bodies."""
    try:
        yield
    except Exception as exc:
        if not enabled:
            raise
        message = "Review the financial write against destination history before resuming."
        if isinstance(exc, WriteDispatchError):
            if isinstance(exc, CredentialExpiredError):
                safe = CredentialExpiredError(
                    profile_name=exc.profile_name, status_code=exc.status_code,
                    can_retry_after_reauth=exc.can_retry_after_reauth,
                )
            elif isinstance(exc, BulkJobFailedError):
                safe = BulkJobFailedError(message, job_id="", state="Failed")
            else:
                safe = WriteDispatchError(message)
            safe.confirmed_rejected_ids = exc.confirmed_rejected_ids
            raise safe from None
        if isinstance(exc, BatchAtomicFailureError):
            raise BatchAtomicFailureError(
                message, status_code=exc.status_code, evidence=exc.evidence,
            ) from None
        if isinstance(exc, UpstreamNetworkError):
            raise UpstreamNetworkError(message, status_code=exc.status_code) from None
        if isinstance(exc, TimeoutError):
            raise TimeoutError(message) from None
        if isinstance(exc, ConnectionError):
            raise ConnectionError(message) from None
        if isinstance(exc, PermissionError):
            raise PermissionError(message) from None
        raise RuntimeError(message) from None


def validate_repair(sql: str) -> None:
    if not re.fullmatch(r"'(?:-?[0-9]+(?:\.[0-9]+)?|[A-Z]{3})'", sql.strip()):
        raise ValueError("Use an exact quoted financial replacement")


def minor_units(value: Any, policy: FinancialControl) -> int:
    """Parse before arithmetic. Neither Decimal context nor a SQL cast can round a cell."""
    text = exact_text(value)
    match = _AMOUNT.fullmatch(text) if text else None
    if not match:
        raise ValueError("Invalid decimal")
    sign, whole, fraction = match.groups("")
    places = policy.scale
    if fraction[places:].strip("0"):
        raise ValueError("Nonzero excess decimal places")
    digits = (whole + fraction[:places].ljust(places, "0")).lstrip("0")
    if len(digits) > policy.precision:
        raise ValueError("Amount outside approved precision")
    return int(sign + (digits or "0"))


def render(amount: int, scale: int) -> str:
    digits = str(abs(amount)).zfill(scale + 1)
    if scale:
        digits = digits[:-scale] + "." + digits[-scale:]
    return ("-" if amount < 0 else "") + digits


def validate_binding(em: EntityMapping, source: EntitySchema, target: EntitySchema) -> None:
    """Require an exact text receiver. Decimal aliases alone cannot promise exact storage."""
    if not em.financial_controls:
        return
    em.validate_controls()
    for name in em.financial_inputs:
        field = source.get_field(name)
        if not field or not field.readable or field.compound:
            raise ValueError("Financial inputs require readable scalar fields")
    reserved = {
        target.primary_key, target.external_id_field, *target.key_fields,
        "__target_id", "__row_id",
    }
    reserved.update(fk.source_field for fk in target.foreign_keys)
    for name in em.financial_fields:
        field = target.get_field(name)
        if (
            not target.writable
            or not field
            or field.compound
            or field.is_reference
            or field.name != name
            or field.field_type != FieldType.STRING
            or not field.writable
            or field.read_only
            or field.is_auto_number
            or field.is_primary_key
            or field.is_external_id
            or name in reserved
            or name.lower() in READ_ONLY_SYSTEM_AUDIT_FIELDS
            or (target.supports_upsert and not field.updateable)
        ):
            raise ValueError("Financial controls require writable, non-key text fields")
    for rule in em.business_rules:
        if em.financial_inputs.intersection(rule.get("column_updates", {})):
            raise ValueError("Use an explicit field mapping for financial transformations")


def canonical_cell(value: Any, field: str, policy: FinancialControl, target: EntitySchema) -> str:
    """The preview and each dispatch path must accept exactly the same cells."""
    if field == policy.amount_field:
        text = render(minor_units(value, policy), policy.scale)
    elif field == policy.currency_field and isinstance(value, str) and _UNIT.fullmatch(value):
        text = value
    else:
        raise ValueError(INVALID)
    limit = target.get_field(field).max_length
    if limit is not None and len(text) > limit:
        raise ValueError(INVALID)
    return text


def canonicalize(row: dict[str, Any], em: EntityMapping, target: EntitySchema) -> bool:
    """Normalize only eligible projected rows, before computing dispatch digests."""
    try:
        for policy in em.financial_controls:
            for field in (policy.amount_field, policy.currency_field):
                if field:
                    row[field] = canonical_cell(row.get(field), field, policy, target)
    except ValueError:
        return False
    return True


def prepare_columns(table: pa.Table, fields: frozenset[str], *, reading: bool = False) -> pa.Table:
    """Fix the physical type on every page, before DuckDB sees the first batch.

    On readback NULL means unavailable. A present invalid cell is represented
    by the empty string, outside both grammars. Never synthesize a zero.
    """
    metadata = table.schema.metadata or {}
    for name in sorted(fields):
        index = table.schema.get_field_index(name)
        if index < 0:
            table = table.append_column(name, pa.nulls(table.num_rows, pa.string()))
            continue
        values = table.column(index).to_pylist()
        if reading:
            present = source_presence(table, name).to_pylist()
            bits = metadata.get(b"gtadx.lossy." + name.encode())
            lossy = (
                pa.Array.from_buffers(
                    pa.bool_(), table.num_rows, [None, pa.py_buffer(bits)]
                ).to_pylist()
                if bits
                else None
            )
            values = [
                None
                if not present[i] or type(value) is float or (lossy and lossy[i])
                else exact_text(value) or ""
                for i, value in enumerate(values)
            ]
        else:
            bits = metadata.get(b"gtadx.invalid." + name.encode())
            invalid = (
                pa.Array.from_buffers(
                    pa.bool_(), table.num_rows, [None, pa.py_buffer(bits)]
                ).to_pylist()
                if bits
                else None
            )
            values = [
                None if invalid and invalid[i] else exact_text(value)
                for i, value in enumerate(values)
            ]
        table = table.set_column(index, name, pa.array(values, pa.string()))
    return table


def policy_digest(em: EntityMapping) -> str | None:
    if not em.financial_controls:
        return None
    return compute_artifact_hash([c.model_dump() for c in em.financial_controls])


def binding(policy: str, scope: tuple[str, ...], sid: str, key: str, payload: str) -> str:
    return compute_artifact_hash([policy, scope, sid, key, payload])


def repair_approval(conn: sqlite3.Connection, run: str) -> str:
    """Validate the decision that authorized the final replacement, once per stream."""
    gate = GateName.QUARANTINE_RESOLUTION
    row = conn.execute(
        """SELECT a.artifact_json,a.artifact_hash,d.artifact_hash,d.decision,
                  d.approver,d.decided_at_utc,d.policy_overrides_json,d.notes
           FROM hitl_gate_artifacts a JOIN hitl_decisions d
             ON a.run_id=d.run_id AND a.gate=d.gate
           WHERE a.run_id=? AND a.gate=? ORDER BY d.id DESC LIMIT 1""",
        (run, gate),
    ).fetchone()
    if not row or row[1] != row[2] or row[3] == GateDecisionType.REJECTED:
        raise ValueError("Missing repair approval")
    plan = strict_json(row[0])
    if not isinstance(plan, dict) or plan.get("artifact_hash") != row[1] or (
        compute_artifact_hash({**plan, "artifact_hash": ""}) != row[1]
    ):
        raise ValueError("Invalid repair approval")
    return compute_artifact_hash(HITLDecision(
        run_id=run, gate=gate, artifact_hash=row[2], decision=row[3],
        approver=row[4], decided_at_utc=row[5], policy_overrides=strict_json(row[6]),
        notes=row[7],
    ))


def _sealed_payloads(
    conn: sqlite3.Connection,
    run: str,
    em: EntityMapping,
) -> Iterator[tuple[str, str]]:
    """Read the final successful canonical publication once. No alias or patch payloads."""
    policy = policy_digest(em)
    assert policy
    scope = run, em.source_entity, em.target_entity
    cursor = conn.execute(
        """SELECT source_id,target_id,payload_json,operation,financial_digest,repair_approval
           FROM execution_publications
           WHERE run_id=? AND source_entity=? AND target_entity=? AND status='APPLIED'""",
        scope,
    )
    approved = None
    for sid, key, raw, operation, seal, decision in cursor:
        if operation != "migration":
            if approved is None:
                approved = repair_approval(conn, run)
            if approved != decision:
                raise ValueError("Unapproved financial repair")
        if seal != binding(policy, (*scope, operation), sid, key, raw):
            raise ValueError("Invalid financial settlement")
        yield key, raw


class CurrencyBucket(BaseModel):
    currency: str
    expected_count: int
    expected_sum: str
    observed_count: int | None
    observed_sum: str | None


class FinancialCheck(FinancialControl):
    verification_status: Status
    expected_count: int
    observed_count: int | None
    mismatch_count: int | None
    reasons: list[str]
    buckets: list[CurrencyBucket]


class Comparison:
    """One pass over keyed pairs. The unit grammar bounds each dictionary to 26**3."""

    def __init__(self, policy: FinancialControl):
        self.policy = policy
        self.expected: dict[str, tuple[int, int]] = {}
        self.observed: dict[str, tuple[int, int]] = {}
        self.reasons: set[str] = set()
        self.mismatches = self.covered = 0
        self.failed = self.unavailable = False

    @staticmethod
    def _add(totals: dict[str, tuple[int, int]], unit: str, amount: int) -> None:
        count, total = totals.get(unit, (0, 0))
        totals[unit] = count + 1, total + amount

    def compare(self, amount: str, unit: str, actual: str | None, currency: str | None) -> None:
        expected = minor_units(amount, self.policy)
        self._add(self.expected, unit, expected)
        if actual is None or currency is None:
            self.unavailable = True
            self.reasons.add("Independent amount or currency unavailable.")
        wrong = False
        if currency is not None and currency != unit:
            self.reasons.add("Currency differs or is invalid.")
            wrong = True
        if actual is not None:
            try:
                value = minor_units(actual, self.policy)
                if value != expected:
                    self.reasons.add("Amount differs.")
                    wrong = True
                if currency is not None and _UNIT.fullmatch(currency):
                    self._add(self.observed, currency, value)
                    self.covered += 1
            except ValueError:
                self.reasons.add("Invalid destination amount.")
                wrong = True
        if wrong:
            self.failed = True
            self.mismatches += 1

    def finish(
        self,
        count: int,
        *,
        readable: bool,
        disputed: bool,
        interrupted: bool,
        supported: bool,
    ) -> FinancialCheck:
        if not supported:
            self.reasons.add("Expected settlement evidence unavailable.")
        if disputed:
            self.reasons.add("Destination key coverage is disputed.")
        if interrupted:
            self.reasons.add("Independent destination read interrupted.")
        if not readable:
            self.reasons.add("Independent destination fields unavailable.")
        known = supported and readable and not disputed and not interrupted
        complete = known and self.covered == count and not self.unavailable
        if complete and self.expected != self.observed:
            self.reasons.add("Currency counts or totals differ.")
            self.failed = True
        buckets = []
        if supported:
            units = self.expected.keys() | self.observed.keys() if complete else self.expected
            for unit in sorted(units):
                n, total = self.expected.get(unit, (0, 0))
                actual_n, actual_total = self.observed.get(unit, (0, 0))
                buckets.append(
                    CurrencyBucket(
                        currency=unit,
                        expected_count=n,
                        expected_sum=render(total, self.policy.scale),
                        observed_count=actual_n if complete else None,
                        observed_sum=render(actual_total, self.policy.scale) if complete else None,
                    )
                )
        return FinancialCheck(
            **self.policy.model_dump(),
            expected_count=count,
            observed_count=self.covered if known and (self.covered or count == 0) else None,
            mismatch_count=self.mismatches if known and not self.unavailable else None,
            verification_status="FAILED"
            if self.failed or disputed
            else "VERIFIED"
            if complete
            else "UNAVAILABLE",
            reasons=sorted(self.reasons),
            buckets=buckets,
        )


def _quote(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def reconcile_fields(
    con: Any,
    state: StateStore | None,
    run_id: str,
    em: EntityMapping,
    expected: int,
    target: str,
    key: str,
    *,
    readable: bool,
    disputed: bool,
    coverage: DestinationCoverage | None = None,
    probe_repeats: frozenset[str] = frozenset(),
    interrupted: bool = False,
) -> tuple[list[FinancialCheck], list[CheckIssue], bool]:
    """Join a bounded stream of canonical receipts to the shared destination scan."""
    if not em.financial_controls:
        return [], [], True
    fields = sorted(em.financial_fields)
    comparisons = [Comparison(c) for c in em.financial_controls]
    count = 0
    supported = False
    columns = ["id", *(f"f{i}" for i in range(len(fields)))]
    con.execute(
        "CREATE OR REPLACE TABLE amounts (" + ", ".join(f"{name} VARCHAR" for name in columns) + ")"
    )
    if state:
        with state._lock:
            try:
                # Recovery checks the seals on the exact stored bytes. Decode the
                # payloads only when extracting the actual comparison columns.
                values = (
                    (key, strict_json(raw))
                    for key, raw in _sealed_payloads(state.conn, run_id, em)
                )
                for chunk in batched(values, 5000):
                    # Keep every expectation. A repeat in either independent read
                    # invalidates even the first staged copy for that key.
                    data = [[
                        k if k not in probe_repeats and (
                            coverage is None or coverage.observed_once(k)
                        ) else None
                        for k, _ in chunk
                    ]]
                    data.extend([row[f] for _, row in chunk] for f in fields)
                    table = pa.Table.from_arrays(
                        [pa.array(col, pa.string()) for col in data],
                        names=columns,
                    )
                    con.register("_expected", table)
                    try:
                        con.execute("INSERT INTO amounts SELECT * FROM _expected")
                    finally:
                        con.unregister("_expected")
                    count += len(chunk)
                supported = count == expected
            except (ValueError, TypeError, KeyError, pa.ArrowException):
                supported = False
            if state.conn.execute(
                "SELECT 1 FROM record_states WHERE run_id=? AND entity=? "
                "AND error_message=? LIMIT 1",
                (run_id, em.source_entity, INVALID),
            ).fetchone():
                for check in comparisons:
                    check.failed = True
                    check.reasons.add(INVALID)
            if state.conn.execute(
                """SELECT 1 FROM key_map WHERE run_id=? AND target_entity=? AND is_canonical=1
                   GROUP BY target_id HAVING COUNT(*)>1 LIMIT 1""",
                (run_id, em.target_entity),
            ).fetchone():
                # Conflicting ownership invalidates the binding itself.
                readable = False
                disputed = True
    if supported and count:
        sql = "SELECT a.* FROM amounts a"
        if readable:
            selected = ", ".join(f"t.{_quote(name)}" for name in fields)
            sql = (
                f"SELECT a.*, {selected} FROM amounts a LEFT JOIN {target} t "
                f"ON a.id=CAST(t.{_quote(key)} AS VARCHAR)"
            )
        positions = {field: i for i, field in enumerate(fields, 1)}
        cursor = con.execute(sql)
        while rows := cursor.fetchmany(5000):
            for row in rows:
                for check in comparisons:
                    policy = check.policy
                    i = positions[policy.amount_field]
                    j = positions[policy.currency_field] if policy.currency_field else None
                    unit = row[j] if j else policy.fixed_currency
                    observed = len(row) > len(columns)
                    check.compare(
                        row[i],
                        unit,
                        row[i + len(fields)] if observed else None,
                        row[j + len(fields)] if j and observed else policy.fixed_currency,
                    )
    checks = []
    issues = []
    for comparison in comparisons:
        check = comparison.finish(
            expected, readable=readable, disputed=disputed, interrupted=interrupted,
            supported=supported,
        )
        checks.append(check)
        if check.verification_status != "VERIFIED":
            # Coverage can fail the overall check. Only an independent financial
            # failure establishes a discrepancy for subsequent rechecks.
            issues.append(CheckIssue(
                kind="financial", field=check.amount_field,
                observation="FAILED" if comparison.failed else "UNAVAILABLE",
            ))
    return checks, issues, supported


def intact(
    conn: sqlite3.Connection,
    run: str,
    mapping: list[dict[str, Any]],
    entities: list[dict[str, Any]] | None = None,
) -> bool:
    """Revalidate retained evidence in bulk on reopen, including compact settlements."""
    try:
        controls = {
            e["source_entity"]: EntityMapping.model_validate(e)
            for e in mapping
            if e.get("financial_controls")
        }
        claims = {e["source_entity"]: e for e in entities or [] if e.get("financial_checks")}
        if entities is not None and claims.keys() != controls.keys():
            return False
        for src, em in controls.items():
            n = sum(1 for _ in _sealed_payloads(conn, run, em))
            if entities is not None:
                claim = claims[src]
                if n != claim["expected_target_rows"] or em.target_entity != claim["target_entity"]:
                    return False
                if [c.model_dump() for c in em.financial_controls] != [
                    {name: check.get(name) for name in FinancialControl.model_fields}
                    for check in claim["financial_checks"]
                ]:
                    return False
        return True
    except (ValueError, KeyError, TypeError, sqlite3.Error):
        return False


def approved_settlements(
    conn: sqlite3.Connection,
    run: str,
    entities: list[dict[str, Any]] | None = None,
) -> bool:
    """Require the original approvals before attesting to or repairing a settlement."""
    try:
        mapping = None
        for gate in (
            GateName.SCHEMA_APPROVAL, GateName.HYGIENE_APPROVAL, GateName.EXECUTION_APPROVAL,
        ):
            row = conn.execute(
                """SELECT a.artifact_json,a.artifact_hash,d.artifact_hash,d.decision
                   FROM hitl_gate_artifacts a JOIN hitl_decisions d
                   ON d.run_id=a.run_id AND d.gate=a.gate
                   WHERE a.run_id=? AND a.gate=? ORDER BY d.id DESC LIMIT 1""",
                (run, gate),
            ).fetchone()
            if not row or row[1] != row[2] or row[3] not in (
                GateDecisionType.APPROVED, GateDecisionType.APPROVED_WITH_OVERRIDES,
            ):
                return False
            artifact = strict_json(row[0])
            if compute_artifact_hash(artifact) != row[1]:
                return False
            if gate == GateName.SCHEMA_APPROVAL:
                mapping = artifact["mapping"]["entities"]
        return bool(mapping) and intact(conn, run, mapping, entities)
    except (KeyError, TypeError, ValueError, sqlite3.Error):
        return False


def latest_snapshot(conn: sqlite3.Connection, run_id: str) -> str | None:
    """Read the last insertion even when the wall clock changes between visits."""
    if not conn.execute(
        "SELECT 1 FROM sqlite_master WHERE name='financial_snapshots'"
    ).fetchone():
        return None
    row = conn.execute(
        "SELECT report_json FROM financial_snapshots WHERE run_id=? ORDER BY rowid DESC LIMIT 1",
        (run_id,),
    ).fetchone()
    return row[0] if row else None


def withhold(checks: list[dict[str, Any]]) -> None:
    """Withdraw unsupported observations only from the current projection."""
    for check in checks:
        # Keep a known failure without attesting to any uncorroborated amount.
        check.update(
            verification_status="FAILED" if check.get("verification_status") == "FAILED"
            else "UNAVAILABLE",
            observed_count=None, mismatch_count=None, buckets=[],
            reasons=["Financial settlement evidence incomplete."],
        )
