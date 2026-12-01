"""First-Class Human-in-the-Loop (HITL) state machine models and artifact hash binding."""

from __future__ import annotations

import hashlib
import json
from enum import StrEnum
from typing import Any

from pydantic import BaseModel, Field


class RunState(StrEnum):
    """Resumable pipeline state machine states."""

    DISCOVERING = "DISCOVERING"
    AWAITING_SCHEMA_APPROVAL = "AWAITING_SCHEMA_APPROVAL"
    PROFILING = "PROFILING"
    AWAITING_HYGIENE_APPROVAL = "AWAITING_HYGIENE_APPROVAL"
    SIMULATING = "SIMULATING"
    AWAITING_EXECUTION_APPROVAL = "AWAITING_EXECUTION_APPROVAL"
    EXECUTING = "EXECUTING"
    QUARANTINE_REVIEW = "QUARANTINE_REVIEW"
    COMPLETED = "COMPLETED"
    ROLLING_BACK = "ROLLING_BACK"
    ROLLED_BACK = "ROLLED_BACK"
    FAILED = "FAILED"


class GateName(StrEnum):
    """Named HITL approval checkpoints."""

    SCHEMA_APPROVAL = "schema_approval"
    HYGIENE_APPROVAL = "hygiene_approval"
    EXECUTION_APPROVAL = "execution_approval"
    QUARANTINE_RESOLUTION = "quarantine_resolution"


class GateDecisionType(StrEnum):
    """Operator decision recorded for a gate."""

    APPROVED = "APPROVED"
    APPROVED_WITH_OVERRIDES = "APPROVED_WITH_OVERRIDES"
    REJECTED = "REJECTED"


class HITLDecision(BaseModel):
    """Immutable audit record of a human (or explicit --auto-approve policy) gate decision."""

    run_id: str
    gate: GateName
    decision: GateDecisionType
    approver: str
    decided_at_utc: str
    artifact_hash: str
    policy_overrides: dict[str, Any] = Field(default_factory=dict)
    notes: str = ""


class GatePausedError(RuntimeError):
    """Raised or signaled when a run cleanly pauses at an unapproved HITL gate."""

    def __init__(self, run_id: str, state: RunState, gate: GateName, artifact_hash: str) -> None:
        self.run_id = run_id
        self.state = state
        self.gate = gate
        self.artifact_hash = artifact_hash
        super().__init__(
            f"Run {run_id!r} paused at {state.value} awaiting gate {gate.value} "
            f"(artifact_hash={artifact_hash[:12]}...)"
        )


def compute_artifact_hash(artifact: BaseModel | dict[str, Any] | list[Any]) -> str:
    """Compute a deterministic SHA-256 hash over a JSON-serializable gate artifact."""
    if isinstance(artifact, BaseModel):
        payload: Any = artifact.model_dump(mode="json")
    else:
        payload = artifact
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"), default=str)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()
