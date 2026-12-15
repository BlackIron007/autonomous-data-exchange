"""Structured real-time migration run event stream and non-blocking EventBus."""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from enum import StrEnum
from typing import Any

from pydantic import BaseModel, Field


class RunEventType(StrEnum):
    """Canonical lifecycle events emitted by MigrationRunner and persisted in SQLite."""

    PHASE_STARTED = "PHASE_STARTED"
    SCHEMA_DISCOVERED = "SCHEMA_DISCOVERED"
    GATE_PAUSED = "GATE_PAUSED"
    BATCH_PROGRESS = "BATCH_PROGRESS"
    CYCLE_PATCH_APPLIED = "CYCLE_PATCH_APPLIED"
    PASS2_PATCHED = "PASS2_PATCHED"
    ROW_QUARANTINED = "ROW_QUARANTINED"
    SELF_HEAL_PROPOSED = "SELF_HEAL_PROPOSED"
    CREDENTIAL_EXPIRED = "CREDENTIAL_EXPIRED"
    PARITY_VERIFIED = "PARITY_VERIFIED"
    ROLLBACK_COMPLETED = "ROLLBACK_COMPLETED"
    PROGRESS_UPDATED = "PROGRESS_UPDATED"
    RUN_COMPLETED = "RUN_COMPLETED"
    RUN_FAILED = "RUN_FAILED"


class RunEvent(BaseModel):
    """Immutable run lifecycle event persisted with monotonic seq_no for WS replay."""

    run_id: str
    seq_no: int
    event_type: RunEventType
    payload: dict[str, Any] = Field(default_factory=dict)
    timestamp_utc: str


class EventBus:
    """Non-blocking bounded-queue fanout bus isolating data-plane writes from slow WS clients."""

    def __init__(self, *, max_queue_size: int = 256) -> None:
        self._max_queue_size = max_queue_size
        self._subscribers: dict[str, set[asyncio.Queue[RunEvent]]] = {}

    def publish(self, event: RunEvent) -> None:
        """Broadcast event to active subscribers without blocking; drops oldest on overflow."""
        queues = self._subscribers.get(event.run_id)
        if not queues:
            return
        for q in list(queues):
            if q.full():
                with contextlib.suppress(asyncio.QueueEmpty):
                    q.get_nowait()
            with contextlib.suppress(asyncio.QueueFull):
                q.put_nowait(event)

    @asynccontextmanager
    async def subscribe(self, run_id: str) -> AsyncIterator[asyncio.Queue[RunEvent]]:
        """Register a bounded subscriber queue for a run_id and clean up on disconnect."""
        q: asyncio.Queue[RunEvent] = asyncio.Queue(maxsize=self._max_queue_size)
        self._subscribers.setdefault(run_id, set()).add(q)
        try:
            yield q
        finally:
            subs = self._subscribers.get(run_id)
            if subs is not None:
                subs.discard(q)
                if not subs:
                    self._subscribers.pop(run_id, None)
