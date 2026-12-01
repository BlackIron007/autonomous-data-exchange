"""Discover, run, and HITL-approve CLI commands."""

from __future__ import annotations

import asyncio
import json
from pathlib import Path

import typer
import yaml
from rich.console import Console
from rich.table import Table

from gtadx.connectors.openapi import OpenAPIConnector
from gtadx.connectors.sql import SQLConnector
from gtadx.engine.runner import MigrationRunner
from gtadx.engine.state import StateStore
from gtadx.hitl.gates import GateName
from gtadx.schema.ir import MappingSpec

_console = Console()


def discover_cmd(
    source_uri: str = typer.Option(..., "--source-uri", help="SQLAlchemy URI for source DB"),
    target_url: str = typer.Option(..., "--target-url", help="OpenAPI target base URL"),
    allow_private_network: bool = typer.Option(
        False, "--allow-private-network", help="Allow private/loopback target hosts"
    ),
) -> None:
    """Introspect source SQL and target OpenAPI schemas into Canonical Schema IR."""

    async def _run() -> None:
        src = SQLConnector(source_uri)
        tgt = OpenAPIConnector(target_url, allow_private_network=allow_private_network)
        try:
            src_cat = await src.discover_schema()
            tgt_cat = await tgt.discover_schema()
            _console.print_json(
                json.dumps(
                    {
                        "source": src_cat.model_dump(mode="json"),
                        "target": tgt_cat.model_dump(mode="json"),
                    }
                )
            )
        finally:
            src.close()
            await tgt.aclose()

    asyncio.run(_run())


def run_cmd(
    source_uri: str = typer.Option(..., "--source-uri"),
    target_url: str = typer.Option(..., "--target-url"),
    mapping_file: Path = typer.Option(..., "--mapping", exists=True),
    run_id: str | None = typer.Option(None, "--run-id"),
    state_db: Path = typer.Option(Path(".gtadx/state.sqlite"), "--state-db"),
    allow_private_network: bool = typer.Option(False, "--allow-private-network"),
    auto_approve: bool = typer.Option(
        False,
        "--auto-approve",
        help="Auto-approve HITL gates (intended strictly for automated tests/CI)",
    ),
) -> None:
    """Execute or resume a migration run through HITL approval gates."""
    raw_spec = yaml.safe_load(mapping_file.read_text(encoding="utf-8"))
    mapping = MappingSpec.model_validate(raw_spec)

    async def _run() -> None:
        store = StateStore(state_db)
        src = SQLConnector(source_uri)
        tgt = OpenAPIConnector(target_url, allow_private_network=allow_private_network)
        try:
            runner = MigrationRunner(store)
            result = await runner.run(
                source=src,
                target=tgt,
                mapping=mapping,
                run_id=run_id,
                auto_approve=auto_approve,
            )
            table = Table(title=f"GT-ADX Run {result.run_id}")
            table.add_column("Field")
            table.add_column("Value")
            table.add_row("State", result.state.value)
            table.add_row("Paused Gate", result.paused_gate.value if result.paused_gate else "-")
            table.add_row("Succeeded", str(result.succeeded_count))
            table.add_row("Quarantined", str(result.quarantined_count))
            table.add_row("Blocked on Parent", str(result.blocked_count))
            _console.print(table)
        finally:
            src.close()
            await tgt.aclose()
            store.close()

    asyncio.run(_run())


def approve_cmd(
    run_id: str = typer.Option(..., "--run-id"),
    gate: GateName = typer.Option(..., "--gate"),
    approver: str = typer.Option(..., "--approver"),
    notes: str = typer.Option("", "--notes"),
    state_db: Path = typer.Option(Path(".gtadx/state.sqlite"), "--state-db"),
) -> None:
    """Approve a paused HITL gate in the SQLite audit ledger."""
    store = StateStore(state_db)
    try:
        runner = MigrationRunner(store)
        runner.approve_gate(run_id=run_id, gate=gate, approver=approver, notes=notes)
        _console.print(
            f"[green]Recorded HITL approval[/green] run={run_id} gate={gate.value} by {approver}"
        )
    finally:
        store.close()
