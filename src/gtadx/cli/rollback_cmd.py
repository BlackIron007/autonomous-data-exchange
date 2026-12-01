"""WAL compensating rollback command with sequence-gap confirmation."""

from __future__ import annotations

import asyncio
from pathlib import Path

import typer
import yaml
from rich.console import Console

from gtadx.connectors.openapi import OpenAPIConnector
from gtadx.engine.runner import MigrationRunner
from gtadx.engine.state import StateStore
from gtadx.schema.ir import MappingSpec

_console = Console()


def rollback_cmd(
    run_id: str = typer.Option(..., "--run-id"),
    target_url: str = typer.Option(..., "--target-url"),
    mapping_file: Path = typer.Option(..., "--mapping", exists=True),
    state_db: Path = typer.Option(Path(".gtadx/state.sqlite"), "--state-db"),
    allow_private_network: bool = typer.Option(False, "--allow-private-network"),
    confirm_sequence_gaps: bool = typer.Option(
        False, "--confirm-sequence-gaps", help="Proceed even if rollback leaves sequence gaps"
    ),
) -> None:
    """Execute 1-click reverse-dependency WAL compensating rollback."""
    raw_spec = yaml.safe_load(mapping_file.read_text(encoding="utf-8"))
    mapping = MappingSpec.model_validate(raw_spec)

    async def _run() -> None:
        store = StateStore(state_db)
        tgt = OpenAPIConnector(target_url, allow_private_network=allow_private_network)
        try:
            runner = MigrationRunner(store)
            result = await runner.rollback(
                run_id=run_id,
                target=tgt,
                mapping=mapping,
                confirm_sequence_gaps=confirm_sequence_gaps,
            )
            for warning in result.sequence_gap_warnings:
                _console.print(f"[yellow]{warning}[/yellow]")
            _console.print(
                f"Rollback status: [bold]{result.state.value}[/bold], "
                f"compensated={result.compensated_count}"
            )
        finally:
            await tgt.aclose()
            store.close()

    asyncio.run(_run())
