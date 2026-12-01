"""Thin Typer CLI for GT-ADX (delegates all logic to ConnectionBroker and MigrationRunner)."""

from __future__ import annotations

import typer

from gtadx.cli.auth_cmd import auth_app
from gtadx.cli.rollback_cmd import rollback_cmd
from gtadx.cli.sync_cmd import approve_cmd, discover_cmd, run_cmd

app = typer.Typer(
    name="gtadx",
    help="GT-ADX: Universal Autonomous Data Exchange platform.",
    no_args_is_help=True,
)
app.add_typer(auth_app, name="auth")
app.command("discover")(discover_cmd)
app.command("run")(run_cmd)
app.command("approve")(approve_cmd)
app.command("rollback")(rollback_cmd)

if __name__ == "__main__":
    app()
