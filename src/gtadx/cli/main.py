"""Thin Typer CLI for GT-ADX (delegates all logic to ConnectionBroker and MigrationRunner)."""

from __future__ import annotations

from pathlib import Path

import typer
import uvicorn

from gtadx.api.app import create_control_plane_app
from gtadx.api.manager import ControlPlaneManager
from gtadx.cli.auth_cmd import auth_app
from gtadx.cli.rollback_cmd import rollback_cmd
from gtadx.cli.sync_cmd import approve_cmd, discover_cmd, run_cmd
from gtadx.config import RuntimeSettings
from gtadx.schema.llm_provider import load_local_env

load_local_env()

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


@app.command("serve")
def serve_cmd(
    host: str = typer.Option("127.0.0.1", "--host"),
    port: int = typer.Option(8000, "--port"),
    state_db: Path | None = typer.Option(None, "--state-db"),
) -> None:
    """Start the FastAPI + WebSocket Control Plane API."""
    settings = RuntimeSettings.from_env()
    resolved_db = state_db if state_db is not None else settings.state_db_path
    mgr = ControlPlaneManager(state_db_path=resolved_db, settings=settings)
    api = create_control_plane_app(mgr)
    uvicorn.run(api, host=host, port=port)


if __name__ == "__main__":
    app()
