"""Auth subcommands backed by headless ConnectionBroker."""

from __future__ import annotations

import os
from pathlib import Path

import typer
from rich.console import Console

from gtadx.auth.broker import ConnectionBroker
from gtadx.auth.vault import AuthType, EncryptedEnvelopeVault, KeyringVault, SecretVault

auth_app = typer.Typer(help="Manage multi-modal credentials via ConnectionBroker.")
_console = Console()


def _build_vault(vault_file: Path | None) -> SecretVault:
    if vault_file is not None:
        master = os.environ.get("GTADX_VAULT_KEY", "")
        if not master:
            raise typer.BadParameter("GTADX_VAULT_KEY must be set when using --vault-file")
        return EncryptedEnvelopeVault(vault_file, master)
    return KeyringVault()


@auth_app.command("set-key")
def set_api_key(
    profile: str = typer.Option(..., "--profile", help="Credential profile name"),
    api_key: str = typer.Option(..., "--api-key", prompt=True, hide_input=True),
    header_name: str = typer.Option("Authorization", "--header"),
    header_prefix: str = typer.Option("Bearer", "--prefix"),
    vault_file: Path | None = typer.Option(None, "--vault-file"),
    state_db: Path = typer.Option(Path(".gtadx/state.sqlite"), "--state-db"),
) -> None:
    """Store an API key or Bearer token in OS Keyring or EncryptedEnvelopeVault."""
    broker = ConnectionBroker(_build_vault(vault_file), session_db_path=state_db)
    try:
        broker.register_static_profile(
            profile_name=profile,
            auth_type=AuthType.API_KEY,
            api_key=api_key,
            header_name=header_name,
            header_prefix=header_prefix,
        )
        _console.print(f"[green]Stored credential profile[/green] '{profile}'")
    finally:
        broker.close()


@auth_app.command("list")
def list_profiles(
    vault_file: Path | None = typer.Option(None, "--vault-file"),
) -> None:
    """List configured credential profile names (never prints secrets)."""
    vault = _build_vault(vault_file)
    for name in vault.list_profiles():
        _console.print(f"- {name}")
