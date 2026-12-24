"""Credential preservation across control-plane restarts."""

import json
import secrets
import traceback
from contextlib import closing
from pathlib import Path

import pytest

from gtadx.api.manager import ControlPlaneManager
from gtadx.auth.vault import AuthType, CredentialRecord, KeyringVault

KEY_ENV = "GTADX_VAULT_MASTER_KEY"


@pytest.fixture
def record() -> CredentialRecord:
    return CredentialRecord(
        profile_name="private-profile", auth_type=AuthType.API_KEY, api_key=secrets.token_hex()
    )


@pytest.mark.parametrize(
    "failure", ["missing", "empty", "blank", "wrong", "truncated", "version", "base64", "tampered"]
)
def test_failed_startup_preserves_vault(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, record: CredentialRecord, failure: str
) -> None:
    db = tmp_path / "state.sqlite"
    path = tmp_path / "vault.enc"
    original = secrets.token_hex()
    wrong = secrets.token_hex()
    monkeypatch.setenv(KEY_ENV, original)
    with closing(ControlPlaneManager(state_db_path=db)) as manager:
        manager.broker.vault.set(record)
    backup = path.read_bytes()
    if failure == "missing":
        monkeypatch.delenv(KEY_ENV)
    elif failure in {"empty", "blank", "wrong"}:
        monkeypatch.setenv(KEY_ENV, {"empty": "", "blank": " \t ", "wrong": wrong}[failure])
    elif failure == "truncated":
        path.write_bytes(backup[:10])
    else:
        envelope = json.loads(backup)
        if failure == "version":
            envelope["version"] = 2
        elif failure == "base64":
            envelope["salt"] = "!" + envelope["salt"]
        else:
            envelope["ciphertext"] = envelope["ciphertext"][4:]
        path.write_text(json.dumps(envelope), encoding="utf-8")

    before = path.read_bytes()
    with (
        pytest.raises(RuntimeError, match=KEY_ENV) as error,
        closing(ControlPlaneManager(state_db_path=db)),
    ):
        pass
    assert path.read_bytes() == before
    diagnostic = "".join(traceback.format_exception(error.value))
    for marker in (original, wrong, record.profile_name, record.api_key):
        assert marker and marker not in diagnostic

    # Only the test restores its intentionally damaged fixture.
    if before != backup:
        path.write_bytes(backup)
    monkeypatch.setenv(KEY_ENV, original)
    with closing(ControlPlaneManager(state_db_path=db)) as reopened:
        assert reopened.broker.vault.get(record.profile_name) == record
    assert path.read_bytes() == backup


@pytest.mark.parametrize("blank", [None, "  "])
def test_fresh_keyless_credentials_are_process_only(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, record: CredentialRecord, blank: str | None
) -> None:
    if blank is None:
        monkeypatch.delenv(KEY_ENV, raising=False)
    else:
        monkeypatch.setenv(KEY_ENV, blank)
    db = tmp_path / "state.sqlite"
    with closing(ControlPlaneManager(state_db_path=db)) as manager:
        vault = manager.broker.vault
        vault.set(record)
        assert vault.list_profiles() == [record.profile_name]
        assert manager.secret_resolver.resolve("vault://" + record.profile_name) == record.api_key
        vault.delete(record.profile_name)
        assert vault.get(record.profile_name) is None
        vault.set(record)
    assert not (tmp_path / "vault.enc").exists()
    with closing(ControlPlaneManager(state_db_path=db)) as reopened:
        assert reopened.broker.vault.list_profiles() == []


def test_read_error_is_redacted_before_state_creation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = tmp_path / "vault.enc"
    path.write_bytes(b"preserve")
    db = tmp_path / "state.sqlite"
    monkeypatch.setenv(KEY_ENV, secrets.token_hex())

    def deny_read(*args, **kwargs):
        raise PermissionError("private diagnostic")

    monkeypatch.setattr(Path, "read_text", deny_read)
    with pytest.raises(RuntimeError, match="permissions") as error:
        ControlPlaneManager(state_db_path=db)
    assert "private diagnostic" not in "".join(traceback.format_exception(error.value))
    assert path.read_bytes() == b"preserve"
    assert not db.exists()


def test_injection_and_keyring_bypass_file_selection(tmp_path: Path) -> None:
    path = tmp_path / "vault.enc"
    path.write_bytes(b"unreadable")
    injected = KeyringVault()
    with closing(ControlPlaneManager(state_db_path=tmp_path / "db", vault=injected)) as manager:
        assert manager.broker.vault is injected
    assert path.read_bytes() == b"unreadable"
    with closing(ControlPlaneManager()) as manager:
        assert isinstance(manager.broker.vault, KeyringVault)
