"""Failure isolation and contention tests for encrypted credential mutations."""

import json
import multiprocessing
import os
import secrets
import traceback
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from pathlib import Path
from threading import Barrier, Event

import pytest

from gtadx.auth import _vault_file
from gtadx.auth.vault import AuthType, CredentialRecord, EncryptedEnvelopeVault, open_local_vault


def _record(name: str, revision: str = "new") -> CredentialRecord:
    return CredentialRecord(profile_name=name, auth_type=AuthType.API_KEY, extra={"rev": revision})


@pytest.fixture
def populated(tmp_path):
    path = tmp_path / "vault.enc"
    key = secrets.token_hex()
    vault = EncryptedEnvelopeVault(path, key)
    vault.set(_record("keep", "old"))
    vault.set(_record("remove"))
    return path, key


@pytest.mark.parametrize("version", [True, 1.0])
def test_version_must_be_integer_one(populated, version):
    path, key = populated
    envelope = json.loads(path.read_bytes())
    envelope["version"] = version
    path.write_text(json.dumps(envelope), encoding="utf-8")
    before = path.read_bytes()
    with pytest.raises(RuntimeError, match="GTADX_VAULT_MASTER_KEY"):
        open_local_vault(path, key)
    assert path.read_bytes() == before


@pytest.mark.parametrize("stage", ["partial", "flush", "fsync", "replace"])
def test_failure_before_replace_preserves_original(populated, monkeypatch, stage):
    path, key = populated
    before = path.read_bytes()
    files = set(path.parent.iterdir())
    private = secrets.token_hex()
    reached = []

    def fail(*args):
        reached.append(stage)
        raise OSError(private)

    original_open = open

    @contextmanager
    def interrupted_open(*args, **kwargs):
        with original_open(*args, **kwargs) as stream:
            if stream.writable():
                write = stream.write

                def partial(data):
                    write(data[:128])
                    fail()

                if stage == "partial":
                    stream.write = partial
                else:
                    stream.flush = fail
            try:
                yield stream
            finally:
                if stream.writable() and stage == "flush":
                    del stream.flush

    with monkeypatch.context() as patch:
        if stage in {"partial", "flush"}:
            patch.setattr("builtins.open", interrupted_open)
            patch.setattr("io.open", interrupted_open)
        else:
            patch.setattr(os, stage, fail)
        with pytest.raises(RuntimeError) as error:
            EncryptedEnvelopeVault(path, key).delete("remove")

    assert reached
    assert path.read_bytes() == before
    assert set(path.parent.iterdir()) == files
    assert private not in "".join(traceback.format_exception(error.value))
    reopened = open_local_vault(path, key)
    assert reopened.get("remove") == _record("remove")
    reopened.delete("remove")
    assert open_local_vault(path, key).list_profiles() == ["keep"]


def test_replacement_is_private_and_synced(populated, monkeypatch):
    path, key = populated
    replace, sync = os.replace, os.fsync
    operations = []

    def check_sync(fd):
        sync(fd)
        operations.append("sync")

    def check_replace(src, dst):
        src = Path(src)
        assert src.parent == path.parent and src != path and Path(dst) == path
        assert json.loads(src.read_bytes())["version"] == 1
        if os.name == "nt":
            import win32api
            import win32con
            import win32security as security

            sd = security.GetFileSecurity(str(src), security.DACL_SECURITY_INFORMATION)
            assert sd.GetSecurityDescriptorControl()[0] & security.SE_DACL_PROTECTED
            acl = sd.GetSecurityDescriptorDacl()
            assert acl.GetAceCount() == 1
            token = security.OpenProcessToken(win32api.GetCurrentProcess(), win32con.TOKEN_QUERY)
            try:
                user, _ = security.GetTokenInformation(token, security.TokenUser)
                assert acl.GetAce(0)[2] == user
            finally:
                token.Close()
        else:
            assert src.stat().st_mode & 0o777 == 0o600
        replace(src, dst)
        operations.append("replace")

    monkeypatch.setattr(os, "replace", check_replace)
    monkeypatch.setattr(os, "fsync", check_sync)
    EncryptedEnvelopeVault(path, key).set(_record("keep"))
    assert operations == ["sync", "replace"] + (["sync"] if os.name == "posix" else [])
    assert open_local_vault(path, key).get("keep") == _record("keep")


def _mutate(path, key, barrier, action):
    vault = EncryptedEnvelopeVault(path, key)
    barrier.wait(timeout=30)
    if action == "delete":
        vault.delete("remove")
    else:
        vault.set(_record(action))


@pytest.mark.parametrize("actions", [("one", "two"), ("delete", "keep")])
@pytest.mark.parametrize("workers", ["processes", "threads"])
def test_overlapping_mutations_survive_reopen(populated, workers, actions):
    path, key = populated
    if workers == "processes":
        ctx = multiprocessing.get_context("spawn")
        barrier = ctx.Barrier(2)
        children = [ctx.Process(target=_mutate, args=(path, key, barrier, a)) for a in actions]
        try:
            for child in children:
                child.start()
            for child in children:
                child.join(timeout=45)
                assert child.exitcode == 0
        finally:
            for child in children:
                if child.is_alive():
                    child.kill()
                    child.join()
    else:
        barrier = Barrier(2)
        with ThreadPoolExecutor(2) as pool:
            futures = [pool.submit(_mutate, path, key, barrier, a) for a in actions]
            for future in futures:
                future.result(timeout=45)

    reopened = open_local_vault(path, key)
    if "delete" in actions:
        assert reopened.list_profiles() == ["keep"]
        assert reopened.get("keep") == _record("keep")
    else:
        assert reopened.list_profiles() == ["keep", "one", "remove", "two"]


def _pause_after_read(path, key, ready, release):
    vault = EncryptedEnvelopeVault(path, key)
    load = vault._load_all

    def pause():
        data = load()
        ready.set()
        if not release.wait(timeout=30):
            raise TimeoutError
        return data

    vault._load_all = pause
    vault.set(_record("paused"))


def test_timeout_and_recovery_after_writer_crash(populated, monkeypatch):
    path, key = populated
    before = path.read_bytes()
    ctx = multiprocessing.get_context("spawn")
    ready, release = ctx.Event(), ctx.Event()
    child = ctx.Process(target=_pause_after_read, args=(path, key, ready, release))
    child.start()
    try:
        assert ready.wait(timeout=30)
        monkeypatch.setattr(_vault_file, "_LOCK_TIMEOUT", 0.1)
        with pytest.raises(TimeoutError, match="vault"):
            EncryptedEnvelopeVault(path, key).delete("remove")
        assert path.read_bytes() == before
    finally:
        child.kill()
        child.join(timeout=10)
    assert not child.is_alive()
    EncryptedEnvelopeVault(path, key).set(_record("after"))
    assert open_local_vault(path, key).list_profiles() == ["after", "keep", "remove"]


def test_directory_sync_failure_reports_visible_change(populated, monkeypatch):
    path, key = populated
    private = secrets.token_hex()

    def fail(directory):
        raise OSError(private)

    monkeypatch.setattr(_vault_file, "_sync_directory", fail)
    with pytest.raises(RuntimeError, match=r"replaced.*durability") as error:
        EncryptedEnvelopeVault(path, key).delete("remove")
    assert private not in "".join(traceback.format_exception(error.value))
    assert open_local_vault(path, key).list_profiles() == ["keep"]


def test_lock_stays_held_across_replacement(populated, monkeypatch):
    path, key = populated
    ready, release = Event(), Event()

    def pause(directory):
        ready.set()
        assert release.wait(timeout=15)

    monkeypatch.setattr(_vault_file, "_sync_directory", pause)
    monkeypatch.setattr(_vault_file, "_LOCK_TIMEOUT", 0.1)
    with ThreadPoolExecutor(1) as pool:
        future = pool.submit(EncryptedEnvelopeVault(path, key).delete, "remove")
        try:
            assert ready.wait(timeout=15)
            assert open_local_vault(path, key).list_profiles() == ["keep"]
            with pytest.raises(TimeoutError, match="vault"):
                EncryptedEnvelopeVault(path, key).set(_record("other"))
        finally:
            release.set()
        future.result()
    assert open_local_vault(path, key).list_profiles() == ["keep"]


def test_exclusive_creation_never_removes_another_temp(populated, monkeypatch):
    path, key = populated
    before = path.read_bytes()
    other = path.with_name(f".{path.name}.collision.tmp")
    other.write_bytes(b"untouched")
    monkeypatch.setattr(secrets, "token_hex", lambda n: "collision")
    with pytest.raises(RuntimeError):
        EncryptedEnvelopeVault(path, key).set(_record("other"))
    assert other.read_bytes() == b"untouched"
    assert path.read_bytes() == before


def test_wrong_key_cannot_mutate_or_block_original_writer(populated):
    path, key = populated
    before = path.read_bytes()
    wrong = secrets.token_hex()
    with pytest.raises(RuntimeError) as error:
        EncryptedEnvelopeVault(path, wrong).set(_record("other"))
    diagnostic = "".join(traceback.format_exception(error.value))
    assert wrong not in diagnostic and key not in diagnostic
    assert path.read_bytes() == before
    EncryptedEnvelopeVault(path, key).set(_record("after"))
    assert open_local_vault(path, key).list_profiles() == ["after", "keep", "remove"]
