"""Pluggable credential storage backends for GT-ADX."""

from __future__ import annotations

import base64
import contextlib
import json
import os
import re
from collections.abc import Callable
from enum import StrEnum
from pathlib import Path
from typing import Protocol

import keyring
from cryptography.exceptions import InvalidTag
from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from cryptography.hazmat.primitives.kdf.pbkdf2 import PBKDF2HMAC
from pydantic import BaseModel, Field

from gtadx.auth._vault_file import mutation_lock, replace_envelope


class AuthType(StrEnum):
    """Supported authentication credential modalities."""

    API_KEY = "api_key"
    BEARER = "bearer"
    DB_URI = "db_uri"
    OAUTH2 = "oauth2"
    CLIENT_CREDENTIALS = "client_credentials"
    JWT_BEARER = "jwt_bearer"


_HEADER_NAME_RE = re.compile(r"^[!#$%&'*+\-.^_`|~0-9A-Za-z]{1,128}$")


def validate_header_name(header_name: str) -> str:
    """Validate an outbound HTTP header name strictly against RFC 9110 tokens (blocks CRLF)."""
    cleaned = header_name.strip()
    if not cleaned or any(ch in header_name for ch in ("\r", "\n", "\x00")):
        raise ValueError("Custom header name contains invalid characters.")
    if cleaned != header_name or not _HEADER_NAME_RE.match(cleaned):
        raise ValueError(
            "Custom header name must be a valid HTTP header token without whitespace or ':'."
        )
    return cleaned


def validate_http_credential_value(value: str, field_label: str = "Credential") -> str:
    """Validate that a raw HTTP token, API key, or secret contains only printable ASCII."""
    cleaned = value.strip()
    if not cleaned or any(
        ch in ("\r", "\n") or ord(ch) < 32 or ord(ch) > 126 for ch in cleaned
    ):
        raise ValueError(
            "Access token or credential contains invalid characters, line breaks, or terminal "
            "borders. Copy only the raw token text and try again."
        )
    return cleaned


class CredentialRecord(BaseModel):
    """Stored credential profile (never serialized into git-tracked manifests)."""

    profile_name: str
    auth_type: AuthType
    access_token: str | None = None
    refresh_token: str | None = None
    expires_at_epoch: float | None = None
    api_key: str | None = None
    header_name: str = "Authorization"
    header_prefix: str = "Bearer"
    db_uri: str | None = None
    client_id: str | None = None
    client_secret: str | None = None
    token_url: str | None = None
    auth_url: str | None = None
    redirect_uri: str | None = None
    scopes: list[str] = Field(default_factory=list)
    subject_token: str | None = None
    secret_ref: str | None = None
    extra: dict[str, str] = Field(default_factory=dict)


class SecretResolutionError(RuntimeError):
    """Raised when a pluggable secret reference URI cannot be resolved."""


SecretProviderHook = Callable[[str], str | None]


class SecretReferenceResolver:
    """Resolves pluggable Secret Reference URIs (env://, vault://, aws-sm://, azure-kv://, gcp-sm://).

    Never logs or caches resolved secret material beyond the active request scope.
    """

    CLOUD_SCHEMES = ("aws-sm", "azure-kv", "gcp-sm")

    def __init__(self, vault: SecretVault | None = None) -> None:
        self._vault = vault
        self._hooks: dict[str, SecretProviderHook] = {}

    def register_provider(self, scheme: str, provider: SecretProviderHook) -> None:
        """Register an external enterprise vault resolver (e.g., aws-sm, azure-kv, gcp-sm)."""
        normalized = scheme.strip().lower().rstrip(":/")
        self._hooks[normalized] = provider

    @staticmethod
    def is_secret_ref(value: str | None) -> bool:
        """Return True if value looks like a supported scheme://path reference URI."""
        return bool(value and "://" in value)

    def validate_ref(self, secret_ref: str) -> tuple[str, str]:
        """Parse and validate syntax of a secret reference URI into (scheme, target)."""
        if "://" not in secret_ref:
            raise SecretResolutionError(
                f"Invalid secret_ref {secret_ref!r}: expected scheme://path format "
                "(e.g. env://OPENROUTER_API_KEY, vault://profile, aws-sm://secret-id)"
            )
        scheme, target = secret_ref.split("://", 1)
        scheme = scheme.strip().lower()
        target = target.strip()
        supported = {"env", "vault", "keyring", *self.CLOUD_SCHEMES, *self._hooks.keys()}
        if scheme not in supported or not target:
            raise SecretResolutionError(
                f"Unsupported or empty secret_ref scheme {scheme!r}; "
                f"supported schemes: {sorted(supported)}"
            )
        return scheme, target

    def resolve(self, secret_ref: str) -> str | None:
        """Resolve secret_ref to a plaintext secret without persisting raw values."""
        scheme, target = self.validate_ref(secret_ref)
        if scheme in self._hooks:
            return self._hooks[scheme](target)
        if scheme == "env":
            val = os.environ.get(target)
            return val if val else None
        if scheme in {"vault", "keyring"}:
            if self._vault is None:
                return None
            rec = self._vault.get(target)
            if rec is None:
                return None
            return rec.api_key or rec.access_token or rec.db_uri
        raise SecretResolutionError(
            f"Cloud vault scheme '{scheme}://' requires a registered enterprise provider hook"
        )


class SecretVault(Protocol):
    """Backend protocol for reading and writing credential records."""

    def get(self, profile_name: str) -> CredentialRecord | None:
        """Fetch a credential profile by name."""

    def set(self, record: CredentialRecord) -> None:
        """Persist or update a credential profile."""

    def delete(self, profile_name: str) -> None:
        """Remove a credential profile."""

    def list_profiles(self) -> list[str]:
        """List stored profile names."""


class MemoryVault:
    """Manager-local credentials for a fresh installation without a master key."""

    def __init__(self) -> None:
        self._records: dict[str, CredentialRecord] = {}

    def get(self, profile_name: str) -> CredentialRecord | None:
        record = self._records.get(profile_name)
        return record.model_copy(deep=True) if record is not None else None

    def set(self, record: CredentialRecord) -> None:
        self._records[record.profile_name] = record.model_copy(deep=True)

    def delete(self, profile_name: str) -> None:
        self._records.pop(profile_name, None)

    def list_profiles(self) -> list[str]:
        return sorted(self._records)


class KeyringVault:
    """OS Keyring-backed SecretVault for local developer environments."""

    _INDEX_KEY = "__gtadx_profile_index__"

    def __init__(self, service_name: str = "gtadx") -> None:
        self.service_name = service_name

    def get(self, profile_name: str) -> CredentialRecord | None:
        raw = keyring.get_password(self.service_name, profile_name)
        if not raw:
            return None
        return CredentialRecord.model_validate_json(raw)

    def set(self, record: CredentialRecord) -> None:
        keyring.set_password(
            self.service_name,
            record.profile_name,
            record.model_dump_json(),
        )
        profiles = set(self.list_profiles())
        profiles.add(record.profile_name)
        keyring.set_password(
            self.service_name,
            self._INDEX_KEY,
            json.dumps(sorted(profiles)),
        )

    def delete(self, profile_name: str) -> None:
        with contextlib.suppress(keyring.errors.PasswordDeleteError):
            keyring.delete_password(self.service_name, profile_name)
        profiles = [p for p in self.list_profiles() if p != profile_name]
        keyring.set_password(self.service_name, self._INDEX_KEY, json.dumps(profiles))

    def list_profiles(self) -> list[str]:
        raw = keyring.get_password(self.service_name, self._INDEX_KEY)
        if not raw:
            return []
        return list(json.loads(raw))


class EncryptedEnvelopeVault:
    """AES-256-GCM + PBKDF2-SHA256 encrypted file vault for headless/server deployments."""

    def __init__(self, vault_path: Path, master_key: str) -> None:
        if not master_key or not master_key.strip():
            raise ValueError("EncryptedEnvelopeVault requires a non-empty master_key")
        self.vault_path = vault_path
        self._master_key = master_key.encode("utf-8")

    @staticmethod
    def _derive_key(master_key: bytes, salt: bytes) -> bytes:
        kdf = PBKDF2HMAC(
            algorithm=hashes.SHA256(),
            length=32,
            salt=salt,
            iterations=200_000,
        )
        return kdf.derive(master_key)

    def _load_all(self) -> dict[str, dict[str, object]]:
        try:
            raw = self.vault_path.read_text(encoding="utf-8")
        except FileNotFoundError:
            if self.vault_path.is_symlink():
                raise
            return {}
        envelope = json.loads(raw)
        if (
            not isinstance(envelope, dict)
            or type(envelope.get("version")) is not int
            or envelope.get("version") != 1
            or envelope.get("kdf") != "pbkdf2-sha256"
            or envelope.get("cipher") != "aes-256-gcm"
        ):
            raise ValueError("Unsupported vault envelope")
        salt = base64.b64decode(envelope["salt"], validate=True)
        nonce = base64.b64decode(envelope["nonce"], validate=True)
        ciphertext = base64.b64decode(envelope["ciphertext"], validate=True)
        key = self._derive_key(self._master_key, salt)
        plaintext = AESGCM(key).decrypt(nonce, ciphertext, b"gtadx-vault-v1")
        return dict(json.loads(plaintext.decode("utf-8")))

    def _save_all(self, data: dict[str, dict[str, object]]) -> None:
        salt = os.urandom(16)
        nonce = os.urandom(12)
        key = self._derive_key(self._master_key, salt)
        plaintext = json.dumps(data, sort_keys=True).encode("utf-8")
        ciphertext = AESGCM(key).encrypt(nonce, plaintext, b"gtadx-vault-v1")
        envelope = {
            "version": 1,
            "kdf": "pbkdf2-sha256",
            "cipher": "aes-256-gcm",
            "salt": base64.b64encode(salt).decode("ascii"),
            "nonce": base64.b64encode(nonce).decode("ascii"),
            "ciphertext": base64.b64encode(ciphertext).decode("ascii"),
        }
        replace_envelope(self.vault_path, json.dumps(envelope, indent=2).encode("utf-8"))

    def get(self, profile_name: str) -> CredentialRecord | None:
        data = self._load_all()
        entry = data.get(profile_name)
        if entry is None:
            return None
        return CredentialRecord.model_validate(entry)

    def set(self, record: CredentialRecord) -> None:
        with mutation_lock(self.vault_path):
            data = self._load_all()
            data[record.profile_name] = record.model_dump(mode="json")
            self._save_all(data)

    def delete(self, profile_name: str) -> None:
        with mutation_lock(self.vault_path):
            data = self._load_all()
            if profile_name in data:
                del data[profile_name]
                self._save_all(data)

    def list_profiles(self) -> list[str]:
        return sorted(self._load_all().keys())


def open_local_vault(path: Path, master_key: str) -> SecretVault:
    """Authenticate existing credentials before opening any control-plane state."""
    try:
        if not master_key or not master_key.strip():
            try:
                path.lstat()
            except FileNotFoundError:
                return MemoryVault()
            raise RuntimeError(
                "Existing vault.enc requires the original GTADX_VAULT_MASTER_KEY. "
                "Configure it and restart. The file was left unchanged."
            )
        vault = EncryptedEnvelopeVault(path, master_key)
        vault.list_profiles()
        return vault
    except (OSError, InvalidTag, ValueError, KeyError, TypeError, RecursionError):
        raise RuntimeError(
            "Cannot open vault.enc. Check file permissions and the original "
            "GTADX_VAULT_MASTER_KEY. If damaged, recover from a trusted backup. "
            "The file was left unchanged."
        ) from None
