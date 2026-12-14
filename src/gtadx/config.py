"""Cloud-agnostic 12-Factor runtime configuration resolved purely from GTADX_* env vars."""

from __future__ import annotations

import os
import re
import tempfile
from dataclasses import dataclass
from pathlib import Path

_MEM_LIMIT_RE = re.compile(r"^\d+\s*(?:B|KB|MB|GB|TB|KIB|MIB|GIB|TIB)$", re.IGNORECASE)


def _parse_bool_env(name: str, default: bool) -> bool:
    raw = os.environ.get(name)
    if raw is None or not raw.strip():
        return default
    val = raw.strip().lower()
    if val in {"1", "true", "yes", "on"}:
        return True
    if val in {"0", "false", "no", "off"}:
        return False
    return default


def _parse_int_env(name: str, default: int, *, minimum: int, maximum: int) -> int:
    raw = os.environ.get(name)
    if raw is None or not raw.strip():
        return default
    try:
        parsed = int(raw.strip())
    except ValueError:
        return default
    return max(minimum, min(maximum, parsed))


def _parse_list_env(name: str) -> list[str]:
    raw = os.environ.get(name, "").strip()
    if not raw:
        return []
    return [item.strip() for item in raw.split(",") if item.strip()]


@dataclass(frozen=True)
class RuntimeSettings:
    """Vendor-neutral runtime settings governing storage, memory, security, and isolation."""

    env: str
    is_production: bool
    state_db_path: Path
    temp_dir: Path
    duckdb_memory_limit: str
    duckdb_threads: int
    allow_private_network: bool
    max_upload_mb: int
    max_connections_per_session: int
    max_session_storage_mb: int
    session_ttl_seconds: int
    cors_origins: list[str]
    access_passcode: str
    vault_master_key: str
    api_token: str
    public_base_url: str = ""
    stage_concurrency: int = 8

    @property
    def max_upload_bytes(self) -> int:
        return self.max_upload_mb * 1024 * 1024

    @property
    def max_session_storage_bytes(self) -> int:
        return self.max_session_storage_mb * 1024 * 1024

    @property
    def duckdb_spill_dir(self) -> Path:
        return self.temp_dir / "duckdb_spill"

    @classmethod
    def from_env(cls) -> RuntimeSettings:
        """Build settings exclusively from vendor-neutral GTADX_* environment variables."""
        raw_env = os.environ.get("GTADX_ENV", "development").strip().lower()
        is_prod = raw_env in {"production", "prod"}
        env_label = "production" if is_prod else "development"

        default_base_tmp = Path(tempfile.gettempdir()) / "gtadx"

        raw_temp_dir = os.environ.get("GTADX_TEMP_DIR", "").strip()
        temp_dir = Path(raw_temp_dir) if raw_temp_dir else (default_base_tmp / "staging")

        raw_state_db = os.environ.get("GTADX_STATE_DB", "").strip()
        if raw_state_db:
            state_db_path = Path(raw_state_db)
        elif is_prod:
            state_db_path = default_base_tmp / "state.sqlite"
        else:
            state_db_path = Path(".gtadx/state.sqlite")

        default_mem = "200MB" if is_prod else "512MB"
        raw_mem = os.environ.get("GTADX_DUCKDB_MEMORY_LIMIT", "").strip()
        if raw_mem and _MEM_LIMIT_RE.match(raw_mem):
            duckdb_memory_limit = re.sub(r"\s+", "", raw_mem).upper()
        else:
            duckdb_memory_limit = default_mem

        duckdb_threads = _parse_int_env(
            "GTADX_DUCKDB_THREADS",
            1 if is_prod else 2,
            minimum=1,
            maximum=32,
        )
        allow_private_network = _parse_bool_env(
            "GTADX_ALLOW_PRIVATE_NETWORK",
            not is_prod,
        )
        max_upload_mb = _parse_int_env(
            "GTADX_MAX_UPLOAD_MB",
            25 if is_prod else 50,
            minimum=1,
            maximum=1024,
        )
        max_connections_per_session = _parse_int_env(
            "GTADX_MAX_CONNECTIONS_PER_SESSION",
            8,
            minimum=1,
            maximum=100,
        )
        max_session_storage_mb = _parse_int_env(
            "GTADX_MAX_SESSION_STORAGE_MB",
            100,
            minimum=5,
            maximum=4096,
        )
        session_ttl_seconds = _parse_int_env(
            "GTADX_SESSION_TTL_SECONDS",
            1800,
            minimum=30,
            maximum=86400,
        )
        cors_origins = _parse_list_env("GTADX_CORS_ORIGINS")
        access_passcode = os.environ.get("GTADX_ACCESS_PASSCODE", "").strip()
        vault_master_key = os.environ.get("GTADX_VAULT_MASTER_KEY", "").strip()
        api_token = os.environ.get("GTADX_API_TOKEN", "").strip()
        public_base_url = os.environ.get("GTADX_PUBLIC_BASE_URL", "").strip().rstrip("/")
        stage_concurrency = _parse_int_env(
            "GTADX_STAGE_CONCURRENCY",
            8,
            minimum=1,
            maximum=32,
        )

        return cls(
            env=env_label,
            is_production=is_prod,
            state_db_path=state_db_path,
            temp_dir=temp_dir,
            duckdb_memory_limit=duckdb_memory_limit,
            duckdb_threads=duckdb_threads,
            allow_private_network=allow_private_network,
            max_upload_mb=max_upload_mb,
            max_connections_per_session=max_connections_per_session,
            max_session_storage_mb=max_session_storage_mb,
            session_ttl_seconds=session_ttl_seconds,
            cors_origins=cors_origins,
            access_passcode=access_passcode,
            vault_master_key=vault_master_key,
            api_token=api_token,
            public_base_url=public_base_url,
            stage_concurrency=stage_concurrency,
        )
