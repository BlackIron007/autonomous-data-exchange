# Multi-stage cloud-agnostic backend image (single Uvicorn worker for ZDR in-process state)
FROM ghcr.io/astral-sh/uv:python3.12-bookworm-slim AS builder

WORKDIR /app
ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy

COPY pyproject.toml uv.lock README.md ./
RUN uv sync --frozen --no-dev --no-install-project

COPY src ./src
RUN uv sync --frozen --no-dev


FROM python:3.12-slim-bookworm AS runtime

WORKDIR /app

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PATH="/app/.venv/bin:$PATH" \
    PYTHONPATH="/app/src" \
    GTADX_ENV="production" \
    GTADX_STATE_DB="/tmp/gtadx/state.sqlite" \
    GTADX_TEMP_DIR="/tmp/gtadx/staging" \
    GTADX_DUCKDB_MEMORY_LIMIT="200MB" \
    GTADX_DUCKDB_THREADS="1" \
    GTADX_ALLOW_PRIVATE_NETWORK="false" \
    GTADX_MAX_UPLOAD_MB="25" \
    GTADX_MAX_CONNECTIONS_PER_SESSION="8" \
    GTADX_MAX_SESSION_STORAGE_MB="100" \
    GTADX_SESSION_TTL_SECONDS="1800"

RUN groupadd --system gtadx && useradd --system --gid gtadx --create-home gtadx \
    && mkdir -p /tmp/gtadx/staging \
    && chown -R gtadx:gtadx /app /tmp/gtadx

COPY --from=builder --chown=gtadx:gtadx /app/.venv /app/.venv
COPY --from=builder --chown=gtadx:gtadx /app/src /app/src
COPY --chown=gtadx:gtadx pyproject.toml README.md ./

USER gtadx

EXPOSE 8000

HEALTHCHECK --interval=30s --timeout=5s --start-period=15s --retries=3 \
    CMD python -c "import os, urllib.request; urllib.request.urlopen(f'http://127.0.0.1:{os.environ.get(\"PORT\", \"8000\")}/health/live', timeout=4)"

CMD ["sh", "-c", "exec uvicorn gtadx.api.app:app --host 0.0.0.0 --port ${PORT:-8000} --workers 1 --proxy-headers"]
