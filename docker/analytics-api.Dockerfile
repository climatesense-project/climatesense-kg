FROM ghcr.io/astral-sh/uv:python3.11-bookworm-slim AS builder

ENV UV_COMPILE_BYTECODE=1 UV_LINK_MODE=copy
ENV UV_PYTHON_DOWNLOADS=0

WORKDIR /app
RUN --mount=type=cache,target=/root/.cache/uv \
    --mount=type=bind,source=services/analytics_api/pyproject.toml,target=services/analytics_api/pyproject.toml \
    --mount=type=bind,source=services/analytics_api/uv.lock,target=services/analytics_api/uv.lock \
    cd services/analytics_api && uv sync --locked --no-install-project --no-dev

COPY services/analytics_api/ /app/services/analytics_api/
RUN --mount=type=cache,target=/root/.cache/uv \
    cd services/analytics_api && uv sync --locked --no-dev --no-editable

FROM python:3.11-slim-bookworm AS runtime

WORKDIR /app

COPY --from=builder /app/services/analytics_api/.venv /app/.venv

ENV PATH="/app/.venv/bin:$PATH"

ENV PYTHONUNBUFFERED=1

EXPOSE 8000

CMD ["uvicorn", "analytics_api.main:app", "--host", "0.0.0.0", "--port", "8000"]
