FROM ghcr.io/astral-sh/uv:0.11.21@sha256:ff07b86af50d4d9391d9daf4ff89ce427bc544f9aae87057e69a1cc0aa369946 AS uv
FROM python:3.12-slim-bookworm
WORKDIR /app
COPY --from=uv /uv /usr/local/bin/uv
COPY pyproject.toml uv.lock ./
RUN uv sync --locked --no-dev --group collector --no-install-project --no-cache
COPY src/ src/
ENV PYTHONPATH=/app/src PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 REPLAY_MODE=false
USER 65532:65532
ENTRYPOINT ["/app/.venv/bin/gunicorn", "--bind=0.0.0.0:8080", "--no-control-socket", "--workers=1", "--timeout=110", "nordic_grid.collector:app"]
