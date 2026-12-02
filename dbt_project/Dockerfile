FROM ghcr.io/astral-sh/uv:0.11.21@sha256:ff07b86af50d4d9391d9daf4ff89ce427bc544f9aae87057e69a1cc0aa369946 AS uv
FROM python:3.12-slim-bookworm
COPY --from=uv /uv /usr/local/bin/uv
WORKDIR /opt/dbt
COPY pyproject.toml uv.lock ./
RUN uv sync --locked --no-install-project --no-dev
ENV PATH="/opt/dbt/.venv/bin:${PATH}" DBT_PROFILES_DIR=/project DBT_SEND_ANONYMOUS_USAGE_STATS=false
WORKDIR /project
ENTRYPOINT ["dbt"]
CMD ["build"]
