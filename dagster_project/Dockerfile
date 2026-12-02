FROM spark
USER root
WORKDIR /opt/grid
RUN uv sync --locked --no-dev --no-install-project --group dagster
COPY dbt_project/pyproject.toml dbt_project/uv.lock /opt/dbt/
RUN uv sync --directory /opt/dbt --locked --no-dev --no-install-project --python /usr/local/bin/python3.12
ENV PATH="/opt/grid/.venv/bin:${PATH}" DAGSTER_HOME=/opt/dagster DBT_SEND_ANONYMOUS_USAGE_STATS=false
RUN install -d -o spark -g spark /opt/dagster
COPY --chown=spark:spark dagster_project/dagster.yaml /opt/dagster/dagster.yaml
USER 185
ENTRYPOINT ["dagster"]
CMD ["dev", "-h", "0.0.0.0", "-m", "nordic_grid.orchestration"]
