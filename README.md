# Nordic Grid Lakehouse

Phase 1 of a Swedish electricity market lakehouse. Inspect real reserve and weather data, replay settlement corrections without credentials, or start a local Iceberg catalog, Spark Thrift Server and Kafka-compatible broker. See [the architecture](ARCHITECTURE.md) for the revision contract and planned data flow.

## Run locally

From the repository root, with uv and Docker Compose installed and the Linux Docker engine running:

```sh
uv sync --locked
uv run --locked ruff check .
uv run --locked ruff format --check .
uv run --locked mypy
uv run --locked pytest
docker compose config --quiet
docker compose up -d --build
uv run --locked python docker/smoke.py
uv run --locked python -m nordic_grid.ingestion.replay_fixtures
docker compose down
```

The commands work in PowerShell and POSIX shells. GNU Make equivalents are `make setup check up smoke replay down` (run in that order). The first build downloads the Spark base image, Python and two Iceberg JARs. Smoke checks verify the warehouse bucket, Kafka metadata, catalog config and a Thrift SQL catalog query. MinIO Console uses localhost port 9001, Redpanda Console defaults to 18080 and host Kafka clients use localhost:19092. Local defaults are in [.env.example](.env.example). Copy it to `.env` to override them. Ordinary teardown preserves the volumes.

## Sources

- **SvK.** `fetch_reserves(client, zone)` iterates the zonal mFRR capacity dataset in bounded pages. Compatible zonal reserve resources can be selected by ID. Each typed row exposes price, volume and source units. The dataset omits publication time and interval end. To convert a row, supply verified publication time, duration and market stage to `row.records(...)`. Raw rows remain inspectable when that metadata is unavailable. [SvK API guide](https://data.svk.se/blog/api_guide)
- **SMHI.** `fetch_observations(client, zone)` reads the latest day of hourly temperature, wind and global irradiance. `fetch_forecast(client, zone)` reads the first 24 SNOW1g temperature and wind time steps. Observations use the dataset's update time as a snapshot assertion and retain its quality flag. Forecasts use publication time. Hourly point samples use the timestamp as the start of an analysis bucket. Irradiance uses the preceding hour. SE1–SE4 use Luleå, Sundsvall, Stockholm and Malmö respectively. The SE2 and SE4 irradiance proxies are Östersund and Lund. [Observation API](https://opendata.smhi.se/metobs/examples) · [Forecast API](https://opendata.smhi.se/metfcst/snow1gv1/examples)
- **ENTSO-E.** `fetch` accepts a product, zone and UTC window of up to 24 hours. Supply a destination zone or EIC for directional physical flows. Products cover day-ahead prices, wind/solar forecasts by production type, actual generation by type, physical flows, imbalance prices and volumes. Document creation time is the assertion clock for the returned publication. Day-ahead clearing is grouped in the forward-looking forecast stage. Settlement data without final status stays preliminary. [Transparency Platform API](https://transparencyplatform.zendesk.com/hc/en-us/articles/14613479392532-Web-Service-Integration-Guide)

## Reproduce a late correction

```python
import httpx
from nordic_grid.ingestion.entsoe_client import Product, fetch
from nordic_grid.ingestion.replay_fixtures import START, END

with httpx.Client() as client:
    rows = fetch(client, Product.PRICE, "SE3", START, END)
for row in rows:
    print(row.revision_type, row.value, row.asserted_at_utc, row.ingested_at_utc)
```

Replay is the default and uses the quarter-hour beginning 2025-10-26 01:00 UTC, the second occurrence of 02:00 in Stockholm. The returned order is receipt order. Use `max(rows, key=lambda row: row.revision_order)` to identify the newest assertion. For live ENTSO-E reads, set `REPLAY_MODE=false` and `ENTSOE_API_KEY` in the environment or use `uv run --env-file .env`. SvK and SMHI always read their public APIs when invoked. Pytest uses mocked transports.
