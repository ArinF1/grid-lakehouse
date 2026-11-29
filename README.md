# Nordic Grid Lakehouse

A Swedish electricity market lakehouse. Phase 1 provides the source adapters, UTC revision contract and local services. Phase 2 ingests assertions into Bronze Iceberg tables through Redpanda or a batch job. [Architecture and revision contract](ARCHITECTURE.md)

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
uv run --locked python -m nordic_grid.streaming.producer
docker compose run --rm bronze src/nordic_grid/streaming/bronze.py stream
docker compose run --rm bronze src/nordic_grid/streaming/bronze.py batch
uv run --locked python docker/e2e.py
docker compose down
```

Run these commands in PowerShell or a POSIX shell. The first build downloads Spark, Python, the Iceberg and Kafka connector JARs, and the locked Python runtime dependencies. The smoke check covers the warehouse bucket, Kafka metadata, catalog config and a Thrift SQL catalog query. MinIO Console uses localhost port 9001, Redpanda Console defaults to 18080 and host Kafka clients use localhost:19092. Copy the local defaults to `.env` to override them. Ordinary teardown preserves the volumes. [Local defaults](.env.example)

## Bronze ingestion

The producer publishes all 31 fixture assertions in receipt order to partition 0 of `grid-assertions`, using each `record_hash` as the Kafka message key. The stream drains the available offsets in micro-batches of up to eight records and exits. Repeating the command resumes from the named checkpoint volume. To keep consuming new messages, run one following stream per checkpoint.

```sh
docker compose run --rm bronze src/nordic_grid/streaming/bronze.py stream --follow
```

The batch command above reads the same fixtures directly. To load your own newline-delimited GridRecord JSON, place `assertions.jsonl` in the current directory and mount it read-only.

```sh
docker compose run --rm -v "./assertions.jsonl:/tmp/assertions.jsonl:ro" bronze src/nordic_grid/streaming/bronze.py batch --input /tmp/assertions.jsonl
```

Both writers validate the contract and merge by hash into `grid.bronze.<source>`. Each source's table is created on first use. Repeated hashes within a batch contribute the earliest receipt in that batch. A previously stored hash keeps its original receipt. Distinct revisions keep their own rows, with UTC timestamps and fixed-point values. Small micro-batches and a 64 KiB target produce small Parquet files for the replay.

With the stack running after ingestion, compare the row count with the distinct hash count, then inspect the settlement revisions in receipt order. A fixture-only table has 31 rows and 31 hashes.

```sh
docker compose exec -T spark-iceberg /opt/spark/bin/beeline -u jdbc:hive2://localhost:10000/default -e "SELECT COUNT(*) AS rows, COUNT(DISTINCT record_hash) AS hashes FROM grid.bronze.entsoe"
docker compose exec -T spark-iceberg /opt/spark/bin/beeline -u jdbc:hive2://localhost:10000/default -e "SELECT revision_type, value, asserted_at_utc, ingested_at_utc FROM grid.bronze.entsoe WHERE bidding_zone='SE3' AND metric='imbalance_price' ORDER BY ingested_at_utc"
```

The Docker end-to-end check uses a fresh topic, namespace and checkpoint. It publishes the full fixture twice, seeds Bronze with two receipts for one hash, drains the stream, replays the batch and restarts the stream. It compares all stored fields with the 31 original assertions, checks data file sizes and removes its test data.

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
