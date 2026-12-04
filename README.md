# Nordic Grid Lakehouse

A Swedish electricity market lakehouse. Bronze collects source assertions, Silver preserves their revision history, and Gold turns that history into reports on forecast error, imbalance settlements and price differences across borders. [Architecture and revision contract](ARCHITECTURE.md)

## Deployed GCP collector

The private Cloud Run service `grid-collector` in project `nordic-grid-arin-collector`, region `us-central1`, collects live data while your computer is off. Cloud Scheduler calls it at :45 UTC for the upcoming SE3 forecast and at :15 UTC for the previous hour's actual and market inputs. Each successful tick writes one JSONL object to `gs://nordic-grid-arin-collector-captures/captures/`. A conditional create protects the first successful snapshot of a tick. The adapter timestamps each source response on receipt. Importing it days later preserves that receipt.

To catch up local reports, start Docker Desktop and run this in PowerShell from the repository root with the signed-in gcloud account that can read the bucket:

```powershell
.\cloud\import.ps1
```

The script syncs new objects to the ignored `.cloud-captures` folder, starts local Spark and runs the Dagster `import_cloud_captures` job. It validates the downloaded records and merges them into live Bronze and Silver, then rebuilds live Gold. Rerunning the import matches existing assertion hashes. Use the Phase 5 SQL commands below to inspect Silver and Gold. Local collection schedules can stay paused. For newly published settlements, the existing manual reconciliation job can revisit an older partition.

Inspect or pause both cloud schedules without changing your active gcloud project:

```powershell
$project = 'nordic-grid-arin-collector'
gcloud scheduler jobs list --project=$project --location=us-central1
gcloud storage ls "gs://nordic-grid-arin-collector-captures/captures/"
foreach ($job in 'grid-forecast','grid-actual') {
    gcloud scheduler jobs pause $job --project=$project --location=us-central1
}
```

Use `resume` in place of `pause` to restart collection. To test a single capture, run `gcloud scheduler jobs run grid-forecast --project=$project --location=us-central1` and check for the resulting object. Scheduler can send the next cron timestamp on a forced run. The collector uses that tick's delivery partition and saves early captures separately so the regular tick can record an updated forecast. Both store the real response receipt. A source outage or missing forecast fails the request and permits one retry. Cloud Run and Scheduler logs record the outcome. The service uses a Secret Manager version for the ENTSO-E token and a runtime identity with bucket object-creation permission.

Cloud Run uses request-based billing, zero idle instances, at most one instance, 0.25 vCPU and 256 MiB. Each Scheduler attempt has a five-minute deadline so the six sequential post-delivery source requests have time to complete. The worker times out at 285 seconds and Cloud Run at 290. The project has a 10 SEK monthly billing alert. Actual charges depend on usage and free allowances shared across the billing account. The registry cleanup policy keeps two recent releases. Stored snapshots accumulate until removed by the operator.

GitHub Actions runs Ruff, strict mypy, pytest and the Docker Dagster/Spark/dbt fixture check. A successful push to `main` builds and boots the small collector image, authenticates to GCP via Workload Identity Federation, pushes it to Artifact Registry and updates Cloud Run to that image digest. The trust rule is limited to this repository, workflow and branch. Cloud credentials and the ENTSO-E token are unnecessary for pull requests.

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

## Silver revision history

From the repository root in PowerShell, start the catalog, MinIO and Thrift. The batch command loads the fixture into Bronze and is safe to repeat. Run the Silver job after each Bronze load.

```powershell
docker compose up -d --build spark-iceberg
docker compose run --rm --no-deps bronze src/nordic_grid/streaming/bronze.py batch
docker compose run --rm silver
```

`grid.silver.assertions` holds one row per distinct assertion across all available Bronze sources. To reconstruct what the source had published by T, filter on `asserted_at_utc <= T`. To reconstruct what the lakehouse had received by T, filter on `ingested_at_utc <= T`. Apply the cutoff **before** ranking. Rank 1 contains the latest eligible publication for each series and delivery interval. Tied payloads share a rank and each has `ordering_conflict = true`. All timestamps below are UTC. [Ranking SQL](sql/silver_revisions.sql)

The following commands query the stored SE3 fixture through Spark Thrift. The history query includes all ranks. The receipt examples also show every eligible row, so a late preliminary cannot hide behind a higher-ranked final.

```powershell
$ranked = Get-Content -Raw .\sql\silver_revisions.sql
function Read-Settlement([string]$cutoff, [switch]$Latest) {
    $winner = if ($Latest) { 'WHERE revision_rank = 1' } else { '' }
    $sql = @"
WITH eligible AS (
    SELECT * FROM grid.silver.assertions
    WHERE source = 'entsoe' AND bidding_zone = 'SE3' AND metric = 'imbalance_price'
      AND series = 'A04' AND event_start_utc = TIMESTAMP '2025-10-26 01:00:00'
      AND event_end_utc = TIMESTAMP '2025-10-26 01:15:00' AND ($cutoff)
), ranked AS ($ranked)
SELECT revision_type, source_revision, value, unit, asserted_at_utc, ingested_at_utc,
       revision_rank, ordering_conflict
FROM ranked $winner ORDER BY revision_rank, record_hash
"@
    docker compose exec -T spark-iceberg /opt/spark/bin/beeline -u jdbc:hive2://localhost:10000/default --outputformat=tsv2 -e $sql
}
Read-Settlement 'TRUE'
Read-Settlement 'TRUE' -Latest
Read-Settlement "asserted_at_utc <= TIMESTAMP '2025-10-27 00:00:00'" -Latest
Read-Settlement "ingested_at_utc <= TIMESTAMP '2025-10-27 00:00:00'"
Read-Settlement "ingested_at_utc <= TIMESTAMP '2025-10-28 02:00:00'"
```

After both receipts, the current price is the final **63.82 EUR/MWh**. At midnight on October 27 the source had published the preliminary **66.36 EUR/MWh**, and the lakehouse had received zero rows. By 02:00 on October 28 the lakehouse had received only the final. The preliminary arrived at 03:10.

To reproduce the arrivals separately, run the acceptance check against the running stack. It creates fresh Bronze and Silver namespaces, loads the final, runs Silver, then loads the preliminary and runs Silver again. It checks the stored fields and both clocks through a separate Thrift session after each merge, repeats Silver on unchanged Bronze, compares the results and removes its test tables.

```powershell
uv sync --locked
uv run --locked python docker/e2e_silver.py
```

## Gold market reports (Phase 4)

From the repository root in PowerShell, run the **Silver revision history** commands above to load the replay. Build the local dbt client once, then build the Gold Iceberg tables and test them against the fixture.

```powershell
docker compose build gold
docker compose run --rm --no-deps gold build --vars 'check_replay: true'
```

| Report in `grid.gold` | What a row tells you |
|---|---|
| `generation_forecast_error` | Latest actual minus the forecast available at delivery start, in MW, for the same source, zone, production type and UTC interval. Both publication and receipt must be at or before that interval's start. |
| `imbalance` | Latest settlement price or volume, with its product or direction, original unit, revision type and publication time. |
| `border_congestion` | Physical flow in MW and destination minus origin day-ahead price in EUR/MWh. A spread measures price separation. Establishing a binding network constraint also requires capacity or constraint data. |

Missing or incompatible inputs give null measurements. If distinct eligible payloads tie for latest, Gold flags the ambiguity and leaves the affected value null. Silver retains each candidate, including forecasts received after delivery started. The border report also flags multiple auctions for a zone and interval. It compares exact delivery intervals.

### Load a live hour

Set `REPLAY_MODE=false` and `ENTSOE_API_KEY` in the Git-ignored root `.env`. With Spark Thrift running, the following commands fetch one hour from ENTSO-E, load it into separate `bronze_live` and `silver_live` namespaces, and build the reports in `grid.gold_live`. The loader requests SE3 prices, generation forecasts and actuals, imbalance prices and volumes, the SE3-to-SE4 physical flow, and the SE4 comparison price. The argument is the beginning of a UTC hour. SMHI and SvK have public APIs. The market reports use ENTSO-E.

```powershell
uv sync --locked
uv run --locked --env-file .env python docker/load_live_hour.py 2026-11-30T12:00:00Z
docker compose run --rm --no-deps gold build --target live
docker compose exec -T spark-iceberg /opt/spark/bin/beeline -u jdbc:hive2://localhost:10000/default --outputformat=tsv2 -e "SELECT event_start_utc, origin, destination, flow_mw, spread_eur_mwh FROM grid.gold_live.border_congestion ORDER BY event_start_utc"
```

ENTSO-E can stamp a downloaded historical forecast document with its retrieval-day creation time. A historical download alone then cannot establish that the forecast was available before delivery. The report keeps the actual and leaves the forecast and error null. Collect forecast publications before delivery to build evidence for this comparison.

## Schedule live delivery hours (Phase 5)

From the repository root in PowerShell, start Docker Desktop's Linux engine and set `ENTSOE_API_KEY` in the ignored root `.env`. Compose gives the key to Dagster at runtime. Start the stack and open the UI:

```powershell
docker compose up -d --build dagster
Start-Process 'http://localhost:3000'
```

In the UI, **Automation** shows schedule ticks and **Runs** shows queued, successful and failed runs. On a fresh instance both schedules start paused. Enable them and inspect their status:

```powershell
docker compose exec -T dagster dagster schedule start -m nordic_grid.orchestration --start-all
docker compose exec -T dagster dagster schedule list -m nordic_grid.orchestration
```

At **:45 UTC**, `forecast_schedule` captures the next hour's SE3 generation forecast into live Bronze and Silver. At **:15 UTC**, `reconciliation_schedule` refreshes the hour that ended 15 minutes earlier, then rebuilds all four live Gold tables. The adapter requests actual generation, both zonal day-ahead prices, SE3-to-SE4 physical flow, and SE3 imbalance prices and volumes. An explicit no-data response for a product leaves its inputs missing. A capture with zero forecasts is a failed run. An API error also appears as a failed run.

To pause schedules independently:

```powershell
docker compose exec -T dagster dagster schedule stop -m nordic_grid.orchestration forecast_schedule
docker compose exec -T dagster dagster schedule stop -m nordic_grid.orchestration reconciliation_schedule
```

To capture the upcoming hour manually or revisit a completed hour after delayed actuals or settlements, submit a single UTC partition. Each backfill command queues one run. Wait for success in **Runs** before querying its output.

```powershell
$upcoming = [datetime]::UtcNow.AddHours(1).ToString('yyyy-MM-dd-HH:00')
docker compose exec -T dagster dagster job backfill -m nordic_grid.orchestration -j capture_forecast --partitions $upcoming --noprompt
$hour = '2026-11-30-12:00'
docker compose exec -T dagster dagster job backfill -m nordic_grid.orchestration -j reconcile_delivery --partitions $hour --noprompt
```

Inspect the capture clocks in Silver and the chosen hour's comparison in Gold. All timestamps are UTC. A null error can be revisited by running reconciliation again. A later receipt cannot retroactively qualify a forecast.

```powershell
function Read-GridSql([string]$sql) {
    docker compose exec -T spark-iceberg /opt/spark/bin/beeline -u jdbc:hive2://localhost:10000/default --outputformat=tsv2 -e $sql
}
$start = [datetime]::ParseExact($upcoming, 'yyyy-MM-dd-HH:mm', $null).ToString('yyyy-MM-dd HH:mm:ss')
Read-GridSql "SELECT series, event_start_utc, asserted_at_utc, ingested_at_utc, value FROM grid.silver_live.assertions WHERE bidding_zone='SE3' AND metric='generation_forecast' AND event_start_utc >= TIMESTAMP '$start' AND event_start_utc < TIMESTAMP '$start' + INTERVAL 1 HOUR ORDER BY event_start_utc, series, asserted_at_utc"
$start = [datetime]::ParseExact($hour, 'yyyy-MM-dd-HH:mm', $null).ToString('yyyy-MM-dd HH:mm:ss')
Read-GridSql "SELECT series, event_start_utc, forecast_mw, actual_mw, error_mw, ordering_conflict FROM grid.gold_live.generation_forecast_error WHERE bidding_zone='SE3' AND event_start_utc >= TIMESTAMP '$start' AND event_start_utc < TIMESTAMP '$start' + INTERVAL 1 HOUR ORDER BY event_start_utc, series"
```

For the next tick, keep the computer awake with internet access, Docker's Linux engine running, and the `dagster`, `spark-iceberg`, `iceberg-rest` and `minio` services up. The browser and PowerShell can close. The Dagster home volume holds run history, logs and schedule state across restarts. Ordinary `docker compose down` preserves named volumes. A missed pre-delivery capture cannot be reconstructed from a later download.

To reproduce the fixture check, start the stack above and run:

```powershell
docker compose run --rm --no-deps -T --entrypoint /opt/grid/.venv/bin/python -e ENTSOE_API_KEY= dagster /opt/grid/docker/e2e_dagster.py
```

The check runs both partitioned jobs in temporary replay namespaces, injects fixed arrivals, queries Gold over Thrift before and after the delayed actual, repeats reconciliation, and checks the Silver hashes. It removes its temporary tables afterward.

## Benchmark hourly Iceberg compaction (Phase 6)

From the repository root in PowerShell, start Docker Desktop's Linux engine. This benchmark was tested with Compose 5.0.1. The commands start a separate local project with its own REST catalog, MinIO warehouse and writer lock. It uses the checked-in local MinIO defaults and an internal Docker network. Each run creates fresh Bronze and Silver namespaces.

```powershell
$bench = @('compose', '--env-file', '.env.example', '-p', 'grid-compaction', '-f', 'docker-compose.yml', '-f', 'benchmarks/compose.yml')
docker @bench up -d --build spark-iceberg
if ($LASTEXITCODE) { throw 'Benchmark stack failed to start' }
docker @bench run --rm --no-deps -T silver compaction.py
if ($LASTEXITCODE) { throw 'Compaction benchmark failed' }
```

The fixture covers 24 delivery hours in SE3. Both production writers merge each nonempty UTC receipt hour in order. Spark measures Silver before and after a single Iceberg bin-pack rewrite. Each phase alternates the same delivery-hour read and daily mean, discards three warm-ups per query, and records nine timed SQL executions through collection. Spark Thrift independently checks every assertion and runs the two Gold forecast model queries against each layout. A successful run prints its JSON filename.

Inspect the newest completed run, including individual timings in milliseconds and the compacted table's active files.

```powershell
$file = Get-ChildItem .\benchmarks\results\*.json | Sort-Object LastWriteTime -Descending | Select-Object -First 1
$result = Get-Content -Raw -LiteralPath $file.FullName | ConvertFrom-Json
$result | ConvertTo-Json -Depth 10
docker @bench exec -T spark-iceberg /opt/spark/bin/beeline -u jdbc:hive2://localhost:10000/default --outputformat=tsv2 -e "SELECT file_path, record_count, file_size_in_bytes FROM $($result.table).files WHERE content = 0"
```

After inspecting the results, remove the containers, network and volumes belonging to the dedicated `grid-compaction` project. This removes tables from all runs in that project. The JSON reports stay on the host. To delete just the inspected report, use the second command.

```powershell
docker @bench --profile jobs down --volumes
Remove-Item -LiteralPath $file.FullName
```

The measured file counts, query times and decision on scheduling compaction are in the [architecture notes](ARCHITECTURE.md#hourly-compaction-benchmark).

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
