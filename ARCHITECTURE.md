# Nordic Grid Lakehouse

Phase 1 supplies the source adapters, a shared assertion contract and a local Spark SQL endpoint. Phase 2 writes Bronze through a shared batch and streaming merge. Phase 3 merges the available Bronze sources into one Silver revision history. Phase 4 builds local dbt reports from Silver. Phase 5 schedules live SE3 capture before delivery and reconciliation afterward.

```mermaid
flowchart LR
    H["GCP Scheduler · :45 and :15 UTC"] --> U["Cloud Run · validated ENTSO-E assertions"]
    U --> O["Private Cloud Storage · one snapshot per tick"]
    O -->|local Dagster import| B
    D["Dagster · UTC delivery hour"] -->|fetch live inputs| A
    A["SvK · SMHI · ENTSO-E or replay"] --> C["Python · validated UTC assertions"]
    C -->|batch| B["Bronze · source assertions"]
    C -->|producer| R["Redpanda"]
    R -->|Spark micro-batches| B
    B -->|Spark MERGE| S["Silver · bi-temporal revision history"]
    S -->|dbt via Spark Thrift| G["Gold · forecast error, imbalance and border price spread"]
    T["Spark SQL / Thrift"] --> K["Iceberg REST catalog · SQLite"]
    T --> M["MinIO · warehouse"]
    K --> M
```

**Time and identity.** Delivery uses half-open UTC intervals. The series key consists of source, zone, metric, series dimensions and both interval endpoints. Assertion time identifies the source publication. Ingestion time records receipt. Forecasts can precede delivery and corrections can arrive days later. Within a series and interval, sort by assertion time then source revision. Different payloads with identical ordering fields are conflicts that need source resolution.

**Replay and deduplication.** A SHA-256 fingerprint covers the canonical series key, assertion timestamp, source revision, revision type, decimal value, unit and quality. Receipt time is excluded. Reading the same assertion again yields the same hash. Replay delivers a final settlement before a delayed preliminary one for the same interval. Both ingestion paths validate each record and use one insert-only Iceberg MERGE per source. The local jobs share a volume-backed writer lock so overlapping merges see each other's commits. Spark checkpoints Kafka offsets after the micro-batch succeeds. A retry of a partially completed batch matches the committed hashes.

**Silver storage.** An on-demand PySpark job reads the existing ENTSO-E, SMHI and SvK tables in `grid.bronze`. Under the shared local writer lock, one insert-only Iceberg MERGE copies missing hashes into `grid.silver.assertions`. The table uses the Bronze contract, including both UTC clocks, the half-open delivery interval, source revision, revision type, unit, quality and `DECIMAL(36,12)` value. A replay retains the original Bronze receipt. A full scan on each run also picks up assertions for older delivery intervals.

**As-of queries.** The stored rows are immutable. Readers first select the assertions eligible at the requested instant. Source time includes every publication through that instant, including assertions delivered to the lakehouse later. Receipt time includes only rows received through that instant. Within that selection, `DENSE_RANK` partitions by `(source, bidding_zone, metric, series, event_start_utc, event_end_utc)` and orders by `asserted_at_utc DESC, source_revision DESC`. Rank 1 answers the latest-value question. A count over the same key and ordering fields marks every member of a tie as a conflict, including ties at historical ranks. Computing both windows after filtering keeps future receipts from influencing a historical answer. [Ranking SQL](sql/silver_revisions.sql)

**Gold.** The dbt-spark client uses Thrift to replace derived Iceberg tables. The replay target defaults to `grid.silver` and `grid.gold`. The live target reads `grid.silver_live` and writes `grid.gold_live`. For generation forecasts, `market_inputs` applies both `asserted_at_utc <= event_start_utc` and `ingested_at_utc <= event_start_utc` before grouping or ranking. Each full series key gets its newest eligible publication. Distinct payloads tied at its ordering fields yield a candidate count and a null measurement. Gold pairs forecast and actual metrics by source, zone, production series and both interval endpoints. The report retains every observed generation interval. Signed error is actual minus forecast in MW and stays null until both values are available and unambiguous. Late forecasts remain in Silver for source-time analysis.

Settlement categories and directions remain separate. The border report compares same-interval auction prices at the two ends of a measured physical flow. Missing prices and multiple auctions leave the spread null. Each table replacement commits independently. Rerunning dbt rebuilds the derived tables from Silver.

**Scheduling.** The local Dagster daemon and webserver share a named home volume for SQLite run history, schedule state and compute logs. Both jobs use UTC hourly partition keys. At :45 the capture job requests the next hour's SE3 forecast. At :15 reconciliation requests the previous hour's actual and market inputs. Each job calls the ENTSO-E adapter and runs the existing batch and history merges in one Spark application against `bronze_live` and `silver_live`. Reconciliation then runs the live dbt build. Operators can submit the same partition again for delayed publications. The local queue runs one job at a time, and the Spark writers share the existing volume-backed lock. The Dagster build uses the Spark base image and a separate locked dbt environment. The root build context allowlists dependency and image configuration files. Compose supplies the ENTSO-E token at runtime and the reader omits request URLs from logs.

**Local footprint.** Thrift runs in `local[2]` mode. The standalone Spark jobs use the same image, REST catalog and MinIO warehouse, with a 1536 MiB container limit per job. The optional Dagster service has a 3072 MiB limit including its Spark driver. Thrift startup ensures the Iceberg namespace `grid.default` exists for the first JDBC session. The REST service keeps catalog pointers in SQLite. Named volumes persist objects, catalog state, broker data and streaming checkpoints across restarts. Host ports bind to loopback.

## Hourly compaction benchmark

Phase 6 measures the unpartitioned Silver assertion table used by Gold. Each run generates 96 quarter-hour SE3 wind intervals on 2026-01-01. Receipts begin before the first delivery and continue after the last, giving 28 hourly batches. The existing Bronze and Silver writers commit each batch. The benchmark then runs one default bin-pack `grid.system.rewrite_data_files` on Silver. File counts and bytes cover the current snapshot's data files. Older snapshots can retain the original files on disk. [Iceberg rewrite procedure](https://iceberg.apache.org/docs/1.8.1/spark-procedures/#rewrite_data_files)

The selective query reads four actuals from one delivery hour. The aggregate computes mean actual generation across all 96 intervals. Both execute in the same Spark 3.5.5 session with two local threads, four shuffle partitions, UTC and catalog caching disabled. Wall-clock timings include SQL planning, execution and collection. Each phase alternates the queries, warms each three times, then takes the median of nine repetitions. These are warm reads on local Docker storage.

| Silver measurement | Run 1 before | Run 1 after | Run 2 before | Run 2 after |
|---|---:|---:|---:|---:|
| Stored assertions | 384 | 384 | 384 | 384 |
| Active data files | 28 | 1 | 28 | 1 |
| Total active data bytes | 164,864 | 24,791 | 164,864 | 24,817 |
| File bytes, min / median / max | 4,777 / 6,052 / 6,071 | 24,791 each | 4,777 / 6,052 / 6,071 | 24,817 each |
| Delivery-hour query median (ms) | 206.7 | 122.2 | 223.0 | 223.7 |
| Daily mean query median (ms) | 305.3 | 102.3 | 351.2 | 194.3 |

Both runs eliminated 27 of 28 active files (96.4%) and about 85% of active bytes. The rewrites took 1.156 s and 0.912 s. The daily aggregate saved 203 ms and 157 ms per execution, enough to recover the rewrite time after about six similar reads in either run. The selective query saved 84 ms in the first run and was effectively flat in the second. Its timing gain is too noisy to count on. Automatic compaction stays disabled. A manual rewrite pays for itself on this fixture when the compacted data sees repeated broad reads. Choosing a schedule requires the live read frequency and time saved by its actual queries. [Run 1 samples](benchmarks/reference/run-1.json) · [Run 2 samples](benchmarks/reference/run-2.json)

Through a separate Spark Thrift server, the benchmark compares every stored field against the deterministic input before and after the rewrite, including each hash and receipt timestamp. It also executes the repository's `market_inputs` and `generation_forecast_error` SQL against each layout. The forecast must be published **and** received by delivery start. At 00:00 UTC, the on-time forecast is 234 MW. A 284 MW publication from 23:59 arrived at 00:02, and a 324 MW forecast was published after delivery started. The delayed actual is 228 MW, giving **−6 MW** in both layouts.
