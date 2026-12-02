# Nordic Grid Lakehouse

Phase 1 supplies the source adapters, a shared assertion contract and a local Spark SQL endpoint. Phase 2 writes Bronze through a shared batch and streaming merge. Phase 3 merges the available Bronze sources into one Silver revision history. Phase 4 builds local dbt reports from Silver. Phase 5 schedules live SE3 capture before delivery and reconciliation afterward.

```mermaid
flowchart LR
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
