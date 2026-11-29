# Nordic Grid Lakehouse

Phase 1 supplies the source adapters, a shared assertion contract and a local Spark SQL endpoint. Phase 2 writes Bronze through a shared batch and streaming merge. Dashed arrows show planned modeling work.

```mermaid
flowchart LR
    A["SvK · SMHI · ENTSO-E or replay"] --> C["Python · validated UTC assertions"]
    C -->|batch| B["Bronze · source assertions"]
    C -->|producer| R["Redpanda"]
    R -->|Spark micro-batches| B
    B -. Spark MERGE .-> S["Silver · bi-temporal revision history"]
    S -. dbt via Spark Thrift .-> G["Gold · error, imbalance and congestion marts"]
    T["Spark SQL / Thrift"] --> K["Iceberg REST catalog · SQLite"]
    T --> M["MinIO · warehouse"]
    K --> M
```

**Time and identity.** Delivery uses half-open UTC intervals. The series key consists of source, zone, metric, series dimensions and both interval endpoints. Assertion time identifies the source publication. Ingestion time records receipt. Forecasts can precede delivery and corrections can arrive days later. Within a series and interval, sort by assertion time then source revision. Different payloads with identical ordering fields are conflicts that need source resolution.

**Replay and deduplication.** A SHA-256 fingerprint covers the canonical series key, assertion timestamp, source revision, revision type, decimal value, unit and quality. Receipt time is excluded. Reading the same assertion again yields the same hash. Replay delivers a final settlement before a delayed preliminary one for the same interval. Both ingestion paths validate each record and use one insert-only Iceberg MERGE per source. The local jobs share a volume-backed writer lock so overlapping merges see each other's commits. Spark checkpoints Kafka offsets after the micro-batch succeeds. A retry of a partially completed batch matches the committed hashes.

**Local footprint.** Thrift runs in `local[2]` mode. A separate on-demand Spark job uses the same image, REST catalog and MinIO warehouse, with a 1536 MiB container limit. Thrift startup ensures the Iceberg namespace `grid.default` exists for the first JDBC session. The REST service keeps catalog pointers in SQLite. Named volumes persist objects, catalog state, broker data and streaming checkpoints across restarts. Host ports bind to loopback. The later Azure, Dagster, dbt and benchmark directories are reserved.
