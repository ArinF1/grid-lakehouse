"""Batch and checkpointed Kafka ingestion for the local Spark/Iceberg stack."""

import argparse
import re
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

from pyspark.sql import DataFrame, Row, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.streaming.query import StreamingQuery

from nordic_grid.contracts import GridRecord
from nordic_grid.ingestion.replay_fixtures import replay_records
from nordic_grid.streaming import TOPIC

STATE = Path("/opt/grid/state")
SCHEMA = """
    source STRING, bidding_zone STRING, metric STRING, series STRING,
    event_start_utc TIMESTAMP, event_end_utc TIMESTAMP,
    asserted_at_utc TIMESTAMP, ingested_at_utc TIMESTAMP,
    revision_type STRING, source_revision BIGINT, value DECIMAL(36,12),
    unit STRING, quality STRING, record_hash STRING
"""


def validated_row(row: Row) -> dict[str, object]:
    record = GridRecord.model_validate_json(row.value)
    return record.model_dump() | {"revision_type": record.revision_type.value}


def namespace_name(name: str) -> str:
    if not re.fullmatch(r"[a-z][a-z0-9_]*", name):
        raise ValueError("expected a lowercase catalog namespace")
    return name


@contextmanager
def writer_lock() -> Iterator[None]:
    import fcntl  # Both local Docker writer paths share the same Linux volume.

    with (STATE / "writer.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        yield


def merge_records(messages: DataFrame, namespace: str = "bronze") -> None:
    namespace_name(namespace)
    spark = messages.sparkSession
    records = spark.createDataFrame(messages.rdd.map(validated_row), SCHEMA).cache()
    order = Window.partitionBy("record_hash").orderBy("ingested_at_utc")
    try:
        sources = records.select("source").distinct().collect()
        # Serialize insert-only merges, including two first writes into an empty table.
        with writer_lock():
            spark.sql(f"CREATE NAMESPACE IF NOT EXISTS grid.{namespace}")
            for (source,) in sources:
                table = f"grid.{namespace}.{source}"
                spark.sql(f"""
                    CREATE TABLE IF NOT EXISTS {table} ({SCHEMA}) USING iceberg
                    TBLPROPERTIES ('format-version'='2', 'write.target-file-size-bytes'='65536')
                """)
                (
                    records.where(F.col("source") == source)
                    .withColumn("n", F.row_number().over(order))
                    .where("n = 1")
                    .drop("n")
                    .createOrReplaceTempView("incoming_assertions")
                )
                spark.sql(f"""
                    MERGE INTO {table} t USING incoming_assertions s
                    ON t.record_hash = s.record_hash
                    WHEN NOT MATCHED THEN INSERT *
                """)
    finally:
        records.unpersist()


def batch(spark: SparkSession, path: str | None = None, namespace: str = "bronze") -> None:
    if path is None:
        messages = spark.createDataFrame(
            [(r.model_dump_json(),) for r in replay_records()], "value STRING"
        )
    else:
        messages = spark.read.text(path)
    merge_records(messages, namespace)


def stream(
    spark: SparkSession,
    *,
    follow: bool = False,
    topic: str = TOPIC,
    checkpoint: Path = STATE / TOPIC,
    namespace: str = "bronze",
) -> StreamingQuery:
    messages = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", "redpanda:9092")
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", 8)
        .load()
        .selectExpr("CAST(value AS STRING) AS value")
    )

    def write_batch(frame: DataFrame, batch_id: int) -> None:
        merge_records(frame, namespace)

    writer = messages.writeStream.option("checkpointLocation", str(checkpoint)).foreachBatch(
        write_batch
    )
    if follow:
        return writer.trigger(processingTime="5 seconds").start()
    return writer.trigger(availableNow=True).start()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    modes = parser.add_subparsers(dest="mode", required=True)
    batch_parser = modes.add_parser("batch")
    batch_parser.add_argument("--input", help="GridRecord JSON lines path inside Spark")
    batch_parser.add_argument("--namespace", type=namespace_name, default="bronze")
    modes.add_parser("stream").add_argument("--follow", action="store_true")
    args = parser.parse_args()
    spark = SparkSession.builder.appName("grid-bronze").getOrCreate()
    try:
        if args.mode == "batch":
            batch(spark, args.input, args.namespace)
        else:
            stream(spark, follow=args.follow).awaitTermination()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
