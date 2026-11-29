"""Spark driver for e2e.py. Exercise both writers in a fresh catalog namespace."""

import re
import sys
from datetime import timedelta
from pathlib import Path
from tempfile import TemporaryDirectory

from pyspark.sql import SparkSession

from nordic_grid.contracts import GridRecord
from nordic_grid.ingestion.replay_fixtures import replay_records
from nordic_grid.streaming.bronze import batch, stream


def verify(spark: SparkSession, namespace: str, work: Path) -> None:
    table = f"grid.{namespace}.entsoe"
    expected = replay_records()
    first = expected[0]
    reread = first.model_copy(update={"ingested_at_utc": first.ingested_at_utc + timedelta(days=1)})
    path = work / "seed.jsonl"
    path.write_text(f"{reread.model_dump_json()}\n{first.model_dump_json()}\n", encoding="utf-8")
    batch(spark, str(path), namespace)
    assert spark.table(table).count() == 1

    checkpoint = work / "checkpoint"
    query = stream(spark, topic=namespace, checkpoint=checkpoint, namespace=namespace)
    query.awaitTermination()

    def check_rows() -> None:
        stored = [
            GridRecord.model_validate_json(row) for row in spark.table(table).toJSON().collect()
        ]
        assert len(stored) == len(expected), f"read {len(stored)} rows, expected {len(expected)}"
        assert sorted(stored, key=lambda r: r.record_hash) == sorted(
            expected, key=lambda r: r.record_hash
        )

    check_rows()
    sizes = [row.file_size_in_bytes for row in spark.table(f"{table}.files").collect()]
    assert len(sizes) > 1 and 0 < min(sizes) <= max(sizes) <= 65536
    batch(spark, namespace=namespace)
    check_rows()
    resumed = stream(spark, topic=namespace, checkpoint=checkpoint, namespace=namespace)
    resumed.awaitTermination()
    assert all(p["numInputRows"] == 0 for p in resumed.recentProgress)
    check_rows()
    corrections = [r for r in expected if r.metric == "imbalance_price" and r.bidding_zone == "SE3"]
    print(
        f"PASS {len(expected)} exact Bronze assertions after {2 * len(expected)} Kafka messages, "
        f"batch replay and checkpoint restart. {len(sizes)} data files, "
        f"{min(sizes)}–{max(sizes)} bytes.",
        flush=True,
    )
    for r in corrections:
        print(
            r.revision_type.value, r.value, r.unit, r.asserted_at_utc, r.ingested_at_utc, flush=True
        )


if __name__ == "__main__":
    namespace = sys.argv[1]
    if re.fullmatch(r"bronze_e2e_[0-9a-f]{32}", namespace) is None:
        raise ValueError("expected an isolated e2e namespace")
    spark = SparkSession.builder.appName("verify-bronze").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    try:
        with TemporaryDirectory() as directory:
            verify(spark, namespace, Path(directory))
    finally:
        try:
            spark.sql(f"DROP TABLE IF EXISTS grid.{namespace}.entsoe PURGE")
            spark.sql(f"DROP NAMESPACE IF EXISTS grid.{namespace}")
        finally:
            spark.stop()
