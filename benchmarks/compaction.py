"""Benchmark one Silver rewrite after deterministic hourly Bronze and Silver merges."""

import hashlib
import json
import subprocess
from collections import defaultdict
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from statistics import median
from time import perf_counter
from uuid import uuid4

from pyspark.sql import SparkSession

from nordic_grid.contracts import GridRecord, Revision
from nordic_grid.silver import merge_history
from nordic_grid.streaming.bronze import merge_records

START = datetime(2026, 1, 1, tzinfo=UTC)
WARMUPS, REPETITIONS = 3, 9


def fixture() -> list[GridRecord]:
    records = []
    for quarter in range(24 * 4):
        delivery = START + timedelta(minutes=15 * quarter)
        hour = delivery.replace(minute=0)
        forecast = 234 + quarter
        # All four on-time forecasts for an hour arrive together before that hour.
        for metric, value, publication, receipt in (
            (
                "generation_forecast",
                forecast,
                hour - timedelta(minutes=20),
                hour - timedelta(minutes=15),
            ),
            (
                "generation_forecast",
                forecast + 50,
                delivery - timedelta(minutes=1),
                delivery + timedelta(minutes=2),
            ),
            (
                "generation_forecast",
                forecast + 90,
                delivery + timedelta(minutes=1),
                delivery + timedelta(minutes=3),
            ),
            (
                "generation_actual",
                forecast - 6,
                delivery + timedelta(minutes=80),
                delivery + timedelta(minutes=135),
            ),
        ):
            records.append(
                GridRecord(
                    source="entsoe",
                    bidding_zone="SE3",
                    metric=metric,
                    series="B19",
                    event_start_utc=delivery,
                    event_end_utc=delivery + timedelta(minutes=15),
                    asserted_at_utc=publication,
                    ingested_at_utc=receipt,
                    revision_type=Revision.INTRADAY
                    if metric == "generation_actual"
                    else Revision.FORECAST,
                    source_revision=1,
                    value=Decimal(value),
                    unit="MW",
                )
            )
    return records


def verify_thrift(table: str, expected: list[GridRecord]) -> tuple[str, int]:
    # Execute the repository's two Gold SELECTs in one independent Thrift session.
    # Only the dbt relation names are bound to this run's table and temporary view.
    models = Path("/opt/grid/models")
    source = "{{ source('silver', 'assertions') }}"
    inputs = (models / "market_inputs.sql").read_text().replace(source, table)
    report = (models / "generation_forecast_error.sql").read_text().replace(source, table)
    report = report.replace("{{ ref('market_inputs') }}", "bench_inputs")
    sql = f"""
        CREATE TEMP VIEW bench_inputs AS {inputs};
        CREATE TEMP VIEW bench_report AS {report};
        SELECT 'row', _file, to_json(struct(a.*), map('ignoreNullFields', 'false',
            'timestampFormat', "yyyy-MM-dd'T'HH:mm:ss.SSSSSSXXX"))
        FROM {table} a ORDER BY record_hash;
        SELECT 'error', unix_timestamp(event_start_utc), forecast_mw, actual_mw,
               error_mw, ordering_conflict FROM bench_report ORDER BY event_start_utc;
    """
    url = "jdbc:hive2://spark-iceberg:10000/default"
    result = subprocess.run(
        [
            "/opt/spark/bin/beeline",
            "-u",
            url,
            "--silent=true",
            "--showHeader=false",
            "--outputformat=tsv2",
            "-e",
            sql.strip(),
        ],
        stdin=subprocess.DEVNULL,
        capture_output=True,
        text=True,
        timeout=180,
    )
    if result.returncode:
        raise RuntimeError(result.stderr)
    stored = []
    files = set()
    errors = []
    for line in result.stdout.removeprefix(f"0: {url}> ").splitlines():
        label, payload = line.split("\t", 1)
        if label == "row":
            file_path, encoded = payload.split("\t", 1)
            files.add(file_path)
            fields = json.loads(encoded, parse_float=Decimal)
            assert fields.keys() == GridRecord.model_fields.keys() and fields["record_hash"]
            stored.append(GridRecord.model_validate(fields))
        else:
            assert label == "error", line
            timestamp, forecast, actual, error, conflict = payload.split("\t")
            errors.append(
                (int(timestamp), Decimal(forecast), Decimal(actual), Decimal(error), conflict)
            )
    assert stored == sorted(expected, key=lambda row: row.record_hash), "Thrift assertion mismatch"
    assert errors == [
        (
            int((START + timedelta(minutes=15 * q)).timestamp()),
            Decimal(234 + q),
            Decimal(228 + q),
            Decimal(-6),
            "false",
        )
        for q in range(96)
    ], "Gold forecast, actual, signed error or conflict mismatch"
    # Includes the original hash, both clocks and every other stored field, in hash order.
    digest = hashlib.sha256("\n".join(r.model_dump_json() for r in stored).encode()).hexdigest()
    return digest, len(files)


def measure(spark: SparkSession, table: str, queries: dict[str, str]) -> dict[str, object]:
    sizes = sorted(
        row[0]
        for row in spark.sql(
            f"SELECT file_size_in_bytes FROM {table}.files WHERE content = 0"
        ).collect()
    )
    samples: dict[str, list[float]] = {name: [] for name in queries}
    answers = {}
    for repetition in range(WARMUPS + REPETITIONS):
        for name, query in queries.items():
            started = perf_counter()
            rows = spark.sql(query).collect()
            elapsed = (perf_counter() - started) * 1000
            if repetition >= WARMUPS:
                samples[name].append(elapsed)
            answers[name] = [row.asDict() for row in rows]
    return {
        "records": spark.table(table).count(),
        "active_files": len(sizes),
        "total_bytes": sum(sizes),
        "file_bytes": {"min": min(sizes), "median": median(sizes), "max": max(sizes)},
        "query_ms": {
            name: {"median": median(times), "samples": times} for name, times in samples.items()
        },
        "query_results": answers,
    }


def run(spark: SparkSession) -> None:
    run_id = uuid4().hex
    bronze, silver = f"bench_bronze_{run_id}", f"bench_silver_{run_id}"
    table = f"grid.{silver}.assertions"
    print(f"Writing benchmark tables in grid.{bronze} and grid.{silver}", flush=True)
    records = fixture()
    batches: dict[datetime, list[tuple[str]]] = defaultdict(list)
    for row in records:
        batches[row.ingested_at_utc.replace(minute=0)].append((row.model_dump_json(),))
    for hour in sorted(batches):
        merge_records(spark.createDataFrame(batches[hour], "value STRING"), bronze)
        merge_history(spark, bronze, silver)

    queries = {
        "delivery_hour": f"""
            SELECT event_start_utc, value FROM {table}
            WHERE bidding_zone = 'SE3' AND metric = 'generation_actual'
              AND event_start_utc >= TIMESTAMP '2026-01-01 12:00:00'
              AND event_start_utc < TIMESTAMP '2026-01-01 13:00:00'
            ORDER BY event_start_utc""",
        "daily_mean": f"""
            SELECT bidding_zone, avg(value) AS mean_mw FROM {table}
            WHERE metric = 'generation_actual'
              AND event_start_utc >= TIMESTAMP '2026-01-01 00:00:00'
              AND event_start_utc < TIMESTAMP '2026-01-02 00:00:00'
            GROUP BY bidding_zone ORDER BY bidding_zone""",
    }
    before_digest, before_files = verify_thrift(table, records)
    before = measure(spark, table, queries)
    started = perf_counter()
    rewrite = spark.sql(f"CALL grid.system.rewrite_data_files('{silver}.assertions')").collect()[0]
    duration = perf_counter() - started
    assert rewrite.rewritten_data_files_count > rewrite.added_data_files_count > 0, rewrite
    after_digest, after_files = verify_thrift(table, records)
    after = measure(spark, table, queries)
    assert before_files == before["active_files"] and after_files == after["active_files"]
    assert (
        before_files - after_files
        == rewrite.rewritten_data_files_count - rewrite.added_data_files_count
    )
    assert before_digest == after_digest and before["query_results"] == after["query_results"]
    result = {
        "table": table,
        "delivery_hours": 24,
        "hourly_merges": len(batches),
        "spark_version": spark.version,
        "master": spark.sparkContext.master,
        "shuffle_partitions": spark.conf.get("spark.sql.shuffle.partitions"),
        "warmups_per_query": WARMUPS,
        "measured_per_query": REPETITIONS,
        "before": before,
        "after": after,
        "rewrite_seconds": duration,
        "rewrite": rewrite.asDict(),
        "thrift_assertions_sha256": {"before": before_digest, "after": after_digest},
        "thrift_forecast_intervals_checked_per_phase": 96,
    }
    path = Path("/opt/grid/results") / f"{run_id}.json"
    path.write_text(json.dumps(result, indent=2, default=str) + "\n", encoding="utf-8")
    print(f"PASS: benchmark results in benchmarks/results/{path.name}", flush=True)


if __name__ == "__main__":
    spark = SparkSession.builder.appName("hourly-compaction-benchmark").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    try:
        run(spark)
    finally:
        spark.stop()
