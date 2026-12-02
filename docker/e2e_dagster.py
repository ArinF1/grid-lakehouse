"""Run both Dagster jobs against isolated deterministic arrivals and query Gold over Thrift."""

import os
import subprocess
from datetime import timedelta
from decimal import Decimal
from unittest.mock import patch
from uuid import uuid4

from nordic_grid import orchestration as pipeline
from nordic_grid.contracts import GridRecord
from nordic_grid.ingestion.replay_fixtures import START, replay_records


def thrift(sql: str) -> list[str]:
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
            sql,
        ],
        capture_output=True,
        text=True,
        timeout=180,
    )
    if result.returncode:
        raise RuntimeError(result.stderr)
    return result.stdout.removeprefix(f"0: {url}> ").splitlines()


def variant(row: GridRecord, **fields: object) -> GridRecord:
    return GridRecord.model_validate(row.model_dump(exclude={"record_hash"}) | fields)


def main() -> None:
    key = START.strftime("%Y-%m-%d-%H:00")
    suffix = uuid4().hex
    bronze, silver, gold = (f"{name}_e2e_{suffix}" for name in ("bronze", "silver", "gold"))
    forecast, actual = [
        row
        for row in replay_records()
        if row.metric in ("generation_forecast", "generation_actual") and row.bidding_zone == "SE3"
    ]
    late = variant(
        forecast,
        asserted_at_utc=START - timedelta(minutes=1),
        ingested_at_utc=START + timedelta(seconds=1),
        value=Decimal(999),
    )
    tie = variant(forecast, series="B18", asserted_at_utc=START, ingested_at_utc=START)
    forecasts = [forecast, late, variant(late, series="B16"), tie, variant(tie, value=Decimal(2))]
    actuals = [actual, variant(actual, series="B16"), variant(actual, series="B18")]
    report = f"""SELECT series, cast(forecast_mw as double), cast(actual_mw as double),
                        cast(error_mw as double), ordering_conflict
                 FROM grid.{gold}.generation_forecast_error ORDER BY series"""
    try:
        with (
            patch.multiple(pipeline, BRONZE=bronze, SILVER=silver, TARGET="replay"),
            patch.dict(os.environ, GRID_REPLAY_SILVER=silver, GRID_REPLAY_GOLD=gold),
            patch.object(pipeline, "live_records", side_effect=[forecasts, [], actuals, actuals]),
        ):
            pipeline.capture_forecast.execute_in_process(partition_key=key)
            pipeline.reconcile_delivery.execute_in_process(partition_key=key)
            before = thrift(report)
            assert before == [
                "B16\tNULL\tNULL\tNULL\tfalse",
                "B18\tNULL\tNULL\tNULL\ttrue",
                "B19\t234.0\tNULL\tNULL\tfalse",
            ], before
            for _ in range(2):
                pipeline.reconcile_delivery.execute_in_process(partition_key=key)
                after = thrift(report)
                assert after == [
                    "B16\tNULL\t228.0\tNULL\tfalse",
                    "B18\tNULL\t228.0\tNULL\ttrue",
                    "B19\t234.0\t228.0\t-6.0\tfalse",
                ], after
                stored = thrift(f"SELECT record_hash FROM grid.{silver}.assertions")
                assert sorted(stored) == sorted(r.record_hash for r in forecasts + actuals)
            print("Before delayed actuals:", before, "After delivery and rerun:", after, flush=True)
    finally:
        tables = {
            gold: ["generation_forecast_error", "border_congestion", "imbalance", "market_inputs"],
            silver: ["assertions"],
            bronze: ["entsoe"],
        }
        for namespace, names in tables.items():
            thrift(
                "; ".join(
                    [f"DROP TABLE IF EXISTS grid.{namespace}.{n} PURGE" for n in names]
                    + [f"DROP NAMESPACE IF EXISTS grid.{namespace}"]
                )
            )


if __name__ == "__main__":
    main()
