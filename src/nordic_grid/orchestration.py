"""Local Dagster jobs partitioned by UTC delivery hour."""

import os
import subprocess
from datetime import timedelta
from pathlib import Path
from tempfile import TemporaryDirectory

import dagster as dg

from nordic_grid.ingestion.market_hour import AFTER_DELIVERY, FORECAST, live_records

HOURS = dg.HourlyPartitionsDefinition(start_date="2025-01-01-00:00", timezone="UTC", end_offset=2)
BRONZE, SILVER, TARGET = "bronze_live", "silver_live", "live"


def run_command(*args: str) -> None:
    # Only the ENTSO-E reader needs the API token.
    env = {k: v for k, v in os.environ.items() if k != "ENTSOE_API_KEY"}
    subprocess.run(args, cwd="/tmp", env=env, timeout=360, check=True)


def load_hour(key: str, *, forecast: bool) -> None:
    start = HOURS.time_window_for_partition_key(key).start
    with TemporaryDirectory() as work:
        path = Path(work) / "market.jsonl"
        with path.open("w", encoding="utf-8") as output:
            for record in live_records(start, FORECAST if forecast else AFTER_DELIVERY):
                print(record.model_dump_json(), file=output)
        if forecast and not path.stat().st_size:
            raise RuntimeError(f"No SE3 generation forecast available for {key} UTC")
        run_command(
            "/opt/spark/bin/spark-submit",
            "--driver-memory",
            "768m",
            "/opt/grid/docker/merge_hour.py",
            str(path),
            BRONZE,
            SILVER,
        )


@dg.op
def capture(context: dg.OpExecutionContext) -> None:
    load_hour(context.partition_key, forecast=True)


@dg.op(out=dg.Out(dg.Nothing))
def refresh(context: dg.OpExecutionContext) -> None:
    load_hour(context.partition_key, forecast=False)


@dg.op(ins={"silver_ready": dg.In(dg.Nothing)})
def rebuild_gold() -> None:
    with TemporaryDirectory() as work:
        run_command(
            "/opt/dbt/.venv/bin/dbt",
            "build",
            "--project-dir",
            "/project",
            "--profiles-dir",
            "/project",
            "--target",
            TARGET,
            "--target-path",
            work,
            "--log-path",
            work,
        )


@dg.job(partitions_def=HOURS, executor_def=dg.in_process_executor)
def capture_forecast() -> None:
    capture()


@dg.job(partitions_def=HOURS, executor_def=dg.in_process_executor)
def reconcile_delivery() -> None:
    rebuild_gold(refresh())


@dg.op(out=dg.Out(dg.Nothing))
def import_snapshots() -> None:
    if not any(Path("/captures").glob("*.jsonl")):
        raise RuntimeError("No downloaded cloud captures")
    run_command(
        "/opt/spark/bin/spark-submit",
        "--driver-memory",
        "768m",
        "/opt/grid/docker/merge_hour.py",
        "/captures/*.jsonl",
        BRONZE,
        SILVER,
    )


@dg.job(executor_def=dg.in_process_executor)
def import_cloud_captures() -> None:
    rebuild_gold(import_snapshots())


@dg.schedule(job=capture_forecast, cron_schedule="45 * * * *", execution_timezone="UTC")
def forecast_schedule(context: dg.ScheduleEvaluationContext) -> dg.RunRequest:
    delivery = context.scheduled_execution_time + timedelta(hours=1)
    return dg.RunRequest(partition_key=delivery.strftime("%Y-%m-%d-%H:00"))


@dg.schedule(job=reconcile_delivery, cron_schedule="15 * * * *", execution_timezone="UTC")
def reconciliation_schedule(context: dg.ScheduleEvaluationContext) -> dg.RunRequest:
    delivery = context.scheduled_execution_time - timedelta(hours=1)
    return dg.RunRequest(partition_key=delivery.strftime("%Y-%m-%d-%H:00"))


defs = dg.Definitions(
    jobs=[capture_forecast, reconcile_delivery, import_cloud_captures],
    schedules=[forecast_schedule, reconciliation_schedule],
)
