from datetime import UTC, datetime, timedelta

import dagster as dg

from nordic_grid import orchestration as pipeline
from nordic_grid.ingestion.entsoe_client import Product
from nordic_grid.ingestion.market_hour import AFTER_DELIVERY, FORECAST


def test_utc_schedule_partition_selection():
    dg.Definitions.validate_loadable(pipeline.defs)
    # Midnight on the Stockholm fall-back day. Partition keys always use UTC.
    tick = datetime(2026, 10, 25, 0, 45, tzinfo=UTC)
    for schedule, when, offset in (
        (pipeline.forecast_schedule, tick, 1),
        (pipeline.reconciliation_schedule, tick.replace(minute=15), -1),
    ):
        context = dg.build_schedule_context(scheduled_execution_time=when)
        key = schedule(context).partition_key
        assert key in pipeline.HOURS.get_partition_keys(current_time=when)
        assert pipeline.HOURS.time_window_for_partition_key(key).start == (
            when.replace(minute=0) + timedelta(hours=offset)
        )


def test_requests_match_each_delivery_stage():
    assert FORECAST == ((Product.FORECAST, "SE3"),)
    assert set(AFTER_DELIVERY) == {
        *((product, "SE3") for product in Product if product != Product.FORECAST),
        (Product.DAY_AHEAD, "SE4"),
    }
