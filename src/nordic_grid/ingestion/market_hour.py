"""The SE3 report inputs for one UTC delivery hour."""

import logging
from collections.abc import Iterator, Sequence
from datetime import datetime, timedelta

import httpx

from nordic_grid.config import Settings
from nordic_grid.contracts import GridRecord, Zone, as_utc
from nordic_grid.ingestion.entsoe_client import Product, fetch

FORECAST: tuple[tuple[Product, Zone], ...] = ((Product.FORECAST, "SE3"),)
AFTER_DELIVERY: tuple[tuple[Product, Zone], ...] = (
    (Product.ACTUAL, "SE3"),
    (Product.DAY_AHEAD, "SE3"),
    (Product.DAY_AHEAD, "SE4"),
    (Product.FLOW, "SE3"),
    (Product.PRICE, "SE3"),
    (Product.VOLUME, "SE3"),
)


def live_records(start: datetime, requests: Sequence[tuple[Product, Zone]]) -> Iterator[GridRecord]:
    start = as_utc(start)
    if start.minute or start.second or start.microsecond:
        raise ValueError("start must be on an hour boundary")
    settings = Settings.from_env()
    if settings.replay_mode or not settings.entsoe_api_key:
        raise ValueError("set REPLAY_MODE=false and ENTSOE_API_KEY for the live load")
    # ENTSO-E authenticates GETs in the query string. HTTPX logs request URLs at INFO.
    logging.getLogger("httpx").setLevel(logging.WARNING)
    logging.getLogger("httpcore").setLevel(logging.WARNING)
    with httpx.Client() as client:
        for product, zone in requests:
            records = fetch(
                client,
                product,
                zone,
                start,
                start + timedelta(hours=1),
                peer="SE4" if product == Product.FLOW else None,
                settings=settings,
            )
            print(f"{zone} {product.value}: {len(records)} assertions", flush=True)
            yield from records
