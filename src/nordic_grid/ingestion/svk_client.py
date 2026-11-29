"""SvK zonal mFRR capacity auction results, fetched with CKAN datastore_search."""

import json
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import httpx
from pydantic import BaseModel, Field

from nordic_grid.contracts import GridRecord, Revision, Zone, as_utc
from nordic_grid.ingestion.http import SourceError, get

ENDPOINT = "https://data.svk.se/sv/api/3/action/datastore_search"
MFRR_CAPACITY = "0c56e30d-8fce-4c27-afc8-621c230ae34d"


class ReserveRow(BaseModel):
    row_id: int = Field(alias="_id")
    start_time_utc: datetime
    bidding_zone: Zone
    reserve_product: str
    reserve_direction: str
    price: Decimal | None
    price_unit: str
    volume: Decimal | None
    volume_unit: str

    def records(
        self,
        *,
        published_at: datetime,
        ingested_at: datetime,
        duration: timedelta,
        revision_type: Revision,
    ) -> list[GridRecord]:
        """Caller supplies independently sourced publication and delivery metadata."""
        start = self.start_time_utc
        if start.tzinfo is None:  # This specific CKAN column explicitly denotes UTC.
            start = start.replace(tzinfo=UTC)
        start = as_utc(start)
        records = []
        for metric, value, unit in (
            ("reserve_price", self.price, self.price_unit),
            ("reserve_volume", self.volume, self.volume_unit),
        ):
            if value is None:
                raise ValueError(f"SvK row {self.row_id} has missing {metric}")
            records.append(
                GridRecord(
                    source="svk",
                    bidding_zone=self.bidding_zone,
                    metric=metric,
                    series=f"{self.reserve_product}/{self.reserve_direction}",
                    event_start_utc=start,
                    event_end_utc=start + duration,
                    asserted_at_utc=published_at,
                    ingested_at_utc=ingested_at,
                    revision_type=revision_type,
                    value=value,
                    unit=unit,
                )
            )
        return records


class Page(BaseModel):
    records: list[ReserveRow]


def fetch_reserves(
    client: httpx.Client,
    zone: Zone,
    *,
    resource_id: str = MFRR_CAPACITY,
    page_size: int = 500,
) -> Iterator[ReserveRow]:
    if not 1 <= page_size <= 1000:
        raise ValueError("page_size must be between 1 and 1000")
    offset = 0
    last_id = -1
    while True:
        reply = get(
            client,
            ENDPOINT,
            {
                "resource_id": resource_id,
                "filters": json.dumps({"bidding_zone": zone}),
                "limit": str(page_size),
                "offset": str(offset),
                "sort": "_id asc",
                "include_total": "false",
            },
        ).json()
        if reply.get("success") is not True:
            raise SourceError("SvK rejected the datastore_search query")
        rows = Page.model_validate(reply["result"]).records
        for row in rows:
            if row.row_id <= last_id:
                raise SourceError("SvK pagination stopped advancing; retry the scan")
            if row.bidding_zone != zone:
                raise SourceError("SvK returned a different bidding zone")
            last_id = row.row_id
            yield row
        if len(rows) < page_size:
            break
        offset += len(rows)
