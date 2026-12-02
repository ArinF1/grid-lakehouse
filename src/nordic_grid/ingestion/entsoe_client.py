"""ENTSO-E Transparency Platform. One zone, product and UTC window per request."""

import re
import time
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from enum import StrEnum
from io import BytesIO
from xml.etree.ElementTree import Element, ParseError
from zipfile import ZipFile, is_zipfile

import httpx
from defusedxml.ElementTree import fromstring

from nordic_grid.config import Settings
from nordic_grid.contracts import GridRecord, Revision, Zone, as_utc
from nordic_grid.ingestion.http import SourceError, get
from nordic_grid.ingestion.replay_fixtures import replay_records

EIC: dict[str, str] = {
    "SE1": "10Y1001A1001A44P",
    "SE2": "10Y1001A1001A45N",
    "SE3": "10Y1001A1001A46L",
    "SE4": "10Y1001A1001A47J",
}


class Product(StrEnum):
    DAY_AHEAD = "day_ahead_price"
    FORECAST = "generation_forecast"
    ACTUAL = "generation_actual"
    FLOW = "physical_flow"
    PRICE = "imbalance_price"
    VOLUME = "imbalance_volume"


DOCUMENTS = {
    Product.DAY_AHEAD: "A44",
    Product.FORECAST: "A69",
    Product.ACTUAL: "A75",
    Product.FLOW: "A11",
    Product.PRICE: "A85",
    Product.VOLUME: "A86",
}


class PublicationAheadOfReceipt(SourceError):
    """A fresh response can resolve a subsecond difference between server and client clocks."""


def no_matching_data(doc: Element) -> bool:
    return (
        doc.tag.rsplit("}", 1)[-1] == "Acknowledgement_MarketDocument"
        and doc.findtext("{*}Reason/{*}code") == "999"
        and (doc.findtext("{*}Reason/{*}text") or "").lower().startswith("no matching data")
    )


def documents(content: bytes) -> Iterator[bytes]:
    buffer = BytesIO(content)
    if not is_zipfile(buffer):
        yield content
        return
    with ZipFile(buffer) as archive:
        files = [info for info in archive.infolist() if info.filename.lower().endswith(".xml")]
        if not files or sum(info.file_size for info in files) > 64 * 1024**2:
            raise SourceError("invalid or oversized ENTSO-E archive")
        for info in files:
            yield archive.read(info)


def required(node: Element, path: str) -> str:
    value = node.findtext(path)
    if not value:
        raise SourceError(f"missing ENTSO-E field {path}")
    return value


def intervals(period: Element, curve: str) -> Iterator[tuple[datetime, datetime, Element]]:
    start = as_utc(datetime.fromisoformat(required(period, "timeInterval/start")))
    end = as_utc(datetime.fromisoformat(required(period, "timeInterval/end")))
    resolution = required(period, "resolution")
    steps = {"PT15M": 15, "PT30M": 30, "PT60M": 60, "PT1H": 60}
    if resolution not in steps or curve not in ("A01", "A03"):
        raise SourceError(f"unsupported ENTSO-E period {resolution}/{curve}")
    delta = timedelta(minutes=steps[resolution])
    count, remainder = divmod(end - start, delta)
    if remainder or not 1 <= count <= 366 * 96:
        raise SourceError("invalid ENTSO-E period bounds")
    points = sorted(
        (int(required(p, "position")), i, p) for i, p in enumerate(period.findall("Point"))
    )
    if not points:
        raise SourceError("ENTSO-E period contains no points")
    for i, (position, _, point) in enumerate(points):
        next_pos = points[i + 1][0] if i + 1 < len(points) else count + 1
        if not 1 <= position < next_pos <= count + 1:
            raise SourceError("invalid or duplicate ENTSO-E point position")
        # A03 holds each published block value up to the next change. A01 leaves gaps.
        for pos in range(position, next_pos if curve == "A03" else position + 1):
            stamp = start + (pos - 1) * delta
            yield stamp, stamp + delta, point


def series_info(
    ts: Element, product: Product, zone: Zone, peer: str | None
) -> tuple[str, str, str]:
    if product in (Product.DAY_AHEAD, Product.PRICE):
        currency = required(ts, "currency_Unit.name")
        unit = required(ts, "price_Measure_Unit.name")
        series = "auction"
        if sequence := ts.findtext("classificationSequence_AttributeInstanceComponent.position"):
            series += f"/{sequence}"
        return (
            series if product == Product.DAY_AHEAD else "",
            f"{currency}/{unit.replace('MWH', 'MWh')}",
            "price.amount" if product == Product.DAY_AHEAD else "imbalance_Price.amount",
        )
    unit = ts.findtext("quantity_Measure_Unit.name") or required(
        ts, "quantity_Measurement_Unit.name"
    )
    unit = {"MAW": "MW", "MWH": "MWh"}.get(unit, unit)
    if product in (Product.FORECAST, Product.ACTUAL):
        series = required(ts, "MktPSRType/psrType")
        if ts.findtext("outBiddingZone_Domain.mRID"):
            series += "/consumption"
    elif product == Product.FLOW:
        series = f"{zone}>{peer}"
    else:
        series = ts.findtext("flowDirection.direction", "volume")
    return series, unit, "quantity"


def parse_document(
    content: bytes,
    product: Product,
    zone: Zone,
    peer: str | None,
    start: datetime,
    end: datetime,
    received: datetime,
) -> Iterator[GridRecord]:
    doc = fromstring(content, forbid_dtd=True)
    for node in doc.iter():
        node.tag = node.tag.rsplit("}", 1)[-1]
    if doc.tag == "Acknowledgement_MarketDocument":
        if no_matching_data(doc):
            return
        raise SourceError(f"ENTSO-E acknowledgement code {doc.findtext('Reason/code', 'unknown')}")
    if required(doc, "type") != DOCUMENTS[product]:
        raise SourceError("unexpected ENTSO-E document type")
    area = EIC[zone]
    if doc.findtext("controlArea_Domain.mRID", area) != area:
        raise SourceError("unexpected ENTSO-E control area")
    published = as_utc(datetime.fromisoformat(required(doc, "createdDateTime")))
    if published > received:
        if published - received <= timedelta(seconds=1):
            raise PublicationAheadOfReceipt("ENTSO-E publication is ahead of local receipt")
        raise SourceError("ENTSO-E publication is over a second ahead of local receipt")
    revision = int(required(doc, "revisionNumber"))
    stage = Revision.INTRADAY
    if product in (Product.DAY_AHEAD, Product.FORECAST):
        stage = Revision.FORECAST
    elif product in (Product.PRICE, Product.VOLUME):
        status = doc.findtext("docStatus/value")
        if status not in (None, "A01", "A02"):
            raise SourceError(f"unsupported ENTSO-E settlement status {status}")
        stage = Revision.FINAL_SETTLEMENT if status == "A02" else Revision.PRELIMINARY_SETTLEMENT
    tables = doc.findall("TimeSeries")
    if not tables:
        raise SourceError("ENTSO-E document has no time series")
    for ts in tables:
        if ts.findtext("cancelledTS") == "A01":
            raise SourceError("withdrawn ENTSO-E series requires cancellation handling")
        destination = EIC.get(peer or "", peer or area)
        if (
            ts.findtext("out_Domain.mRID", area) != area
            or ts.findtext("in_Domain.mRID", destination) != destination
            or ts.findtext("inBiddingZone_Domain.mRID", area) != area
            or ts.findtext("outBiddingZone_Domain.mRID", area) != area
        ):
            raise SourceError("unexpected ENTSO-E bidding zone in time series")
        series, unit, amount = series_info(ts, product, zone, peer)
        periods = ts.findall("Period")
        if not periods:
            raise SourceError("ENTSO-E series has no periods")
        for period in periods:
            for stamp, stop, point in intervals(period, ts.findtext("curveType", "A01")):
                if not start <= stamp < end:
                    continue
                dimension = series
                if product == Product.PRICE:
                    dimension = point.findtext("imbalance_Price.category", "single")
                    if qualifier := ts.findtext("mktPSRType.psrType"):
                        dimension += f"/{qualifier}"
                elif product == Product.VOLUME:
                    dimension = point.findtext("flowDirection.direction", series)
                yield GridRecord(
                    source="entsoe",
                    bidding_zone=zone,
                    metric=product.value,
                    series=dimension,
                    event_start_utc=stamp,
                    event_end_utc=stop,
                    asserted_at_utc=published,
                    ingested_at_utc=received,
                    revision_type=stage,
                    source_revision=revision,
                    value=Decimal(required(point, amount)),
                    unit=unit,
                )


def fetch(
    client: httpx.Client,
    product: Product,
    zone: Zone,
    start: datetime,
    end: datetime,
    *,
    peer: str | None = None,
    settings: Settings | None = None,
) -> list[GridRecord]:
    """For flows, zone exports to peer (a Swedish zone or foreign EIC). End is exclusive."""
    start, end = as_utc(start), as_utc(end)
    if not timedelta(0) < end - start <= timedelta(days=1):
        raise ValueError("request a positive window of at most 24 hours")
    if any(ts.second or ts.microsecond for ts in (start, end)):
        raise ValueError("ENTSO-E windows must align to minutes")
    area = EIC[zone]
    params = {
        "documentType": DOCUMENTS[product],
        "periodStart": start.strftime("%Y%m%d%H%M"),
        "periodEnd": end.strftime("%Y%m%d%H%M"),
    }
    if product == Product.FLOW:
        destination = EIC.get(peer or "", peer or "")
        if destination == area or not re.fullmatch(r"[0-9A-Z-]{16}", destination):
            raise ValueError("provide a different peer zone or EIC for physical flows")
        peer = next((name for name, eic in EIC.items() if eic == destination), destination)
        params.update(out_Domain=area, in_Domain=destination)
    elif peer is not None:
        raise ValueError("peer applies only to physical flows")
    elif product in (Product.PRICE, Product.VOLUME):
        params["controlArea_Domain"] = area
    elif product == Product.DAY_AHEAD:
        params.update(in_Domain=area, out_Domain=area)
        params["contract_MarketAgreement.type"] = "A01"
    else:
        params.update(in_Domain=area, processType="A01" if product == Product.FORECAST else "A16")
    settings = settings or Settings.from_env()
    if settings.replay_mode:
        return [
            r
            for r in replay_records()
            if r.metric == product.value
            and r.bidding_zone == zone
            and start <= r.event_start_utc < end
            and (peer is None or r.series == f"{zone}>{peer}")
        ]
    if not settings.entsoe_api_key or not settings.entsoe_api_key.get_secret_value().strip():
        raise ValueError("ENTSOE_API_KEY is required for live mode")
    params["securityToken"] = settings.entsoe_api_key.get_secret_value()
    for attempt in range(3):
        response = get(client, "https://web-api.tp.entsoe.eu/api", params, accepted_status=400)
        received = datetime.now(UTC)
        if response.status_code == 400:
            try:
                if no_matching_data(fromstring(response.content, forbid_dtd=True)):
                    return []
            except ParseError:
                pass
            raise SourceError("source returned HTTP 400")
        try:
            return [
                record
                for xml in documents(response.content)
                for record in parse_document(xml, product, zone, peer, start, end, received)
            ]
        except PublicationAheadOfReceipt:
            if attempt == 2:
                raise
            time.sleep(0.5)
    raise AssertionError("unreachable")
