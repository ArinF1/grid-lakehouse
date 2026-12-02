from datetime import datetime, timedelta
from io import BytesIO
from zipfile import ZipFile

import httpx
import pytest
from pydantic import SecretStr

from nordic_grid.config import Settings
from nordic_grid.contracts import Revision
from nordic_grid.ingestion.entsoe_client import EIC, Product, fetch
from nordic_grid.ingestion.http import SourceError
from nordic_grid.ingestion.replay_fixtures import END, START

LIVE = Settings(replay_mode=False, entsoe_api_key=SecretStr("test-token"))


def no_network(req):
    pytest.fail("replay or invalid configuration tried to contact ENTSO-E")


def test_env_replay_filters_zone_product_window_and_border(monkeypatch):
    monkeypatch.setenv("REPLAY_MODE", "true")
    monkeypatch.delenv("ENTSOE_API_KEY", raising=False)
    with httpx.Client(transport=httpx.MockTransport(no_network)) as c:
        rows = fetch(c, Product.PRICE, "SE1", START, END)
        assert [r.revision_type for r in rows] == [
            Revision.FINAL_SETTLEMENT,
            Revision.PRELIMINARY_SETTLEMENT,
        ]
        assert all(r.bidding_zone == "SE1" and r.metric == "imbalance_price" for r in rows)
        assert not fetch(c, Product.FLOW, "SE1", START, END, peer="SE4")
        flow = fetch(c, Product.FLOW, "SE1", START, END, peer="SE2")
        assert len(flow) == 1
        assert fetch(c, Product.FLOW, "SE1", START, END, peer=EIC["SE2"]) == flow
        assert not fetch(c, Product.PRICE, "SE1", END, END + timedelta(hours=1))


def test_live_requires_key(monkeypatch):
    monkeypatch.setenv("REPLAY_MODE", "false")
    monkeypatch.delenv("ENTSOE_API_KEY", raising=False)
    with httpx.Client(transport=httpx.MockTransport(no_network)) as c:
        with pytest.raises(ValueError, match="ENTSOE_API_KEY"):
            fetch(c, Product.DAY_AHEAD, "SE2", START, END)


@pytest.mark.parametrize(
    "product,code,dimension,amount,query",
    [
        (
            Product.DAY_AHEAD,
            "A44",
            "auction",
            "price.amount",
            {
                "in_Domain": EIC["SE3"],
                "out_Domain": EIC["SE3"],
                "contract_MarketAgreement.type": "A01",
            },
        ),
        (Product.ACTUAL, "A75", "B19", "quantity", {"in_Domain": EIC["SE3"], "processType": "A16"}),
        (
            Product.FORECAST,
            "A69",
            "B19",
            "quantity",
            {"in_Domain": EIC["SE3"], "processType": "A01"},
        ),
        (
            Product.FLOW,
            "A11",
            "SE3>SE4",
            "quantity",
            {"out_Domain": EIC["SE3"], "in_Domain": EIC["SE4"]},
        ),
        (Product.PRICE, "A85", "A05", "imbalance_Price.amount", {"controlArea_Domain": EIC["SE3"]}),
        (Product.VOLUME, "A86", "A01", "quantity", {"controlArea_Domain": EIC["SE3"]}),
    ],
)
def test_live_requests_and_sparse_periods(product, code, dimension, amount, query):
    def handler(req):
        assert req.url.host == "web-api.tp.entsoe.eu"
        assert dict(req.url.params) == {
            "documentType": code,
            "periodStart": "202510260100",
            "periodEnd": "202510260130",
            "securityToken": "test-token",
            **query,
        }
        xml = f"""<MarketDocument xmlns="urn:test">
        <type>{code}</type><revisionNumber>2</revisionNumber>
        <createdDateTime>2025-10-28T12:00:00Z</createdDateTime><docStatus><value>A02</value></docStatus>
        <TimeSeries><currency_Unit.name>EUR</currency_Unit.name><price_Measure_Unit.name>MWH</price_Measure_Unit.name>
        <quantity_Measure_Unit.name>MAW</quantity_Measure_Unit.name><MktPSRType><psrType>B19</psrType></MktPSRType>
        <flowDirection.direction>A01</flowDirection.direction><curveType>A03</curveType>
        <Period><timeInterval><start>2025-10-26T00:45Z</start><end>2025-10-26T01:45Z</end></timeInterval>
        <resolution>PT15M</resolution><Point><position>1</position><{amount}>13.50</{amount}>
        <imbalance_Price.category>A05</imbalance_Price.category></Point>
        <Point><position>3</position><{amount}>11</{amount}>
        <imbalance_Price.category>A05</imbalance_Price.category></Point></Period></TimeSeries></MarketDocument>"""
        body = xml.encode()
        if product in (Product.PRICE, Product.VOLUME):
            buf = BytesIO()
            with ZipFile(buf, "w") as archive:
                archive.writestr("data.xml", body)
            body = buf.getvalue()
        return httpx.Response(200, content=body)

    with httpx.Client(transport=httpx.MockTransport(handler)) as c:
        rows = fetch(
            c,
            product,
            "SE3",
            START,
            END + timedelta(minutes=15),
            peer="SE4" if product == Product.FLOW else None,
            settings=LIVE,
        )
    assert [r.value for r in rows] == [13.5, 11]
    assert [r.event_start_utc for r in rows] == [START, END]
    assert all(r.series == dimension and r.source_revision == 2 for r in rows)
    if product == Product.PRICE:
        assert rows[0].revision_type == Revision.FINAL_SETTLEMENT
        assert rows[0].unit == "EUR/MWh"


def test_acknowledgement_is_visible():
    xml = (
        b"<Acknowledgement_MarketDocument><Reason><code>999</code></Reason>"
        b"</Acknowledgement_MarketDocument>"
    )
    with httpx.Client(
        transport=httpx.MockTransport(lambda req: httpx.Response(200, content=xml))
    ) as c:
        with pytest.raises(SourceError, match="999"):
            fetch(c, Product.DAY_AHEAD, "SE1", START, END, settings=LIVE)


@pytest.mark.parametrize("status", [200, 400])
def test_unavailable_product_can_be_revisited(status):
    xml = b"""<Acknowledgement_MarketDocument xmlns="urn:test"><Reason><code>999</code>
    <text>No matching data found for this request</text></Reason>
    </Acknowledgement_MarketDocument>"""
    with httpx.Client(
        transport=httpx.MockTransport(lambda req: httpx.Response(status, content=xml))
    ) as client:
        assert fetch(client, Product.ACTUAL, "SE3", START, END, settings=LIVE) == []


def test_clock_skew_retries_with_a_fresh_response(monkeypatch):
    class FixedClock(datetime):
        @classmethod
        def now(cls, tz=None):
            return START

    monkeypatch.setattr("nordic_grid.ingestion.entsoe_client.datetime", FixedClock)
    calls = 0

    def handler(req):
        nonlocal calls
        calls += 1
        published = START + timedelta(milliseconds=800) if calls == 1 else START
        xml = f"""<MarketDocument><type>A44</type><revisionNumber>1</revisionNumber>
          <createdDateTime>{published.isoformat()}</createdDateTime>
          <TimeSeries><currency_Unit.name>EUR</currency_Unit.name>
          <price_Measure_Unit.name>MWH</price_Measure_Unit.name><Period><timeInterval>
          <start>{START.isoformat()}</start><end>{END.isoformat()}</end></timeInterval>
          <resolution>PT15M</resolution><Point><position>1</position><price.amount>{calls}</price.amount>
          </Point></Period></TimeSeries></MarketDocument>"""
        return httpx.Response(200, content=xml)

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        (row,) = fetch(client, Product.DAY_AHEAD, "SE3", START, END, settings=LIVE)
    assert calls == 2 and row.value == 2 and row.asserted_at_utc == row.ingested_at_utc == START


def test_foreign_control_area_is_rejected():
    xml = (
        b"<Balancing_MarketDocument><type>A85</type>"
        b"<controlArea_Domain.mRID>10YCZ-CEPS-----N</controlArea_Domain.mRID>"
        b"</Balancing_MarketDocument>"
    )
    with httpx.Client(
        transport=httpx.MockTransport(lambda req: httpx.Response(200, content=xml))
    ) as c:
        with pytest.raises(SourceError, match="control area"):
            fetch(c, Product.PRICE, "SE1", START, END, settings=LIVE)
