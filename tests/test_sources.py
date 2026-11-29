import json
from datetime import UTC, datetime, timedelta

import httpx
import pytest

from nordic_grid.contracts import Revision
from nordic_grid.ingestion import http, smhi_client, svk_client


def test_svk_reserve_pagination_and_source_metadata():
    offsets = []

    def handler(req):
        assert req.url.path == "/sv/api/3/action/datastore_search"
        assert json.loads(req.url.params["filters"]) == {"bidding_zone": "SE4"}
        offset = int(req.url.params["offset"])
        offsets.append(offset)
        row = {
            "_id": 2,
            "start_time_utc": "2025-10-26T01:00:00",
            "bidding_zone": "SE4",
            "reserve_product": "mFRRCapacityMarket",
            "reserve_direction": "up",
            "price": 7.25,
            "price_unit": "EUR-MW",
            "volume": "21",
            "volume_unit": "MW",
        }
        return httpx.Response(
            200, json={"success": True, "result": {"records": [] if offset else [row]}}
        )

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        (row,) = svk_client.fetch_reserves(client, "SE4", page_size=1)
    published = datetime(2025, 10, 25, 12, tzinfo=UTC)
    price, volume = row.records(
        published_at=published,
        ingested_at=published + timedelta(days=2),
        duration=timedelta(hours=1),
        revision_type=Revision.FORECAST,
    )
    assert offsets == [0, 1]
    assert price.event_start_utc == datetime(2025, 10, 26, 1, tzinfo=UTC)
    assert price.asserted_at_utc == published
    assert (price.metric, volume.metric, volume.value) == ("reserve_price", "reserve_volume", 21)


def test_svk_ckan_error_in_successful_http_response():
    with httpx.Client(
        transport=httpx.MockTransport(lambda r: httpx.Response(200, json={"success": False}))
    ) as c:
        with pytest.raises(http.SourceError, match="SvK"):
            list(svk_client.fetch_reserves(c, "SE2"))


@pytest.mark.parametrize("zone", list(smhi_client.STATIONS))
def test_smhi_observation_coverage(zone):
    met, solar, _, _ = smhi_client.STATIONS[zone]
    published = 1735693200000

    def handler(req):
        path = req.url.path.split("/")
        parameter, station = path[5], path[7]
        assert station == str(solar if parameter == "11" else met)
        return httpx.Response(
            200,
            json={
                "updated": published,
                "station": {"key": station},
                "parameter": {"key": parameter},
                "value": [{"date": published - 3600000, "value": "3.5", "quality": "Y"}],
            },
        )

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        temp, wind, irradiance = smhi_client.fetch_observations(client, zone)
    assert [r.unit for r in (temp, wind, irradiance)] == ["degC", "m/s", "W/m2"]
    assert irradiance.event_end_utc == temp.event_start_utc
    assert wind.quality == "Y"
    assert wind.bidding_zone == zone
    assert wind.asserted_at_utc == datetime.fromtimestamp(published / 1000, UTC)


def test_smhi_forecast_uses_publication_time():
    def handler(req):
        assert "/snow1g/" in req.url.path and dict(req.url.params) == {"timeseries": "24"}
        return httpx.Response(
            200,
            json={
                "createdTime": "2025-05-02T12:10Z",
                "timeSeries": [
                    {"time": "2025-05-02T15:00Z", "data": {"air_temperature": 7, "wind_speed": 2.5}}
                ],
            },
        )

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        temp, wind = smhi_client.fetch_forecast(client, "SE3")
    assert wind.revision_type == Revision.FORECAST
    assert temp.event_start_utc > temp.asserted_at_utc
    assert wind.value == 2.5


def test_retries_back_off_and_honor_retry_after(monkeypatch):
    delays = []
    monkeypatch.setattr(http.time, "sleep", delays.append)
    responses = iter(
        [
            httpx.ReadTimeout("timed out"),
            httpx.Response(503),
            httpx.Response(429, headers={"Retry-After": "7"}),
            httpx.Response(200),
        ]
    )

    def handler(req):
        result = next(responses)
        if isinstance(result, Exception):
            raise result
        return result

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        assert http.get(client, "https://example.test/api", {}).status_code == 200
    assert delays == [1, 2, 7]


@pytest.mark.parametrize("status,max_calls", [(401, 1), (503, 4)])
def test_failures_are_bounded_and_omit_secret(monkeypatch, status, max_calls):
    monkeypatch.setattr(http.time, "sleep", lambda s: None)
    calls = []

    def handler(req):
        calls.append(req)
        return httpx.Response(status)

    with httpx.Client(transport=httpx.MockTransport(handler)) as c:
        with pytest.raises(http.SourceError) as exc:
            http.get(c, "https://example.test/api", {"securityToken": "private"})
    assert "private" not in str(exc.value)
    assert len(calls) == max_calls
