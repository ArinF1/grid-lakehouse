from datetime import UTC, datetime, timedelta
from decimal import Decimal

import httpx
from pydantic import BaseModel, Field

from nordic_grid.contracts import GridRecord, Revision, UtcInstant, Zone
from nordic_grid.ingestion.http import SourceError, get

# Hourly temp/wind station, radiation station, city point longitude and latitude.
STATIONS: dict[Zone, tuple[int, int, float, float]] = {
    "SE1": (162860, 162015, 22.15, 65.58),  # Luleå
    "SE2": (127310, 134615, 17.31, 62.39),  # Sundsvall / Östersund Sol
    "SE3": (97200, 98735, 18.07, 59.33),  # Stockholm
    "SE4": (52350, 53445, 13.00, 55.61),  # Malmö / Lund Sol
}
OBS_PARAMS = {
    1: ("air_temperature", "degC"),
    4: ("wind_speed", "m/s"),
    11: ("global_irradiance", "W/m2"),
}
HOUR = timedelta(hours=1)


class Observation(BaseModel):
    date: int
    value: Decimal
    quality: str


class Resource(BaseModel):
    key: str


class Observations(BaseModel):
    updated: int
    parameter: Resource
    station: Resource
    value: list[Observation]


class ForecastStep(BaseModel):
    time: UtcInstant
    data: dict[str, Decimal]


class Forecast(BaseModel):
    created: UtcInstant = Field(alias="createdTime")
    steps: list[ForecastStep] = Field(alias="timeSeries")


def fetch_observations(client: httpx.Client, zone: Zone) -> list[GridRecord]:
    met_station, solar_station, _, _ = STATIONS[zone]
    records = []
    for parameter, (metric, unit) in OBS_PARAMS.items():
        station = solar_station if parameter == 11 else met_station
        url = (
            f"https://opendata-download-metobs.smhi.se/api/version/latest/parameter/{parameter}"
            f"/station/{station}/period/latest-day/data.json"
        )
        obs = Observations.model_validate_json(get(client, url, {}).content)
        if obs.station.key != str(station) or obs.parameter.key != str(parameter):
            raise SourceError("SMHI station or parameter differs from the request")
        published = datetime.fromtimestamp(obs.updated / 1000, UTC)
        received = datetime.now(UTC)
        for point in obs.value:
            stamp = datetime.fromtimestamp(point.date / 1000, UTC)
            # Radiation is the average of the preceding hour. Other fields are hourly samples.
            start = stamp - HOUR if parameter == 11 else stamp
            records.append(
                GridRecord(
                    source="smhi",
                    bidding_zone=zone,
                    metric=metric,
                    series=str(station),
                    event_start_utc=start,
                    event_end_utc=start + HOUR,
                    asserted_at_utc=published,
                    ingested_at_utc=received,
                    revision_type=Revision.INTRADAY,
                    value=point.value,
                    unit=unit,
                    quality=point.quality,
                )
            )
    return records


def fetch_forecast(client: httpx.Client, zone: Zone) -> list[GridRecord]:
    _, _, lon, lat = STATIONS[zone]
    url = (
        "https://opendata-download-metfcst.smhi.se/api/category/snow1g/version/1/"
        f"geotype/point/lon/{lon}/lat/{lat}/data.json"
    )
    forecast = Forecast.model_validate_json(get(client, url, {"timeseries": "24"}).content)
    received = datetime.now(UTC)
    records = []
    for step in forecast.steps:
        for metric, unit in (OBS_PARAMS[1], OBS_PARAMS[4]):
            value = step.data.get(metric)
            if value is None or value == 9999:
                raise SourceError(f"SMHI forecast missing {metric} at {step.time}")
            records.append(
                GridRecord(
                    source="smhi",
                    bidding_zone=zone,
                    metric=metric,
                    series=f"snow1g/{lon}/{lat}",
                    event_start_utc=step.time,
                    event_end_utc=step.time + HOUR,
                    asserted_at_utc=forecast.created,
                    ingested_at_utc=received,
                    revision_type=Revision.FORECAST,
                    value=value,
                    unit=unit,
                )
            )
    return records
