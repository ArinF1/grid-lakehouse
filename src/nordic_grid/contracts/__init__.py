"""Immutable event/revision contract shared by the source adapters."""

import hashlib
import json
from datetime import UTC, datetime
from decimal import Decimal
from enum import StrEnum
from typing import Annotated, Literal, Self
from zoneinfo import ZoneInfo

from pydantic import AfterValidator, BaseModel, ConfigDict, Field, model_validator


def as_utc(value: datetime) -> datetime:
    if value.utcoffset() is None:
        raise ValueError("timezone offset required")
    result = value.astimezone(UTC)
    if result.astimezone(value.tzinfo).replace(tzinfo=None) != value.replace(tzinfo=None):
        raise ValueError("nonexistent local time")
    return result


def stockholm_utc(wall_time: datetime, *, fold: Literal[0, 1] | None = None) -> datetime:
    """Resolve Swedish wall time. A repeated hour requires an explicit occurrence."""
    if wall_time.tzinfo is not None:
        raise ValueError("expected a local wall time without an offset")
    zone = ZoneInfo("Europe/Stockholm")
    first = wall_time.replace(tzinfo=zone, fold=0)
    second = wall_time.replace(tzinfo=zone, fold=1)
    as_utc(first)  # Reject the spring gap before checking for an ambiguous autumn hour.
    if fold is None and first.utcoffset() != second.utcoffset():
        raise ValueError("ambiguous local time: specify fold=0 or fold=1")
    return as_utc(second if fold == 1 else first)


UtcInstant = Annotated[datetime, AfterValidator(as_utc)]
Zone = Literal["SE1", "SE2", "SE3", "SE4"]


class Revision(StrEnum):
    FORECAST = "FORECAST"
    INTRADAY = "INTRADAY"
    PRELIMINARY_SETTLEMENT = "PRELIMINARY_SETTLEMENT"
    FINAL_SETTLEMENT = "FINAL_SETTLEMENT"


class GridRecord(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, allow_inf_nan=False)

    source: Literal["svk", "smhi", "entsoe"]
    bidding_zone: Zone
    metric: str = Field(min_length=1)
    series: str = Field(min_length=1)  # Product/direction, PSR type, station or border.
    event_start_utc: UtcInstant
    event_end_utc: UtcInstant
    asserted_at_utc: UtcInstant
    ingested_at_utc: UtcInstant
    revision_type: Revision
    source_revision: int = Field(default=0, ge=0)
    value: Decimal = Field(max_digits=36, decimal_places=12)
    unit: str = Field(min_length=1)
    quality: str | None = None
    record_hash: str = ""

    @model_validator(mode="after")
    def validate_record(self) -> Self:
        if self.event_end_utc <= self.event_start_utc:
            raise ValueError("delivery interval must have positive duration")
        if self.ingested_at_utc < self.asserted_at_utc:
            raise ValueError("ingestion precedes publication")
        payload = self.model_dump(mode="json", exclude={"ingested_at_utc", "record_hash"})
        value = format(self.value, "f") if self.value else "0"
        payload["value"] = value.rstrip("0").rstrip(".") if "." in value else value
        encoded = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
        digest = hashlib.sha256(encoded.encode("utf-8")).hexdigest()
        if self.record_hash and self.record_hash != digest:
            raise ValueError("record_hash does not match content")
        object.__setattr__(self, "record_hash", digest)
        return self

    @property
    def revision_order(self) -> tuple[datetime, int]:
        """Order assertions for one series/interval independently of delivery to the pipeline."""
        return self.asserted_at_utc, self.source_revision
