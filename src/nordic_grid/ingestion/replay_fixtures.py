"""Synthetic Nordic quarter-hour on the second Stockholm 02:00 of 2025-10-26."""

from datetime import UTC, datetime, timedelta
from decimal import Decimal

from nordic_grid.contracts import GridRecord, Revision, Zone

START = datetime(2025, 10, 26, 1, tzinfo=UTC)
END = START + timedelta(minutes=15)
ZONES: tuple[Zone, ...] = ("SE1", "SE2", "SE3", "SE4")


def replay_records() -> list[GridRecord]:
    records = []
    for index, zone in enumerate(ZONES):
        # (metric, series, unit, base value, revision, assertion and receipt offsets in minutes)
        samples = [
            ("day_ahead_price", "auction", "EUR/MWh", "38.4", Revision.FORECAST, -720, -719),
            ("generation_forecast", "B19", "MW", "220", Revision.FORECAST, -710, -709),
            ("generation_actual", "B19", "MW", "214", Revision.INTRADAY, 25, 26),
        ]
        if index < 3:
            samples.append(
                (
                    "physical_flow",
                    f"{zone}>{ZONES[index + 1]}",
                    "MW",
                    "312",
                    Revision.INTRADAY,
                    23,
                    25,
                )
            )
        for metric, series, unit, first, corrected in [
            ("imbalance_price", "A04", "EUR/MWh", "52.36", "49.82"),
            ("imbalance_volume", "A01", "MWh", "18.7", "17.2"),
        ]:
            # Older preliminary arrives after the final. Both refer to the same delivery interval.
            samples.extend(
                [
                    (metric, series, unit, first, Revision.PRELIMINARY_SETTLEMENT, 60, 3010),
                    (metric, series, unit, corrected, Revision.FINAL_SETTLEMENT, 2880, 2883),
                ]
            )
        for metric, series, unit, base, stage, published, received in samples:
            records.append(
                GridRecord(
                    source="entsoe",
                    bidding_zone=zone,
                    metric=metric,
                    series=series,
                    event_start_utc=START,
                    event_end_utc=END,
                    value=Decimal(base) + index * 7,
                    asserted_at_utc=START + timedelta(minutes=published),
                    ingested_at_utc=START + timedelta(minutes=received),
                    revision_type=stage,
                    source_revision=2 if stage == Revision.FINAL_SETTLEMENT else 1,
                    unit=unit,
                )
            )
    return sorted(records, key=lambda row: row.ingested_at_utc)


if __name__ == "__main__":
    for row in replay_records():
        print(row.model_dump_json())
