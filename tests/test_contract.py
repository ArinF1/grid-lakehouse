from datetime import UTC, datetime, timedelta
from zoneinfo import ZoneInfo

import pytest
from pydantic import ValidationError

from nordic_grid.contracts import GridRecord, Revision, as_utc, stockholm_utc
from nordic_grid.ingestion.replay_fixtures import replay_records


def test_repeated_stockholm_hour_has_two_distinct_instants():
    wall = datetime(2025, 10, 26, 2, 15)
    with pytest.raises(ValueError, match="ambiguous"):
        stockholm_utc(wall)
    assert stockholm_utc(wall, fold=0) == datetime(2025, 10, 26, 0, 15, tzinfo=UTC)
    assert stockholm_utc(wall, fold=1) == datetime(2025, 10, 26, 1, 15, tzinfo=UTC)


def test_spring_gap_is_rejected_and_elapsed_interval_is_real_time():
    wall = datetime(2025, 3, 30, 2, 15)
    with pytest.raises(ValueError, match="nonexistent"):
        stockholm_utc(wall)
    with pytest.raises(ValueError, match="nonexistent"):
        as_utc(wall.replace(tzinfo=ZoneInfo("Europe/Stockholm")))
    assert stockholm_utc(wall + timedelta(hours=1)) - stockholm_utc(
        wall - timedelta(hours=1)
    ) == timedelta(hours=1)


def test_hash_idempotence_and_wire_round_trip():
    row = replay_records()[0]
    data = row.model_dump(exclude={"record_hash"})
    assert GridRecord.model_validate_json(row.model_dump_json()) == row
    assert (
        GridRecord.model_validate(
            {
                **data,
                "value": f"{row.value}00",
                "asserted_at_utc": row.asserted_at_utc.astimezone(ZoneInfo("Europe/Stockholm")),
                "ingested_at_utc": row.ingested_at_utc + timedelta(days=7),
            }
        ).record_hash
        == row.record_hash
    )
    assert len(row.record_hash) == 64
    for change in [
        {"value": "-2"},
        {"series": "different"},
        {"unit": "SEK/MWh"},
        {"revision_type": "INTRADAY"},
        {"source_revision": 3},
        {"asserted_at_utc": row.asserted_at_utc - timedelta(minutes=3)},
    ]:
        assert GridRecord.model_validate(data | change).record_hash != row.record_hash
    with pytest.raises(ValidationError, match="record_hash"):
        GridRecord.model_validate(row.model_dump() | {"value": 666})


@pytest.mark.parametrize(
    "change",
    [
        {"bidding_zone": "SE0"},
        {"revision_type": "confirmed"},
        {"event_start_utc": "2025-01-01T02:00"},
        {"event_end_utc": "2000-01-01T00:00Z"},
        {"ingested_at_utc": "2000-01-01T00:00Z"},
        {"value": "NaN"},
    ],
)
def test_invalid_record_fails(change):
    with pytest.raises(ValidationError):
        GridRecord.model_validate(replay_records()[0].model_dump(exclude={"record_hash"}) | change)


@pytest.mark.parametrize("metric", ["imbalance_price", "imbalance_volume"])
def test_late_preliminary_never_supersedes_final(metric):
    rows = [r for r in replay_records() if r.metric == metric and r.bidding_zone == "SE3"]
    assert [r.revision_type for r in rows] == [
        Revision.FINAL_SETTLEMENT,
        Revision.PRELIMINARY_SETTLEMENT,
    ]
    assert rows[0].ingested_at_utc < rows[1].ingested_at_utc
    assert max(rows, key=lambda r: r.revision_order) == rows[0]
    assert rows[0].event_start_utc == rows[1].event_start_utc
    assert rows[0].series == rows[1].series
    assert rows[0].value != rows[1].value
    assert replay_records() == replay_records()
