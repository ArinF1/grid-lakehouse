import sqlite3
from contextlib import closing
from datetime import timedelta
from decimal import Decimal
from pathlib import Path

import pytest

from nordic_grid.contracts import GridRecord
from nordic_grid.ingestion.replay_fixtures import END, START, replay_records

RANKED = (Path(__file__).resolve().parents[1] / "sql/silver_revisions.sql").read_text()
FINAL, PRELIMINARY = [
    r for r in replay_records() if r.bidding_zone == "SE3" and r.metric == "imbalance_price"
]


def changed(record, **updates):
    return GridRecord.model_validate(record.model_dump(exclude={"record_hash"}) | updates)


def ranks(records, predicate="TRUE", params=()):
    # The shipped window query is standard SQL. Keep this regression check JVM-free.
    rows = [r.model_dump(mode="json") for r in records]
    with closing(sqlite3.connect(":memory:")) as db:
        db.execute(f"CREATE TABLE history ({', '.join(rows[0])})")
        db.executemany(f"INSERT INTO history VALUES ({', '.join(':' + k for k in rows[0])})", rows)
        result = db.execute(
            f"""
            WITH eligible AS (SELECT * FROM history WHERE {predicate}), ranked AS ({RANKED})
            SELECT record_hash, revision_rank, ordering_conflict FROM ranked
        """,
            params,
        )
        return {key: (rank, bool(conflict)) for key, rank, conflict in result}


def test_late_settlement_uses_eligible_publications_before_ranking():
    records = [FINAL, PRELIMINARY]
    between_publications = ("2025-10-27T00:00:00Z",)
    assert ranks(records) == {FINAL.record_hash: (1, False), PRELIMINARY.record_hash: (2, False)}
    assert ranks(records, "asserted_at_utc <= ?", between_publications) == {
        PRELIMINARY.record_hash: (1, False)
    }
    assert ranks(records, "ingested_at_utc <= ?", between_publications) == {}
    at_final_receipt = (FINAL.model_dump(mode="json")["ingested_at_utc"],)
    assert ranks(records, "ingested_at_utc <= ?", at_final_receipt) == {
        FINAL.record_hash: (1, False)
    }


def test_keep_ordering_conflicts_visible_only_after_both_are_eligible():
    tie = changed(
        FINAL, value=Decimal("63.820000000001"), ingested_at_utc=PRELIMINARY.ingested_at_utc
    )
    lower = changed(FINAL, source_revision=1)
    records = [FINAL, tie, lower]
    assert ranks(records) == {
        lower.record_hash: (2, False),
        FINAL.record_hash: (1, True),
        tie.record_hash: (1, True),
    }
    at_final_receipt = (FINAL.model_dump(mode="json")["ingested_at_utc"],)
    assert ranks(records, "ingested_at_utc <= ?", at_final_receipt) == {
        lower.record_hash: (2, False),
        FINAL.record_hash: (1, False),
    }


@pytest.mark.parametrize(
    "update",
    [
        {"source": "svk"},
        {"bidding_zone": "SE2"},
        {"metric": "other_price"},
        {"series": "A05"},
        {"event_start_utc": START - timedelta(minutes=15)},
        {"event_end_utc": END + timedelta(minutes=15)},
    ],
)
def test_each_series_key_component_keeps_histories_separate(update):
    other = changed(FINAL, **update)
    assert ranks([other, FINAL]) == {other.record_hash: (1, False), FINAL.record_hash: (1, False)}
