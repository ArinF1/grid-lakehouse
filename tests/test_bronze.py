from datetime import timedelta, timezone
from decimal import Decimal

import pytest
from pydantic import ValidationError
from pyspark.sql import Row

from nordic_grid.contracts import GridRecord
from nordic_grid.ingestion.replay_fixtures import replay_records
from nordic_grid.streaming.bronze import validated_row


def test_bronze_input_preserves_offset_instant_decimal_and_hash():
    original = replay_records()[0]
    data = original.model_dump(exclude={"record_hash"})
    instant = original.asserted_at_utc.replace(microsecond=654321)
    data.update(asserted_at_utc=instant, value=Decimal("123456789012345678901234.567890123456"))
    expected = GridRecord.model_validate(data)
    wire = expected.model_dump_json().replace(
        instant.isoformat().replace("+00:00", "Z"),
        instant.astimezone(timezone(timedelta(hours=2))).isoformat(),
    )
    assert validated_row(Row(value=wire)) == expected.model_dump()


def test_bronze_input_rejects_payload_with_another_records_hash():
    first, second = replay_records()[:2]
    wire = first.model_dump_json().replace(first.record_hash, second.record_hash)
    with pytest.raises(ValidationError, match="record_hash does not match"):
        validated_row(Row(value=wire))
