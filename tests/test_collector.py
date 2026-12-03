from datetime import UTC, datetime, timedelta
from unittest.mock import Mock, patch

import pytest
from google.api_core.exceptions import PreconditionFailed

from nordic_grid import collector
from nordic_grid.contracts import GridRecord
from nordic_grid.ingestion.market_hour import AFTER_DELIVERY, FORECAST
from nordic_grid.ingestion.replay_fixtures import START, replay_records


@pytest.mark.parametrize(
    ("stage", "offset", "requests"),
    [
        ("forecast", 1, FORECAST),
        ("actual", -1, AFTER_DELIVERY),
    ],
)
def test_snapshot_preserves_clocks_and_binds_retry_to_original_tick(stage, offset, requests):
    tick = START + timedelta(minutes=45)
    record = replay_records()[0]
    with (
        patch.dict("os.environ", CAPTURE_BUCKET="test-bucket"),
        patch.object(collector.storage, "Client") as client,
        patch.object(collector, "live_records", return_value=[record]) as fetch,
    ):
        bucket = client.return_value.bucket.return_value
        upload = bucket.blob.return_value.upload_from_string
        collector.collect(stage, tick)
        name = bucket.blob.call_args.args[0]
        assert name.startswith(f"captures/{START + timedelta(hours=offset):%Y%m%dT%H}-{stage}-")
        fetch.assert_called_once_with(START + timedelta(hours=offset), requests)
        assert GridRecord.model_validate_json(upload.call_args.args[0]) == record
        assert upload.call_args.kwargs["if_generation_match"] == 0
        upload.side_effect = PreconditionFailed("already committed")
        collector.collect(stage, tick)
        assert bucket.blob.call_args.args == (name,)


def test_http_capture_requires_valid_scheduler_time_and_retries_source_failure():
    response = Mock()
    request = {"PATH_INFO": "/forecast", "REQUEST_METHOD": "POST"}
    for bad_tick in ("", "2026-01-01", "2000-01-01T00:00:00Z"):
        request["HTTP_X_CLOUDSCHEDULER_SCHEDULETIME"] = bad_tick
        collector.app(request, response)
        assert response.call_args.args[0] == "400 Bad Request"
    request["HTTP_X_CLOUDSCHEDULER_SCHEDULETIME"] = datetime.now(UTC).isoformat()
    with patch.object(collector, "collect", side_effect=RuntimeError("upstream")):
        collector.app(request, response)
    assert response.call_args.args[0] == "503 Service Unavailable"


def test_forced_execution_preserves_the_upcoming_scheduled_partition():
    response = Mock()
    tick = datetime.now(UTC) + timedelta(minutes=45)
    with patch.object(collector, "collect") as collect:
        collector.app(
            {
                "PATH_INFO": "/actual",
                "REQUEST_METHOD": "POST",
                "HTTP_X_CLOUDSCHEDULER_SCHEDULETIME": tick.isoformat(),
            },
            response,
        )
    collect.assert_called_once_with("actual", tick, early=True)
    assert response.call_args.args[0] == "204 No Content"
