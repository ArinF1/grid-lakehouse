"""Private Cloud Run endpoint invoked by the two UTC Cloud Scheduler jobs."""

import os
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING

from google.api_core.exceptions import PreconditionFailed
from google.cloud import storage  # type: ignore[import-untyped]  # SDK ships without typing metadata.

from nordic_grid.contracts import as_utc
from nordic_grid.ingestion.market_hour import AFTER_DELIVERY, FORECAST, live_records

if TYPE_CHECKING:
    from _typeshed.wsgi import StartResponse, WSGIEnvironment


def collect(stage: str, tick: datetime, *, early: bool = False) -> None:
    forecast = stage == "forecast"
    hour = tick.replace(minute=0, second=0, microsecond=0) + timedelta(hours=1 if forecast else -1)
    kind = f"early-{stage}" if early else stage
    name = f"captures/{hour:%Y%m%dT%H}-{kind}-{tick:%Y%m%dT%H%M%S%f}.jsonl"
    blob = storage.Client().bucket(os.environ["CAPTURE_BUCKET"]).blob(name)
    records = list(live_records(hour, FORECAST if forecast else AFTER_DELIVERY))
    if forecast and not records:
        raise RuntimeError("No forecast available yet")
    try:
        blob.upload_from_string(
            "".join(r.model_dump_json() + "\n" for r in records),
            content_type="application/x-ndjson",
            if_generation_match=0,
            timeout=15,
        )
    except PreconditionFailed:
        pass  # A concurrent delivery of this same tick already committed its receipt.
    print(f"{name}: {len(records)} assertions", flush=True)


def app(environ: "WSGIEnvironment", start_response: "StartResponse") -> list[bytes]:
    path = environ.get("PATH_INFO")
    if environ.get("REQUEST_METHOD") != "POST" or path not in ("/forecast", "/actual"):
        start_response("404 Not Found", [])
        return []
    now = datetime.now(UTC)
    stamp = environ.get("HTTP_X_CLOUDSCHEDULER_SCHEDULETIME", "")
    try:
        # Scheduler keeps this timestamp stable on retries across the UTC hour boundary.
        tick = as_utc(datetime.fromisoformat(stamp))
    except ValueError:
        print(f"Invalid Scheduler timestamp (present={bool(stamp)})", flush=True)
        start_response("400 Bad Request", [])
        return []
    # "Run now" can dispatch the next hourly tick ahead of its scheduled time.
    # Store previews separately so a preview cannot suppress the regular capture.
    if not -timedelta(minutes=61) <= now - tick <= timedelta(days=1):
        print(f"Scheduler timestamp outside capture window: {tick.isoformat()}", flush=True)
        start_response("400 Bad Request", [])
        return []
    try:
        collect(path[1:], tick, early=tick > now)
    except Exception as exc:
        # A provider exception may contain a request URL. Log only the safe error type.
        print(f"Capture failed: {path} {tick.isoformat()} {type(exc).__name__}", flush=True)
        start_response("503 Service Unavailable", [])
        return []
    start_response("204 No Content", [])
    return []
