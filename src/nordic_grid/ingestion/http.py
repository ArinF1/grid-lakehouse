import time
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime

import httpx


class SourceError(RuntimeError):
    """A source request failed. Messages omit query strings and credentials."""


def retry_delay(header: str | None, attempt: int) -> float:
    delay = float(2**attempt)
    if header is None:
        return delay
    try:
        seconds = (
            float(header)
            if header.isdecimal()
            else (parsedate_to_datetime(header) - datetime.now(UTC)).total_seconds()
        )
    except (ValueError, TypeError, OverflowError):
        return delay
    if seconds > 60:
        raise SourceError("source requested a retry after more than 60 seconds")
    return max(delay, seconds)


def get(
    client: httpx.Client, url: str, params: dict[str, str], *, accepted_status: int | None = None
) -> httpx.Response:
    for attempt in range(4):
        try:
            response = client.get(url, params=params, timeout=20)
        except httpx.TransportError:
            if attempt == 3:
                raise SourceError("source transport failed after four attempts") from None
            time.sleep(2**attempt)
            continue
        if response.is_success or response.status_code == accepted_status:
            return response
        if response.status_code not in (408, 429, 500, 502, 503, 504) or attempt == 3:
            raise SourceError(f"source returned HTTP {response.status_code}")
        time.sleep(retry_delay(response.headers.get("Retry-After"), attempt))
    raise AssertionError("unreachable")
