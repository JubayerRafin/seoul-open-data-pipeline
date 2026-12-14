"""Client for the Seoul OpenAPI service CardSubwayStatsNew (daily ridership per station).

URL pattern (one page):
    {base}/{key}/json/CardSubwayStatsNew/{start}/{end}/{YYYYMMDD}

* At most 1,000 rows per request, so a day (~600 rows) is usually one page, but the
  client pages until it has `list_total_count` rows.
* RESULT.CODE "INFO-000" means success and "INFO-200" means no data for that date
  (not published yet). Anything else is an error (bad key, too many requests, ...).
* The key "sample" works without signing up but returns at most 5 rows.
"""

from __future__ import annotations

import time
from datetime import date

import requests

from seoul_pipeline.sources import DayExtract

SERVICE = "CardSubwayStatsNew"
RETRYABLE_STATUS = {429, 500, 502, 503, 504}


class SeoulApiError(RuntimeError):
    """The API answered with an error code, or never answered."""


class NoDataYet(SeoulApiError):
    """INFO-200: the date has not been published yet. Airflow should retry later."""


def _page_url(base_url: str, api_key: str, start: int, end: int, use_date: date) -> str:
    return f"{base_url.rstrip('/')}/{api_key}/json/{SERVICE}/{start}/{end}/{use_date:%Y%m%d}"


def _get_json(session: requests.Session, url: str, retries: int, backoff_s: float, timeout_s: float) -> dict:
    last_error: Exception | None = None
    for attempt in range(retries + 1):
        try:
            response = session.get(url, timeout=timeout_s)
            if response.status_code in RETRYABLE_STATUS:
                raise SeoulApiError(f"HTTP {response.status_code}")
            response.raise_for_status()
            return response.json()
        except (requests.ConnectionError, requests.Timeout, SeoulApiError, ValueError) as exc:
            last_error = exc
            if attempt < retries:
                time.sleep(backoff_s * (2**attempt))
    raise SeoulApiError(f"request failed after {retries + 1} attempts: {last_error}")


def _unwrap(payload: dict) -> dict:
    """Return the service block, or raise for the API's own error codes."""
    if SERVICE in payload:
        block = payload[SERVICE]
        code = block.get("RESULT", {}).get("CODE", "INFO-000")
    else:  # errors come back as a top-level RESULT without the service block
        block = {}
        code = payload.get("RESULT", {}).get("CODE", "UNKNOWN")
    if code == "INFO-200":
        raise NoDataYet("INFO-200: no data for this date yet")
    if code != "INFO-000":
        message = (block or payload).get("RESULT", {}).get("MESSAGE", "")
        raise SeoulApiError(f"{code}: {message}")
    return block


def fetch_day(
    use_date: date,
    api_key: str,
    base_url: str = "http://openapi.seoul.go.kr:8088",
    page_size: int = 1000,
    session: requests.Session | None = None,
    retries: int = 3,
    backoff_s: float = 2.0,
    timeout_s: float = 30.0,
) -> DayExtract:
    """Download every row for one day, page by page."""
    session = session or requests.Session()
    if api_key == "sample":
        # The shared demo key only serves rows 1-5: good for a smoke test, never a full day.
        page_size = 5
    records: list[dict] = []
    total: int | None = None
    start, pages = 1, 0
    while total is None or start <= total:
        url = _page_url(base_url, api_key, start, start + page_size - 1, use_date)
        block = _unwrap(_get_json(session, url, retries, backoff_s, timeout_s))
        total = int(block.get("list_total_count", 0))
        rows = block.get("row", [])
        pages += 1
        if not rows:
            break
        records.extend(rows)
        start += page_size
        if api_key == "sample":
            break
    return DayExtract(
        use_date=use_date,
        source="seoul_openapi",
        records=records,
        expected_rows=total,
        meta={"service": SERVICE, "pages": pages, "sample_key": api_key == "sample"},
    )
