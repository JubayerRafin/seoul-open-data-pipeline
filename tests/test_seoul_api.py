from datetime import date

import pytest
import requests

from seoul_pipeline.sources import seoul_api


class FakeResponse:
    def __init__(self, payload, status=200):
        self.payload, self.status_code = payload, status

    def json(self):
        return self.payload

    def raise_for_status(self):
        if self.status_code >= 400:
            raise requests.HTTPError(str(self.status_code))


class FakeSession:
    """Serves queued responses and remembers the URLs it was asked for."""

    def __init__(self, responses):
        self.responses, self.urls = list(responses), []

    def get(self, url, timeout):
        self.urls.append(url)
        return self.responses.pop(0)


def ok_page(rows, total):
    return {
        "CardSubwayStatsNew": {
            "list_total_count": total,
            "RESULT": {"CODE": "INFO-000", "MESSAGE": "정상"},
            "row": rows,
        }
    }


def row(i):
    return {
        "USE_YMD": "20251103",
        "SBWY_ROUT_LN_NM": "2호선",
        "SBWY_STNS_NM": f"역{i}",
        "GTON_TNOPE": i,
        "GTOFF_TNOPE": i,
        "REG_YMDT": "20251106",
    }


def test_single_page_and_url_format():
    session = FakeSession([FakeResponse(ok_page([row(1), row(2)], 2))])
    ex = seoul_api.fetch_day(date(2025, 11, 3), "KEY", "http://api", session=session)
    assert len(ex.records) == 2 and ex.expected_rows == 2
    assert session.urls == ["http://api/KEY/json/CardSubwayStatsNew/1/1000/20251103"]


def test_pages_until_total_is_reached():
    pages = [
        FakeResponse(ok_page([row(1), row(2)], 5)),
        FakeResponse(ok_page([row(3), row(4)], 5)),
        FakeResponse(ok_page([row(5)], 5)),
    ]
    session = FakeSession(pages)
    ex = seoul_api.fetch_day(date(2025, 11, 3), "KEY", "http://api", page_size=2, session=session)
    assert [r["SBWY_STNS_NM"] for r in ex.records] == [f"역{i}" for i in range(1, 6)]
    assert session.urls[-1].endswith("/5/6/20251103")
    assert ex.meta["pages"] == 3


def test_no_data_yet_is_its_own_error():
    session = FakeSession([FakeResponse({"RESULT": {"CODE": "INFO-200", "MESSAGE": "해당하는 데이터가 없습니다."}})])
    with pytest.raises(seoul_api.NoDataYet):
        seoul_api.fetch_day(date(2025, 11, 3), "KEY", session=session)


def test_api_error_code_raises_with_message():
    session = FakeSession([FakeResponse({"RESULT": {"CODE": "INFO-100", "MESSAGE": "인증키가 유효하지 않습니다."}})])
    with pytest.raises(seoul_api.SeoulApiError, match="INFO-100"):
        seoul_api.fetch_day(date(2025, 11, 3), "BAD", session=session)


def test_retries_server_errors_then_succeeds():
    session = FakeSession([FakeResponse({}, 503), FakeResponse({}, 502), FakeResponse(ok_page([row(1)], 1))])
    ex = seoul_api.fetch_day(date(2025, 11, 3), "KEY", session=session, backoff_s=0)
    assert len(ex.records) == 1 and len(session.urls) == 3


def test_gives_up_after_retries():
    session = FakeSession([FakeResponse({}, 500)] * 3)
    with pytest.raises(seoul_api.SeoulApiError, match="after 3 attempts"):
        seoul_api.fetch_day(date(2025, 11, 3), "KEY", session=session, retries=2, backoff_s=0)


def test_sample_key_asks_for_five_rows_once():
    session = FakeSession([FakeResponse(ok_page([row(i) for i in range(5)], 600))])
    ex = seoul_api.fetch_day(date(2025, 11, 3), "sample", session=session)
    assert len(session.urls) == 1 and session.urls[0].endswith("/1/5/20251103")
    assert ex.meta["sample_key"] is True and len(ex.records) == 5
