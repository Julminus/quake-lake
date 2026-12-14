from __future__ import annotations

import io
import itertools
from datetime import UTC, datetime, timedelta, timezone
from email.message import Message
from urllib.error import HTTPError
from urllib.parse import parse_qs, urlsplit
from urllib.response import addinfourl

import pytest

from conftest import PALU_EVENTS, fixture
from quake_lake.fetch import FetchError, fetch
from quake_lake.ingest import (
    BMKG_FEEDS,
    BMKG_URL,
    BMKG_URL_ENV,
    HISTORY_START,
    OVER_LIMIT,
    USGS_URL,
    USGS_URL_ENV,
    IngestError,
    Written,
    ingest_bmkg,
    ingest_usgs,
    month_windows,
    source_url,
    usgs_url,
)
from quake_lake.storage import LocalStorage

WIB = timezone(timedelta(hours=7))
NOW = datetime(2026, 11, 20, 18, 4, 32, tzinfo=UTC)


def utc(*args: int) -> datetime:
    return datetime(*args, tzinfo=UTC)


def test_month_windows_cover_the_range_without_gaps():
    windows = month_windows(utc(2015, 11, 15), utc(2016, 2, 10, 6))
    assert windows == [
        (utc(2015, 11, 15), utc(2015, 12, 1)),
        (utc(2015, 12, 1), utc(2016, 1, 1)),
        (utc(2016, 1, 1), utc(2016, 2, 1)),
        (utc(2016, 2, 1), utc(2016, 2, 10, 6)),
    ]


def test_backfill_since_2015_is_one_query_per_month():
    windows = month_windows(utc(2015, 1, 1), NOW)
    assert len(windows) == 12 * 11 + 11  # 2015-01 .. 2026-11
    assert all(a < b for a, b in windows)
    assert all(b == c for (_, b), (c, _) in itertools.pairwise(windows))


def test_month_windows_empty_and_zone_aware():
    assert month_windows(NOW, NOW) == []
    assert month_windows(NOW, NOW - timedelta(days=1)) == []
    # 05:00 WIB on 1 March is still 28 February in UTC, so the first window is the
    # last two hours of February: months are UTC months, not the caller's.
    windows = month_windows(datetime(2026, 3, 1, 5, tzinfo=WIB), utc(2026, 5, 1))
    assert windows[0] == (utc(2026, 2, 28, 22), utc(2026, 3, 1))
    assert len(windows) == 3


def test_naive_times_are_refused():
    with pytest.raises(ValueError, match="naive datetime"):
        usgs_url(datetime(2026, 1, 1), NOW)


def test_usgs_url_asks_for_the_indonesia_box_in_utc():
    url = usgs_url(datetime(2018, 9, 28, 7, tzinfo=WIB), utc(2018, 9, 29))
    q = {k: v[0] for k, v in parse_qs(urlsplit(url).query).items()}
    assert url.startswith("https://earthquake.usgs.gov/fdsnws/event/1/query?")
    assert q == {
        "format": "geojson",
        "starttime": "2018-09-28T00:00:00",
        "endtime": "2018-09-29T00:00:00",
        "minlatitude": "-12",
        "maxlatitude": "7",
        "minlongitude": "94",
        "maxlongitude": "142",
        "orderby": "time-asc",
    }


def test_a_query_by_update_time_is_named_by_it(tmp_path):
    url = usgs_url(HISTORY_START, NOW, NOW - timedelta(days=7))
    q = {k: v[0] for k, v in parse_qs(urlsplit(url).query).items()}
    assert (q["starttime"], q["endtime"], q["updatedafter"], q["includedeleted"]) == (
        "2015-01-01T00:00:00",
        "2026-11-20T18:04:32",
        "2026-11-13T18:04:32",
        "true",
    )
    urls: list[str] = []
    (w,) = ingest_usgs(
        LocalStorage(tmp_path),
        [(HISTORY_START, NOW)],
        now=NOW,
        updated_after=NOW - timedelta(days=7),
        fetch=lambda u: urls.append(u) or fixture("usgs-empty.json"),
    )
    assert urls == [url]  # a normal day: one request, as before S12o
    assert (
        w.key == "source=usgs/ingest_date=2026-11-20/updated_20261113T180432Z_20261120T180432Z.json"
    )


def test_ingest_usgs_stores_the_raw_bytes_under_source_and_ingest_date(tmp_path):
    body = fixture("usgs-palu-2018-09-28.json")
    urls: list[str] = []
    storage = LocalStorage(tmp_path)
    window = (utc(2018, 9, 28), utc(2018, 9, 29))

    written = ingest_usgs(storage, [window], now=NOW, fetch=lambda u: urls.append(u) or body)

    key = "source=usgs/ingest_date=2026-11-20/20180928T000000Z_20180929T000000Z.json"
    assert written == [Written(key, PALU_EVENTS, len(body))]
    assert storage.get(key) == body  # byte for byte
    assert urls == [usgs_url(*window)]


def test_ingest_date_is_the_utc_date(tmp_path):
    # 01:00 WIB on the 21st is still the 20th in UTC.
    now = datetime(2026, 11, 21, 1, 0, tzinfo=WIB)
    w = ingest_usgs(
        LocalStorage(tmp_path),
        [(now - timedelta(days=7), now)],
        now=now,
        fetch=lambda u: fixture("usgs-empty.json"),
    )
    assert w[0].key == "source=usgs/ingest_date=2026-11-20/20261113T180000Z_20261120T180000Z.json"
    assert w[0].events == 0


@pytest.mark.parametrize(
    "body",
    [
        b"<html>503 Service Unavailable</html>",
        b"[]",
        b'{"type": "Feature", "features": []}',
        b'{"type": "FeatureCollection", "features": {"a": 1}}',
        b'{"type": "FeatureCollection"}',
        b"",
    ],
)
def test_ingest_usgs_refuses_what_is_not_a_feature_collection(tmp_path, body):
    storage = LocalStorage(tmp_path)
    with pytest.raises(IngestError, match="USGS answer"):
        ingest_usgs(storage, [(utc(2018, 9, 28), utc(2018, 9, 29))], now=NOW, fetch=lambda u: body)
    assert storage.list() == []


class Usgs:
    """Stands in for urlopen: USGS's recorded HTTP 400 for a window longer than ``limit``
    (the real catalogue over 20,000 events), else an empty collection; records each query."""

    def __init__(self, limit: timedelta) -> None:
        self.limit = limit
        self.queries: list[dict[str, str]] = []

    def __call__(self, request, timeout=None):
        q = {k: v[0] for k, v in parse_qs(urlsplit(request.full_url).query).items()}
        self.queries.append(q)
        span = datetime.fromisoformat(q["endtime"]) - datetime.fromisoformat(q["starttime"])
        if span > self.limit:
            body = io.BytesIO(fixture("usgs-over-limit-400.txt"))
            raise HTTPError(request.full_url, 400, "Bad Request", Message(), body)
        return addinfourl(io.BytesIO(fixture("usgs-empty.json")), Message(), "", 200)


def test_the_recorded_over_limit_answer_is_the_one_split_on(monkeypatch):
    monkeypatch.setattr("quake_lake.fetch.urlopen", Usgs(timedelta(0)))
    with pytest.raises(FetchError, match="HTTP 400") as e:
        fetch(usgs_url(HISTORY_START, NOW, NOW - timedelta(days=7)))
    assert OVER_LIMIT in str(e.value)  # within the 300 characters fetch keeps


def test_a_query_by_update_time_over_the_limit_is_fetched_in_halves(tmp_path, monkeypatch):
    usgs = Usgs(timedelta(days=2000))  # 2015-01-01 to NOW is 4,341 days: split twice
    monkeypatch.setattr("quake_lake.fetch.urlopen", usgs)
    storage = LocalStorage(tmp_path)
    after = NOW - timedelta(days=7)

    written = ingest_usgs(storage, [(HISTORY_START, NOW)], now=NOW, updated_after=after)

    ranges = [(q["starttime"], q["endtime"]) for q in usgs.queries]
    assert ranges == [
        ("2015-01-01T00:00:00", "2026-11-20T18:04:32"),  # 400: halved
        ("2015-01-01T00:00:00", "2020-12-10T21:02:16"),  # 400: halved
        ("2015-01-01T00:00:00", "2017-12-21T10:31:08"),
        ("2017-12-21T10:31:08", "2020-12-10T21:02:16"),
        ("2020-12-10T21:02:16", "2026-11-20T18:04:32"),  # 400: halved
        ("2020-12-10T21:02:16", "2023-12-01T07:33:24"),
        ("2023-12-01T07:33:24", "2026-11-20T18:04:32"),
    ]
    # Every piece keeps the update-time filter and the deleted events.
    assert {(q["updatedafter"], q["includedeleted"]) for q in usgs.queries} == {
        ("2026-11-13T18:04:32", "true")
    }
    day = "source=usgs/ingest_date=2026-11-20/updated_20261113T180432Z"
    assert [w.key for w in written] == [
        f"{day}_20150101T000000Z_20171221T103108Z.json",
        f"{day}_20171221T103108Z_20201210T210216Z.json",
        f"{day}_20201210T210216Z_20231201T073324Z.json",
        f"{day}_20231201T073324Z_20261120T180432Z.json",
    ]
    assert sorted(storage.list()) == sorted(w.key for w in written)


def test_a_backfill_window_over_the_limit_is_named_by_each_half(tmp_path, monkeypatch):
    usgs = Usgs(timedelta(days=20))
    monkeypatch.setattr("quake_lake.fetch.urlopen", usgs)
    written = ingest_usgs(LocalStorage(tmp_path), [(utc(2026, 8, 1), utc(2026, 9, 1))], now=NOW)
    assert [w.key.rsplit("/", 1)[1] for w in written] == [
        "20260801T000000Z_20260816T120000Z.json",
        "20260816T120000Z_20260901T000000Z.json",
    ]
    assert len(usgs.queries) == 3
    assert not any("updatedafter" in q or "includedeleted" in q for q in usgs.queries)


def test_a_window_too_short_to_split_fails_with_the_usgs_answer(tmp_path, monkeypatch):
    usgs = Usgs(timedelta(0))  # over the limit in any range: 1 s is not halved
    monkeypatch.setattr("quake_lake.fetch.urlopen", usgs)
    storage = LocalStorage(tmp_path)
    with pytest.raises(FetchError, match=OVER_LIMIT):
        ingest_usgs(storage, [(NOW, NOW + timedelta(seconds=3))], now=NOW)
    assert [(q["starttime"][-2:], q["endtime"][-2:]) for q in usgs.queries] == [
        ("32", "35"),
        ("32", "33"),  # one second: not split again
    ]
    assert storage.list() == []  # nothing stored unless every piece fits


def test_other_errors_are_not_split(tmp_path):
    urls: list[str] = []

    def broken(url: str) -> bytes:
        urls.append(url)
        raise FetchError(f"GET {url} failed: HTTP 400: Error 400: Bad Request bad starttime")

    with pytest.raises(FetchError, match="bad starttime"):
        ingest_usgs(LocalStorage(tmp_path), [(HISTORY_START, NOW)], now=NOW, fetch=broken)
    assert len(urls) == 1


def test_a_piece_that_is_not_the_feed_stores_no_piece(tmp_path):
    def answer(url: str) -> bytes:
        if "endtime=2026-11-20" in url and "starttime=2015" in url:  # the whole window
            raise FetchError(f"GET {url} failed: HTTP 400: 26965 {OVER_LIMIT} of 20000.")
        return fixture("usgs-empty.json") if "starttime=2015" in url else b"<html>busy</html>"

    storage = LocalStorage(tmp_path)
    with pytest.raises(IngestError, match="USGS answer"):
        ingest_usgs(storage, [(HISTORY_START, NOW)], now=NOW, fetch=answer)
    assert storage.list() == []  # the first half was fine, and isn't stored alone


def test_ingest_bmkg_snapshots_each_feed(tmp_path):
    storage = LocalStorage(tmp_path)
    urls: list[str] = []

    def fetch(url: str) -> bytes:
        urls.append(url)
        return fixture("bmkg-" + url.rsplit("/", 1)[1])

    written = ingest_bmkg(storage, now=NOW, fetch=fetch)

    assert [(w.key, w.events) for w in written] == [
        ("source=bmkg/ingest_date=2026-11-20/autogempa_20261120T180432Z.json", 1),
        ("source=bmkg/ingest_date=2026-11-20/gempaterkini_20261120T180432Z.json", 15),
        ("source=bmkg/ingest_date=2026-11-20/gempadirasakan_20261120T180432Z.json", 15),
    ]
    assert urls == [f"https://data.bmkg.go.id/DataMKG/TEWS/{f}.json" for f in BMKG_FEEDS]
    for w in written:
        assert storage.get(w.key) == fixture("bmkg-" + w.key.split("/")[-1].split("_")[0] + ".json")
        assert w.size == len(storage.get(w.key))


def test_ingest_bmkg_one_feed(tmp_path):
    written = ingest_bmkg(
        LocalStorage(tmp_path),
        now=NOW,
        feeds=["autogempa"],
        fetch=lambda u: fixture("bmkg-autogempa.json"),
    )
    assert len(written) == 1


@pytest.mark.parametrize(
    "body",
    [
        b"<html></html>",
        b'{"Infogempa": "x"}',
        b'{"Infogempa": {"gempa": "x"}}',
        b'{"other": 1}',
        b"[1]",
    ],
)
def test_ingest_bmkg_refuses_what_is_not_the_feed(tmp_path, body):
    storage = LocalStorage(tmp_path)
    with pytest.raises(IngestError, match="BMKG"):
        ingest_bmkg(storage, now=NOW, fetch=lambda u: body)
    assert storage.list() == []


def test_the_environment_can_point_the_fetch_elsewhere(tmp_path, monkeypatch):
    monkeypatch.setenv(USGS_URL_ENV, " http://127.0.0.1:8765/fdsnws/event/1/query/ ")
    monkeypatch.setenv(BMKG_URL_ENV, "HTTP://127.0.0.1:8765/DataMKG/TEWS")  # any case
    assert usgs_url(HISTORY_START, NOW).startswith(
        "http://127.0.0.1:8765/fdsnws/event/1/query?format=geojson&"
    )
    urls: list[str] = []
    ingest_bmkg(
        LocalStorage(tmp_path),
        now=NOW,
        feeds=["autogempa"],
        fetch=lambda u: urls.append(u) or fixture("bmkg-autogempa.json"),
    )
    assert urls == ["HTTP://127.0.0.1:8765/DataMKG/TEWS/autogempa.json"]


@pytest.mark.parametrize(
    "value",
    ["http://localhost:8765/q", "http://LocalHost/q", "http://[::1]:8765/q", "https://x.org/q"],
)
def test_plain_http_only_to_this_machine(monkeypatch, value):
    monkeypatch.setenv(USGS_URL_ENV, value)
    assert usgs_url(HISTORY_START, NOW).startswith(f"{value}?format=geojson&")


def test_the_real_addresses_are_https():
    assert source_url(USGS_URL_ENV, USGS_URL) == "https://earthquake.usgs.gov/fdsnws/event/1/query"
    assert source_url(BMKG_URL_ENV, BMKG_URL) == "https://data.bmkg.go.id/DataMKG/TEWS"


def test_an_address_checked_once_is_not_read_again(tmp_path, monkeypatch):
    """The CLI and the handler check the address once and pass it on as ``base``."""
    monkeypatch.setenv(USGS_URL_ENV, "file:///etc/passwd")
    monkeypatch.setenv(BMKG_URL_ENV, "file:///etc/passwd")
    storage = LocalStorage(tmp_path)
    urls: list[str] = []
    usgs = fixture("usgs-palu-2018-09-28.json")
    bmkg = fixture("bmkg-autogempa.json")
    window = [(HISTORY_START, NOW)]
    ingest_usgs(
        storage, window, now=NOW, base="https://x.org/q", fetch=lambda u: urls.append(u) or usgs
    )
    ingest_bmkg(
        storage,
        now=NOW,
        feeds=["autogempa"],
        base="https://x.org/TEWS",
        fetch=lambda u: urls.append(u) or bmkg,
    )
    assert urls[0].startswith("https://x.org/q?format=geojson&")
    assert urls[1] == "https://x.org/TEWS/autogempa.json"


def test_a_blank_source_url_is_the_real_one(monkeypatch):
    monkeypatch.setenv(USGS_URL_ENV, "  ")
    assert usgs_url(HISTORY_START, NOW).startswith(
        "https://earthquake.usgs.gov/fdsnws/event/1/query?"
    )


@pytest.mark.parametrize(
    "value",
    [
        "file:///etc/passwd",  # urllib would read the file
        "ftp://example.org/query",
        "data:,{}",
        "earthquake.usgs.gov/fdsnws/event/1/query",  # no scheme
        "https://",
        "https://:8080/query",
        "https://example.org/query?format=geojson",  # the query is built on
        "https://example.org/query#x",
        "https://example.org/query?",  # empty, but the query would start "??"
        "https://example.org/query#",  # empty, but the query would become a fragment
        "https://example.org:abc/query",
        "https://example.org:99999/query",
        "https://example.org:0/query",
        "https://example.org/fdsnws\n/query",  # urlsplit drops the newline silently
        "https://example.org/fdsnws /query",
        "http://example.org/query",  # plain http, to another machine
        "http://localhost.example.org/query",
        "http://127.0.0.1.example.org/query",
    ],
)
def test_a_source_url_must_be_https_with_a_host(monkeypatch, value):
    monkeypatch.setenv(USGS_URL_ENV, value)
    with pytest.raises(ValueError, match="QUAKE_LAKE_USGS_URL must be an http"):
        usgs_url(HISTORY_START, NOW)


@pytest.mark.parametrize(
    "value",
    [
        "https://me:s3cret@example.org/DataMKG/TEWS",
        "https://example.org/DataMKG/TEWS?api_key=s3cret",
        "ftp://example.org/s3cret",
        "https://me:s3cret\uff0f@example.org/x",  # urlsplit's own error would quote it
        "https://[s3cret]/x",  # likewise
        "http://[::1/s3cret",
    ],
)
def test_a_refused_source_url_is_not_echoed(tmp_path, monkeypatch, value):
    monkeypatch.setenv(BMKG_URL_ENV, value)
    with pytest.raises(ValueError, match="QUAKE_LAKE_BMKG_URL must be an http") as e:
        ingest_bmkg(LocalStorage(tmp_path), now=NOW, fetch=lambda u: b"")
    assert "s3cret" not in str(e.value)
