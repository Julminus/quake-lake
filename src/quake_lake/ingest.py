"""Bronze ingestion: fetch raw JSON from USGS and BMKG and store it unchanged.

Layout under the bronze root (one ``ingest_date`` per run, in UTC):

    source=usgs/ingest_date=2026-11-20/20150101T000000Z_20150201T000000Z.json
    source=usgs/ingest_date=2026-12-12/updated_20261205T000000Z_20261212T000000Z.json
    source=usgs/ingest_date=2026-12-12/updated_20261205T000000Z_20150101T000000Z_20201221T120000Z.json
    source=bmkg/ingest_date=2026-11-20/autogempa_20261120T180432Z.json

The third is one piece of a query by update time that matched more than USGS's
20,000 events: such a window is fetched in origin-time pieces, each named by its range.

Bronze keeps exactly the bytes the source sent. A payload is only checked for
the shape that proves it is the real feed (not an error page) and counted;
parsing, typing and deduplication are the silver layer's job.
"""

from __future__ import annotations

import json
import os
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any
from urllib.parse import urlencode, urlsplit

from quake_lake.fetch import Fetch, FetchError, fetch
from quake_lake.storage import Storage

USGS_URL = "https://earthquake.usgs.gov/fdsnws/event/1/query"
# Set, these replace USGS_URL and BMKG_URL (read once per run, see source_url), e.g. with CI's
# stand-in server for the whole-DAG test (tests/stub_sources.py).
USGS_URL_ENV = "QUAKE_LAKE_USGS_URL"
BMKG_URL_ENV = "QUAKE_LAKE_BMKG_URL"
# The only hosts a set address may reach over plain http (urlsplit lowercases the name).
LOOPBACK = ("127.0.0.1", "::1", "localhost")
# Indonesia spans about 6°N to 11°S and 95°E to 141°E; one degree of margin on each side.
INDONESIA_BBOX = {"minlatitude": -12, "maxlatitude": 7, "minlongitude": 94, "maxlongitude": 142}
# The backfill's start (make backfill). A query by update time asks for origin times from here,
# not USGS's default of the last 30 days, and no earlier, so a revised 1990s event stays out.
HISTORY_START = datetime(2015, 1, 1, tzinfo=UTC)
BMKG_URL = "https://data.bmkg.go.id/DataMKG/TEWS"  # + /<feed>.json
# Latest event, latest 15 events of M5.0+, latest 15 felt events.
BMKG_FEEDS = ("autogempa", "gempaterkini", "gempadirasakan")

# USGS answers a query matching more than 20,000 events with HTTP 400 and this text
# (recorded: tests/fixtures/usgs-over-limit-400.txt); it has no paging cursor worth trusting
# while the catalogue changes, so such a window is split by origin time instead.
OVER_LIMIT = "matching events exceeds search limit"

Window = tuple[datetime, datetime]


class IngestError(RuntimeError):
    """A source answered with something that is not its feed."""


@dataclass(frozen=True)
class Written:
    key: str
    events: int
    size: int


def month_windows(start: datetime, end: datetime) -> list[Window]:
    """Calendar-month windows from ``start`` to ``end`` (the first and last may be partial).

    USGS answers at most 20,000 events per query; the busiest month since 2015
    in the Indonesia box had 606 (August 2026), so one query per month is safe.
    """
    windows: list[Window] = []
    lo = start
    while lo < end:
        hi = min(_next_month(lo), end)
        windows.append((lo, hi))
        lo = hi
    return windows


def usgs_url(
    start: datetime,
    end: datetime,
    updated_after: datetime | None = None,
    *,
    base: str | None = None,
) -> str:
    """Events with an origin time from ``start`` to ``end``; with ``updated_after``, only
    those USGS added, revised or deleted after it (a deleted one has status "deleted").
    ``base`` is the endpoint, already checked by source_url (default: checked here)."""
    # USGS treats both ends as inclusive, so an event exactly on a boundary can
    # appear in two windows; silver deduplicates on the event id.
    query = {
        "format": "geojson",
        "starttime": _iso(start),
        "endtime": _iso(end),
        # A monthly backfill leaves deleted events out; a query by update time must carry
        # them, or silver would keep the last version it had (measured: 4 in a year).
        **(
            {"updatedafter": _iso(updated_after), "includedeleted": "true"} if updated_after else {}
        ),
        **INDONESIA_BBOX,
        "orderby": "time-asc",
    }
    return f"{base or source_url(USGS_URL_ENV, USGS_URL)}?{urlencode(query)}"


def source_url(env: str, default: str) -> str:
    """The address in the environment variable ``env`` if set, else ``default``.

    Only http(s) with a host, since urllib would also open a file:, ftp: or data: URL; and
    plain http only to this machine (the stand-in server's), never in the clear. No query or
    fragment (the path is built on), and no user:password@, which error messages would show.
    A refused value isn't echoed either: its query or user part may hold a key."""
    url = (os.environ.get(env) or "").strip() or default
    try:
        parts = urlsplit(url)
        ok = (
            bool(parts.hostname)
            and (parts.scheme == "https" or (parts.scheme == "http" and parts.hostname in LOOPBACK))
            and (parts.port is None or parts.port > 0)  # .port raises past 65535 or on "abc"
            and "@" not in parts.netloc
        )
    except ValueError:  # urlsplit's and .port's own messages quote the value
        ok = False
    # "?" and "#" even with nothing after them (urlsplit reports those as ""), and no space or
    # control character (urlsplit drops tabs and newlines without a word; http.client wouldn't).
    if not ok or "?" in url or "#" in url or not url.isprintable() or " " in url:
        raise ValueError(
            f"{env} must be an https URL with a host (http only to 127.0.0.1, ::1 or localhost), "
            f"and no query or user:password@, like {default} (its value isn't shown: it may "
            "hold a key)"
        )
    return url.rstrip("/")


def ingest_usgs(
    storage: Storage,
    windows: Iterable[Window],
    *,
    now: datetime,
    updated_after: datetime | None = None,
    fetch: Fetch = fetch,
    base: str | None = None,
) -> list[Written]:
    """One request and one bronze object per window under USGS's limit (named
    ``updated_<updated_after>_<end>`` with
    ``updated_after``: its start is always HISTORY_START, and ``end`` is the end of the
    origin times; changes after ``end`` are in the answer too).

    A window over USGS's 20,000-event limit is halved by origin time until every piece
    fits; each piece is then one object, named by its own range, stored only once every
    piece has arrived and is a FeatureCollection. ``base``: as for usgs_url."""
    base = base or source_url(USGS_URL_ENV, USGS_URL)
    written = []
    for window in windows:
        pieces = _usgs_pieces(*window, updated_after, fetch, base)
        counts = [_usgs_events(body) for _, _, body in pieces]  # all checked before any put
        for (start, end, body), events in zip(pieces, counts, strict=True):
            name = f"{_stamp(start)}_{_stamp(end)}"
            # Silver reads the last stamp as the fetch time; a piece's is its own end, which
            # only breaks ties between copies with the same `updated` (silver._newest).
            if updated_after:  # unsplit, the start is HISTORY_START and stays out of the name
                name = f"updated_{_stamp(updated_after)}_{name if len(pieces) > 1 else _stamp(end)}"
            key = f"{_prefix('usgs', now)}/{name}.json"
            storage.put(key, body)
            written.append(Written(key, events, len(body)))
    return written


def _usgs_events(body: bytes) -> int:
    doc = _json(body, "USGS")
    features = doc.get("features") if doc.get("type") == "FeatureCollection" else None
    if not isinstance(features, list):
        raise IngestError(f"USGS answer is not a GeoJSON FeatureCollection: {body[:200]!r}")
    return len(features)


def _usgs_pieces(
    start: datetime, end: datetime, updated_after: datetime | None, fetch: Fetch, base: str
) -> list[tuple[datetime, datetime, bytes]]:
    """``[(start, end, body)]``, or past USGS's limit the pieces of both halves, in order.

    Both ends are inclusive, so an event on a cut is in two pieces; silver keeps one."""
    try:
        return [(start, end, fetch(usgs_url(start, end, updated_after, base=base)))]
    except FetchError as e:
        half = (end - start) // timedelta(seconds=2)  # whole seconds, as the query has them
        if OVER_LIMIT not in str(e) or half < 1:
            raise
    mid = start + timedelta(seconds=half)
    return _usgs_pieces(start, mid, updated_after, fetch, base) + _usgs_pieces(
        mid, end, updated_after, fetch, base
    )


def ingest_bmkg(
    storage: Storage,
    *,
    now: datetime,
    feeds: Sequence[str] = BMKG_FEEDS,
    fetch: Fetch = fetch,
    base: str | None = None,
) -> list[Written]:
    """One snapshot per feed. The feeds only hold the latest events, so poll them often.
    ``base`` is the feeds' folder, already checked by source_url (default: checked here)."""
    base = base or source_url(BMKG_URL_ENV, BMKG_URL)
    written = []
    for feed in feeds:
        body = fetch(f"{base}/{feed}.json")
        gempa = _json(body, "BMKG").get("Infogempa", {})
        gempa = gempa.get("gempa") if isinstance(gempa, dict) else None
        if not isinstance(gempa, dict | list):
            raise IngestError(f"BMKG {feed} answer has no Infogempa.gempa: {body[:200]!r}")
        key = f"{_prefix('bmkg', now)}/{feed}_{_stamp(now)}.json"
        storage.put(key, body)
        written.append(Written(key, 1 if isinstance(gempa, dict) else len(gempa), len(body)))
    return written


def _json(body: bytes, source: str) -> dict[str, Any]:
    try:
        doc = json.loads(body)
    except ValueError:
        raise IngestError(f"{source} answer is not JSON: {body[:200]!r}") from None
    if not isinstance(doc, dict):
        raise IngestError(f"{source} answer is not a JSON object: {body[:200]!r}")
    return doc


def _prefix(source: str, now: datetime) -> str:
    return f"source={source}/ingest_date={_utc(now).date().isoformat()}"


def _stamp(t: datetime) -> str:
    return _utc(t).strftime("%Y%m%dT%H%M%SZ")


def _iso(t: datetime) -> str:
    return _utc(t).strftime("%Y-%m-%dT%H:%M:%S")


def _next_month(t: datetime) -> datetime:
    """Midnight UTC on the first day of the month after ``t``."""
    t = _utc(t)
    year, month = (t.year + 1, 1) if t.month == 12 else (t.year, t.month + 1)
    return datetime(year, month, 1, tzinfo=UTC)


def _utc(t: datetime) -> datetime:
    # astimezone() would read a naive time as this machine's local time (WIB here).
    if t.tzinfo is None:
        raise ValueError(f"naive datetime {t.isoformat()}: pass a timezone-aware time")
    return t.astimezone(UTC)
