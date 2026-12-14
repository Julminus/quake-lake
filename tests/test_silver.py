from __future__ import annotations

import csv
import io
import json
import os
import subprocess
import sys
import uuid
from datetime import UTC, datetime, timedelta
from importlib.resources import files
from urllib.parse import parse_qs, urlsplit

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.dataset as ds
import pyarrow.parquet as pq
import pytest

from conftest import PALU_EVENTS, fixture
from quake_lake import silver
from quake_lake.cli import main
from quake_lake.fetch import FetchError
from quake_lake.ingest import HISTORY_START, OVER_LIMIT, ingest_usgs
from quake_lake.silver import EVENTS, build_silver
from quake_lake.storage import LocalStorage, open_storage

T0 = datetime(2026, 11, 10, tzinfo=UTC)
USGS_KEY = "source=usgs/ingest_date=2026-11-20/20261101T000000Z_20261120T000000Z.json"
BMKG_KEY = "source=bmkg/ingest_date=2026-11-20/gempaterkini_20261120T180000Z.json"


def feature(id="us1", t=T0, lat=-7.0, lon=110.0, depth=10.0, mag=5.0, updated=None, **props):
    ms = int(t.timestamp() * 1000)
    return {
        "type": "Feature",
        "id": id,
        "properties": {
            "mag": mag,
            "magType": "mb",
            "place": "somewhere",
            "time": ms,
            "updated": ms if updated is None else int(updated.timestamp() * 1000),
            "type": "earthquake",
            **props,
        },
        "geometry": {"type": "Point", "coordinates": [lon, lat, depth]},
    }


def usgs(*features) -> bytes:
    return json.dumps({"type": "FeatureCollection", "features": list(features)}).encode()


def gempa(t=T0, lat=-7.0, lon=110.0, mag="5.0", depth="10 km"):
    return {
        "DateTime": t.isoformat(),
        "Coordinates": f"{lat},{lon}",
        "Magnitude": mag,
        "Kedalaman": depth,
        "Wilayah": "somewhere",
    }


def bmkg(*records) -> bytes:
    return json.dumps({"Infogempa": {"gempa": list(records)}}).encode()


def build(tmp_path, objects):
    bronze = LocalStorage(tmp_path / "bronze")
    for key, body in objects.items():
        bronze.put(key, body)
    out = LocalStorage(tmp_path / "silver")
    return build_silver(bronze, out), out


def events(out) -> pd.DataFrame:
    if not (out.root / "events").exists():
        return pd.DataFrame(columns=EVENTS.names)
    table = ds.dataset(out.root / "events", format="parquet", partitioning="hive").to_table()
    return table.to_pandas().sort_values(["time", "event_id"], ignore_index=True)


def quarantine(out) -> list[dict]:
    return [json.loads(line) for line in out.get("quarantine/events.jsonl").splitlines()]


def files_of(out) -> dict[str, bytes]:
    return {k: out.get(k) for k in out.list()}


def test_recorded_feeds_become_typed_events(tmp_path):
    objects = {
        "source=usgs/ingest_date=2026-11-20/20180928T000000Z_20180929T000000Z.json": fixture(
            "usgs-palu-2018-09-28.json"
        ),
        **{
            f"source=bmkg/ingest_date=2026-11-20/{feed}_20261120T181200Z.json": fixture(
                f"bmkg-{feed}.json"
            )
            for feed in ("autogempa", "gempaterkini", "gempadirasakan")
        },
    }
    result, out = build(tmp_path, objects)

    df = events(out)
    bmkg_times = {
        r["DateTime"]
        for feed in ("autogempa", "gempaterkini", "gempadirasakan")
        for r in silver._open(f"x_{feed}_20261120T181200Z.json", fixture(f"bmkg-{feed}.json"))[2]
    }
    assert result.records == PALU_EVENTS + 31
    assert result.events == PALU_EVENTS + len(bmkg_times) == len(df)
    assert result.repeats == 31 - len(bmkg_times)  # the latest event is in two feeds
    assert result.quarantined == 0
    assert quarantine(out) == []
    first = pq.read_schema(out.root / "events/year=2018/month=09/part-0.parquet")
    assert first.remove_metadata() == EVENTS
    palu = df.set_index("event_id").loc["us1000h3p4"]  # the M7.5 Palu earthquake
    assert (palu["magnitude"], palu["province"], palu["province_code"]) == (
        7.5,
        "Sulawesi Tengah",
        "ID-ST",
    )
    (raw,) = [
        f
        for f in json.loads(fixture("usgs-palu-2018-09-28.json"))["features"]
        if f["id"] == "us1000h3p4"
    ]
    assert palu["time"] == pd.Timestamp(raw["properties"]["time"], unit="ms", tz="UTC")
    assert palu["time"].microsecond > 0  # the milliseconds are kept
    latest = df.set_index("event_id").loc["bmkg-20261120T175026Z"]
    assert (latest["source"], latest["depth_km"], latest["magnitude"]) == ("bmkg", 17.0, 4.6)
    assert latest["bmkg_id"] == "bmkg-20261120T175026Z"


def test_a_rebuild_writes_the_same_bytes(tmp_path):
    objects = {
        USGS_KEY: usgs(
            feature("us1"), feature("us2", t=T0 - timedelta(days=40)), feature("x", lat=9.0)
        ),
        BMKG_KEY: bmkg(gempa(t=T0 + timedelta(seconds=3)), gempa(lat=-3.0), gempa(mag="abc")),
    }
    result, out = build(tmp_path, objects)
    assert (result.merged, result.quarantined, result.events) == (1, 2, 3)
    first = files_of(out)
    build_silver(LocalStorage(tmp_path / "bronze"), out)
    assert files_of(out) == first
    assert sorted(first) == [
        "events/year=2026/month=10/part-0.parquet",
        "events/year=2026/month=11/part-0.parquet",
        "quarantine/events.jsonl",
        "state/records.parquet",
    ]


def test_the_newest_usgs_version_wins_wherever_it_is_stored(tmp_path):
    later = T0 + timedelta(days=2)
    objects = {
        # The revision sorts first by key but carries the later `updated`.
        "source=usgs/ingest_date=2026-11-19/20261101T000000Z_20261119T000000Z.json": usgs(
            feature("us1", mag=5.1, updated=later)
        ),
        USGS_KEY: usgs(feature("us1", mag=5.0)),
    }
    result, out = build(tmp_path, objects)
    assert result.repeats == 1
    assert events(out)["magnitude"].tolist() == [5.1]


def test_a_fetch_by_update_time_brings_late_events_and_late_revisions(tmp_path):
    body = fixture("usgs-updated-2026-12-03.json")
    recorded = json.loads(body)
    new = next(f for f in recorded["features"] if f["id"] == "us7000tuua")
    # us7000tuua as the 20 November backfill had it, before USGS revised it on 4 December.
    old = {
        **new,
        "properties": {
            **new["properties"],
            "place": "125 km NNW of Naisano Dua, Indonesia",
            "updated": 1793610049040,  # 2026-11-02T09:00:49.040Z
        },
    }
    bronze = LocalStorage(tmp_path / "bronze")
    bronze.put(
        "source=usgs/ingest_date=2026-11-20/20261101T000000Z_20261120T185843Z.json", usgs(old)
    )
    urls: list[str] = []

    def fetch():
        # Named by its window's end (6 November), so it sorts as an older fetch than the
        # backfill: `updated`, not the fetch time, must pick the version.
        return ingest_usgs(
            bronze,
            [(HISTORY_START, datetime(2026, 11, 6, 12, tzinfo=UTC))],
            now=datetime(2026, 12, 12, 16, tzinfo=UTC),
            updated_after=datetime(2026, 12, 3, 13, tzinfo=UTC),
            fetch=lambda u: urls.append(u) or body,
        )

    fetch()
    # The query the recording answers, recorded before the fetch asked for deletions too
    # (no event in the box was deleted after September: docs/results/usgs-deletions-s12h.json).
    assert urls == [recorded["metadata"]["url"].replace("&minlat", "&includedeleted=true&minlat")]
    out = LocalStorage(tmp_path / "silver")
    result = build_silver(bronze, out)
    assert (result.records, result.repeats, result.events) == (64, 1, 63)
    df = events(out).set_index("event_id")
    assert df.at["us7000tuua", "place"] == "79 km NW of Pante Makasar, Timor Leste"
    # An event of 5 November that USGS listed after the 20 November backfill.
    assert df.at["us7000txzs", "time"] == pd.Timestamp("2026-11-05T09:47:53.457Z")
    # Most of the answer is USGS reviewing September, two months on.
    assert (df["time"].dt.month == 9).sum() == 47

    # A retry, or a re-run of the day, writes the same key again: silver doesn't change.
    first = files_of(out)
    fetch()
    assert len(bronze.list()) == 2
    build_silver(bronze, out)
    assert files_of(out) == first


def test_a_fetch_split_past_the_limit_gives_the_same_silver(tmp_path):
    recorded = json.loads(fixture("usgs-updated-2026-12-03.json"))
    window = (HISTORY_START, datetime(2026, 11, 6, 12, tzinfo=UTC))
    after = datetime(2026, 12, 3, 13, tzinfo=UTC)

    def answer(limit: int):
        """The recording as USGS would cut it: origin times in the range, both ends inclusive."""

        def fetch(url: str) -> bytes:
            q = parse_qs(urlsplit(url).query)
            lo, hi = (datetime.fromisoformat(q[k][0] + "+00:00") for k in ("starttime", "endtime"))
            got = [
                f
                for f in recorded["features"]
                if lo <= datetime.fromtimestamp(f["properties"]["time"] / 1000, UTC) <= hi
            ]
            if len(got) > limit:
                raise FetchError(
                    f"GET {url} failed: HTTP 400: Error 400: Bad Request {len(got)} {OVER_LIMIT} of {limit}."
                )
            return usgs(*got)

        return fetch

    def silver(limit: int) -> tuple[int, pd.DataFrame]:
        bronze = LocalStorage(tmp_path / f"bronze{limit}")
        written = ingest_usgs(bronze, [window], now=T0, updated_after=after, fetch=answer(limit))
        out = LocalStorage(tmp_path / f"silver{limit}")
        build_silver(bronze, out)
        df = events(out).drop(columns="bronze_key").sort_values("event_id")
        inc = LocalStorage(tmp_path / f"incremental{limit}")
        build_silver(bronze, inc, incremental=True)  # reads the pieces' day like any other
        pd.testing.assert_frame_equal(events(inc), events(out))
        return len(written), df.reset_index(drop=True)

    (whole, one), (pieces, split) = silver(100), silver(20)
    assert (whole, pieces, len(one)) == (1, 12, 63)  # 47 in September: cut finely there
    pd.testing.assert_frame_equal(split, one)


def test_an_event_usgs_deleted_leaves_silver(tmp_path):
    body = fixture("usgs-deleted-2026-03-03.json")
    recorded = json.loads(body)
    gone = next(f for f in recorded["features"] if f["id"] == "us6000sgm9")
    assert gone["properties"]["status"] == "deleted"
    # us6000sgm9 as a backfill before 12 May had it: reviewed, with its place and magType.
    live = {
        **gone,
        "properties": {
            **gone["properties"],
            "status": "reviewed",
            "place": "Simeulue, Indonesia",
            "magType": "mb",
            "updated": gone["properties"]["time"] + 86_400_000,
        },
    }
    bronze = LocalStorage(tmp_path / "bronze")
    bronze.put(
        "source=usgs/ingest_date=2026-03-10/20260301T000000Z_20260310T000000Z.json", usgs(live)
    )
    # A BMKG event 2 s after it, which was merged into it.
    bmkg_key = "source=bmkg/ingest_date=2026-03-03/gempaterkini_20260303T060500Z.json"
    t = datetime.fromtimestamp(gone["properties"]["time"] / 1000, UTC) + timedelta(seconds=2)
    bronze.put(bmkg_key, bmkg(gempa(t=t, lat=2.54, lon=97.12)))
    out = LocalStorage(tmp_path / "silver")
    assert build_silver(bronze, out).merged == 1

    urls: list[str] = []
    ingest_usgs(
        bronze,
        [(datetime(2026, 3, 3, tzinfo=UTC), datetime(2026, 3, 4, tzinfo=UTC))],
        now=datetime(2026, 12, 12, 17, tzinfo=UTC),
        updated_after=datetime(2026, 5, 12, tzinfo=UTC),
        fetch=lambda u: urls.append(u) or body,
    )
    assert urls == [recorded["metadata"]["url"]]
    result = build_silver(bronze, out)
    df = events(out)
    assert (result.records, result.retracted, result.merged) == (8, 1, 0)
    assert "us6000sgm9" not in set(df["event_id"])
    assert len(df[df["source"] == "usgs"]) == 5  # the answer's other, live events
    assert df[df["source"] == "bmkg"]["bmkg_id"].tolist() == ["bmkg-20260303T055954Z"]


def test_a_live_version_after_the_deletion_brings_the_event_back(tmp_path):
    objects = {
        USGS_KEY: usgs(feature("us1", status="deleted", updated=T0 + timedelta(1))),
        "source=usgs/ingest_date=2026-11-21/20261101T000000Z_20261121T000000Z.json": usgs(
            feature("us1", status="reviewed", updated=T0 + timedelta(2))
        ),
    }
    result, out = build(tmp_path, objects)
    assert (result.retracted, events(out)["event_id"].tolist()) == (0, ["us1"])


LATER_KEY = "source=usgs/ingest_date=2026-11-21/20261101T000000Z_20261121T000000Z.json"


def test_a_deletion_with_no_geometry_or_type_still_removes_the_event(tmp_path):
    gone = feature("us1", status="deleted", updated=T0 + timedelta(1), type=None)
    gone["geometry"] = None
    objects = {USGS_KEY: usgs(feature("us1"), feature("us2")), LATER_KEY: usgs(gone)}
    result, out = build(tmp_path, objects)
    assert (result.retracted, result.quarantined) == (1, 0)
    assert events(out)["event_id"].tolist() == ["us2"]


def test_a_deleted_event_takes_the_ids_it_lists_with_it(tmp_path):
    # USGS merged us1 into us2, then deleted us2: neither is an event any more.
    deleted = feature("us2", status="deleted", updated=T0 + timedelta(1), ids=",us2,us1,")
    objects = {USGS_KEY: usgs(feature("us1"), feature("us3")), LATER_KEY: usgs(deleted)}
    result, out = build(tmp_path, objects)
    assert (result.repeats, result.retracted) == (1, 1)
    assert events(out)["event_id"].tolist() == ["us3"]


def test_a_bronze_whose_every_event_is_deleted_leaves_silver_as_it_was(tmp_path):
    _, out = build(tmp_path, {USGS_KEY: usgs(feature("us1"))})
    first = files_of(out)
    bronze = LocalStorage(tmp_path / "bronze")
    bronze.put(LATER_KEY, usgs(feature("us1", status="deleted", updated=T0 + timedelta(1))))
    with pytest.raises(ValueError, match=r"no live event under .* \(\d+ deleted, 0 quarantined\)"):
        build_silver(bronze, out)
    assert files_of(out) == first


def test_with_the_same_updated_the_later_fetch_wins(tmp_path):
    objects = {
        "source=usgs/ingest_date=2026-11-20/20261101T000000Z_20261120T000000Z.json": usgs(
            feature("us1", place="old")
        ),
        "source=usgs/ingest_date=2026-11-21/20261101T000000Z_20261121T000000Z.json": usgs(
            feature("us1", place="new")
        ),
    }
    _, out = build(tmp_path, objects)
    assert events(out)["place"].tolist() == ["new"]


def test_a_replaced_usgs_id_is_dropped_for_the_newer_one(tmp_path):
    objects = {
        USGS_KEY: usgs(feature("us7000aaaa", mag=5.0, ids=",us7000aaaa,")),
        "source=usgs/ingest_date=2026-11-21/20261101T000000Z_20261121T000000Z.json": usgs(
            feature("at00bbbb", mag=5.3, ids=",at00bbbb,us7000aaaa,", updated=T0 + timedelta(1))
        ),
    }
    result, out = build(tmp_path, objects)
    assert events(out)[["event_id", "magnitude"]].values.tolist() == [["at00bbbb", 5.3]]
    assert result.repeats == 1


def test_an_older_row_listing_a_newer_id_drops_nothing(tmp_path):
    # The newer row no longer lists the old id: USGS split them, so both are events.
    objects = {
        USGS_KEY: usgs(feature("at00bbbb", ids=",at00bbbb,us7000aaaa,")),
        "source=usgs/ingest_date=2026-11-21/20261101T000000Z_20261121T000000Z.json": usgs(
            feature("us7000aaaa", ids=",us7000aaaa,", updated=T0 + timedelta(1))
        ),
    }
    _, out = build(tmp_path, objects)
    assert sorted(events(out)["event_id"]) == ["at00bbbb", "us7000aaaa"]


def test_a_bmkg_event_listed_by_usgs_is_merged_into_the_usgs_row(tmp_path):
    objects = {
        USGS_KEY: usgs(feature("us1", mag=5.0)),
        # 5 s later and about 36 km north: the largest offsets measured on real pairs.
        BMKG_KEY: bmkg(gempa(t=T0 + timedelta(seconds=5), lat=-6.68, mag="5.4")),
    }
    result, out = build(tmp_path, objects)
    df = events(out)
    assert (result.merged, result.events) == (1, 1)
    assert df[["event_id", "source", "magnitude", "bmkg_id"]].values.tolist() == [
        ["us1", "usgs", 5.0, "bmkg-20261110T000005Z"]
    ]


@pytest.mark.parametrize(
    ("seconds", "lat", "merged"),
    [
        (10, -7.0, 1),  # the time tolerance is inclusive
        (-10, -7.0, 1),
        (11, -7.0, 0),
        (0, -7.85, 1),  # 94.5 km
        (0, -7.95, 0),  # 105.6 km
    ],
)
def test_merge_tolerance(tmp_path, seconds, lat, merged):
    objects = {
        USGS_KEY: usgs(feature("us1")),
        BMKG_KEY: bmkg(gempa(t=T0 + timedelta(seconds=seconds), lat=lat)),
    }
    result, out = build(tmp_path, objects)
    assert result.merged == merged
    assert len(events(out)) == 2 - merged
    assert events(out)["bmkg_id"].notna().sum() == 1  # the link, or the BMKG row itself


def test_merging_is_one_to_one_and_closest_in_time_first(tmp_path):
    objects = {
        USGS_KEY: usgs(feature("us1"), feature("us2", t=T0 + timedelta(seconds=6))),
        # Both are within 10 s of both USGS events.
        BMKG_KEY: bmkg(
            gempa(t=T0 + timedelta(seconds=1)),
            gempa(t=T0 + timedelta(seconds=4)),
            gempa(t=T0 + timedelta(seconds=2)),
        ),
    }
    result, out = build(tmp_path, objects)
    df = events(out).set_index("event_id")
    assert result.merged == 2
    assert df.loc["us1", "bmkg_id"] == "bmkg-20261110T000001Z"
    assert df.loc["us2", "bmkg_id"] == "bmkg-20261110T000004Z"
    assert df.loc["bmkg-20261110T000002Z", "source"] == "bmkg"


@pytest.mark.parametrize(
    ("objects", "reason"),
    [
        ({USGS_KEY: usgs(feature("bad", lat=8.5))}, "latitude: in_range(-12, 7) (got 8.5)"),
        ({USGS_KEY: usgs(feature("bad", lon=150.0))}, "longitude: in_range(94, 142)"),
        ({USGS_KEY: usgs(feature("bad", depth=None))}, "depth_km: not_nullable"),
        ({USGS_KEY: usgs(feature("bad", depth=900.0))}, "depth_km: in_range(-10, 800)"),
        ({USGS_KEY: usgs(feature("bad", mag=12.0))}, "magnitude: in_range(-2, 10)"),
        ({USGS_KEY: usgs(feature("bad", type=None))}, "event_type: not_nullable"),
        ({USGS_KEY: usgs(feature("", place="no id"))}, "event_id: str_length"),
        (
            {USGS_KEY: usgs(feature("bad", t=datetime(2026, 11, 20, 1, 1, tzinfo=UTC)))},
            "time is not after the fetch",
        ),
        ({USGS_KEY: usgs(feature("bad", mag="5.0"))}, "unreadable record: TypeError"),
        ({USGS_KEY: usgs(feature("bad", place=["a"]))}, "expected a string, got ['a']"),
        ({USGS_KEY: usgs(feature("bad", mag=True))}, "expected a number, got True"),
        ({USGS_KEY: usgs({"id": "bad", "properties": {}})}, "unreadable record: KeyError"),
        ({BMKG_KEY: bmkg(gempa(mag="abc"))}, "unreadable record: ValueError"),
        ({BMKG_KEY: bmkg({**gempa(), "DateTime": "2026-11-10T00:00:00"})}, "has no time zone"),
        ({BMKG_KEY: bmkg({**gempa(), "Coordinates": "-7.0"})}, "unreadable record: ValueError"),
        ({USGS_KEY: usgs(feature("bad", time=float("inf")))}, "expected a number, got Infinity"),
        ({USGS_KEY: usgs(feature("bad", mag=float("nan")))}, "expected a number, got NaN"),
        (
            {USGS_KEY: usgs(feature("bad", lat=-7.123)).replace(b"-7.123", b"-1e400")},
            "expected a number, got -1e400",
        ),
        ({USGS_KEY: usgs(feature("bad", time=10**20))}, "unreadable record: OverflowError"),
        ({USGS_KEY: usgs(feature("bad", lon=10**400))}, "unreadable record: OverflowError"),
        ({USGS_KEY: usgs(feature("bad", time=-(10**14)))}, "unreadable record: OverflowError"),
        (
            {USGS_KEY: usgs(feature("bad", t=datetime(1899, 12, 31, tzinfo=UTC)))},
            "time: greater_than_or_equal_to(1900-01-01 00:00:00+00:00)",
        ),
        ({BMKG_KEY: bmkg(gempa(mag="nan"))}, "not a finite number: 'nan'"),
        ({USGS_KEY: usgs(feature("bad", place=float("nan")))}, "expected a string, got NaN"),
        ({USGS_KEY: usgs(feature("bad", magType=float("inf")))}, "expected a string, got Infinity"),
        (
            {USGS_KEY: usgs(feature("x")).replace(b'"id": "x"', b'"id": NaN')},
            "expected a string, got NaN",
        ),
        ({BMKG_KEY: bmkg({**gempa(), "Wilayah": float("nan")})}, "expected a string, got NaN"),
        ({BMKG_KEY: bmkg(gempa(depth="inf km"))}, "not a finite number"),
        # "\ud800" in the JSON: valid JSON, but no UTF-8 for Parquet; it crashed the whole build.
        ({USGS_KEY: usgs(feature("bad", place="\ud800 Banda Sea"))}, "UnicodeEncodeError"),
        ({BMKG_KEY: bmkg({**gempa(), "Wilayah": "\udfff"})}, "UnicodeEncodeError"),
        (
            {BMKG_KEY: bmkg({**gempa(), "DateTime": "0001-01-01T00:00:00+07:00"})},
            "unreadable record: OverflowError",
        ),
    ],
)
def test_bad_records_are_quarantined_and_the_rest_still_lands(tmp_path, objects, reason):
    ((key, body),) = objects.items()
    doc = json.loads(body, parse_constant=str, parse_float=silver._float_or_text)
    raw = doc["features"][0] if key == USGS_KEY else doc["Infogempa"]["gempa"][0]
    good = "source=usgs/ingest_date=2026-11-21/a_20261121T000000Z.json"
    result, out = build(tmp_path, {key: body, good: usgs(feature("good", lat=-3.0))})

    (line,) = out.get("quarantine/events.jsonl").splitlines()
    bad = json.loads(line, parse_constant=pytest.fail)  # strict JSON: no NaN or Infinity
    assert result.quarantined == 1
    assert any(reason in e for e in bad["errors"]), bad["errors"]
    assert (bad["bronze_key"], bad["record"]) == (key, raw)
    assert events(out)["event_id"].tolist() == ["good"]


def test_a_bad_revision_does_not_replace_the_good_version(tmp_path):
    objects = {
        USGS_KEY: usgs(feature("us1", mag=5.0)),
        "source=usgs/ingest_date=2026-11-21/20261101T000000Z_20261121T000000Z.json": usgs(
            feature("us1", mag=99.0, updated=T0 + timedelta(days=1))
        ),
    }
    result, out = build(tmp_path, objects)
    assert events(out)["magnitude"].tolist() == [5.0]
    assert result.quarantined == 1
    assert result.repeats == 0


@pytest.mark.parametrize(
    ("key", "body", "reason"),
    [
        (USGS_KEY, b"<html>oops</html>", "unreadable object: Expecting value"),
        (USGS_KEY, b'{"type": "FeatureCollection"}', "unreadable object: 'features'"),
        (USGS_KEY, b'{"features": {}}', "features is not a list"),
        (BMKG_KEY, b'{"Infogempa": "x"}', "unreadable object"),
        (BMKG_KEY, b'{"Infogempa": {"gempa": "Service Unavailable"}}', "not an object or a list"),
        (BMKG_KEY, b'{"Infogempa": {"gempa": 5}}', "not an object or a list"),
        (USGS_KEY, b'{"features": ' + b"[" * 100_000, "unreadable object: maximum recursion"),
        ("source=usgs/ingest_date=2026-11-20/by-hand.json", usgs(feature()), "no fetch time"),
    ],
)
def test_an_unreadable_object_is_quarantined_whole(tmp_path, key, body, reason):
    other = "source=usgs/ingest_date=2026-11-21/a_20261121T000000Z.json"
    result, out = build(tmp_path, {key: body, other: usgs(feature("ok"))})
    (bad,) = quarantine(out)
    assert reason in bad["errors"][0]
    assert (bad["bronze_key"], bad["record"]) == (key, None)
    assert events(out)["event_id"].tolist() == ["ok"]
    assert result.objects == 2


def test_a_partition_left_empty_is_deleted_and_nothing_else(tmp_path):
    first = {USGS_KEY: usgs(feature("us1", t=datetime(2026, 10, 31, 23, 59, tzinfo=UTC)))}
    _, out = build(tmp_path, first)
    out.put("events/README.txt", b"keep me")
    out.put("elsewhere/x.parquet", b"keep me too")
    # USGS revises the origin time across the month boundary.
    revised = usgs(feature("us1", t=datetime(2026, 11, 1, 0, 1, tzinfo=UTC), updated=T0))
    LocalStorage(tmp_path / "bronze").put(
        "source=usgs/ingest_date=2026-11-21/20261101T000000Z_20261121T000000Z.json", revised
    )
    result = build_silver(LocalStorage(tmp_path / "bronze"), out)
    assert result.deleted == 1
    assert out.list() == [
        "elsewhere/x.parquet",
        "events/README.txt",
        "events/year=2026/month=11/part-0.parquet",
        "quarantine/events.jsonl",
        "state/records.parquet",
    ]


@pytest.mark.parametrize(
    ("objects", "message"),
    [
        ({}, r"no valid record under .* \(objects read: 0, records: 0\); silver is left as it was"),
        (
            {USGS_KEY: b"<html>503 Service Unavailable</html>"},
            r"\(objects read: 1, records: 0; the first problem: unreadable object",
        ),
        (
            {USGS_KEY: usgs(feature(lat=9.0), feature(depth=None, place="x" * 10**6))},
            r"\(objects read: 1, records: 2; the first problem: latitude: in_range\(-12, 7\) \(got 9.0\)\)",
        ),
        (
            {USGS_KEY: usgs(feature(place=["x"] * 10**6))},
            r"the first problem: unreadable record: TypeError: expected a string, got \['x', [^)]{0,80}\)",
        ),
    ],
)
def test_a_bronze_with_no_valid_record_is_refused_and_silver_is_left_alone(
    tmp_path, objects, message
):
    _, out = build(tmp_path / "before", {USGS_KEY: usgs(feature())})
    before = files_of(out)
    bronze = LocalStorage(tmp_path / "bronze")
    for key, body in objects.items():
        bronze.put(key, body)
    with pytest.raises(ValueError, match=message):
        build_silver(bronze, out)
    assert files_of(out) == before


def test_other_event_types_are_kept_and_typed(tmp_path):
    _, out = build(tmp_path, {USGS_KEY: usgs(feature("v1", type="volcanic eruption", mag=None))})
    df = events(out)
    assert df["event_type"].tolist() == ["volcanic eruption"]
    assert df["magnitude"].isna().all()


@pytest.mark.parametrize(
    ("lat", "lon", "code"),
    [
        (-6.1754, 106.8272, "ID-JK"),  # Monas, Jakarta
        (-0.8917, 119.8707, "ID-ST"),  # Palu
        (-2.5900, 140.6700, "ID-PA"),  # Sentani, near Jayapura
        (-8.4932, 140.4018, "ID-PS"),  # Merauke, Papua Selatan since 2022
        (-0.8762, 131.2558, "ID-PD"),  # Kota Sorong, Papua Barat Daya since 2022
        (-8.6500, 115.2167, "ID-BA"),  # Denpasar
        (5.5483, 95.3238, "ID-AC"),  # Banda Aceh
        (-7.7956, 110.3695, "ID-YO"),  # Yogyakarta
        (2.6000, 98.8000, "ID-SU"),  # Samosir, the island in Lake Toba
        (-6.2000, 106.5500, "ID-BT"),  # Tangerang, just west of Jakarta's border
    ],
)
def test_the_province_polygon_holds_known_places(lat, lon, code):
    codes, _, km, offshore = silver._province(np.array([lat]), np.array([lon]))
    assert (codes[0], km[0], offshore[0]) == (code, 0.0, False)


def test_offshore_events_get_the_nearest_province_and_its_distance():
    codes, _, km, offshore = silver._province(
        np.array([-11.5, 7.07, -8.56]), np.array([110.0, 125.6, 125.57])
    )
    # Deep in the Indian Ocean, south of Java; Davao on Mindanao; Dili in Timor-Leste:
    # outside every Indonesian polygon, so flagged, with the nearest province.
    assert offshore.tolist() == [True, True, True]
    assert codes[0] in {"ID-JT", "ID-YO", "ID-JI"}
    assert 300 < km[0] < 400
    assert codes[1] == "ID-SA"
    assert 150 < km[1] < 250
    assert codes[2] == "ID-NT"  # West Timor
    assert 0 < km[2] < 100


def test_the_nearest_province_search_is_the_same_in_steps():
    # More points outside every polygon than one step of the search (64) takes.
    lats, lons = np.full(300, -11.5), np.linspace(105.0, 115.0, 300)
    codes, _, km, _ = silver._province(lats, lons)
    alone = [silver._province(lats[i : i + 1], lons[i : i + 1]) for i in range(300)]
    assert codes.tolist() == [a[0][0] for a in alone]
    assert km.tolist() == [a[2][0] for a in alone]
    assert len(set(codes)) > 1


def test_point_in_polygon_follows_the_even_odd_rule(monkeypatch):
    square = np.array([[0, 0], [4, 0], [4, 4], [0, 4], [0, 0]], dtype=float)
    hole = np.array([[1, 1], [3, 1], [3, 3], [1, 3], [1, 1]], dtype=float)
    island = np.array([[6, 0], [7, 0], [6.5, 1], [6, 0]], dtype=float)
    rings = [(0, square), (0, hole), (1, island)]
    xy = np.concatenate([r for _, r in rings])
    shapes = (
        np.array(["ID-AA", "ID-BB"]),
        np.array(["A", "B"]),
        rings,
        silver._unit(xy[:, 1], xy[:, 0]),
        np.concatenate([np.full(len(r), p) for p, r in rings]),
    )
    monkeypatch.setattr(silver, "_province_shapes", lambda: shapes)
    lon = np.array([0.5, 2.0, 6.5, 4.8, 4.0, 2.0])
    lat = np.array([0.5, 2.0, 0.4, 0.5, 2.0, 0.0])
    codes, _, km, offshore = silver._province(lat, lon)
    # In the square; in its hole; in the island; between them; on the square's east edge
    # (x == edge counts as outside); on its south edge (y == vertex counts as below).
    assert offshore.tolist() == [False, True, False, True, True, False]
    assert codes.tolist() == ["ID-AA", "ID-AA", "ID-BB", "ID-AA", "ID-AA", "ID-AA"]
    assert km[1] == pytest.approx(silver.EARTH_KM * np.radians(np.sqrt(2)), rel=1e-3)


def test_the_province_tables_have_the_38_provinces():
    with (files("quake_lake") / "provinces.csv").open(encoding="utf-8") as f:
        rows = list(csv.DictReader(f))
    assert len(rows) == 522
    names = {(r["province_code"], r["province"]) for r in rows}
    assert len(names) == len({c for c, _ in names}) == 38
    assert {"ID-PS", "ID-PT", "ID-PE", "ID-PD"} <= {c for c, _ in names}
    polygons = json.loads((files("quake_lake") / "provinces.json").read_bytes())["provinces"]
    assert set(polygons) == {c for c, _ in names}
    # Every ring is closed and has an area; the file stays small (the Lambda bundles src/).
    for rings in polygons.values():
        assert rings
        for ring in rings:
            assert len(ring) >= 8
            assert len(ring) % 2 == 0
            assert ring[:2] == ring[-2:]
    assert (files("quake_lake") / "provinces.json").stat().st_size < 600_000


def test_a_failure_not_tied_to_a_row_is_a_bug(tmp_path, monkeypatch):
    real = silver._frame

    def broken(rows):
        df = real(rows)
        df["latitude"] = df["latitude"].astype("str")
        return df

    monkeypatch.setattr(silver, "_frame", broken)
    with pytest.raises(RuntimeError, match="silver schema failed as a whole"):
        build(tmp_path, {USGS_KEY: usgs(feature())})


def test_cli_silver(tmp_path, capsys):
    bronze = LocalStorage(tmp_path / "bronze")
    bronze.put(USGS_KEY, usgs(feature("us1"), feature("us1"), feature("bad", lat=9.0)))
    bronze.put(BMKG_KEY, bmkg(gempa(t=T0 + timedelta(seconds=2))))
    code = main(["silver", "--bronze", str(bronze.root), "--silver", str(tmp_path / "silver")])
    out = capsys.readouterr().out.splitlines()
    assert code == 0
    assert out[:5] == [
        "read 2 bronze objects, 4 records",
        "quarantined 1 record (quarantine/events.jsonl)",
        "dropped 1 repeat of an event id",
        "dropped 0 events USGS deleted",
        "merged 1 BMKG event into the USGS event it matches",
    ]
    assert out[5].startswith(f"wrote 1 event in 1 monthly partition to {tmp_path / 'silver'} in ")


def test_cli_silver_with_no_bronze_is_an_error(tmp_path, capsys):
    assert main(["silver", "--bronze", str(tmp_path / "typo"), "--silver", str(tmp_path)]) == 1
    assert "no valid record under" in capsys.readouterr().err


def test_cli_silver_uses_the_environment_and_reports_errors(tmp_path, monkeypatch, capsys):
    monkeypatch.setenv("BRONZE_URI", str(tmp_path / "bronze"))
    monkeypatch.setenv("SILVER_URI", " ")
    assert main(["silver"]) == 1
    assert "empty storage URI" in capsys.readouterr().err


@pytest.mark.minio
@pytest.mark.skipif(
    not os.environ.get("QUAKE_LAKE_MINIO"), reason="set QUAKE_LAKE_MINIO=1 with MinIO up"
)
def test_minio_silver_round_trip():
    """Bronze and silver on a real MinIO (``make minio``): reads, writes and the stale delete."""
    root = f"s3://lake/test-{uuid.uuid4().hex}"
    bronze, out = open_storage(f"{root}/bronze"), open_storage(f"{root}/silver")
    bronze.put(USGS_KEY, usgs(feature("us1", t=datetime(2026, 10, 31, 23, 59, tzinfo=UTC))))
    assert build_silver(bronze, out).partitions == 1
    revised = usgs(feature("us1", t=datetime(2026, 11, 1, 0, 1, tzinfo=UTC), updated=T0))
    bronze.put("source=usgs/ingest_date=2026-11-21/a_20261121T000000Z.json", revised)
    assert build_silver(bronze, out).deleted == 1
    assert out.list() == [
        "events/year=2026/month=11/part-0.parquet",
        "quarantine/events.jsonl",
        "state/records.parquet",
    ]
    table = pq.read_table(io.BytesIO(out.get("events/year=2026/month=11/part-0.parquet")))
    assert table.column("event_id").to_pylist() == ["us1"]


def test_an_id_twice_in_one_object_keeps_the_later_copy(tmp_path):
    _, out = build(tmp_path, {USGS_KEY: usgs(feature("us1", place="a"), feature("us1", place="b"))})
    assert events(out)["place"].tolist() == ["b"]


def test_a_failed_write_deletes_no_stale_partition(tmp_path, monkeypatch):
    _, out = build(tmp_path, {USGS_KEY: usgs(feature("us1", t=datetime(2026, 10, 31, tzinfo=UTC)))})
    revised = usgs(feature("us1", t=datetime(2026, 11, 1, 1, tzinfo=UTC), updated=T0))
    LocalStorage(tmp_path / "bronze").put(
        "source=usgs/ingest_date=2026-11-21/20261101T000000Z_20261121T000000Z.json", revised
    )
    real = LocalStorage.put

    def put(self, key, data):
        if "month=11" in key:
            raise OSError("disk full")
        real(self, key, data)

    monkeypatch.setattr(LocalStorage, "put", put)
    with pytest.raises(OSError, match="disk full"):
        build_silver(LocalStorage(tmp_path / "bronze"), out)
    assert "events/year=2026/month=10/part-0.parquet" in out.list()


def test_a_replaced_id_is_judged_by_updated_not_by_fetch_order(tmp_path):
    objects = {
        # Fetched first, but USGS revised it later: this is the newer version.
        USGS_KEY: usgs(feature("at00bbbb", ids=",at00bbbb,us7000aaaa,", updated=T0 + timedelta(1))),
        "source=usgs/ingest_date=2026-11-21/20261101T000000Z_20261121T000000Z.json": usgs(
            feature("us7000aaaa", ids=",us7000aaaa,")
        ),
    }
    _, out = build(tmp_path, objects)
    assert events(out)["event_id"].tolist() == ["at00bbbb"]


def usgs_key(day: int, name: str = "20261101T000000Z") -> str:
    return f"source=usgs/ingest_date=2026-11-{day}/{name}_202611{day}T000000Z.json"


def bmkg_key(day: int, feed: str = "gempaterkini", hour: int = 18) -> str:
    return f"source=bmkg/ingest_date=2026-11-{day}/{feed}_202611{day}T{hour}0000Z.json"


def full_rebuild(bronze: LocalStorage, root) -> dict[str, bytes]:
    out = LocalStorage(root)
    build_silver(bronze, out)
    return files_of(out)


def test_incremental_runs_write_what_a_full_rebuild_writes_at_every_step(tmp_path):
    bmkg_later = gempa(t=T0 + timedelta(hours=2, seconds=1), lat=-3.0)
    steps = [
        {  # day 20: a backfill, BMKG, an unreadable object, a bad record, a key with no day
            usgs_key(20): usgs(
                feature("us1"),
                feature("us2", t=T0 - timedelta(days=1)),
                feature("us3", t=T0 + timedelta(hours=1), ids=",us3,"),
                feature("bad", lat=9.0),
            ),
            usgs_key(20, "20261001T000000Z"): b"<html>503</html>",
            bmkg_key(20): bmkg(gempa(t=T0 + timedelta(seconds=3)), bmkg_later),
            "source=bmkg/loose_20261120T000000Z.json": bmkg(gempa(t=T0 + timedelta(hours=5))),
        },
        {  # day 20 again: the open day is read again with its new object
            bmkg_key(20, "autogempa", 19): bmkg(gempa(t=T0 + timedelta(seconds=3)), gempa(mag="x"))
        },
        {  # day 21: a late revision of us1, us3 renamed us4, a BMKG record out of range
            usgs_key(21, "updated_20261114T000000Z"): usgs(
                feature("us1", mag=5.5, updated=T0 + timedelta(days=1)),
                feature(
                    "us4",
                    t=T0 + timedelta(hours=1),
                    ids=",us4,us3,",
                    updated=T0 + timedelta(days=1),
                ),
            ),
            bmkg_key(21): bmkg(gempa(t=T0 + timedelta(hours=3), depth="900 km")),
        },
        {  # day 22: USGS deletes an event first stored two days earlier
            usgs_key(22, "20261002T000000Z"): b"not json",
            usgs_key(22, "updated_20261115T000000Z"): usgs(
                feature(
                    "us2",
                    t=T0 - timedelta(days=1),
                    status="deleted",
                    updated=T0 + timedelta(days=2),
                )
            ),
        },
        {  # day 23: a refetch with older versions changes nothing
            usgs_key(23): usgs(
                feature("us1"),
                feature("us2", t=T0 - timedelta(days=1)),
                feature("us3", t=T0 + timedelta(hours=1), ids=",us3,"),
                feature("bad", lon=150.0),
            ),
        },
        {  # day 24: us1 deleted, so its BMKG event stands alone; USGS lists the other one late
            usgs_key(24, "updated_20261117T000000Z"): usgs(
                feature("us1", status="deleted", updated=T0 + timedelta(days=3)),
                feature("us5", t=T0 + timedelta(hours=2), lat=-3.0, updated=T0 + timedelta(days=3)),
            ),
        },
    ]
    bronze = LocalStorage(tmp_path / "bronze")
    out = LocalStorage(tmp_path / "silver")
    reads = []
    for n, objects in enumerate(steps):
        for key, body in objects.items():
            bronze.put(key, body)
        result = build_silver(bronze, out, incremental=True)
        reads.append(result.objects)
        assert result.full_because == ("no state yet" if n == 0 else "")
        assert files_of(out) == full_rebuild(bronze, tmp_path / f"full{n}")
    # Each run reads the days from the newest one the last run saw (that day may have grown
    # since), and the key with no day every time.
    assert reads == [4, 5, 7, 5, 4, 3]
    df = events(out).set_index("event_id")
    assert list(df.index) == [
        "bmkg-20261110T000003Z", "us4", "us5", "bmkg-20261110T050000Z"
    ]  # fmt: skip
    assert df.loc["us5", "bmkg_id"] == "bmkg-20261110T020001Z"
    assert [q["bronze_key"] for q in quarantine(out)] == [
        usgs_key(20, "20261001T000000Z"),  # unreadable ones first, in listing order
        usgs_key(22, "20261002T000000Z"),
        bmkg_key(20, "autogempa", 19),
        usgs_key(20),  # then the invalid ones
        usgs_key(23),
        bmkg_key(21),
    ]


def tamper(out: LocalStorage, **meta) -> None:
    table = pq.read_table(io.BytesIO(out.get(silver.STATE)))
    old = table.schema.metadata
    new = {**json.loads(old[silver._STATE_META]), **meta}
    table = table.replace_schema_metadata({**old, silver._STATE_META: json.dumps(new).encode()})
    out.put(silver.STATE, silver._parquet(table))


@pytest.mark.parametrize(
    ("change", "why"),
    [
        (lambda bronze, out, mp: None, ""),
        (lambda bronze, out, mp: out.delete(silver.STATE), "no state yet"),
        (
            lambda bronze, out, mp: mp.setattr(silver, "_fingerprint", lambda: "other"),
            "the code or a library changed",
        ),
        (
            lambda bronze, out, mp: out.put(silver.STATE, b"PAR1 not parquet"),
            "the state is unreadable",
        ),
        (
            lambda bronze, out, mp: out.put(silver.STATE, silver._parquet(pa.table({"a": [1]}))),
            "the state is unreadable (TypeError",
        ),
        (
            lambda bronze, out, mp: tamper(out, open_from=21),
            "the state is unreadable (TypeError: a field of the state's metadata",
        ),
        (  # a footer over pyarrow's thrift size limit
            lambda bronze, out, mp: mp.setattr(
                silver.pq, "read_table", lambda *a, **k: (_ for _ in ()).throw(OSError("thrift"))
            ),
            "the state is unreadable (OSError: thrift",
        ),
        (  # a fetch that ran across midnight lands under a day already closed
            lambda bronze, out, mp: bronze.put(bmkg_key(20, "autogempa"), bmkg(gempa())),
            "bronze's objects before ingest_date=2026-11-21 changed",
        ),
        (
            lambda bronze, out, mp: bronze.delete(usgs_key(20)),
            "bronze's objects before ingest_date=2026-11-21 changed",
        ),
    ],
)
def test_an_incremental_run_rebuilds_in_full_when_the_state_does_not_fit(
    tmp_path, monkeypatch, change, why
):
    bronze = LocalStorage(tmp_path / "bronze")
    bronze.put(usgs_key(20), usgs(feature("us1"), feature("us2", t=T0 + timedelta(hours=1))))
    bronze.put(bmkg_key(21), bmkg(gempa(t=T0 + timedelta(seconds=2))))
    out = LocalStorage(tmp_path / "silver")
    build_silver(bronze, out)
    change(bronze, out, monkeypatch)
    result = build_silver(bronze, out, incremental=True)
    assert result.full_because.startswith(why)
    assert result.objects == (1 if why == "" else result.listed)
    assert files_of(out) == full_rebuild(bronze, tmp_path / "full")


def test_an_exact_tie_between_two_bmkg_events_goes_to_the_smaller_id(tmp_path):
    # Both 3 s from us1 at the same place: the one listed first used to win.
    later, earlier = gempa(t=T0 + timedelta(seconds=3)), gempa(t=T0 - timedelta(seconds=3))
    _, out = build(tmp_path, {USGS_KEY: usgs(feature("us1")), BMKG_KEY: bmkg(later, earlier)})
    df = events(out).set_index("event_id")
    assert df.loc["us1", "bmkg_id"] == "bmkg-20261109T235957Z"
    assert df.loc["bmkg-20261110T000003Z", "source"] == "bmkg"


def test_cli_silver_incremental(tmp_path, capsys):
    bronze = LocalStorage(tmp_path / "bronze")
    bronze.put(usgs_key(20), usgs(feature("us1")))
    bronze.put(bmkg_key(21), bmkg(gempa(t=T0 + timedelta(seconds=2))))
    args = ["silver", "--incremental", "--bronze", str(bronze.root), "--silver", str(tmp_path)]
    assert main(args) == 0
    assert capsys.readouterr().out.startswith(
        "read 2 of 2 bronze objects (full rebuild: no state yet)\nread 2 bronze objects, 2 records\n"
    )
    assert main(args) == 0
    out = capsys.readouterr().out
    assert out.startswith(
        "read 1 of 2 bronze objects (the rest from the state)\nread 1 bronze object, 1 record\n"
    )
    assert f"in 1 monthly partition to {tmp_path} (1 of them unchanged, not rewritten) in " in out


def test_a_state_from_another_bronze_is_not_used(tmp_path):
    bronze = LocalStorage(tmp_path / "bronze")
    bronze.put(usgs_key(20), usgs(feature("us1")))
    bronze.put(bmkg_key(21), bmkg(gempa(t=T0 + timedelta(seconds=2))))
    out = LocalStorage(tmp_path / "silver")
    build_silver(bronze, out)
    # The same keys, other bytes: a copy re-fetched since, or a scratch folder.
    other = LocalStorage(tmp_path / "other")
    other.put(usgs_key(20), usgs(feature("us1", mag=6.0)))
    other.put(bmkg_key(21), bmkg(gempa(t=T0 + timedelta(seconds=2))))
    result = build_silver(other, out, incremental=True)
    assert result.full_because.startswith("the state was built from another bronze")
    assert files_of(out) == full_rebuild(other, tmp_path / "full")


def test_losing_the_newest_day_still_gives_the_full_rebuilds_events(tmp_path):
    bronze = LocalStorage(tmp_path / "bronze")
    bronze.put(usgs_key(20), usgs(feature("us1")))
    bronze.put(usgs_key(21), usgs(feature("us2", t=T0 + timedelta(hours=1))))
    bronze.put(usgs_key(22), usgs(feature("us3", t=T0 + timedelta(hours=2))))
    out = LocalStorage(tmp_path / "silver")
    build_silver(bronze, out, incremental=True)
    bronze.delete(usgs_key(22))
    assert build_silver(bronze, out, incremental=True).full_because == ""
    full = full_rebuild(bronze, tmp_path / "full")
    # Only the state differs: it keeps day 22 open, as its rows can't be split by day.
    assert {k: v for k, v in files_of(out).items() if k != silver.STATE} == {
        k: v for k, v in full.items() if k != silver.STATE
    }
    assert events(out)["event_id"].tolist() == ["us1", "us2"]


def test_a_point_gets_the_same_province_however_the_matrix_product_rounds(monkeypatch):
    # Outside every polygon, nearest to a border vertex Aceh and Sumatera Utara share: an
    # exact tie, which a product rounded a little differently (another batch, another BLAS)
    # would otherwise break either way. --incremental reuses a point's answer, so it must not.
    lat, lon = np.array([2.145]), np.array([98.132])
    want = silver._province(lat, lon)
    assert (want[0][0], want[3][0]) == ("ID-AC", True)
    matmul, rng = np.matmul, np.random.default_rng(0)
    monkeypatch.setattr(
        np,
        "matmul",
        lambda a, b: matmul(a, b) * (1 + rng.uniform(-1e-15, 1e-15, (len(a), b.shape[1]))),
    )
    for _ in range(20):
        got = silver._province(lat, lon)
        assert [g.tolist() for g in got] == [w.tolist() for w in want]


def test_the_fingerprint_follows_what_sin_cos_and_arccos_give(monkeypatch):
    math_code = silver._math_code
    here = math_code()
    assert "sin" in here[-1]
    assert "arccos" in here[-1]
    before = silver._fingerprint()
    monkeypatch.setattr(silver, "_math_code", lambda: ("another machine",))
    silver._fingerprint.cache_clear()
    try:
        assert silver._fingerprint() != before
    finally:
        silver._fingerprint.cache_clear()
    # arccos giving one other bit (a new C library) is another machine too.
    arccos = np.arccos
    monkeypatch.setattr(np, "arccos", lambda a: np.nextafter(arccos(a), 2.0))
    assert math_code()[2] != here[2]
    monkeypatch.setattr(np, "arccos", arccos)
    # numpy's experimental dispatch table gone or changed: silver still builds.
    monkeypatch.setattr(silver, "opt_func_info", lambda **kw: 1 / 0)
    assert math_code()[:3] == here[:3]
    assert math_code()[3] == "ZeroDivisionError"


def test_the_fingerprint_is_the_same_in_another_process():
    # Otherwise every --incremental run would fall back to a full rebuild.
    code = "from quake_lake import silver; print(silver._fingerprint())"
    runs = [
        subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=True)
        for _ in range(2)
    ]
    assert runs[0].stdout == runs[1].stdout == silver._fingerprint() + "\n"


class Recording(LocalStorage):
    def __init__(self, root) -> None:
        super().__init__(root)
        self.puts: list[str] = []

    def put(self, key: str, data: bytes) -> None:
        self.puts.append(key)
        super().put(key, data)


def test_an_incremental_run_computes_and_writes_only_what_changed(tmp_path, monkeypatch):
    october, september = T0 - timedelta(days=31), T0 - timedelta(days=61)
    bronze = LocalStorage(tmp_path / "bronze")
    bronze.put(
        usgs_key(19),
        usgs(
            feature("us1"),
            feature("us2", t=october),
            feature("us3", t=september),
            feature("us5", t=T0 + timedelta(hours=1), lat=-11.5),  # at sea
        ),
    )
    bronze.put(usgs_key(20), usgs(feature("us6", t=T0 + timedelta(hours=3), lat=-5.0)))
    out = Recording(tmp_path / "silver")
    build_silver(bronze, out, incremental=True)  # day 19 is closed: its provinces are kept
    computed = []
    province = silver._province
    monkeypatch.setattr(
        silver, "_province", lambda lats, lons: computed.append(len(lats)) or province(lats, lons)
    )
    november = "events/year=2026/month=11/part-0.parquet"
    # Computed: the events whose newest row is in an open day (the last run's newest day
    # and later); the rest come from the state.
    steps = [
        (  # us1 revised and moved, Jawa Tengah to Yogyakarta; us4 new; us6 on day 20
            usgs_key(21, "updated_20261114T000000Z"),
            usgs(
                feature("us1", lat=-7.7956, lon=110.3695, updated=T0 + timedelta(days=1)),
                feature("us4", t=T0 + timedelta(hours=2), lat=-3.0),
            ),
            3,
            [november],
        ),
        (  # us3 deleted: its month leaves silver, no other is written; us1 and us4 on day 21
            usgs_key(22, "updated_20261115T000000Z"),
            usgs(feature("us3", t=september, status="deleted", updated=T0 + timedelta(days=2))),
            2,
            [],
        ),
        (  # a refetch of us1's older version changes nothing
            usgs_key(23),
            usgs(feature("us1")),
            0,
            [],
        ),
    ]
    for n, (key, body, rows, written) in enumerate(steps):
        bronze.put(key, body)
        computed.clear()
        out.puts.clear()
        result = build_silver(bronze, out, incremental=True)
        assert result.full_because == ""
        assert sum(computed) == rows
        assert [k for k in out.puts if k.startswith("events/")] == written
        assert result.unchanged == result.partitions - len(written)
        assert files_of(out) == full_rebuild(bronze, tmp_path / f"full{n}")
    df = events(out).set_index("event_id")
    assert list(df.index) == ["us2", "us1", "us5", "us4", "us6"]
    assert df.loc["us1", ["province_code", "province_km", "offshore"]].tolist() == [
        "ID-YO",
        0,
        False,
    ]
    assert out.list("events/year=2026/month=09/") == []


def test_an_incremental_run_rewrites_a_month_that_differs_from_what_it_builds(tmp_path):
    # Compared with the file itself, not with a digest the last run kept: a month written by
    # a run that failed before its state, or damaged since, is put right.
    bronze = LocalStorage(tmp_path / "bronze")
    bronze.put(usgs_key(20), usgs(feature("us1"), feature("us2", t=T0 - timedelta(days=31))))
    bronze.put(usgs_key(21), usgs(feature("us3", t=T0 + timedelta(hours=1))))
    out = Recording(tmp_path / "silver")
    build_silver(bronze, out)
    october = "events/year=2026/month=10/part-0.parquet"
    out.put(october, out.get(october)[:-10])
    out.puts.clear()
    result = build_silver(bronze, out, incremental=True)
    assert result.full_because == ""
    assert [k for k in out.puts if k.startswith("events/")] == [october]
    assert files_of(out) == full_rebuild(bronze, tmp_path / "full")
