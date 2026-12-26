"""`quake-lake reconcile`: silver against USGS's own catalogue."""

from __future__ import annotations

import json
import re
import shlex
from datetime import UTC, datetime, timedelta
from urllib.parse import parse_qs, urlsplit

import pytest

from conftest import fixture
from quake_lake.cli import SHOWN, main
from quake_lake.fetch import FetchError
from quake_lake.ingest import HISTORY_START, OVER_LIMIT
from quake_lake.reconcile import reconcile
from quake_lake.silver import build_silver
from quake_lake.storage import LocalStorage
from test_silver import BMKG_KEY, T0, bmkg, feature, gempa, usgs

NOW = datetime(2026, 12, 20, 12, tzinfo=UTC)
LAST = datetime(2026, 12, 20, tzinfo=UTC)
KEY = "source=usgs/ingest_date=2026-12-20/updated_20261213T000000Z_20261220T000000Z.json"
OLD = datetime(2026, 11, 21, tzinfo=UTC)  # a change USGS made well before the last fetch
NEW = LAST + timedelta(hours=1)  # and one it made after it


def compare(tmp_path, lake, source, *, now=NOW, extra=None):
    """A lake whose bronze is one USGS object of ``lake``, against an answer of ``source``."""
    bronze, silver = LocalStorage(tmp_path / "bronze"), LocalStorage(tmp_path / "silver")
    for key, body in {KEY: usgs(*lake), **(extra or {})}.items():
        bronze.put(key, body)
    build_silver(bronze, silver)
    return reconcile(bronze, silver, now=now, fetch=lambda url: usgs(*source))


def kinds(differences):
    return [(d.kind, d.event_id) for d in differences]


def test_a_change_before_the_last_fetch_is_missed_and_one_after_it_is_lag(tmp_path):
    a, b, c = feature("a"), feature("b"), feature("c")
    r = compare(
        tmp_path,
        [a, b, c, feature("d"), feature("e")],
        [
            a,
            feature("b", updated=OLD),
            feature("c", updated=NEW),
            feature("d", updated=OLD, status="deleted", place=None),
            feature("e", updated=NEW, status="deleted", place=None),
            feature("late", updated=LAST),  # up to the last fetch, that second included
            feature("today", updated=NEW),
            feature("never held", updated=OLD, status="deleted"),
        ],
    )
    assert kinds(r.missed) == [("missing", "late"), ("deleted", "d"), ("revised", "b")]
    assert kinds(r.newer) == [("revised", "c"), ("missing", "today"), ("deleted", "e")]
    assert (r.last_fetch, r.lake_events, r.usgs_events, r.refused) == (LAST, 5, 5, 0)
    assert {d.place for d in r.missed} == {"somewhere"}  # a deleted one's from the lake
    # Reaches past the oldest missed change, with a day to spare for running it tomorrow.
    assert r.days(NOW) == 31
    assert NOW + timedelta(days=1) - timedelta(days=31) <= OLD


def test_a_change_the_next_daily_fetch_no_longer_reaches_is_missed_too(tmp_path):
    # The lake was left alone for 20 days: the next fetch looks back 7, not to the last one.
    now = LAST + timedelta(days=20)
    source = [
        feature("a", updated=now - timedelta(days=7)),
        feature("b", updated=now - timedelta(days=6)),
    ]
    r = compare(tmp_path, [feature("a"), feature("b")], source, now=now)
    assert (kinds(r.missed), kinds(r.newer)) == ([("revised", "a")], [("revised", "b")])


def test_nothing_is_reported_for_bmkg_new_ids_or_records_silver_refuses(tmp_path):
    r = compare(
        tmp_path,
        [
            feature("folded into"),
            feature("old id", t=T0 + timedelta(hours=1)),
            feature("now refused", t=T0 + timedelta(hours=2)),
            feature("now unreadable", t=T0 + timedelta(hours=3)),
            # Lists the id of an event USGS still answers with: silver holds only this one.
            feature("keeper", t=T0 + timedelta(hours=4), ids=",keeper,twin,"),
        ],
        [
            feature("folded into"),
            # The same version under another preferred id, so not a revision either.
            feature("new id", t=T0 + timedelta(hours=1), ids=",old id,new id,"),
            feature("now refused", lat=50.0, updated=OLD),  # outside the box
            {"id": "now unreadable"},
            "not a feature",
            feature("keeper", t=T0 + timedelta(hours=4), ids=",keeper,twin,"),
            feature("twin", t=T0 + timedelta(hours=4)),
        ],
        extra={BMKG_KEY: bmkg(gempa(), gempa(t=T0 + timedelta(days=1)))},
    )
    assert (r.missed, r.newer) == ([], [])
    assert (r.lake_events, r.refused) == (5, 3)


def test_an_event_that_left_the_answer_has_no_date_and_no_command(tmp_path):
    r = compare(tmp_path, [feature("a"), feature("moved out")], [feature("a")])
    assert kinds(r.missed) == [("gone", "moved out")]
    assert r.missed[0].changed is None
    assert r.days(NOW) is None


def test_an_event_without_an_update_time_counts_as_the_oldest(tmp_path):
    undated = feature("undated")
    undated["properties"]["updated"] = None
    r = compare(tmp_path, [feature("a")], [feature("a"), undated])
    assert kinds(r.missed) == [("missing", "undated")]
    # No further back than `quake-lake usgs --days` accepts.
    assert r.days(NOW) == (NOW - HISTORY_START).days


def test_the_catalogue_is_asked_for_in_halves_and_an_event_on_the_cut_counts_once(tmp_path):
    bronze, silver = LocalStorage(tmp_path / "bronze"), LocalStorage(tmp_path / "silver")
    bronze.put(KEY, usgs(feature("a")))
    build_silver(bronze, silver)
    before = {p: p.read_bytes() for p in tmp_path.rglob("*") if p.is_file()}
    urls = []

    def fetch(url):
        urls.append({k: v[0] for k, v in parse_qs(urlsplit(url).query).items()})
        if len(urls) == 1:
            raise FetchError(f"HTTP 400: 27024 {OVER_LIMIT} of 20000")
        return usgs(feature("a", t=datetime(2020, 1, 1, tzinfo=UTC)))

    r = reconcile(bronze, silver, now=NOW, fetch=fetch)
    assert (r.usgs_events, r.missed) == (1, [])
    assert [(u["starttime"], u["endtime"]) for u in urls] == [
        ("2015-01-01T00:00:00", "2026-12-20T12:00:00"),
        ("2015-01-01T00:00:00", "2020-12-25T18:00:00"),
        ("2020-12-25T18:00:00", "2026-12-20T12:00:00"),
    ]
    assert {u["includedeleted"] for u in urls} == {"true"}
    assert {p: p.read_bytes() for p in tmp_path.rglob("*") if p.is_file()} == before


USGS = "https://earthquake.usgs.gov/"


def test_the_command_it_prints_closes_the_gap(net, tmp_path, capsys):
    """The recorded week of changes, with 25 of its 63 events never fetched."""
    whole = json.loads(fixture("usgs-updated-2026-12-03.json"))
    bronze, silver = LocalStorage(tmp_path / "the bronze"), LocalStorage(tmp_path / "silver")
    # A fetch a moment ago, so the recorded changes are all older than it.
    stamp = f"{datetime.now(UTC):%Y%m%dT%H%M%SZ}"
    bronze.put(
        f"source=usgs/ingest_date={datetime.now(UTC):%Y-%m-%d}/updated_x_{stamp}.json",
        json.dumps({**whole, "features": whole["features"][25:]}).encode(),
    )
    build_silver(bronze, silver)
    net.routes[USGS] = json.dumps(whole).encode()
    argv = ["reconcile", "--bronze", bronze.uri, "--silver", silver.uri]

    assert main(argv) == 1
    out = capsys.readouterr().out
    assert "compared silver's 38 USGS events with the 63 USGS has\n" in out
    assert len(re.findall(r"^  missing  us\w+  2026-", out, re.M)) == SHOWN
    assert "  ... and 5 more\n" in out
    assert "INCOMPLETE: 25 missing, in " in out
    (commands,) = re.findall(r"^to close it: (.*)$", out, re.M)
    for command in commands.split(" && "):
        program, *args = shlex.split(command)
        assert program == "quake-lake"
        assert main(args) == 0

    capsys.readouterr()
    assert main(argv) == 0
    out = capsys.readouterr().out
    assert "0 changes USGS made since the last fetch" in out
    assert "complete: silver has every change up to then" in out


def test_the_cli_names_what_no_command_removes_and_what_it_left_out(net, tmp_path, capsys):
    bronze, silver = LocalStorage(tmp_path / "bronze"), LocalStorage(tmp_path / "silver")
    bronze.put(KEY, usgs(feature("a"), feature("moved out")))
    build_silver(bronze, silver)
    net.routes[USGS] = usgs(feature("a"), feature("bad", lat=50.0))
    assert main(["reconcile", "--bronze", bronze.uri, "--silver", silver.uri]) == 1
    out = capsys.readouterr().out
    assert "not compared: 1 USGS record that silver's checks refuse" in out
    assert "  gone  moved out  2026-11-10 00:00  M5.0  somewhere  (not in its answer)" in out
    assert "no command removes a gone event" in out
    assert "to close it" not in out


def test_a_lake_it_cannot_compare_or_a_failed_request_is_an_error(net, tmp_path, capsys):
    bronze, silver = LocalStorage(tmp_path / "bronze"), LocalStorage(tmp_path / "silver")
    argv = ["reconcile", "--bronze", bronze.uri, "--silver", silver.uri]
    assert main(argv) == 1
    assert "error: no USGS object under " in capsys.readouterr().err
    bronze.put(KEY, usgs(feature("a")))
    assert main(argv) == 1
    assert "error: no events under " in capsys.readouterr().err
    assert net.urls == []  # the lake is read first
    build_silver(bronze, silver)
    for answer, message in ((400, "HTTP 400"), (b"{}", "not a GeoJSON FeatureCollection")):
        net.routes[USGS] = answer
        assert main(argv) == 1
        out, err = capsys.readouterr()
        assert message in err
        assert out == ""  # never "complete" on an answer it didn't get


@pytest.mark.parametrize("change", [timedelta(milliseconds=-1), timedelta(0)])
def test_an_older_or_equal_version_at_usgs_is_no_difference(tmp_path, change):
    r = compare(tmp_path, [feature("a", updated=OLD)], [feature("a", updated=OLD + change)])
    assert (r.missed, r.newer) == ([], [])
