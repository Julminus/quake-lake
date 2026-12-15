from __future__ import annotations

import json
import sys
import threading
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from urllib.parse import parse_qs, urlsplit

import pytest

from conftest import PALU_EVENTS, fixture
from quake_lake.cli import main
from quake_lake.storage import LocalStorage
from stub_sources import serve

sys.path.insert(0, str(Path(__file__).parent.parent / "plugins"))  # as test_dag.py does
import quake_lake_alerts


def test_backfill_writes_one_object_per_month(net, tmp_path, capsys):
    bronze = tmp_path / "bronze"
    assert (
        main(["usgs", "--since", "2018-08-15", "--until", "2018-10-01", "--bronze", str(bronze)])
        == 0
    )

    keys = LocalStorage(bronze).list()
    assert [k.split("/")[-1] for k in keys] == [
        "20180815T000000Z_20180901T000000Z.json",
        "20180901T000000Z_20181001T000000Z.json",
    ]
    out = capsys.readouterr().out.splitlines()
    assert out[0] == f"{keys[0]}  {PALU_EVENTS} events  57,216 bytes"
    assert out[-1].startswith(f"wrote 2 objects to {bronze}: {2 * PALU_EVENTS} events")
    assert len(net.urls) == 2


def test_default_is_every_event_changed_in_the_last_seven_days(net, tmp_path, capsys):
    assert main(["usgs", "--bronze", str(tmp_path)]) == 0
    (url,) = net.urls
    q = {k: v[0] for k, v in parse_qs(urlsplit(url).query).items()}
    end = datetime.fromisoformat(q["endtime"]).replace(tzinfo=UTC)
    # Any origin time since the backfill's start: USGS adds and revises events weeks late.
    assert q["starttime"] == "2015-01-01T00:00:00"
    assert end - datetime.fromisoformat(q["updatedafter"]).replace(tzinfo=UTC) == timedelta(7)
    assert abs(datetime.now(UTC) - end) < timedelta(minutes=1)
    (key,) = LocalStorage(tmp_path).list()
    assert key.split("/")[-1] == f"updated_{_stamp(end - timedelta(7))}_{_stamp(end)}.json"
    assert "wrote 1 object to " in capsys.readouterr().out


def test_until_without_since_ends_the_changes_there(net, tmp_path):
    # The DAG's command: a catch-up run for 24 November asks for that run's week.
    assert main(["usgs", "--days", "7", "--until", "2026-11-24", "--bronze", str(tmp_path)]) == 0
    q = {k: v[0] for k, v in parse_qs(urlsplit(net.urls[0]).query).items()}
    assert (q["starttime"], q["endtime"], q["updatedafter"]) == (
        "2015-01-01T00:00:00",
        "2026-11-24T00:00:00",
        "2026-11-17T00:00:00",
    )
    (key,) = LocalStorage(tmp_path).list()
    assert key.endswith("/updated_20261117T000000Z_20261124T000000Z.json")


def _stamp(t: datetime) -> str:
    return t.strftime("%Y%m%dT%H%M%SZ")


def test_a_future_until_is_clamped_to_now_for_changes_too(net, tmp_path):
    assert main(["usgs", "--until", "2999-01-01", "--bronze", str(tmp_path)]) == 0
    q = {k: v[0] for k, v in parse_qs(urlsplit(net.urls[0]).query).items()}
    end = datetime.fromisoformat(q["endtime"]).replace(tzinfo=UTC)
    assert abs(end - datetime.now(UTC)) < timedelta(minutes=1)


def test_a_future_until_is_clamped_to_now(net, tmp_path):
    since = (datetime.now(UTC) - timedelta(days=3)).date().isoformat()
    assert main(["usgs", "--since", since, "--until", "2999-01-01", "--bronze", str(tmp_path)]) == 0
    end = LocalStorage(tmp_path).list()[-1].rsplit("_", 1)[1].removesuffix(".json")
    assert abs(
        datetime.strptime(end, "%Y%m%dT%H%M%SZ").replace(tzinfo=UTC) - datetime.now(UTC)
    ) < timedelta(minutes=1)


def test_bmkg(net, tmp_path, capsys):
    assert main(["bmkg", "--bronze", str(tmp_path)]) == 0
    assert len(LocalStorage(tmp_path).list()) == 3
    assert "31 events" in capsys.readouterr().out.splitlines()[-1]


def test_a_broken_bmkg_feed_does_not_stop_the_others(net, tmp_path, capsys):
    net.routes["https://data.bmkg.go.id/DataMKG/TEWS/gempaterkini.json"] = 500
    assert main(["bmkg", "--bronze", str(tmp_path)]) == 1
    names = [k.rsplit("/", 1)[1].split("_")[0] for k in LocalStorage(tmp_path).list()]
    assert names == ["autogempa", "gempadirasakan"]
    out, err = capsys.readouterr()
    assert "gempaterkini.json failed after 4 attempts: HTTP 500" in err
    assert out.splitlines()[-1].startswith("wrote 2 objects to ")


def test_bronze_defaults_to_the_environment(net, tmp_path, monkeypatch):
    monkeypatch.setenv("BRONZE_URI", str(tmp_path / "from-env"))
    assert main(["bmkg"]) == 0
    assert len(LocalStorage(tmp_path / "from-env").list()) == 3


def test_a_failure_part_way_reports_what_landed(net, tmp_path, capsys):
    net.routes["https://earthquake.usgs.gov/"] = [fixture("usgs-empty.json"), 400]
    code = main(
        ["usgs", "--since", "2018-07-01", "--until", "2018-10-01", "--bronze", str(tmp_path)]
    )
    out, err = capsys.readouterr()
    assert code == 1
    assert len(net.urls) == 2  # stopped at the failure: the third month was never asked for
    assert len(LocalStorage(tmp_path).list()) == 1
    assert "20180701T000000Z_20180801T000000Z.json" in out
    assert err.startswith("error: GET https://earthquake.usgs.gov/")
    assert err.endswith("failed: HTTP 400: server says no\n")


@pytest.mark.parametrize(
    ("argv", "message"),
    [
        (
            ["usgs", "--since", "2020-01-01", "--until", "2019-01-01"],
            "--since (2020-01-01T00:00:00+00:00) must be before --until (2019-01-01T00:00:00+00:00)",
        ),
        (["usgs", "--bronze", "gs://bucket/x"], "unsupported storage URI"),
        (["usgs", "--bronze", ""], "empty storage URI"),
        (["usgs", "--since", "2999-01-01"], "--since (2999-01-01T00:00:00+00:00) is in the future"),
        (["usgs", "--until", "2015-01-01"], "--until (2015-01-01T00:00:00+00:00) must be after"),
        (["usgs", "--days", "5000"], "--days 5000 reaches before 2015-01-01: use --since"),
    ],
)
def test_errors_exit_1_with_a_message(net, argv, message, capsys):
    assert main(argv) == 1
    assert message in capsys.readouterr().err
    assert net.urls == []


@pytest.mark.parametrize(
    ("argv", "message"),
    [
        (["usgs", "--days", "0"], "whole number of days"),
        (["usgs", "--days", "-3"], "whole number of days"),
        (["usgs", "--days", "999999999"], "from 1 to 36500"),
        (["usgs", "--since", "yesterday"], "expected an ISO date"),
        (["usgs", "--days", "3", "--since", "2020-01-01"], "not allowed with"),
        ([], "required"),
    ],
)
def test_usage_errors_exit_2(argv, message, capsys):
    with pytest.raises(SystemExit) as e:
        main(argv)
    assert e.value.code == 2
    assert message in capsys.readouterr().err


def test_timezone_in_since_is_converted_to_utc(net, tmp_path):
    assert (
        main(
            [
                "usgs",
                "--since",
                "2018-09-01T07:00:00+07:00",
                "--until",
                "2018-09-02",
                "--bronze",
                str(tmp_path),
            ]
        )
        == 0
    )
    assert LocalStorage(tmp_path).list()[0].endswith("/20180901T000000Z_20180902T000000Z.json")


def test_a_storage_setup_error_is_a_message_not_a_traceback(net, monkeypatch, capsys):
    monkeypatch.setenv("AWS_PROFILE", "no-such-profile")
    assert main(["bmkg", "--bronze", "s3://lake/bronze"]) == 1
    err = capsys.readouterr().err
    assert err == "error: The config profile (no-such-profile) could not be found\n"
    assert net.urls == []


def test_the_fetch_reaches_the_stand_in_server_ci_runs_the_dag_against(
    monkeypatch, tmp_path, capsys
):
    """tests/stub_sources.py over real HTTP, as CI's whole-DAG test uses it."""
    server = serve()
    threading.Thread(target=server.serve_forever, daemon=True).start()
    base = f"http://127.0.0.1:{server.server_port}"
    monkeypatch.setenv("QUAKE_LAKE_USGS_URL", f"{base}/fdsnws/event/1/query")
    monkeypatch.setenv("QUAKE_LAKE_BMKG_URL", f"{base}/DataMKG/TEWS/")
    try:
        assert main(["bmkg", "--bronze", str(tmp_path)]) == 0
        assert main(["usgs", "--bronze", str(tmp_path), "--until", "2026-12-14"]) == 0
        monkeypatch.setenv("QUAKE_LAKE_BMKG_URL", f"{base}/elsewhere")
        assert main(["bmkg", "--bronze", str(tmp_path / "404")]) == 1
    finally:
        server.shutdown()
        server.server_close()
    out, err = capsys.readouterr()
    assert "wrote 3 objects" in out
    assert ": 31 events" in out
    assert "updated_20261207T000000Z_20261214T000000Z.json  63 events" in out
    assert "/elsewhere/autogempa.json failed: HTTP 404" in err


def test_the_stand_in_fails_one_source_on_request_and_takes_the_alert(
    monkeypatch, tmp_path, capsys
):
    """STUB_FAIL and /alert, as CI's failure-path run of the DAG uses them."""
    with pytest.raises(ValueError, match="STUB_FAIL='usgs ': not one of usgs, bmkg"):
        serve(fail="usgs ")
    server = serve(fail="usgs")
    threading.Thread(target=server.serve_forever, daemon=True).start()
    base = f"http://127.0.0.1:{server.server_port}"
    monkeypatch.setenv("QUAKE_LAKE_USGS_URL", f"{base}/fdsnws/event/1/query")
    monkeypatch.setenv("QUAKE_LAKE_BMKG_URL", f"{base}/DataMKG/TEWS/")
    monkeypatch.setenv("QUAKE_LAKE_ALERT_WEBHOOK", f"{base}/alert")
    slept: list[float] = []
    # fetch's own time only: the server's threads keep the real one.
    monkeypatch.setattr("quake_lake.fetch.time", SimpleNamespace(sleep=slept.append))
    try:
        assert main(["bmkg", "--bronze", str(tmp_path)]) == 0
        assert main(["usgs", "--bronze", str(tmp_path), "--until", "2026-12-14"]) == 1
        quake_lake_alerts.notify("quake_lake task usgs failed for good\nLog: http://x/?a=1")
    finally:
        server.shutdown()
        server.server_close()
    out, err = capsys.readouterr()
    assert "wrote 3 objects" in out  # the other source still answers
    assert "failed after 4 attempts: HTTP 503" in err
    assert slept == [0.0, 0.0, 0.0]  # Retry-After: 0, not the 1, 2, 4 s backoff
    usgs = [line for line in err.splitlines() if '"GET /fdsnws/event/1/query?' in line]
    assert len(usgs) == 4, usgs
    assert all('" 503 ' in line for line in usgs), usgs
    # As tests/dag_test.sh reads it: one line per alert, the JSON body as sent.
    (alert,) = [json.loads(line[6:]) for line in err.splitlines() if line.startswith("alert ")]
    assert alert == {"text": "quake_lake task usgs failed for good\nLog: http://x/?a=1"}
    assert len(LocalStorage(tmp_path).list()) == 3  # no USGS object


@pytest.mark.parametrize(
    ("command", "env"),
    [("usgs", "QUAKE_LAKE_USGS_URL"), ("bmkg", "QUAKE_LAKE_BMKG_URL")],
)
def test_a_bad_source_url_is_one_error_message_not_a_traceback(
    net, monkeypatch, tmp_path, capsys, command, env
):
    monkeypatch.setenv(env, "http://example.org/plain")
    assert main([command, "--bronze", str(tmp_path)]) == 1
    out, err = capsys.readouterr()
    # Checked once before any request: one line, not one per feed (BMKG has 3).
    assert err.startswith(f"error: {env} must be an https URL")
    assert err.count("\n") == 1
    assert out == ""
    assert net.urls == []
    assert LocalStorage(tmp_path).list() == []
