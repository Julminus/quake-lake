"""scripts/measure_due.py: when it refuses to start, whose volumes it may delete, what it records."""

import json
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parents[1] / "scripts"))
import measure_due as m

DUE = datetime(2026, 12, 19, tzinfo=UTC)


@pytest.mark.parametrize(
    ("lead", "refusal"),
    [
        (timedelta(hours=-1), "too late"),
        (timedelta(0), "too late"),
        (timedelta(minutes=4, seconds=59), "too close"),
        (timedelta(minutes=5), None),
        (timedelta(hours=2), None),
        (timedelta(hours=3, seconds=1), "too early"),
    ],
)
def test_it_starts_only_between_5_minutes_and_3_hours_before_the_due_time(
    lead: timedelta, refusal: str | None
) -> None:
    if refusal is None:
        m.check_lead(DUE - lead, DUE)
    else:
        with pytest.raises(SystemExit, match=refusal):
            m.check_lead(DUE - lead, DUE)


def test_the_unpause_check_has_its_own_margin() -> None:
    m.check_lead(DUE - timedelta(minutes=3), DUE, least=m.UNPAUSE_BY)
    with pytest.raises(SystemExit, match="too close"):
        m.check_lead(DUE - timedelta(seconds=90), DUE, least=m.UNPAUSE_BY)


def no_compose(*args: str) -> str:
    raise AssertionError(f"ran docker compose {args}")


def run_main(monkeypatch: pytest.MonkeyPatch, *argv: str) -> None:
    monkeypatch.setattr(m, "git", lambda *args: "abc1234")
    monkeypatch.setattr(sys, "argv", ["measure_due.py", *argv])
    monkeypatch.chdir(m.ROOT)  # main() changes directory; this restores it afterwards
    for name in ("COMPOSE_PROJECT_NAME", "COMPOSE_FILE"):  # main() sets them; restored too
        monkeypatch.setenv(name, "")
    m.main()


def test_a_past_due_time_is_refused_before_docker_is_touched(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(m, "compose", no_compose)
    yesterday = (datetime.now(UTC) - timedelta(days=1)).date().isoformat()
    with pytest.raises(SystemExit, match="too late"):
        run_main(monkeypatch, "--start-date", yesterday, "--yes")


def test_nothing_is_deleted_when_compose_resolves_to_another_project(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[tuple[str, ...]] = []

    def compose(*args: str) -> str:
        calls.append(args)
        assert args[0] == "config", f"ran docker compose {args} past the guard"
        return '{"name": "quake-lake"}'  # e.g. a -p or a changed env reaching the main project

    monkeypatch.setattr(m, "compose", compose)
    monkeypatch.setattr(m, "check_lead", lambda now, due: None)  # whatever the clock says
    with pytest.raises(SystemExit, match="would not use the quake-lake-s12ac project"):
        run_main(monkeypatch, "--yes")
    assert calls == [("config", "--format", "json")]


def fake_run(queued: str) -> dict:
    return {
        "dag_run_id": "scheduled__2026-12-19T00:00:00+00:00",
        "run_type": "scheduled",
        "triggered_by": "timetable",
        "state": "success",
        "logical_date": "2026-12-19T00:00:00Z",
        "data_interval_start": "2026-12-19T00:00:00Z",
        "data_interval_end": "2026-12-19T00:00:00Z",
        "run_after": "2026-12-19T00:00:00Z",
        "queued_at": queued,
        "start_date": "2026-12-19T00:00:03Z",
        "end_date": "2026-12-19T00:00:20Z",
        "duration": 17.04,
    }


@pytest.mark.parametrize(("queued", "on_time"), [("00:00:01.5", True), ("00:01:00.1", False)])
def test_the_record_has_the_lags_from_the_due_time(
    monkeypatch: pytest.MonkeyPatch, queued: str, on_time: bool
) -> None:
    starts = ["2026-12-19T00:00:09Z", "2026-12-19T00:00:04Z", None]  # None: not started
    rows = [{"task_id": str(i), "start_date": t} for i, t in enumerate(starts)]
    monkeypatch.setattr(m, "tasks", lambda run_id: rows)
    monkeypatch.setattr(m, "run_record", lambda run: {"tasks": {"bmkg": {}}})
    run = fake_run(f"2026-12-19T{queued}Z")
    got = m.record(run, DUE)
    assert got["lag_seconds"] == {
        "due_to_queued": round(m.iso(run["queued_at"]) - DUE.timestamp(), 1),
        "due_to_run_start": 3.0,
        "due_to_first_task_start": 4.0,
        "due_to_end": 20.0,
    }
    assert got["on_time"] is on_time
    assert got["run"]["run_after"] == m.api_time(DUE) == "2026-12-19T00:00:00Z"
    assert set(got) == {
        "run",
        "run_as_the_api_gave_it",
        "lag_seconds",
        "on_time",
        "run_seconds",
        "tasks",
    }
    json.dumps(got)  # the report is saved as JSON


def test_a_run_seen_before_the_due_estimate_is_recorded_not_fatal(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    polls = iter([[], OSError("refused"), [{"dag_run_id": "early"}]])

    def runs() -> list[dict]:
        got = next(polls)
        if isinstance(got, Exception):
            raise got
        return got

    monkeypatch.setattr(m, "runs", runs)
    monkeypatch.setattr(m, "windows_memory", lambda: {})
    monkeypatch.setattr(m.time, "sleep", lambda s: None)
    report: dict = {"memory_samples": []}
    offset = {"container_minus_pc_seconds": -3600.0}  # an hour before the due time
    m.wait_until_due(report, offset, datetime.now(UTC))
    assert report["runs_seen_before_due_estimate"] == [{"dag_run_id": "early"}]
    assert report["poll_errors"] == ["refused"]


def test_no_gold_after_a_failed_run_is_recorded(monkeypatch: pytest.MonkeyPatch) -> None:
    def scheduler(*args: str) -> str:
        raise SystemExit("docker compose exec failed: IO Error: gold.duckdb not found")

    monkeypatch.setattr(m, "scheduler", scheduler)
    assert m.gold_rows() == {"error": "docker compose exec failed: IO Error: gold.duckdb not found"}


@pytest.mark.parametrize(
    ("memory", "stops"),
    [
        ({"commit_gb": 30.0, "ram_gb": 20.0}, False),
        ({"commit_gb": 36.1, "ram_gb": 20.0}, True),
        ({"commit_gb": 30.0, "ram_gb": 27.1}, True),
    ],
)
def test_it_stops_past_the_memory_limits_and_keeps_the_sample(
    monkeypatch: pytest.MonkeyPatch, memory: dict, stops: bool
) -> None:
    monkeypatch.setattr(m, "windows_memory", lambda: memory)
    report: dict = {"memory_samples": [{"t": 9e12, "commit_gb": 1, "ram_gb": 1}]}  # a fresh one
    if stops:
        with pytest.raises(SystemExit, match="memory past the limits"):
            m.sample(report)
        assert report["memory_samples"][-1]["commit_gb"] == memory["commit_gb"]
    else:
        m.sample(report)
        assert len(report["memory_samples"]) == 1  # under a minute since the last one


@pytest.mark.parametrize(
    "project",
    [
        "quake-lake",
        "other-s12ae",
        "quake-lake-S12AE",
        "quake-lake-",
        "quake-lake-_s12ae",
        "quake-lake-s12ae!",
    ],
)
def test_only_a_project_of_its_own_is_accepted(
    monkeypatch: pytest.MonkeyPatch, project: str
) -> None:
    monkeypatch.setattr(m, "compose", no_compose)
    with pytest.raises(SystemExit, match="--project must be quake-lake-"):
        run_main(monkeypatch, "--project", project, "--yes")


def test_project_and_out_reach_the_report_and_the_clean_up(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    calls: list[tuple[str, ...]] = []

    def compose(*args: str) -> str:
        calls.append(args)
        return '{"name": "quake-lake-s12ae"}'

    saved: list[tuple[dict, Path]] = []
    readings = iter([{"offset_seconds": 0.0, "at": "start"}, {"error": "unreachable"}])
    monkeypatch.setattr(m, "compose", compose)
    monkeypatch.setattr(m, "check_lead", lambda now, due: None)
    monkeypatch.setattr(m, "ntp_offset", lambda: next(readings))
    monkeypatch.setattr(m, "measure", lambda report, due, out: None)  # no run: no true_utc
    monkeypatch.setattr(m, "save", lambda report, out: saved.append((report, out)))
    out = tmp_path / "due.json"
    run_main(monkeypatch, "--project", "quake-lake-s12ae", "--out", str(out), "--yes")
    assert m.os.environ["COMPOSE_PROJECT_NAME"] == "quake-lake-s12ae"
    assert calls == [("config", "--format", "json"), ("--profile", "tools", "down", "-v")]
    ((report, path),) = saved
    assert path == out
    assert report["compose_project"] == "quake-lake-s12ae"
    assert report["ntp"] == {
        "at_start": {"offset_seconds": 0.0, "at": "start"},
        "at_end": {"error": "unreachable"},
    }
    assert "true_utc" not in report


# w32tm's output on this PC, 2026-12-20 (an NTP reply, then a host it cannot find).
W32TM_OK = """Tracking time.google.com [[2001:4860:4806:c::]:123].
Collecting 3 samples.
The current time is 20/12/2026 04:35:08.
04:35:08, d:+00.0183623s o:-00.0215966s  [                           *                           ]
04:35:10, d:+00.0186466s o:-00.0214560s  [                           *                           ]
04:35:12, d:+00.0187871s o:-00.0216441s  [                           *                           ]
"""
W32TM_NO_HOST = "The following error occurred: No such host is known. (0x80072AF9)\n"


def fake_w32tm(monkeypatch: pytest.MonkeyPatch, stdout: str, code: int) -> list[list[str]]:
    seen: list[list[str]] = []

    def run(cmd: list[str], **kwargs: object) -> m.subprocess.CompletedProcess[str]:
        seen.append(cmd)
        return m.subprocess.CompletedProcess(cmd, code, stdout, "")

    monkeypatch.setattr(m.subprocess, "run", run)
    return seen


def test_the_ntp_offset_is_parsed_from_w32tm(monkeypatch: pytest.MonkeyPatch) -> None:
    seen = fake_w32tm(monkeypatch, W32TM_OK, 0)
    got = m.ntp_offset()
    assert seen == [["w32tm", "/stripchart", "/computer:time.google.com", "/samples:3"]]
    assert got["offsets_seconds"] == [-0.0215966, -0.021456, -0.0216441]
    assert got["delays_seconds"] == [0.0183623, 0.0186466, 0.0187871]
    assert got["offset_seconds"] == -0.0215966  # the median
    assert len(got["raw_lines"]) == 6
    assert "error" not in got
    json.dumps(got)


def test_an_unreachable_ntp_server_is_recorded_not_fatal(monkeypatch: pytest.MonkeyPatch) -> None:
    fake_w32tm(monkeypatch, W32TM_NO_HOST, -2147013895)
    got = m.ntp_offset()
    assert got["error"] == "no offset in w32tm's output (exit -2147013895)"
    assert got["raw_lines"] == [W32TM_NO_HOST.strip()]
    assert "offset_seconds" not in got

    def missing(cmd: list[str], **kwargs: object) -> None:
        raise FileNotFoundError("w32tm")  # off Windows

    monkeypatch.setattr(m.subprocess, "run", missing)
    assert "FileNotFoundError" in m.ntp_offset()["error"]

    def hangs(cmd: list[str], **kwargs: object) -> None:
        assert kwargs["timeout"] == 60
        raise m.subprocess.TimeoutExpired(cmd, 60)

    monkeypatch.setattr(m.subprocess, "run", hangs)
    assert "TimeoutExpired" in m.ntp_offset()["error"]


S12AE = json.loads((m.ROOT / "docs/results/airflow-due-s12ae.json").read_text(encoding="utf-8"))


@pytest.mark.parametrize("reading", ["at_start", "at_end"])
def test_s12ae_s_w32tm_lines_give_its_recorded_offsets(
    monkeypatch: pytest.MonkeyPatch, reading: str
) -> None:
    recorded = S12AE["ntp"][reading]  # at_start's median is its last sample, not its first
    fake_w32tm(monkeypatch, "\n".join(recorded["raw_lines"]), 0)
    got = m.ntp_offset()
    for key in ("raw_lines", "delays_seconds", "offsets_seconds", "offset_seconds"):
        assert got[key] == recorded[key]


def test_s12ae_s_readings_give_its_recorded_true_utc() -> None:
    assert m.true_utc(S12AE, datetime(2026, 12, 20, tzinfo=UTC)) == S12AE["true_utc"]


def exact_report(queued: str) -> dict:
    """Readings whose bound is exactly 0.5 s in binary (0.25 from NTP, 0.25 from docker exec)."""
    clock = {"container_minus_pc_seconds": 0.0, "exec_round_trip_seconds": 0.5}
    ntp = {"offset_seconds": 0.0, "delays_seconds": [0.5]}
    return {
        "run": fake_run(queued),
        "clocks": {"at_up": clock, "at_end": clock},
        "ntp": {"at_start": ntp, "at_end": ntp},
    }


@pytest.mark.parametrize(
    ("queued", "on_time"),
    [
        ("2026-12-18T23:59:59.5Z", True),  # lag + bound == 0: not shown to be early
        ("2026-12-19T00:00:59.5Z", True),  # lag + bound == 60
        ("2026-12-19T00:01:00.5Z", None),  # lag - bound == 60: not shown late, may be
    ],
)
def test_the_rule_s_edges_are_the_plan_s(queued: str, on_time: bool | None) -> None:
    got = m.true_utc(exact_report(queued), DUE)
    assert got["error_bound_seconds"] == 0.5
    assert got["on_time"] is on_time


def test_the_container_clock_is_read_against_the_middle_of_the_exec(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    pc = iter([1797724822.25, 1797724822.5])
    monkeypatch.setattr(m.time, "time", lambda: next(pc))
    monkeypatch.setattr(m, "scheduler", lambda *args: "1797724822.4876543")
    got = m.clock_offset()
    assert got["container_minus_pc_seconds"] == 0.1127  # 4 places: the bound is in ms
    assert got["exec_round_trip_seconds"] == 0.25


def report_for(queued: str, pc_behind: tuple[float, float]) -> dict:
    """A report as main() leaves it: S12ac's container offsets, NTP read at start and end."""
    return {
        "run": fake_run(queued),
        "clocks": {
            "at_up": {"container_minus_pc_seconds": 0.09, "exec_round_trip_seconds": 0.2},
            "at_end": {"container_minus_pc_seconds": 0.1, "exec_round_trip_seconds": 0.21},
        },
        "ntp": {
            name: {"offset_seconds": o, "delays_seconds": [0.018, 0.02]}
            for name, o in zip(("at_start", "at_end"), pc_behind, strict=True)
        },
    }


@pytest.mark.parametrize(
    ("queued", "pc_behind", "lag", "on_time"),
    [
        # S12ac: queued 0.255 s after 00:00 by a clock 101.9 s behind: late on true UTC.
        ("2026-12-19T00:00:00.254913Z", (101.9, 101.9), 102.06, False),
        # The clock right (tonight's -0.02 s): on time.
        ("2026-12-19T00:00:00.254913Z", (-0.021, -0.022), 0.14, True),
        # 59.9 s on true UTC, but the bound (0.12 s here) reaches past 60 s: undecided.
        ("2026-12-19T00:00:59.9Z", (0.1, 0.1), 59.905, None),
        ("2026-12-19T00:01:00.5Z", (0.0, 0.0), 60.405, False),
        # Queued before true 00:00 by more than the bound (the PC 1 s ahead): early, not on time.
        ("2026-12-19T00:00:00.3Z", (-1.0, -1.0), -0.795, False),
        # Before it, but within the bound: on time.
        ("2026-12-19T00:00:00.05Z", (-0.022, -0.022), -0.067, True),
    ],
)
def test_the_true_utc_lag_adds_the_clocks_errors(
    queued: str, pc_behind: tuple[float, float], lag: float, on_time: bool | None
) -> None:
    got = m.true_utc(report_for(queued, pc_behind), DUE)
    assert got["lag_seconds"] == pytest.approx(lag, abs=0.01)
    spread = abs(pc_behind[0] - pc_behind[1])
    assert got["error_bound_seconds"] == pytest.approx(spread / 2 + 0.01 + 0.005 + 0.105, abs=0.001)
    assert got["on_time"] is on_time


@pytest.mark.parametrize(("part", "reading"), [("ntp", "at_end"), ("clocks", "at_end")])
def test_true_utc_is_undecided_without_both_readings(part: str, reading: str) -> None:
    report = report_for("2026-12-19T00:00:00.3Z", (0.0, 0.0))
    if part == "ntp":
        report["ntp"][reading] = {"error": "no offset in w32tm's output (exit 1)"}
    else:
        del report["clocks"][reading]
    assert m.true_utc(report, DUE)["on_time"] is None


def test_a_run_for_another_time_is_not_on_time_on_true_utc() -> None:
    report = report_for("2026-12-19T00:00:00.3Z", (0.0, 0.0))
    report["run"]["run_after"] = "2026-12-18T00:00:00Z"
    report["ntp"]["at_end"] = {"error": "unreachable"}  # late whatever the clocks say
    assert m.true_utc(report, DUE)["on_time"] is False


def test_a_comma_decimal_mark_and_a_failed_sample_are_read(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    out = "04:35:08, d:+00,0183623s o:-00,0215966s  [ * ]\n04:35:10, error: 0x800705B4\n"
    fake_w32tm(monkeypatch, out, 0)
    got = m.ntp_offset()
    assert got["offsets_seconds"] == [-0.0215966]
    assert got["delays_seconds"] == [0.0183623]


def main_with_a_run(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, queued: str | None
) -> tuple[list[dict], list[tuple[str, ...]]]:
    """main() with measure() leaving S12ac-like readings; returns the saves and compose calls."""
    calls: list[tuple[str, ...]] = []

    def compose(*args: str) -> str:
        calls.append(args)
        return '{"name": "quake-lake-s12ac"}'

    def measure(report: dict, due: datetime, out: Path) -> None:
        done = report_for(queued or "", (0.0, 0.0))
        report["run"] = done["run"] | {"queued_at": queued}
        report["clocks"] = done["clocks"]

    saved: list[dict] = []
    ntp = {"offset_seconds": -0.02, "delays_seconds": [0.018]}
    monkeypatch.setattr(m, "compose", compose)
    monkeypatch.setattr(m, "check_lead", lambda now, due: None)
    monkeypatch.setattr(m, "ntp_offset", lambda: ntp)
    monkeypatch.setattr(m, "measure", measure)
    monkeypatch.setattr(m, "save", lambda report, out: saved.append(json.loads(json.dumps(report))))
    run_main(monkeypatch, "--start-date", "2026-12-19", "--out", str(tmp_path / "d.json"), "--yes")
    return saved, calls


def test_main_judges_the_run_on_true_utc(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    saved, calls = main_with_a_run(monkeypatch, tmp_path, "2026-12-19T00:00:00.3Z")
    assert "true_utc" not in saved[-2]  # saved once before true_utc is tried
    assert saved[-1]["true_utc"]["on_time"] is True
    assert calls[-1] == ("--profile", "tools", "down", "-v")


def test_a_true_utc_failure_keeps_the_report_and_the_clean_up(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    saved, calls = main_with_a_run(monkeypatch, tmp_path, None)  # no queued_at: TypeError
    assert saved[-1]["ntp"]["at_end"]["offset_seconds"] == -0.02
    assert "TypeError" in saved[-1]["true_utc"]["error"]
    assert calls[-1] == ("--profile", "tools", "down", "-v")
