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
