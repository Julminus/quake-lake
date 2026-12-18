"""One run of the quake_lake DAG that the scheduler creates AT its due time, on a compose
stack that was already up and unpaused well before it; write docs/results/airflow-due-s12ac.json.

    uv run python scripts/measure_due.py --start-date 2026-12-19 --yes

What it is for: S12z's two scheduled runs were catch-up runs, made the moment the DAG was
unpaused, ~19.6 h after their 00:00 UTC. This one is made by the scheduler's own loop when
00:00 UTC comes. The plan, the "on time" threshold and what is recorded are in
docs/plan-s12ac.md, written before the run.

Same set-up as scripts/measure_scheduled.py, whose helpers it uses: a compose project of its
own (-p quake-lake-s12ac, fresh volumes, `down -v` before and at the end, refused if compose
resolves to any other project), the same override file (temporary; DAG paused at creation,
alerts to the stub receiver), but QUAKE_LAKE_START_DATE is --start-date, a UTC day still to
come, so there is nothing to catch up and the first run is due at that day's 00:00 UTC.
Refuses to start less than 5 minutes before the due time, after it, or more than 3 hours
before it. Stops (after saving what it has) if Windows' commit charge passes 36 GB or RAM
in use passes 27 GB. Network: the DAG's BMKG and USGS fetches, live.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import tempfile
import time
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

from measure_airflow import (
    DONE,
    ROOT,
    Sampler,
    compose,
    images,
    run_record,
    runs,
    tasks,
    wait_for,
)
from measure_scheduled import (
    DAG_KEYS,
    GOLD_COUNTS,
    OVERRIDE,
    RECEIVER,
    RUN_KEYS,
    TASKS,
    alert_lines,
    alerts_now,
    git,
    iso,
    request,
    save,
    tries,
    wait_dag,
)

PROJECT = "quake-lake-s12ac"
MIN_LEAD = timedelta(minutes=5)  # time for `up -d --wait` (with a build) and the unpause
MAX_LEAD = timedelta(hours=3)  # a stack idling for most of a day measures nothing more
UNPAUSE_BY = timedelta(minutes=2)  # the unpause must land this long before the due time
ON_TIME_SECONDS = 60  # "on time": queued at most this long after the due time
STOP_COMMIT_GB, STOP_RAM_GB = 36, 27


def check_lead(now: datetime, due: datetime, least: timedelta = MIN_LEAD) -> None:
    """Refuses (SystemExit) unless the due time is between `least` and MAX_LEAD away."""
    lead = due - now
    if lead <= timedelta(0):
        raise SystemExit(
            f"too late: the run was due at {due:%Y-%m-%d %H:%M} UTC, now is {now:%H:%M:%S} UTC; "
            "a run made now would be a catch-up run like S12z's, not one at its due time"
        )
    if lead < least:
        raise SystemExit(
            f"too close: {lead.total_seconds():.0f} s before the {due:%H:%M} UTC due time, "
            f"under {least.total_seconds():.0f} s; the stack might not be up and the DAG "
            "unpaused before it, and the run would then be a catch-up run"
        )
    if lead > MAX_LEAD:
        raise SystemExit(
            f"too early: {lead} before the due time; start within {MAX_LEAD} of it "
            "(or pass a nearer --start-date)"
        )


def main() -> None:
    p = argparse.ArgumentParser()
    tomorrow = datetime.now(UTC).date() + timedelta(days=1)
    p.add_argument("--start-date", type=date.fromisoformat, default=tomorrow)
    p.add_argument("--out", default="docs/results/airflow-due-s12ac.json")
    p.add_argument("--yes", action="store_true", help=f"agree to delete {PROJECT}'s volumes")
    args = p.parse_args()
    start: date = args.start_date
    due = datetime(start.year, start.month, start.day, tzinfo=UTC)
    check_lead(datetime.now(UTC), due)  # this PC's clock; the container's is checked below
    if not args.yes:
        raise SystemExit(f"this deletes the {PROJECT} project's volumes; pass --yes")
    out = Path(args.out).resolve()
    os.chdir(ROOT)
    with tempfile.TemporaryDirectory() as tmp:
        override = Path(tmp) / "override.yaml"
        tests = (ROOT / "tests").as_posix()
        text = OVERRIDE.format(start=start, tests=tests, receiver=RECEIVER)
        override.write_text(text, encoding="utf-8")
        os.environ["COMPOSE_PROJECT_NAME"] = PROJECT
        os.environ["COMPOSE_FILE"] = os.pathsep.join(["compose.yaml", str(override)])
        # down -v below must only ever reach this project's volumes.
        if json.loads(compose("config", "--format", "json"))["name"] != PROJECT:
            raise SystemExit(f"compose would not use the {PROJECT} project")
        report: dict = {
            "commit": git("describe", "--always", "--dirty"),
            "compose_project": PROJECT,
            "start_date": start.isoformat(),
            "due_utc": due.isoformat(),
            "on_time_rule": f"run_after == due and queued_at - due <= {ON_TIME_SECONDS} s",
            "memory_samples": [],
        }
        try:
            measure(report, due, out)
        finally:
            try:
                save(report, out)
            finally:
                compose("--profile", "tools", "down", "-v")
    print(json.dumps(report, indent=2))


def measure(report: dict, due: datetime, out: Path) -> None:
    compose("--profile", "tools", "down", "-v")
    sample(report)
    compose("build")
    sample(report)
    t0 = time.perf_counter()
    compose("up", "-d", "--wait")
    report["compose_up_seconds"] = round(time.perf_counter() - t0, 1)
    sample(report)
    report["airflow_version"] = scheduler("airflow", "version").strip()
    report["images"] = images()
    offset = clock_offset()
    report["clocks"] = {"at_up": offset}
    dag = wait_dag()
    assert dag["is_paused"], "the DAG must start paused"
    report["dag_before_unpause"] = {k: dag.get(k) for k in DAG_KEYS}
    # Seen by the scheduler's clock: the unpause must come well before the due time.
    check_lead(container_now(offset), due, least=UNPAUSE_BY)
    assert not runs(), "no run may exist before the unpause"
    request("PATCH", "", {"is_paused": False})
    report["unpaused_at_container_utc"] = container_now(offset).isoformat()
    save(report, out)
    with Sampler() as peak:
        report["memory_mib_peak_containers"] = peak.max  # updated in place
        wait_until_due(report, offset, due)
        (first,) = wait_for(lambda rs: len(rs) == 1, timeout=600)
        report["run_seen_at_container_utc"] = container_now(offset).isoformat()
        run_id = first["dag_run_id"]
        (run,) = [
            r
            for r in wait_for(lambda rs: watch(report, rs), timeout=1800)
            if r["dag_run_id"] == run_id
        ]
    report.update(record(run, due))
    save(report, out)  # the lags first: gold is missing if a live fetch failed
    time.sleep(5)
    report["clocks"]["at_end"] = clock_offset()
    report["tries"] = {t: tries(run_id, t) for t in sorted(TASKS)}
    report["gold_rows"] = gold_rows()
    report["alerts_received"] = alerts_now()
    report["alert_log_lines_in_scheduler"] = alert_lines()
    report["runs_after"] = len(runs())
    dag_after = request("GET", "")
    report["dag_after_the_run"] = {k: dag_after.get(k) for k in DAG_KEYS}
    save(report, out)
    assert report["runs_after"] == 1, "the scheduler made a second run"
    assert (run["run_type"], run["triggered_by"]) == ("scheduled", "timetable"), run
    assert run["run_after"] == run["logical_date"] == api_time(due), run
    assert report["lag_seconds"]["due_to_queued"] >= 0, "queued before its due time"


def wait_until_due(report: dict, offset: dict, due: datetime) -> None:
    """Polls until the due time by the container's clock. A run seen before it is recorded,
    not asserted on: the clock estimate is off by up to half a `docker exec`, and Airflow's
    own queued_at (checked after the run) says whether it really came early."""
    while container_now(offset) < due:
        try:
            early = runs()
        except OSError as e:  # one failed poll must not end a half-hour wait
            report.setdefault("poll_errors", []).append(str(e))
            early = []
        if early:
            report["runs_seen_before_due_estimate"] = early
            return
        sample(report)
        time.sleep(5)


def watch(report: dict, rs: list[dict]) -> bool:
    """wait_for's test: samples memory on every poll, done once the one run is."""
    sample(report)
    return len(rs) == 1 and rs[0]["state"] in DONE


def record(run: dict, due: datetime) -> dict:
    """The run's timestamps, its lags from the due time (Airflow's own, container, clock)."""
    starts = [t["start_date"] for t in tasks(run["dag_run_id"]) if t["start_date"]]
    lag = {
        "due_to_queued": round(iso(run["queued_at"]) - due.timestamp(), 1),
        "due_to_run_start": round(iso(run["start_date"]) - due.timestamp(), 1),
        "due_to_first_task_start": (
            round(iso(min(starts, key=iso)) - due.timestamp(), 1) if starts else None
        ),
        "due_to_end": round(iso(run["end_date"]) - due.timestamp(), 1),
    }
    return {
        "run": {k: run.get(k) for k in RUN_KEYS},
        "run_as_the_api_gave_it": run,
        "lag_seconds": lag,
        "on_time": run["run_after"] == api_time(due) and lag["due_to_queued"] <= ON_TIME_SECONDS,
        "run_seconds": round(run["duration"], 1),
        "tasks": run_record(run)["tasks"],
    }


def gold_rows() -> dict:
    """Rows per gold table (as S12z), or why there are none."""
    try:
        return json.loads(scheduler("/app/.venv/bin/python", "-c", GOLD_COUNTS))
    except SystemExit as e:  # compose()'s failure: no gold.duckdb after a failed run
        return {"error": str(e)[-500:]}


def api_time(t: datetime) -> str:
    """As the API writes times: 2026-12-19T00:00:00Z."""
    return t.isoformat().replace("+00:00", "Z")


def scheduler(*args: str) -> str:
    return compose("exec", "-T", "airflow-scheduler", *args)


def clock_offset() -> dict:
    """The scheduler container's UTC clock against this PC's (which runs ~78 s behind)."""
    before = time.time()
    container = float(scheduler("date", "-u", "+%s.%N"))
    after = time.time()
    pc = (before + after) / 2
    return {
        "pc_utc": datetime.fromtimestamp(pc, UTC).isoformat(),
        "container_utc": datetime.fromtimestamp(container, UTC).isoformat(),
        "container_minus_pc_seconds": round(container - pc, 2),
        "exec_round_trip_seconds": round(after - before, 2),
    }


def container_now(offset: dict) -> datetime:
    return datetime.fromtimestamp(time.time() + offset["container_minus_pc_seconds"], UTC)


def sample(report: dict) -> None:
    """Appends one memory sample (at most one a minute); stops the run past the limits."""
    got = windows_memory()
    if not got:
        return
    samples = report["memory_samples"]
    if not samples or time.time() - samples[-1]["t"] >= 60 or over(got):
        samples.append({"t": round(time.time()), **got})
    if over(got):
        raise SystemExit(f"stopped: memory past the limits ({got})")


def over(m: dict) -> bool:
    return m["commit_gb"] > STOP_COMMIT_GB or m["ram_gb"] > STOP_RAM_GB


def windows_memory() -> dict:
    """System commit charge and RAM in use, in GB as PowerShell's /1GB ({} off Windows)."""
    if sys.platform != "win32":
        return {}
    import ctypes

    class Status(ctypes.Structure):
        _fields_ = [
            ("length", ctypes.c_ulong),
            ("load", ctypes.c_ulong),
            ("total_phys", ctypes.c_ulonglong),
            ("avail_phys", ctypes.c_ulonglong),
            ("total_page", ctypes.c_ulonglong),
            ("avail_page", ctypes.c_ulonglong),
            ("total_virtual", ctypes.c_ulonglong),
            ("avail_virtual", ctypes.c_ulonglong),
            ("avail_extended", ctypes.c_ulonglong),
        ]

    s = Status()
    s.length = ctypes.sizeof(Status)
    ctypes.windll.kernel32.GlobalMemoryStatusEx(ctypes.byref(s))
    gb = 1024**3
    return {
        "commit_gb": round((s.total_page - s.avail_page) / gb, 2),
        "ram_gb": round((s.total_phys - s.avail_phys) / gb, 2),
    }


if __name__ == "__main__":
    main()
