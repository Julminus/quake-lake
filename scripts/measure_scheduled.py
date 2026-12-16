"""Two runs of the quake_lake DAG that the scheduler creates by itself, on the compose stack;
write docs/results/airflow-scheduled-s12z.json.

    uv run python scripts/measure_scheduled.py --yes

Runs as a compose project of its own (-p quake-lake-s12z, fresh volumes, deleted with
`down -v` before each part and at the end; the main quake-lake project and its volumes are
not touched, but it uses the same host ports, so stop that stack first). An override file
(written to a temporary folder) changes three things and no code:
  - QUAKE_LAKE_START_DATE is today (UTC), so catch-up leaves the scheduler one run to
    create: the one for today's 00:00 UTC;
  - AIRFLOW__CORE__DAGS_ARE_PAUSED_AT_CREATION=true, so the DAG waits, paused, until this
    script unpauses it through the REST API; nothing is triggered by hand;
  - QUAKE_LAKE_ALERT_WEBHOOK points at tests/stub_sources.py's /alert, served by a service
    of its own, which logs every POST as `alert <body>`.
Part 1: unpause, wait for the run. Part 2, on fresh volumes: MinIO stopped before the
unpause, started again once bmkg and usgs have each finished a try, so they fail once and
the scheduler retries them after the DAG's 2-minute delay. Then one alert is sent by hand
from the scheduler's container (the positive control: the receiver does get POSTs).
Network: the DAG's BMKG and USGS fetches, live.
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import tempfile
import time
from datetime import UTC, datetime
from pathlib import Path
from urllib.parse import quote
from urllib.request import Request, urlopen

from measure_airflow import API, DONE, ROOT, TEXT, compose, run_record, runs, tasks, wait_for

PROJECT = "quake-lake-s12z"
CONTROL = "s12z positive control"
OVERRIDE = """\
x-env: &env
  QUAKE_LAKE_START_DATE: "{start}"
  AIRFLOW__CORE__DAGS_ARE_PAUSED_AT_CREATION: "true"
  QUAKE_LAKE_ALERT_WEBHOOK: http://receiver:8765/alert
services:
  receiver:
    image: quake-lake-airflow:dev
    entrypoint: ["python", "-u", "-c", "{receiver}"]
    volumes: ["{tests}:/stub:ro"]
  airflow-init: {{environment: *env}}
  airflow-apiserver: {{environment: *env}}
  airflow-scheduler: {{environment: *env}}
  airflow-dag-processor: {{environment: *env}}
"""
# The stub's handler on all interfaces (serve() binds 127.0.0.1, unreachable from other containers).
RECEIVER = (
    "import sys; sys.path.insert(0, '/stub'); import stub_sources as s; "
    "s.ThreadingHTTPServer(('0.0.0.0', 8765), s.Handler).serve_forever()"
)
GOLD_COUNTS = """\
import duckdb, json
c = duckdb.connect('/app/lake/gold.duckdb', read_only=True)
n = lambda sql: c.execute(sql).fetchone()[0]
tables = "select table_name from duckdb_tables() order by 1"
out = {t: n(f'select count(*) from "{t}"') for (t,) in c.execute(tables).fetchall()}
out["in_indonesia"] = n("from fct_earthquakes select count(*) where in_indonesia")
print(json.dumps(out))
"""


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--out", default="docs/results/airflow-scheduled-s12z.json")
    p.add_argument("--yes", action="store_true", help=f"agree to delete {PROJECT}'s volumes")
    args = p.parse_args()
    if not args.yes:
        raise SystemExit(f"this deletes the {PROJECT} project's volumes; pass --yes")
    out = Path(args.out).resolve()
    os.chdir(ROOT)
    start = datetime.now(UTC).date()
    with tempfile.TemporaryDirectory() as tmp:
        override = Path(tmp) / "override.yaml"
        tests = (ROOT / "tests").as_posix()
        text = OVERRIDE.format(start=start, tests=tests, receiver=RECEIVER)
        override.write_text(text, encoding="utf-8")
        # measure_airflow's compose() reads these, so its helpers drive this project.
        os.environ["COMPOSE_PROJECT_NAME"] = PROJECT
        os.environ["COMPOSE_FILE"] = os.pathsep.join(["compose.yaml", str(override)])
        report = {
            "commit": git("describe", "--always", "--dirty"),
            "compose_project": PROJECT,
            "start_date": start.isoformat(),
        }
        # down -v below must only ever reach this project's volumes.
        if json.loads(compose("config", "--format", "json"))["name"] != PROJECT:
            raise SystemExit(f"compose would not use the {PROJECT} project")
        compose("build")
        try:
            # Saved after each part, so a later failure keeps what was measured.
            report["scheduled_run"] = part(retry=False)
            save(report, out)
            report["scheduled_run_with_minio_stopped"] = part(retry=True)
            save(report, out)
            report["positive_control_alerts"] = send_control()
            save(report, out)
        finally:
            compose("--profile", "tools", "down", "-v")
    print(json.dumps(report, indent=2))


def save(report: dict, out: Path) -> None:
    out.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8", newline="\n")


def part(retry: bool) -> dict:
    """Fresh volumes, the stack up, the DAG unpaused; returns the run the scheduler made."""
    compose("--profile", "tools", "down", "-v")
    t0 = time.perf_counter()
    compose("up", "-d", "--wait")
    up_seconds = time.perf_counter() - t0
    version = compose("exec", "-T", "airflow-scheduler", "airflow", "version").strip()
    dag = wait_dag()
    assert dag["is_paused"], "the DAG must start paused"
    assert not runs(), "no run may exist before the unpause"
    if retry:
        compose("stop", "minio")
    unpaused = time.time()
    request("PATCH", "", {"is_paused": False})
    (first,) = wait_for(lambda rs: len(rs) == 1)
    run_id = first["dag_run_id"]
    minio_started = None
    if retry:
        wait_for(lambda _: tried_once(run_id, ("bmkg", "usgs")), timeout=600)
        compose("start", "minio")
        minio_started = time.time()
    (run,) = [r for r in wait_for(lambda rs: rs[0]["state"] in DONE) if r["dag_run_id"] == run_id]
    time.sleep(5)  # a callback after the run's end would still be in the receiver's log
    assert len(runs()) == 1, "the scheduler made a second run"
    assert (run["run_type"], run["triggered_by"], run["state"]) == (
        "scheduled",
        "timetable",
        "success",
    ), run
    if retry:
        for t in ("bmkg", "usgs"):
            got = [(x["try_number"], x["state"]) for x in tries(run_id, t)]
            assert got == [(1, "failed"), (2, "success")], (t, got)
    dag_after = request("GET", "")
    return {
        "airflow_version": version,
        "compose_up_seconds": round(up_seconds, 1),
        "dag_after_the_run": {k: dag_after.get(k) for k in DAG_KEYS},
        "run": {k: run.get(k) for k in RUN_KEYS},
        "seconds": {
            "unpause_to_run_queued": seconds(unpaused, run["queued_at"]),
            "queued_to_start": seconds(iso(run["queued_at"]), run["start_date"]),
            "start_to_end": round(run["duration"], 1),
            "unpause_to_end": seconds(unpaused, run["end_date"]),
            **(
                {"unpause_to_minio_started": round(minio_started - unpaused, 1)}
                if minio_started
                else {}
            ),
        },
        "tasks": run_record(run)["tasks"],
        "tries": {t: tries(run_id, t) for t in sorted(TASKS)},
        "usgs_command": task(run_id, "usgs")["rendered_fields"]["bash_command"],
        "gold_rows": json.loads(
            compose("exec", "-T", "airflow-scheduler", "/app/.venv/bin/python", "-c", GOLD_COUNTS)
        ),
        "alerts_received": alerts_now(),
        "alert_log_lines_in_scheduler": alert_lines(),
    }


DAG_KEYS = (
    "is_paused",
    "timetable_summary",
    "timetable_description",
    "next_dagrun_logical_date",
    "next_dagrun_data_interval_start",
    "next_dagrun_data_interval_end",
    "next_dagrun_run_after",
)
RUN_KEYS = (
    "dag_run_id",
    "run_type",
    "triggered_by",
    "state",
    "logical_date",
    "data_interval_start",
    "data_interval_end",
    "run_after",
    "queued_at",
    "start_date",
    "end_date",
)
TASKS = ("latest_only", "bmkg", "usgs", "silver", "gold", "export_gold", "freshness")


def request(method: str, path: str, body: dict | None = None) -> dict:
    data = None if body is None else json.dumps(body).encode()
    headers = {"Content-Type": "application/json", "Accept": "application/json"}
    req = Request(API + path, data, headers, method=method)
    with urlopen(req, timeout=30) as r:
        return json.load(r)


def wait_dag(timeout: float = 300) -> dict:
    """The DAG once the DAG processor has parsed it (404 before)."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            return request("GET", "")
        except OSError:
            time.sleep(2)
    raise SystemExit("the DAG processor never parsed quake_lake")


def task(run_id: str, task_id: str) -> dict:
    return request("GET", f"/dagRuns/{quote(run_id)}/taskInstances/{task_id}")


def tried_once(run_id: str, task_ids: tuple[str, ...]) -> bool:
    """Each task has finished a first try (it waits for a retry, or is done)."""
    states = {t["task_id"]: t["state"] for t in tasks(run_id)}
    return all(states.get(t) in {"up_for_retry", "success", "failed"} for t in task_ids)


def tries(run_id: str, task_id: str) -> list[dict]:
    """Every try of the task, with the error lines of the failed ones."""
    got = request("GET", f"/dagRuns/{quote(run_id)}/taskInstances/{task_id}/tries")
    out = []
    for t in sorted(got["task_instances"], key=lambda t: t["try_number"]):
        row = {k: t[k] for k in ("try_number", "state", "start_date", "end_date")}
        row["duration"] = round(t["duration"], 2) if t["duration"] is not None else None
        if t["state"] in {"failed", "up_for_retry"}:
            row["error_lines"] = error_lines(run_id, task_id, t["try_number"])
        out.append(row)
    return out


def error_lines(run_id: str, task_id: str, try_number: int) -> list[str]:
    path = f"/dagRuns/{quote(run_id)}/taskInstances/{task_id}/logs/{try_number}?full_content=true"
    content = request("GET", path).get("content") or []
    events = [c.get("event", "") if isinstance(c, dict) else str(c) for c in content]
    return [e for e in events if "error" in e.lower()][:5]


def alerts_now() -> list[str]:
    """The bodies the receiver logged, in order."""
    logs = compose("logs", "--no-log-prefix", "receiver")
    return [line.removeprefix("alert ") for line in logs.splitlines() if line.startswith("alert ")]


def alert_lines() -> int:
    """The callbacks' own log lines in the scheduler's container log (0 when none fired)."""
    logs = compose("logs", "--no-log-prefix", "airflow-scheduler")
    return sum("failed for good" in ln or "missed its deadline" in ln for ln in logs.splitlines())


def send_control() -> list[str]:
    """One alert through the plugin's notify(), from the scheduler's container and its env;
    returns every body the receiver logged, which must be that one alert only."""
    code = (
        "import sys; sys.path.insert(0, '/opt/airflow/plugins'); "
        f"import quake_lake_alerts as a; a.notify({CONTROL!r})"
    )
    compose("exec", "-T", "airflow-scheduler", "python", "-c", code)
    time.sleep(1)
    got = alerts_now()
    assert [json.loads(b) for b in got] == [{"text": CONTROL}], got
    return got


def iso(text: str) -> float:
    return datetime.fromisoformat(text).timestamp()


def seconds(start: float, end: str) -> float:
    """From a Unix time to an ISO time."""
    return round(iso(end) - start, 1)


def git(*args: str) -> str:
    return subprocess.run(["git", *args], capture_output=True, check=True, **TEXT).stdout.strip()


if __name__ == "__main__":
    main()
