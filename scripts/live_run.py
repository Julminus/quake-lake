"""Run the pipeline once on live data and write a Markdown summary (live-pipeline.yml).

    uv run python scripts/live_run.py --lake <empty or new folder> [--days 30]

The daily DAG's commands, each a separate process: BMKG's feeds, every event USGS added,
revised or deleted in the last --days, silver, `dbt build` and `dbt source freshness`. The
summary goes to $GITHUB_STEP_SUMMARY, else to stdout. Exits 1, naming the step, when a command
fails or a source answers with no events (the CLI alone accepts an empty feed).
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import time
from collections import Counter
from datetime import UTC, datetime, timedelta
from pathlib import Path

import duckdb

from quake_lake.ingest import usgs_url

ROOT = Path(__file__).parent.parent
STEP_TIMEOUT = 300  # both sources stalling still ends, and is reported, inside the job's 15 minutes


def main() -> int:
    p = argparse.ArgumentParser()
    p.add_argument("--lake", required=True, help="an empty or new folder")
    p.add_argument("--days", type=int, default=30)
    args = p.parse_args()
    lake = Path(args.lake).resolve()
    if lake.exists() and any(lake.iterdir()):
        raise SystemExit(f"{lake} is not empty")
    lake.mkdir(parents=True, exist_ok=True)
    env = {
        **os.environ,
        "BRONZE_URI": str(lake / "bronze"),
        "SILVER_URI": str(lake / "silver"),
        "GOLD_DB": str(lake / "gold.duckdb"),
        "DBT_PROJECT_DIR": "transform",
        "DBT_PROFILES_DIR": "transform",
        "DBT_TARGET_PATH": str(lake / "target"),
        "DBT_LOG_PATH": str(lake / "logs"),
        "DBT_USE_COLORS": "false",
    }
    end = datetime.now(UTC).replace(microsecond=0)
    start = end - timedelta(days=args.days)
    steps = {
        "BMKG": ["quake-lake", "bmkg"],
        "USGS": ["quake-lake", "usgs", "--days", str(args.days), "--until", end.isoformat()],
        "silver": ["quake-lake", "silver"],
        "gold and its tests": ["dbt", "build"],
        "freshness": ["dbt", "source", "freshness"],
    }
    rows, failed, sections = [], [], []
    for name, cmd in steps.items():
        if failed and name != "USGS":  # both sources are asked, so the summary names each one down
            rows.append(f"| {name} | not run | |")
            continue
        t = time.perf_counter()
        problem, out = run(cmd, env)
        if not problem and name in ("BMKG", "USGS") and "  0 events  " in out:
            problem = "answered, but with no events"
        rows.append(
            f"| {name} | {'**FAILED**' if problem else 'ok'} | {time.perf_counter() - t:.1f} s |"
        )
        if problem:
            failed.append(name)
            print(f"::error title={name} failed::{problem}", flush=True)
            sections.append(f"**{name} failed**: {problem}\n\n```text\n{out[-3000:].strip()}\n```")
        elif name == "BMKG":
            sections.append(
                "### Events in\n\nBMKG: "
                f"{out.strip().splitlines()[-1].split(': ')[-1]}, from 3 feeds that overlap."
            )
        elif name == "USGS":
            sections.append(events_in(lake, start, end))
        elif name == "silver":
            sections.append(
                f"### Silver\n\n```text\n{out.replace(str(lake), '<lake>').strip()}\n```"
            )
        elif name == "freshness":
            sections.append(freshness(lake))
        if name == "gold and its tests" and (lake / "target/run_results.json").exists():
            sections.append(gold(lake, bool(problem)))

    verdict = f"FAILED at {' and '.join(failed)}" if failed else "passed"
    seconds = (datetime.now(UTC) - end).total_seconds()
    summary = "\n\n".join(
        [
            f"## Live pipeline: {verdict}",
            f"Live data, a short window: what USGS added, revised or deleted in the {args.days} "
            f"days from {start:%Y-%m-%d %H:%M:%S} to {end:%Y-%m-%d %H:%M:%S} UTC, and BMKG's "
            "latest-events feeds. Not the whole history since 2015, and nothing is kept after "
            f"the run. {seconds:.0f} s from the first request to the end.",
            "| Step | Result | Time |\n|---|---|---|\n" + "\n".join(rows),
            *sections,
        ]
    )
    if path := os.environ.get("GITHUB_STEP_SUMMARY"):
        Path(path).write_text(summary + "\n", "utf-8")
    print(summary)  # in the log too, which the API serves; the summary it doesn't
    return 1 if failed else 0


def run(cmd: list[str], env: dict[str, str]) -> tuple[str, str]:
    """What went wrong ("" if nothing) and the output, stderr included."""
    try:
        r = subprocess.run(
            cmd,
            cwd=ROOT,
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            encoding="utf-8",
            errors="replace",
            timeout=STEP_TIMEOUT,
            check=False,
        )
    except subprocess.TimeoutExpired:
        return f"no result after {STEP_TIMEOUT} s", ""
    print(f"$ {' '.join(cmd)}\n{r.stdout}", flush=True)
    if r.returncode == 0:
        return "", r.stdout
    errors = [x for x in r.stdout.splitlines() if x.startswith("error: ")]
    return " / ".join(errors) or f"exit code {r.returncode}", r.stdout


def events_in(lake: Path, start: datetime, end: datetime) -> str:
    # By id: a query over USGS's limit is split, and an event on a cut is in two pieces.
    events = {
        f["id"]: f["properties"]
        for path in (lake / "bronze").rglob("source=usgs/**/*.json")
        for f in json.loads(path.read_text("utf-8"))["features"]
    }
    deleted = sum(e["status"] == "deleted" for e in events.values())
    kept = [e for e in events.values() if e["status"] != "deleted"]
    new = sum(e["time"] >= start.timestamp() * 1000 for e in kept)
    count_url = usgs_url(start, end).replace("/query?", "/count?")
    return (
        "| From USGS | Events |\n|---|---|\n"
        f"| All | {len(events):,} |\n"
        f"| happened in the window | {new:,} |\n"
        f"| older, revised or added late in the window | {len(kept) - new:,} |\n"
        f"| deleted by USGS | {deleted:,} |\n\n"
        f"[USGS's own count for the window]({count_url}) should equal the "
        "second row at the time of the run; later it can move, as USGS adds and deletes events."
    )


def gold(lake: Path, failed: bool) -> str:
    results = json.loads((lake / "target/run_results.json").read_text("utf-8"))["results"]
    kinds: dict[str, Counter[str]] = {}
    for r in results:
        kinds.setdefault(r["unique_id"].split(".")[0], Counter())[r["status"]] += 1
    table = "### Gold and its tests\n\n| dbt | Results |\n|---|---|\n" + "\n".join(
        f"| {kind} | {', '.join(f'{n} {status}' for status, n in c.items())} |"
        for kind, c in sorted(kinds.items())
    )
    bad = [r for r in results if r["status"] not in ("success", "pass")]
    table += "".join(f"\n\n- `{r['unique_id']}`: {r['status']}, {r['message']}" for r in bad)
    if failed:
        return table
    with duckdb.connect(str(lake / "gold.duckdb"), read_only=True) as con:
        n, indonesian, largest = con.execute(
            "select count(*), count(*) filter (in_indonesia), max(magnitude) from fct_earthquakes"
        ).fetchone()
    return (
        f"{table}\n\n{n:,} earthquakes in gold, {indonesian:,} counted as Indonesian, "
        f"largest M{largest}."
    )


def freshness(lake: Path) -> str:
    r = json.loads((lake / "target/sources.json").read_text("utf-8"))["results"][0]
    hours = r["max_loaded_at_time_ago_in_s"] / 3600
    return (
        f"### Freshness\n\n{r['status']}: the newest event is from {r['max_loaded_at']}, "
        f"{hours:.1f} hours before the check (warns at 4 days, fails at 7)."
    )


if __name__ == "__main__":
    sys.exit(main())
