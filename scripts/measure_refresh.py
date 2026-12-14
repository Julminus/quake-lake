"""Refresh lake/ the daily way and record what changed: docs/results/refresh-s12r.json.

    uv run python scripts/measure_refresh.py --scratch lake-scratch-s12r

Needs a built lake/ (bronze, silver and gold.duckdb). Runs the daily commands on it with
the CLI's and dbt's default paths, relative to the repository (so silver's state records
the same bronze as a plain `quake-lake silver --incremental`), as separate processes, each
timed: a BMKG snapshot,
the USGS events added, revised or deleted in the last 7 days (network), `quake-lake silver
--incremental`, `dbt build` and `quake-lake export-gold`. Before it writes anything it
copies the lake's gold to --scratch (a new folder, or one this script made: it is emptied)
to diff the fact table against. After
the incremental silver, a full rebuild of the same bronze into --scratch must give the same
files (events and quarantine, byte for byte) and the same rows (DuckDB EXCEPT ALL both
ways), or the script stops before dbt. On any failure the lake keeps what the earlier
steps wrote (bronze only grows): `quake-lake silver` (a full rebuild) and `make gold` finish
it.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import shutil
import subprocess
import sys
import time
from datetime import UTC, datetime
from pathlib import Path

import duckdb

ROOT = Path(__file__).parent.parent


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--scratch", type=Path, default=ROOT / "lake-scratch-s12r")
    p.add_argument("--out", type=Path, default=ROOT / "docs/results/refresh-s12r.json")
    args = p.parse_args()
    lake, scratch = (ROOT / "lake").resolve(), args.scratch.resolve()
    if not (lake / "gold.duckdb").is_file():
        sys.exit(f"no {lake / 'gold.duckdb'}: build the lake first (make backfill silver gold)")
    if scratch == lake or lake in scratch.parents or scratch in lake.parents:
        sys.exit("--scratch must be outside lake/ (and not hold it)")
    if (
        scratch.exists()
        and (not scratch.is_dir() or any(scratch.iterdir()))
        and not (scratch / "gold-before.duckdb").exists()
    ):
        sys.exit(f"{scratch} is not empty and not this script's: pick a new folder")
    shutil.rmtree(scratch, ignore_errors=True)
    scratch.mkdir(parents=True)
    shutil.copy2(lake / "gold.duckdb", scratch / "gold-before.duckdb")
    before = _counts(lake, scratch / "gold-before.duckdb")
    env = {
        **os.environ,
        # The defaults' spelling: silver's state compares the bronze URI as a string.
        "BRONZE_URI": str(Path("lake/bronze")),
        "SILVER_URI": str(Path("lake/silver")),
        "GOLD_DB": "lake/gold.duckdb",
        "DBT_USE_COLORS": "false",
    }
    started = datetime.now(UTC).isoformat(timespec="seconds")
    steps: dict[str, dict[str, object]] = {}

    def run(name: str, cmd: list[str], **extra: str) -> None:
        t = time.perf_counter()
        r = subprocess.run(
            cmd, cwd=ROOT, env={**env, **extra}, capture_output=True, text=True, check=False
        )
        seconds = round(time.perf_counter() - t, 2)
        if r.returncode != 0:
            sys.exit(f"{' '.join(cmd)} failed:\n{r.stdout}\n{r.stderr}")
        lines = [line for line in _scrub(r.stdout, scratch).splitlines() if line.strip()]
        steps[name] = {"command": " ".join(cmd), "seconds": seconds, "output": lines[-12:]}
        print(f"{name}: {seconds} s", file=sys.stderr)

    run("bmkg", ["quake-lake", "bmkg"])
    run("usgs", ["quake-lake", "usgs"])
    run("silver_incremental", ["quake-lake", "silver", "--incremental"])
    run("silver_full_into_scratch", ["quake-lake", "silver"], SILVER_URI=str(scratch / "silver"))
    ours, full = _digests(lake / "silver"), _digests(scratch / "silver")
    identity = {
        "files_compared": len(full),
        "same_files": _without_state(ours) == _without_state(full),
        "same_state": ours.get(STATE) == full.get(STATE),
        "rows_only_incremental_only_full": _row_diff(lake / "silver", scratch / "silver"),
    }
    if not identity["same_files"] or identity["rows_only_incremental_only_full"] != [0, 0]:
        sys.exit(f"incremental silver differs from a full rebuild: {identity}")
    run("gold", ["dbt", "build", "--project-dir", "transform", "--profiles-dir", "transform"])
    run("export_gold", ["quake-lake", "export-gold"])

    after = _counts(lake, lake / "gold.duckdb")
    report = {
        "started_utc": started,
        "before": before,
        "after": after,
        "steps": steps,
        "incremental_equals_full": identity,
        "fct_earthquakes_changes": _fact_diff(scratch / "gold-before.duckdb", lake / "gold.duckdb"),
    }
    out = ROOT / args.out  # an absolute --out stays as it is
    out.write_text(json.dumps(report, indent=2, default=str) + "\n", encoding="utf-8")
    print(f"wrote {out}", file=sys.stderr)


STATE = "state/records.parquet"


def _scrub(text: str, scratch: Path) -> str:
    """This machine's paths out of a command's output: the scratch folder, then the repo."""
    return text.replace(str(scratch), "<scratch>").replace(str(ROOT.resolve()), "<repo>")


def _digests(root: Path) -> dict[str, str]:
    return {
        p.relative_to(root).as_posix(): hashlib.sha256(p.read_bytes()).hexdigest()
        for p in sorted(root.rglob("*"))
        if p.is_file()
    }


def _without_state(d: dict[str, str]) -> dict[str, str]:
    return {k: v for k, v in d.items() if k != STATE}


def _row_diff(a: Path, b: Path) -> list[int]:
    """Rows of a's events not in b's, and of b's not in a's (EXCEPT ALL: duplicates count)."""
    con = duckdb.connect()
    read = "read_parquet('{}/events/*/*/*.parquet', hive_partitioning = false)"
    sa, sb = read.format(a.as_posix()), read.format(b.as_posix())
    return [
        con.execute(
            f"select count(*) from (select * from {x} except all select * from {y})"
        ).fetchall()[0][0]
        for x, y in ((sa, sb), (sb, sa))
    ]


def _counts(lake: Path, gold: Path) -> dict[str, object]:
    bronze = [p for p in (lake / "bronze").rglob("*") if p.is_file()]
    con = duckdb.connect()
    silver_events = con.execute(
        "select count(*) from read_parquet(?, hive_partitioning = false)",
        [(lake / "silver" / "events" / "*" / "*" / "*.parquet").as_posix()],
    ).fetchone()
    g = duckdb.connect(str(gold), read_only=True)
    fact = g.execute(
        "select count(*), count(*) filter (where in_indonesia),"
        " count(*) filter (where in_indonesia and magnitude >= 5),"
        " count(*) filter (where in_indonesia and magnitude >= 6),"
        " max(origin_time_utc), max(updated_utc) from fct_earthquakes"
    ).fetchone()
    assert silver_events
    assert fact
    return {
        "bronze_objects": len(bronze),
        "bronze_bytes": sum(p.stat().st_size for p in bronze),
        "silver_events": silver_events[0],
        "gold_earthquakes": fact[0],
        "gold_indonesian": fact[1],
        "gold_indonesian_m5_plus": fact[2],
        "gold_indonesian_m6_plus": fact[3],
        "newest_origin_utc": fact[4],
        "newest_update_utc": fact[5],
    }


def _fact_diff(before: Path, after: Path) -> dict[str, int]:
    """Event ids added and removed, and kept ids whose row changed (by dbt's row_hash)."""
    con = duckdb.connect()
    con.execute(f"attach '{before.as_posix()}' as b (read_only)")
    con.execute(f"attach '{after.as_posix()}' as a (read_only)")
    q = {
        "added": "select count(*) from a.fct_earthquakes anti join b.fct_earthquakes"
        " using (event_id)",
        "removed": "select count(*) from b.fct_earthquakes anti join a.fct_earthquakes"
        " using (event_id)",
        "changed": "select count(*) from a.fct_earthquakes x join b.fct_earthquakes y"
        " using (event_id) where x.row_hash is distinct from y.row_hash",
    }
    return {k: con.execute(sql).fetchone()[0] for k, sql in q.items()}


if __name__ == "__main__":
    main()
