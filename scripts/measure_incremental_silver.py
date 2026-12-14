"""Incremental silver against full rebuilds; writes docs/results/incremental-silver-s12m.json.

    uv run python scripts/measure_incremental_silver.py --lake lake --scratch lake-scratch-s12m

Reads the lake's bronze and silver and never writes to them; everything else goes under
``--scratch``, which is emptied first.

1. The real bronze, copied: full rebuilds (timed), compared file by file and row by row
   (DuckDB) with the lake's silver; then incremental runs on the state the full one wrote.
2. Growth: the AWS deployment's schedules (the three BMKG feeds every hour, the USGS fetch
   by update time once a day) simulated by copying the newest real BMKG snapshot and the
   real ``updated_`` object under new days after bronze's newest. At each size, bronze up
   to the day before and a full rebuild (which writes the state); then the last day lands
   and is built both ways: incremental, and a full rebuild into another folder. The
   copies repeat events silver already has, so silver's output barely grows; what grows
   is what a full rebuild reads.

Times are of ``build_silver`` in this process (imports excluded). Incremental and full
runs alternate ``--repeats`` times, each incremental one from the same state; the speed-up
is the median of each pair's ratio.
"""

from __future__ import annotations

import argparse
import ctypes
import hashlib
import json
import platform
import shutil
import statistics
import sys
import time
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import duckdb

from quake_lake import silver
from quake_lake.storage import LocalStorage


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--lake", type=Path, default=Path("lake"))
    p.add_argument("--scratch", type=Path, default=Path("lake-scratch-s12m"))
    p.add_argument("--days", default="30,90,365", help="sizes of the simulated growth")
    p.add_argument("--repeats", type=int, default=3)
    p.add_argument("--out", type=Path, default=Path("docs/results/incremental-silver-s12m.json"))
    args = p.parse_args()
    lake, scratch = args.lake.resolve(), args.scratch.resolve()
    if scratch == lake or lake in scratch.parents or scratch in lake.parents:
        sys.exit("--scratch must be outside --lake (and not hold it)")
    shutil.rmtree(scratch, ignore_errors=True)
    shutil.copytree(lake / "bronze", scratch / "bronze")
    bronze = LocalStorage(scratch / "bronze")

    report: dict[str, object] = {
        "measured_utc": datetime.now(UTC).isoformat(timespec="seconds"),
        "machine": f"{platform.system()} {platform.release()}, {platform.processor()}",
        "repeats": args.repeats,
        "real_bronze": _real(bronze, lake / "silver", scratch, args.repeats),
    }
    growth = []
    newest = max(silver._day(k) for k in bronze.list() if silver._day(k))
    snapshot = _snapshot(bronze)
    added = 0
    for days in sorted(int(d) for d in args.days.split(",")):
        while added < days - 1:  # bronze up to the day before the measured one
            added += 1
            _add_day(bronze, date.fromisoformat(newest) + timedelta(added), snapshot)
        growth.append(_grow(bronze, scratch, date.fromisoformat(newest), days, snapshot, args))
        added = days
    report["growth"] = growth
    report["peak_working_set_mb"] = _peak_mb()
    args.out.write_text(json.dumps(report, indent=2) + "\n", newline="\n", encoding="utf-8")
    print(json.dumps(report, indent=2))


def _real(bronze: LocalStorage, lake_silver: Path, scratch: Path, repeats: int) -> dict:
    inc_out = LocalStorage(scratch / "silver-incremental")
    full_out = LocalStorage(scratch / "silver")
    silver.build_silver(bronze, inc_out)  # the state the incremental runs start from
    state = inc_out.get(silver.STATE)
    inc, full, ratios, ri, r = _paired(bronze, inc_out, full_out, state, repeats)
    full_files = _digests(full_out.root)
    return {
        "objects": r.listed,
        "bytes": _bytes(bronze, bronze.list()),
        "ingest_dates": len({silver._day(k) for k in bronze.list()}),
        "events": r.events,
        "full_seconds": full,
        "state_bytes": len(state),
        "incremental_seconds": inc,
        "speedup": round(statistics.median(ratios), 1),
        "incremental_objects_read": ri.objects,
        "incremental_partitions_written": ri.partitions - ri.unchanged,
        "incremental_bytes_read": _bytes(bronze, _todo(bronze, inc_out)) + len(state),
        "full_equals_lake_silver_files": _same_files(full_files, _digests(lake_silver)),
        "incremental_equals_full_files": _digests(inc_out.root) == full_files,
        "rows_only_in_lake_or_incremental": _row_diff(lake_silver, inc_out.root),
    }


def _grow(bronze, scratch, newest, days, snapshot, args) -> dict:
    """Silver at ``days - 1`` days of growth, then day ``days`` built both ways."""
    inc_out = LocalStorage(scratch / f"silver-{days}d-incremental")
    full_out = LocalStorage(scratch / f"silver-{days}d-full")
    silver.build_silver(bronze, inc_out)  # writes the state the daily run starts from
    state = inc_out.get(silver.STATE)
    _add_day(bronze, newest + timedelta(days), snapshot)
    todo = _todo(bronze, inc_out)
    inc, full, ratios, ri, r = _paired(bronze, inc_out, full_out, state, args.repeats)
    same = _digests(inc_out.root) == _digests(full_out.root)
    row = {
        "days_added": days,
        "objects": r.listed,
        "bytes": _bytes(bronze, bronze.list()),
        "records": r.records,
        "events": r.events,
        "full_seconds": full,
        "incremental_seconds": inc,
        "incremental_objects_read": ri.objects,
        "incremental_partitions_written": ri.partitions - ri.unchanged,
        "incremental_bytes_read": _bytes(bronze, todo) + len(state),
        "state_bytes": len(state),
        "incremental_equals_full_files": same,
        "speedup": round(statistics.median(ratios), 1),
    }
    print(row, flush=True)
    shutil.rmtree(inc_out.root)
    shutil.rmtree(full_out.root)
    return row


def _paired(bronze, inc_out, full_out, state, repeats):
    """Incremental and full runs alternated, so a change in the machine's load hits both;
    the speed-up is the median of each pair's ratio."""
    inc, full, ratios = [], [], []
    # Every repeat starts from the same silver, state and events alike: an incremental run
    # writes only the months that changed, so a second run from the first one's output
    # would write none (restored untimed).
    saved = {k: inc_out.get(k) for k in inc_out.list()}
    assert saved[silver.STATE] == state
    for _ in range(repeats):
        for key in set(inc_out.list()) - set(saved):  # a month the last repeat added
            inc_out.delete(key)
        for key, body in saved.items():
            inc_out.put(key, body)
        i, ri = _timed(lambda: _incremental(bronze, inc_out))
        f, r = _timed(lambda: silver.build_silver(bronze, full_out))
        inc.append(i)
        full.append(f)
        ratios.append(f / i)
    return inc, full, ratios, ri, r


def _incremental(bronze: LocalStorage, out: LocalStorage) -> silver.Result:
    r = silver.build_silver(bronze, out, incremental=True)
    assert not r.full_because, r.full_because
    return r


def _timed(run) -> tuple[float, silver.Result]:
    started = time.perf_counter()
    result = run()
    return round(time.perf_counter() - started, 2), result


def _todo(bronze: LocalStorage, out: LocalStorage) -> list[str]:
    keys = [k for k in bronze.list() if k.endswith(".json")]
    state, why = silver._load_state(out, bronze.uri, keys)
    assert state is not None, why
    return [k for k in keys if k not in state.closed]


def _snapshot(bronze: LocalStorage) -> dict[str, bytes]:
    """The newest real BMKG snapshot (three feeds) and USGS fetch by update time."""
    keys = bronze.list()
    feeds = {}
    for feed in ("autogempa", "gempaterkini", "gempadirasakan"):
        feeds[feed] = bronze.get(max(k for k in keys if f"/{feed}_" in k))
    feeds["updated"] = bronze.get(max(k for k in keys if "/updated_" in k))
    return feeds


def _add_day(bronze: LocalStorage, day: date, snapshot: dict[str, bytes]) -> None:
    """One day of the AWS schedules: BMKG at 05 past every hour, USGS once at 00:10."""
    d = f"{day:%Y%m%d}"
    for hour in range(24):
        for feed in ("autogempa", "gempaterkini", "gempadirasakan"):
            key = f"source=bmkg/ingest_date={day}/{feed}_{d}T{hour:02}0500Z.json"
            _write(bronze.root / key, snapshot[feed])
    week_ago = f"{day - timedelta(7):%Y%m%d}"
    key = f"source=usgs/ingest_date={day}/updated_{week_ago}T001000Z_{d}T001000Z.json"
    _write(bronze.root / key, snapshot["updated"])


def _write(path: Path, body: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(body)


def _bytes(bronze: LocalStorage, keys: list[str]) -> int:
    return sum((bronze.root / k).stat().st_size for k in keys)


def _digests(root: Path) -> dict[str, str]:
    return {
        p.relative_to(root).as_posix(): hashlib.sha256(p.read_bytes()).hexdigest()
        for p in sorted(root.rglob("*"))
        if p.is_file()
    }


def _same_files(ours: dict[str, str], lake: dict[str, str]) -> bool:
    """Events and quarantine byte for byte (the lake's silver may predate the state)."""
    return {k: v for k, v in ours.items() if k != silver.STATE} == {
        k: v for k, v in lake.items() if k != silver.STATE
    }


def _row_diff(a: Path, b: Path) -> list[int]:
    """Rows of a's events not in b's, and of b's not in a's (EXCEPT ALL: duplicates count)."""
    con = duckdb.connect()
    read = "read_parquet('{}/events/*/*/*.parquet', hive_partitioning = false)"
    sa, sb = read.format(a.as_posix()), read.format(b.as_posix())
    return [
        con.sql(
            f"select count(*) from (select * from {x} except all select * from {y})"
        ).fetchall()[0][0]
        for x, y in ((sa, sb), (sb, sa))
    ]


def _peak_mb() -> float | None:
    """This process's peak working set (Windows) or max RSS (Linux), in MB."""
    if sys.platform == "win32":

        class Counters(ctypes.Structure):
            _fields_ = [("cb", ctypes.c_ulong), ("faults", ctypes.c_ulong)] + [
                (n, ctypes.c_size_t) for n in ("peak", "ws", "a", "b", "c", "d", "e", "f")
            ]

        c = Counters()
        c.cb = ctypes.sizeof(c)
        get = ctypes.windll.kernel32.K32GetProcessMemoryInfo
        get.argtypes = [ctypes.c_void_p, ctypes.POINTER(Counters), ctypes.c_ulong]
        if not get(ctypes.c_void_p(-1), ctypes.byref(c), c.cb):  # -1: this process
            return None
        return round(c.peak / 2**20)
    import resource

    return round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024)


if __name__ == "__main__":
    main()
