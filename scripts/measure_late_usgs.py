"""How late USGS adds and revises events in the box; write docs/results/late-usgs-s12g.json.

    uv run python scripts/measure_late_usgs.py --before lake-backup-20261212 --after lake

Reads two local lakes and never writes to them; asks USGS once.

1. The lakes. --before's bronze is USGS as fetched on 20 to 22 November (the backfill, then
   a 30-day and a 7-day look-back); --after's bronze also has November fetched again
   (its newest object for the month). For November's events: how many USGS added, revised
   or dropped in between, and how long after the origin time (`updated` - `time`) each
   change came. The DAG's old fetch asked for the 7 days of origin time before each run,
   so it never saw a change that came more than 7 days after the origin time.
2. USGS: one `quake-lake usgs --days N` (the fixed fetch), N covering the time since the
   before-lake's backfill. Each event it returns is new to the before-lake, revised, or
   unchanged, counted by origin month and by whether the change came more than 7 days
   after the origin time. From the same answer: how many events a daily 7-day query by
   update time returns.
3. After the fix: silver rebuilt in a temporary folder from a copy of --before's bronze plus
   that one object, compared with --after's silver.
"""

from __future__ import annotations

import argparse
import json
import math
import shutil
import tempfile
import time
from collections import Counter
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import duckdb
import pandas as pd

from quake_lake.cli import main as cli
from quake_lake.silver import _STAMP, _usgs, build_silver
from quake_lake.storage import LocalStorage

LATE = timedelta(days=7)  # the old fetch's window


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--before", default="lake-backup-20261212")
    p.add_argument("--after", default="lake")
    p.add_argument("--out", default="docs/results/late-usgs-s12g.json")
    args = p.parse_args()
    before_root, after_root = Path(args.before), Path(args.after)

    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
        before = _silver(before_root / "bronze", Path(tmp) / "before")
        report: dict[str, Any] = {
            "measured_at": datetime.now(UTC).replace(microsecond=0).isoformat(),
            "before_lake": args.before,
            "after_lake": args.after,
            "late_means": "updated - time > 7 days: the old fetch (origin time in the 7 days "
            "before the run) never saw that version",
            "november_between_the_lakes": _november(before, after_root / "bronze"),
            "gold_indonesian_earthquakes": {
                args.before: _indonesian(before_root / "gold.duckdb"),
                args.after: _indonesian(after_root / "gold.duckdb"),
            },
        }

        # Step 2: the fixed fetch, once, into a copy of the before-lake's bronze.
        bronze = Path(tmp) / "bronze"
        shutil.copytree(before_root / "bronze", bronze)
        since = _backfill_time(before_root / "bronze")
        days = math.ceil((datetime.now(UTC) - since) / timedelta(days=1))
        started = time.perf_counter()
        if cli(["usgs", "--days", str(days), "--bronze", str(bronze)]) != 0:
            raise SystemExit("quake-lake usgs failed")
        seconds = time.perf_counter() - started
        (key,) = [k for k in LocalStorage(bronze).list("source=usgs/") if "/updated_" in k]
        body = (bronze / key).read_bytes()
        fetched = _rows(json.loads(body)["features"])
        report["usgs_updated_since_the_backfill"] = {
            "command": f"quake-lake usgs --days {days}",
            "object": key,
            "bytes": len(body),
            "seconds": round(seconds, 2),
            "before_lake_backfill": since.isoformat(),
            **_changes(fetched, before, since),
            "daily_7_day_query_events": _daily_size(fetched, since),
        }

        # Step 3: the before-lake plus the fixed fetch, against the after-lake.
        caught_up = _silver(bronze, Path(tmp) / "caught_up")
        report["after_the_fix"] = _compare(caught_up, _read_silver(after_root / "silver"))

    Path(args.out).write_text(json.dumps(report, indent=2) + "\n", newline="\n", encoding="utf-8")
    print(json.dumps(report, indent=2))


def _silver(bronze: Path, out: Path) -> pd.DataFrame:
    build_silver(LocalStorage(bronze), LocalStorage(out))
    df = _read_silver(out)
    return df[df["source"] == "usgs"]


def _read_silver(root: Path) -> pd.DataFrame:
    return pd.concat(pd.read_parquet(f) for f in sorted(root.glob("events/*/*/part-0.parquet")))


def _rows(features: list[dict[str, Any]]) -> pd.DataFrame:
    df = pd.DataFrame([_usgs(f) for f in features])
    for col in ("time", "updated"):
        df[col] = pd.to_datetime(df[col], utc=True)
    return df


def _backfill_time(bronze: Path) -> datetime:
    """When the backfill ran: the end of its last, partial month."""
    keys = LocalStorage(bronze).list("source=usgs/")
    first_day = min(k.split("/")[1] for k in keys)
    stamps = [_STAMP.search(k).group(1) for k in keys if f"/{first_day}/" in k]  # type: ignore[union-attr]
    return datetime.strptime(max(stamps), "%Y%m%dT%H%M%SZ").replace(tzinfo=UTC)


def _late(df: pd.DataFrame) -> int:
    return int((df["updated"] - df["time"] > LATE).sum())


def _aliases(df: pd.DataFrame) -> set[str]:
    """Every id fetched events have had (silver keeps only the current one)."""
    return {a for ids in df["ids"].dropna() for a in ids.split(",") if a}


def _known(fetched: pd.DataFrame, ids: set[str]) -> list[bool]:
    """Whether each fetched event, under any id it has had, is one of ``ids``."""
    return [
        eid in ids or any(a in ids for a in (aka or "").split(",") if a)
        for eid, aka in zip(fetched["event_id"], fetched["ids"], strict=True)
    ]


def _november(before: pd.DataFrame, after_bronze: Path) -> dict[str, Any]:
    """November 2026 in the before-lake against the after-lake's newest fetch of the month."""
    keys = sorted(
        k
        for k in LocalStorage(after_bronze).list("source=usgs/")
        if k.endswith("/20261101T000000Z_20261201T000000Z.json")
    )
    after = _rows(json.loads((after_bronze / keys[-1]).read_bytes())["features"])
    last_fetch = max(
        datetime.strptime(_STAMP.search(k).group(1), "%Y%m%dT%H%M%SZ").replace(tzinfo=UTC)  # type: ignore[union-attr]
        for k in before["bronze_key"]
    )
    nov = pd.Timestamp("2026-11-01", tz="UTC")
    b = before[(before["time"] >= nov) & (before["time"] < last_fetch)]
    a = after[after["time"] < last_fetch]  # what the before-lake could have had
    added = a[[not k for k in _known(a, set(b["event_id"]))]]
    both = a.merge(b[["event_id", "updated"]], on="event_id", suffixes=("", "_before"))
    revised = both[both["updated"] != both["updated_before"]]
    dropped = b[~b["event_id"].isin(set(a["event_id"]) | _aliases(a))]
    return {
        "after_object": keys[-1],
        "origin_from": nov.isoformat(),
        "origin_before": last_fetch.isoformat(),
        "events_before": len(b),
        "events_after": len(a),
        "added": len(added),
        "added_late": _late(added),
        "added_days_after_origin": _days(added),
        "revised": len(revised),
        "revised_late": _late(revised),
        "revised_days_after_origin": _days(revised),
        "renamed": len(a) - len(added) - len(both),
        "dropped": len(dropped),
        "dropped_ids": sorted(dropped["event_id"]),
        "unchanged": len(both) - len(revised),
    }


def _days(df: pd.DataFrame) -> dict[str, float] | None:
    if df.empty:
        return None
    d = (df["updated"] - df["time"]).dt.total_seconds() / 86400
    return {k: round(float(v), 1) for k, v in d.describe()[["min", "50%", "max"]].items()}


def _changes(fetched: pd.DataFrame, before: pd.DataFrame, since: datetime) -> dict[str, Any]:
    """Each fetched event against the before-lake, by origin month."""
    old = before.set_index("event_id")["updated"]
    known = _known(fetched, set(old.index))
    status = []
    for eid, updated, k in zip(fetched["event_id"], fetched["updated"], known, strict=True):
        if eid in old.index:
            status.append("unchanged" if old[eid] == updated else "revised")
        else:
            status.append("renamed" if k else "new")
    df = fetched.assign(status=status, late=fetched["updated"] - fetched["time"] > LATE)
    changed = df[df["status"] != "unchanged"]
    by_month: dict[str, dict[str, int]] = {}
    for (month, st, late), n in Counter(
        zip(changed["time"].dt.strftime("%Y-%m"), changed["status"], changed["late"], strict=True)
    ).items():
        row = by_month.setdefault(month, {})
        name = f"{st}_late" if late else st
        row[name] = row.get(name, 0) + n
    return {
        "events": len(df),
        "updated_since_the_backfill": int((df["updated"] > since).sum()),
        "by_status": dict(Counter(df["status"])),
        "changed": len(changed),
        "changed_late": int(changed["late"].sum()),
        "changed_late_by_status": dict(Counter(changed[changed["late"]]["status"])),
        "changed_by_origin_month": dict(sorted(by_month.items())),
    }


def _daily_size(fetched: pd.DataFrame, since: datetime) -> dict[str, int]:
    """Events a 7-day query by update time returns, for each 00:00 UTC since the backfill
    plus 7 days (so every such window lies inside the fetch)."""
    first = (since + LATE).replace(hour=0, minute=0, second=0) + timedelta(days=1)
    days = pd.date_range(first, datetime.now(UTC), freq="D")
    sizes = [int(((fetched["updated"] > d - LATE) & (fetched["updated"] <= d)).sum()) for d in days]
    return {
        "runs": len(sizes),
        "min": min(sizes),
        "median": sorted(sizes)[len(sizes) // 2],
        "max": max(sizes),
    }


def _compare(caught_up: pd.DataFrame, after: pd.DataFrame) -> dict[str, Any]:
    after = after[after["source"] == "usgs"]
    cols = ["event_id", "time", "updated"]
    m = caught_up[cols].merge(after[cols], on="event_id", how="outer", suffixes=("", "_after"))
    nov = pd.Timestamp("2026-11-01", tz="UTC")
    origin = m["time"].fillna(m["time_after"])
    differ = (
        m["updated"].notna() & m["updated_after"].notna() & (m["updated"] != m["updated_after"])
    )
    newer = differ & (m["updated"] > m["updated_after"])
    out: dict[str, Any] = {"caught_up_events": len(caught_up), "after_events": len(after)}
    for name, part in (
        ("origin_before_november", origin < nov),
        ("origin_from_november", origin >= nov),
    ):
        out[name] = {
            "only_in_caught_up": int((part & m["updated_after"].isna()).sum()),
            "only_in_after": int((part & m["updated"].isna()).sum()),
            "updated_differs": int((part & differ).sum()),
            "caught_up_is_newer": int((part & newer).sum()),
        }
    return out


def _indonesian(db: Path) -> int | None:
    if not db.exists():
        return None
    with duckdb.connect(str(db), read_only=True) as c:
        row = c.execute("select count(*) from fct_earthquakes where in_indonesia").fetchone()
    return int(row[0]) if row else None


if __name__ == "__main__":
    main()
