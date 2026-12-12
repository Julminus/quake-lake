"""How often USGS deletes events in the box, or moves them out of it; write
docs/results/usgs-deletions-s12h.json.

    uv run python scripts/measure_usgs_deletions.py --lake lake

Reads the lake's silver and gold and never writes to them; asks USGS twice: a count, then
every event since 2015 that USGS added, revised or deleted (includedeleted=true) in the last
--days days, in the box plus --margin degrees on each side.

- Deleted: what such a feature looks like (one is kept verbatim), how many there are, by
  origin year and by month of deletion, and how many the lake's silver and gold still hold.
- Moved out: an event in the lake's silver whose newest version lies in the margin, outside
  the box (a box-limited query never returns it again).
"""

from __future__ import annotations

import argparse
import json
from collections import Counter
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from urllib.parse import urlencode

import duckdb
import pandas as pd

from quake_lake.fetch import fetch
from quake_lake.ingest import HISTORY_START, INDONESIA_BBOX, USGS_URL


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--lake", default="lake")
    p.add_argument("--days", type=int, default=365)
    p.add_argument("--margin", type=float, default=3.0)
    p.add_argument("--out", default="docs/results/usgs-deletions-s12h.json")
    p.add_argument("--raw", help="also save USGS's answer here")
    args = p.parse_args()
    lake = Path(args.lake)

    now = datetime.now(UTC).replace(microsecond=0)
    after = now - timedelta(days=args.days)
    box = {
        "minlatitude": INDONESIA_BBOX["minlatitude"] - args.margin,
        "maxlatitude": INDONESIA_BBOX["maxlatitude"] + args.margin,
        "minlongitude": INDONESIA_BBOX["minlongitude"] - args.margin,
        "maxlongitude": INDONESIA_BBOX["maxlongitude"] + args.margin,
    }
    query = {
        "starttime": _iso(HISTORY_START),
        "endtime": _iso(now),
        "updatedafter": _iso(after),
        "includedeleted": "true",
        **box,
    }
    count_url = USGS_URL.removesuffix("/query") + "/count"
    count = json.loads(fetch(f"{count_url}?{urlencode({'format': 'geojson', **query})}"))
    if count["count"] >= count.get("maxAllowed", 20000):
        raise SystemExit(f"too many events for one query: {count}")
    url = f"{USGS_URL}?{urlencode({'format': 'geojson', **query, 'orderby': 'time-asc'})}"
    body = fetch(url)
    if args.raw:
        Path(args.raw).write_bytes(body)
    features = json.loads(body)["features"]

    df = pd.DataFrame([_row(f) for f in features])
    df["in_box"] = _in_box(df)
    silver = _silver(lake / "silver")
    usgs = silver[silver["source"] == "usgs"]
    in_silver = _matches(df, set(usgs["event_id"]))
    deleted = df[df["status"] == "deleted"]
    deleted_in_silver = deleted[_matches(deleted, set(usgs["event_id"]))]
    gold = _gold_ids(lake / "gold.duckdb")
    moved = df[(df["status"] != "deleted") & ~df["in_box"] & in_silver]

    report: dict[str, Any] = {
        "measured_at": now.isoformat(),
        "lake": args.lake,
        "query": url,
        "count_answer": count,
        "bytes": len(body),
        "events": len(df),
        "events_in_box": int(df["in_box"].sum()),
        "by_status": dict(Counter(df["status"])),
        "property_keys_of_a_deleted_event": sorted(features[_first(df, "deleted")]["properties"]),
        "a_deleted_event": features[_first(df, "deleted")] if len(deleted) else None,
        "deleted": {
            "events": len(deleted),
            "in_box": int(deleted["in_box"].sum()),
            "with_geometry": int(deleted["has_geometry"].sum()),
            "with_magnitude": int(deleted["mag"].notna().sum()),
            "by_type": dict(Counter(deleted["type"])),
            "by_net": dict(Counter(deleted["net"])),
            "by_origin_year": dict(sorted(Counter(deleted["time"].dt.year.astype(str)).items())),
            "by_month_deleted": dict(
                sorted(Counter(deleted["updated"].dt.strftime("%Y-%m")).items())
            ),
            "days_from_origin_to_deletion": _days(deleted["updated"] - deleted["time"]),
            "in_last_22_days": int((deleted["updated"] > now - timedelta(days=22)).sum()),
            "still_in_lake_silver": len(deleted_in_silver),
            "still_in_lake_gold": int(deleted_in_silver["id"].isin(gold).sum()),
            "still_in_lake_gold_magnitudes": sorted(
                float(m) for m in usgs[usgs["event_id"].isin(deleted_in_silver["id"])]["magnitude"]
            ),
            "ids_still_in_lake_silver": sorted(deleted_in_silver["id"]),
            # A deleted id another (live) event lists in its `ids`: a merge, not a retraction.
            "listed_by_a_live_event": int(
                deleted["id"].isin(_aliases(df[df["status"] != "deleted"])).sum()
            ),
        },
        "moved_out_of_the_box": {
            "margin_degrees": args.margin,
            "live_events_outside_the_box": int(((df["status"] != "deleted") & ~df["in_box"]).sum()),
            "in_lake_silver": len(moved),
            "events": [
                {k: (v.isoformat() if isinstance(v, pd.Timestamp) else v) for k, v in r.items()}
                for r in moved[["id", "time", "updated", "lat", "lon", "mag"]].to_dict("records")
            ],
        },
        "lake_silver_usgs_events": len(usgs),
    }
    Path(args.out).write_text(json.dumps(report, indent=2) + "\n", newline="\n", encoding="utf-8")
    print(json.dumps(report, indent=2))


def _row(f: dict[str, Any]) -> dict[str, Any]:
    p = f.get("properties") or {}
    coords = (f.get("geometry") or {}).get("coordinates") or [None, None]
    return {
        "id": f.get("id"),
        "status": p.get("status"),
        "type": p.get("type"),
        "net": p.get("net"),
        "mag": p.get("mag"),
        "ids": p.get("ids"),
        "time": pd.to_datetime(p.get("time"), unit="ms", utc=True),
        "updated": pd.to_datetime(p.get("updated"), unit="ms", utc=True),
        "lon": coords[0],
        "lat": coords[1],
        "has_geometry": f.get("geometry") is not None,
    }


def _in_box(df: pd.DataFrame) -> pd.Series:
    b = INDONESIA_BBOX
    return (
        df["lat"].between(b["minlatitude"], b["maxlatitude"])
        & df["lon"].between(b["minlongitude"], b["maxlongitude"])
    ).fillna(False)


def _matches(df: pd.DataFrame, ids: set[str]) -> pd.Series:
    """Whether each event, under its id or any id it has had, is one of ``ids``."""
    return pd.Series(
        [
            i in ids or any(a in ids for a in (aka or "").split(",") if a)
            for i, aka in zip(df["id"], df["ids"], strict=True)
        ],
        index=df.index,
        dtype=bool,
    )


def _aliases(df: pd.DataFrame) -> set[str]:
    return {a for ids in df["ids"].dropna() for a in ids.split(",") if a}


def _first(df: pd.DataFrame, status: str) -> int:
    hits = df.index[df["status"] == status]
    return int(hits[0]) if len(hits) else 0


def _days(d: pd.Series) -> dict[str, float] | None:
    if d.empty:
        return None
    days = d.dt.total_seconds() / 86400
    return {k: round(float(v), 1) for k, v in days.describe()[["min", "50%", "max"]].items()}


def _silver(root: Path) -> pd.DataFrame:
    return pd.concat(pd.read_parquet(f) for f in sorted(root.glob("events/*/*/part-0.parquet")))


def _gold_ids(db: Path) -> set[str]:
    if not db.exists():
        return set()
    with duckdb.connect(str(db), read_only=True) as c:
        return {r[0] for r in c.execute("select event_id from fct_earthquakes").fetchall()}


def _iso(t: datetime) -> str:
    return t.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S")


if __name__ == "__main__":
    main()
