"""Reconcile: silver's USGS events against USGS's own catalogue. Reads both, writes nothing.

An incremental and a full silver build agree on whatever bronze holds, so neither notices a
change that no fetch brought in. This asks USGS for every event the daily fetch could ever
have returned (same box, origin time since HISTORY_START, deleted ones too) and compares.
"""

from __future__ import annotations

import io
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

import pyarrow.parquet as pq

from quake_lake.fetch import Fetch, fetch
from quake_lake.handler import DEFAULT_DAYS
from quake_lake.ingest import (
    HISTORY_START,
    USGS_URL,
    USGS_URL_ENV,
    _stamp,
    _usgs_events,
    _usgs_pieces,
    source_url,
)
from quake_lake.silver import _STAMP, _UNREADABLE, _frame, _open, _validate
from quake_lake.storage import Storage

_COLUMNS = ["event_id", "source", "time", "magnitude", "place", "updated"]


@dataclass(frozen=True)
class Difference:
    kind: str  # "missing", "revised", "deleted" (by USGS), or "gone" (from USGS's answer)
    event_id: str
    time: datetime
    magnitude: float | None
    place: str | None
    changed: datetime | None  # USGS's `updated`; None when gone: USGS doesn't say when


@dataclass(frozen=True)
class Report:
    usgs_events: int  # live ones that silver's checks accept
    lake_events: int  # silver's USGS events
    last_fetch: datetime
    missed: list[Difference]  # the gap
    newer: list[Difference]  # normal lag: the next daily fetch brings them
    refused: int  # records silver would quarantine, so not compared

    def days(self, now: datetime) -> int | None:
        """The ``quake-lake usgs --days`` that reaches every missed change, a day to spare."""
        changed = [d.changed for d in self.missed if d.changed]
        if not changed:
            return None
        return min((now - min(changed)).days + 2, (now - HISTORY_START).days)  # the CLI's limit


def reconcile(
    bronze: Storage,
    silver: Storage,
    *,
    now: datetime,
    fetch: Fetch = fetch,
) -> Report:
    """A difference is lag when USGS made it after the lake's last USGS fetch and within the
    DEFAULT_DAYS the next daily fetch looks back; any older one is missed."""
    stamps = [m.group(1) for k in bronze.list("source=usgs/") if (m := _STAMP.search(k))]
    if not stamps:
        raise ValueError(f"no USGS object under {bronze.uri}: run quake-lake usgs first")
    last = datetime.strptime(max(stamps), "%Y%m%dT%H%M%SZ").replace(tzinfo=UTC)
    lake = _lake(silver)
    live, deleted, refused = _catalogue(now, fetch, source_url(USGS_URL_ENV, USGS_URL))

    # USGS may have given an event another preferred id since: `ids` lists every one it had.
    held = [(row, [i for i in _ids(row) if i in lake]) for row in live]
    # Silver folds an event into the one that lists its id.
    folded = {i for row, ids in held if ids for i in _ids(row)}
    found = []
    for row, ids in held:
        if not ids and row["event_id"] not in folded:
            found.append(_difference("missing", row, _changed(row)))
        elif ids and _changed(row) > max(_changed(lake[i]) for i in ids):
            found.append(_difference("revised", row, _changed(row)))
    for eid, row in lake.items():
        if eid in deleted:  # the lake's row, since USGS blanks a deleted event's place
            found.append(_difference("deleted", row, deleted[eid]))
        elif eid not in folded and eid not in refused:
            found.append(_difference("gone", row, None))

    lag_from = max(last, now - timedelta(days=DEFAULT_DAYS))
    newer = [d for d in found if d.changed and d.changed > lag_from]
    return Report(
        usgs_events=len(live),
        lake_events=len(lake),
        last_fetch=last,
        # Revisions last: usually the most, and an event silver has wrong matters less than one
        # it lacks.
        missed=sorted((d for d in found if d not in newer), key=lambda d: d.kind == "revised"),
        newer=newer,
        refused=len(refused),
    )


def _lake(silver: Storage) -> dict[str, dict[str, Any]]:
    keys = [k for k in silver.list("events/") if k.endswith(".parquet")]
    if not keys:
        raise ValueError(f"no events under {silver.uri}: run quake-lake silver first")
    rows = [
        row
        for k in keys
        for row in pq.read_table(io.BytesIO(silver.get(k)), columns=_COLUMNS).to_pylist()
    ]
    # BMKG's own events are not USGS's to confirm; one folded into a USGS event is that row.
    return {row["event_id"]: row for row in rows if row["source"] == "usgs"}


def _catalogue(
    now: datetime, fetch: Fetch, base: str
) -> tuple[list[dict[str, Any]], dict[str, datetime], list[Any]]:
    """USGS's live events, when it deleted the others, and the ids of the records silver
    would refuse.

    The daily fetch's own query, reaching back to the start: over USGS's 20,000-event limit,
    so one refused request and then (in 2026) two halves."""
    rows: list[dict[str, Any]] = []
    refused: list[Any] = []
    for _, end, body in _usgs_pieces(HISTORY_START, now, HISTORY_START, fetch, base):
        _usgs_events(body)  # refuses an answer that isn't the feed
        key = f"source=usgs/{_stamp(end)}.json"
        fetched, parse, items = _open(key, body)
        for item in items:
            try:
                rows.append({**parse(item), "fetched": fetched, "bronze_key": key})
            except _UNREADABLE:
                refused.append(item.get("id") if isinstance(item, dict) else None)
    # An event exactly on a cut is in both halves.
    rows = list({row["event_id"]: row for row in rows}.values())
    live = [row for row in rows if not row["deleted"]]
    bad = _validate(_frame(live))
    refused += [live[i]["event_id"] for i in bad]
    return (
        [row for i, row in enumerate(live) if i not in bad],
        {row["event_id"]: _changed(row) for row in rows if row["deleted"]},
        refused,
    )


def _changed(row: dict[str, Any]) -> datetime:
    changed: datetime | None = row["updated"]
    return changed or HISTORY_START  # silver allows an event without one: older than any other


def _ids(row: dict[str, Any]) -> set[str]:
    return {row["event_id"], *(row["ids"] or "").split(",")} - {""}


def _difference(kind: str, row: dict[str, Any], changed: datetime | None) -> Difference:
    return Difference(kind, row["event_id"], row["time"], row["magnitude"], row["place"], changed)
