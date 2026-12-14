"""Silver: every bronze object, typed, validated and deduplicated, as partitioned Parquet.

Layout under the silver root:

    events/year=2026/month=11/part-0.parquet   one file per month of origin time (UTC)
    quarantine/events.jsonl                    records that failed validation, with reasons
    state/records.parquet                      what an incremental run starts from (below)

A full run (the default) rebuilds silver from all of bronze, so it is idempotent: the same bronze
gives byte-identical files, an event revised in a later fetch replaces its older
version, an event whose newest USGS version is deleted leaves silver (bronze keeps every
version), and a BMKG event that USGS only lists later is merged on the next run.

An incremental run gives the same files without reading all of bronze. Bronze objects can
only be written under the ``ingest_date`` of the day they are fetched, so every day older
than bronze's newest is closed: the state keeps, for the closed days' objects, the newest
row of each event id (deleted ones and replaced ids included, before any merge) and their
quarantined records. An incremental run reads the state and only the objects of the open
days, then runs the same steps as a full rebuild from the deduplication on, except two: it
computes the province only for places the state hasn't one for, and rewrites only the months
whose bytes changed.
"""

from __future__ import annotations

import csv
import hashlib
import io
import itertools
import json
import math
import platform
import re
import sys
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from functools import cache
from importlib.metadata import version
from importlib.resources import files
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from numpy.lib.introspect import opt_func_info
from pandera.errors import SchemaErrors
from pandera.pandas import Check, Column, DataFrameSchema

from quake_lake.ingest import INDONESIA_BBOX
from quake_lake.storage import Storage

# Measured on 2026-11-21: the 15 BMKG events that USGS also lists were 0 to 5 s and
# 8 to 36 km from their USGS match; distinct USGS events this close are rare (6 pairs
# within 10 s and 100 km in 12 years). Time tells events apart far better than place.
MATCH_SECONDS = 10
MATCH_KM = 100
EARTH_KM = 6371.0088
# The source's clock or ours may be a little off; a time zone slip (WIB read as UTC) is 7 h.
CLOCK_SLACK = timedelta(hours=1)
# Objects read and written at a time: on S3 each one is a request, and they wait on the network.
IO_THREADS = 8

_STAMP = re.compile(r"(\d{8}T\d{6}Z)\.json$")
_DAY = re.compile(r"/ingest_date=(\d{4}-\d{2}-\d{2})/")
STATE = "state/records.parquet"
_STATE_META = b"quake_lake_state"

EVENTS = pa.schema(
    [
        ("event_id", pa.string()),
        ("source", pa.string()),
        ("time", pa.timestamp("ms", tz="UTC")),
        ("latitude", pa.float64()),
        ("longitude", pa.float64()),
        ("depth_km", pa.float64()),
        ("magnitude", pa.float64()),
        ("mag_type", pa.string()),
        ("place", pa.string()),
        ("event_type", pa.string()),
        ("updated", pa.timestamp("ms", tz="UTC")),
        ("bmkg_id", pa.string()),
        ("province_code", pa.string()),
        ("province", pa.string()),
        ("province_km", pa.float64()),
        ("offshore", pa.bool_()),
        ("bronze_key", pa.string()),
    ]
)

RECORD = DataFrameSchema(
    {
        "event_id": Column(str, Check.str_length(min_value=1)),
        "source": Column(str, Check.isin(["usgs", "bmkg"])),
        # Instrumental catalogues start around 1900; earlier is a broken timestamp.
        "time": Column("datetime64[ms, UTC]", Check.ge(pd.Timestamp("1900-01-01", tz="UTC"))),
        "latitude": Column(
            float, Check.in_range(INDONESIA_BBOX["minlatitude"], INDONESIA_BBOX["maxlatitude"])
        ),
        "longitude": Column(
            float, Check.in_range(INDONESIA_BBOX["minlongitude"], INDONESIA_BBOX["maxlongitude"])
        ),
        # USGS puts shallow volcanic events a little above sea level; the deepest
        # earthquakes are about 700 km down.
        "depth_km": Column(float, Check.in_range(-10, 800)),
        "magnitude": Column(float, Check.in_range(-2, 10), nullable=True),
        "mag_type": Column(str, nullable=True),
        "place": Column(str, nullable=True),
        "event_type": Column(str),
        "updated": Column("datetime64[ms, UTC]", nullable=True),
        "ids": Column(str, nullable=True),  # USGS: every id the event has had, ",a,b,"
        "deleted": Column(bool),  # USGS status "deleted" (only a query by update time has them)
        "fetched": Column("datetime64[ms, UTC]"),
    },
    checks=Check(
        lambda df: df["time"] <= df["fetched"] + CLOCK_SLACK,
        name="time is not after the fetch",
    ),
)


_FRAME_COLUMNS = [*RECORD.columns, "bronze_key"]
_PLACE = ["latitude", "longitude"]
_PROVINCE = ["province_code", "province", "province_km", "offshore"]


@dataclass(frozen=True)
class Result:
    objects: int  # bronze objects read this run
    records: int  # in those objects
    quarantined: int
    repeats: int  # rows dropped: a newer row had the same event id, or lists it in `ids`
    merged: int  # BMKG events merged into their USGS match
    events: int
    partitions: int
    deleted: int  # stale partitions from an earlier run
    retracted: int  # USGS events whose newest version is deleted
    listed: int = 0  # bronze objects in all
    full_because: str = ""  # an incremental run that read all of bronze: why
    unchanged: int = 0  # partitions an incremental run left alone: their bytes were the same


@dataclass(frozen=True)
class _State:
    rows: pd.DataFrame  # the newest row of each event id in the closed objects
    closed: frozenset[str]  # the closed objects: every one under a day before `open_from`
    open_from: str  # the oldest ingest_date still read on every run
    unreadable: list[dict[str, Any]]  # the closed objects' quarantine entries, as written
    invalid: list[dict[str, Any]]
    # The province columns of each place (latitude, longitude) of these rows that the run
    # writing the state put in silver (one row per place): its next run computes only others.
    provinces: pd.DataFrame


def build_silver(bronze: Storage, silver: Storage, *, incremental: bool = False) -> Result:
    """Rebuild silver from every object in bronze, or (``incremental``) from silver's state
    and the objects of bronze's open days; both write the same files."""
    keys = [
        k
        for source in ("usgs", "bmkg")
        for k in bronze.list(f"source={source}/")
        if k.endswith(".json")
    ]
    state, full_because = _load_state(silver, bronze.uri, keys) if incremental else (None, "")
    todo = keys if state is None else [k for k in keys if k not in state.closed]
    rows: list[dict[str, Any]] = []
    raw: list[Any] = []
    unreadable: list[dict[str, Any]] = []
    invalid: list[dict[str, Any]] = []
    records = 0
    with ThreadPoolExecutor(IO_THREADS) as pool:
        bodies = list(pool.map(bronze.get, todo))
    for key, body in zip(todo, bodies, strict=True):
        try:
            fetched, parse, items = _open(key, body)
        except _UNREADABLE as e:
            error = f"unreadable object: {e}"
            unreadable.append({"bronze_key": key, "errors": [error], "record": None})
            continue
        for item in items:
            records += 1
            try:
                row = parse(item)
            except _UNREADABLE as e:
                error = f"unreadable record: {type(e).__name__}: {e}"
                unreadable.append({"bronze_key": key, "errors": [error], "record": item})
            else:
                rows.append({**row, "fetched": fetched, "bronze_key": key})
                raw.append(item)

    df = _frame(rows)
    # A deleted row only needs its id and `updated`: checking the rest could quarantine it
    # and leave the live version standing.
    failed = _validate(df[~df["deleted"]])
    for i in sorted(failed):
        invalid.append(
            {"bronze_key": df.at[i, "bronze_key"], "errors": failed[i], "record": raw[i]}
        )
    df = df.drop(index=list(failed))
    new_rows = df
    if state is not None:
        # Keys are read as listed (USGS's sorted, then BMKG's), so the closed objects'
        # entries go back in that order; a stable sort keeps each object's own order.
        unreadable = sorted([*state.unreadable, *unreadable], key=_listed_order)
        invalid = sorted([*state.invalid, *invalid], key=_listed_order)
        df = pd.concat([state.rows, df], ignore_index=True)
    bad = unreadable + invalid
    if df.empty:
        # A mistyped URI, or a bronze of error pages, would otherwise delete all of silver.
        # shortcut: only an all-invalid bronze is refused; one that lost most of its objects
        # still rebuilds a smaller silver. A floor (say, last run's event count) if that bites.
        why = f"; the first problem: {bad[0]['errors'][0]:.200}" if bad else ""
        raise ValueError(
            f"no valid record under {bronze.uri} (objects read: {len(todo):,}, records: {records:,}"
            f"{why}); silver is left as it was"
        )

    before = len(df)
    df = _newest(df)
    # USGS sometimes gives an event a new preferred id; the newer row still lists the old
    # one in `ids`. Rows are sorted oldest first, so a lower position is an older version.
    position = {eid: n for n, eid in enumerate(df["event_id"])}
    replaced = {
        alias
        for n, (eid, ids) in enumerate(zip(df["event_id"], df["ids"], strict=True))
        if isinstance(ids, str)
        for alias in ids.split(",")
        if alias and alias != eid and position.get(alias, n) < n
    }
    df = df[~df["event_id"].isin(replaced)]
    repeats = before - len(df)
    # Dropped, not flagged: gold mirrors silver (fct_earthquakes deletes the ids silver no
    # longer has), so a retracted event leaves the marts too. Before the BMKG merge, so a
    # BMKG event matched to it stands on its own.
    retracted = int(df["deleted"].sum())
    df = df[~df["deleted"]]
    if df.empty:
        raise ValueError(
            f"no live event under {bronze.uri} ({retracted} deleted, {len(bad)} quarantined);"
            " silver is left as it was"
        )
    df, merged = _merge_sources(df)
    df = df.sort_values(["time", "event_id"], ignore_index=True)
    df["province_code"], df["province"], df["province_km"], df["offshore"] = _provinces(
        df, None if state is None else state.provinces
    )

    # One conversion to Arrow; rows are sorted by time, so each month is one slice of it.
    table = pa.Table.from_pandas(df[EVENTS.names], schema=EVENTS, preserve_index=False)
    parts, start = {}, 0
    for m, run in itertools.groupby(df["time"].dt.strftime("year=%Y/month=%m")):
        n = sum(1 for _ in run)
        parts[f"events/{m}/part-0.parquet"] = _parquet(table.slice(start, n))
        start += n
    listed = silver.list("events/")
    same: set[str] = set()
    with ThreadPoolExecutor(IO_THREADS) as pool:
        if state is not None:
            # Only the months whose bytes changed. Compared with the files themselves (a GET
            # each, cheaper than a PUT), not with digests kept in the state: a run that failed
            # after its writes would leave those digests describing older files.
            there = [k for k in parts if k in listed]
            same = {
                k
                for k, old in zip(there, pool.map(silver.get, there), strict=True)
                if old == parts[k]
            }
        writes = {k: v for k, v in parts.items() if k not in same}
        list(pool.map(silver.put, writes, writes.values()))
        stale = [k for k in listed if k.endswith(".parquet") and k not in parts]
        list(pool.map(silver.delete, stale))
    silver.put("quarantine/events.jsonl", "".join(json.dumps(b) + "\n" for b in bad).encode())

    # Written last: a run that fails before this leaves the old state, and the next run
    # reads the objects it covers again.
    open_from = max(
        [d for k in keys if (d := _day(k))] + ([state.open_from] if state else []), default=""
    )
    closed = frozenset(k for k in keys if "" < _day(k) < open_from)
    closing = new_rows[new_rows["bronze_key"].isin(closed)]
    _save_state(
        silver,
        bronze.uri,
        _State(
            rows=_newest(closing if state is None else pd.concat([state.rows, closing])),
            closed=closed,
            open_from=open_from,
            unreadable=[e for e in unreadable if e["bronze_key"] in closed],
            invalid=[e for e in invalid if e["bronze_key"] in closed],
            provinces=df[[*_PLACE, *_PROVINCE]].drop_duplicates(_PLACE),
        ),
    )
    return Result(
        objects=len(todo),
        records=records,
        quarantined=len(bad),
        repeats=repeats,
        merged=merged,
        events=len(df),
        partitions=len(parts),
        deleted=len(stale),
        retracted=retracted,
        listed=len(keys),
        full_because=full_because,
        unchanged=len(same),
    )


def _newest(df: pd.DataFrame) -> pd.DataFrame:
    """The newest row of each event id: USGS's own `updated`, then the latest fetch.

    A sort on several columns is stable in pandas, so with all three equal (rows of one
    object) the later row wins. That makes it associative: the newest of the newest of two
    groups of objects is the newest of all, which is what lets the state keep one row per id.
    """
    df = df.sort_values(["updated", "fetched", "bronze_key"], na_position="first")
    return df.drop_duplicates("event_id", keep="last")


def _day(key: str) -> str:
    """The key's ingest_date, or "" (never closed: read on every incremental run)."""
    m = _DAY.search(key)
    return m.group(1) if m else ""


def _listed_order(entry: dict[str, Any]) -> tuple[bool, str]:
    key = entry["bronze_key"]
    return not key.startswith("source=usgs/"), key


@cache
def _fingerprint() -> str:
    """What the state's rows depend on: this module's code, the box, the libraries' versions."""
    h = hashlib.sha256(Path(__file__).read_bytes())
    # Python's too: quarantine entries quote its error messages, which change between versions.
    libraries = (pd.__version__, pa.__version__, np.__version__, version("pandera"))
    h.update(repr((INDONESIA_BBOX, sys.version_info[:2], libraries)).encode())
    # The state keeps computed provinces: the polygons, and what sin, cos and arccos give here.
    for name in ("provinces.json", "provinces.csv"):
        h.update((files("quake_lake") / name).read_bytes())
    h.update(repr(_math_code()).encode())
    return h.hexdigest()


def _math_code() -> tuple[Any, ...]:
    """What decides the last bit of the province step's sin, cos and arccos on this machine.

    Their outputs over fixed grids, whatever runs them (numpy's SIMD code, or the C library,
    which a Windows update can replace without changing any version string): contiguous
    float64 as in the step, an odd length so a vector loop's tail runs too, sin and cos over
    every radian the box holds, arccos over [-1, 1] and densely near 1 (near points). shortcut:
    a library change that moves no bit on these grids isn't seen; a full rebuild settles it.
    numpy's dispatch table is added as it comes (experimental API, so its shape isn't assumed).
    """
    n = (1 << 16) + 3
    x = np.linspace(-np.pi, np.pi, n)
    c = np.concatenate([np.linspace(-1.0, 1.0, n), np.linspace(0.999, 1.0, n)])
    outputs = hashlib.sha256(np.sin(x).tobytes() + np.cos(x).tobytes() + np.arccos(c).tobytes())
    try:
        dispatch = repr(opt_func_info(func_name="^(sin|cos|arccos)$"))
    except Exception as e:  # a missing or changed table must not stop silver building
        dispatch = type(e).__name__
    return sys.platform, platform.machine(), outputs.hexdigest(), dispatch


def _closed_digest(closed: frozenset[str]) -> str:
    # A digest, not the list: the list would be most of the state (twice: pyarrow copies
    # the metadata into its own schema field), and the keys are in bronze's listing anyway.
    return hashlib.sha256("\n".join(sorted(closed)).encode()).hexdigest()


def _save_state(silver: Storage, bronze_uri: str, state: _State) -> None:
    meta = {
        "fingerprint": _fingerprint(),
        "bronze": bronze_uri,
        "open_from": state.open_from,
        "closed": _closed_digest(state.closed),
        "unreadable": state.unreadable,
        "invalid": state.invalid,
    }
    # Each row with its place's province, when silver holds that place (a left merge keeps
    # the rows' order; `provinces` has one row per place).
    rows = state.rows[_FRAME_COLUMNS].merge(state.provinces, on=_PLACE, how="left")
    table = pa.Table.from_pandas(rows, preserve_index=False)
    # One object, so the rows and what they cover can't be written apart.
    table = table.replace_schema_metadata(
        {**(table.schema.metadata or {}), _STATE_META: json.dumps(meta).encode()}
    )
    silver.put(STATE, _parquet(table))


def _load_state(silver: Storage, bronze_uri: str, keys: list[str]) -> tuple[_State | None, str]:
    """Silver's state, or None and why a full rebuild is needed instead."""
    if STATE not in silver.list("state/"):
        return None, "no state yet"
    body = silver.get(STATE)  # a storage error is an error, not a reason to rebuild
    try:
        table = pq.read_table(io.BytesIO(body))
        meta = json.loads(table.schema.metadata[_STATE_META])
        if meta["fingerprint"] != _fingerprint():
            return None, "the code or a library changed since the state was written"
        if meta["bronze"] != bronze_uri:
            return None, f"the state was built from another bronze ({meta['bronze']!s:.200})"
        open_from, digest = meta["open_from"], meta["closed"]
        unreadable, invalid = meta["unreadable"], meta["invalid"]
        if not (
            isinstance(open_from, str)
            and isinstance(digest, str)
            and isinstance(unreadable, list)
            and isinstance(invalid, list)
        ):
            raise TypeError("a field of the state's metadata has the wrong type")
        rows = _typed(table.to_pandas())
        known = rows["province_code"].notna()
        provinces = rows.loc[known, [*_PLACE, *_PROVINCE]].drop_duplicates(_PLACE)
        rows = rows[_FRAME_COLUMNS]
    # OSError: pyarrow's "Couldn't deserialize thrift" for a footer over its size limit.
    # shortcut: the closed days' quarantine entries live in that footer and only grow; a
    # bronze that quarantined ~1,000 records a day for a year would pass the 100 MB limit
    # and every run would then rebuild in full. Move them into a column if that bites.
    except (pa.ArrowException, OSError, KeyError, TypeError, ValueError) as e:
        return None, f"the state is unreadable ({type(e).__name__}: {e!s:.200})"
    # A closed day gained or lost an object (a fetch that ran across midnight UTC, a
    # restore): the state no longer matches bronze. shortcut: an object rewritten in place
    # under a closed day (same key, new body) is not seen; a full rebuild reads it.
    closed = frozenset(k for k in keys if "" < _day(k) < open_from)
    if _closed_digest(closed) != digest:
        return None, f"bronze's objects before ingest_date={open_from} changed"
    return _State(rows, closed, open_from, unreadable, invalid, provinces), ""


# Overflow: a time or number too large for a datetime or a float; recursion: deep nesting.
_UNREADABLE = (
    ValueError,
    TypeError,
    AttributeError,
    KeyError,
    IndexError,
    OverflowError,
    RecursionError,
)


def _open(key: str, body: bytes) -> tuple[datetime, Callable[[Any], dict[str, Any]], list[Any]]:
    """The fetch time (from the key), the record parser and the records of one object."""
    stamp = _STAMP.search(key)
    if stamp is None:
        raise ValueError("the key has no fetch time (…_YYYYMMDDTHHMMSSZ.json)")
    fetched = datetime.strptime(stamp.group(1), "%Y%m%dT%H%M%SZ").replace(tzinfo=UTC)
    # NaN, Infinity and 1e400 become _NotFinite: every field refuses them, and quarantine
    # (which writes them back as strings) stays strict JSON.
    doc = json.loads(body, parse_constant=_NotFinite, parse_float=_float_or_text)
    if key.startswith("source=usgs/"):
        items = doc["features"]
        if not isinstance(items, list):
            raise TypeError("features is not a list")
        return fetched, _usgs, items
    gempa = doc["Infogempa"]["gempa"]
    if not isinstance(gempa, dict | list):
        raise TypeError(f"Infogempa.gempa is not an object or a list: {gempa!r:.80}")
    return fetched, _bmkg, [gempa] if isinstance(gempa, dict) else gempa


def _usgs(f: dict[str, Any]) -> dict[str, Any]:
    p = f["properties"]
    if p.get("status") == "deleted":  # silver drops it; its other fields may be anything
        return {
            "event_id": _text(f["id"]),
            "source": "usgs",
            "updated": _epoch_ms(p.get("updated")),
            "ids": _text(p.get("ids")),
            "deleted": True,
        }
    lon, lat, depth = f["geometry"]["coordinates"][:3]
    return {
        "event_id": _text(f["id"]),
        "source": "usgs",
        "time": _epoch_ms(p["time"]),
        "latitude": _number(lat),
        "longitude": _number(lon),
        "depth_km": _number(depth),
        "magnitude": _number(p.get("mag")),
        "mag_type": _text(p.get("magType")),
        "place": _text(p.get("place")),
        "event_type": _text(p.get("type")),
        "updated": _epoch_ms(p.get("updated")),
        "ids": _text(p.get("ids")),
        "deleted": False,
    }


def _bmkg(r: dict[str, Any]) -> dict[str, Any]:
    time = datetime.fromisoformat(r["DateTime"])
    if time.tzinfo is None:
        raise ValueError(f"DateTime {r['DateTime']!r} has no time zone")
    time = time.astimezone(UTC)
    lat, lon = r["Coordinates"].split(",")
    return {
        # BMKG gives no id; its feeds name an event by its origin time.
        "event_id": f"bmkg-{time:%Y%m%dT%H%M%SZ}",
        "source": "bmkg",
        "time": time,
        "latitude": _finite(lat),
        "longitude": _finite(lon),
        "depth_km": _finite(r["Kedalaman"].lower().removesuffix("km")),
        "magnitude": _finite(r["Magnitude"]),
        "mag_type": None,  # the feeds don't say which magnitude
        "place": _text(r.get("Wilayah")),
        "event_type": "earthquake",
        "updated": None,
        "ids": None,
        "deleted": False,
    }


def _number(x: Any) -> float | None:
    if x is None:
        return None
    if isinstance(x, bool) or not isinstance(x, int | float):
        raise TypeError(f"expected a number, got {x!r:.80}")
    return _finite(x)


class _NotFinite(str):
    """NaN, Infinity or 1e400 as written in the JSON; neither a number nor a string here."""

    def __repr__(self) -> str:
        return str.__str__(self)


def _float_or_text(text: str) -> float | str:
    f = float(text)
    return f if math.isfinite(f) else _NotFinite(text)


def _finite(x: str | float) -> float:
    """``float(x)``, refusing NaN and infinity (``1e400`` in JSON, ``"nan"`` in BMKG's strings)."""
    f = float(x)
    if not math.isfinite(f):
        raise ValueError(f"not a finite number: {x!r:.80}")
    return f


def _text(x: Any) -> str | None:
    if x is None:
        return None
    if isinstance(x, str) and not isinstance(x, _NotFinite):
        # A lone surrogate ("\ud800" in the JSON) has no UTF-8: Parquet can't hold it, and
        # unchecked it crashed the whole build. UnicodeEncodeError is a ValueError.
        x.encode()
        return x
    raise TypeError(f"expected a string, got {x!r:.80}")


def _epoch_ms(x: Any) -> datetime | None:
    ms = _number(x)
    return None if ms is None else datetime(1970, 1, 1, tzinfo=UTC) + timedelta(milliseconds=ms)


def _frame(rows: list[dict[str, Any]]) -> pd.DataFrame:
    return _typed(pd.DataFrame.from_records(rows, columns=_FRAME_COLUMNS))


def _typed(df: pd.DataFrame) -> pd.DataFrame:
    for col in ("time", "updated", "fetched"):
        df[col] = pd.to_datetime(df[col], utc=True).astype("datetime64[ms, UTC]")
    for col in ("latitude", "longitude", "depth_km", "magnitude"):
        df[col] = df[col].astype("float64")
    for col in ("event_id", "source", "mag_type", "place", "event_type", "ids", "bronze_key"):
        df[col] = df[col].astype("str")
    df["deleted"] = df["deleted"].astype(bool)
    return df


def _validate(df: pd.DataFrame) -> dict[int, list[str]]:
    """Row index -> what is wrong with it."""
    try:
        RECORD.validate(df, lazy=True)
    except SchemaErrors as e:
        cases = e.failure_cases
    else:
        return {}
    if cases["index"].isna().any():
        # A failure that isn't tied to a row (a wrong dtype) is a bug in _frame, not bad data.
        raise RuntimeError(f"silver schema failed as a whole:\n{cases.to_string()}")
    failed: dict[int, list[str]] = {}
    for _, c in cases.iterrows():
        what = f"{c['column']}: {c['check']}" if c["schema_context"] == "Column" else c["check"]
        if c["schema_context"] == "Column" and c["check"] != "not_nullable":
            what += f" (got {c['failure_case']!r})"
        reasons = failed.setdefault(int(c["index"]), [])
        if what not in reasons:
            reasons.append(what)
    return failed


def _merge_sources(df: pd.DataFrame) -> tuple[pd.DataFrame, int]:
    """Fold each BMKG event into the USGS event it matches; ``bmkg_id`` keeps the link."""
    usgs = df[df["source"] == "usgs"].sort_values("time")
    bmkg = df[df["source"] == "bmkg"]
    t = usgs["time"].astype("int64").to_numpy()  # ms since the epoch
    pairs = []
    for b, bid, bt, blat, blon in zip(
        bmkg.index,
        bmkg["event_id"],
        bmkg["time"].astype("int64"),
        bmkg["latitude"],
        bmkg["longitude"],
        strict=True,
    ):
        lo, hi = np.searchsorted(t, [bt - MATCH_SECONDS * 1000, bt + MATCH_SECONDS * 1000 + 1])
        near = usgs.iloc[lo:hi]
        km = _km(blat, blon, near["latitude"].to_numpy(), near["longitude"].to_numpy())
        for u, uid, ut, d in zip(near.index, near["event_id"], t[lo:hi], km, strict=True):
            if d <= MATCH_KM:
                pairs.append((abs(int(ut) - int(bt)), float(d), bid, uid, b, u))
    # Closest in time first, each event matched at most once: in a swarm, two BMKG
    # events can't both claim the same USGS event. Exact ties go by event id, not row
    # position, so an incremental run (other positions) matches the same pairs.
    df = df.assign(bmkg_id=df["event_id"].where(df["source"] == "bmkg"))
    taken_b, taken_u = set(), set()
    for *_, b, u in sorted(pairs):
        if b not in taken_b and u not in taken_u:
            taken_b.add(b)
            taken_u.add(u)
            df.at[u, "bmkg_id"] = df.at[b, "event_id"]
    return df.drop(index=list(taken_b)), len(taken_b)


def _km(lat: float, lon: float, lats: np.ndarray, lons: np.ndarray) -> np.ndarray:
    """Great-circle distance from one point to many, in km."""
    p1, p2 = np.radians(lat), np.radians(lats)
    dlon = np.radians(lons - lon)
    h = np.sin((p2 - p1) / 2) ** 2 + np.cos(p1) * np.cos(p2) * np.sin(dlon / 2) ** 2
    km: np.ndarray = 2 * EARTH_KM * np.arcsin(np.sqrt(h))
    return km


@cache
def _province_shapes() -> tuple[
    np.ndarray, np.ndarray, list[tuple[int, np.ndarray]], np.ndarray, np.ndarray
]:
    """Codes, names, every ring as (province, closed n x 2 lon/lat), its vertices and theirs."""
    with (files("quake_lake") / "provinces.csv").open(encoding="utf-8") as f:
        name_of = {r["province_code"]: r["province"] for r in csv.DictReader(f)}
    shapes = json.loads((files("quake_lake") / "provinces.json").read_bytes())["provinces"]
    codes = np.array(sorted(shapes))
    rings = [
        (p, np.array(flat).reshape(-1, 2)) for p, code in enumerate(codes) for flat in shapes[code]
    ]
    owner = np.concatenate([np.full(len(r), p) for p, r in rings])
    xy = np.concatenate([r for _, r in rings])
    return (
        codes,
        np.array([name_of[c] for c in codes]),
        rings,
        _unit(xy[:, 1], xy[:, 0]),
        owner,
    )


def _provinces(df: pd.DataFrame, known: pd.DataFrame | None) -> list[np.ndarray]:
    """Each row's province columns: its place's from ``known`` (the state's), else computed.
    The same as computing all only because ``_province`` gives a point the same answer in any
    batch, and the fingerprint ties the state to the polygons and numpy's sin/cos code."""
    todo = np.ones(len(df), dtype=bool)
    if known is not None:
        hit = df[_PLACE].merge(known, on=_PLACE, how="left")
        todo = hit["province_code"].isna().to_numpy()
    new = _province(df["latitude"].to_numpy()[todo], df["longitude"].to_numpy()[todo])
    columns = []
    for col, values in zip(_PROVINCE, new, strict=True):
        a = np.empty(len(df), dtype=values.dtype)  # the dtypes a full rebuild gives
        a[todo] = values
        if not todo.all():
            a[~todo] = hit.loc[~todo, col].to_numpy()
        columns.append(a)
    return columns


def _province(lats: np.ndarray, lons: np.ndarray) -> tuple[Any, Any, Any, Any]:
    """The province polygon each point is in; outside all, the nearest one.

    Returns codes, names, km to the province (0 inside it) and whether the point is
    outside every polygon (at sea, or on another country's land). Point in polygon is the
    even-odd rule over each province's rings (holes included); the distance outside is
    to the nearest boundary vertex, which the bundled file keeps at most 0.05 degrees
    (5.5 km) apart, so it overstates the distance to the coast by at most about 2.8 km.
    A point exactly on a border shared by two provinces can fall in neither (offshore, 0 km).
    """
    codes, names, rings, vertices, owner = _province_shapes()
    inside = np.zeros((len(lats), len(codes)), dtype=bool)
    for p, ring in rings:
        (x0, y0), (x1, y1) = ring.min(axis=0), ring.max(axis=0)
        near = np.flatnonzero((lons >= x0) & (lons <= x1) & (lats >= y0) & (lats <= y1))
        if near.size == 0:
            continue
        ax, ay, bx, by = ring[:-1, 0], ring[:-1, 1], ring[1:, 0], ring[1:, 1]
        px, py = lons[near, None], lats[near, None]
        spans = (ay > py) != (by > py)  # the edge crosses the point's latitude
        with np.errstate(divide="ignore", invalid="ignore"):  # flat edges never span
            cross = spans & (px < ax + (py - ay) * (bx - ax) / (by - ay))
        inside[near, p] ^= cross.sum(axis=1) % 2 == 1
    best = inside.argmax(axis=1)
    km = np.zeros(len(lats))
    out = np.flatnonzero(~inside.any(axis=1))
    events = _unit(lats[out], lons[out])
    for i in range(0, len(out), 64):  # 64 x 30,000 vertices per step, about 15 MB
        e = events[i : i + 64]
        # BLAS (the matrix product) may round a row differently by which rows share the call,
        # so its dots only shortlist: the best vertex, and for a row with a rival within 1e-12
        # (a dot of two unit 3-vectors is off by under 1e-15; a vertex two provinces share is
        # an exact tie) every vertex that close. Those are recomputed one product at a time,
        # which rounds the same for a row in any batch; the largest wins, the first on ties.
        # So a point's answer doesn't depend on its batch: --incremental reuses it.
        dots = np.matmul(e, vertices.T)
        rows, j = np.arange(len(e)), dots.argmax(axis=1)
        m = dots[rows, j]
        dots[rows, j] = -np.inf
        tied = np.flatnonzero(dots.max(axis=1) >= m - 1e-12)
        dots[rows, j] = m
        rt, ct = np.nonzero(dots[tied] >= m[tied, None] - 1e-12)
        alone = np.setdiff1d(rows, tied)
        r, c = np.concatenate([alone, tied[rt]]), np.concatenate([j[alone], ct])
        exact = e[r, 0] * vertices[c, 0] + e[r, 1] * vertices[c, 1] + e[r, 2] * vertices[c, 2]
        order = np.lexsort((c, -exact, r))
        top = order[np.r_[True, r[order][1:] != r[order][:-1]]]  # each row's first, in order
        best[out[i : i + 64]] = owner[c[top]]
        km[out[i : i + 64]] = EARTH_KM * np.arccos(np.clip(exact[top], -1.0, 1.0))
    offshore = np.zeros(len(lats), dtype=bool)
    offshore[out] = True
    return codes[best], names[best], km.round(1), offshore


def _unit(lats: np.ndarray, lons: np.ndarray) -> np.ndarray:
    lat, lon = np.radians(lats), np.radians(lons)
    return np.column_stack([np.cos(lat) * np.cos(lon), np.cos(lat) * np.sin(lon), np.sin(lat)])


def _parquet(table: pa.Table) -> bytes:
    buf = io.BytesIO()
    pq.write_table(table, buf)
    return buf.getvalue()
