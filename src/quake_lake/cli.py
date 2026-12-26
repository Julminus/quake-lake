"""quake-lake: fetch Indonesian earthquake data into bronze, build silver from it, and check
silver against USGS."""

from __future__ import annotations

import argparse
import os
import shlex
import sys
import tempfile
import time
from collections import Counter
from collections.abc import Callable, Sequence
from datetime import UTC, datetime, timedelta
from functools import partial
from pathlib import Path

from botocore.exceptions import BotoCoreError, ClientError

from quake_lake.fetch import FetchError
from quake_lake.handler import DEFAULT_DAYS, MAX_DAYS
from quake_lake.ingest import (
    BMKG_FEEDS,
    BMKG_URL,
    BMKG_URL_ENV,
    HISTORY_START,
    USGS_URL,
    USGS_URL_ENV,
    IngestError,
    Written,
    ingest_bmkg,
    ingest_usgs,
    month_windows,
    source_url,
)
from quake_lake.storage import Storage, open_storage

DEFAULT_BRONZE = "lake/bronze"
DEFAULT_SILVER = "lake/silver"
DEFAULT_GOLD = "lake/gold.duckdb"
DEFAULT_GOLD_PARQUET = "lake/gold_parquet"


SHOWN = 20  # differences `reconcile` lists before it only counts them

ERRORS = (FetchError, IngestError, ValueError, OSError, BotoCoreError, ClientError)


def main(argv: Sequence[str] | None = None) -> int:
    parser = _parser()
    args = parser.parse_args(argv)
    now = datetime.now(UTC).replace(microsecond=0)
    started = time.perf_counter()
    if args.command == "silver":
        return _silver(args, started)
    if args.command == "reconcile":
        return _reconcile(args, now, started)
    if args.command == "export-gold":
        return _export_gold(args, started)
    try:
        storage = open_storage(args.bronze)
        steps = _steps(args, storage, now)
    except ERRORS as e:  # e.g. a bad URI, or boto3 finding no such AWS profile
        print(f"error: {e}", file=sys.stderr)
        return 1

    objects = events = size = 0
    failed = False
    # One request at a time, printed as it lands, so a failure part-way still
    # shows what reached bronze.
    for step in steps:
        try:
            for w in step():
                print(f"{w.key}  {_count(w.events, 'event')}  {w.size:,} bytes", flush=True)
                objects, events, size = objects + 1, events + w.events, size + w.size
        except ERRORS as e:
            print(f"error: {e}", file=sys.stderr, flush=True)
            failed = True
            # A backfill stops (re-running it is cheap); BMKG goes on to the next
            # feed, because a feed that isn't snapshotted now may be gone later.
            if args.command == "usgs":
                break
    seconds = time.perf_counter() - started
    print(f"wrote {_count(objects, 'object')} to {storage.uri}: ", end="")
    print(f"{_count(events, 'event')}, {size:,} bytes in {seconds:.1f} s")
    return 1 if failed else 0


def _steps(
    args: argparse.Namespace, storage: Storage, now: datetime
) -> list[Callable[[], list[Written]]]:
    # The address is checked once, here: a bad one is one error, not one per feed or month.
    if args.command == "bmkg":
        base = source_url(BMKG_URL_ENV, BMKG_URL)
        return [partial(ingest_bmkg, storage, now=now, feeds=[f], base=base) for f in BMKG_FEEDS]
    base = source_url(USGS_URL_ENV, USGS_URL)
    # A window that ends in the future would be named as if it were complete.
    until = min(args.until or now, now)
    if args.since is None:
        # Every event USGS added, revised or deleted in the --days before --until, whatever its
        # origin time: an origin-time window would miss the events USGS adds or revises late.
        if until <= HISTORY_START:
            raise ValueError(f"--until ({until.isoformat()}) must be after {HISTORY_START.date()}")
        changed = until - timedelta(days=args.days)
        if changed < HISTORY_START:  # the whole catalogue: a backfill, --since's job
            raise ValueError(
                f"--days {args.days} reaches before {HISTORY_START.date()}: use --since"
            )
        window = (HISTORY_START, until)
        return [partial(ingest_usgs, storage, [window], now=now, updated_after=changed, base=base)]
    if args.since > now:
        raise ValueError(f"--since ({args.since.isoformat()}) is in the future")
    windows = month_windows(args.since, until)
    if not windows:
        raise ValueError(
            f"--since ({args.since.isoformat()}) must be before --until ({until.isoformat()})"
        )
    return [partial(ingest_usgs, storage, [w], now=now, base=base) for w in windows]


def _silver(args: argparse.Namespace, started: float) -> int:
    from quake_lake.silver import build_silver  # pandas and pyarrow: only this command needs them

    try:
        silver = open_storage(args.silver)
        r = build_silver(open_storage(args.bronze), silver, incremental=args.incremental)
    except ERRORS as e:
        print(f"error: {e}", file=sys.stderr)
        return 1
    seconds = time.perf_counter() - started
    stale = f", deleted {_count(r.deleted, 'stale partition')}" if r.deleted else ""
    if r.unchanged:
        stale = f" ({r.unchanged:,} of them unchanged, not rewritten){stale}"
    if args.incremental:
        how = f"full rebuild: {r.full_because}" if r.full_because else "the rest from the state"
        print(f"read {r.objects:,} of {_count(r.listed, 'bronze object')} ({how})")
    print(f"read {_count(r.objects, 'bronze object')}, {_count(r.records, 'record')}")
    print(f"quarantined {_count(r.quarantined, 'record')} (quarantine/events.jsonl)")
    print(f"dropped {_count(r.repeats, 'repeat')} of an event id")
    print(f"dropped {_count(r.retracted, 'event')} USGS deleted")
    print(f"merged {_count(r.merged, 'BMKG event')} into the USGS event it matches")
    print(
        f"wrote {_count(r.events, 'event')} in {_count(r.partitions, 'monthly partition')} "
        f"to {silver.uri}{stale} in {seconds:.1f} s"
    )
    return 0


def _reconcile(args: argparse.Namespace, now: datetime, started: float) -> int:
    from quake_lake.reconcile import reconcile  # pandas and pyarrow, as for silver

    try:
        r = reconcile(open_storage(args.bronze), open_storage(args.silver), now=now)
    except ERRORS as e:
        print(f"error: {e}", file=sys.stderr)
        return 1
    print(f"compared silver's {r.lake_events:,} USGS events with the {r.usgs_events:,} USGS has")
    if r.refused:
        print(f"not compared: {_count(r.refused, 'USGS record')} that silver's checks refuse")
    print(
        f"{_count(len(r.newer), 'change')} USGS made since the last fetch "
        f"({r.last_fetch:%Y-%m-%d %H:%M} UTC): normal, the next daily fetch brings them"
    )
    for d in r.missed[:SHOWN]:
        changed = f"changed {d.changed:%Y-%m-%d %H:%M}" if d.changed else "not in its answer"
        print(
            f"  {d.kind}  {d.event_id}  {d.time:%Y-%m-%d %H:%M}  M{d.magnitude}  {d.place}", end=""
        )
        print(f"  ({changed})")
    if len(r.missed) > SHOWN:
        print(f"  ... and {len(r.missed) - SHOWN:,} more")
    kinds = Counter(d.kind for d in r.missed)
    seconds = time.perf_counter() - started
    if not r.missed:
        print(f"complete: silver has every change up to then, checked in {seconds:.1f} s")
        return 0
    print(f"INCOMPLETE: {', '.join(f'{n:,} {k}' for k, n in kinds.items())}, in {seconds:.1f} s")
    if days := r.days(now):
        bronze, silver = shlex.quote(args.bronze), shlex.quote(args.silver)
        print(
            f"to close it: quake-lake usgs --days {days} --bronze {bronze} && "
            f"quake-lake silver --incremental --bronze {bronze} --silver {silver}"
        )
    if kinds["gone"]:
        print("no command removes a gone event: USGS may have moved it out of the box")
    return 1


def _export_gold(args: argparse.Namespace, started: float) -> int:
    import duckdb  # only this command needs it

    from quake_lake.export import export_gold

    try:
        storage = open_storage(args.out)  # a folder or s3://...; refuses "" and other schemes
        if "://" not in args.out:
            done = export_gold(Path(args.gold), Path(args.out))
            for x in done:
                print(f"{x.path.as_posix()}  {_count(x.rows, 'row')}")
        else:
            # The cleanup can't fail an export whose marts are all on S3 (Windows: a scanner
            # may hold a file for a moment).
            with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
                done = export_gold(Path(args.gold), Path(tmp))
                # One PUT per mart: S3 replaces an object whole, so no temp name is needed.
                # A folder per mart, since an Athena table reads every file under its
                # location (infra/modules/catalog). Printed as each lands: if one fails,
                # it and the rest on S3 are the last build's.
                # shortcut: one put_object of the whole file, capped at 5 GB; use
                # upload_file's multipart if a mart ever nears that (fct is 2.3 MB).
                for x in done:
                    key = f"{x.table}/part-0.parquet"
                    storage.put(key, x.path.read_bytes())
                    print(f"{storage.uri}{key}  {_count(x.rows, 'row')}", flush=True)
    except (*ERRORS, duckdb.Error) as e:
        print(f"error: {e}", file=sys.stderr)
        return 1
    print(f"wrote {_count(len(done), 'mart')} in {time.perf_counter() - started:.1f} s")
    return 0


def _count(n: int, noun: str) -> str:
    return f"{n:,} {noun}" if n == 1 else f"{n:,} {noun}s"


def _parser() -> argparse.ArgumentParser:
    bronze = argparse.ArgumentParser(add_help=False)
    bronze.add_argument(
        "--bronze",
        default=os.environ.get("BRONZE_URI", DEFAULT_BRONZE),
        help="bronze root: a local folder or s3://bucket/prefix "
        "(default: $BRONZE_URI, else %(default)s)",
    )
    parser = argparse.ArgumentParser(prog="quake-lake", description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)

    usgs = sub.add_parser(
        "usgs",
        parents=[bronze],
        help="fetch USGS events in the Indonesia box",
        description="Without --since: one query (halved by origin time while it matches over "
        "USGS's 20,000-event limit) for every event (origin time since "
        f"{HISTORY_START.date()}) USGS added, revised or deleted since --days days before "
        "--until (and up to now: USGS has no end for update time). "
        "With --since: a backfill by origin time, one query per calendar month.",
    )
    when = usgs.add_mutually_exclusive_group()
    when.add_argument(
        "--days",
        type=_days,
        default=DEFAULT_DAYS,
        help="events added, revised or deleted in this many days (default: 7)",
    )
    when.add_argument("--since", type=_utc_time, help="backfill start, e.g. 2015-01-01 (UTC)")
    usgs.add_argument("--until", type=_utc_time, help="end of either (default: now)")

    sub.add_parser("bmkg", parents=[bronze], help="snapshot BMKG's three latest-quake feeds")

    silver_root = argparse.ArgumentParser(add_help=False)
    silver_root.add_argument(
        "--silver",
        default=os.environ.get("SILVER_URI", DEFAULT_SILVER),
        help="silver root (default: $SILVER_URI, else %(default)s)",
    )
    silver = sub.add_parser(
        "silver",
        parents=[bronze, silver_root],
        help="rebuild the silver layer (typed Parquet) from all of bronze",
        description="Reads every bronze object, validates and deduplicates the events, and "
        "rewrites events/year=/month=/part-0.parquet, quarantine/events.jsonl and "
        "state/records.parquet.",
    )
    silver.add_argument(
        "--incremental",
        action="store_true",
        help="read only the bronze objects of the last run's newest ingest_date and later, "
        "and the state every run writes (state/records.parquet); the same files as a full "
        "rebuild, which it falls back to when the state is missing, from other code or "
        "another bronze, or no longer matches bronze; the counts printed are this run's",
    )
    sub.add_parser(
        "reconcile",
        parents=[bronze, silver_root],
        help="compare silver with USGS's whole catalogue; writes nothing",
        description="Asks USGS for every event in the box since "
        f"{HISTORY_START.date()} (about 3 requests) and lists those silver is missing, holds in "
        "an older version, or still holds though USGS deleted or dropped them. Changes made "
        f"since the last fetch, and within the {DEFAULT_DAYS} days the next daily one looks "
        "back, are counted apart. Exits 0 when nothing else differs, 1 when something does.",
    )
    export = sub.add_parser(
        "export-gold",
        help="write gold's marts as Parquet, one file per mart",
        description="Reads the DuckDB file dbt builds (read-only) and writes <mart>.parquet "
        "for every mart, each renamed into place when complete (on S3, one PutObject each).",
    )
    export.add_argument(
        "--gold",
        default=os.environ.get("GOLD_DB", DEFAULT_GOLD),
        help="gold DuckDB file (default: $GOLD_DB, else %(default)s)",
    )
    export.add_argument(
        "--out",
        default=DEFAULT_GOLD_PARQUET,
        help="a folder or s3://bucket/prefix (default: %(default)s)",
    )
    return parser


def _days(text: str) -> int:
    if not text.isdigit() or not 1 <= int(text) <= MAX_DAYS:
        raise argparse.ArgumentTypeError(
            f"expected a whole number of days from 1 to {MAX_DAYS}, got {text!r}"
        )
    return int(text)


def _utc_time(text: str) -> datetime:
    """An ISO date or time; one without a timezone is read as UTC."""
    try:
        t = datetime.fromisoformat(text)
    except ValueError:
        raise argparse.ArgumentTypeError(
            f"expected an ISO date like 2015-01-01, got {text!r}"
        ) from None
    return t.replace(tzinfo=UTC) if t.tzinfo is None else t.astimezone(UTC)
