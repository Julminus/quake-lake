# Bronze

[Back to the README](../README.md).

Measured on one PC (Windows 11, Docker Desktop, a home connection in Indonesia) on 2026-11-20
(UTC) unless a bullet gives another date. The raw files, and how to re-run each measurement, are in
[`docs/results/`](results/README.md).

- **Backfill, 2015-01-01 to 2026-11-20:** 143 requests (one per calendar month), **26,763
  events, 19.0 MB of raw GeoJSON, 139.2 s** to a local folder. One request takes 0.95 s at the
  median and 1.19 s at p95. Writing all 143 objects takes 0.09 s of that, so the time is the
  USGS requests. The same backfill into MinIO took 141.6 s, 1.2 s of it writing, and stored
  the same 18,990,379 bytes.
- **Asking for gzip cut the backfill from 182.8 s to 139.2 s.** USGS sends a month about 7
  times smaller. Fetching 12 months 3 times each way, interleaved so a slow spell on the
  network hits both: median request 1.03 s to 0.60 s, 4.7 MB to 0.7 MB on the wire.
- **One query per month is far from USGS's 20,000-event limit.** The busiest month since 2015 was
  August 2026, with 606 events. A single query for the whole range is refused with HTTP 400
  ("… matching events exceeds search limit of 20000").
- **A query over that limit is fetched in halves (since 2026-12-14).** Checked live on
  2026-12-13 at 18:39 UTC with three requests: `/count` gave 125 events in the box changed
  since 7 December 00:00 UTC (`maxAllowed` 20,000) and 26,911 for the whole box since 2015; the daily fetch's own query
  over the whole catalogue (`updatedafter=2015-01-01`, `includedeleted=true`) was answered
  `HTTP 400` "26965 matching events exceeds search limit of 20000" (deleted events
  counted too), recorded in
  `tests/fixtures/usgs-over-limit-400.txt`. On that answer `ingest_usgs` halves the window by
  origin time (whole seconds) and asks again, until every piece fits; each piece is its own
  object, `updated_<after>_<start>_<end>.json`, stored once all have arrived. A normal day
  is unchanged: replaying the lake's four USGS objects of 12 and 13 December through the old
  and the new code gave the same single request, the same key and the same bytes.
- **The split fits the Lambda's 256 MB: 112.4 MiB at the peak today, 44% (measured offline
  on 2026-12-13 UTC, not on Lambda).** A local stand-in for USGS (the query's window and
  `updatedafter`, gzip, the 400 past 20,000) and for S3 served the whole catalogue changed at
  once: the lake's newest copy of each of its 26,903 events. The handler made one refused
  request and two of 9.2 and 9.8 MB, and its process peaked at 112.4 MiB; called three times
  in one process, as a warm Lambda is reused, at 117.5 MiB (46%). For scale: Python alone is
  11.3 MiB, with the imports and the two TLS contexts HTTPS would load 36.1, and a normal day
  51.1 (S11 measured 51.3 in AWS's image, over HTTPS, after a BMKG fetch in the same process).
  Every piece is held until all have arrived (each MB held costs about 1 MiB: twice the
  catalogue, 53,806 events in 4 pieces, peaked at 130.5 MiB), and the piece being checked is
  parsed whole, which costs most when a piece is close to 20,000 events: 1.43 times the
  catalogue (38,473 events) cut into 18,558 and 19,915 peaked at 150.1 MiB (59%; 151.4
  warm). So where the cut falls matters as much as the size: today's catalogue cut that badly
  would peak at about 142 MiB (56%), and 144 to 150 MiB (56 to 59%) in a warm process that
  had already run the split once, a margin of only 5 to 10 MiB to 60%; 60% is reached at about 1.6
  times today's catalogue changed at once and 256 MB at about 7.5 times (straight lines
  through the three sizes, which they fit exactly, so nothing tests them; the box gains about
  2,250 events a year). In a systemd scope with 256 MB's CPU
  share (`CPUQuota=14.47%`, S11's emulation) and a 256 MiB cap without swap, the call took
  1.8 s (median of 3; 2.3 s at 1.43 times, 2.7 s at twice); the network isn't in that (the
  backfill fetched about the same 19 MB in 143 requests in 139 s; the timeout is 300 s).
  Measured in WSL (Linux, Python 3.12.16 from uv, boto3 1.43.127). Not counted: Lambda's
  runtime's own bootstrap code in the process; the hourly BMKG poll, a separate invocation
  that a warm process may have run before (S11: 50.8 MiB after one, for under 10 KB); a chunked answer from USGS, which `http.client` joins (briefly about twice the
  gzipped size, about 4 MB); and fragmentation over more than three warm calls
  ([`usgs-split-s12p.json`](results/usgs-split-s12p.json),
  [`-x1.43`](results/usgs-split-s12p-x1.43.json),
  [`-x2`](results/usgs-split-s12p-x2.json)).
- **No event appears in two windows.** USGS treats both ends of a time range as inclusive, so an
  event exactly on a month boundary could be fetched twice. 26,763 events, 26,763 unique ids. The
  silver layer deduplicates on id anyway.
- **What USGS has for this box:** M3.0 to M7.8 (median M4.4), and 99.7% of the events with a
  magnitude are M4.0+ (one has none), so this is the global catalogue's view, not a local
  network's. 2,725 events of M5.0+, 204 of M6.0+, 24 of M7.0+. All are `reviewed`; 26,762 are
  earthquakes and 1 is a volcanic eruption. Bronze and silver keep the eruption; filtering is
  gold's call.
- **BMKG:** each snapshot of the three public feeds holds 31 events (the latest one, the latest
  15 of M5.0+, the latest 15 felt), about 9.3 KB.
- **The Lambda handler runs in AWS's Lambda runtime image.** In `public.ecr.aws/lambda/python:3.12`
  under its local emulator, with only `src/` mounted (what a zip deployment ships; boto3
  1.43.127 comes from the image), three cold starts: init 186 to 386 ms, and one live
  invocation each (all three BMKG feeds plus two days of USGS) 1.10 to 1.53 s. CI starts the
  same image on every push to `main` and every pull request, and invokes the handler with an
  event it must refuse, which needs no network.
- **MinIO:** with the image pulled, `docker compose up -d --wait minio` is healthy in 2.3 to
  2.4 s. The CLI's image is 1,183 MB since gold (233 MB with bronze only, 688 MB with
  silver): pyarrow alone is 170 MB, and dbt brings DuckDB (66 MB), Babel (33 MB) and more.

## USGS's late events and revisions

Measured on 2026-12-12 against the lake as fetched on 20 to 22 November, with one USGS
request (`scripts/measure_late_usgs.py`,
[`late-usgs-s12g.json`](results/late-usgs-s12g.json)):

- **USGS adds and revises events in this box weeks after they happen.** For November up to
  the 22nd, the lake had 70 events then; on 12 December USGS listed 120 for the same days.
  The 50 added and the 54 revised were all last changed 8 to 38 days after their origin
  time (median 22). One revision moved `us7000tuua` (2 November) from "125 km NNW of
  Naisano Dua, Indonesia" to "79 km NW of Pante Makasar, Timor Leste", so gold no longer
  counts it as Indonesian.
- **The daily fetch used to miss most of it.** Until 2026-12-12 it asked for the 7 days of
  origin time before each run, so it never saw a change made more than 7 days after an
  event's origin time. In the 22 days after the backfill, USGS added or revised 302 events
  in the box, **248 of them (82%) last changed more than 7 days after their origin time**:
  169 revisions and 79 events new to the lake (USGS gives no creation time, so some of
  those 79 may have had an earlier version within the 7 days), to events from June to December (93 to September's, USGS
  reviewing them two to three months on). On 2026-12-12 the DAG's own export had 20,710
  Indonesian earthquakes; the local lake, refetched from 1 November, 20,739.
- **The fix asks by update time.** The daily fetch now asks for every event USGS added,
  revised or deleted in the 7 days before the run (`updatedafter`), whatever its origin time since 2015.
  The 22 days' changes took one 1.5 s request (314 events, 223 KB), and a daily 7-day query
  would have returned at least 50 to 176 events (a lower bound: an event changed twice
  counts only at its last change) (median 114) on each of the 15 days the answer
  covers, far below USGS's 20,000-event limit. The November lake plus that one request gave
  the same events in the same versions (`updated`) as a refetch of November and December,
  for every event from November on, and newer versions of 115 older events plus 11 older
  events the refetch, which only went back to 1 November, didn't have. The local lake was
  missing those changes until 2026-12-26 ([refresh log](refresh-log.md)).

## Events USGS deletes or moves out of the box

Measured on 2026-12-12 with two USGS requests (a count, then a year of changes) and the
local lake read-only (`scripts/measure_usgs_deletions.py`,
[`usgs-deletions-s12h.json`](results/usgs-deletions-s12h.json)):

- **USGS deletes few events here, but it does.** Every event since 2015 that USGS added,
  revised or deleted in the last 365 days, in the box plus 3 degrees on each side
  (`updatedafter` with `includedeleted=true`): 4,978 events, **4 deleted**, all in the box,
  all `us` events of 2026 deleted 20 to 71 days after their origin time (May, July, August
  and September 2026), none of them listed as one of its ids by a live event in the answer
  (so not merges). None is in the local lake: its backfill of 20 November came after the
  deletions, and a query without `includedeleted` leaves deleted events out. A lake
  backfilled before a deletion needs one `quake-lake usgs --days N` reaching back to it;
  every lake here was backfilled in November.
- **A deleted event comes back whole.** It is the same GeoJSON feature with `status:
  "deleted"` and a newer `updated` (the deletion time); its geometry, magnitude and type
  stay, `place` and `magType` become null. Without a status check silver would read it as a
  live earthquake, so the daily fetch now asks for deletions and silver drops them
  ([design decisions](design-decisions.md)); `quake-lake silver` prints how many. The
  first such fetch on the local lake (16:43 UTC) returned 77 events, none deleted, and
  silver dropped 0.
- **Moves out of the box don't happen in this data.** Of the 4,974 live events, 550 lie
  in the 3-degree margin outside the box; none of them is an event the lake's silver holds
  (26,896 USGS events). So no event in the lake has been revised out of the box, to within
  3 degrees of it, in the last year, and November's 70 events had none dropped in three weeks (above). Silver doesn't
  look for them: one that moved would keep its last version in the box.

## Silver checked against USGS

"Incremental equals full" compares two builds of the same bronze, so it passed for two weeks
while the lake was short of 6 earthquakes and 108 revisions that no fetch had brought in
([refresh log](refresh-log.md)). `quake-lake reconcile` compares silver with the source. It
sends the daily fetch's own query with the look-back set to 2015, deleted events included:
one request USGS refuses as over its limit, then two halves. It writes nothing.

| It lists | Meaning |
|---|---|
| `missing` | USGS has the event, silver doesn't |
| `revised` | USGS's `updated` is newer than silver's |
| `deleted` | USGS deleted it, silver still has it |
| `gone` | silver has it, USGS's answer has it neither live nor deleted (it may have moved out of the box) |

- **Missed or only late.** A change is normal lag when USGS made it after the lake's last USGS
  fetch (the newest time in bronze's file names) and in the last 7 days, which the next daily
  fetch asks for. Lag is counted, not listed. Any older change is missed: the command lists the
  first 20, prints the `quake-lake usgs --days N && quake-lake silver --incremental` that brings
  them in, and exits 1. A `gone` event has no date, so it always counts as missed, and no
  command removes it. Gold still needs its `dbt build` after that.
- **What isn't compared:** BMKG's own events, and records silver's checks would refuse (counted).
  An event whose preferred id changed is matched through USGS's `ids`.
- **The lake on 2026-12-26 (19:25 UTC): complete.** 26,966 USGS events in silver, 26,970 at USGS,
  0 missed; 4 new events and 4 revisions were all made after the last fetch (18:15 UTC the day
  before). 3 requests, 19.1 MB of JSON before gzip, 13.6 s, 12.1 s of it waiting for USGS (a
  single run on a laptop; [`reconcile-s12ak.json`](results/reconcile-s12ak.json)).
- **The old gap, replayed: found.** The same answers against a copy of the lake without the
  37-day object of 2026-12-26 (WIB): 6 missing, 108 revised, changed between 21 November and 4
  December, and `--days 37` to close it. The 8 late ones stayed apart.
- **What it can't see:** what changed in a revision (only that `updated` is newer); a wrong value
  in silver under the right `updated`; BMKG events no poll caught; a gap in gold. It runs when
  somebody runs it: the DAG doesn't.
