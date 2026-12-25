# quake-lake

A medallion data lake of earthquakes in and around Indonesia since 2015: raw feeds in
**bronze** (S3, MinIO or a local folder) → one typed, deduplicated Parquet table in
**silver** → **gold** marts modelled with dbt and DuckDB → a Streamlit dashboard, scheduled
once a day by an Airflow DAG. The feeds are USGS's catalogue for a box around Indonesia
(M3.0 to M7.8 so far, mostly M4+) and BMKG's latest-events feeds, polled on each run.
Everything runs on one machine: `docker compose up` starts MinIO and Airflow and runs the
pipeline; without Docker, bronze and silver go to a folder and gold to a DuckDB file.

**Not done yet** ([What's next](#whats-next)): Airflow's scheduler has made the daily run
at its due time (on two nights, on a stack kept up for the test), but no stack has yet been
left running it day to day; and the AWS deployment in
[`infra/`](infra/) (S3, a scheduled Lambda, Glue and Athena) is Terraform that plans and
passes its offline tests but has not been applied to an AWS account.

Claude Code wrote the code, the tests and this README
([How this was built](#how-this-was-built)).

[![CI](https://github.com/Julminus/quake-lake/actions/workflows/ci.yml/badge.svg)](https://github.com/Julminus/quake-lake/actions/workflows/ci.yml)
![Python 3.11 | 3.12 | 3.13](https://img.shields.io/badge/python-3.11%20%7C%203.12%20%7C%203.13-blue)
[![License: MIT](https://img.shields.io/badge/license-MIT-green)](LICENSE)

![The quake-lake dashboard on the lake of 14 December 2026: 20,745 Indonesian earthquakes since 2015, 2,188 of M5 and up, 150 of M6 and up, the largest M7.8; a map of the earthquakes, a province leaderboard led by Maluku Utara, earthquakes per month and a magnitude histogram](docs/img/dashboard.png)

<sub>The dashboard (`make dashboard`) on the local lake as
[refreshed on 2026-12-14](#the-local-lake-refreshed-the-daily-way-2026-12-14) (newest event
11:06 UTC that day), captured on 2026-12-15 with headless Chrome by
`scripts/screenshot_dashboard.py`.</sub>

| At a glance | | Source |
|---|---|---|
| Empty folder to tested gold, whole history (2026-11-26) | **150.3 s**: 26,837 raw records → 26,816 events → 26,815 earthquakes (20,654 Indonesian; the screenshot is the later lake of 14 December) | [End to end](#end-to-end-from-an-empty-folder) |
| Data quality on that run | 13 typed fields and 8 value checks on every record, **0 quarantined**; 43 of 43 dbt tests passed | [End to end](#end-to-end-from-an-empty-folder) |
| A manual run of the daily DAG (2026-11-24, the older fetch), rebuilding silver and gold from all of bronze | **11.9 s**. Then, after 9 runs, Airflow's incrementally built gold matched a one-shot local rebuild row for row (26,798 earthquakes); the check caught a float-ordering bug | [Airflow](#airflow) |
| Tests | 432 offline tests (414 run on Windows, the other 18 in CI) at 100% branch coverage of the Python package | [Tests](#tests) |

## Results

Bronze (ingestion), silver (typed Parquet, validation, deduplication across sources,
provinces), gold (dbt models, tests and an incremental fact table), the dashboard and the
Airflow DAG that runs the pipeline daily are built and measured. Measured on this PC
(Windows 11, Docker Desktop, a home connection in Indonesia): the whole pipeline end to end
on 2026-11-26, and each layer on the day it was built, 2026-11-20 (bronze), 2026-11-21
(silver), 2026-11-22 (gold), 2026-11-24 (Airflow) and 2026-11-25 (Terraform), all UTC. So
the layers' counts are a few days older than the end-to-end run's. Where each number comes
from, and how to re-run it, is in [`docs/results/`](docs/results/README.md).

### End to end, from an empty folder

The quickstart's commands with the whole history (`--since 2015-01-01`) and `dbt source
freshness`, each timed as a separate process, then the dashboard on the gold they built
(`scripts/measure_pipeline.py`, starting 18:46 UTC on 2026-11-26):

| Step | Command | Time | In → out |
|---|---|---|---|
| Bronze | `quake-lake bmkg` | 0.5 s | 3 BMKG feeds → 3 objects, 31 records |
| Bronze | `quake-lake usgs --since 2015-01-01` | 143.1 s | 143 monthly requests → 143 objects, 26,806 events, 19.0 MB |
| Silver | `quake-lake silver` | 1.1 s | 146 objects, 26,837 records → 26,816 events in 143 Parquet files, 3.1 MB |
| Gold | `dbt build` | 4.0 s | 26,815 earthquakes (20,654 Indonesian), 38 provinces, 4,348 days, 122 province and magnitude rows |
| Freshness | `dbt source freshness` | 1.7 s | the newest event is recent: pass |
| **All** | | **150.3 s** | |

Each time includes the command's start-up; `dbt build`'s also includes a first parse of the
project.

- **21 of the 26,837 records (0.08%) are not events of their own.** 4 are repeats (BMKG's
  three feeds share events) and 17 are BMKG events folded into the USGS event they match. A
  fresh backfill has few repeats; a bronze that has been running for a while has more:
  silver's own measurement below, with a 30-day USGS look-back on top of the backfill,
  dropped 116 repeats and merged 15 of 26,913 records. Gold then drops the one volcanic
  eruption (26,816 events, 26,815 earthquakes).
- **The data-quality checks, all passed.** Each of the 146 bronze objects had the shape of
  its feed before it was written. pandera typed 13 fields of each of the 26,837 records and
  applied 8 value checks (a non-empty id, a known source, a time from 1900 to an hour after
  the fetch, coordinates inside the box, a depth from -10 to 800 km, a magnitude from -2 to
  10 or none) before deduplication: 0 quarantined. `dbt build` ran 41 data tests and 2
  unit tests between its 7 models and 2 seeds: 43 passed. `dbt source freshness` passed.
- **The dashboard:** its query returns all 26,815 earthquakes in 0.04 s. Rendered headless
  with Streamlit's `AppTest`, the page takes 0.25 to 0.27 s with the rows in Streamlit's
  cache and 0.28 to 0.29 s when it reads gold again (0.72 s the first time in a process,
  mostly warm-up); the map's points are 5.6 MB of JSON as pydeck sends them, indented. With
  the default filters it shows
  20,654 Indonesian earthquakes since 2015, 2,173 of M5 and up, 150 of M6 and up, the
  largest M7.8, and
  Maluku (3,945), Maluku Utara (3,618) and Sulawesi Utara (2,061) at the top of the
  provinces. The screenshot above is the later lake of 2026-12-14: more events, and silver's
  province polygons (since 2026-12-13, [Silver](#silver)) put Maluku Utara (4,230), Maluku (3,949)
  and Nusa Tenggara Timur (1,610) first.

Each refresh of the local lake since 2026-12-14 has its own counts and checks in the [refresh log](#refresh-log), after the tests.

### Bronze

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
  ([`usgs-split-s12p.json`](docs/results/usgs-split-s12p.json),
  [`-x1.43`](docs/results/usgs-split-s12p-x1.43.json),
  [`-x2`](docs/results/usgs-split-s12p-x2.json)).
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

### USGS's late events and revisions

Measured on 2026-12-12 against the lake as fetched on 20 to 22 November, with one USGS
request (`scripts/measure_late_usgs.py`,
[`late-usgs-s12g.json`](docs/results/late-usgs-s12g.json)):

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
  events the refetch, which only went back to 1 November, didn't have.

### Events USGS deletes or moves out of the box

Measured on 2026-12-12 with two USGS requests (a count, then a year of changes) and the
local lake read-only (`scripts/measure_usgs_deletions.py`,
[`usgs-deletions-s12h.json`](docs/results/usgs-deletions-s12h.json)):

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
  ([below](#design-decisions-and-trade-offs)); `quake-lake silver` prints how many. The
  first such fetch on the local lake (16:43 UTC) returned 77 events, none deleted, and
  silver dropped 0.
- **Moves out of the box don't happen in this data.** Of the 4,974 live events, 550 lie
  in the 3-degree margin outside the box; none of them is an event the lake's silver holds
  (26,896 USGS events). So no event in the lake has been revised out of the box, to within
  3 degrees of it, in the last year, and November's 70 events had none dropped in three weeks (above). Silver doesn't
  look for them: one that moved would keep its last version in the box.

### Silver

Built from the local bronze: the full USGS backfill (143 objects), a 30-day USGS look-back
fetched a day later, and one BMKG snapshot. 147 objects, 26,913 records.

- **26,782 events in 143 monthly Parquet files, 3.1 MB** (the 147 JSON objects are 19.1 MB),
  rebuilt in 0.5 to 0.7 s (three runs; 1.0 to 1.2 s from the CLI, with imports). Rebuilding over the previous output gives **byte-identical files** (with
  the same library versions: the Parquet files record pandas' and pyarrow's).
- **116 repeats of an event dropped.** 113 USGS ids were in both the backfill and the
  look-back, and USGS had revised 5 of them in between (the newer version is kept); none had
  been renamed. BMKG's 31 records hold 28 events: the latest was in all three feeds, another
  in two.
- **15 BMKG events folded into the USGS event they match.** BMKG's 28 events split cleanly:
  the 15 matched (BMKG M5.1 to 7.2) were 0 to 5.0 s and 8 to 36 km from their USGS match
  (median 17 km), and each had only one USGS event within 300 s at any distance. The 13
  unmatched (BMKG M2.0 to M4.6) have no USGS event within 413 s; they're below the size USGS
  lists consistently here. **BMKG's magnitude was the same or higher for all 15**, by up to
  0.5 (median +0.3), so silver keeps USGS's values and links BMKG's id rather than mixing
  the two.
- **The merge tolerance, 10 s and 100 km, rarely fits two distinct events:** in 12 years of
  USGS data, 6 pairs of different events were that close.
- **0 of 26,913 real records failed validation.** The tests cover 31 kinds of bad record and
  8 kinds of unreadable object; each lands in `quarantine/events.jsonl` with its raw record.
- **Provinces: polygons since 2026-12-13, measured before and after on the same 26,920
  events.** Until then, silver gave each event the province of the nearest of 522 regency
  reference points, which agreed with OCHA's 34-province boundaries for 93.5% of events
  (S8: 98.1% on land, 92.7% at sea, 87.5% at sea 100 to 200 km from a reference point).
  Now the province is the polygon that holds the epicentre, else the nearest one
  ([design decisions](#design-decisions-and-trade-offs)). **1,863 events (6.9%) changed province, 1,710 of
  them Indonesian**; 1,696 of the 1,863 are outside every polygon. The commonest move is
  Sulawesi Utara to Maluku Utara (621 events, the northern Molucca Sea), then Bengkulu to
  Sumatera Barat (147, at sea south of the Mentawai Islands). Against OCHA's ADM1, the
  reference S8 used, agreement went from 93.5% to 99.8%, but that is close to circular: the
  new polygons are OCHA's own regencies, so it measures the simplification and the offshore
  rule. The independent check is OpenStreetMap's ADM1 (2017, drawn independently, also 34
  provinces) **on land: 98.0% to 99.6% of the 4,115 events inside an OSM province**. At sea
  it went from 93.5% to 98.9% (89.1% to 98.0% at sea 100 to 200 km from a reference point),
  but there the "truth" is the nearest OSM province and the new rule is the nearest of our
  provinces, so that mostly shows two nearest-province rules agree, not that either is
  right. All events: 94.2% to 99.0%
  ([`province-polygons-s12i.json`](docs/results/province-polygons-s12i.json), `vs_osm_adm1`).
  4,119 events are inside a province and 22,801 outside all of them, a median 43 km from the
  nearest province's boundary vertex (95% within 189 km). The step takes 1.2 to 1.6 s of the silver
  build (two runs; the nearest point took 0.02 s).
- **The USGS box is not Indonesia.** For 22.9% of the USGS events, USGS's nearest town is in
  another country (3,712 in the Philippines, 2,160 in Timor-Leste, 180 in Papua New Guinea,
  43 in Palau). Silver still gives each its nearest Indonesian province, with `province_km`,
  so gold can decide what counts: 3,666 of Sulawesi Utara's 5,734 events have a USGS place
  in the Philippines (S8, nearest reference point; with polygons Sulawesi Utara has 5,229 of
  26,920, 2026-12-13).
- **`--incremental` writes the same bytes as a full rebuild, and paid off as bronze grew,
  not on that day's lake** (2026-12-13, before the next point's change,
  [`incremental-silver-s12m.json`](docs/results/incremental-silver-s12m.json); a model job
  ran on the same PC throughout, so single times vary up to 2x: 7 runs of each, alternated,
  medians; the speed-up is the median of each pair's ratio). On a
  copy of the local lake (157 objects, 19.3 MB, 26,920 events) a full rebuild gave silver
  byte-identical to `lake/silver` and an incremental run byte-identical to the full one
  (DuckDB `EXCEPT ALL` both ways: 0 rows). Incremental read 6 objects and the 1.6 MB state
  instead of 19.3 MB, but took 1.4 s against 1.7 s: the province step over all 26,920
  events (1.1 to 1.4 s in profiles) and the 144 partition writes are in both. To see growth,
  the AWS schedules were simulated on top (the three BMKG feeds every hour and the daily
  USGS fetch by update time, copies of the newest real ones, so no new events: this
  measures reading and listing, not a growing silver), then one more day added and built
  both ways:

  | Bronze | Objects | Full rebuild | Incremental (reads) | Speed-up | Same files |
  |---|---|---|---|---|---|
  | + 30 days | 2,347 (27.7 MB) | 2.4 s | 2.2 s (146 objects + 1.6 MB state) | 1.1x | yes |
  | + 90 days | 6,727 (44.3 MB) | 3.3 s | 2.4 s (146 + 1.6 MB state) | 1.4x | yes |
  | + 365 days | 26,802 (120.8 MB) | 5.8 s | 2.4 s (146 + 1.6 MB state) | 2.7x | yes |

  The first run of this measurement found the local folder listing, not the reading, was
  the slowest part at a year: `LocalStorage.list` walked the whole lake with pathlib for
  each source, 1.4 s a call (cProfile, not in the JSON); it now walks only the prefix's folder (full 8.9 s and
  incremental 4.8 s at + 365 days before,
  [`…-before-list-fix.json`](docs/results/incremental-silver-s12m-before-list-fix.json),
  whose state still listed the closed keys).
  On S3 (not measured here: no S3 run) the difference is requests and transfer, and from
  outside AWS 26,802 GETs on 8 threads would take far longer than a local read: a daily run at + 365 days GETs 147
  objects (2.1 MB) instead of 26,802 (120.8 MB), which is most of the $0.34 a month the
  cost estimate gives month 12's rebuild requests; listing all of bronze (28 LIST pages of up to
  1,000 keys) and the 146 PUTs stay. The state is 1.6 MB, the newest row of each id; it
  grows with the events, not the objects (the first version also listed every closed key,
  6.1 MB at a year, and pyarrow stored that list twice; it now keeps a digest). Peak memory of the measuring process: 1.5 GB (the full
  rebuild at + 365 days, 326,930 records).
- **Since 2026-12-14 an incremental run computes provinces only for new places and rewrites
  only the months that changed: 0.28 s instead of 1.28 s on the 13 December lake** (S12q,
  [`incremental-silver-s12q.json`](docs/results/incremental-silver-s12q.json), before:
  [`…-s12q-before.json`](docs/results/incremental-silver-s12q-before.json), both with the same
  script on the same 161-object copy of the lake, 7 alternated pairs each, medians, the
  model job running alongside as before; the script now puts silver back as it was before
  each incremental run, so every one does the same writes). Today it reads the 4 objects of
  the open day, computes the province of 18 of 26,925 events and writes none of the 144
  months (nothing changed); a full rebuild took 1.56 s (1.62 s before: the batch-independent
  search costs nothing measurable) and gave the same bytes as the old code's `lake/silver`.
  On the simulated growth, where the new day changes 5 months:

  | Bronze | Full rebuild | Incremental before | Incremental now | Speed-up now | Same files |
  |---|---|---|---|---|---|
  | + 30 days (2,351 objects) | 2.3 s | 1.3 s | 0.39 s | 5.8x | yes |
  | + 90 days (6,731) | 3.2 s | 1.2 s | 0.41 s | 7.9x | yes |
  | + 365 days (26,806) | 6.0 s | 1.6 s | 0.57 s | 11.8x | yes |

  The full rebuilds took 2.1, 2.5 and 6.8 s in the "before" run, so the + 90 days one came out
  27% slower this time with the same province cost on the real lake; with the model job
  running, single sizes vary that much (S12m's figures for the same sizes were 2.4, 3.3 and
  5.8 s). On S3 a daily run now PUTs only the changed months (5 here instead of 144) and
  GETs the existing 144 to compare (GETs cost a twelfth of PUTs; not measured on S3).

### Gold

Built with dbt from the silver above (26,782 events).

- **A full `dbt build` runs 8 models, 2 seeds, 51 data tests and 2 unit tests in about
  1.1 s** (1.11 to 1.23 s on 2026-12-11, after the local-day mart was added; before it, 7
  models and 41 tests took 0.92 to 0.98 s, 2.6 s when dbt had to parse the project from
  scratch, and `make gold`, with dbt's start-up, 2.7 s on a repeat run and about 5 s on the
  first). All 63 pass. Since 2026-12-13 there are 52 data tests (`offshore` is not null), and
  all 64 pass on the local lake.
- **20,638 of the 26,781 earthquakes count as Indonesian (77%).** USGS places the other
  6,143 in another country: 3,722 in the Philippines, 2,167 in Timor-Leste, 180 in Papua New
  Guinea, 48 in Palau, 23 in Malaysia, 2 near India's Nicobar Islands and 1 in Australia. The
  1,193 that USGS names only by a sea or region (1,017 "Banda Sea", 114 "Molucca Sea") and
  the 13 that only BMKG lists count as Indonesian. Sulawesi Utara keeps 2,056 of the 5,734
  events silver gave it (1,533 of 5,229 with polygons, 2026-12-13).
- **The rule's limit, measured:** USGS names the nearest town on its own list, which can be
  far away. 287 events it places in the Philippines, 134 in Timor-Leste and 28 in Papua New
  Guinea are within 50 km of an Indonesian regency reference point (S9), such as one "214 km S of
  Sarangani, Philippines" that is 10 km from a Sulawesi Utara point. Some of those are
  Indonesian; the ones near the Timor-Leste border may not be. Polygons of territory would
  settle it (see the design decisions).
- **`in_indonesia` against the province polygons, measured, rule unchanged (2026-12-13).**
  `scripts/measure_in_indonesia.py` reads gold read-only and scores today's rule (20,740 of
  26,919) against polygon rules
  ([`in-indonesia-s12j.json`](docs/results/in-indonesia-s12j.json)): inside a province
  4,118 (agree 37.2%, Cohen's kappa 0.09); inside or offshore within 12 nmi (22.2 km, the
  territorial sea's width, measured to a boundary vertex of the simplified polygons, so up
  to about 2.8 km short of 12 nmi from the coast) 10,405 (51.7%, 0.14); within 50 km 17,055 (65.9%, 0.20);
  within 100 km 22,627 (76.2%, **0.25, the closest match**); within 200 nmi (370.4 km)
  26,857 (77.0%, 0.005: it calls almost everything Indonesian, and calling everything
  Indonesian agrees 77.05% for free). No polygon rule reproduces the place-text rule; they
  answer different questions. Today's rule counts the open Indian Ocean ("southwest of
  Sumatra, Indonesia", 622 km from Sumatera Barat, M7.8) and leaves out 147 events inside
  Indonesian provinces whose USGS place is in another country, such as "47 km NW of Maubara,
  Timor Leste" (inside Nusa Tenggara Timur's polygon, by its coordinates on Alor) and
  "207 km SE of Sarangani, Philippines" (inside Sulawesi Utara's, the Talaud Islands), and
  water 1.3 km from Maluku's islands ("125 km NNE of Lospalos, Timor Leste", M7.3).
  Distance rules err the other way: within 200 nmi takes in 3,727 Philippine-placed events,
  such as an M7.8 "25 km SW of Kablalan, Philippines" 169 km from Indonesia. What the
  polygons can't tell: they cover Indonesia only, so an event outside them is at sea or on
  another country's land (Timor-Leste, Sabah, Papua New Guinea, Mindanao) and the data
  can't say which; 720 offshore events within 22.2 km have a Timor-Leste place and 27 a
  Papua New Guinea one, while Malaysia hardly matters (23 events in all). Nor can a distance
  from the coast see Indonesia's archipelagic baselines (the Banda Sea is Indonesian water
  however far from land) or the median lines with its neighbours; that needs maritime
  boundaries. **The rule is left as it was until the owner chooses one.**
- **Where they are:** Maluku 3,943, Maluku Utara 3,616, Sulawesi Utara 2,056, Nusa Tenggara
  Timur 1,596 and Papua 1,100 lead the 36 provinces with any; by region, Maluku has 7,559 and
  Kalimantan 42. With polygons (2026-12-13, 20,740 Indonesian earthquakes): Maluku Utara
  4,230, Maluku 3,948, Nusa Tenggara Timur 1,610, Sulawesi Utara 1,533 and Papua 1,160 lead
  37 provinces (Kepulauan Riau gets its first). 68% are shallow (under 70 km) and 708 are deep (300 km or more).
- **A median of 4 Indonesian earthquakes a day** (UTC) over the 4,343 days since 2015, and 87
  days with none. The busiest, 2 April 2026 (UTC), had 135: 132 of them in the northern
  Molucca Sea, which USGS places near Bitung or Ternate, in the hours after an M7.4 there
  at 22:48 UTC on 1 April (07:48 on the 2nd in Maluku Utara's time, WIT). UTC days put the
  M7.4 on the day before. The nearest reference points split the 132 between Sulawesi
  Utara (69) and Maluku Utara (63). Of the day's 135 Indonesian earthquakes in the gold of
  2026-12-13, they put 70 in Sulawesi Utara and 63 in Maluku Utara; the polygons put 130 in
  Maluku Utara and 3 in Sulawesi Utara.
- **The incremental fact table, on a real next fetch.** After a BMKG snapshot and a 7-day
  USGS look-back on 2026-11-22, `fct_earthquakes` rewrote **6 of its 26,786 rows** (5 new
  events, 1 that USGS had revised) and the result was **identical to a full refresh** (no
  event left silver in that fetch; the tests cover that case). At this size it saves
  nothing: both take about 0.1 s, because both read and hash all of silver.
- **Source freshness:** silver's newest event was 33.3 hours old (pass). dbt warns after 4
  days and errors after 7: the longest gap between two events since 2015 was 49.7 hours,
  and a daily fetch can add a day to that.

### Airflow

From empty volumes, with the images built (`scripts/measure_airflow.py`; measured before the
dashboard joined the stack on 2026-12-12, so without its container):

- **`docker compose up -d --wait` takes 19.6 s**, and the DAG's four runs from 21 to 24
  November (three of them catch-up) were all done **61.1 s after it started**. A run takes
  7.0 to 9.9 s (in the first, `latest_only` and `usgs` took 2.0 to 2.6 s longer than in the
  others); `bmkg` and `freshness` were skipped in the three older runs and ran in the
  latest, as designed.
- **Airflow's own backfill** of the 3 days before the start date (`POST /api/v2/backfills`,
  what `airflow backfill create` does; measured with the origin-time fetch used before
  2026-12-12): three runs of 6.7 to 7.1 s, each fetching the 7 days of origin time
  before its date (11 to 18, 12 to 19 and 13 to 20 November, as Airflow rendered the
  command), with `bmkg` and `freshness` skipped.
- **A daily run over the whole history: 11.9 s.** With the local bronze (the S7 backfill
  and later fetches, 151 objects) copied into MinIO, the next run (BMKG and 7 days of USGS by origin time)
  rebuilt silver from all of bronze in 2.1 s and built and tested gold in 3.3 s. After the
  measurement, MinIO's bronze held 171 objects and 27,286 records: 26,799 events.
- **The gold Airflow built equals a local build, row for row.** Rebuilding silver and gold
  outside Docker from a copy of MinIO's bronze gives the same four marts (26,798
  earthquakes, 38 provinces, 4,345 days, 124 province and magnitude rows), with 0 rows in
  one and not the other. The Airflow fact table had been built incrementally over 9 runs,
  the local one in one go. This check caught a bug: a mean depth of exactly 27.35 came out
  27.3 in one build and 27.4 in the other, because a sum of floats depends on the row order,
  which differs between the two; gold now averages exact decimals.
- **Retries:** with MinIO stopped as a run started, `bmkg` and `usgs` both needed a second
  try. MinIO was started again once one of them was waiting for its retry, and after the
  2-minute retry delay both succeeded. The run succeeded in 141.5 s.
- **The deadline alert fires:** with the DAG's deadline edited to 1 s for one run (the
  committed value is 1 hour), the callback logged the miss 3 s after the deadline
  ([`deadline-s10.log`](docs/results/deadline-s10.log), 2026-11-23).
- **The alerts reach a webhook** (2026-12-12 UTC, a separate compose project on fresh
  volumes): with the deadline edited to 30 s, silver pointed at a bucket that doesn't exist
  and `QUAKE_LAKE_ALERT_WEBHOOK` set to a small HTTP server in the compose network, a manual
  run made exactly two POSTs: the deadline 1 s after it passed, and silver's failure on its
  third try (none for the two that were retried), with the try number and the link to its
  log. The webhook's path appeared in no container or task log
  ([`alerts-s12l.log`](docs/results/alerts-s12l.log)). **Again on Airflow 3.4.1**
  (2026-12-14 UTC, same method): exactly two POSTs, the deadline's 0.20 s after it passed
  and silver's failure 8 ms after its third try logged its failure, as `application/json`
  with `{"text": ...}` and texts of the same form; nothing for the two retried tries, and
  the path in none of the Airflow, Postgres or MinIO container logs or task logs. 3.4 stores the callback's arguments
  with a marker for decoding them on the worker, but the context the callback gets still
  has the fields the message reads (the deadline time as a datetime, which prints as
  before), so the code needed no change; a test now pins that context and the text
  ([`alerts-s12u.log`](docs/results/alerts-s12u.log)).
- **Memory:** 1,294 MiB with the stack idle (scheduler 741, API server 267, DAG
  processor 155, MinIO 71, Postgres 60); during the whole-history run the scheduler peaked
  at 1,199 MiB and MinIO at 253 (`docker stats`, sampled in a loop). Docker's VM here has
  9.7 GiB.
- **The Airflow image is 2.19 GB** (`docker images`; slim Airflow alone is 1.11 GB). It was
  3.18 GB before uv's download cache was kept out of it.

![Airflow's view of the quake_lake DAG: nine runs (three backfill, four scheduled, two manual), bmkg and freshness skipped in the six older ones, and the run that waited for its retries](docs/img/airflow-dag.png)

<sub>The Airflow UI after the measurement, captured with headless Chrome; times are WIB (UTC+7).</sub>

### Airflow on its schedule (2026-12-16)

Two runs the scheduler created by itself on Airflow 3.4.1, 19:33 to 19:37 UTC on this PC,
each on a fresh compose project with the live BMKG and USGS feeds
([`airflow-scheduled-s12z.json`](docs/results/airflow-scheduled-s12z.json),
`scripts/measure_scheduled.py`). The DAG started paused (an override sets
`dags_are_paused_at_creation`; the start date is that day) and was unpaused through the REST
API; nothing was triggered by hand. The alert webhook pointed at the test stub's `/alert`.
Each ran once: this shows the scheduler creates and runs the due run by itself on this stack
(a catch-up run at the unpause); a run firing at its own 00:00 UTC, or on later days, was not
observed here (one at 00:00 UTC by the scheduler's clock was observed on 2026-12-19:
[Airflow at its due time](#airflow-at-its-due-time-2026-12-19); and one on true UTC on
2026-12-20: [on true UTC](#airflow-at-its-due-time-on-true-utc-2026-12-20)).

| Task | Plain run: try, seconds | MinIO stopped at the start: tries, seconds |
|---|---|---|
| `latest_only` | 1, 2.36 | 1, 2.41 |
| `usgs` | 1, 3.43 | try 1 failed after 10.36, try 2 1.45 |
| `bmkg` | 1, 0.77 | try 1 failed after 21.72, try 2 0.78 |
| `silver` | 1, 0.95 | 1, 0.91 |
| `gold` (`dbt build`) | 1, 4.19 | 1, 4.33 |
| `export_gold`, `freshness` | 1, 0.28 and 1.78 | 1, 0.30 and 1.89 |
| The run, start to end | 13.1 s (16.7 s from the unpause) | 155.3 s (158.2 s from the unpause) |

- **What `@daily` means on 3.4.1:** a cron trigger (`0 0 * * *`, "At 00:00"). The run is
  `scheduled__2026-12-16T00:00:00+00:00`, run type `scheduled`, triggered by `timetable`, and
  its logical date, run-after time and data interval's start and end are all 00:00 UTC on
  the 16th: a zero-length interval, due at the start of the day it is named after. With
  `catchup=True` the scheduler queued it 3.6 s (2.8 s in the second project) after the
  unpause, about 19.6 hours after it was due; `usgs` fetched what USGS changed from 9 to 16
  December 00:00. The DAG's next run is due at 00:00 UTC on the 17th; no other run was made.
- **The retry, by the scheduler and the LocalExecutor:** with MinIO stopped, both fetches
  got their data and failed writing it to bronze ("Could not connect to the endpoint URL").
  MinIO was started 28.5 s after the unpause, once both had finished a try; the scheduler
  ran each again 120.5 s and 120.3 s after its failed try ended (the DAG's 2-minute
  `retry_delay`), and both succeeded on try 2. Silver to the export then ran once each.
- **Alerts: none, as expected:** in both runs the receiver got 0 POSTs and the scheduler's
  log has 0 of the callbacks' lines (no task failed for good, the 1-hour deadline wasn't
  reached; the DAG has no retry callback). Then, in the second project, one alert sent by
  hand with the plugin's `notify()` from the scheduler's container did arrive, the
  receiver's only one, so the silence wasn't a broken webhook.
- **Gold** after each run: 149 earthquakes (110 Indonesian), 38 provinces, 125 days (the
  span from the first Indonesian event to the last, quiet days as 0),
  37 province and magnitude rows: a week of USGS changes and BMKG's feeds, the same in both.
  `docker compose up -d --wait` took 21.0 and 20.3 s. Windows' commit charge peaked at
  30.9 GB and used RAM at 24.2 GB, the image build included (sampled every 20 s by a
  separate PowerShell loop, added to the JSON by hand).
- **Re-run as committed on 2026-12-17** (`56edd3c`, runs at 21:15 and 21:16 UTC on the 16th, output
  kept out of the repo; the results file above is unchanged): its asserts passed, plain run
  13.1 s, retry run 155.1 s (usgs and bmkg retried 120.3 and 121.0 s after try 1 failed),
  gold the same 149 earthquakes (110 Indonesian), the control alert arrived.

### Airflow at its due time (2026-12-19)

One run the scheduler made at its own due time, on a stack that had been up for about 35
minutes with the DAG unpaused and nothing to catch up
([`airflow-due-s12ac.json`](docs/results/airflow-due-s12ac.json), `scripts/measure_due.py`;
the question and the on-time rule were written down before the run in
[`docs/plan-s12ac.md`](docs/plan-s12ac.md)). The setup is S12z's: a fresh compose project
(`quake-lake-s12ac`), start date 2026-12-19, the DAG paused at creation and unpaused through
the REST API at about 23:25:28 UTC on the 18th (the PC's clock plus the container's offset
read at `up`), live BMKG and
USGS, the alert webhook on the test stub. Nothing was triggered by hand.

| From the due time, 00:00:00 UTC on 2026-12-19 by the scheduler's clock | Seconds (Airflow's timestamps) |
|---|---|
| Queued (`queued_at` 00:00:00.255) | 0.3 |
| Run started | 0.3 |
| First task started (`latest_only` and `usgs`) | 0.5 |
| Run ended, `success` (the run itself 12.0 s) | 12.3 |

- **On time by the plan's rule** (`run_after` is 00:00:00 UTC and the run was queued at most
  60 s after it): `run_after` 2026-12-19T00:00:00Z, queued 0.3 s after. The run is
  `scheduled__2026-12-19T00:00:00+00:00`, run type `scheduled`, triggered by `timetable`, its
  logical date, run-after and data interval all 00:00 UTC on the 19th. The script's checks
  after saving passed: exactly one run, none queued before the due time (and the poll every
  5 s before it saw none). The DAG's next run is due at 00:00 UTC on the 20th.
- **Whose clock, and how far from true UTC:** every lag is Airflow's own timestamps, so the
  scheduler's clock (Docker's VM), as the plan defines "on time". It read 0.09 s ahead of the
  PC's clock at `up` and 0.10 s at the end (each reading within a `docker exec` round trip of
  0.20 and 0.21 s). The PC's clock was not right: checked by hand 6 minutes after the run
  against two NTP servers (`w32tm`, time.windows.com and time.google.com), it was **101.9 s
  behind** true UTC (assuming it was the same at 00:00), and two HTTPS `Date` headers agree within their 1 s resolution
  (`true_utc_check_added_by_hand` in the JSON; the plan's "about 78 s" was an older reading).
  So the scheduler's 00:00 came about 102 s after true 00:00 UTC, and the run was queued
  about 102 s after the true due time. Judged on true UTC it would miss the 60 s rule; the
  delay is the host clock's error, which the scheduler cannot see, not time the scheduler
  took.
- **Tasks**, all on try 1: `latest_only` 2.14 s, `usgs` 3.47, `bmkg` 0.73, `silver` 0.72,
  `gold` 3.93, `export_gold` 0.28, `freshness` 1.66. Gold after it: 144 earthquakes (114
  Indonesian), 38 provinces, 127 daily-activity rows, 48 province and magnitude rows.
  Alerts: 0 POSTs and 0 callback lines in the scheduler's log.
- **Cost:** `docker compose up -d --wait` 20.6 s. Windows' commit charge was at most
  18.48 GB and used RAM 14.69 GB in the script's 36 samples, 23:24:36 UTC (before the build)
  to 00:00:07 UTC by the PC's clock. The script keeps at most one sample a minute, so the
  plan's samples after the build and after `up` were not kept separately, and only one falls
  inside the 12 s run. Each container's peak from the unpause on
  (`docker stats`): the scheduler 693.8 MiB, the API server 288.1, the DAG processor 173.0,
  the other four 288.5 together.
- **What one run shows:** on this stack, Airflow 3.4.1's scheduler queued the `@daily` run
  0.3 s after it was due by its own clock, once. It does not show that the run comes at
  00:00 true UTC on a host whose clock is off (this one's was 102 s behind), a long-lived stack's
  day-to-day runs (this one was up for one run and then removed with `down -v`), a run on
  a slower or busier machine, or a failure for good under the scheduler.
- The script was started at 06:24:30 WIB by the PC clock (the log file's creation time;
  the JSON's first sample is 6 s later), 30 s before the plan's window
  (06:25 to 06:50); its own lead checks (5 minutes to 3 hours before the due time, the
  unpause at least 2 minutes before it) passed, and the unpause came 34.5 minutes early.

### Airflow at its due time, on true UTC (2026-12-20)

S12ac again, a day later, with the PC's clock resynced and the true-UTC check done by the
script ([`airflow-due-s12ae.json`](docs/results/airflow-due-s12ae.json),
`scripts/measure_due.py` as of `1a67d43`; the question, the formula and the on-time rule
were written down before the run in [`docs/plan-s12ae.md`](docs/plan-s12ae.md)). Same set-up
as S12ac: a fresh compose project (`quake-lake-s12ae`), start date 2026-12-20, the DAG
paused at creation and unpaused through the REST API at about 23:24:25 UTC on the 19th (by
the container's clock, estimated as the PC's clock plus the offset read at `up`; 35.6
minutes before the due time), live BMKG and USGS, the alert
webhook on the test stub, nothing triggered by hand. New: the PC's offset to
time.google.com (`w32tm /stripchart`, 3 samples) read at the start and at the end.

| From the due time, 00:00:00 UTC on 2026-12-20 by the scheduler's clock | Seconds (Airflow's timestamps) |
|---|---|
| Queued (`queued_at` 00:00:00.643) | 0.6 |
| Run started | 0.7 |
| First task started (`latest_only` and `usgs`) | 0.9 |
| Run ended, `success` (the run itself 13.7 s) | 14.4 |

- **On time on true UTC, by the plan's rule:** the run was queued **0.50 s after true
  00:00 UTC, ± 0.17 s**, so between 0.33 and 0.67 s, and `true_utc.on_time` is true
  (`run_after` is the due time, and the lag plus its bound is between 0 and 60 s). The bound
  assumes that each offset moved one way between its two readings (the plan states this for
  the NTP offset; the container's term needs it too), that time.google.com is right, and
  that `queued_at` and `docker exec date` read the same VM clock. The run is
  `scheduled__2026-12-20T00:00:00+00:00`, run type `scheduled`, triggered by `timetable`, its
  logical date, run-after and data interval all 00:00 UTC on the 20th. On S12ac's own rule
  (the scheduler's clock) it was on time too: queued 0.6 s after `run_after` (0.643 s).
  The script's checks after saving passed: exactly one run, none queued before the due time
  (and the poll every 5 s before it saw none, with no poll errors). The DAG's next run is
  due at 00:00 UTC on the 21st.
- **How the 0.50 s is made** (the plan's formula): the scheduler's lag 0.643 s, plus the
  PC's offset to NTP, -0.025 s (the midpoint of the start and end medians, -0.0285 and
  -0.0212 s: the PC was 0.02 to 0.03 s *ahead* of true UTC), minus the container's clock
  against the PC's, +0.117 s (the midpoint of +0.101 s at `up` and +0.133 s at the end).
  By these readings the scheduler's clock ran about 0.14 s ahead of true UTC, and the true lag
  is that much shorter than the scheduler's; but each container reading is close to half its
  `docker exec` round trip (0.101 of 0.111 s, 0.133 of 0.143 s), so much of the 0.117 s may
  be when `date` ran inside the exec, not the clocks; the bound's exec term covers that. The
  ± 0.17 s is the sum of four halves: of the NTP offset's change between its readings
  (0.004 s), of the largest NTP round trip (0.010 s, half of 0.019), of the container
  offset's change (0.016 s) and of the largest `docker exec` round trip (0.143 s, half of
  0.286); 0.172 s in the JSON (unrounded: 0.0036 + 0.0095 + 0.0161 + 0.1430). The `docker
  exec` round trip is most of it (0.14 of 0.17 s).
- **Two nights side by side:** S12ac queued its run 0.3 s after 00:00 by the scheduler's
  clock, but that clock was about 102 s behind true UTC (read by hand after the run), so
  on true UTC it was about 102 s late. S12ae, with the PC's clock within 0.03 s of NTP,
  queued it 0.6 s after by the scheduler's clock and 0.50 s after on true UTC. Both
  scheduler lags are under a second (0.3 and 0.6 s); the ~102 s difference in true-UTC lag (102.06 s by the plan's formula against 0.50 s)
  between the nights is the host clock.
- **Tasks**, all on try 1: `latest_only` 2.31 s, `usgs` 3.74, `bmkg` 0.76, `silver` 1.20,
  `gold` 4.58, `export_gold` 0.27, `freshness` 1.76. Gold after it (a fresh lake holding
  only what this run fetched): 88 earthquakes (69 Indonesian), 38 provinces, 128
  daily-activity rows, 34 province and magnitude rows. Alerts: 0 POSTs and 0 callback lines
  in the scheduler's log.
- **Cost:** `docker compose up -d --wait` 21.2 s. Windows' commit charge was at most
  33.57 GB and used RAM 22.78 GB in the script's 36 samples, 23:23:59 to 23:59:51 UTC by
  the PC's clock (at most one a minute, so none inside the 14 s run). Most of it was not
  Docker: with Docker and WSL shut down, commit was 26.2 GB at 06:23 and 27.2 GB at 07:01
  WIB (read by hand, not in the JSON). Each container's peak
  from the unpause on (`docker stats`): the scheduler 768.4 MiB, the API server 290.5, the
  DAG processor 200.0, the other four 283.2 together.
- **A first attempt stopped on memory.** The script was first started at 06:21:04 WIB by
  the PC clock (the log file's creation time) and stopped itself right after `docker
  compose build`, before `up`: commit charge 37.37 GB, past its 36 GB limit (RAM 26.99 GB,
  just under 27; 29.98 and 19.52 GB before the build). Its partial file, with its two NTP
  readings (the PC 0.030 and 0.029 s ahead), is kept outside the repo, not as a result.
  Docker Desktop was then quit and WSL shut down, which freed the 9.6 GB the WSL VM still
  held after the build, Docker was restarted (commit 29.9 GB; the 9.6 and 29.9 GB both
  read by hand), and the same command was run again at 06:23:52 WIB (the PC clock, read by
  hand from the console; its first NTP reading is 2 s later), inside the plan's 06:20 to
  06:50 window, with the limits unchanged. The images were already built by the first
  attempt, so the build came from the cache: the JSON leaves it at most about 5 s (from the
  sample after `down -v`, 23:23:59 UTC, to `up` starting at least 21.2 s before the 23:24:24.8
  reading at `up`). The plan says nothing about a retry; this is the run reported above.
- **What two runs show:** on this stack and this PC, Airflow 3.4.1's scheduler queued the
  `@daily` run within a second of its due time by its own clock on both nights, and when the host clock was
  right (S12ae) that was within a second of true 00:00 UTC too. It does not show a
  long-lived stack's day-to-day runs (each stack was up for one run and then removed with
  `down -v`), a rate of misses, a slower or busier machine, a failure for good under the
  scheduler, or that the Windows Time service keeps the PC right over days. The true-UTC
  check rests on one NTP server read twice, 36.5 minutes apart, bracketing the run; a jump
  and return of the clock between the readings would not be seen.

### Terraform (planned, not applied)

- **`make plan` plans 43 resources with no AWS account** (2 to 3 s once initialised): four
  buckets with their access blocks, TLS-only policies and lifecycle rules, the ingest
  Lambda with its role, log group, retry setting, two EventBridge schedules and four alarms
  with an SNS topic (added 2026-12-13), a Glue
  database with silver's table and one per gold mart (the five added 2026-12-12), an Athena
  workgroup and two IAM policies ([the plan](docs/results/plan-s11.txt), first recorded in
  S11 with 33, re-recorded 2026-12-13). The plan is byte-identical from Windows and from
  Linux (CI's plan step), down to the hash of the Lambda's 174,395-byte zip.
- **About 63 cents a month as deployed** ($0.626 in the first month, $0.628 in the twelfth),
  from AWS's own price list for Singapore with no free tier applied; 60 cents of it are the
  four alarms' six metrics, which CloudWatch's first 10 alarm metrics in an account make
  free (3 cents without them). A daily silver rebuild
  from a PC and 300 Athena queries a month bring it to $1.19 and $1.76 ($1.11 and $1.40
  inside the free 100 GB of transfer); the biggest line after the alarms is Athena considering partitions
  that don't exist yet (an assumed S3 LIST each). Details and assumptions:
  [`docs/aws-cost-estimate.md`](docs/aws-cost-estimate.md).
- **256 MB for the Lambda: half the init time of 128 MB, for a fraction of a cent.** The
  handler's process peaks at 51.3 MiB, but Lambda's CPU grows with memory. Emulating 256 MB's
  share of a CPU (`docker --cpus 0.1447` on AWS's Lambda image, on this PC's CPU, not AWS's),
  a cold start was 0.81 to 0.91 s of init and a 2.4 to 3.5 s first invocation (three BMKG
  feeds and 7 days of USGS into MinIO), 3.3 to 4.4 s in all; at 128 MB, 1.75 to 1.86 s and
  4.0 to 4.2 s, 5.8 to 6.0 s in all ([`lambda-s11.log`](docs/results/lambda-s11.log)).
  128 MB would bill fewer GB-seconds
  (0.76 against 1.09 for the slowest cold start, about $0.004 a month less); for an hourly
  poll either is fine, so the Lambda uses the faster 256 MB. A fetch past USGS's
  20,000-event limit peaks higher, at 112.4 MiB offline, about 142 to 150 if the cut falls
  badly ([bronze](#bronze)).
- **Checks:** `terraform fmt`, `terraform validate`, `tflint` with the AWS ruleset on the
  root and every module (no findings), and 7 `terraform test` runs against a mocked AWS
  provider, which check what the modules build: public access blocked and plain HTTP denied
  on every bucket, the lifecycle rules and which buckets keep old versions, every IAM policy
  compared whole (an ingest role that can only put objects into bronze and write its own
  logs, a pipeline policy that reads bronze, rewrites silver and puts gold's marts, a query
  policy limited to silver's events, the gold bucket (read only) and the results bucket),
  each schedule's rule, event and permission, the memory, timeout and retries, each
  alarm's metric, function or rule, statistic, unit, threshold, window, missing-data rule
  and the topic it notifies (a topic with no KMS key, and an email only when `alarm_email`
  is set), the Glue
  tables' locations, format, columns, partition types and projection, and the wiring between modules
  (the Lambda writes bronze, Athena reads silver and gold and writes results). To see that the checks have teeth, `scripts/mutate_infra.py` plants
  97 bugs one at a time (wider permissions, a module given the wrong bucket, a lost
  condition, an hourly schedule made daily, an alarm on the wrong metric or rule, ...): 96
  fail a test; the one left is the projection's year range, a setting
  ([`mutations-s11.txt`](docs/results/mutations-s11.txt), re-run 2026-12-12 with 8 bugs for
  gold's tables and 2026-12-13 with 37 for the alarms, then 4 more for their second
  dimension set and its sum, all caught; the tests missed 2 of gold's, a table's column types and a table left with one
  column, until they compared each table's columns with `gold_columns.json`). Two reviews got there: the first
  version of the tests let 13 of 14 of a reviewer's mutations through, the second missed the
  root's wiring. CI runs all of it, plus the plan, on every push to `main` and every pull
  request; `make infra-check` locally (7 to 8.5 s).

### Tests

- **432 offline tests** (recorded responses and small built records) at 100% branch
  coverage of the Python package (CI fails below 90%). On Windows 414 of them run, in about
  40 s (one run on 2026-12-20 WIB, S12af; 41 s with 405 before S12ae; 38 s with 399 earlier that night; 36 s with 386 on 2026-12-19 WIB, S12ac; 34 s with 370 earlier that night; 37 s with 364 on 2026-12-17 WIB; 41 s with 362 that night; 38 s with 356 on the night of 2026-12-15; 37 s with 352 that evening; 39 s with 348 earlier that evening; 36 s with 347 that morning; 36 s with 343 earlier that night; 34 s with 342 on 2026-12-14; 25 s with 276 on 2026-12-13; 48 s with coverage, 312 tests, on 2026-12-14); the other 18 are the 14 that test the
  Airflow DAG and need Airflow, which CI runs inside its image, 3 that need MinIO
  (`QUAKE_LAKE_MINIO=1`, run by CI), and one concurrency test that runs on Linux only. 37
  are for the sources' addresses (`QUAKE_LAKE_USGS_URL`, `QUAKE_LAKE_BMKG_URL`): set, blank,
  18 values refused (other schemes, no host, a bad port, an empty `?` or `#`, a newline or
  space, plain http to another machine), 4 allowed (plain http to localhost and ::1, and https), the
  defaults being https, 6 refused values that hold a secret and must not be echoed, an
  address checked once and passed on, the CLI's single error line for each source, the Lambda's (the other source
  still fetched),
  and the CLI fetching from `tests/stub_sources.py` over real HTTP; one more checks the stub
  failing a source on request (503: 4 attempts, no waits, the other source still fetched)
  and taking an alert on `/alert`. 23 are for redirects
  (https to https, http to https, and http on this machine to http on it followed; https to http, HTTP or ftp refused at once, also
  as the second hop; plain http on this machine to http on another, to a user@ address, to an address whose port doesn't parse (4 forms), or to ftp, refused; an address that doesn't parse at all refused, 4 forms and each of the 5 redirect codes). 7
  are for a query over USGS's 20,000-event limit: the recorded 400 is the one split on, a
  week's query and a backfill month cut in halves (their requests and keys), a window too
  short to split and another 400 both fail as before, a bad piece stores no piece, and
  silver from 12 pieces of the
  recorded 63-event answer equals silver from the answer whole. 19
  are for `--incremental`: one builds six steps of bronze (an unreadable object, bad records,
  a key with no day, a day read twice, a late revision, a renamed id, a deletion of an
  event stored days before, a refetch of older versions, a BMKG event left alone when its
  USGS match is deleted, another matched when USGS lists it late) and after each step
  compares every file, the state included, with a full rebuild into a fresh folder; 9
  start from a full rebuild's state, as it is or made to fall back (no state, other code,
  a corrupt or foreign state, metadata of the wrong type, a footer pyarrow refuses, a
  closed day that gained or lost an object), and compare the
  same way; one gives it another bronze with the same keys, one loses the newest day
  (events and quarantine still match; only the state keeps that day open); one checks the CLI's lines, and one that an exact tie between two BMKG events
  goes to the smaller id. One counts what each run computes and writes over three days (a
  revision that moves an event to another province, a new event, a deletion that empties a
  month, a refetch of an older version): provinces only for the open days' events, only the
  month that changed written, every file equal to a full rebuild's; one damages a month
  that won't change and checks the next run rewrites it (months are compared with the files,
  not with digests); one perturbs the matrix product by up to 1e-15 at a point whose nearest
  boundary vertex two provinces share, and the answer stays the same (it flips between them
  with the old search); one that the fingerprint follows what sin, cos and arccos give (one
  bit of arccos changes it; a missing dispatch table doesn't stop it), one that two
  processes get the same fingerprint. 25
  test the DAG's alert callbacks, which need no Airflow: the messages (a run's queued time
  missing, without a zone or unreadable leaves the age out; the context Airflow 3.4.1
  passed in the live check gives the text the webhook got), and the webhook
  against a local HTTP server (the JSON it gets, nothing sent when the variable is unset, and
  an HTTP 500, a closed port, a timeout and a malformed URL each logged as one warning
  without the URL, never raised; a 301, 302, 303 or 307 logged, not followed; a `file:` or `data:` URL,
  which urllib "opens" without an error, and an `ftp:` one logged and not opened). 7 run
  dbt (the five builds about 8 s; two only compile, to check that `SILVER_URI` with or
  without a trailing `/` reads the folder the CLI writes), and one of those also checks the dashboard's province and month counts against the aggregate marts. 9 check `infra/` from
  Python (the Glue table matches silver's schema; the cost estimate reads the right numbers,
  alarms included, from the Terraform); the gold tables' columns are checked against what the export writes in
  the dbt test that builds gold from the recorded feeds. 15 test the dashboard, 13 of them by running it headless with
  Streamlit's `AppTest` on a small gold: the filters, read back from the metrics, the
  table, the map's points (one exactly: position, radius, colour, tooltip) and both charts'
  data; a one-year gold; events with no magnitude, no province or no place; a rebuilt,
  missing or empty gold; the same page from the exported Parquet, a re-export, and a missing export
  (5 s in all). `scripts/mutate_dashboard.py` plants 33 bugs in the
  dashboard one at a time: 32 fail a test; the one left is the cache's size limit, which
  changes memory, not the page ([`mutations-s12.txt`](docs/results/mutations-s12.txt)).
  Two reviews got there: the first tests let 8 of a reviewer's 11 bugs through, the second
  12 of another's 12, most of them in the map's details. Two more run against a real
  MinIO (a storage round trip and a silver rebuild); CI runs them too. The Terraform has 7
  tests of its own (above).

### Refresh log

Newest first. Each entry is one refresh of the local lake, with its own counts and checks.

#### The local lake, refreshed on 2026-12-25

The same script three days later (18:18 UTC on 2026-12-24, 01:18 WIB on the 25th;
[`refresh-s12ai.json`](docs/results/refresh-s12ai.json)); `silver --incremental` took the
incremental path:

| Step | Command | Time | In → out |
|---|---|---|---|
| Bronze | `quake-lake bmkg` | 0.9 s | 3 objects, 31 records |
| Bronze | `quake-lake usgs` | 1.5 s | 1 object: 86 events added, revised or deleted since 17 December |
| Silver | `quake-lake silver --incremental` | 1.9 s | read 8 of 193 objects (248 records), rewrote 4 of 144 months → 26,986 events |
| Gold | `dbt build` | 6.4 s | 64 of 64 passed; 18 new earthquakes, 8 revised, 1 removed |
| Export | `quake-lake export-gold` | 0.4 s | 5 marts |

- **The lake now:** 26,985 earthquakes in gold (was 26,968), 20,793 of them Indonesian (was
  20,779; 2,195 of M5 and up, was 2,192; 150 of M6 and up, unchanged), the newest at 14:37 UTC
  on 2026-12-24 (USGS's M5.3 76 km SSE of Pondaguitan, Philippines, 115 km deep; not
  Indonesian). The newest Indonesian one is about 15 minutes older: USGS's M5.2 78 km WSW of
  Tuapejat (Mentawai). Bronze went from 189 to 193 objects (28,525 records).
- **18 new earthquakes, 15 of them Indonesian:** of all 18, 14 came from USGS and 4 from BMKG
  alone (M2.9 to M4.2, on 22 and 23 December). 5 of USGS's are late entries, older than the last refresh's
  newest: 18 November near Ruteng (M5.1), 27 November ENE of Lospalos (M4.2, not Indonesian),
  2 December NE of Bitung (M4.4), 7 December near Ruteng (M4.5) and 10 December NW of Tobelo
  (M4.4). The 3 new Indonesian M5+ are the 18 November one, 22 December's M5.0 SW of Bandar
  Lampung and the M5.2 near Tuapejat.
- **The 1 removal is a new match, not a lost earthquake:** BMKG's M4.5 47 km N of Ruteng at
  14:51:13 UTC on 7 December had been in gold on its own; USGS's late entry for the same
  second and magnitude now absorbs it. BMKG events folded into a USGS one: 54 → 58 (that one,
  and the same-day matches for the M5.0 near Bandar Lampung, the M5.2 near Tuapejat and the
  M5.3 in the Philippines).
- **8 revisions, all USGS's own:** 7 moved the epicentre 2.4 to 8.4 km; of those, 8 December's
  M4.6 SE of Gorontalo became M4.7 and 15.6 km shallower (159.5 to 143.9 km), 28 November's
  near Ambon got 19.2 km deeper (90.6 to 109.8 km), and 2 (that one and 14 December's near
  Maumere) now lie just off the coast (3.1 and 1.5 km) instead of inside their province. The
  8th, 18 December's M5.9 SSW of Ende, changed only its update time in gold; USGS's raw record
  also gained a felt report (`felt` 2 to 3, `sig` 536 to 537), fields gold doesn't keep. No
  province changed, and none crossed M5.
- **Incremental equals full:** a full rebuild of the same bronze into another folder (5.4 s)
  gave the same 146 files byte for byte (the state too) and 0 rows either way with DuckDB
  `EXCEPT ALL`. Single runs, each time including the process's start-up; dbt's own timer
  said 2.48 s of the 6.4 s. The PC was not idle (Windows reported 17% CPU load just before
  the run, read by hand; the JSON doesn't record load), and every step took longer than
  three days before. This run was on a different machine: a laptop (Ryzen 9 5900HX, 16 GB)
  instead of the desktop every earlier entry was timed on, so its times don't compare with theirs.
  Re-timed the same morning on the same bronze with the laptop quiet (about 8% CPU): a full
  rebuild from the CLI took 4.45 to 4.57 s (3 runs, same files as the lake's silver), in-process
  3.31 to 3.42 s (3 runs, julminus.dev's export script), and dbt's own timer 1.89 s (gold
  unchanged, 0 rows different). So most of the slowdown is the laptop, the rest the load.

#### The local lake, refreshed on 2026-12-22

The same script a day later again (18:29 UTC on 2026-12-21, 01:29 WIB on the 22nd;
[`refresh-s12ah.json`](docs/results/refresh-s12ah.json)); `silver --incremental` took the
incremental path:

| Step | Command | Time | In → out |
|---|---|---|---|
| Bronze | `quake-lake bmkg` | 0.8 s | 3 objects, 31 records |
| Bronze | `quake-lake usgs` | 1.0 s | 1 object: 100 events added, revised or deleted since 14 December |
| Silver | `quake-lake silver --incremental` | 1.1 s | read 8 of 189 objects (232 records), rewrote 5 of 144 months → 26,969 events |
| Gold | `dbt build` | 4.5 s | 64 of 64 passed; 3 new earthquakes, 36 revised, 0 removed |
| Export | `quake-lake export-gold` | 0.3 s | 5 marts |

- **The lake after it:** 26,968 earthquakes in gold (was 26,965), 20,779 of them Indonesian (was
  20,776; 2,192 of M5 and up, 150 of M6 and up, both unchanged), the newest at 22:33 UTC on
  2026-12-20 (USGS's M4.4 in the Banda Sea, 199 km deep). Bronze went from 185 to 189 objects
  (28,408 records).
- **All 3 new earthquakes are Indonesian and USGS's:** the newest above, and 2 late entries
  (30 September near Ende, M4.4, and 27 November near Ruteng, M4.3). BMKG's lists brought no
  new earthquake, and no new match with a USGS one (54 folded, unchanged).
- **34 of the 36 revisions changed only the update time:** in USGS's raw records too, nothing
  else differs. 33 are earthquakes of 24 to 30 September and one is the M7.8 near Ende of
  14 August. The other 2 changed the earthquake itself: 24 September's M4.6 near Tobelo moved
  2.4 km, and 27 November's, 150 km WNW of Tobelo, went from M4.6 to M4.7, moved 5.4 km and
  got 8.9 km shallower (42.5 to 33.6 km). None crossed M5.
- **Incremental equals full:** a full rebuild of the same bronze into another folder (2.3 s)
  gave the same 146 files byte for byte (the state too) and 0 rows either way with DuckDB
  `EXCEPT ALL`. Single runs, each time including the process's start-up; dbt's own timer
  said 1.17 s of the 4.5 s. The PC was not idle (Windows reported 34% CPU load just before
  the run, read by hand; the JSON doesn't record load).

#### The local lake, refreshed on 2026-12-21

The same script a day later again (22:02 UTC on 2026-12-20, 05:02 WIB on the 21st;
[`refresh-s12ag.json`](docs/results/refresh-s12ag.json)); `silver --incremental` took the
incremental path:

| Step | Command | Time | In → out |
|---|---|---|---|
| Bronze | `quake-lake bmkg` | 0.8 s | 3 objects, 31 records |
| Bronze | `quake-lake usgs` | 1.2 s | 1 object: 70 events added, revised or deleted since 13 December |
| Silver | `quake-lake silver --incremental` | 1.0 s | read 8 of 185 objects (239 records), rewrote 5 of 144 months → 26,966 events |
| Gold | `dbt build` | 3.6 s | 64 of 64 passed; 6 new earthquakes, 9 revised, 0 removed |
| Export | `quake-lake export-gold` | 0.3 s | 5 marts |

- **The lake after it:** 26,965 earthquakes in gold (was 26,959), 20,776 of them Indonesian (was
  20,770; 2,192 of M5 and up, 150 of M6 and up, both unchanged), the newest at 08:16 UTC on
  2026-12-20 (USGS's M4.9 146 km WSW of Ternate). Bronze went from 181 to 185 objects
  (28,277 records).
- **All 6 new earthquakes are Indonesian;** 3 are late USGS entries (30 November near Agats,
  10 December near Abepura, 12 December near Tobelo, M4.2 to M4.5), 2 are USGS's of
  20 December (the M4.9 above and an M4.6 264 km W of Tual), and one is a BMKG-only M3.8
  30 km E of Morowali. No new BMKG event matched a USGS one (54 folded, unchanged).
- **The 9 revisions are USGS's own:** 8 earthquakes of 6 November to 13 December moved
  2.5 to 22.2 km and changed depth by 0.5 to 30 km (seven shallower; the most, one now
  174 km W of Gorontalo, from 186 to 156 km), three of them with a
  new magnitude: 12 December's near Tobelo M5.4 to M5.5, a deep one east of Katobu M4.4 to
  M4.5, and 12 December's near Bukid (Philippines, so not counted as Indonesian) M4.9 (mb)
  to M5.0 (mww). None crossed M5 among Indonesian earthquakes, so M5 and up stayed at 2,192.
  The ninth, 19 December's Masohi M5.7, changed only its update time.
- **Incremental equals full:** a full rebuild of the same bronze into another folder (2.0 s)
  gave the same 146 files byte for byte (the state too) and 0 rows either way with DuckDB
  `EXCEPT ALL`. Single runs, each time including the process's start-up; dbt's own timer
  said 1.19 s of the 3.6 s. Nothing else heavy was running (Windows reported 3% CPU load
  just before the run, read by hand; the JSON doesn't record load).

#### The local lake, refreshed on 2026-12-20

The same script a day later (21:24 UTC on 2026-12-19, 04:24 WIB on the 20th;
[`refresh-s12ad.json`](docs/results/refresh-s12ad.json)); `silver --incremental` took the
incremental path:

| Step | Command | Time | In → out |
|---|---|---|---|
| Bronze | `quake-lake bmkg` | 0.8 s | 3 objects, 31 records |
| Bronze | `quake-lake usgs` | 1.2 s | 1 object: 107 events added, revised or deleted since 12 December |
| Silver | `quake-lake silver --incremental` | 1.1 s | read 8 of 181 objects (283 records), rewrote 6 of 144 months → 26,960 events |
| Gold | `dbt build` | 3.8 s | 64 of 64 passed; 6 new earthquakes, 4 revised, 0 removed |
| Export | `quake-lake export-gold` | 0.3 s | 5 marts |

- **The lake after it:** 26,959 earthquakes in gold (was 26,953), 20,770 of them Indonesian (was
  20,765; 2,192 of M5 and up, was 2,190; 150 of M6 and up, unchanged), the newest at 06:03 UTC
  on 2026-12-19. Bronze went from 177 to 181 objects (28,176 records).
- **5 of the 6 new earthquakes are Indonesian;** the sixth, an M4.0 50 km ESE of Mangili
  (Philippines), is one of 2 late USGS entries from 29 November. The largest and newest is
  USGS's M5.7 (mww) 252 km SE of Masohi; BMKG listed it as M5.9, and silver folded BMKG's
  event into it (54 folded, was 53).
- **The 4 revisions are USGS's own:** an earthquake of 29 November 180 km NW of Tobelo went
  from M4.9 to M5.0 (so, with the M5.7, M5 and up gained 2), the 18 November one near Ruteng
  from M5.8 to M5.9 (both also moved 1 to 4 km), an intermediate-depth one of 6 December
  near Pante Makasar (Timor-Leste, so not counted as Indonesian) moved 8.6 km and 7.5 km
  shallower, and 18 December's Ende earthquake changed only its update time.
- **Incremental equals full:** a full rebuild of the same bronze into another folder (2.4 s)
  gave the same 146 files byte for byte (the state too) and 0 rows either way with DuckDB
  `EXCEPT ALL`. Single runs, each time including the process's start-up; dbt's own timer
  said 1.28 s of the 3.8 s. Nothing else heavy was running (Windows reported 7% CPU load just
  before the run; the JSON doesn't record load): the times are close to the 17 December
  ones and faster than the 19 December ones, which ran under a video render.

#### The local lake, refreshed on 2026-12-19

The same script two days later again (18:18 UTC on 2026-12-18, 01:18 WIB on the 19th;
[`refresh-s12aa.json`](docs/results/refresh-s12aa.json)); `silver --incremental` took the
incremental path:

| Step | Command | Time | In → out |
|---|---|---|---|
| Bronze | `quake-lake bmkg` | 0.9 s | 3 objects, 31 records |
| Bronze | `quake-lake usgs` | 1.5 s | 1 object: 114 events added, revised or deleted since 11 December |
| Silver | `quake-lake silver --incremental` | 1.6 s | read 8 of 177 objects (300 records), rewrote 6 of 144 months → 26,954 events |
| Gold | `dbt build` | 4.9 s | 64 of 64 passed; 11 new earthquakes, 22 revised, 0 removed |
| Export | `quake-lake export-gold` | 0.5 s | 5 marts |

- **The lake after it:** 26,953 earthquakes in gold (was 26,942), 20,765 of them Indonesian (was
  20,754; 2,190 of M5 and up, was 2,188; 150 of M6 and up, unchanged), the newest at 11:39 UTC
  on 2026-12-18 (a BMKG-only M3.1 near Bantul). Bronze went from 173 to 177 objects.
- **All 11 new earthquakes are Indonesian;** 4 of them are USGS's late entries from 23 to 25
  November. The largest is USGS's M5.9 (mww) of 07:06 UTC on 18 December, 76 km SSW of
  Ende; BMKG listed it as M6.8, and silver folded BMKG's event into it.
- **12 of the 22 revisions are October earthquakes that gained a BMKG link:** BMKG's list of
  recent M5+ events (`gempaterkini`) of 18 December reached back to 9 October (the
  16 December one began at 29 November), so 12 October events entered bronze for the first
  time (a 13th had come on 21 November) and silver folded each into the USGS event it
  matches (53 folded, was 40, Ende's M6.8 the 13th). None was in gold as a BMKG-only event, so nothing was removed.
- **Incremental equals full:** a full rebuild of the same bronze into another folder (3.9 s)
  gave the same 146 files byte for byte (the state too) and 0 rows either way with DuckDB
  `EXCEPT ALL`. Single runs, each time including the process's start-up; dbt's own timer
  said 1.65 s of the 4.9 s. A video render that had started ten minutes earlier kept the
  CPU busy (94% a few minutes later), so these times are slower than the 17 December ones.

#### The local lake, refreshed again (2026-12-17)

The same script, two days later (18:52 UTC on 2026-12-16, 01:52 WIB on the 17th;
[`refresh-s12y.json`](docs/results/refresh-s12y.json)); this time `silver --incremental`
took the incremental path on the first try:

| Step | Command | Time | In → out |
|---|---|---|---|
| Bronze | `quake-lake bmkg` | 0.7 s | 3 objects, 31 records |
| Bronze | `quake-lake usgs` | 1.1 s | 1 object: 124 events added, revised or deleted since 9 December |
| Silver | `quake-lake silver --incremental` | 1.0 s | read 12 of 173 objects (469 records), rewrote 6 of 144 months → 26,943 events |
| Gold | `dbt build` | 4.8 s | 64 of 64 passed; 19 new earthquakes, 7 revised, 3 removed |
| Export | `quake-lake export-gold` | 0.3 s | 5 marts |

- **The lake after it:** 26,942 earthquakes in gold (was 26,926), 20,754 of them Indonesian (was
  20,745; 2,188 of M5 and up, 150 of M6 and up, both unchanged), the newest at 02:36 UTC on
  2026-12-16. Bronze went from 169 to 173 objects.
- **The 3 removed were BMKG-only events that USGS has since published:** USGS's late
  entries (origin times from 20 November to 10 December) matched them, so silver folded
  each into its USGS event (40 folded, was 37). Of the 19 new earthquakes, 9 are from
  before 15 December.
- **Incremental equals full:** a full rebuild of the same bronze into another folder (2.2 s)
  gave the same 146 files byte for byte (the state too) and 0 rows either way with DuckDB
  `EXCEPT ALL`. Single runs, each time including the process's start-up; dbt's own timer
  said 1.37 s of the 4.8 s.

#### The local lake, refreshed the daily way (2026-12-14)

The local lake (backfill of 2026-11-20, then daily fetches) was brought from 13 to 14
December with `make run`'s commands, but `quake-lake silver --incremental` in place of its
full rebuild, each a separate process and timed
once (`scripts/measure_refresh.py`, 14:46 UTC,
[`refresh-s12r.json`](docs/results/refresh-s12r.json)); a full rebuild of the same bronze
into another folder checked the incremental silver before dbt ran:

| Step | Command | Time | In → out |
|---|---|---|---|
| Bronze | `quake-lake bmkg` | 0.7 s | 3 objects, 31 records |
| Bronze | `quake-lake usgs` | 1.1 s | 1 object: 126 events added, revised or deleted since 7 December |
| Silver | `quake-lake silver --incremental` | 2.3 s | a full rebuild (see below): 165 objects, 27,581 records → 26,927 events |
| Gold | `dbt build` | 3.3 s | 64 of 64 passed; 2 new earthquakes, 5 revised, 0 removed |
| Export | `quake-lake export-gold` | 0.3 s | 5 marts |

- **The lake after it:** 26,926 earthquakes in gold (was 26,924), 20,745 of them Indonesian (was
  20,743; 2,188 of M5 and up, 150 of M6 and up, both unchanged), the newest at 11:06 UTC on
  2026-12-14 (was 13:06 UTC on 2026-12-13). Bronze went from 161 to 165 objects.
- **The incremental run fell back to a full rebuild, as designed:** it printed "the code or a
  library changed since the state was written" (most likely `silver.py`'s change of the same
  morning, `07d156f`; the state doesn't record when it was written). Its output was the same as the full rebuild's: 146 files byte for byte (the
  state too) and 0 rows either way with DuckDB `EXCEPT ALL`.
- **A second refresh 25 s later took the incremental path**
  ([`refresh-s12r-rerun.json`](docs/results/refresh-s12r-rerun.json)): it read 8 of 169
  objects (the open day's, 314 records) in 0.9 s, against 2.3 s for the full rebuild it was
  checked against (same files, 0 rows either way), and rewrote 6 of the 144 months. No event
  changed (gold: 0 added, revised or removed), but USGS's 126 events and BMKG's re-fetched
  ones now come from the new objects, and silver keeps each event's `bronze_key`. Single
  runs, not medians, and each time includes the process's start-up (the in-process medians
  are in the Silver section below: 0.28 s against 1.28 s on the 13 December lake).
- **Found in review:** these two runs gave the CLI absolute paths, so silver's state recorded
  a bronze the plain daily command doesn't name, and the next `quake-lake silver
  --incremental` rebuilt in full once (it printed "the state was built from another
  bronze"; the run after it read only the open day). The script now uses the CLI's default
  paths.

## How it works

```mermaid
flowchart LR
    USGS["USGS FDSN event API<br/>GeoJSON, Indonesia box"] --> F
    BMKG["BMKG feeds<br/>autogempa, gempaterkini,<br/>gempadirasakan"] --> F
    AF["Airflow DAG quake_lake<br/>daily, 00:00 UTC"] --> F
    CLI["quake-lake CLI<br/>backfill, ad hoc"] --> F
    L["Lambda handler<br/>for a schedule"] --> F
    AF -.->|"then silver, dbt build, freshness"| P
    F["fetch<br/>stdlib HTTP, retries"] --> C["shape check<br/>refuses error pages"]
    C --> S{"storage URI"}
    S -- "path" --> D[("local folder")]
    S -- "s3://" --> M[("S3 or MinIO")]
    D --> B["bronze/source=…/ingest_date=…/*.json"]
    M --> B
    B --> P["parse + pandera checks"]
    P -- "fails" --> Q["silver/quarantine/events.jsonl"]
    P --> DD["newest version per id,<br/>deleted ones dropped,<br/>BMKG folded into USGS<br/>(10 s, 100 km)"]
    DD --> PR["province polygon<br/>(else the nearest, offshore)"]
    PR --> SV["silver/events/year=…/month=…/part-0.parquet"]
    SV --> STG["dbt staging views"]
    STG --> INT["int_earthquakes<br/>classes, country of USGS's place"]
    SEED["seeds: USGS regions → country,<br/>province → region, time zone"] --> INT
    INT --> FCT["fct_earthquakes<br/>(incremental)"]
    FCT --> AGG["agg_daily_activity,<br/>agg_daily_activity_local,<br/>agg_province_magnitude"]
    DIM --> AGG
    PT["provinces.csv"] --> DIM["dim_province"]
    SEED --> DIM
    FCT --> GD[("gold.duckdb")]
    AGG --> GD
    DIM --> GD
    GD -->|"read-only, closed at once"| DASH["Streamlit dashboard<br/>map, provinces, months, magnitudes"]
```

Bronze layout, one `ingest_date` (UTC) per run:

```
bronze/
  source=usgs/ingest_date=2026-11-20/20150101T000000Z_20150201T000000Z.json   one object per window
  source=usgs/ingest_date=2026-12-12/updated_20261205T000000Z_20261212T000000Z.json   changed in a week
  source=usgs/ingest_date=2026-12-12/updated_20261205T000000Z_20150101T000000Z_20201221T120000Z.json
                                     one half of a week with over 20,000 changes (only then)
  source=bmkg/ingest_date=2026-11-20/autogempa_20261120T182239Z.json         one per feed per poll
```

- **`quake-lake usgs`** fetches every event (origin time since 2015) that USGS added,
  revised or deleted from 7 days before now on (`--days N`, `--until ...`), or backfills by origin
  time, month by month (`--since 2015-01-01 [--until ...]`). **`quake-lake bmkg`**
  snapshots the three feeds. Both
  print each object as it lands, so a failure part-way shows what reached bronze.
- **`quake_lake.handler.lambda_handler`** reads `BRONZE_URI` and an optional event
  `{"sources": ["usgs", "bmkg"], "days": 7}`. It polls BMKG's three feeds first, one at a time,
  then USGS. If one feed or source fails, the rest still write their snapshots, and then the
  invocation fails, so Lambda's retries and alarms see it.

![quake-lake usgs and quake-lake bmkg writing into s3://lake/bronze on a local MinIO, then quake-lake silver rebuilding s3://lake/silver](docs/img/ingest.svg)

<sub>Real output, recorded by `scripts/render_screenshot.py` against the MinIO from `compose.yaml`.</sub>

- **Storage** is one URI: a folder, or `s3://bucket/prefix`. S3 goes through plain boto3, so
  MinIO is selected with the standard `AWS_ENDPOINT_URL_S3` variable, not a code path of its own.
- **`quake-lake silver`** rebuilds silver (`$SILVER_URI`, else `lake/silver`) from every
  bronze object; `quake-lake silver --incremental` writes the same files from the state the
  last run left and only the bronze objects of the days since
  ([why it gives the same answer](#design-decisions-and-trade-offs)):

```
silver/
  events/year=2026/month=11/part-0.parquet   one file per month of origin time (UTC)
  quarantine/events.jsonl                    each failed record: bronze key, reasons, raw record
  state/records.parquet                      what --incremental starts from (not a table to query)
```

| Column | Type | Notes |
|---|---|---|
| `event_id` | string | USGS's id, or `bmkg-<UTC origin time>` (BMKG gives no id) |
| `source` | string | `usgs` or `bmkg`: where this row's values come from |
| `time`, `updated` | timestamp (ms, UTC) | origin time; `updated` is USGS's last revision (empty for BMKG) |
| `latitude`, `longitude`, `depth_km` | double | |
| `magnitude`, `mag_type` | double, string | `mag_type` is USGS's (`mb`, `mww`, ...); BMKG doesn't say |
| `place`, `event_type` | string | USGS's `place` or BMKG's `Wilayah`; `earthquake`, `volcanic eruption`, ... |
| `bmkg_id` | string | the BMKG event this row is, or was merged with; empty if BMKG never listed it |
| `province_code`, `province`, `province_km` | string, string, double | ISO 3166-2 code and name of the province whose polygon holds the epicentre, else of the nearest province; `province_km` is 0 inside it, else the distance to its nearest boundary vertex |
| `offshore` | boolean | outside every province polygon: at sea, or on another country's land (Mindanao, Timor-Leste) |
| `bronze_key` | string | the bronze object the row came from |

- **`make gold`** (`dbt build` on the project in [`transform/`](transform/)) reads silver in
  place and builds gold into a DuckDB file, `$GOLD_DB`, else `lake/gold.duckdb`:

| Model | Kind | One row per |
|---|---|---|
| `stg_silver__events`, `stg_reference__provinces` | view | silver event; regency reference point (`provinces.csv`, read in place) |
| `int_earthquakes` | view | earthquake (other event types dropped), with magnitude and depth classes and the country of USGS's place |
| `fct_earthquakes` | incremental table | earthquake in the USGS box, with `in_indonesia` |
| `dim_province` | table | province (38), with its region, its time zone (WIB, WITA or WIT, and its UTC offset), its number of reference points and their mean location |
| `agg_daily_activity` | table | UTC day from the first to the last, Indonesian earthquakes only (count, M5+, M6+, shallow, largest magnitude) |
| `agg_daily_activity_local` | table | time zone and local calendar day, each earthquake on its province's clock, Indonesian earthquakes only (count, M5+, largest magnitude) |
| `agg_province_magnitude` | table | province and magnitude class, Indonesian earthquakes only |

Two seeds: `usgs_place_regions.csv` (which country each region in USGS's `place` belongs
to) and `province_regions.csv` (ISO 3166-2's seven regions, and each province's time zone:
18 on WIB, 12 on WITA, 8 on WIT). The tests: `unique`,
`not_null`, `accepted_values` and `relationships`, a small `accepted_range` test of the
project's own, a check that all three aggregates count each Indonesian earthquake once, and two
unit tests of the classification. `make freshness` (`dbt source freshness`, not part of the
build) checks silver's newest event; `make docs` writes dbt's docs site to `transform/target/static_index.html`, which
draws the lineage:

![dbt's lineage graph: the silver events and province sources, through staging and int_earthquakes, to fct_earthquakes, dim_province and the two aggregates](docs/img/gold-lineage.png)

(The graph was drawn before `agg_daily_activity_local` was added on 2026-12-11; it reads
`fct_earthquakes` and `dim_province`. Local days matter: on the 2026-11-21 gold, 7,497 of the
20,638 Indonesian earthquakes fall on a different calendar day locally than in UTC.)

<sub>dbt's generated docs (`make docs`), lineage view, captured with headless Chrome.</sub>

**The marts as Parquet** (added 2026-12-12). `make gold` then runs `quake-lake export-gold`
(`--gold`, default `$GOLD_DB`, else `lake/gold.duckdb`; `--out`, default `lake/gold_parquet`),
which opens gold read-only and writes each of the five marts to
`lake/gold_parquet/<mart>.parquet` (DuckDB's `COPY ... TO`), each written beside its final
name and renamed over it, so a reader never sees half a file (the five are replaced one at a
time, so a reader joining two may briefly get one from each build; on Windows, a program holding
a mart's Parquet open makes the export fail, leaving the old file); the DAG runs it as
`export_gold` after `gold`. On the 2026-11-21 gold it took 0.1 s for all five (26,781 rows
in `fct_earthquakes`, 2.3 MB), and every file read back equal to its table, rows and column
types. They are for readers that can't share the DuckDB file with the `gold` task (see the
dashboard's file lock below), and the shape Athena or BigQuery would load. With
`--out s3://bucket/prefix` (added 2026-12-12) the same files go to S3 or MinIO instead, as
`<prefix>/<mart>/part-0.parquet`, a folder per mart because an Athena table reads every file
under its location. The Glue tables in `infra/` read `<mart>/` at the gold bucket's root, so
for Athena export with `--out s3://<gold bucket>`, no prefix (with one, the upload works and
the tables stay empty; a local folder copied up is flat, and isn't read either). One `PutObject` per mart
(S3 replaces an object whole, so no temp name is needed); checked on the local MinIO with the
2026-11-21 gold: 0.3 s, and every mart read back through DuckDB's httpfs equal to its table,
rows and column types (that check wrote `<mart>.parquet`, the layout before the folders). CI puts small marts on its MinIO and
checks their row counts (`test_minio_export`). Each mart is printed as it lands; if a put
fails, that mart and the ones after it are still the last build's on S3 (or missing, on a
first export), so re-run the export. The DAG
still exports to the gold volume, where the dashboard reads.

- **`make dashboard`** (`streamlit run src/quake_lake/dashboard.py`) serves the dashboard on
  http://127.0.0.1:8501. It reads `fct_earthquakes` joined to `dim_province` from `$GOLD_DB`
  (else `lake/gold.duckdb`), or, with `$GOLD_PARQUET` set to a folder (`lake/gold_parquet`), from
  the exported marts, so it never opens the file dbt writes (same page on the 2026-11-21 gold:
  20,638 earthquakes, 2,170 M5+, 150 M6+, largest M7.8, either way), and draws four views of the same filtered rows: a map with a
  circle for each (size by magnitude, darker blue for deeper, a tooltip each), a province
  leaderboard (earthquakes, M5+, the largest), earthquakes per UTC month and per 0.1 of
  magnitude, under four headline numbers. The sidebar filters by year, minimum magnitude and
  whether to include the earthquakes USGS places in another country (off by default, as in
  the marts). Streamlit and pydeck are the `dashboard` extra (in the dev group, so `uv sync`
  installs them); `.streamlit/config.toml` keeps it on 127.0.0.1 with no telemetry.

- **`docker compose up -d --wait`** (or `make airflow`) starts MinIO, Postgres and Airflow
  3.4 (LocalExecutor: an API server, a scheduler that runs the tasks, a DAG processor). The
  DAG in [`dags/quake_lake_daily.py`](dags/quake_lake_daily.py) is unpaused and runs at
  00:00 UTC every day, catching up one run per day from `QUAKE_LAKE_START_DATE`. Its tasks
  are the steps of `make run`, then `make freshness`, on MinIO:

```mermaid
flowchart LR
    LO["latest_only"] --> BM["bmkg<br/>quake-lake bmkg"]
    US["usgs<br/>quake-lake usgs, events changed<br/>in the 7 days before the run"] --> SV["silver<br/>quake-lake silver"]
    BM --> SV
    SV --> GO["gold<br/>dbt build: models and tests"]
    GO --> FR["freshness<br/>dbt source freshness"]
    GO --> EX["export_gold<br/>quake-lake export-gold"]
    LO --> FR
```

  In a catch-up or backfill run, `latest_only` skips `bmkg` (BMKG's feeds only hold the latest events)
  and `freshness` (which compares with now); `silver` runs when `bmkg` was skipped, not when
  it failed. Every task retries twice, two minutes apart, and stops after 30 minutes; a run
  that hasn't succeeded an hour after it was queued calls a deadline alert. A task that
  fails for good and the deadline alert are logged, and posted to a chat webhook when
  `QUAKE_LAKE_ALERT_WEBHOOK` is set in `.env` (see [`.env.example`](.env.example)). The UI is at
  http://127.0.0.1:8080 (no login, local only). The stack also serves the dashboard at
  http://127.0.0.1:8502 (added 2026-12-12; 8502, so `make dashboard` keeps 8501): its own image (`docker build --target dashboard`,
  1.36 GB, the CLI's build plus the dashboard extra) reads the marts `export_gold` writes to
  the gold volume, mounted read-only, so it never holds the file the `gold` task writes. Until a
  first run has exported them, the page says gold is missing. Checked here with the image and
  `lake/gold_parquet` (the 2026-11-21 marts) bind-mounted, in headless Chrome: the same four
  numbers as `make dashboard` (20,638 earthquakes). And on the DAG's own export (2026-12-12,
  the catch-up run for 11 December, `usgs` fetched live): the page showed 20,710 earthquakes,
  2,188 of M5 and up, newest 2026-12-12 11:20 UTC, the same counts DuckDB gives for the
  exported `fct_earthquakes.parquet` in the gold volume. CI builds the image, renders the page in
  it (no export yet: the missing-gold message, not an error) and checks Streamlit's health
  endpoint.

- **[`infra/`](infra/)** is the AWS version, in Terraform (planned, never applied): the
  Lambda handler polls BMKG every hour and USGS every day into a bronze bucket; silver is
  built from bronze by `quake-lake silver` with AWS credentials (the Airflow stack is wired
  to MinIO today); `quake-lake export-gold --out s3://<gold bucket>` puts gold's marts in the
  gold bucket; Athena queries silver and the five marts through Glue tables; CloudWatch
  alarms on the function's errors and throttles and on each schedule's missed runs notify an
  SNS topic. Three small modules (`bucket`, `ingest`, `catalog`) and a
  root that wires them, with offline tests in `infra/tests/`:

```mermaid
flowchart LR
    EB1["EventBridge<br/>rate(1 hour)"] -->|"{sources: [bmkg]}"| L
    EB2["EventBridge<br/>cron, 00:00 UTC"] -->|"{sources: [usgs], days: 7}"| L
    L["Lambda quake-lake-ingest<br/>python3.12, 256 MB, 5 min"] -->|"PutObject only"| BR[("S3 bronze<br/>old versions kept 30 days")]
    L --> CW["CloudWatch Logs<br/>30 days"]
    L -.-> AL["4 CloudWatch alarms<br/>errors, throttles, a schedule's missed runs"]
    AL --> SN["SNS topic<br/>email if alarm_email is set"]
    PC["quake-lake silver<br/>(CLI, pipeline policy)"] -->|read| BR
    PC -->|rewrite| SV[("S3 silver<br/>events/year=/month=")]
    GT["Glue table silver_events<br/>partition projection"] -.->|describes| SV
    AT["Athena workgroup<br/>1 GB scan cutoff"] --> GT
    AT --> RS[("S3 query results<br/>expire after 7 days")]
    EX["quake-lake export-gold<br/>(CLI, pipeline policy)"] -->|"PutObject"| GB[("S3 gold<br/>one folder per mart")]
    GG["Glue tables, one per gold mart"] -.->|describes| GB
    AT --> GG
```

## Quickstart

Needs [uv](https://docs.astral.sh/uv/) and GNU make; Docker for MinIO. On Windows, clone into a
folder whose path is under about 110 characters, or enable long paths: dbt's `metricflow`
dependency puts a module 145 characters deep in `.venv`, and past Windows' 260-character limit
`dbt build` fails with `No module named 'metricflow_semantic_interfaces...'`.

```bash
git clone https://github.com/Julminus/quake-lake && cd quake-lake
uv sync
uv run quake-lake bmkg && uv run quake-lake usgs --since 2026-01-01   # into lake/bronze
make silver gold     # typed Parquet in lake/silver, then dbt build: lake/gold.duckdb (+ lake/gold_parquet/)
make dashboard       # Streamlit on gold: http://127.0.0.1:8501 (Ctrl+C stops it)
```

`--since 2015-01-01` fetches the whole history instead (about 2.5 minutes). The dashboard
reads `$GOLD_DB`, else `lake/gold.duckdb`, and picks up a rebuilt gold on its next rerun.
Or ask gold directly, for instance for the provinces with the most M5+ earthquakes:

```bash
uv run python -c "import duckdb; print(duckdb.connect('lake/gold.duckdb').sql('select province, count(*) as m5_plus from fct_earthquakes join dim_province using (province_code) where in_indonesia and magnitude >= 5 group by 1 order by 2 desc limit 5').fetchall())"
```

**The whole pipeline on Airflow**, with Docker only (the first `up` pulls the images it
needs, slim Airflow, Postgres, MinIO and its client, and uv, and builds the Airflow image):

```bash
git clone https://github.com/Julminus/quake-lake && cd quake-lake
docker compose up -d --wait                 # MinIO + Airflow + dashboard (:8502): the DAG starts catching up
docker compose run --rm airflow-cli dags list-runs quake_lake
```

Each day since `QUAKE_LAKE_START_DATE` (default 2026-11-20; set a recent date in `.env`) is
one run of about 10 s. Then watch it at http://127.0.0.1:8080 (the dashboard:
http://127.0.0.1:8502); `docker compose down` stops it, and `docker compose down -v` also
deletes MinIO's data, Airflow's database and gold.

### Upgrading a gold built before 2026-12-13

The province polygons added an `offshore` column to silver and to `fct_earthquakes`, which
fails on a schema change, so a lake built before them fails its next `dbt build` until silver
is rebuilt and gold gets one full refresh. Locally, once (then `make gold` as before; checked
on 2026-12-21 on a lake built with v0.1.0):

```bash
uv run quake-lake silver
uv run dbt build --full-refresh --project-dir transform --profiles-dir transform
```

In the Airflow stack, start with `docker compose up -d --wait --build` (without `--build` the
old image runs under the new DAG), then rebuild silver on MinIO and the gold volume once (not
run here). If the refresh reports a lock, a DAG run is using gold: run it again.

```bash
docker compose run --rm -w /app --entrypoint /app/.venv/bin/quake-lake airflow-cli silver
docker compose run --rm -w /app --entrypoint /app/.venv/bin/dbt airflow-cli build --full-refresh
```

Before 2026-12-12 the daily fetch missed most of USGS's
[later changes](#usgss-late-events-and-revisions). To pick them up, run `quake-lake usgs --days
N` once before rebuilding silver, with N reaching back to the backfill: `uv run quake-lake usgs
--days N` locally, or the stack's first command above with `usgs --days N` in place of
`silver` (not run there either).

`make test` runs the offline tests (recorded responses, no network).

**The AWS deployment, planned**, with [Terraform](https://developer.hashicorp.com/terraform/install)
(tested with 1.17; `infra/` asks for 1.9 or later) and
[tflint](https://github.com/terraform-linters/tflint); no AWS account is needed and nothing
is created. The first run downloads the AWS provider (about 800 MB unpacked, in
`infra/.terraform/`):

```bash
make infra-check   # fmt, validate, tflint, terraform test (mocked AWS provider)
make plan          # terraform plan of all 43 resources, with no credentials
```

With an AWS account, `terraform -chdir=infra plan` plans against it with your usual AWS
credentials. Applying it is a decision of its own: read
[`docs/aws-cost-estimate.md`](docs/aws-cost-estimate.md) and set a budget alert first. The
outputs then give `BRONZE_URI` and `SILVER_URI` for the CLI, and the policies to attach.
For the alarms to email you, add `-var alarm_email=you@example.com` (or set
`TF_VAR_alarm_email`) and click the link AWS sends; without it they only show in the
CloudWatch console, or subscribe anything to the topic in the `ingest.alarms` output.
After the first scheduled runs, check which dimension sets EventBridge publishes for the
missed-run alarms (they query both; see the alarms' design note):
`aws cloudwatch list-metrics --namespace AWS/Events --metric-name SuccessfulInvocationAttempts`.
Queries go to the `quake-lake` workgroup with `quake_lake` as the database (with the AWS
CLI, `--work-group quake-lake --query-execution-context Database=quake_lake`); none of this
has been run, since nothing has been applied.

`make backfill` fetches everything since 2015 into `lake/bronze` (about 2.5 minutes), and
`make silver` rebuilds silver from it. The CLI writes bronze to `$BRONZE_URI` when it is set,
else to `lake/bronze`, and silver to `$SILVER_URI`, else `lake/silver`; `--bronze` and
`--silver` override them. The fetch asks USGS and BMKG at their real addresses unless
`QUAKE_LAKE_USGS_URL` (the query endpoint, `https://earthquake.usgs.gov/fdsnws/event/1/query`)
or `QUAKE_LAKE_BMKG_URL` (the feeds' folder, `https://data.bmkg.go.id/DataMKG/TEWS`) is set,
as CI's whole-DAG test does; a set value must be https with a host (plain http only to
127.0.0.1, ::1 or localhost, the stand-in server's), and no query, fragment,
user:password@, bad port or whitespace (a refused value isn't printed). Each address is
checked once per run, before that source's first request, so a bad one is one error line. The fetch follows
redirects, except to anything but https (http, ftp): that fails at once, unretried. The
one exception is the stand-in's plain http, which may redirect to plain http on this machine. compose.yaml doesn't pass them to Airflow's containers, so the compose DAG
always fetches live. `make run` does a BMKG snapshot, the USGS events added, revised or
deleted in the last 7 days, silver and gold. Run dbt from the repository root (the Makefile does):
the default paths are
relative to it, and the folder `$GOLD_DB` goes in must exist.

**With MinIO instead of a local folder:** `make minio` starts it on 127.0.0.1:9000 and creates
the `lake` bucket, then `make minio-run` runs the BMKG, USGS and silver steps (gold on MinIO runs in the Airflow stack) in a container, writing to
`s3://lake/bronze` and `s3://lake/silver`. The console is at http://127.0.0.1:9001 (user `quakelake`, password
`quakelake-local`, or your own from `.env`; see `.env.example`). To run the MinIO storage
tests, set the MinIO variables from `.env.example` and `QUAKE_LAKE_MINIO=1`, then
`uv run pytest -m minio`.

## Design decisions and trade-offs

- **Bronze stores the bytes the source sent, unchanged.** It only checks that the answer has the
  shape of the real feed (a GeoJSON `FeatureCollection`, BMKG's `Infogempa.gempa`), so an HTML
  error page or a JSON error never lands as data. Parsing and typing wait for silver, so when the
  silver logic changes, it can be re-run over bronze without fetching anything again.
- **`ingest_date` is the UTC date.** A scheduled Lambda runs in UTC, and a run from a laptop in
  Jakarta must land in the same partition: the measured backfill ran at 01:58 WIB on 21
  November, which is still the 20th in UTC, so its objects are under `ingest_date=2026-11-20`.
  The library refuses a naive (zone-less) time rather than read it as the machine's local
  time; the CLI reads a `--since` or `--until` without a zone as UTC.
- **A look-back by update time, not origin time, and no watermark.** The Airflow DAG's USGS
  task asks for every event USGS added, revised or deleted from 7 days before the run on
  (FDSN's `updatedafter` with `includedeleted`, which has no end), whatever its origin time since 2015 (the Lambda handler's default is the
  same 7 days). It needs no state: re-running it the same day rewrites the same object
  (on another day silver drops the repeats), silver keeps the version with the newest
  `updated`, and the 7 days still cover six failed runs in a row before it.
  Until 2026-12-12 it asked for 7 days of origin time, which missed 82% of what USGS
  changed in the 22 days measured ([above](#usgss-late-events-and-revisions)): USGS
  lists and reviews many events here weeks later. The limits: an event USGS moves out of
  the box is not in the answer, so silver keeps the last version it had in the box (none
  of the lake's events moved out in a year, [above](#events-usgs-deletes-or-moves-out-of-the-box));
  a deletion missed by more than 7 days of failed runs stays until a `--days N` catch-up;
  more than 20,000 changes in a
  week (a mass revision; a week has had 50 to 176) are fetched in origin-time halves until
  each fits ([above](#bronze); before 2026-12-14 the query failed with USGS's reason). Each
  refusal costs a quick 400 and two smaller requests, and the pieces are stored only once all
  have arrived and are GeoJSON, so a failed request or a bad answer stores none and the next
  run asks again from the whole window (a storage write failing part-way can leave some
  pieces; a re-run of a day that splits differently leaves both sets; silver keeps one of
  each event either way). Every piece is held in memory until all have arrived: offline,
  the whole catalogue changed at once peaked at 112.4 MiB of the Lambda's 256 MB, and 60%
  of it is reached at about 1.6 times today's catalogue if the cuts fall badly
  ([above](#bronze); not run on Lambda itself); changes to events before 2015
  are left out, as the backfill leaves them.
- **An event USGS deletes leaves silver; it isn't flagged.** The deleted version has the
  newest `updated`, so it wins like any revision, and silver then drops the event, before the
  BMKG merge (a BMKG event matched to it stands on its own again). Gold mirrors silver:
  `fct_earthquakes`' clean-up hook deletes the ids silver no longer has, and no mart keeps
  history, so a flag would only add a column every model and the Glue tables must filter on.
  A deleted row is not validated (only its id and `updated` are read), so an odd deleted
  record can't be quarantined while the live version stays; the ids it lists leave with it;
  and a bronze whose every event is deleted is refused like an empty one. Bronze keeps every version, deleted or not, and a live version after the deletion brings
  the event back. Only the update-time query asks for deletions; a monthly backfill doesn't
  need them, since the deletion already in bronze stays the newest version.
- **BMKG must be polled often, and first.** Its feeds only hold the latest events: `autogempa`
  just one, and in the recorded snapshot the 15 felt events span about 2.5 days and the 15
  M5.0+ events 22 days. Events that scroll off between polls are gone. So the handler polls
  BMKG before USGS, isolates every feed, and takes `sources` in the event: `infra/`
  schedules BMKG hourly and USGS daily, as separate invocations. The Airflow DAG
  polls BMKG once a day, which sees every felt event only while no more than 15 happen in a
  day (the recorded 15 spanned 2.5 days; an aftershock swarm can exceed it). A slow USGS can't be bounded by `fetch()`
  alone: its 60 s timeout applies to each wait on the socket, not to the request, so a server
  that answers slowly and then stalls can hold a run for many minutes (a stalled 503 with
  `Retry-After: 60` on all four attempts: 4 × (60 + 60) s plus 3 × 60 s, 11 minutes), and
  one that drips bytes has no limit. The Lambda timeout is the real cap, which is why
  nothing perishable runs after USGS.
- **Standard-library HTTP, boto3 as the only dependency.** The Lambda runtime already has boto3,
  so the deployment package is just `src/`. Retries cover network errors and HTTP 429, 500,
  502, 503 and 504, with exponential back-off (1, 2, 4 s), and honour a numeric `Retry-After`,
  capped at 60 s. Any other status fails at once with the server's reason. Responses are asked
  for gzipped and decoded in `fetch()`.
- **Sequential requests.** A full backfill is 143 requests and under 2.5 minutes, so
  concurrency would only add load on a free public service.
- **The backfill stops at the first failure; BMKG doesn't.** A backfill is cheap to re-run: on
  the same UTC day it overwrites the same keys, except the last, partial month, whose new
  object lands next to the old one (silver deduplicates). A stop is easy to see. A BMKG feed
  that isn't snapshotted now may be gone later, so `quake-lake bmkg` and the handler go on to
  the next feed and fail at the end.
- **Writes can't be half-seen.** A local write goes to a temp file unique to that call and is
  renamed over the key, so a reader sees the old object or the new one (tested with four
  concurrent writers on Linux). On Windows, a second writer or an open reader of the same key
  makes the rename fail instead; bronze keys carry a timestamp, so that needs two runs in the
  same second. S3 puts are atomic by design.
- **Silver is rebuilt from all of bronze on every run.** That makes it idempotent by
  construction: the same bronze gives the same bytes, an event USGS revises replaces its older
  version, and a BMKG event that USGS only lists a day later is merged on the next run, with
  no state to keep. A bronze without one valid record is refused rather than rebuilt from:
  a mistyped URI, or a folder of error pages, would otherwise delete every partition. A
  bronze that has lost most of its objects is not caught: silver mirrors whatever bronze
  holds. A month a rebuild leaves empty is deleted, so an event whose origin time
  moves across a month boundary isn't left in two files. The cost is reading every bronze
  object each time: 147 objects take under a second locally, but an hourly BMKG schedule adds
  about 26,000 small objects a year, which on S3 means as many GET requests per run.
  `--incremental` (next point) is the upgrade; the full rebuild stays the default. A reader
  during a rebuild can see some months old and some new.
- **Incremental silver replays the full rebuild's steps, not a merge into silver's
  partitions** (`quake-lake silver --incremental`, 2026-12-13). A late revision or a
  deletion arrives in a new bronze object for an old event, so new objects can't be merged
  by date, and silver's own rows have lost what the merge needs: every id an event has had,
  the deleted events (a refetched older version must not bring one back), the BMKG rows
  folded into USGS ones (they stand alone again if USGS deletes their match). So every run
  also writes `state/records.parquet`. A bronze key carries the UTC day it was fetched
  (`ingest_date=`), so every day before bronze's newest is closed: nothing new should land there (if
  something does, the run notices, below).
  For the closed days' objects the state holds the newest row of each event id, deleted
  and renamed ids included, from before the rename, deletion and BMKG steps; their
  quarantine entries; a digest of the closed keys; the bronze URI; and a hash of
  `silver.py`, the box and the Python, pandas, pyarrow, numpy and pandera versions (the
  quarantine quotes Python's error messages). `--incremental` reads the state and the open days'
  objects (the newest day the last run saw, which may have grown, and every day since) and
  runs the same code from the deduplication on. Keeping one row per id is safe because
  "newest" is a total order (`updated`, then fetch time, then key, then place in the
  object), so the newest of each group's newest is the newest of all. Two details had to
  change: a BMKG event tied exactly with two USGS events (same time gap, same distance) was
  matched by row position, which depends on what a run read, and now by event id (the
  local lake's silver came out byte-identical); and quarantine entries are put back in
  listing order. It falls back to a full rebuild, and prints why, when the state is
  missing, unreadable, from other code or another bronze, or a closed day gained or lost an object (a
  fetch that ran past midnight UTC, a restore). Not caught: an object rewritten in place
  under a closed day. A key carries its fetch time (BMKG, the daily USGS fetch) or its
  month and the run's day (backfill), so that takes a backfill started before midnight
  UTC, re-run the same day, still writing after another fetch has opened the next day and
  an incremental run has closed it; a full rebuild reads it. The closed days' quarantine entries live in the
  state's Parquet footer, which pyarrow refuses past 100 MB (then every run rebuilds in
  full; about a year of 1,000 bad records a day). A failed write of the state fails the
  run, after the events and quarantine are written; the old state still fits bronze.
  Until 2026-12-14 the province step and the writes still covered every event, which is why
  it was no faster on that day's lake ([results](#silver)). Now (S12q) two steps skip what
  didn't change, and the files are still byte-identical to a full rebuild's:
  - **The province step runs only for places the state has no province for.** Beside each
    closed row the state keeps the province silver gave its latitude and longitude, so a run
    computes the events whose newest row is in an open day (and any place new to silver)
    and looks the rest up. That is exact only if the step gives a point the same answer
    whatever points share its batch. The nearest-vertex search used a BLAS matrix product,
    whose rounding may depend on the batch (it didn't here, but BLAS doesn't promise it), so
    the choice was between a test that it holds on today's data and a computation that
    doesn't depend on the batch. It is the second: the product now only shortlists, the
    best vertex and, for a point with a rival within 1e-12 (the product's error is under
    1e-15; a vertex two provinces share is an exact tie), every vertex that close; those
    are recomputed one multiply and add at a time, which numpy rounds the same for an
    element in any array, and the largest wins, the first on ties. A test perturbs the
    product by up to 1e-15 at a point whose nearest vertex Aceh and Sumatera Utara share:
    the old search flips between them, the new one doesn't. On the 26,925 real events the
    columns are identical whole, shuffled, one point at a time and in batches of 7, 255,
    257 and 1,000, and a full rebuild is byte-identical to the old code's silver. The
    fingerprint now also covers the polygon files and what sin, cos and arccos give on this
    machine: a digest of their outputs over fixed grids (contiguous float64 like the step's,
    an odd length so a vector loop's tail runs, every radian the box holds, arccos densely
    near 1), plus numpy's dispatch table as it comes. Outputs, not version strings: on
    Windows arccos runs the C runtime's acos, and a monthly update can replace that DLL
    without changing any version Python reports, while on Linux the kernel version (which
    doesn't decide libm's results) would have forced a full rebuild at every host update. So
    a state never mixes provinces computed by different maths code, as far as the grids can
    tell (a change that moves no bit on them isn't seen). Two reviews shaped this: the first
    found `opt_func_info(signature="dd")` matches nothing (the regex sees one type letter),
    the second that the version strings missed Windows' monthly updates and that raising on
    an unexpected dispatch table (experimental API) would stop even a full rebuild; a test
    checks two processes get the same fingerprint, so runs don't fall back every time.
  - **Only the months whose bytes changed are rewritten.** An incremental run reads each
    month's file back (a GET; on S3 cheaper than the PUT it saves) and puts only those that
    differ; not digests kept in the state, which a run that failed after its writes would
    leave describing older files. A full rebuild still writes every month.
- **Validate first, then deduplicate.** Every row is checked before duplicates are resolved,
  so a broken revision (a magnitude of 99, say) goes to quarantine and the last good version
  stays in silver. Checks: coordinates inside the box USGS is queried with (BMKG covers a
  wider area; its events outside the box are quarantined, so both sources cover the same
  area), depth from -10 to 800 km, magnitude from -2 to 10 or missing, required fields
  present, numbers that are finite, text that has a UTF-8 form, and an origin time from 1900 to an hour after the fetch (the fetch time is in
  the bronze key, so the check gives the same answer on every rebuild; a WIB time read as
  UTC would be 7 hours late). Quarantine keeps the raw record, so a rule that was too strict
  can be fixed and the record recovered by the next rebuild, with nothing fetched again.
- **USGS's row wins a cross-source match, and `bmkg_id` keeps the link.** USGS's events are
  reviewed and carry stable ids; BMKG's feeds have no ids and its magnitudes run higher on
  the same events (above). Merging is one to one and closest in time first, so in an
  aftershock swarm two BMKG events can't both claim one USGS event (being greedy, it can
  leave a pair unmerged that a global assignment would match, in a three-way near tie). Time
  is the tolerance that tells events apart: within 10 s, distinct USGS events 50, 100 or
  150 km apart number 6 pairs each, against 20 at any distance.
- **USGS ids can change; BMKG's are made up.** USGS sometimes gives an event a new preferred
  id and lists the old one in `ids`, so a row is dropped when a newer row lists its id. BMKG
  has no ids, so silver names a BMKG event by its origin time: a revised time would make a
  second event. That hasn't happened yet: the 25 events in both the recorded snapshot
  (2026-11-20) and the next day's had the same times, places and magnitudes.
- **Provinces from bundled, simplified polygons (since 2026-12-13).** No source of
  province boundaries with a license for this repository has the 38 provinces of 2022:
  OCHA's ADM1 (HDX, reviewed 2025) and geoBoundaries' OpenStreetMap release (2017) both
  have 34, and GADM forbids redistribution. Papua's new provinces are made of whole
  regencies, though, so `scripts/build_province_polygons.py` builds them from OCHA's 522
  regencies (CC BY 3.0 IGO, via geoBoundaries, pinned by commit and SHA-256): each regency
  takes its province from `provinces.csv` (the 2022 split applied), they merge into 38
  provinces, which are simplified together at 0.01 degrees (about 1.1 km; GEOS coverage
  simplification, so neighbours keep one shared border), islands under 1 km² are dropped
  (3,909 of 5,130 islands, 0.04% of the area, which counts the lake regencies as land; the
  area was taken without the cos(latitude) factor, which changes no island's side of 1 km²
  in the committed file), edges are cut to at most 0.05 degrees and coordinates rounded to
  0.001. The result, `src/quake_lake/provinces.json`, is 442 KB
  (142 KB gzipped) with 1,226 rings and 30,344 vertices. It is committed, not downloaded at
  build time, so silver needs no network and gives the same answer everywhere; the ingest
  Lambda's zip carries it too (it zips `src/`), about 140 KB more.
  Point in polygon is numpy (an even-odd test over each province's rings), so silver gains
  no dependency: shapely isn't installed, and DuckDB's spatial extension is a download.
  **The offshore rule:** an event outside every polygon gets the province with the nearest
  boundary vertex, `province_km` the distance to it (vertices are at most 5.5 km apart, so it
  overstates the distance to the coast by up to about 2.8 km), and `offshore = true`.
  That covers the sea, the dropped islets and land in other countries (an event in
  Mindanao gets Sulawesi Utara, about 200 km away); whether it counts as Indonesian is still
  gold's rule (below). The limits: an event within about 1 km of a coast may land on the
  wrong side of the simplified line (Jayapura's own coordinate is 1.6 km "offshore"), and the
  nearest province at sea is a convention, not a sea border. `provinces.csv` stays: it
  names the provinces, `dim_province` counts its reference points, and a test checks the
  two files have the same 38.
  The new `offshore` column changes `fct_earthquakes`' columns, and the fact fails on a
  schema change (`on_schema_change='fail'`), so a gold built before it needs one
  `dbt build --full-refresh` (the local lake had it on 2026-12-13; for the Airflow stack's
  gold volume, see [upgrading](#upgrading-a-gold-built-before-2026-12-13)).
- **Every event type stays in silver.** USGS lists one volcanic eruption among the 26,769;
  silver keeps it as `event_type = volcanic eruption`, and gold's `int_earthquakes` drops it.
- **The country list is a seed, not code.** The box USGS is queried with reaches the
  Philippines, Timor-Leste and Papua New Guinea, so gold reads the country from USGS's own
  `place` ("... of Sarangani, Philippines", or a region such as "Banda Sea") and looks it up
  in `transform/seeds/usgs_place_regions.csv`. An event is Indonesian unless that country is
  another one. To change which regions count, edit the CSV and rebuild. Limits: it is the
  country of the nearest town on USGS's list, not of the water or land the event is in, so
  an event 10 km from Sangihe's reference point can be "214 km S of Sarangani,
  Philippines" (449 foreign-placed events were within 50 km of an Indonesian reference
  point in S9, above); a sea or region with no single country counts as Indonesian; BMKG-only
  events have no USGS place and count too (all 13 so far name an Indonesian town, and every
  BMKG event of M5 or more matched a USGS event, whose place then decides). A region the
  seed doesn't know yet counts as Indonesian, and a `relationships` test warns about it on
  every build; a country code the YAML doesn't list warns too, without failing the build (a
  typo such as `id` would make the 19,430 events USGS places in Indonesia foreign). A
  distance rule ("within 50 km of a reference point is Indonesian") would fix Sangihe and
  break the Timor-Leste border, so the upgrade is territory polygons, not another
  threshold. The province polygons settle it on land (`offshore = false` is almost always
  Indonesian land: within about 1 km of the land borders with Timor-Leste, Sabah and Papua
  New Guinea the simplified line can fall either side) but not at sea, where 85% of the
  events are.
- **The fact keeps every earthquake; the aggregates count the Indonesian ones.**
  `fct_earthquakes` has all 26,781 earthquakes in the box with `in_indonesia`, so a question
  about the whole region still has the data, while the daily and province marts answer for
  Indonesia only.
- **Incremental by row hash.** Silver is rebuilt in full every run, so there is no
  "loaded since" column to filter on, and events also leave silver (a BMKG event merged into
  USGS a day later, an id USGS replaced). `fct_earthquakes` hashes every row
  (`md5(to_json(row))`), rewrites only the rows whose hash is new (`delete+insert` on
  `event_id`), and a post-hook deletes the ids silver no longer has. Like silver's refusal of
  an empty bronze, that delete does nothing when `int_earthquakes` is empty, so `dbt run
  --empty` (which leaves the views empty) can't wipe the table; the limit is that the last
  earthquakes can't leave (if silver had no earthquakes left, the fact would keep its old
  ones, while a full refresh would be empty). The tests check that an incremental run equals a
  full refresh after a revision, a rename, a merge, a new event, a USGS change that leaves
  `updated` alone and a revised BMKG-only event (which has no `updated`), and that `--empty`
  and the run after it leave the table alone; so did a real fetch (above, with no event
  leaving silver). At 27,000 rows it saves no time, since it still reads all of silver; it
  pays once silver is read incrementally too and the fact is large, or when each write costs
  money.
- **The province table is read in place.** `stg_reference__provinces` reads
  `src/quake_lake/provinces.csv`, the file silver uses, as a dbt source, so the two can't
  drift apart; the regions come from a separate seed, and a `not_null` test on
  `dim_province.region` catches a province missing from it.
- **Days are UTC days, with a local-day mart beside them.** Indonesia spans three time
  zones (WIB, WITA, WIT), so a "local day" depends on the province: the fact's columns end
  in `_utc` and `agg_daily_activity` counts UTC days, while `agg_daily_activity_local` puts
  each earthquake on its province's clock (since 2026-12-11). Each zone's first and
  last local days are partial, because the data starts and stops at UTC midnight.
- **No dbt packages, no telemetry.** The one test dbt doesn't ship, `accepted_range`, is a
  few lines in `transform/tests/generic/`, so there is no `dbt deps` step that needs the
  network; dbt's anonymous usage statistics are off in `dbt_project.yml`. dbt Core 1.12 is
  used because dbt-duckdb is a Core adapter (`dbt --version` notes that v2 exists).
- **pandas, pyarrow and pandera only where they're needed.** The CLI imports them only for
  `silver`, so the ingest commands start as fast as before, and the Lambda handler never
  imports them; its bundle is still just `src/` on the runtime's boto3. The CLI image
  carries them all, and dbt too (1,183 MB); the Airflow image builds the same virtualenv
  against its own Python, with `transform/` next to it.
- **The dashboard reads the fact, not the aggregates.** One query (every earthquake with its
  province, 26,815 rows in 0.04 s) and pandas does the rest, so one set of filters drives
  every number on the page: `agg_daily_activity` can't be filtered by magnitude, and
  `agg_province_magnitude` not by year. The aggregates stay for SQL, and a test checks that
  the dashboard's province and month counts equal theirs on a gold dbt built. At this size
  the browser gets every point; at millions, the map would need a hexagon layer or a sample.
- **The dashboard opens gold read-only and closes it at once.** DuckDB lets one process
  write a file or others read it, not both: with a reader holding `gold.duckdb` open, `dbt
  build` failed here with "The process cannot access the file because it is being used by
  another process". So the dashboard reads in one go and keeps the rows in Streamlit's
  cache until the file's modification time changes, which also makes a rebuilt gold show up
  on the next rerun. What's left is the read itself: a dbt run that starts during those
  hundredths of a second fails (run it again), and a dashboard that reads while dbt is
  writing says so and asks for a reload.
- **Airflow runs the CLI, from a virtualenv of its own.** Every task but `latest_only` is a
  `BashOperator` calling `/app/.venv/bin/quake-lake` or `/app/.venv/bin/dbt`, the commands
  `make run` and `make freshness` use, so a task fails when its command exits non-zero
  (`quake-lake` with a one-line `error:`, dbt with its summary) and can be re-run by hand
  the same way. The pipeline's virtualenv is built against the Airflow
  image's Python from `uv.lock`, so Airflow's pinned dependencies and dbt's never have to
  agree; Airflow itself is the slim image (core and the five providers it requires,
  `standard` among them) plus its two Postgres drivers, at the versions Airflow's
  constraints pin. The cost is the image: 2.19 GB as `docker images` reports it, against
  1.11 GB for slim Airflow alone. It was 3.18 GB until uv's download cache (987 MB) was
  kept out of it with a build cache mount: the Airflow base image puts `UV_CACHE_DIR` in
  `/tmp`, inside the layer.
- **Catch-up fills missed days, a backfill any past ones; the 12-year history is one
  fetch.** `catchup=True` makes a run for every day since the last scheduled run, or since
  the start date on the first `up` (the PC was off, Airflow was down; a gap before the last
  run isn't refilled), and since each run fetches what USGS changed from 7 days before its
  date on, a USGS gap of any length closes run by run (BMKG events that scrolled off its
  feeds meanwhile are
  gone). The cost is bronze: a catch-up run for an old date gets every change from a week
  before that date up to now, not one week's worth, so a long gap writes many large, mostly
  repeated objects, and silver re-reads all of bronze on each run (slower, still correct). Airflow's own backfill (`docker compose run --rm airflow-cli backfill create
  --dag-id quake_lake --from-date ... --to-date ... --max-active-runs 1`) runs any past
  days the same way, measured above; `--max-active-runs 1` matters, see the next point.
  To redo a day that has a run, clear that run; a run triggered for a
  past time fetches the changes from a week before that time, not from a week before the
  moment it was triggered,
  but before the start date Airflow creates no tasks and marks the empty run a success.
  Neither is how to
  load 2015 to today: about 4,350 daily runs would each rebuild silver from all of bronze,
  so the history is `quake-lake usgs --since 2015-01-01` (143 monthly requests,
  2.5 minutes; `docker compose run --rm ingest usgs --since 2015-01-01` on MinIO), and the
  next run builds on it. The start date is `QUAKE_LAKE_START_DATE` (a date, read as 00:00
  UTC; a time with an offset is converted to UTC), else 2026-11-20: a fixed default, so the later someone starts the stack without
  setting it, the more catch-up runs there are (one per day, about 10 s each).
- **One run at a time.** Silver is rebuilt from all of bronze and gold is one DuckDB file,
  so two runs at once would race; `max_active_runs=1` queues them. The limit: Airflow 3
  counts a backfill's runs against the backfill's own `max_active_runs`, which from the
  CLI or the REST API is 10 unless `--max-active-runs` sets it (the UI's form starts at 1).
  Without it, a 2-day backfill here started both runs at once, and the second's `gold`
  failed on DuckDB's file lock (a DuckDB file open for writing can't be opened by another
  process) and succeeded on its retry 2 minutes later
  ([`backfill-overlap-s10.log`](docs/results/backfill-overlap-s10.log)). With
  `--max-active-runs 1` the backfill's runs queue, but they can still overlap a scheduled,
  catch-up or manual run, so start a backfill when no other run is queued or running, early
  enough to end before 00:00 UTC (about 10 s a day); a one-slot pool on silver, gold,
  freshness and export_gold is the fix if that's not enough. Airflow refuses a second backfill of the DAG
  until the first is marked complete.
- **The data-quality checks are dbt's, in two places.** `dbt build` runs the 52 data tests
  between the models, so a failing test stops the marts downstream of it from being
  replaced (a `dbt run` followed by `dbt test` would publish first and check after); then
  `dbt source freshness` fails the latest run when silver's newest event is 7 days old.
  Silver's own checks (pandera, quarantine) run inside the silver task. Quarantined records
  don't fail a run: they are kept and counted, not lost.
- **Retries, timeouts and a deadline instead of an SLA.** Each task retries twice, 2 minutes
  apart (a BMKG or USGS outage, MinIO restarting), on top of `fetch()`'s own retries, and
  stops after 30 minutes (a stalled USGS request can take 11, above). Airflow 3 removed
  SLAs; their replacement is a deadline alert, still marked experimental: a run that hasn't
  succeeded an hour after it was queued calls `missed_deadline` in
  [`plugins/quake_lake_alerts.py`](plugins/quake_lake_alerts.py), which logs an error in
  the scheduler's log (on 3.4.1 also in a log file of its own under
  `logs/executor_callbacks/`), and posts it to the alert webhook if one is set (next bullet).
  Airflow clears a run's deadline only when the run succeeds, so a run that failed early
  is still reported when its hour is up: its data isn't there either.
  The callback lives in a plugin module because Airflow stores it as an import path and a
  DAG file can't be imported by name.
- **Alerts to a chat webhook, off by default** (added 2026-12-13). Every task's
  `on_failure_callback` (`task_failed`, same module) runs once the task has used up its
  retries (a try that will be retried calls `on_retry_callback`, which isn't set), and logs
  the DAG, task, try number, run id and Airflow's link to the task's log. When
  `QUAKE_LAKE_ALERT_WEBHOOK` is set, it and the deadline callback (which adds how long ago
  the run was queued) also POST `{"text": message}` there, with the standard library's
  `urllib`, a 5-second timeout on the connection and each read (not on the DNS lookup), no
  retry, and no redirects: a 3xx is logged as a failed alert, because urllib would turn a
  redirected POST into a body-less GET that can answer 200 (give the final `https://` URL). That is the payload of a Slack incoming
  webhook, a Discord webhook with `/slack` on the end and Mattermost's, and ntfy takes it
  with its template parameters (`?tpl=yes&m={{.text}}`): all from their docs, none tried
  here (the live check below used a local receiver). Unset, nothing leaves the machine. A failed POST never fails or
  retries the task: it logs a warning with the error's type and HTTP status only, since
  some errors' text quotes the URL, which is a secret. Every Airflow container has the
  variable, so the tasks' own commands (`quake-lake`, dbt) inherit it too; neither prints
  its environment. Plain callables rather than
  Airflow's `BaseNotifier`: the deadline callback must be an import path anyway, the
  messages need no templating, and the module stays importable (and tested) without
  Airflow. No email: that would need an SMTP server and credentials in the stack.
- **LocalExecutor, no Celery.** The scheduler runs the tasks as its own subprocesses, so
  there is no Redis and no worker container; a run takes about 10 s of work a day. The
  official compose file adds Redis and a Celery worker (and Flower, behind a profile) for
  capacity this pipeline doesn't need, and a triggerer, which no task here uses. The task
  processes call the API server, so on `docker compose up` the scheduler waits for it to
  be healthy (a task started before it fails and spends a retry; after a Docker restart,
  containers start in no set order, so that can still happen); Postgres and MinIO restart with Airflow's
  services (`restart: unless-stopped`) after a crash or a Docker restart, since without
  them the scheduler only restart-loops and no run, and no deadline alert, happens.
- **Gold reads silver from MinIO; gold itself stays a file.** dbt's `minio` target
  (`DBT_TARGET=minio`, set in `compose.yaml`) loads DuckDB's httpfs extension, installed
  into the image at build time, and passes the CLI's MinIO variables as a DuckDB S3
  secret, so the same models read `s3://lake/silver/...` in place. `gold.duckdb` lives on
  a Docker volume next to the scheduler, since DuckDB writes a local file; since
  2026-12-12 the DAG also writes the marts as Parquet beside it (`export_gold`), to the
  volume, not to MinIO (`export-gold --out s3://...` can; the dashboard reads the volume).
- **No login, 127.0.0.1 only.** The UI and API run with Airflow's simple auth manager in
  "everyone is an admin" mode, and like MinIO's ports they bind to the loopback address.
  The Postgres password and the API token secret are local defaults (the secret can be set
  with `AIRFLOW_JWT_SECRET` in `.env`). Loopback keeps other machines out, not a web page
  in your own browser (DNS rebinding), and the API can trigger runs and read logs. None
  of this is a deployment.
- **CI runs the DAG's tasks in the Airflow image on a recorded day.** The `airflow` job runs
  the DAG tests in the image (with `QUAKE_LAKE_AIRFLOW=1`, so a broken Airflow fails them
  rather than skipping them), loads httpfs in a container with no network, then runs
  `silver`, `gold` and `freshness` with `airflow tasks test` on the Palu fixture in MinIO
  (nothing fetched): silver must write the fixture's 81 events to S3, gold must read them
  back through httpfs and pass dbt's tests, and freshness must fail, since the day is from
  2018; the test of the USGS command renders its template. Last, it checks that Airflow 3.4
  built its async engine on asyncpg (3.4 prefers psycopg 3 when it is installed; the image
  has psycopg2 and asyncpg, as compose.yaml's URL expects) and can query Postgres with it,
  and that the API server starts and reports healthy.
- **CI runs the whole DAG, fetch included, with no network.** The `airflow` job starts
  [`tests/dag_test.sh`](tests/dag_test.sh) in the background right after its one image build
  (until 2026-12-14 a `dag-test` job built the same image again), in the Airflow image under
  `docker run --network none`, while the steps above use compose's stack; a last step waits
  for it and fails the job on its exit code. In it, [`tests/stub_sources.py`](tests/stub_sources.py) answers on 127.0.0.1 with the
  recorded BMKG feeds and the recorded daily USGS query (`QUAKE_LAKE_BMKG_URL` and
  `QUAKE_LAKE_USGS_URL` point the fetch at it), then `airflow dags test quake_lake 2026-12-14`
  runs every task in one process on SQLite, as a manual run, so `latest_only` lets `bmkg`
  through. The job checks that the run and all 7 tasks succeeded, that the stub got exactly
  the 3 feeds and 1 query (asking for the 7 days before the logical date, deletions
  included), silver's log lines (94 records read, 2 repeats dropped, 1 BMKG event merged
  into USGS's, 91 events written) and the rows: 91 in `fct_earthquakes`, and 38, 91, 99, 239
  and 36 in the 5 exported marts. `freshness` is marked successful, not run: it compares silver
  with the clock, and the recordings are weeks old (the `airflow` job checks that it fails).
  On its first green run, as a job of its own, it took 1 min 39 s, 60 s of it building the
  image; `dags test` itself 19 s (the run 14.7 s). Inside the `airflow` job it costs no extra
  build and finishes while the compose steps run (`dags test` 15 s). It needs Airflow 3.4.1: 3.3.2's `dags test` ended in a
  traceback and a non-zero exit once a DAG with a deadline alert succeeded
  ([apache/airflow#73428](https://github.com/apache/airflow/issues/73428)). A `dags test`
  run logs no queued time (`queued_at: None`) and is over long before the hour, so the
  deadline alert never fires here. The callbacks' own tests run on 3.4.1, and both alerts
  were seen reaching a webhook from the compose stack on 3.4.1 by hand, with the deadline
  edited to 30 s ([`alerts-s12u.log`](docs/results/alerts-s12u.log), 2026-12-14), not in CI.
- **CI runs the DAG's failure path too, with USGS answering 503** (since 2026-12-15). Next to
  that run, the `airflow` job starts `tests/dag_test.sh` a second time, in a container of its
  own, with `STUB_FAIL=usgs`: the stub answers every USGS request with 503 and `Retry-After:
  0` (so the fetch's own 4 attempts don't wait 1, 2 and 4 s) and takes POSTs on `/alert`,
  where `QUAKE_LAKE_ALERT_WEBHOOK` points. The DAG waits 2 minutes between tries, so a
  cluster policy mounted into that container only,
  [`tests/fast_retries/airflow_local_settings.py`](tests/fast_retries/airflow_local_settings.py),
  sets the delay to 1 s; the DAG file, its 2 retries and every other run are unchanged (the
  DAG tests still check the 2 minutes), and the script fails if `dags test` takes 2 minutes
  or more, which it would with the policy not loaded. The checks: the run failed, with
  `latest_only` and `bmkg` successful, `usgs` failed and the 4 tasks after it
  `upstream_failed`; Airflow's metadata holds tries 1, 2 and 3 of `usgs`; the stub got 12
  USGS requests (3 tries of 4 attempts), all answered 503, and the 3 BMKG feeds once each;
  exactly one alert arrived, `quake_lake task usgs failed for good (try 3) in run <the
  run's id>`, with the log link for try 3; and bronze holds BMKG's 3 objects and nothing
  from USGS, with no silver, no `gold.duckdb` and no Parquet export. On its first green
  run `dags test` took 17 s (the run 12 s). The `airflow` job took 3 min 15 s, against 2 min
  21 s to 3 min 6 s for the 4 runs before this test: its last step still finds both results
  waiting, but a second Airflow container now shares the runner with the compose steps. Writing it found one thing in the stub, not in the
  pipeline: Python 3.12's request log escapes backslashes, so an alert logged through it
  came back with a literal `\n`; the stub writes alert bodies itself.
- **Terraform: plan only, and a plan needs no AWS account.** Nothing is applied (no cloud
  spend without a decision). With `plan_without_credentials=true` the provider gets
  placeholder keys and skips its start-up calls (checking the keys, looking up the account);
  a plan of a new deployment makes no other API call, since nothing exists to read back.
  The limit: only AWS can say whether an apply would work (a quota, a policy AWS rejects, a
  name already taken), and state is a local file until a backend is set up.
- **The Lambda may write bronze and nothing else.** Its role allows `s3:PutObject` on the
  bronze bucket and writing its own log group: no list, read or delete, so neither a bug nor
  someone holding the role can delete bronze, and since bronze is versioned an overwrite
  can be undone for 30 days. Silver and dbt are not Lambdas: pandas, pyarrow and dbt don't
  fit a zip of `src/` on the runtime's boto3, which is what the handler was built for.
  `quake-lake silver` runs anywhere with AWS credentials and the `pipeline` policy (read
  bronze, rewrite silver); the Airflow stack and dbt's `minio` target are wired to MinIO
  for now.
- **One function, two schedules.** EventBridge invokes it hourly for BMKG and daily for
  USGS, each with its own event, so a stalled USGS request can't make an hourly BMKG poll
  late. EventBridge invokes it asynchronously, and a failed invocation is retried twice,
  about 1 and 3 minutes later (Lambda's default, set explicitly so a test holds it).
  `fetch()`'s own retries span about 7 s; these outlast a short BMKG outage, and BMKG's
  feeds forget. The cost: the handler fails only after writing every feed that worked, so
  a retry writes those again (about 10 KB; silver drops the repeats). A first version
  turned retries off to avoid that; a review pointed out it traded a lost snapshot for
  10 KB. The 5-minute timeout is the cap on a stalled request (see "BMKG must be polled
  often, and first"); a run takes about 1 to 4 s.
- **Alarms for a run that fails and for a run that never happens.** For a scheduled
  ingest the worse failure is the silent one: a rule disabled or deleted, or the function's
  permission gone, raises no error anywhere, and BMKG's feeds forget what wasn't fetched.
  So besides an alarm on the function's `Errors` (one in an hour; the handler fails when
  any feed or source does), each schedule has its own alarm on EventBridge's
  `SuccessfulInvocationAttempts` for its rule: BMKG's goes off after 2 hours without a
  handoff to the function, USGS's after 25 (a day plus an hour's slack). An hour with no
  handoff publishes nothing, and CloudWatch fills as few missing points as it can with
  "breaching", looking further back for real ones, so the alarm would fire some
  undocumented time later; `FILL` makes each empty hour a real 0 (a review
  caught this). Which dimensions AWS publishes that metric under is not known here: AWS's
  metric table lists the attempt metrics with `EventBusName` and `RuleName`, while the
  older `Invocations` is documented with `RuleName` alone for default-bus rules, and
  CloudWatch only matches the exact set. So each alarm queries both and alarms on
  `FILL(by_rule, 0) + FILL(by_bus_rule, 0)`: a set AWS never publishes adds 0, and one
  published twice only doubles a count compared with 1 (a second review caught this). The
  price is a second metric per schedule alarm. BMKG's 2 hours have a side effect: one
  missed run can raise ALARM and then OK minutes later, since the window is empty from the
  next run's start until its metric lands. That is kept on purpose: a missed BMKG run
  loses its events for good (its feeds hold only the latest ones), so one miss should
  notify. `Throttles` has an alarm too: Lambda retries a throttled asynchronous event
  for up to 6 hours and then drops it without an error, and this alarms at the first
  throttle, before anything is lost. Errors and
  throttles are per function (Lambda's metrics can't tell which schedule invoked it),
  missed runs per rule. All four notify one SNS topic, on alarm and on recovery; an email
  subscription exists only when `alarm_email` is set (none is committed). Not watched: a
  run that succeeds but writes little (the handler fails rather than skip a feed), and the
  alarms themselves; after an apply each schedule's alarm is in ALARM until its first run.
  CloudWatch bills $0.10 a month per metric an alarm reads: $0.10 for each function alarm,
  $0.20 for each schedule's, $0.60 in all without CloudWatch's 10 free alarm metrics, the
  biggest line of the as-deployed estimate.
- **Partition projection, not a crawler.** The Glue table computes silver's
  `year=/month=` partitions from its properties, so a new month needs no crawler run and no
  `MSCK REPAIR TABLE`. The cost is the range: Athena sees 2015 to 2035 (`silver_years`),
  and a query without a `year` filter considers all 252 months, data or not, which is most
  of an Athena query's cost here if each costs an S3 LIST, as the
  [cost estimate](docs/aws-cost-estimate.md) assumes. AWS advises against projection when
  over half the projected partitions are empty; 109 of the 252 are today, and the share
  falls every month. `tests/test_infra.py` checks that the table's columns are silver's,
  in order.
- **IAM policies are `jsonencode()`d.** With `aws_iam_policy_document` data sources, a
  mocked provider returns made-up JSON, so the tests couldn't read what a policy grants;
  as plain JSON they can, and they compare each policy whole. AWS still checks the
  grammar on apply. The query policy also reads the `default` Glue database, as AWS's
  example Athena policies do; those examples also grant `glue:GetDatabases` and
  `glue:CreateDatabase`, which an account without a `default` database may need (not
  checked: that takes an apply).
- **Modules take whole bucket modules** (`bronze = module.bronze`), so a call can't pair one
  bucket's name with another's ARN by mistake, and the tests check through outputs which
  bucket each module got. The cost: a module now waits for everything in its bucket module
  (the bucket policy and lifecycle rules too) before it is created, so an apply is a little
  more sequential, and a bucket module could never take an input from them without a cycle.
- **Bucket names come from `bucket_prefix`.** S3 names are global, so Terraform appends a
  unique suffix and two deployments can't collide; the outputs print the names. Replacing a
  bucket would change its name.
- **No VPC, no KMS key, Singapore by default.** The function needs only the public
  internet and S3, and a VPC would need a NAT gateway, billed by the hour; buckets use S3's
  own encryption (SSE-S3). `ap-southeast-1` is enabled in every account; Jakarta
  (`ap-southeast-3`) works too once the account opts into it (`-var region=...`).
- **The policies aren't attached to anyone.** Terraform creates no IAM users or access
  keys (keys would sit in the state file); attach `pipeline` and `query` to your own user
  or role.
- **MinIO from Chainguard.** MinIO stopped publishing community images in 2025 (`minio/minio`
  is gone from Docker Hub), so `compose.yaml` uses Chainguard's build from source, pinned by
  digest. Its ports bind to 127.0.0.1 only.

## How this was built

[Claude Code](https://claude.com/claude-code), Anthropic's coding agent running Claude Opus,
wrote this repository in six sessions, each one layer of a written plan (the plan is not in
the repository); a later session added this section. Each session was a headless run started
at 01:00 by a scheduled task. Every commit these sessions made carries a
`Co-Authored-By: Claude Opus 5.5` trailer and was made under the repository owner's git
identity. Dates are UTC+7, as in the commit history. The commits and CI runs can be checked
here; the review rounds and the local checks come from the build log, which isn't public.

| Session | Layer | Commits | Review rounds |
|---|---|---|---|
| S7 | Bronze: USGS and BMKG ingestion, storage, the Lambda handler | 2026-11-21: 26 | 4 |
| S8 | Silver: typed Parquet, validation, deduplication, provinces | 2026-11-22: 15 | 3 |
| S9 | Gold: the dbt models and tests | 2026-11-23: 15 | 3 |
| S10 | The Airflow DAG and the compose stack | 2026-11-24: 6, then 2026-11-25: 16 (the first run hit a usage limit during its first review round; the next night's run finished it) | 4 |
| S11 | Terraform for AWS, planned and not applied | 2026-11-26: 21 | 3 |
| S12 | The dashboard and this README | 2026-11-27: 13 | 4 |

**What Claude wrote:** the code, the tests, the dbt project, the DAG, the Terraform, the CI
workflow, `compose.yaml` and the Dockerfile, this README and `docs/`, the seeds in
`transform/seeds/` (among them which USGS place names count as another country) and the
province reference table (`src/quake_lake/provinces.csv`, built by
`scripts/build_provinces.py` from OCHA's data). The earthquake data is USGS's and BMKG's
([Data and credits](#data-and-credits)).

**What checked it:**

- Before every commit, the staged files were exported to an empty folder, installed with
  `uv sync --locked` and run through ruff, mypy (strict) and pytest with coverage on
  Windows, plus the Terraform checks from S11 (`scripts/verify_staged.sh`). At the last
  session commit (`57047aa`), 207 of the 222 tests ran there, at 100% branch coverage (5 of
  them run `dbt build`, with its 41 data tests and 2 unit tests, on a small gold); CI runs the
  other 15 (the Airflow DAG tests in the Airflow image, a Linux-only test and the 2 against
  MinIO). See [Tests](#tests).
- Run during the sessions, not on every commit: the planted-bug runs (96 of 97 caught in
  `infra/`, 32 of 33 in the dashboard).
- CI on GitHub during the sessions: 34 runs from 2026-11-21 to 2026-11-27. 31 green, 1
  cancelled by a newer push, 2 red: on `28d1d2e`, a CI step looked for an error message the
  code no longer printed (fixed in `bca00f1`); on `892f255`, `terraform validate` found a lock
  file with no Linux hashes (fixed in `2c2e7ac`).
- At the end of each session, Claude reviewer agents that hadn't written the code reviewed the
  session's changes: for bugs, and the README's claims against the raw results files. Each
  round of fixes went to a new reviewer, until a round found nothing of medium severity or
  higher: 21 rounds in all (table). Their fixes are the `fix:`, `test:` and `docs:` commits at
  the end of each session.
- The later additions (from 2026-12-11) didn't always keep to that: in 11 of them the last
  round's fixes had no reviewer of their own. On 2026-12-15 two more fresh Opus reviewers read
  those fixes, each given the findings it was meant to address, and recomputed the numbers they
  touched (all matched their results files). One was incomplete: the loopback rule for
  redirects from the stand-in's plain http could still be passed by an address with an extra
  colon (`http://127.0.0.1:evil.example.invalid:/`, since `urlsplit` reads the host up to the
  first colon and `http.client` connects to everything before the last). A redirect whose port
  doesn't parse is now refused (`38797dd`); a fresh review of that fix tried about 1.6 million
  addresses offline and found none that gets past it. A later re-review found that a redirect
  to an address that doesn't parse at all (`http://[::1`) escaped as a bare `ValueError`
  before any request was made; it is now refused like the others (`8fe5623`).
- Each session's README commands were re-run from a fresh clone of this repository at its end.

**What still needs a person** (as of 2026-11-28). Every check above was automated or done by
AI agents. The results that most need a person:

- **The AWS deployment.** `infra/` has never been applied, so the Lambda's timings are
  emulated on a PC and the cost is an estimate ([`aws-cost-estimate.md`](docs/aws-cost-estimate.md)).
- **What counts as an Indonesian earthquake.** The rule (Indonesian unless USGS's place names
  another country) is a default chosen in S9 and still open; its measured limit is under
  "The country list is a seed, not code" in the design decisions.
- **The provinces.** Each event's province was measured against OCHA's and OpenStreetMap's
  polygons (on land, 99.6% agree with OpenStreetMap's since the polygons of 2026-12-13;
  at sea the reference is itself a nearest-province rule, [Silver](#silver)), not
  spot-checked by someone who knows the places; at sea, "nearest province" is a convention.

## What's next

- **Gold in BigQuery and Looker Studio** (not built; there's no Google Cloud account here):
  the marts as Parquet (`quake-lake export-gold` writes them since 2026-12-12), loaded with `bq load
  --source_format=PARQUET`, and a Looker Studio report on them.
- **AWS, later:** an apply (then measured: the Lambda's real duration
  and memory, a month's bill; an Athena query on the gold tables); a remote state backend;
  the export of gold's marts run on a schedule (it's a CLI command today); dbt reading silver
  on S3 (its `minio` target
  is MinIO-only). (Done: alarms on the function's errors and throttles and on each
  schedule's missed runs, with an SNS topic, 2026-12-13.)
- **Airflow, later:** the compose stack on 3.4.1 is exercised by the `airflow` job (`db
  migrate`, `airflow tasks test`, the async engine, the API server's health), by one manual
  run made to fail for the alert check (deadline edited to 30 s, silver on a missing
  bucket), by two scheduled runs on 2026-12-16, both catch-up runs the scheduler made when
  the DAG was unpaused, and by two runs it made at their due time, 00:00 UTC on 2026-12-19
  and 2026-12-20, each on a fresh stack that had been up for about 35 minutes (two nights,
  two runs): the first queued 0.3 s after it by the scheduler's clock, which, like the
  PC's, was about 102 s behind true UTC; the second, with the PC's clock resynced, 0.6 s
  after by the scheduler's clock and 0.50 ± 0.17 s after true 00:00 UTC, on time by the
  rule written before it. A long-lived stack's day-to-day runs are still unobserved. The failure path in CI
  runs under `airflow dags test`, in one process, without the scheduler and executor; a
  failure for good under them was only seen in the manual alert check. (Done: failures and
  the deadline alert posted to a chat webhook, 2026-12-13;
  the whole DAG with `airflow dags test` on Airflow 3.4.1 against recorded answers, in CI,
  2026-12-14; one image build for both, 2026-12-14; the live alert check, deadline and
  failure to a local webhook, re-run on 3.4.1, 2026-12-14; a whole-DAG test of a failure
  path in CI, USGS answering 503 through the DAG's 2 retries to the alert, with the stub
  made to fail on request, 2026-12-15; two runs the scheduler made itself, one with a retry
  after MinIO was stopped, 2026-12-16; one run made at its due time (by the scheduler's clock) by a stack
  already up, 2026-12-19; one made at its due time on true UTC, checked against NTP by the
  script, 2026-12-20.)
- **Gold, later:** which events count as in Indonesia: the rule is left as it was until the
  owner chooses one of the measured alternatives (see the province section). (Done: local days per time zone, 2026-12-11; the marts as
  Parquet, locally and to S3 or MinIO, and Glue tables over them in `infra/`, 2026-12-12.)
- **Silver, later:** the open days' events still get the province step on every run,
  though most were computed the run before (their rows aren't in the state until their day
  closes); a cache of every place silver holds would skip them too, if that ever costs
  more than it does now (18 events on today's lake). (Done: province polygons, 2026-12-13;
  reading only new bronze days, `quake-lake silver --incremental`, 2026-12-13; the province
  step for new places only, batch-independent, and writing only the months that changed,
  2026-12-14.)
- **Bronze, later:** events USGS moves out of the box (none in a year here): a second,
  wider box for the update-time query, if one ever does. (Done, 2026-12-14: a set source
  address must be https unless it is this machine, is checked once per run, and a redirect
  from https to http is refused.)
- **Done, 2026-12-14:** a query over USGS's 20,000-event limit is split by origin time.
  Only tested on recorded answers, since no week here has come near the limit; the CLI's
  event total counts an event that sits exactly on a cut twice (silver keeps one). Its
  memory, measured offline at full scale on 2026-12-13 UTC, fits the 256 MB Lambda (44%;
  about 56 to 59% if the cuts fall badly, so a larger mass revision would need 512 MB or
  pieces stored as they arrive).

## Data and credits

Earthquake data from the [USGS Earthquake Hazards Program](https://earthquake.usgs.gov/fdsnws/event/1/)
(public domain) and from BMKG, Badan Meteorologi, Klimatologi, dan Geofisika
([data.bmkg.go.id](https://data.bmkg.go.id/gempabumi/)), which asks to be credited as the source.

The province reference points are derived from OCHA's
[Indonesia administrative boundaries](https://data.humdata.org/dataset/cod-ab-idn) (COD-AB,
from BPS and BIG), licensed [CC BY 3.0 IGO](https://creativecommons.org/licenses/by/3.0/igo/);
the 2022 Papua provinces were checked against [Wikidata](https://www.wikidata.org/) (CC0).
The province polygons (`src/quake_lake/provinces.json`) are adapted from the same dataset's
level 2 (522 regencies), as redistributed by [geoBoundaries](https://www.geoboundaries.org/)
(gbHumanitarian, IDN ADM2): "Indonesia - Subnational Administrative Boundaries", OCHA
Regional Office for Asia and the Pacific, from BPS and BIG, licensed
[CC BY 3.0 IGO](https://creativecommons.org/licenses/by/3.0/igo/legalcode). Changed: the
regencies are merged into the 38 provinces of 2022, simplified, islands under 1 km² are
dropped, edges are split to at most 0.05 degrees and coordinates rounded to 0.001 degrees
(`scripts/build_province_polygons.py`). The polygons used only to measure the
province step are OCHA's ADM1, from geoBoundaries too, and OpenStreetMap's (© OpenStreetMap
contributors, [ODbL](https://opendatacommons.org/licenses/odbl/), via geoBoundaries' gbOpen
IDN ADM1); neither is in the repository.

## License

MIT, see [LICENSE](LICENSE).
