# Design decisions and trade-offs

[Back to the README](../README.md), which has the short version.

## Fetching and bronze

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
  changed in the 22 days measured ([late events](bronze.md#usgss-late-events-and-revisions)): USGS
  lists and reviews many events here weeks later. The limits: an event USGS moves out of
  the box is not in the answer, so silver keeps the last version it had in the box (none
  of the lake's events moved out in a year, [measured](bronze.md#events-usgs-deletes-or-moves-out-of-the-box));
  a deletion missed by more than 7 days of failed runs stays until a `--days N` catch-up;
  more than 20,000 changes in a
  week (a mass revision; a week has had 50 to 176) are fetched in origin-time halves until
  each fits ([bronze results](bronze.md); before 2026-12-14 the query failed with USGS's reason). Each
  refusal costs a quick 400 and two smaller requests, and the pieces are stored only once all
  have arrived and are GeoJSON, so a failed request or a bad answer stores none and the next
  run asks again from the whole window (a storage write failing part-way can leave some
  pieces; a re-run of a day that splits differently leaves both sets; silver keeps one of
  each event either way). Every piece is held in memory until all have arrived: offline,
  the whole catalogue changed at once peaked at 112.4 MiB of the Lambda's 256 MB, and 60%
  of it is reached at about 1.6 times today's catalogue if the cuts fall badly
  ([bronze results](bronze.md); not run on Lambda itself); changes to events before 2015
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

## Silver

- **Silver is rebuilt from all of bronze on every run.** That makes it idempotent by
  construction: the same bronze gives the same bytes, an event USGS revises replaces its older
  version, and a BMKG event that USGS only lists a day later is merged on the next run, with
  no state to keep. A bronze without one valid record is refused rather than rebuilt from:
  a mistyped URI, or a folder of error pages, would otherwise delete every partition. A
  bronze that has lost most of its objects is not caught: silver mirrors whatever bronze
  holds. A local bronze folder that can't be read fails the run (until 2026-12-26 it was
  skipped without a word, and its events left silver). A month a rebuild leaves empty is deleted, so an event whose origin time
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
  it was no faster on that day's lake ([results](silver.md)). Now (S12q) two steps skip what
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
  the same events ([silver results](silver.md)). Merging is one to one and closest in time first, so in an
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
  gold volume, see [upgrading](operations.md#upgrading-a-gold-built-before-2026-12-13)).
- **Every event type stays in silver.** USGS lists one volcanic eruption among the 26,769;
  silver keeps it as `event_type = volcanic eruption`, and gold's `int_earthquakes` drops it.

## Gold

- **The country list is a seed, not code.** The box USGS is queried with reaches the
  Philippines, Timor-Leste and Papua New Guinea, so gold reads the country from USGS's own
  `place` ("... of Sarangani, Philippines", or a region such as "Banda Sea") and looks it up
  in `transform/seeds/usgs_place_regions.csv`. An event is Indonesian unless that country is
  another one. To change which regions count, edit the CSV and rebuild. Limits: it is the
  country of the nearest town on USGS's list, not of the water or land the event is in, so
  an event 10 km from Sangihe's reference point can be "214 km S of Sarangani,
  Philippines" (449 foreign-placed events were within 50 km of an Indonesian reference
  point in S9, [gold results](gold.md)); a sea or region with no single country counts as Indonesian; BMKG-only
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
  and the run after it leave the table alone; so did a real fetch ([gold results](gold.md), with no event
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

## Dashboard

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

## Airflow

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
  days the same way, measured in the [Airflow results](airflow.md); `--max-active-runs 1` matters, see the next point.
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
  ([`backfill-overlap-s10.log`](results/backfill-overlap-s10.log)). With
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
  [`plugins/quake_lake_alerts.py`](../plugins/quake_lake_alerts.py), which logs an error in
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

## CI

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
  [`tests/dag_test.sh`](../tests/dag_test.sh) in the background right after its one image build
  (until 2026-12-14 a `dag-test` job built the same image again), in the Airflow image under
  `docker run --network none`, while the steps above use compose's stack; a last step waits
  for it and fails the job on its exit code. In it, [`tests/stub_sources.py`](../tests/stub_sources.py) answers on 127.0.0.1 with the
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
  edited to 30 s ([`alerts-s12u.log`](results/alerts-s12u.log), 2026-12-14), not in CI.
- **CI runs the DAG's failure path too, with USGS answering 503** (since 2026-12-15). Next to
  that run, the `airflow` job starts `tests/dag_test.sh` a second time, in a container of its
  own, with `STUB_FAIL=usgs`: the stub answers every USGS request with 503 and `Retry-After:
  0` (so the fetch's own 4 attempts don't wait 1, 2 and 4 s) and takes POSTs on `/alert`,
  where `QUAKE_LAKE_ALERT_WEBHOOK` points. The DAG waits 2 minutes between tries, so a
  cluster policy mounted into that container only,
  [`tests/fast_retries/airflow_local_settings.py`](../tests/fast_retries/airflow_local_settings.py),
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

## AWS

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
  [cost estimate](aws-cost-estimate.md) assumes. AWS advises against projection when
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

## MinIO

- **MinIO from Chainguard.** MinIO stopped publishing community images in 2025 (`minio/minio`
  is gone from Docker Hub), so `compose.yaml` uses Chainguard's build from source, pinned by
  digest. Its ports bind to 127.0.0.1 only.
