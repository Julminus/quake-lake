# Measured results (S7 2026-11-20, S8 2026-11-21, S9 2026-11-22, S10 2026-11-23, S11 2026-11-25, S12 2026-11-26)

Everything was measured on one PC: Windows 11, Ryzen 7 9800X3D, a home connection in
Indonesia, Docker 29.9.3. The README quotes these files.

| File | What | How |
|---|---|---|
| `pipeline-s12.json` | The quickstart's commands from an empty folder, each a separate process and timed: `quake-lake bmkg`, `quake-lake usgs --since 2015-01-01`, `quake-lake silver`, `dbt build`, `dbt source freshness`; the last lines each printed; bronze's objects and bytes; silver's counts (records, quarantined, repeats, BMKG merges, events); the rows in each mart; the data-quality checks that ran (pandera's typed columns and value checks, counted from the schema; dbt's nodes and their statuses from `run_results.json`); and the dashboard on that gold: its query's rows and time, seven headless renders with Streamlit's `AppTest` (the first in the process, which also warms up imports; three with the rows in Streamlit's cache; three with the cache cleared, so each reads gold again), the size of the map's JSON, the four headline numbers and the top five provinces; `cli_output` writes `<lake>` for the folder. Run at 18:46 UTC on 2026-11-26 on the code after the review's fixes (an earlier run at 18:14 UTC, before them, gave the same counts). | `uv run python scripts/measure_pipeline.py --lake <new folder>` (network: about 2.5 minutes) |
| `late-usgs-s12g.json` | How late USGS adds and revises events in the box, measured 16:19 UTC on 2026-12-12. (1) November 2026 up to 22 November in `lake-backup-20261212` (silver rebuilt from its bronze: the backfill of 2026-11-20 and look-backs on the 21st and 22nd) against the November object the local `lake` refetched that day: events added, revised and dropped, and how many days after their origin time each was last changed. (2) One request, `quake-lake usgs --days 22` (the fixed fetch, run into a temporary copy of the backup's bronze): every event in the box USGS changed since the backfill, each new, revised or unchanged against the backup, by origin month and by whether the change came more than 7 days after the origin time (what the old 7-day origin-time window never saw); and how many events a daily 7-day query by update time returns over the 15 days the answer covers (a lower bound: the answer holds each event's last change only). (3) Silver rebuilt from the backup's bronze plus that object, compared with `lake`'s silver by event id and `updated`. Also the Indonesian earthquakes in each lake's gold. Reads the two lakes, writes only to a temporary folder | `uv run python scripts/measure_late_usgs.py --before lake-backup-20261212 --after lake` (one USGS request, about 220 KB) |
| `usgs-deletions-s12h.json` | How often USGS deletes events in the box, or moves them out of it, measured 16:40 UTC on 2026-12-12. Two requests: a count, then every event with an origin time since 2015 that USGS added, revised or deleted in the last 365 days (`updatedafter`, `includedeleted=true`), in the box plus 3 degrees on each side. The deleted ones: one verbatim (a deleted event is a whole feature with `status: "deleted"`, its geometry and magnitude kept, `place` and `magType` null), counts by origin year and by month of deletion (`updated`), days from origin to deletion, and how many the local `lake`'s silver and gold still hold. The moved ones: live events in the 3-degree margin, outside the box, that `lake`'s silver holds (a box-limited query never returns them again). Reads `lake`, writes nothing to it | `uv run python scripts/measure_usgs_deletions.py --lake lake` (two USGS requests, about 3.6 MB) |
| `province-polygons-s12i.json` | Silver's province step before (the nearest of 522 regency reference points) and after (the province polygon that holds the epicentre, else the nearest one; `src/quake_lake/provinces.json`), both run on the same 26,920 events of the local `lake`'s silver at 17:44 UTC on 2026-12-12: how many events change province (all, and the Indonesian ones by gold's `in_indonesia`), the 15 commonest moves, how many fall outside every polygon and how far, each step's time; and both rules scored against two sets of 34-province polygons, the province holding the epicentre or the nearest one in degrees (as `silver-s8.json` scored the old rule): OCHA's ADM1 (the same reference as S8's 93.5%; the new polygons come from OCHA's ADM2, so this measures the simplification and the offshore rule, not truth) and OpenStreetMap's ADM1 of 2017 (drawn independently). Then each province's Indonesian earthquakes in the gold before the change (a copy taken first) and after | `uv run --with shapely python scripts/measure_province_polygons.py --silver lake/silver --ocha <OCHA ADM1> --osm <OSM ADM1> --gold-before <copy of the old gold> --gold-after lake/gold.duckdb`; OCHA ADM1: https://github.com/wmgeolab/geoBoundaries/raw/9469f09/releaseData/gbHumanitarian/IDN/ADM1/geoBoundaries-IDN-ADM1_simplified.geojson (SHA-256 `6a920134…`), OSM ADM1: geoBoundaries gbOpen IDN ADM1 simplified from https://www.geoboundaries.org/api/current/gbOpen/IDN/ADM1/ (SHA-256 `1f75ba5b…`, ODbL, used only here, not in the repo) |
| `in-indonesia-s12j.json` | Gold's `in_indonesia` (USGS's place text: Indonesian unless the nearest town is in another country) cross-tabulated against five rules from silver's province polygons, on the 26,919 earthquakes of the local `lake`'s gold (newest `updated_utc` 2026-12-12 13:25, recorded in the file as `gold_max_updated_utc`), measured 2026-12-13: inside a province, or inside or offshore within 22.2 km (12 nmi), 50 km, 100 km or 370.4 km (200 nmi) of a province's boundary vertex. For each: the 2x2 counts, agreement, Cohen's kappa, the events it counts by USGS's place country, and the three largest-magnitude events it disagrees on, each way; the best match is the highest kappa (raw agreement rewards calling everything Indonesian). Measurement only: gold opened read-only, the rule not changed | `uv run python scripts/measure_in_indonesia.py --gold lake/gold.duckdb` (under a second) |
| `incremental-silver-s12m.json` | `quake-lake silver --incremental` against full rebuilds, measured 17:06 UTC on 2026-12-13 (after both reviews' fixes) while a model job ran on the same PC (so incremental and full runs alternate, 7 of each; the README quotes medians and the median of each pair's ratio). (1) The local `lake`'s bronze copied (157 objects): full rebuilds compared file by file (SHA-256) with `lake/silver` (events and quarantine; the lake's silver had no state yet) and row by row with DuckDB (`EXCEPT ALL` both ways); incremental runs from the state the full one wrote, compared with it. (2) Growth: the AWS schedules simulated after bronze's newest day (the newest real BMKG snapshot's three feeds copied at 05 past every hour, the real `updated_` USGS object once a day), at + 30, + 90 and + 365 days: bronze up to the day before and a full rebuild (the state), then the last day added and built incrementally (each repeat from the same state) and in full into another folder, both outputs compared by SHA-256. Objects and bytes in bronze, objects and bytes each incremental run read (state included), the state's size, the process's peak working set. `lake` is only read | `uv run python scripts/measure_incremental_silver.py --lake lake --scratch lake-scratch-s12m --repeats 7` (about 8 minutes; `--scratch` is emptied first and must be outside the lake) |
| `incremental-silver-s12m-before-list-fix.json` | The first run of the same measurement (16:20 UTC, 3 repeats), before `LocalStorage.list` walked only the prefix's folder: at + 365 days its two listings took 2.8 s of an incremental run, and the state still held the list of closed keys (6.1 MB at + 365 days) | the script with `--repeats 3`, on the code of commit `b7f64a3`; its printed JSON, saved without a script |
| `refresh-s12r.json`, `refresh-s12r-rerun.json` | The local `lake/` refreshed from 13 to 14 December the daily way, at 14:46 UTC on 2026-12-14, then once more 25 s later: each command a separate process, timed once (`quake-lake bmkg`, `quake-lake usgs`, `quake-lake silver --incremental`, `dbt build`, `quake-lake export-gold`, their last output lines), the lake's counts before and after (bronze objects, silver events, gold's earthquakes, Indonesian ones, M5+ and M6+, the newest origin and update), a full rebuild of the same bronze into a scratch folder compared with the incremental silver (SHA-256 of every file, DuckDB `EXCEPT ALL` both ways), and `fct_earthquakes` before against after by `row_hash` (event ids added, removed, changed). The first incremental run fell back to a full rebuild (its output line says why); the second read only the open day. `docs/img/dashboard.png` is the gold after them (newest event 2026-12-14 11:06 UTC) in Chrome, captured 2026-12-15. | `uv run python scripts/measure_refresh.py --scratch <new folder outside lake/>`: needs a built `lake/` (`make backfill silver gold`), fetches live and writes to it with the CLI's default paths, and empties `--scratch` (it refuses a non-empty folder it didn't make); `--out` for a second run. On a failure the lake keeps what the earlier steps wrote: `quake-lake silver` and `make gold` finish it. The screenshot: `make dashboard`, then `uv run python scripts/screenshot_dashboard.py`. |
| `refresh-s12y.json` | The same refresh three days later, from 14 to 17 December (18:52 UTC on 2026-12-16), with the same fields. This time `silver --incremental` took the incremental path (12 of 173 objects read, 6 of 144 months rewritten) and matched the full rebuild; gold gained 19 earthquakes, revised 7 and removed 3 (BMKG-only events that USGS's late entries now match). | `uv run python scripts/measure_refresh.py --scratch lake-scratch-s12y --out docs/results/refresh-s12y.json` |
| `mutations-s12.txt` | 33 bugs planted in `src/quake_lake/dashboard.py` one at a time (a view that ignores the filters, `>=` turned into `>`, NaN in the map, swapped coordinates, a wrong tooltip, the draw order, the sliders' ends, an inner join, null provinces and places, a slider for a one-year gold, the cache, ...), with whether `tests/test_dashboard.py` and the gold test that compares the dashboard with the marts failed on each. The unmutated tests pass before and after; only pytest's "tests failed" exit counts. 32 of 33 did; the one left removes the cache's size limit. The first version of the tests let 8 of a reviewer's 11 bugs through, the second 12 of another reviewer's 12 | `uv run python scripts/mutate_dashboard.py` (105 s here; `dashboard.py` must match the last commit) |
| `backfill-s7.json` | Full USGS backfill, 2015-01-01 to 18:58 UTC on 2026-11-20, into a local folder, with gzip | `uv run python scripts/measure_backfill.py --bronze lake/bronze --out docs/results/backfill-s7.json` (empty `lake/` first) |
| `backfill-s7-minio.json` | The same backfill into MinIO (`compose.yaml`), two minutes later | the same script with `--bronze s3://lake/measure-s7/bronze` and the MinIO variables from `.env.example` |
| `backfill-s7-before-gzip.json` | The first backfill, before `fetch()` asked for gzip | the script as of commit `1a8613f`, which did not yet time storage writes (no `storage_put_seconds_total`) |
| `silver-s8.json` | Silver built from the local bronze: the S7 backfill plus a 30-day USGS look-back and one BMKG snapshot, both fetched at 18:05 UTC on 2026-11-21 (147 objects). Counts, three timed builds and whether they were byte-identical, every BMKG-USGS match with its time and distance, pairs of distinct USGS events within the match tolerance, provinces, and the province step scored against polygons | `uv run quake-lake bmkg` and `uv run quake-lake usgs --days 30` on top of the S7 backfill, then `uv run --with shapely python scripts/measure_silver.py --polygons geoBoundaries-IDN-ADM1_simplified.geojson` (the polygons: geoBoundaries' gbHumanitarian IDN ADM1, simplified, commit `9469f09`, 6.6 MB, not in the repo; https://github.com/wmgeolab/geoBoundaries/raw/9469f09/releaseData/gbHumanitarian/IDN/ADM1/geoBoundaries-IDN-ADM1_simplified.geojson). It also compares the BMKG events in bronze with the recorded fixtures in `tests/fixtures/` |
| `gold-s9.json` | Gold built with dbt from a silver of the same 147 bronze objects as `silver-s8.json`: the dbt nodes and their results, three timed full builds, the mart counts, source freshness, and an incremental run of `fct_earthquakes` after a real fetch (a BMKG snapshot and the 7-day USGS look-back at 18:58 UTC on 2026-11-22), compared with a full refresh | `uv run python scripts/measure_gold.py --bronze lake/bronze` (silver and gold go to a temporary folder; only the fetch writes to the bronze) |
| `airflow-s10.json` | The compose stack from empty volumes: image sizes, `docker compose up -d --wait`, the four runs from 2026-11-21 (`catch_up`) with every task's state, try and duration (Airflow's REST API), memory idle and during a run, a backfill of the 3 days before the start date with each run's USGS command as Airflow rendered it, a manual run over the whole local bronze copied into MinIO, a run with MinIO stopped as it started (then started again once a task was waiting for its retry), and the four marts compared with silver and gold rebuilt outside Docker from a copy of MinIO's bronze, after all nine runs (so `local_rebuild_of_the_same_bronze`'s object, record and event counts are MinIO's bronze at the end, not what the whole-history run read). Measured 20:10 to 20:15 UTC on 2026-11-24, after the review's fixes; the first version (18:45 to 18:50 UTC on 2026-11-23, six runs, no backfill) is in git history at commit `5779c9c` | `uv run python scripts/measure_airflow.py --bronze lake/bronze --yes`: runs `docker compose build`, deletes the stack's volumes, needs the network (the DAG fetches BMKG and USGS live); `--start` defaults to 3 days before today, UTC |
| `airflow-s10-before-gold-fix.json` | The same measurement, run once between the compose and DAG fixes and the gold fix (19:57 to 20:03 UTC on 2026-11-24): the run whose mart comparison found one differing row (see the notes below) | the code of commit `c8b8865` except `agg_province_magnitude.sql`, which was still the version before `ebe0787`; its printed JSON, saved without a script |
| `backfill-overlap-s10.log` | Two 2-day backfills on the compose stack: without `--max-active-runs` both runs started at once and the second's `gold` failed on DuckDB's file lock (then succeeded on its retry); with `--max-active-runs 1` they ran one after the other | no script: the commands are in the file's header; run times from the REST API, the task lines from each task's attempt-1 log |
| `deadline-s10.log` | The deadline alert firing: the scheduler's two log lines for a manual run whose deadline was set to 1 s after it was queued | no script: `interval=timedelta(seconds=1)` in `dags/quake_lake_daily.py` (the committed value is 1 hour), a run triggered through the REST API, `docker compose logs airflow-scheduler`; the file's header says which lines |
| `alerts-s12l.log` | The DAG's alerts posted to a webhook: the two POSTs a local receiver got (the deadline, a task failed for good) and the callbacks' log lines | no script: a separate compose project with the deadline edited to 30 s, `SILVER_URI` on a missing bucket and `QUAKE_LAKE_ALERT_WEBHOOK` pointed at a Python HTTP server in the compose network; a manual run, then `docker logs` of the receiver; the file's header says what changed. Recorded on `f5b8f01`'s code; `45a65b7` then took the DAG id from the run and task instance instead of a fixed "quake_lake" (same text for this DAG), and later redirects were refused, so the committed message code differs slightly from what ran |
| `alerts-s12u.log` | The same check on Airflow 3.4.1 (2026-12-14 UTC): the two POSTs the receiver got (as JSON lines: UTC time, path, Content-Type, User-Agent, body), a timeline of the run, the callbacks' log lines, the deadline callback's row as 3.4.1 stored it, the secret grep and memory | no script: a separate compose project (`-p quake-lake-alertcheck`) with an uncommitted override file: a copy of the DAG with the deadline at 30 s mounted over `dags/`, `SILVER_URI` on a missing bucket, `QUAKE_LAKE_START_DATE` set to the next day, and `QUAKE_LAKE_ALERT_WEBHOOK` on a `python:3.12-slim` receiver service; `airflow dags trigger`, then `docker compose logs` and a `select data from callback` in Postgres; the file's header says what changed. Recorded on `f01d5bf`'s code |
| `lambda-s11.log` | What the ingest Lambda needs, in `public.ecr.aws/lambda/python:3.12` (pinned by digest) writing to the MinIO from `compose.yaml`, at 18:09 UTC on 2026-11-25: the peak memory (`ru_maxrss`) of the handler's process after a BMKG poll, then a 7-day USGS fetch, then both, in one process (so each value is the peak so far, not the event's own); then, for 128, 256 and 512 MB, three cold starts and one warm invocation each (`{}`: both sources) under the Lambda emulator with `docker --cpus` set to the CPU share Lambda gives that memory (MB / 1,769). Raw emulator lines; their own "Memory Size" and "Max Memory Used" (3008 MB) are the emulator's defaults, not measurements. The network to BMKG and USGS adds noise (warm invocations 0.95 to 3.1 s) | `make minio`, then `bash scripts/measure_lambda.sh > docs/results/lambda-s11.log` |
| `plan-s11.txt` | `terraform plan` of `infra/` with no AWS account (`-var plan_without_credentials=true`): 43 resources. First recorded in S11 with 33 (32 before the review added the Lambda's retry setting), the same bytes on Windows and in `hashicorp/terraform:1.17.1` on Linux (compared with `diff`), including the Lambda zip's `source_code_hash`; re-recorded on Windows 2026-12-13 with the five gold tables (added 2026-12-12) and the four alarms and SNS topic (2026-12-13), its body compared with CI's plan step on Linux | `make plan`, or the command in the file's first line |
| `mutations-s11.txt` | 97 bugs planted in `infra/` one at a time (each module's permissions, wiring, schedules, settings, formats and lifecycle rules, gold's tables, the ingest alarms' metric, dimensions, statistic, unit, threshold, window, the FILL of empty hours, missing-data rule, actions, the topic's encryption, email subscription and input checks; the root's settings and which bucket each module gets), with whether a `terraform test` run failed on each (the unmutated tests pass first): 96 of 97 did; the one that didn't is the projection's year range. First made in S11 (48 bugs, 47 caught); re-run 2026-12-12 with 8 for gold's tables, 2026-12-13 with 37 for the alarms, then 4 more for their second dimension set and its sum (all caught) | `uv run python scripts/mutate_infra.py > docs/results/mutations-s11.txt` (75 s in S11, 88 s with 56, 164 s with 93; `infra/` initialised first) |
| `aws-cost-s11.json` | The monthly AWS cost of `infra/` for months 1 and 12 (re-run 2026-12-13 with the alarms' price and count, and gold's Glue tables), from the AWS Price List bulk API for `ap-southeast-1` (each price with its source URL and publication date), the usage measured in `lambda-s11.log`, `backfill-s7.json` and `silver-s8.json`, and the assumptions in the file | `uv run python scripts/aws_cost.py` (downloads about 3 MB of price lists); explained in [`../aws-cost-estimate.md`](../aws-cost-estimate.md) |
| `usgs-split-s12p.json`, `-x1.43.json`, `-x2.json` | Whether the USGS fetch past the 20,000-event limit (split by origin time since S12o) fits the ingest Lambda, measured offline at 19:39 to 19:41 UTC on 2026-12-13 in WSL (Linux 6.18, Python 3.12.16 from uv, boto3 1.43.127). The newest copy of every USGS event in the local `lake`'s bronze (149 objects, 26,903 events) served by one local HTTP server playing USGS (origin-time window, `updatedafter`, gzip, HTTP 400 with the recorded text past 20,000; it ignores `includedeleted` and the box, which the lake's events already fit) and S3 (PUTs, sizes kept); `-x2`: each event twice, the copy with its own id (53,806); `-x1.43`: 43 in every 100 events in time order twice (38,473), so the cut leaves two pieces just under 20,000 (18,558 and 19,915), the largest parse a piece can need. `lambda_handler` in fresh processes, 3 of each, interleaved: imports only, a normal day (`days` 7), the whole catalogue changed (`days` back to 2015: over the limit), the last two again in a systemd user scope with 256 MB's CPU share (`CPUQuota=14.47%`) and `MemoryMax=256M` without swap, and the over-limit call three times in one process (a warm Lambda). Each process loads the two TLS contexts HTTPS would (urllib's default and botocore's CA bundle; the stand-in is plain HTTP). Each run: the process's peak RSS (`VmHWM`, at start, after imports, after each call; not `ru_maxrss`, which Linux carries over from the parent across exec), wall and CPU time, every request and its answer, and a check that every piece served was stored; capped runs also record the scope's cgroup `memory.peak`, which is lower than `VmHWM` (shared library pages are charged to the cgroup that first read them), so quote `VmHWM`. `lambda_memory_mb` is read from `infra/` as `aws_cost.py` reads it. Reads `lake`, writes nothing to it; no network | in WSL with a Python that has boto3: `python scripts/measure_usgs_split.py`, then with `--scale 1.43 --out docs/results/usgs-split-s12p-x1.43.json` and `--scale 2 --out docs/results/usgs-split-s12p-x2.json` (about 25 s each) |
| `lambda-s7.log` | Three cold starts of the handler in `public.ecr.aws/lambda/python:3.12` under its local emulator, one live invocation each (`{"days": 2}`: three BMKG feeds and two days of USGS), with the emulator's raw `INIT REPORT` / `REPORT` lines and the handler's log | `docker run` with `src/` mounted at `/var/task`, then a `curl` to the invocation URL, as in the CI `docker` job |

## Measured without a script (no file)

- **Test suite, S12:** `uv run pytest -q -p no:cacheprovider`, three runs after both
  reviews' fixes: 16.35, 16.15 and 16.13 s, 207 passed and 15 skipped on Windows (12 more
  than S11, all in `tests/test_dashboard.py`, 3.0 s together); with `--cov`, 25.5 s (S11's
  suite with `--cov`: 21.6 and 25.1 s, so coverage, not the dashboard, is most of the
  difference). Before the reviews (8 dashboard tests): 15.04, 15.22 and 15.26 s.
- **The map's payload (S12):** on the gold of the 18:14 UTC run, five `AppTest` reruns each,
  interleaved, before and after the map was sent only what it draws: median rerun 0.186 and
  0.190 s before, 0.155 and 0.148 s after; the map's JSON 7,292,785 bytes before,
  5,586,376 after (default filters).
- **Where `pipeline-s12.json`'s 4 repeats come from:** all from BMKG. Parsing the bronze of
  that run (and of the earlier one) with silver's own readers, its 31 BMKG records carry 27 distinct event ids, and
  the 26,806 USGS events 26,806 distinct ids.
- **A reader blocks `dbt build` (S12):** with one process holding `lake/gold.duckdb` open
  read-only (`duckdb.connect(..., read_only=True)` and a 25 s sleep), `dbt build` in another
  failed with `IO Error: Cannot open file ... The process cannot access the file because it
  is being used by another process`; once the reader closed, the same build passed (52 of
  52). This is why the dashboard reads gold in one go and closes it.
- **Test suite, S11:** `uv run pytest -q -p no:cacheprovider`, three runs (the compose
  stack's MinIO was running, which the tests don't use without `QUAKE_LAKE_MINIO=1`):
  15.61, 13.91 and 13.84 s, 195 passed and 15 skipped on Windows (8 more than S10, all in
  `tests/test_infra.py`: the Glue columns and the cost estimate's parser). Before the
  review rounds added 6 of them: 15.89, 13.88 and 13.95 s.
- **Terraform, S11:** `make infra-check` 6.9 to 8.5 s and `make plan` 3.1 s on this PC
  (three runs each, after the review's fixes) once `infra/` is initialised (`terraform
  plan` alone 2.0 s); the first `terraform init`
  downloaded both providers in 9.8 s. On GitHub the `terraform` job took 30 s (run
  45675288281). The first version of the tests, before the review: of 12 bugs Claude planted
  one at a time, 11 made `terraform test` fail, but of 14 more a reviewer planted (permissions
  wired to the wrong rule, `s3:*` or `glue:*` in a policy, a lost condition, the pipeline
  policy, partition key types, ...), 13 passed. The tests were rewritten to compare every
  policy whole; then a second reviewer's 24 mutations found the root's wiring untested (the
  Lambda given silver instead of bronze, say) and `mutate_infra.py` counting a Terraform
  that couldn't run as 36 catches. Modules now take whole bucket modules, the wiring is
  asserted through outputs, and the script needs the unmutated tests to pass first;
  `mutations-s11.txt` is the result.

- **gzip, interleaved:** the 12 monthly windows of 2018, fetched 3 times in each mode,
  alternating plain and gzip so network drift hits both (36 requests each): median request
  1.027 s plain vs 0.602 s gzip, all 36 in 38.6 s vs 26.7 s, 4.7 MB vs 0.7 MB on the wire.
  This is the fair comparison; the two full backfills above ran 36 minutes apart.
- **MinIO start-up:** `docker compose up -d --wait minio` from a removed container (image
  already pulled, volume kept): 2.4, 2.4 and 2.3 s.
- **Image size:** `quake-lake:dev` was 233,445,845 bytes (`docker image inspect`) in S7,
  mostly boto3 and botocore, 688,359,893 bytes with silver's dependencies (S8), and is
  1,182,854,459 bytes with dbt-duckdb (S9). `du -sm` of its site-packages: pyarrow 170 MB,
  pandas 81, DuckDB 66, numpy 43 plus 23 of bundled libraries, Babel 33 (from dbt's agate),
  botocore 31, networkx 19, rapidfuzz 12, dbt 11, sqlglot 9, pandera 7.
- **Gold from the CLI:** `make gold` (`uv run dbt build`, with dbt's start-up and a parse
  that can reuse the last one) took 2.69, 2.70 and 2.70 s on the S8 silver; importing
  `dbt.cli.main` alone takes about 1 s. In a fresh clone the first `make gold`, which parses
  the whole project, took 5.0 s (on the quickstart's 2026 silver; repeat runs 2.5 s).
- **Gaps between events (for the freshness threshold):** over the S8 silver, ordered by
  `time`, the longest gap between two consecutive events is 49.7 hours (2 days 01:41:54);
  148 gaps exceed 24 hours, 15 exceed 36 and 1 exceeds 48. DuckDB: `with t as (select time
  - lag(time) over (order by time) as gap from read_parquet('lake/silver/events/*/*/*.parquet'))
  select max(gap) from t`.
- **The busiest day, by the town USGS names:** of the 135 Indonesian earthquakes on
  2026-04-02 (UTC) in the S8 silver's gold, 71 are "... of Bitung", 61 "... of Ternate"
  (all 132 between 0.80 and 1.53°N), and one each near Tobelo (3.27°N, off the Talaud
  Islands), Nabire and Pelabuhanratu. The 132 split 69 to Sulawesi Utara and 63 to Maluku
  Utara by the nearest-province rule. The M7.4 before them is in `gold-s9.json`
  (`largest_around_the_busiest_day`). Query: `select regexp_extract(place, 'of (.*),', 1),
  province_code, count(*), min(latitude), max(latitude) from fct_earthquakes where
  in_indonesia and origin_date_utc = '2026-04-02' group by all`.
- **The local bronze copied into MinIO for `airflow-s10.json`:** 151 objects (145 USGS, 6
  BMKG; `find lake/bronze -type f | wc -l`). The DAG's nine runs added 20 (`mc ls --recursive`
  after the measurement): 4 USGS windows from the four scheduled runs, 3 BMKG feeds from the
  latest of them, 3 USGS windows from the backfill, 3 BMKG + 1 USGS from the whole-history
  run, and from the run with MinIO stopped 1 USGS window and 2 + 3 BMKG feeds: its first
  `bmkg` try snapshotted `gempaterkini` and `gempadirasakan` once MinIO was back but had
  failed on `autogempa`, which goes first, so the task retried and wrote all three again
  (BMKG goes on to the next feed after a failure and fails at the end; silver drops the
  repeats).
- **The mean depth a re-measurement caught:** `airflow-s10-before-gold-fix.json` is the run
  of `measure_airflow.py` after the compose and DAG fixes but before the gold fix (about
  19:57 to 20:03 UTC on 2026-11-24; saved from its printed output, since the final run
  writes to `airflow-s10.json`). Its `local_rebuild_of_the_same_bronze` has 1 row of
  `agg_province_magnitude` in each gold and not the other: Papua Barat Daya's
  minor earthquakes, mean depth 27.4 (Airflow) against 27.3 (local). The 7 depths average
  27.35 exactly; `round(avg(depth_km), 1)` over doubles gave 27.3 on the local fact table and
  27.4 on Airflow's at 1, 4 and 8 DuckDB threads alike, so it was the tables' row order (one
  built in one go, the other over 9 incremental runs), not threading. On the local build it
  disagreed with the exact mean in 2 of 124 groups (5 groups' means end in exactly 5). The
  decimal version agrees with the exact mean in all 124 on both, and the final measurement
  found 0 differing rows. The next review showed that `avg()` of decimals still returns a
  double, so an exact tie such as 100.05 (stored as 100.0499...) could still round down;
  none of the 124 real groups was one. Casting the mean back to `decimal(38, 10)` before
  rounding (the `fix(gold)` commit after `598f768`) rounds it up, which a test checks, and
  gives the same 124 values on the real data as before.
- **Docker's VM:** `docker info` and `docker stats` report 9.7 GiB of memory (9.713 GiB), set
  by `~/.wslconfig` on this PC.
- **Test suite, S10:** `uv run pytest -q`, three runs with the Docker stack stopped: 14.43,
  14.44 and 14.47 s, 187 passed and 15 skipped on Windows (the 12 Airflow DAG tests, the
  Linux-only concurrency test and the two MinIO ones); the 5 dbt tests take 10.1 s of it
  (`--durations`). Before the review's fixes: 12.56 to 12.80 s, 186 passed, 10 skipped. In
  the Airflow image the DAG test file (14 tests) takes about 3 to 4.5 s.
- **The Airflow image's size:** `docker images` reports 2.19 GB for `quake-lake-airflow:dev`
  (2,188,393,915 bytes, `docker image inspect`) and 1.11 GB for
  `apache/airflow:slim-3.3.2-python3.12`. The pipeline's virtualenv is 731 MB (`du -sh
  /app/.venv`, the same as in the CLI image) and its layer 766 MB in `docker history`.
  Before commit `864c365` the image was 3,175,129,061 bytes (3.18 GB; the first measurement
  read 3.17 GB): that layer was 1.49 GB because it also held uv's download cache, 689 MB in
  `/tmp/.cache/uv`, where the Airflow base image sets `UV_CACHE_DIR`. Both sizes are from
  builds on this PC from the same base image, the old one from a fresh clone of `5779c9c`.
- **CI's `airflow` job step running the DAG's tasks (commit `c60d183`):** each `docker
  compose run` with dependencies re-runs `createbucket` and `airflow-init` (`airflow version`
  took 5.6 s that way and 3.2 s with `--no-deps`). With the three tasks in one container,
  the step took 33.7 and 33.9 s against 47.0 and 47.6 s before, interleaved, each from
  fresh volumes in a separate compose project on this PC. On GitHub the whole job went from
  2 min 54 s (run 45455634784) to 2 min 16 s (run 45478037954), one run each.
- **Test suite, S9:** `uv run pytest -q`, three runs: 12.7 to 14.1 s, 184 passed and 3
  skipped on Windows (the Linux-only concurrency test and the two MinIO ones); after the
  review rounds added dbt runs to them, 12.7 to 12.8 s, of which the 4 dbt tests take about
  7.3 s (`--durations`), and collecting them (importing dbt) much of the rest. `make test`
  20.4 s, then 20.8 s.
- **Silver from the CLI:** `uv run quake-lake silver` on the same bronze as `silver-s8.json`
  prints 1.0 to 1.2 s (the pandas, pyarrow and pandera imports included), against 0.5 to
  0.7 s for `build_silver()` alone. Importing `quake_lake.cli` takes 205 to 274 ms and
  `quake_lake.silver` 595 to 658 ms (10 runs each), which is why the CLI imports silver only
  for the `silver` command.
- **Silver I/O and Parquet writing (commit `277baee`):** median of 5 rebuilds, interleaved
  with the commit before it, byte-identical output: a local folder (the 147 objects above)
  0.78 s to 0.57 s, and MinIO (`s3://lake/measure-s7/bronze`, the 143-object backfill) 2.17 s
  to 1.03 s. Under a profiler before it, the MinIO build spent 1.3 s in puts and 0.5 s in
  gets of 2.9 s.
- **Test suite, S8:** `uv run pytest -q`, three runs: 4.5 to 4.9 s for 181 offline tests
  (183 with the two MinIO tests); `make test`, which adds coverage, 7.1 s (two runs).
- **Test suite, S7:** `uv run pytest -q`, three runs: 12.11 to 12.20 s before commit `ef91452`,
  2.14 to 2.15 s after. Review rounds 2 and 3 added 11 tests, one of which waits 0.3 s for a
  stalled server: 2.61 to 2.72 s for the final 106.
