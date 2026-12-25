# Airflow

[Back to the README](../README.md).

Measured on one PC (Windows 11, Docker Desktop, a home connection in Indonesia) on 2026-11-24
(UTC) unless a bullet gives another date. The raw files, and how to re-run each measurement, are in
[`docs/results/`](results/README.md).

From empty volumes, on Airflow 3.3.2, with the images built (`scripts/measure_airflow.py`; measured before the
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
  ([`deadline-s10.log`](results/deadline-s10.log), 2026-11-23).
- **The alerts reach a webhook** (2026-12-12 UTC, a separate compose project on fresh
  volumes): with the deadline edited to 30 s, silver pointed at a bucket that doesn't exist
  and `QUAKE_LAKE_ALERT_WEBHOOK` set to a small HTTP server in the compose network, a manual
  run made exactly two POSTs: the deadline 1 s after it passed, and silver's failure on its
  third try (none for the two that were retried), with the try number and the link to its
  log. The webhook's path appeared in no container or task log
  ([`alerts-s12l.log`](results/alerts-s12l.log)). **Again on Airflow 3.4.1**
  (2026-12-14 UTC, same method): exactly two POSTs, the deadline's 0.20 s after it passed
  and silver's failure 8 ms after its third try logged its failure, as `application/json`
  with `{"text": ...}` and texts of the same form; nothing for the two retried tries, and
  the path in none of the Airflow, Postgres or MinIO container logs or task logs. 3.4 stores the callback's arguments
  with a marker for decoding them on the worker, but the context the callback gets still
  has the fields the message reads (the deadline time as a datetime, which prints as
  before), so the code needed no change; a test now pins that context and the text
  ([`alerts-s12u.log`](results/alerts-s12u.log)).
- **Memory:** 1,294 MiB with the stack idle (scheduler 741, API server 267, DAG
  processor 155, MinIO 71, Postgres 60); during the whole-history run the scheduler peaked
  at 1,199 MiB and MinIO at 253 (`docker stats`, sampled in a loop). Docker's VM here has
  9.7 GiB.
- **The Airflow image is 2.19 GB** (`docker images`; slim Airflow alone is 1.11 GB). It was
  3.18 GB before uv's download cache was kept out of it.

![Airflow's view of the quake_lake DAG: nine runs (three backfill, four scheduled, two manual), bmkg and freshness skipped in the six older ones, and the run that waited for its retries](img/airflow-dag.png)

<sub>The Airflow UI after the measurement, captured with headless Chrome; times are WIB (UTC+7).</sub>

## Airflow on its schedule (2026-12-16)

Two runs the scheduler created by itself on Airflow 3.4.1, 19:33 to 19:37 UTC on this PC,
each on a fresh compose project with the live BMKG and USGS feeds
([`airflow-scheduled-s12z.json`](results/airflow-scheduled-s12z.json),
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

## Airflow at its due time (2026-12-19)

One run the scheduler made at its own due time, on a stack that had been up for about 35
minutes with the DAG unpaused and nothing to catch up
([`airflow-due-s12ac.json`](results/airflow-due-s12ac.json), `scripts/measure_due.py`;
the question and the on-time rule were written down before the run in
[`docs/plan-s12ac.md`](plan-s12ac.md)). The setup is S12z's: a fresh compose project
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

## Airflow at its due time, on true UTC (2026-12-20)

S12ac again, a day later, with the PC's clock resynced and the true-UTC check done by the
script ([`airflow-due-s12ae.json`](results/airflow-due-s12ae.json),
`scripts/measure_due.py` as of `1a67d43`; the question, the formula and the on-time rule
were written down before the run in [`docs/plan-s12ae.md`](plan-s12ae.md)). Same set-up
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
