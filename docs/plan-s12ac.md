# S12ac plan: a run made at its due time by a stack already up

Written 2026-12-19, before the run. The run uses `scripts/measure_due.py` as committed with
this file; its output is `docs/results/airflow-due-s12ac.json`.

## The question

S12z's two scheduled runs were catch-up runs: the scheduler made each one the moment the DAG
was unpaused, about 19.6 h after its 00:00 UTC. README What's next ("Airflow, later") says a
run made at its due time by a stack already up is still unobserved. S12ac observes one: does
Airflow 3.4.1's scheduler, with the DAG unpaused well before 00:00 UTC and nothing to catch
up, create the `@daily` run at 00:00 UTC, and how late?

## How

```
uv run python scripts/measure_due.py --start-date 2026-12-19 --yes
```

started between 06:25 and 06:50 by the PC clock (UTC+7; due time 07:00:00 local =
2026-12-19T00:00:00Z). The script refuses to start under 5 minutes before the due time
(by this PC's clock), after it, or more than 3 hours before it, and refuses to unpause under
2 minutes before it (by the scheduler container's clock).

- Its own compose project `quake-lake-s12ac` on fresh volumes; `down -v` before and at the
  end, only after `docker compose config` says the project is `quake-lake-s12ac`. Same host
  ports as the main stack, and `docker stats` is read by the `quake-lake-` name prefix: the
  main `quake-lake` stack must be stopped. Docker Desktop must already be running.
- The S12z override (temporary file): `QUAKE_LAKE_START_DATE=2026-12-19`, the DAG paused at
  creation, alerts to the stub receiver. Nothing is triggered by hand.
- `docker compose build`, then `up -d --wait`, wait for the DAG to be parsed, assert it is
  paused and has no run, unpause through REST `PATCH`.
- Until 00:00 UTC by the container's clock (this PC's clock plus the offset read at `up`):
  poll every 5 s. A run seen earlier is recorded (`runs_seen_before_due_estimate`), not
  fatal, since the estimate is off by up to half a `docker exec`; whether it really came
  early is decided by Airflow's own `queued_at` (asserted `>= due` after saving). A failed
  poll is recorded (`poll_errors`) and the wait goes on. Then wait (up to 10 min) for the
  one run, and (up to 30 min) for it to finish.

## What is recorded

- Due time; the run as the API gives it (`run_after`, logical date, data interval,
  `queued_at`, `start_date`, `end_date`, run type, triggered by, state).
- Lags from the due time, all from Airflow's own timestamps (the containers' clock): to
  queued, to the run's start, to the earliest task start, to the end.
- Every task's tries (start, end, duration, state; error lines of a failed try), durations
  per task, gold row counts (as S12z), alert POSTs received and callback lines in the log.
- Clocks, at `up` and at the end: the scheduler container's UTC against this PC's (the PC is
  known to run about 78 s behind), and the `docker exec` round trip that bounds the reading.
- Airflow version (`airflow version`), image sizes, `docker compose up` seconds, the DAG's
  state before the unpause and after the run, how many runs exist afterwards.
- Memory: Windows commit charge and RAM in use before and after the build, after `up`, and
  once a minute while waiting (plus any sample that crossed a limit); each container's peak
  (`docker stats`, from the unpause on). The script stops, saving what it has, past 36 GB
  commit or 27 GB RAM at any of those samples; it does not sample during the build itself
  (S12z's peak, build included, was 30.9 GB commit from a 17.4 GB start).
- The run and its lags are saved before gold is read: after a failed run gold may not
  exist, and `gold_rows` then holds the error.

## What counts as on time (decided before the run)

**On time = the run's `run_after` is 2026-12-19T00:00:00Z and it was queued at most 60 s
after it** (`queued_at - due <= 60 s`). The scheduler's loop runs about once a second when
idle, so a healthy scheduler should queue within a few seconds; 60 s leaves room for a slow
loop on a laptop without calling a missed minute on time. The lag to the first task's start
is recorded but has no threshold.

The script also asserts, after saving: exactly one run, run type `scheduled`, triggered by
`timetable`, logical date = `run_after` = the due time, queued no earlier than it. A run
state other than `success` (a live BMKG/USGS failure) is recorded, not asserted.

## What it cannot show

- Lags are measured on the scheduler's own clock (the WSL VM's), not against true UTC; the
  PC clock is behind and no NTP source is read. "At 00:00" means 00:00 as the scheduler
  sees it.
- One run on one night: not a long-lived stack's day-to-day behaviour, and not a failure for
  good under the scheduler.
