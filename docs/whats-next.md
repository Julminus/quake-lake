# What's next, and what was done

[Back to the README](../README.md), which has the short list.

- **Gold in BigQuery and Looker Studio** (not built; there's no Google Cloud account here):
  the marts as Parquet (`quake-lake export-gold` writes them since 2026-12-12), loaded with `bq load
  --source_format=PARQUET`, and a Looker Studio report on them.
- **AWS, later:** an apply (then measured: the Lambda's real duration
  and memory, a month's bill; an Athena query on the gold tables); a remote state backend;
  the export of gold's marts run on a schedule (it's a CLI command today); dbt reading silver
  on S3 (its `minio` target
  is MinIO-only). (Done: alarms on the function's errors and throttles and on each
  schedule's missed runs, with an SNS topic, 2026-12-13.)
- **The live pipeline on GitHub Actions, later:** a schedule. `.github/workflows/live-pipeline.yml`
  runs on demand (and on a pull request that changes it or its script), so it shows that the pipeline works on a
  machine other than the author's, not that it runs day to day. Each run starts from an empty lake
  and keeps nothing, so it builds no history and BMKG's feeds are still only polled when somebody
  runs something. (Done, 2026-12-26 UTC: the workflow and `scripts/live_run.py`, which runs the
  daily DAG's commands on the last 30 days' changes. [The first run](https://github.com/Julminus/quake-lake/actions/runs/51993879535),
  whose log GitHub deletes in time: 411 events from USGS (106 from the window, 305 older ones
  revised or added late, none deleted) and 31 BMKG records → 421 earthquakes, 319 of them counted
  as Indonesian; 0 quarantined, 52 of 52 data tests and 2 of 2 unit tests passed, the newest event
  16.2 hours old; 14 s for the pipeline, 27 s for the job with uv's cache warm. USGS's count
  endpoint, asked separately after the run, gave the same 106. The failures were forced on a PC
  and not on the runner: each source answering 503, BMKG 403, USGS a page that isn't JSON, either
  one no events, both refusing the connection, both timing out, a failing dbt test and stale
  data. Each made the script exit 1 and name the step.)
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
  owner chooses one of the measured alternatives (see [gold's results](gold.md)). (Done: local days per time zone, 2026-12-11; the marts as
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
- **Reconcile, later:** run `quake-lake reconcile` on a schedule (weekly would do), so a gap raises
  an alert instead of waiting for somebody to look. (Done, 2026-12-27: the command itself, checked
  on the real lake and on a copy with the old gap put back
  ([bronze](bronze.md#silver-checked-against-usgs)).)
- **Done, 2026-12-14:** a query over USGS's 20,000-event limit is split by origin time.
  Only tested on recorded answers, since no week here has come near the limit; the CLI's
  event total counts an event that sits exactly on a cut twice (silver keeps one). Its
  memory, measured offline at full scale on 2026-12-13 UTC, fits the 256 MB Lambda (44%;
  about 56 to 59% if the cuts fall badly, so a larger mass revision would need 512 MB or
  pieces stored as they arrive).
