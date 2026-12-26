# quake-lake

A medallion data lake of earthquakes in and around Indonesia since 2015: raw feeds in
**bronze** (S3, MinIO or a local folder) → one typed, deduplicated Parquet table in
**silver** → **gold** marts modelled with dbt and DuckDB → a Streamlit dashboard, scheduled
once a day by an Airflow DAG. The feeds are USGS's catalogue for a box around Indonesia
(M3.0 to M7.8 so far, mostly M4+) and BMKG's latest-events feeds, polled on each run.
Everything runs on one machine: `docker compose up` starts MinIO and Airflow and runs the
pipeline; without Docker, bronze and silver go to a folder and gold to a DuckDB file.

The same commands also run on a GitHub-hosted runner, on demand and not daily: the
[Live pipeline](https://github.com/Julminus/quake-lake/actions/workflows/live-pipeline.yml)
workflow takes the last 30 days' changes from the live feeds to tested gold and writes a summary.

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
[refreshed on 2026-12-14](docs/refresh-log.md#the-local-lake-refreshed-the-daily-way-2026-12-14) (newest event
11:06 UTC that day), captured on 2026-12-15 with headless Chrome by
`scripts/screenshot_dashboard.py`.</sub>

| At a glance | | Source |
|---|---|---|
| Empty folder to tested gold, whole history (2026-11-26) | **150.3 s**: 26,837 raw records → 26,816 events → 26,815 earthquakes (20,654 Indonesian; the screenshot is the later lake of 14 December) | [End to end](docs/end-to-end.md) |
| Data quality on that run | 13 typed fields and 8 value checks on every record, **0 quarantined**; 43 of 43 dbt tests passed | [End to end](docs/end-to-end.md) |
| A manual run of the daily DAG (2026-11-24, on Airflow 3.3.2 and with the older fetch), rebuilding silver and gold from all of bronze | **11.9 s**. Then, after 9 runs, Airflow's incrementally built gold matched a one-shot local rebuild row for row (26,798 earthquakes); the check caught a float-ordering bug | [Airflow](docs/airflow.md) |
| Tests | 447 offline tests (429 run on Windows, the other 18 in CI) at 100% branch coverage of the Python package | [Tests](docs/tests.md) |

## Results

Bronze (ingestion), silver (typed Parquet, validation, deduplication across sources,
provinces), gold (dbt models, tests and an incremental fact table), the dashboard and the
Airflow DAG that runs the pipeline daily are built and measured. Measured on this PC
(Windows 11, Docker Desktop, a home connection in Indonesia): the whole pipeline end to end
on 2026-11-26, and each layer on the day it was built, 2026-11-20 (bronze), 2026-11-21
(silver), 2026-11-22 (gold), 2026-11-24 (Airflow) and 2026-11-25 (Terraform), all UTC. The
[by-layer table](#by-layer) below is mostly later work, from 12 to 25 December, so its counts
are higher than the end-to-end run's; the detail pages have both. Where each number comes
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

What those steps check, and what the dashboard shows: [end to end](docs/end-to-end.md).

### By layer

| Result | Number | What it does and doesn't show |
|---|---|---|
| **The local lake today** (refreshed 2026-12-27) | 26,998 earthquakes, 20,800 of them counted as Indonesian; 64 of 64 `dbt build` nodes passed | An incremental silver build gave the same 146 files, byte for byte, as a full rebuild. This refresh ran on a laptop, so its times don't compare with the desktop's ([refresh log](docs/refresh-log.md)) |
| **Late data, found and fixed** | USGS changed 302 events in the 22 days after the backfill; **248 (82%) last changed more than 7 days after their origin time**, which the daily fetch, then by origin time, could not see | It has asked by update time since 2026-12-12: at least 50 to 176 events a week. The one-off catch-up at the switch left a gap: 6 earthquakes and 108 revisions that USGS made between 20 November and 5 December, to events from before November, were missing until 2026-12-26 ([refresh log](docs/refresh-log.md)). An event USGS moves out of the box would still keep its last version in it (none moved in a year) ([bronze](docs/bronze.md#usgss-late-events-and-revisions)) |
| **Silver checked against USGS** (2026-12-26 UTC) | `quake-lake reconcile`: 26,966 USGS events in silver, 26,970 at USGS, nothing missed; the 8 differences are changes USGS made after the last fetch. 3 requests, 13.6 s | On a copy of the lake without the fetch that closed the gap above, it lists that gap: 6 missing and 108 revised. It is run by hand, not by the DAG, and checks only USGS's events, not BMKG's or gold ([bronze](docs/bronze.md#silver-checked-against-usgs)) |
| **Incremental silver** | 0.28 s against 1.56 s for a full rebuild on the lake of 13 December; 0.57 s against 6.0 s with a year of polling added; same files each time | Medians of 7, with a model job running on the same PC. The added year is simulated from copies of real objects, so it measures reading and listing, not a growing silver. Not measured on S3 ([silver](docs/silver.md)) |
| **Provinces** | On land, 99.6% of 4,115 events agree with OpenStreetMap's boundaries (98.0% before the polygons) | At sea, where 85% of the events are, "nearest province" is a convention, not a border ([silver](docs/silver.md)) |
| **What counts as Indonesian** | 20,740 of 26,919 earthquakes (77%) on the gold of 2026-12-13 | The rule reads the country in USGS's place name, and is still open: the closest polygon rule by Cohen's kappa (0.25; within 100 km of a province) agrees with it for 76.2%, no better than calling every event Indonesian (77%) ([gold](docs/gold.md)) |
| **Airflow at its due time** | On 2026-12-20 the scheduler queued the daily run 0.50 ± 0.17 s after true 00:00 UTC | Two nights, one run each. The night before, the PC's clock was about 102 s behind, and so was the run. Neither stack was left running day to day ([Airflow](docs/airflow.md#airflow-at-its-due-time-on-true-utc-2026-12-20)) |
| **A live run off this PC** (2026-12-26) | On a GitHub-hosted runner, 411 events from USGS and 31 BMKG records became 421 earthquakes; 52 of 52 dbt data tests passed; the job took 27 s | [One run](https://github.com/Julminus/quake-lake/actions/runs/51993879535), started by its pull request, of 30 days of changes and not the whole history. USGS's count endpoint gave the same 106 events for the window. It runs on demand, has no schedule and keeps nothing ([what's next](docs/whats-next.md)) |
| **AWS, planned only** | Terraform plans 43 resources; about 63 cents a month as deployed | Never applied: the cost is an estimate from AWS's price list, the Lambda's timings are emulated on a PC ([Terraform](docs/terraform.md), [cost](docs/aws-cost-estimate.md)) |

### Tests

**447 offline tests** (recorded responses and small built records) at 100% branch
coverage of the Python package (CI fails below 90%). On Windows 429 of them run; the other 18
need Airflow, MinIO or Linux, and CI runs them. `dbt build` runs 52 data tests and 2 unit
tests of its own. To see that the checks have teeth, two scripts plant bugs one at a time: 96
of 97 in `infra/` and 32 of 33 in the dashboard fail a test. What each group covers, and the two
that don't fail: [tests](docs/tests.md), [Terraform](docs/terraform.md).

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

- **Bronze** is the raw JSON as the source sent it, one `ingest_date` (UTC) per run.
- **Silver** is one Parquet table, a file per month: typed, validated (failed records go to a
  quarantine file with their raw record), deduplicated across both sources, with a province for
  every event. `quake-lake silver` rebuilds it from all of bronze; `--incremental` writes the
  same files from saved state and the newest days.
- **Gold** is a dbt project ([`transform/`](transform/)) on DuckDB: an incremental fact table, a
  province dimension and three aggregates, all five also exported as Parquet.
- **Airflow** 3.4 runs the DAG, which schedules the same commands daily at 00:00 UTC, with retries, a deadline
  alert and an optional chat webhook ([`dags/quake_lake_daily.py`](dags/quake_lake_daily.py)).

Bronze's layout, silver's columns, the gold models, the DAG and the AWS diagram:
[how it works](docs/how-it-works.md).

## Quickstart

Needs [uv](https://docs.astral.sh/uv/) and GNU make; Docker for MinIO. On Windows, clone into a
folder whose path is under about 110 characters, or enable long paths: dbt's `metricflow`
dependency puts a module 145 characters deep in `.venv`, and past Windows' 260-character limit
`dbt build` fails with `No module named 'metricflow_semantic_interfaces...'`. Run the commands in
Git Bash: Windows PowerShell 5.1 doesn't accept `&&`.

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

`make test` runs the offline tests (recorded responses, no network). `make infra-check` and
`make plan` check and plan the AWS deployment with no AWS account, and nothing is created; they need
Terraform, and `make infra-check` tflint too ([install links](docs/operations.md#the-aws-deployment-planned)).

Upgrading an older lake, MinIO without Airflow, the environment variables and planning against AWS:
[running it](docs/operations.md).

## Design decisions and trade-offs

The ones that shape the pipeline most. The rest, with the limits of each, are in
[the full page](docs/design-decisions.md).

- **Bronze stores the bytes the source sent, unchanged.** It only refuses answers without the shape
  of the real feed, so silver's logic can change and be re-run without fetching anything again.
- **A look-back by update time, with no watermark.** Each daily run asks for everything USGS added,
  revised or deleted in the 7 days before it. Re-running it is safe, and the overlap covers six
  failed runs in a row.
- **BMKG is polled first.** Its feeds hold only the latest events, so what scrolls off between polls
  is gone. The Lambda handler polls it before USGS, and the planned AWS schedule hourly; the Airflow DAG
  polls it once a day.
- **The full silver rebuild is the default.** The same bronze gives the same bytes, with no state to
  keep. `--incremental` replays the same steps instead of merging, and falls back to a full rebuild,
  saying why, when its state doesn't fit.
- **Validate first, then deduplicate.** A broken revision goes to quarantine and the last good
  version stays in silver.
- **USGS's row wins a match with BMKG** (within 10 s and 100 km), and `bmkg_id` keeps the link.
- **Gold's fact table is incremental by row hash.** Silver has no "loaded since" column and events can
  leave it, so the model rewrites the rows whose hash is new and deletes the ids silver no longer
  has. At 27,000 rows this saves no time.
- **Airflow runs the CLI from a virtualenv of its own,** so its pinned dependencies and dbt's never
  have to agree. The cost is a 2.19 GB image.
- **One run at a time.** Silver is rebuilt whole and gold is one DuckDB file, so two runs would race.
  A backfill needs `--max-active-runs 1`, and can still overlap a scheduled run.
- **The dashboard opens gold read-only and closes it at once,** because DuckDB lets one process write
  a file or others read it, not both.
- **CI runs the whole DAG with no network,** once on recorded answers and once with USGS failing, in
  the Airflow image. Only `freshness` is marked done instead of run there, because the recordings are
  weeks old.
- **The Lambda may write bronze and its own logs, nothing else,** and the plan has an alarm for a scheduled run that
  never happens, not only for one that fails.

## Limits

- **Airflow has not been left running day to day.** The two runs at their due time were each on a fresh
  stack, removed afterwards.
- **AWS is a plan.** Only an apply would show whether AWS accepts it, how the Lambda performs there and
  what a month costs.
- **This is the global catalogue's view.** 99.7% of the backfill's events with a magnitude are M4.0 or
  more, and the USGS box also takes in parts of the Philippines, Timor-Leste and Papua New Guinea.
- **BMKG's feeds forget.** One poll a day sees every felt event only while no more than 15 happen in
  a day.
- **Splitting a USGS query past its 20,000-event limit was only tested offline,** on recorded and
  stand-in answers; no week here has come near the limit. `quake-lake reconcile` does split
  live, but it stores nothing.
- **The timings are from one PC** (the last refresh from a laptop, the live run from a GitHub runner), and many are single runs. The
  detail pages say which, and what else was running.
- **The stack is for one machine:** no login, bound to 127.0.0.1. It is not a deployment.

## Detail pages

| Page | What is in it |
|---|---|
| [How it works](docs/how-it-works.md) | Layouts, silver's columns, the gold models, the DAG, the AWS version |
| [Running it](docs/operations.md) | Upgrading an older lake, the AWS plan, settings, MinIO |
| [Design decisions and trade-offs](docs/design-decisions.md) | Every decision, with its reasons and limits |
| [End to end](docs/end-to-end.md) | The timed run from an empty folder |
| [Bronze](docs/bronze.md) | The backfill, USGS's late events and deletions, the 20,000-event limit |
| [Silver](docs/silver.md) | Deduplication, provinces, incremental against full |
| [Gold](docs/gold.md) | The marts, what counts as Indonesian, freshness |
| [Airflow](docs/airflow.md) | Runs, retries, alerts, the scheduler at its due time |
| [Terraform](docs/terraform.md), [AWS cost](docs/aws-cost-estimate.md) | The plan, its checks and the estimate |
| [Tests](docs/tests.md) | What each group of tests covers |
| [Refresh log](docs/refresh-log.md) | Each refresh of the local lake since 2026-12-14 |
| [What checked it](docs/how-this-was-built.md) | The checks and review rounds behind each session |
| [What's next, and what was done](docs/whats-next.md) | The full list, with dates |
| [Raw results](docs/results/README.md) | The measurement files, and how to re-run each |

## How this was built

[Claude Code](https://claude.com/claude-code), Anthropic's coding agent running Claude Opus,
built the six layers of this repository in six sessions, each one layer of a written plan (the
plan is not in the repository). Each of the six was a headless run started at 01:00 by a
scheduled task. Later sessions added this section (2026-11-28) and, from 2026-12-11, the
[work since](docs/whats-next.md): 161 of the 273 commits on `main` by 2026-12-25. Every commit
the six sessions made carries a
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

**What checked it:** the linters and tests (and, from S11, the Terraform checks) on an export of the
staged files before every commit, CI, and Claude reviewer agents that hadn't written the code, in 21
rounds during the six sessions. In 11 of the later additions the last round's fixes had no reviewer of
their own until 2026-12-15. The counts, the CI failures and what the reviewers found: [what checked it](docs/how-this-was-built.md).

**What still needs a person** (as of 2026-11-28). Every check above was automated or done by
AI agents. The results that most need a person:

- **The AWS deployment.** `infra/` has never been applied, so the Lambda's timings are
  emulated on a PC and the cost is an estimate ([`aws-cost-estimate.md`](docs/aws-cost-estimate.md)).
- **What counts as an Indonesian earthquake.** The rule (Indonesian unless USGS's place names
  another country) is a default chosen in S9 and still open; its measured limit is under
  "The country list is a seed, not code" in the [design decisions](docs/design-decisions.md#gold).
- **The provinces.** Each event's province was measured against OCHA's and OpenStreetMap's
  polygons (on land, 99.6% agree with OpenStreetMap's since the polygons of 2026-12-13;
  at sea the reference is itself a nearest-province rule, [Silver](docs/silver.md)), not
  spot-checked by someone who knows the places; at sea, "nearest province" is a convention.

## What's next

- **Gold in BigQuery and Looker Studio** (not built; there's no Google Cloud account here).
- **AWS, later:** an apply, then the Lambda's real duration and memory and a month's bill measured; a
  remote state backend; the gold export on a schedule; dbt reading silver on S3.
- **The live pipeline on GitHub Actions, later:** a schedule (today it runs only on demand).
- **Airflow, later:** a stack left running day to day, and a failure for good under the scheduler
  (only seen in a manual alert check so far).
- **Gold, later:** the owner's choice of which events count as in Indonesia.
- **Silver and bronze, later:** a cache of every known place, and a wider box for events USGS moves
  out, if either is ever needed.

The details, and what is already done: [what's next, in full](docs/whats-next.md).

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
