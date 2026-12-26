# How it works

[Back to the README](../README.md), which has the diagram of the whole pipeline.

## Bronze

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
- **`quake-lake reconcile`** compares silver with USGS's whole catalogue, writes nothing, and exits
  1 with the command to run when a change was missed ([how](bronze.md#silver-checked-against-usgs)).
- **`quake_lake.handler.lambda_handler`** reads `BRONZE_URI` and an optional event
  `{"sources": ["usgs", "bmkg"], "days": 7}`. It polls BMKG's three feeds first, one at a time,
  then USGS. If one feed or source fails, the rest still write their snapshots, and then the
  invocation fails, so Lambda's retries and alarms see it.

![quake-lake usgs and quake-lake bmkg writing into s3://lake/bronze on a local MinIO, then quake-lake silver rebuilding s3://lake/silver](img/ingest.svg)

<sub>Real output, recorded by `scripts/render_screenshot.py` against the MinIO from `compose.yaml`.</sub>

- **Storage** is one URI: a folder, or `s3://bucket/prefix`. S3 goes through plain boto3, so
  MinIO is selected with the standard `AWS_ENDPOINT_URL_S3` variable, not a code path of its own.
## Silver

- **`quake-lake silver`** rebuilds silver (`$SILVER_URI`, else `lake/silver`) from every
  bronze object; `quake-lake silver --incremental` writes the same files from the state the
  last run left and only the bronze objects of the days since
  ([why it gives the same answer](design-decisions.md)):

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

## Gold

- **`make gold`** (`dbt build` on the project in [`transform/`](../transform/)) reads silver in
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

![dbt's lineage graph: the silver events and province sources, through staging and int_earthquakes, to fct_earthquakes, dim_province and the two aggregates](img/gold-lineage.png)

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
dashboard's file lock in the [design decisions](design-decisions.md)), and the shape Athena or BigQuery would load. With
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

## Dashboard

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

## Airflow

- **`docker compose up -d --wait`** (or `make airflow`) starts MinIO, Postgres and Airflow
  3.4 (LocalExecutor: an API server, a scheduler that runs the tasks, a DAG processor). The
  DAG in [`dags/quake_lake_daily.py`](../dags/quake_lake_daily.py) is unpaused and runs at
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
  `QUAKE_LAKE_ALERT_WEBHOOK` is set in `.env` (see [`.env.example`](../.env.example)). The UI is at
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

## AWS (planned, never applied)

- **[`infra/`](../infra/)** is the AWS version, in Terraform (planned, never applied): the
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
