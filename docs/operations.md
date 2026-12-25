# Running it: the longer notes

[Back to the README](../README.md), which has the [quickstart](../README.md#quickstart).

## Upgrading a gold built before 2026-12-13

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
[later changes](bronze.md#usgss-late-events-and-revisions). To pick them up, run `quake-lake usgs --days
N` once before rebuilding silver, with N reaching back to the backfill: `uv run quake-lake usgs
--days N` locally, or the stack's first command above with `usgs --days N` in place of
`silver` (not run there either).

## The AWS deployment, planned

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
[`docs/aws-cost-estimate.md`](aws-cost-estimate.md) and set a budget alert first. The
outputs then give `BRONZE_URI` and `SILVER_URI` for the CLI, and the policies to attach.
For the alarms to email you, add `-var alarm_email=you@example.com` (or set
`TF_VAR_alarm_email`) and click the link AWS sends; without it they only show in the
CloudWatch console, or subscribe anything to the topic in the `ingest.alarms` output.
After the first scheduled runs, check which dimension sets EventBridge publishes for the
missed-run alarms (they query both; see the alarms' note in the [design decisions](design-decisions.md)):
`aws cloudwatch list-metrics --namespace AWS/Events --metric-name SuccessfulInvocationAttempts`.
Queries go to the `quake-lake` workgroup with `quake_lake` as the database (with the AWS
CLI, `--work-group quake-lake --query-execution-context Database=quake_lake`); none of this
has been run, since nothing has been applied.

## Commands, paths and source addresses

`make test` runs the offline tests (recorded responses, no network).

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

## MinIO

**With MinIO instead of a local folder:** `make minio` starts it on 127.0.0.1:9000 and creates
the `lake` bucket, then `make minio-run` runs the BMKG, USGS and silver steps (gold on MinIO runs in the Airflow stack) in a container, writing to
`s3://lake/bronze` and `s3://lake/silver`. The console is at http://127.0.0.1:9001 (user `quakelake`, password
`quakelake-local`, or your own from `.env`; see `.env.example`). To run the MinIO storage
tests, set the MinIO variables from `.env.example` and `QUAKE_LAKE_MINIO=1`, then
`uv run pytest -m minio`.
