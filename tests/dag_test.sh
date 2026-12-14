#!/usr/bin/env bash
# The whole quake_lake DAG in one `airflow dags test`, inside the Airflow image, run with
# `docker run --network none`: the fetch goes to tests/stub_sources.py on 127.0.0.1, which
# answers with the recorded fixtures, so the outcome is the same on every run. CI's airflow
# job runs it (the docker run line is there); the repository is mounted at /repo, and /out
# gets the logs. Expects SQLite (Airflow's default) as the metadata database.
set -euo pipefail

python /repo/tests/stub_sources.py 8765 2> /out/stub.log &
up=
for _ in $(seq 50); do (exec 3<> /dev/tcp/127.0.0.1/8765) 2> /dev/null && up=1 && break; sleep 0.1; done
[[ -n $up ]] || { echo "the stub server did not start:"; cat /out/stub.log; exit 1; }

airflow db migrate > /out/db-migrate.txt 2>&1 || { tail -40 /out/db-migrate.txt; exit 1; }
# freshness compares silver's newest event with the clock, and the recordings are weeks old:
# it would always fail here (the airflow job checks that it does), so it is marked successful.
# 2026-12-14 is the logical date: usgs asks for the 7 days before it (the stub ignores that).
# A failing task retries twice, 2 minutes apart: 10 minutes is a hang (CI stops the whole script at 14).
start=$SECONDS
timeout -k 30s 10m airflow dags test quake_lake 2026-12-14 --mark-success-pattern '^freshness$' \
  > /out/dags-test.txt 2>&1 || { echo "dags test exited $? (124: timed out)"; tail -60 /out/dags-test.txt; exit 1; }
echo "airflow dags test: $((SECONDS - start)) s"

# The run and every task succeeded, whatever the exit code says.
airflow dags list-runs quake_lake -o json > /out/runs.json
run_id=$(python -c "import json; (r,) = json.load(open('/out/runs.json')); print(r['run_id'])")
airflow tasks states-for-dag-run quake_lake "$run_id" -o json > /out/tasks.json

/app/.venv/bin/python - << 'EOF'
import json

import duckdb

(run,) = json.load(open("/out/runs.json"))
tasks = {t["task_id"]: t["state"] for t in json.load(open("/out/tasks.json"))}
print(run["run_id"], run["state"], tasks)
assert run["state"] == "success", run
assert tasks == dict.fromkeys(
    ["latest_only", "bmkg", "usgs", "silver", "gold", "freshness", "export_gold"], "success"
), tasks

# The stub got the three BMKG feeds and one USGS query, and answered each.
log = open("/out/stub.log").read().splitlines()
assert len(log) == 4 and all('HTTP/1.1" 200 ' in line for line in log), log
# The usgs task's template: the 7 days before the logical date, deletions included.
(usgs,) = [line for line in log if "/fdsnws/event/1/query?" in line]
for part in ("endtime=2026-12-14T00%3A00%3A00", "updatedafter=2026-12-07T00%3A00%3A00",
             "includedeleted=true"):
    assert part in usgs, usgs

# 31 BMKG records + 63 USGS = 94; silver drops 2 repeats and merges 1 BMKG event into USGS's.
run_log = open("/out/dags-test.txt").read()
for line in ("read 4 bronze objects, 94 records", "dropped 2 repeats of an event id",
             "merged 1 BMKG event into the USGS event it matches", "wrote 91 events in"):
    assert line in run_log, line
gold = duckdb.connect("/app/lake/gold.duckdb", read_only=True)
assert gold.execute("select count(*) from fct_earthquakes").fetchone()[0] == 91
marts = {
    "dim_province": 38,
    "fct_earthquakes": 91,
    "agg_daily_activity": 99,
    "agg_daily_activity_local": 239,
    "agg_province_magnitude": 36,
}
rows = {
    m: gold.execute(f"select count(*) from '/app/lake/gold_parquet/{m}.parquet'").fetchone()[0]
    for m in marts
}
assert rows == marts, rows
print("gold and its Parquet export hold the expected rows:", rows)
EOF
