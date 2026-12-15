#!/usr/bin/env bash
# The whole quake_lake DAG in one `airflow dags test`, inside the Airflow image, run with
# `docker run --network none`: the fetch goes to tests/stub_sources.py on 127.0.0.1, which
# answers with the recorded fixtures, so the outcome is the same on every run. CI's airflow
# job runs it (the docker run line is there); the repository is mounted at /repo, and /out
# gets the logs. Expects SQLite (Airflow's default) as the metadata database.
#
# With STUB_FAIL=usgs it tests the failure path instead: the stub answers USGS with 503, the
# usgs task uses up the DAG's retries, its failure alert goes to the stub's /alert
# (QUAKE_LAKE_ALERT_WEBHOOK), and nothing downstream runs. CI mounts
# tests/fast_retries/airflow_local_settings.py for that run, so the retries are 1 s apart.
set -euo pipefail

# The failure path's checks below are written for USGS failing.
[[ -z ${STUB_FAIL:-} || $STUB_FAIL == usgs ]] || { echo "STUB_FAIL=$STUB_FAIL: only usgs is tested"; exit 1; }

python /repo/tests/stub_sources.py 8765 2> /out/stub.log &
up=
for _ in $(seq 50); do (exec 3<> /dev/tcp/127.0.0.1/8765) 2> /dev/null && up=1 && break; sleep 0.1; done
[[ -n $up ]] || { echo "the stub server did not start:"; cat /out/stub.log; exit 1; }

airflow db migrate > /out/db-migrate.txt 2>&1 || { tail -40 /out/db-migrate.txt; exit 1; }

if [[ -n ${STUB_FAIL:-} ]]; then
  # A fresh container: nothing has written silver or gold yet, so their absence below means
  # this run didn't write them.
  for path in /tmp/lake /app/lake/gold.duckdb /app/lake/gold_parquet; do
    [[ ! -e $path ]] || { echo "$path exists before the run"; exit 1; }
  done
  start=$SECONDS
  rc=0
  timeout -k 30s 5m airflow dags test quake_lake 2026-12-14 > /out/dags-test.txt 2>&1 || rc=$?
  took=$((SECONDS - start))
  echo "airflow dags test, USGS answering 503: $took s, exit $rc"
  # SystemExit("DagRun failed") is exit 1; 124 is the timeout.
  [[ $rc == 1 ]] || { tail -60 /out/dags-test.txt; exit 1; }
  # The DAG's 2-minute delays would take 4 minutes: the policy must have been loaded.
  ((took < 120)) || { echo "the retries weren't 1 s apart (fast_retries not loaded?)"; exit 1; }
  airflow dags list-runs quake_lake -o json > /out/runs.json
  run_id=$(python -c "import json; (r,) = json.load(open('/out/runs.json')); print(r['run_id'])")
  airflow tasks states-for-dag-run quake_lake "$run_id" -o json > /out/tasks.json
  db=$(airflow config get-value database sql_alchemy_conn)
  DB=${db#sqlite:///} python - << 'EOF'
import json
import os
import sqlite3
from pathlib import Path

(run,) = json.load(open("/out/runs.json"))
tasks = {t["task_id"]: t["state"] for t in json.load(open("/out/tasks.json"))}
print(run["run_id"], run["state"], tasks)
assert run["state"] == "failed", run
downstream = ["silver", "gold", "freshness", "export_gold"]
assert tasks == {
    "latest_only": "success",
    "bmkg": "success",
    "usgs": "failed",
    **dict.fromkeys(downstream, "upstream_failed"),
}, tasks

# The DAG's retries=2 (tests/test_dag.py pins it): usgs was tried 3 times, each time the
# fetch's own 4 attempts, all answered 503; the BMKG feeds were fetched once, as usual.
# On 3.4.1 a retry archives the try's row in task_instance and adds the next try's row.
tries = sorted(
    n
    for (n,) in sqlite3.connect(os.environ["DB"]).execute(
        "select try_number from task_instance where dag_id = 'quake_lake' and task_id = 'usgs'"
        " and run_id = ?",
        (run["run_id"],),
    )
)
assert tries == [1, 2, 3], tries
log = open("/out/stub.log").read().splitlines()
usgs = [line for line in log if '"GET /fdsnws/event/1/query?' in line]
assert len(usgs) == 3 * 4 and all('HTTP/1.1" 503 ' in line for line in usgs), usgs
bmkg = [line for line in log if '"GET /DataMKG/TEWS/' in line]
assert all('HTTP/1.1" 200 ' in line for line in bmkg), bmkg
feeds = sorted(line.split()[6] for line in bmkg)
names = ("autogempa", "gempadirasakan", "gempaterkini")
assert feeds == [f"/DataMKG/TEWS/{name}.json" for name in names], feeds

# One alert, once the retries were used up (a retried try sends none), naming the task,
# the try and the run; the log link follows on a line of its own.
alerts = [json.loads(line[6:]) for line in log if line.startswith("alert ")]
assert len(alerts) == 1, alerts
first, link = alerts[0]["text"].split("\n")
assert first == f"quake_lake task usgs failed for good (try 3) in run {run['run_id']}", first
assert link.startswith("Log: http") and link.endswith("/tasks/usgs?try_number=3"), link
print("the alert:", alerts[0])

# bmkg wrote bronze; nothing after the failed task wrote silver or gold.
assert len(list(Path("/tmp/lake/bronze/source=bmkg").rglob("*.json"))) == 3
assert not Path("/tmp/lake/bronze/source=usgs").exists()
for path in ("/tmp/lake/silver", "/app/lake/gold.duckdb", "/app/lake/gold_parquet"):
    assert not Path(path).exists(), path
print("usgs: 3 tries, 12 requests, 1 alert; no silver, no gold")
EOF
  exit
fi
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
