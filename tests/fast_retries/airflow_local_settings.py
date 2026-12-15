"""CI's failure-path run of the DAG only (tests/dag_test.sh with STUB_FAIL): mounted as
$AIRFLOW_HOME/config/airflow_local_settings.py, where Airflow loads its cluster policies.

This one shortens every task's retry delay from the DAG's 2 minutes to 1 s, so the retries
run in seconds. The number of retries, the callbacks and the rest stay the DAG's own; the
DAG file, compose.yaml and the image are not changed, so no other run is affected.
"""

from datetime import timedelta
from typing import Any


def task_policy(task: Any) -> None:
    task.retry_delay = timedelta(seconds=1)
