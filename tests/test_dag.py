"""The Airflow DAG (dags/) and its alert callbacks (plugins/).

Airflow isn't a dev dependency (it doesn't run on Windows, and its pins would have to
agree with dbt's), so the DAG tests skip without it; CI runs them in the Airflow image
(`docker compose run airflow-cli`) with QUAKE_LAKE_AIRFLOW=1, which makes a missing or
broken Airflow fail them instead. The callbacks are plain Python and run everywhere.
"""

from __future__ import annotations

import json
import logging
import os
import socket
import sys
import threading
from datetime import UTC, datetime, timedelta
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from types import SimpleNamespace

import pytest

ROOT = Path(__file__).parent.parent
sys.path.insert(0, str(ROOT / "plugins"))  # Airflow puts its plugins folder on the path too

import quake_lake_alerts  # noqa: E402
from quake_lake_alerts import (  # noqa: E402
    deadline_message,
    failure_message,
    missed_deadline,
    task_failed,
)


def test_the_deadline_callback_logs_the_run_and_the_deadline(caplog):
    # The context Airflow passes: the REST API's fields for the run, and the deadline.
    context = {
        "dag_run": {
            "dag_id": "quake_lake",
            "dag_run_id": "scheduled__2026-11-24T00:00:00+00:00",
            "state": "running",
        },
        "deadline": {"id": "x", "deadline_time": "2026-11-24 01:00:00+00:00"},
    }
    with caplog.at_level(logging.ERROR, logger="quake_lake_alerts"):
        missed_deadline(context)
    assert caplog.messages == [
        "quake_lake run scheduled__2026-11-24T00:00:00+00:00 missed its deadline of "
        "2026-11-24 01:00:00+00:00 (state: running)"
    ]


def test_the_deadline_callback_survives_an_empty_context(caplog):
    with caplog.at_level(logging.ERROR, logger="quake_lake_alerts"):
        missed_deadline({})
    assert caplog.messages == ["None run None missed its deadline of None (state: None)"]


def test_the_deadline_message_says_how_long_ago_the_run_was_queued():
    context = {
        "dag_run": {
            "dag_id": "quake_lake",
            "dag_run_id": "scheduled__2026-11-24T00:00:00+00:00",
            "state": "running",
            "queued_at": "2026-11-24T00:00:02.5Z",  # the JSON the REST API model dumps
        },
        "deadline": {"id": "x", "deadline_time": "2026-11-24 01:00:02.5+00:00"},
    }
    now = datetime(2026, 11, 24, 1, 0, 5, tzinfo=UTC)
    assert deadline_message(context, now) == (
        "quake_lake run scheduled__2026-11-24T00:00:00+00:00 missed its deadline of "
        "2026-11-24 01:00:02.5+00:00 (state: running), queued 60 min ago"
    )


def test_the_deadline_message_from_the_context_airflow_3_4_1_passed():
    # Recorded live (docs/results/alerts-s12u.log): a subset of the dag_run fields 3.4.1
    # sent (its null logical_date included) and a datetime deadline_time, where the tests
    # above use a string; 30.2 s since queued prints as "1 min".
    context = {
        "dag_run": {
            "dag_id": "quake_lake",
            "dag_run_id": "manual__2026-12-14T18:41:25.378442+00:00",
            "state": "running",
            "queued_at": "2026-12-14T18:41:25.406856Z",
            "logical_date": None,
        },
        "deadline": {
            "id": "01a275dc-0df9-7ad4-8365-7c44b298033a",
            "deadline_time": datetime(2026, 12, 14, 18, 41, 55, 406856, tzinfo=UTC),
        },
    }
    now = datetime(2026, 12, 14, 18, 41, 55, 599736, tzinfo=UTC)
    assert deadline_message(context, now) == (  # the text the receiver got
        "quake_lake run manual__2026-12-14T18:41:25.378442+00:00 missed its deadline of "
        "2026-12-14 18:41:55.406856+00:00 (state: running), queued 1 min ago"
    )


@pytest.mark.parametrize("queued_at", [None, "2026-11-24T00:00:00", "soon"])
def test_the_deadline_message_without_a_usable_queued_time(queued_at):
    # None, a time with no zone (can't be compared with an aware now) and a bad value.
    context = {"dag_run": {"dag_id": "quake_lake", "dag_run_id": "x", "queued_at": queued_at}}
    assert deadline_message(context, datetime(2026, 11, 24, 1, tzinfo=UTC)) == (
        "quake_lake run x missed its deadline of None (state: None)"
    )


class FakeTaskInstance:
    dag_id = "quake_lake"
    task_id = "usgs"
    try_number = 3
    run_id = "scheduled__2026-11-24T00:00:00+00:00"
    log_url = (
        "http://localhost:8080/dags/quake_lake/runs/scheduled__2026-11-24T00%3A00%3A00%2B00%3A00"
        "/tasks/usgs?try_number=3"
    )


class NoConfigTaskInstance(FakeTaskInstance):
    @property
    def log_url(self) -> str:
        raise RuntimeError("no [api] base_url")


def test_the_failure_message_names_the_task_try_and_run_and_links_the_log():
    assert failure_message({"ti": FakeTaskInstance()}) == (
        "quake_lake task usgs failed for good (try 3) in run scheduled__2026-11-24T00:00:00+00:00"
        f"\nLog: {FakeTaskInstance.log_url}"
    )


def test_the_failure_message_without_a_log_url_or_a_task_instance():
    assert failure_message({"ti": NoConfigTaskInstance()}) == (
        "quake_lake task usgs failed for good (try 3) in run scheduled__2026-11-24T00:00:00+00:00"
    )
    assert failure_message({}) == "None task None failed for good (try None) in run None"


@pytest.fixture
def receiver():
    """A local webhook: records each POST's path, headers and body, answers `status`."""
    received: list[tuple[str, str | None, bytes]] = []
    status = [200]

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            body = self.rfile.read(int(self.headers["Content-Length"]))
            received.append((self.path, self.headers["Content-Type"], body))
            self.send_response(status[0])
            if 300 <= status[0] < 400:
                self.send_header("Location", "/moved")
            self.end_headers()

        def do_GET(self):  # where urllib would send a redirected POST, body dropped
            received.append((self.path, None, b""))
            self.send_response(200)
            self.end_headers()

        def log_message(self, *args):
            pass

    server = HTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield f"http://127.0.0.1:{server.server_port}", received, status
    server.shutdown()
    server.server_close()


def test_the_failure_callback_posts_slack_json_to_the_webhook(monkeypatch, receiver, caplog):
    url, received, _ = receiver
    monkeypatch.setenv("QUAKE_LAKE_ALERT_WEBHOOK", f"{url}/hooks/T000/SECRET")
    with caplog.at_level(logging.INFO, logger="quake_lake_alerts"):
        task_failed({"ti": FakeTaskInstance()})
    ((path, content_type, body),) = received
    assert (path, content_type) == ("/hooks/T000/SECRET", "application/json")
    assert json.loads(body) == {"text": failure_message({"ti": FakeTaskInstance()})}
    assert "SECRET" not in caplog.text


def test_the_deadline_callback_posts_to_the_webhook(monkeypatch, receiver):
    url, received, _ = receiver
    monkeypatch.setenv("QUAKE_LAKE_ALERT_WEBHOOK", url)
    missed_deadline({"dag_run": {"dag_id": "quake_lake", "dag_run_id": "manual__x"}})
    ((_, _, body),) = received
    assert json.loads(body)["text"].startswith("quake_lake run manual__x missed its deadline")


@pytest.mark.parametrize("value", [None, "", "  "])
def test_no_webhook_no_network(monkeypatch, value):
    if value is None:
        monkeypatch.delenv("QUAKE_LAKE_ALERT_WEBHOOK", raising=False)
    else:
        monkeypatch.setenv("QUAKE_LAKE_ALERT_WEBHOOK", value)

    def no_network(*args, **kwargs):
        raise AssertionError("urlopen called")

    monkeypatch.setattr(quake_lake_alerts, "_open", no_network)
    task_failed({"ti": FakeTaskInstance()})
    missed_deadline({})


@pytest.mark.parametrize("code", [301, 302, 303, 307])
def test_a_redirect_is_logged_not_followed(monkeypatch, receiver, caplog, code):
    # Followed, a 301-303 would turn the POST into a body-less GET that answers 200: lost.
    url, received, status = receiver
    status[0] = code
    monkeypatch.setenv("QUAKE_LAKE_ALERT_WEBHOOK", f"{url}/hooks/SECRET")
    with caplog.at_level(logging.WARNING, logger="quake_lake_alerts"):
        task_failed({"ti": FakeTaskInstance()})
    assert [r[0] for r in received] == ["/hooks/SECRET"]
    assert f"HTTPError {code}" in caplog.text
    assert "SECRET" not in caplog.text


def silent_port():
    """A port that accepts connections and never answers."""
    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    sock.listen()
    return sock


@pytest.mark.parametrize(
    "case",
    # "closed port" is a refused connection on Linux; Windows retries the SYN until the timeout.
    ["http 500", "closed port", "timeout", "bad url"],
)
def test_a_failed_post_is_logged_without_the_url_and_never_raises(
    monkeypatch, receiver, caplog, case
):
    url, _, status = receiver
    sock = silent_port()
    monkeypatch.setattr(quake_lake_alerts, "TIMEOUT_S", 0.2)
    if case == "http 500":
        status[0] = 500
        hook = f"{url}/SECRET"
    elif case == "closed port":
        port = sock.getsockname()[1]
        sock.close()  # nothing listens there now
        hook = f"http://127.0.0.1:{port}/SECRET"
    elif case == "timeout":
        hook = f"http://127.0.0.1:{sock.getsockname()[1]}/SECRET"
    else:
        hook = "hooks.example/SECRET"  # no scheme (urllib's own error would quote it)
    monkeypatch.setenv("QUAKE_LAKE_ALERT_WEBHOOK", hook)
    with caplog.at_level(logging.WARNING, logger="quake_lake_alerts"):
        task_failed({"ti": FakeTaskInstance()})
    sock.close()
    warnings = [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]
    assert len(warnings) == 1
    assert warnings[0].startswith("could not send the alert to QUAKE_LAKE_ALERT_WEBHOOK: ")
    assert "SECRET" not in caplog.text
    if case == "http 500":
        assert warnings[0].endswith("HTTPError 500")


@pytest.mark.parametrize(
    "hook",
    # urllib "opens" an existing file: and any data: URL without an error, so the alert was
    # lost without a word; ftp: failed loudly, but isn't a webhook either.
    [Path(__file__).resolve().as_uri(), "data:,SECRET", "ftp://127.0.0.1:9/SECRET"],
)
def test_a_webhook_that_is_not_http_is_logged_not_opened(monkeypatch, caplog, hook):
    def no_network(*args, **kwargs):
        raise AssertionError("urlopen called")

    monkeypatch.setattr(quake_lake_alerts, "_open", no_network)
    monkeypatch.setenv("QUAKE_LAKE_ALERT_WEBHOOK", hook)
    with caplog.at_level(logging.WARNING, logger="quake_lake_alerts"):
        task_failed({"ti": FakeTaskInstance()})
    warnings = [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]
    assert warnings == ["could not send the alert to QUAKE_LAKE_ALERT_WEBHOOK: not an http(s) URL"]
    assert "SECRET" not in caplog.text


def load_dags():
    if not os.environ.get("QUAKE_LAKE_AIRFLOW"):
        pytest.importorskip("airflow")
    from airflow.dag_processing.dagbag import DagBag

    return DagBag(str(ROOT / "dags"))


@pytest.fixture(scope="module")
def dag():
    bag = load_dags()
    assert bag.import_errors == {}
    return bag.dags["quake_lake"]


def test_the_tasks_run_in_pipeline_order(dag):
    downstream = {t.task_id: t.downstream_task_ids for t in dag.tasks}
    assert downstream == {
        "latest_only": {"bmkg", "freshness"},
        "bmkg": {"silver"},
        "usgs": {"silver"},
        "silver": {"gold"},
        "gold": {"freshness", "export_gold"},
        "freshness": set(),
        "export_gold": set(),
    }
    # In a catch-up run latest_only skips bmkg; silver must run anyway, but not after a failure.
    assert dag.get_task("silver").trigger_rule == "none_failed"
    assert {dag.get_task(t).trigger_rule for t in ("bmkg", "gold", "freshness", "export_gold")} == {
        "all_success"
    }


def test_daily_with_catch_up_one_run_at_a_time(dag):
    # Airflow 3's default for a cron schedule: no data interval, a run at 00:00 UTC.
    assert type(dag.timetable).__name__ == "CronTriggerTimetable"
    assert dag.timetable.expression == "0 0 * * *"
    assert dag.catchup
    assert dag.max_active_runs == 1


def utc(text: str | None) -> datetime | None:
    return text and datetime.fromisoformat(text).replace(tzinfo=UTC)


@pytest.mark.parametrize(
    ("logical_date", "run_after", "until"),
    [
        # A scheduled (or catch-up, or backfill) run: 00:00 UTC.
        ("2026-11-24T00:00:00", "2026-11-24T00:00:00", "2026-11-24T00:00:00+00:00"),
        # A manual run for a past time fetches the week before it, not the week before now.
        ("2026-11-21T12:00:00", "2026-11-24T19:56:11", "2026-11-21T12:00:00+00:00"),
        # A manual run without a logical date: the week before it was triggered.
        (None, "2026-11-23T18:26:47", "2026-11-23T18:26:47+00:00"),
    ],
)
def test_usgs_fetches_the_changes_of_the_seven_days_before_the_run(
    dag, logical_date, run_after, until
):
    from airflow.sdk.execution_time import macros

    task = dag.get_task("usgs")
    run = SimpleNamespace(logical_date=utc(logical_date), run_after=utc(run_after))
    command = task.render_template(task.bash_command, {"dag_run": run, "macros": macros})
    assert command == f"/app/.venv/bin/quake-lake usgs --days 7 --until {until}"


@pytest.mark.parametrize(
    ("value", "start"),
    [
        (" 2026-11-01 ", datetime(2026, 11, 1, tzinfo=UTC)),  # a date: 00:00 UTC
        ("2026-11-01T07:00+07:00", datetime(2026, 11, 1, tzinfo=UTC)),  # converted to UTC
        ("  ", datetime(2026, 11, 20, tzinfo=UTC)),  # blank: the default
    ],
)
def test_the_start_date_is_read_as_utc(monkeypatch, value, start):
    monkeypatch.setenv("QUAKE_LAKE_START_DATE", value)
    bag = load_dags()
    assert bag.import_errors == {}
    assert bag.dags["quake_lake"].start_date == start


def test_a_bad_start_date_names_the_variable(monkeypatch):
    monkeypatch.setenv("QUAKE_LAKE_START_DATE", "20-11-2026")
    (error,) = load_dags().import_errors.values()
    assert "QUAKE_LAKE_START_DATE='20-11-2026' is not a date like 2026-11-20" in error


def test_every_task_retries_and_has_a_timeout(dag):
    for task in dag.tasks:
        assert (task.retries, task.retry_delay) == (2, timedelta(minutes=2)), task.task_id
        assert task.execution_timeout == timedelta(minutes=30), task.task_id


def test_a_run_not_done_an_hour_after_it_was_queued_calls_the_callback(dag):
    (alert,) = dag.deadline
    assert type(alert.reference).__name__ == "DagRunQueuedAtDeadline"
    assert alert.interval == timedelta(hours=1)
    assert alert.callback.path == "quake_lake_alerts.missed_deadline"


def test_a_task_that_fails_for_good_calls_the_failure_callback(dag):
    for task in dag.tasks:
        callbacks = [f"{c.__module__}.{c.__name__}" for c in task.on_failure_callback]
        assert callbacks == ["quake_lake_alerts.task_failed"], task.task_id
        assert not task.on_retry_callback, task.task_id  # a retried try isn't an alert


def test_dbt_runs_from_the_image_root(dag):
    # transform/'s relative paths (src/quake_lake/provinces.csv, lake/gold.duckdb) need it.
    for task_id in ("gold", "freshness"):
        task = dag.get_task(task_id)
        assert task.cwd == "/app"
        assert task.bash_command.startswith("/app/.venv/bin/dbt ")


def test_the_marts_are_exported_from_the_image_root(dag):
    task = dag.get_task("export_gold")
    assert task.cwd == "/app"
    assert task.bash_command == "/app/.venv/bin/quake-lake export-gold"
