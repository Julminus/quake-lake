"""The quake_lake DAG's alerts, in a module of its own: Airflow stores a deadline callback as
an import path, and a DAG file isn't importable by its name, a plugin module is.

Both callbacks log a line, and when QUAKE_LAKE_ALERT_WEBHOOK is set they also POST
`{"text": message}` to it, the payload Slack's incoming webhooks take (and Discord's with
`/slack` after the URL, and Mattermost's). Unset, nothing leaves the machine. Plain Python,
no Airflow import, so the tests run everywhere.
"""

from __future__ import annotations

import json
import logging
import os
import urllib.request
from datetime import UTC, datetime
from typing import Any

log = logging.getLogger(__name__)

WEBHOOK = "QUAKE_LAKE_ALERT_WEBHOOK"
TIMEOUT_S = 5


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    """urllib turns a 301/302/303 after a POST into a body-less GET, which can answer 200 and
    lose the alert unnoticed; refusing redirects makes any 3xx an HTTPError that gets logged."""

    def redirect_request(self, *args: Any, **kwargs: Any) -> None:
        return None


_open = urllib.request.build_opener(_NoRedirect).open


def notify(text: str) -> None:
    """POST the message to the webhook, if one is set. Never raises: an alert that can't be
    sent must not fail (or retry) the task. The URL is a secret and is never logged."""
    url = (os.environ.get(WEBHOOK) or "").strip()
    if not url:
        return
    if not url.lower().startswith(("http://", "https://")):
        # urllib "opens" an existing file: or a data: URL without an error: the alert is lost.
        log.warning("could not send the alert to %s: not an http(s) URL", WEBHOOK)
        return
    try:
        request = urllib.request.Request(
            url,
            data=json.dumps({"text": text}).encode(),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        # shortcut: the timeout bounds the connect and each read, not the DNS lookup or the
        # total; a thread with a join timeout would, if a slow resolver ever stalls an alert.
        with _open(request, timeout=TIMEOUT_S):
            pass
    except Exception as exc:
        # The type and an HTTP status only: some errors' text quotes the URL.
        log.warning(
            "could not send the alert to %s: %s %s",
            WEBHOOK,
            type(exc).__name__,
            getattr(exc, "code", ""),
        )


def failure_message(context: dict[str, Any]) -> str:
    """The task's context: `ti` is the task instance (Airflow 3's RuntimeTaskInstance)."""
    ti = context.get("ti")
    message = (
        f"{getattr(ti, 'dag_id', None)} task {getattr(ti, 'task_id', None)} failed for good "
        f"(try {getattr(ti, 'try_number', None)}) in run {getattr(ti, 'run_id', None)}"
    )
    try:
        url = getattr(ti, "log_url", None)  # built from Airflow's [api] base_url
    except Exception:
        url = None
    return f"{message}\nLog: {url}" if url else message


def task_failed(context: dict[str, Any]) -> None:
    """The tasks' on_failure_callback: Airflow calls it once a task has used up its retries
    (a failed try that will be retried calls on_retry_callback instead)."""
    message = failure_message(context)
    log.error("%s", message)
    notify(message)


def deadline_message(context: dict[str, Any], now: datetime | None = None) -> str:
    """The context the scheduler builds: `dag_run` holds the REST API's fields for the run."""
    run = context.get("dag_run") or {}
    deadline = context.get("deadline") or {}
    message = (
        f"{run.get('dag_id')} run {run.get('dag_run_id')} missed its deadline of "
        f"{deadline.get('deadline_time')} (state: {run.get('state')})"
    )
    try:
        age = (now or datetime.now(UTC)) - datetime.fromisoformat(run["queued_at"])
    except (KeyError, TypeError, ValueError):
        return message
    return f"{message}, queued {age.total_seconds() / 60:.0f} min ago"


def missed_deadline(context: dict[str, Any]) -> None:
    """The DeadlineAlert's callback. The LocalExecutor runs it as a workload of its own in the
    scheduler's container, whose log gets the line."""
    message = deadline_message(context)
    log.error("%s", message)
    notify(message)
