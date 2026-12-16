"""scripts/measure_scheduled.py: when MinIO goes back, and what counts as an alert received."""

import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parents[1] / "scripts"))
import measure_scheduled as m


@pytest.mark.parametrize(
    ("states", "ready"),
    [
        ({"bmkg": "up_for_retry", "usgs": "up_for_retry"}, True),
        ({"bmkg": "up_for_retry", "usgs": "success"}, True),
        ({"bmkg": "up_for_retry", "usgs": "running"}, False),
        ({"bmkg": "queued"}, False),
        ({"bmkg": "failed", "usgs": "up_for_retry"}, True),
        ({"bmkg": "up_for_retry"}, False),
        ({}, False),
    ],
)
def test_minio_goes_back_once_both_fetches_finished_a_try(
    monkeypatch: pytest.MonkeyPatch, states: dict[str, str], ready: bool
) -> None:
    rows = [{"task_id": t, "state": s} for t, s in states.items()]
    monkeypatch.setattr(m, "tasks", lambda run_id: rows)
    assert m.tried_once("r", ("bmkg", "usgs")) is ready


def test_only_the_receivers_alert_lines_count(monkeypatch: pytest.MonkeyPatch) -> None:
    logs = (
        'serving\n172.18.0.5 - - "POST /alert HTTP/1.1" 200 -\n'
        'alert {"text": "a"}\n  alert indented\nalert {"text": "b"}\n'
    )
    monkeypatch.setattr(m, "compose", lambda *args: logs)
    assert m.alerts_now() == ['{"text": "a"}', '{"text": "b"}']
