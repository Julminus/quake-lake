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


def test_nothing_is_deleted_when_compose_resolves_to_another_project(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[tuple[str, ...]] = []

    def compose(*args: str) -> str:
        calls.append(args)
        assert args[0] == "config", f"ran docker compose {args} past the guard"
        return '{"name": "quake-lake"}'  # e.g. a -p or a changed env reaching the main project

    monkeypatch.setattr(m, "compose", compose)
    monkeypatch.setattr(m, "git", lambda *args: "abc1234")
    monkeypatch.setattr(sys, "argv", ["measure_scheduled.py", "--yes"])
    monkeypatch.chdir(m.ROOT)  # main() changes directory; this restores it afterwards
    for name in ("COMPOSE_PROJECT_NAME", "COMPOSE_FILE"):  # main() sets them; restored too
        monkeypatch.setenv(name, "")
    with pytest.raises(SystemExit, match="would not use the quake-lake-s12z project"):
        m.main()
    assert calls == [("config", "--format", "json")]


def test_only_the_receivers_alert_lines_count(monkeypatch: pytest.MonkeyPatch) -> None:
    logs = (
        'serving\n172.18.0.5 - - "POST /alert HTTP/1.1" 200 -\n'
        'alert {"text": "a"}\n  alert indented\nalert {"text": "b"}\n'
    )
    monkeypatch.setattr(m, "compose", lambda *args: logs)
    assert m.alerts_now() == ['{"text": "a"}', '{"text": "b"}']
