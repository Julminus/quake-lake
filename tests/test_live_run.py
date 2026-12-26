"""scripts/live_run.py: a source that is down or empty fails the run and is named."""

import importlib.util
import io
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path

import pytest

from conftest import fixture
from quake_lake.cli import main as cli

_spec = importlib.util.spec_from_file_location(
    "live_run", Path(__file__).parents[1] / "scripts" / "live_run.py"
)
assert _spec
assert _spec.loader
m = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(m)

BMKG = "https://data.bmkg.go.id/DataMKG/TEWS/gempaterkini.json"
USGS = "https://earthquake.usgs.gov/"


@pytest.mark.parametrize(
    ("url", "answer", "down", "up"),
    [(BMKG, 500, "BMKG", "USGS"), (USGS, fixture("usgs-empty.json"), "USGS", "BMKG")],
)
def test_a_source_down_or_empty_fails_the_run(
    net, tmp_path, monkeypatch, capsys, url, answer, down, up
):
    net.routes[url] = answer
    ran = []

    def run(cmd, env):  # the real CLI, in this process, so its output text is the real one
        ran.append(cmd[1])
        with redirect_stdout(io.StringIO()) as out, redirect_stderr(out):
            code = cli([*cmd[1:], "--bronze", env["BRONZE_URI"]])
        return ("failed" if code else ""), out.getvalue()

    monkeypatch.setattr(m, "run", run)
    monkeypatch.setattr("sys.argv", ["live_run.py", "--lake", str(tmp_path / "lake")])
    monkeypatch.delenv("GITHUB_STEP_SUMMARY", raising=False)
    assert m.main() == 1
    summary = capsys.readouterr().out
    assert f"## Live pipeline: FAILED at {down}\n" in summary
    assert f"| {up} | ok |" in summary
    assert "| silver | not run |" in summary
    assert ran == ["bmkg", "usgs"]
