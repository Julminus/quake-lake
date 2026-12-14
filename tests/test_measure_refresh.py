"""scripts/measure_refresh.py: the gold and silver comparisons its results rest on."""

import importlib.util
from pathlib import Path

import duckdb
import pandas as pd

_spec = importlib.util.spec_from_file_location(
    "measure_refresh", Path(__file__).parents[1] / "scripts" / "measure_refresh.py"
)
assert _spec
assert _spec.loader
m = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(m)


def _gold(path: Path, rows: list[tuple[str, str]]) -> Path:
    con = duckdb.connect(str(path))
    con.execute("create table fct_earthquakes (event_id varchar, row_hash varchar)")
    con.executemany("insert into fct_earthquakes values (?, ?)", rows)
    con.close()
    return path


def test_fact_diff_counts_added_removed_and_changed(tmp_path: Path) -> None:
    before = _gold(tmp_path / "b.duckdb", [("kept", "h1"), ("revised", "h2"), ("gone", "h3")])
    after = _gold(tmp_path / "a.duckdb", [("kept", "h1"), ("revised", "h2b"), ("new", "h4")])
    assert m._fact_diff(before, after) == {"added": 1, "removed": 1, "changed": 1}


def test_row_diff_counts_duplicates_both_ways(tmp_path: Path) -> None:
    def silver(name: str, ids: list[str]) -> Path:
        month = tmp_path / name / "events" / "year=2026" / "month=12"
        month.mkdir(parents=True)
        pd.DataFrame({"event_id": ids}).to_parquet(month / "part-0.parquet")
        return tmp_path / name

    a, b = silver("a", ["x", "x", "y"]), silver("b", ["x", "z"])
    assert m._row_diff(a, b) == [2, 1]  # a's second x and y; b's z
    assert m._row_diff(a, a) == [0, 0]


def test_scrub_replaces_the_scratch_before_the_repo_that_holds_it() -> None:
    scratch = m.ROOT.resolve() / "lake-scratch-s12r"
    out = f"wrote to {scratch / 'silver'} and {m.ROOT.resolve() / 'lake'}"
    assert (
        m._scrub(out, scratch) == f"wrote to {Path('<scratch>/silver')} and {Path('<repo>/lake')}"
    )


def test_state_is_left_out_of_the_file_comparison() -> None:
    files = {"events/year=2026/month=12/part-0.parquet": "d1", m.STATE: "s"}
    assert m._without_state(files) == {"events/year=2026/month=12/part-0.parquet": "d1"}
